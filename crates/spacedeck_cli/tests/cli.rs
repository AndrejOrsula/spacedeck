//! CLI contract tests.
//!
//! These exercise the binary the way an agent would: with `--json`, without a
//! terminal, and checking the exit code rather than the prose. They deliberately
//! use no network — every host here is either invalid or never contacted.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::{ring, statedir};
use spacedeck_test_support::{PrivateEnv, ScratchDir};
#[cfg(unix)]
use std::env;
use std::fs::File;
#[cfg(unix)]
use std::fs::Permissions;
use std::io::{BufReader, BufWriter, ErrorKind};
use std::net::{TcpListener, TcpStream};
#[cfg(unix)]
use std::path;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::{OnceLock, mpsc};
use std::thread::JoinHandle;
use std::time::Instant;
#[cfg(unix)]
use std::time::SystemTime;
use std::{fs, process, thread, time};

fn private_env() -> &'static PrivateEnv {
    static ENV: OnceLock<PrivateEnv> = OnceLock::new();
    ENV.get_or_init(|| PrivateEnv::new("cli-suite"))
}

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
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-cli-test-{}", process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        fs::write(&path, CONFIG).unwrap();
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
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-cli-state-{}", process::id()));
        fs::create_dir_all(&dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        }
        dir
    })
}

fn spacedeck(args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut command);
    command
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
fn spacedeck_with_state(dir: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut command);
    command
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
fn config_check_describes_the_inventory_and_exits_with_its_worst_finding() {
    // The fixture's cap is below its fleet size, which `config check` has
    // always printed as a warning; it also determines the exit code,
    // as it does for `doctor`.
    let out = spacedeck(&["config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1));
    let text = stdout(&out);
    assert!(text.contains("5 host(s)"), "{text}");
    assert!(text.contains("warning: limits.max_hosts_per_op"), "{text}");
}

#[test]
fn token_migration_plan_refuses_missing_authority_before_network_access() {
    let out = spacedeck(&[
        "config",
        "token-migration-plan",
        "--legacy-authority",
        "edge",
        "--namespace",
        "fleet",
        "--writers-fenced",
        "--json",
    ]);
    assert!(!out.status.success());
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "config token-migration-plan");
    assert!(body["error"].as_str().unwrap().contains("token_authority"));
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
    let dir =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-script-{}", process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("deploy.sh");
    fs::write(&path, "echo one\nfalse\necho never\n").unwrap();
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
    fs::write(&big, format!("# {}\n", "x".repeat(70 * 1024))).unwrap();
    let out = spacedeck(&["run", "--plan", "--script", big.to_str().unwrap(), "@work"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("65536"), "{stderr}");
    assert!(stderr.contains("`sync` profile"), "{stderr}");

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_script_can_come_from_standard_input() {
    use std::io::Write as _;
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", state_dir())
        .env("TMPDIR", state_dir())
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_CONFIG_HOME", state_dir().join("config"))
        .env("XDG_CACHE_HOME", state_dir().join("cache"))
        .env("XDG_DATA_HOME", state_dir().join("data"))
        .env("XDG_STATE_HOME", state_dir())
        .args(["run", "--plan", "--script", "-", "@work"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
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
fn ping_human_answers_put_unreachable_rows_on_stdout() {
    let out = spacedeck(&["ping", "--on", "ghost1"]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let answer = stdout(&out);
    let narration = String::from_utf8_lossy(&out.stderr);
    assert!(
        answer.contains("ghost1: could not reach"),
        "the unreachable row and reason are the query answer: {answer}"
    );
    assert!(
        !narration.contains("could not reach"),
        "ping's unreachable row must not be narration: {narration}"
    );
    assert!(
        narration.contains("1 host(s): 0 ok, 0 failed, 1 unreachable"),
        "the summary remains narration: {narration}"
    );
}

#[test]
fn a_ping_row_that_did_not_run_says_whether_to_retry() {
    // `ping` renders the core's rows, and a row that did not run
    // carries the transport's own verdict on a retry as data. This suite has
    // no reachable host — `ghost1` is a `.invalid` address — so it proves the
    // down side; the up side (exit 0, a numeric `duration_ms`, no `retryable`
    // key) is the same core row under a mock transport in the HTTP test
    // `a_ping_is_a_fresh_round_trip_that_says_whether_to_retry` and the MCP
    // test `a_ping_is_read_only_and_each_row_says_whether_to_retry`.
    let out = spacedeck(&["--json", "ping", "--on", "ghost1"]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "ping");
    assert_eq!(body["summary"]["unreachable"], 1);
    let row = &body["results"][0];
    assert_eq!(row["host"], "ghost1");
    assert_eq!(row["status"], "unreachable");
    assert_eq!(row["retryable"], true, "{row}");
    assert!(row["error"].is_string(), "{row}");
    assert!(row["duration_ms"].is_u64(), "{row}");
    assert!(row.get("exit").is_none(), "{row}");
}

#[test]
fn ping_wait_stops_at_its_deadline_rather_than_a_whole_round_later() {
    // The pause between rounds is clamped to what is left of `--wait`,
    // so a one-second wait on a dead host finishes in about a second and a
    // probe, never five seconds and a probe.
    let started = Instant::now();
    let out = spacedeck(&["--json", "ping", "--on", "ghost1", "--wait", "1s"]);
    let took = started.elapsed();
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    assert!(
        took < time::Duration::from_secs(5),
        "a 1s wait must not sleep a full 5s round: took {took:?}"
    );
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["results"][0]["status"], "unreachable", "{body}");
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
fn every_key_of_a_json_failure_is_in_the_published_error_shape() {
    // `schema` documents the failure object an agent validates against; a
    // key the envelope carries and the shape does not name is a contract the
    // document did not state.
    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", "/nonexistent/config.toml")
        .env("XDG_STATE_HOME", state_dir())
        .arg("schema")
        .output()
        .unwrap();
    let schema: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    let properties = schema["shapes"]["error"]["properties"].as_object().unwrap();

    let out = spacedeck(&["--json", "run", "--on", "stranger", "--", "true"]);
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert!(
        body.get("code").is_some() && body.get("host").is_some(),
        "{body}"
    );
    for key in body.as_object().unwrap().keys() {
        assert!(
            properties.contains_key(key),
            "the error shape does not name `{key}`: {body}"
        );
    }
}

#[test]
fn a_json_failure_carries_its_class_beside_the_sentence() {
    // The envelope says what kind of refusal this was, not only how
    // to phrase it. An unknown host is `unknown_host`, and nothing ran: 2.
    let out = spacedeck(&["--json", "run", "--on", "stranger", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "run");
    assert_eq!(body["code"], "unknown_host");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("not in the inventory")
    );
    assert_eq!(body["host"], "stranger");
    // Nothing knows whether a retry would help, so the key is absent rather
    // than null: the fields are additive and omitted when unknown.
    assert!(body.get("retryable").is_none(), "{body}");

    // A malformed flag value is `invalid_arguments` (every refusal
    // carries a code), with the sentence and exit 2.
    let out = spacedeck(&["--json", "ping", "--on", "ghost1", "--wait", "soon"]);
    assert_eq!(out.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
}

/// A private configuration and home for `config check`: no `~/.ssh/config`
/// to drift against, and only the hosts named here.
fn check_fixture(name: &str, config: &str) -> (PathBuf, PathBuf) {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-check-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config.toml");
    fs::write(&path, config).unwrap();
    (dir, path)
}

fn spacedeck_check(home: &Path, config: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", home)
        .env("SPACEDECK_CONFIG", config)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

#[test]
fn config_check_exits_with_its_worst_finding_when_the_hosts_cannot_be_reached() {
    // The probe path: every host here is unresolvable, so each probe fails,
    // and a check that found that is `warn` — exit 1, not the 0 it always
    // returned over a fleet it could not reach.
    let (home, config) = check_fixture(
        "probe",
        "[hosts.\"ghost[1-2]\"]\naddr = \"ghost[1-2].invalid\"\n",
    );
    let out = spacedeck_check(&home, &config, &["--json", "config", "check"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["command"], "config check");
    assert_eq!(body["verdict"], "warn");
    let probed = body["probed"].as_array().unwrap();
    assert_eq!(probed.len(), 2);
    assert!(probed.iter().all(|p| p["error"].is_string()), "{body}");
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn config_check_without_a_probe_scores_its_local_findings() {
    // The local path, with nothing to warn about: exit 0 and `verdict: ok`.
    let (home, config) = check_fixture(
        "local",
        "[limits]\nmax_hosts_per_op = 8\n\n[hosts.\"ghost[1-2]\"]\naddr = \"ghost[1-2].invalid\"\n",
    );
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["verdict"], "ok");
    assert_eq!(body["probed"], serde_json::json!([]));

    // The same inventory with a cap below its size: the warning `config
    // check` has always printed is now the exit code too.
    fs::write(
        &config,
        "[limits]\nmax_hosts_per_op = 1\n\n[hosts.\"ghost[1-2]\"]\naddr = \"ghost[1-2].invalid\"\n",
    )
    .unwrap();
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["verdict"], "warn");
    let _ = fs::remove_dir_all(&home);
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
fn config_init_write_puts_the_written_path_on_stdout() {
    let dir = scratch("config-write");
    let config = dir.join("config.toml");
    let ssh = dir.join("ssh_config");
    fs::write(&ssh, "Host edge\n  HostName edge.example\n").unwrap();
    let config_arg = config.to_str().unwrap();
    let ssh_arg = ssh.to_str().unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &dir)
        .env("TMPDIR", &dir)
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_STATE_HOME", &dir)
        .args([
            "--config",
            config_arg,
            "config",
            "init",
            "--write",
            "--ssh-config",
            ssh_arg,
        ])
        .output()
        .expect("failed to run config init");
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let answer = stdout(&out);
    assert!(
        answer.contains(&format!("spacedeck: wrote {}", config.display())),
        "the completed write is the answer: {answer}"
    );
    let narration = String::from_utf8_lossy(&out.stderr);
    assert!(
        narration.contains("spacedeck: proposed"),
        "the proposal summary is narration: {narration}"
    );
    assert!(
        !narration.contains("spacedeck: wrote"),
        "the completed write is not narration: {narration}"
    );
    assert!(fs::read_to_string(&config).unwrap().contains("edge"));
}

/// Empty `SPACEDECK_CONFIG`, `XDG_CONFIG_HOME` and `XDG_STATE_HOME`
/// read as unset. Read literally, they resolved `spacedeck/...` against the
/// working directory, and `config init --write` wrote into it.
#[test]
fn empty_config_and_xdg_values_fall_back_to_home() {
    let dir = scratch("config-xdg-empty");
    let work = dir.join("work");
    let home = dir.join("home");
    fs::create_dir_all(&work).unwrap();
    fs::create_dir_all(&home).unwrap();
    let ssh = dir.join("ssh_config");
    fs::write(&ssh, "Host edge\n  HostName edge.example\n").unwrap();
    let expected = home.join(".config/spacedeck/config.toml");

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .current_dir(&work)
        .env("HOME", &home)
        .env("TMPDIR", &dir)
        .env("SPACEDECK_CONFIG", "")
        .env("XDG_CONFIG_HOME", "")
        .env("XDG_STATE_HOME", "")
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("XDG_DATA_HOME", dir.join("data"))
        .args(["config", "init", "--write", "--ssh-config"])
        .arg(&ssh)
        .output()
        .expect("failed to run config init");

    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        expected.is_file(),
        "expected config at {}",
        expected.display()
    );
    let stray: Vec<_> = fs::read_dir(&work)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert!(
        stray.is_empty(),
        "nothing may be written relative to the working directory: {stray:?}"
    );
}

#[test]
fn config_init_never_imports_a_wildcard_as_a_grant() {
    // Its own directory, so it cannot collide with another test's fixture.
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-init-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();
    let ssh = dir.join("ssh_config");
    fs::write(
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
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-plans-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();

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
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-revoke-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();

    let out = spacedeck_with_state(&dir, &["plans", "revoke", "plan-nosuchtoken"]);
    assert_ne!(out.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("plan token is unknown"), "{stderr}");
    assert!(!stderr.contains("plan-nosuchtoken"), "{stderr}");
}

/// A configuration with the read-path counter on, in its own directory, with
/// its own state directory beside it.
///
/// The shared fixture keeps counting off, so no other test in this file writes
/// a usage line, and this one can assert exact counts.
fn counting_fixture(name: &str) -> (PathBuf, PathBuf) {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-cli-usage-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    fs::write(&config, format!("{CONFIG}\n[usage]\nenabled = true\n")).unwrap();
    (config, dir.join("state"))
}

fn spacedeck_counting(config: &Path, state: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config)
        .env("XDG_STATE_HOME", state)
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

#[test]
fn usage_is_off_by_default_and_says_so_instead_of_counting_quietly() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-cli-usage-off-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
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
fn the_usage_table_ranks_verbs_by_use_and_names_skipped_lines() {
    let (config, state) = counting_fixture("table");
    for args in [
        &["config", "sets"][..],
        &["config", "sets"],
        &["plans", "list"],
    ] {
        assert_eq!(
            spacedeck_counting(&config, &state, args).status.code(),
            Some(0)
        );
    }
    let file = state.join("spacedeck").join("usage.tsv");
    let mut text = fs::read_to_string(&file).unwrap();
    text.push_str("not a usage line\n");
    fs::write(&file, text).unwrap();

    let out = spacedeck_counting(&config, &state, &["usage", "--days", "1"]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(!text.contains("usage counting is off"), "{text}");
    let rows: Vec<&str> = text.lines().collect();
    assert!(rows[0].starts_with("VERB"), "{text}");
    assert!(
        rows[1].starts_with("config sets"),
        "most used first: {text}"
    );
    assert!(rows[1].contains("cli 2"), "{text}");
    assert!(text.contains("plans list"), "{text}");
    assert!(text.contains("4 use(s) since"), "{text}");
    assert!(text.contains(", 1 unreadable line(s) skipped."), "{text}");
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
    let text = fs::read_to_string(state.join("spacedeck").join("usage.tsv")).unwrap();
    for line in text.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        let [_, face, _] = fields.as_slice() else {
            panic!("expected 3 tab-separated fields: {line:?}");
        };
        assert_eq!(*face, "cli");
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

    let text = fs::read_to_string(state.join("spacedeck").join("usage.tsv")).unwrap();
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
fn schema_json_keeps_the_raw_document_and_declares_contract_exceptions() {
    let out = spacedeck(&["--json", "schema"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(
        out.stderr.is_empty(),
        "schema diagnostics: {:?}",
        out.stderr
    );
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();

    // `schema --json` predates the envelope and is consumed as the document
    // itself. The exception is explicit metadata; adding an outer object would
    // break those readers.
    assert_eq!(body["schema"], "spacedeck/v1");
    assert!(
        body.get("ok").is_none(),
        "raw schema became an envelope: {body}"
    );
    assert!(
        body.get("command").is_none(),
        "raw schema became an envelope: {body}"
    );

    let schema_verb = body["verbs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|verb| verb["name"] == "schema")
        .unwrap();
    assert_eq!(schema_verb["output"]["kind"], "json");
    assert_eq!(schema_verb["output"]["exception"], "raw_schema");

    for name in ["logs", "tail"] {
        let verb = body["verbs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|verb| verb["name"] == name)
            .unwrap();
        assert_eq!(verb["output"]["kind"], "ndjson", "{name}");
        assert_eq!(verb["output"]["shape"], "log_event", "{name}");
    }
    assert_eq!(body["errors"]["before_dispatch"], "text_stderr");
    assert_eq!(body["errors"]["json"], "json_envelope");
    assert!(body["shapes"]["log_event"]["oneOf"].is_array());
}

#[test]
fn clap_usage_errors_stay_on_stderr_even_with_json() {
    let out = spacedeck(&["--json", "run", "--on"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(
        out.stdout.is_empty(),
        "clap wrote protocol data: {:?}",
        out.stdout
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--on"), "{stderr}");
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

/// Runs the binary against three local hosts, `l1` to `l3`, so `run --diff`
/// has answers to compare.
fn spacedeck_on_three_local_hosts(dir: &Path, args: &[&str]) -> Output {
    let config = dir.join("config.toml");
    if !config.exists() {
        fs::write(
            &config,
            "[defaults]\nmax_concurrent = 3\n\n\
             [hosts.l1]\nlocal = true\nslots = 1\n\n\
             [hosts.l2]\nlocal = true\nslots = 1\n\n\
             [hosts.l3]\nlocal = true\nslots = 1\n",
        )
        .unwrap();
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut command);
    command
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", dir.join("state"))
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

#[test]
fn run_diff_names_the_majority_answer_and_diffs_the_other_against_it() {
    let scratch = ScratchDir::new("cli-run-diff");
    let dir = scratch.path();
    // Exactly one host wins the directory, whichever it is: the other two
    // agree, and their answer is the reference.
    let first = dir.join("first");
    let odd = format!(
        "if mkdir {} 2>/dev/null; then echo odd; echo why >&2; exit 3; fi; echo same",
        first.display()
    );
    let out = spacedeck_on_three_local_hosts(
        dir,
        &["run", "--diff", "--on", "l1,l2,l3", "--", "sh", "-c", &odd],
    );
    let text = stdout(&out);
    let errors = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains(": reference (2 host(s), exit 0)"), "{text}");
    assert!(text.contains("-same") && text.contains("+odd"), "{text}");
    assert!(!text.contains("same output"), "{text}");
    assert!(errors.contains(": why"), "{errors}");
    assert!(errors.contains("3 host(s): 2 ok, 1 failed"), "{errors}");

    // The same stdout with another exit: no hunk, so the line says why.
    let same = format!(
        "if mkdir {} 2>/dev/null; then echo same; exit 3; fi; echo same",
        dir.join("second").display()
    );
    let out = spacedeck_on_three_local_hosts(
        dir,
        &["run", "--diff", "--on", "l1,l2,l3", "--", "sh", "-c", &same],
    );
    let text = stdout(&out);
    assert!(text.contains(": same output, exit 3"), "{text}");

    let out =
        spacedeck_on_three_local_hosts(dir, &["run", "--diff", "--on", "l1,l2,l3", "--", "true"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        stdout(&out).contains(": reference (3 host(s), exit 0)"),
        "{out:?}"
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("no differences"),
        "{out:?}"
    );
}

/// `shell --json` prints the login it would run and runs nothing; a local host
/// has no login to hand over.
#[test]
fn shell_prints_the_login_under_json_and_refuses_a_local_host() {
    let out = spacedeck(&["--json", "shell", "edge"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["command"], "shell", "{body}");
    assert_eq!(body["host"], "edge", "{body}");
    assert_eq!(body["executed"], false, "{body}");
    let argv: Vec<&str> = body["argv"]
        .as_array()
        .expect("shell argv")
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    assert_eq!(argv.first(), Some(&"ssh"), "{body}");
    assert!(argv.iter().any(|arg| arg.contains("edge")), "{body}");

    let scratch = ScratchDir::new("cli-shell-local");
    let out = spacedeck_on_three_local_hosts(scratch.path(), &["--json", "shell", "l1"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert_eq!(
        body["error"],
        "shell cannot target local host l1; use a local terminal directly"
    );
}

/// Writes two ledger lines, one per host, ending just now.
fn write_ledger(dir: &Path) {
    fs::create_dir_all(dir.join("spacedeck")).unwrap();
    let now = ring::now_unix_ms();
    let line = |job: &str, host: &str, status: &str| {
        serde_json::json!({
            "schema": "spacedeck/v1",
            "at_unix_ms": now,
            "at": "2026-11-20T10:00:00Z",
            "actor": "someone",
            "from": "here",
            "manifest": "sweep",
            "job_id": job,
            "host": host,
            "status": status,
            "slots": 2,
            "wall_s": 1800,
            "slot_hours": 1.0,
        })
        .to_string()
    };
    let text = format!(
        "{}\n{}\n",
        line("sweep-1", "edge", "succeeded"),
        line("sweep-2", "ghost1", "failed")
    );
    fs::write(dir.join("spacedeck").join("ledger.jsonl"), text).unwrap();
}

#[test]
fn the_ledger_totals_by_each_key_and_lists_jobs_on_request() {
    let scratch = ScratchDir::new("cli-ledger");
    let dir = scratch.path();
    let out = spacedeck_with_state(dir, &["ledger"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        stdout(&out).contains("No jobs ended in this 30-day window"),
        "{out:?}"
    );

    write_ledger(dir);
    for (by, keys) in [
        ("manifest", &["sweep"][..]),
        ("actor", &["someone"]),
        ("host", &["edge", "ghost1"]),
    ] {
        let out = spacedeck_with_state(dir, &["ledger", "--by", by]);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let text = stdout(&out);
        assert!(text.starts_with(by), "{by}: {text}");
        for key in keys {
            assert!(text.lines().any(|row| row.starts_with(key)), "{by}: {text}");
        }
        let body = json_body(&spacedeck_with_state(
            dir,
            &["--json", "ledger", "--by", by],
        ));
        assert_eq!(body["by"], by, "{body}");
        assert!(body["jobs"].is_null(), "{body}");
    }
    let out = spacedeck_with_state(dir, &["ledger", "--jobs"]);
    let text = stdout(&out);
    assert!(text.starts_with("at "), "{text}");
    assert!(
        text.contains("sweep-1") && text.contains("sweep-2"),
        "{text}"
    );
    assert!(text.contains("1800s"), "{text}");
    let body = json_body(&spacedeck_with_state(dir, &["--json", "ledger", "--jobs"]));
    assert_eq!(body["jobs"].as_array().map(Vec::len), Some(2), "{body}");
}

#[test]
fn the_ring_readers_answer_from_an_empty_state_directory() {
    let dir = state_dir().join("empty-ring");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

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
    fs::write(&counting, format!("{CONFIG}\n[usage]\nenabled = true\n")).unwrap();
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
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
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
    let home =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-doctor-{}", process::id()));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(&home).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .env("SPACEDECK_CONFIG", home.join("none.toml"))
        .env("SSH_AUTH_SOCK", "")
        .env_remove("SPACEDECK_SERVE_TOKEN")
        .args(["--json", "doctor", "--no-probe"])
        .output()
        .unwrap();
    // The worst verdict is the exit code. No configuration yet is a `warn`
    // with the command that makes one, not a `fail`: `doctor` is what a
    // newcomer runs to learn what is missing, and exit 3 is the CLI spec's code for
    // work that started and failed. The agent line warns too — no agent and
    // no key under this scratch home — so the answer is 1.
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "doctor");
    assert_eq!(body["ok"], false);
    let checks = body["checks"].as_array().unwrap();
    let find = |name: &str| checks.iter().find(|c| c["name"] == name).unwrap().clone();
    assert_eq!(find("config")["verdict"], "warn");
    let config_detail = find("config")["detail"].as_str().unwrap().to_owned();
    assert!(config_detail.contains("none.toml"), "{config_detail}");
    assert!(config_detail.contains("config init"), "{config_detail}");
    assert_eq!(find("ssh-agent")["verdict"], "warn");
    assert!(
        find("ssh-agent")["detail"]
            .as_str()
            .unwrap()
            .contains("not set")
    );
    assert_eq!(find("state")["verdict"], "ok");
    assert_eq!(
        find("audit")["detail"],
        format!(
            "{}: no record yet",
            home.join("state/spacedeck/audit.jsonl").display()
        )
    );
    assert_eq!(find("hosts")["verdict"], "ok");
    assert_eq!(body["summary"]["fail"], 0);

    // With the test inventory the configuration line is `ok` and names it.
    let out = spacedeck_with_state(&home.join("state"), &["doctor", "--no-probe"]);
    let text = stdout(&out);
    assert!(text.contains("ok    config"), "{text}");
    assert!(text.contains("5 host(s)"), "{text}");
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn a_run_record_replays_with_its_argv_cwd_env_and_set_and_names_the_original() {
    let dir = state_dir().join("replay-run");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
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
    let out = spacedeck_with_state(&dir, &["--json", "history", "--replay", &id[..3], "--plan"]);
    assert_eq!(out.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["code"], "invalid_arguments");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("give more of the id")
    );
    let out = spacedeck_with_state(&dir, &["history", "--replay", "zzzz", "--plan"]);
    assert_eq!(out.status.code(), Some(2));
}

/// A lookup that finds nothing is the caller's error: exit 2 and
/// `code: "not_found"` (as amended), never a total failure.
///
/// `job <id>` needs a host to answer "no such job" and every host in this
/// inventory is unreachable, which is `unreachable`, not `not_found`; the
/// audit log is the one lookup that answers locally, so it is the one tested.
#[test]
fn a_record_that_is_not_there_is_not_found_and_exits_two() {
    let dir = state_dir().join("replay-not-found");
    fs::create_dir_all(&dir).unwrap();
    let out = spacedeck_with_state(&dir, &["--json", "history", "--replay", "zzzz", "--plan"]);
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "history");
    assert_eq!(body["code"], "not_found");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("no record with id zzzz"),
        "{body}"
    );
}

#[test]
fn an_unreadable_audit_log_is_invalid_arguments_and_exits_two() {
    let dir = state_dir().join("replay-unreadable");
    let _ = fs::remove_dir_all(&dir);
    let audit = dir.join("spacedeck").join("audit.jsonl");
    fs::create_dir_all(audit.parent().unwrap()).unwrap();
    fs::create_dir(&audit).unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &dir)
        .env("TMPDIR", &dir)
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_CONFIG_HOME", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("XDG_DATA_HOME", dir.join("data"))
        .env("XDG_STATE_HOME", &dir)
        .args(["--json", "history", "--replay", "zzzz", "--plan"])
        .output()
        .expect("failed to run the spacedeck binary");
    assert_eq!(out.status.code(), Some(2), "{}", stdout(&out));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["code"], "invalid_arguments");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains(&format!("could not read {}", audit.display())),
        "{body}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn a_manifest_on_stdin_plans_what_the_same_file_would_and_a_set_narrows_it() {
    use std::io::Write as _;
    use std::process::Stdio;

    let dir = state_dir().join("submit-stdin");
    fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("sweep.toml");
    let text = "[manifest]\nname = \"sweep\"\non = \"@work\"\n[matrix]\nseed = [1, 2, 3]\nalgo = [\"ppo\", \"sac\"]\n[job]\ncommand = [\"true\", \"{seed}\", \"{algo}\"]\n";
    fs::write(&manifest, text).unwrap();

    let from_path = spacedeck_with_state(
        &dir,
        &["--json", "submit", "--plan", manifest.to_str().unwrap()],
    );
    let expected: serde_json::Value = serde_json::from_slice(&from_path.stdout).unwrap();
    assert_eq!(expected["jobs"].as_array().unwrap().len(), 6);
    assert_eq!(expected["run_id_status"], "proposed");
    let run_id = expected["run_id"].as_str().expect("planned run identity");
    assert_eq!(run_id.len(), 64, "{run_id}");
    assert!(
        run_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{run_id}"
    );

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
    assert_eq!(from_stdin["run_id_status"], "proposed");
    assert_eq!(
        from_stdin["jobs"], expected["jobs"],
        "the same set of points"
    );
    let stdin_run_id = from_stdin["run_id"]
        .as_str()
        .expect("stdin plan run identity");
    assert_eq!(stdin_run_id.len(), 64, "{stdin_run_id}");
    assert!(
        stdin_run_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{stdin_run_id}"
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

#[cfg(unix)]
#[test]
fn sync_watch_plan_does_not_start_rsync_or_a_watcher() {
    use std::time::{Duration, Instant};

    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-sync-watch-plan-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();

    // A real rsync would try to contact edge. This shim records each call and
    // exits successfully, so the test can distinguish one dry run from a
    // watcher that keeps invoking the callback or never exits.
    let rsync = bin.join("rsync");
    install_executable(
        &rsync,
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$SPACEDECK_TEST_RSYNC_LOG\"\nexit 0\n",
    );

    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            "{CONFIG}\n[sync.watch]\ndirection = \"push\"\nsources = [\"/etc/hostname\"]\nto = \"edge:~/sync-target\"\n"
        ),
    )
    .unwrap();
    let log = dir.join("rsync.log");
    let mut path = vec![bin.into_os_string()];
    if let Some(existing) = env::var_os("PATH") {
        path.extend(env::split_paths(&existing).map(path::PathBuf::into_os_string));
    }
    let path = env::join_paths(path).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", dir.join("state"))
        .env("PATH", &path)
        .env("SPACEDECK_TEST_RSYNC_LOG", &log)
        .args(["sync", "watch", "--on", "edge", "--watch", "--plan"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start sync --watch --plan");

    // A regression that starts notify's loop before honoring --plan hangs
    // here. Bound the child so that failure reports as a test failure rather
    // than consuming the whole test run.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let out = child.wait_with_output().unwrap();
            panic!(
                "sync --watch --plan did not exit\nstdout: {}\nstderr: {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    assert!(
        !log.exists(),
        "--plan must not start rsync, even for --watch"
    );

    fs::remove_dir_all(&dir).unwrap();
}

/// `sync --watch` pushes when a source changes and ends on Ctrl-C as
/// cancelled: exit 4 and a closing `summary`, and a pull profile is refused
/// before anything is watched.
///
/// Nothing ran this path through the binary: the callback, the interrupt and
/// the closing line were covered only below the CLI.
#[cfg(unix)]
#[test]
fn a_sync_watch_pushes_on_a_change_and_ends_on_an_interrupt_with_exit_four() {
    use std::time::{Duration, Instant};

    let scratch = scratch("sync-watch-run");
    let dir = scratch.path();
    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();
    // A real rsync would try to contact edge; this one records the call.
    install_executable(
        bin.join("rsync"),
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$SPACEDECK_TEST_RSYNC_LOG\"\nexit 0\n",
    );
    let source = dir.join("source.txt");
    fs::write(&source, "0").unwrap();
    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            "{CONFIG}\n[sync.watch]\ndirection = \"push\"\nsources = [\"{}\"]\nto = \"edge:~/sync-target\"\n\
             [sync.back]\ndirection = \"pull\"\nfrom = \"edge:~/sync-target\"\ninto = \"{}\"\n",
            source.display(),
            dir.join("pulled").display(),
        ),
    )
    .unwrap();
    let log = dir.join("rsync.log");
    let mut path = vec![bin.into_os_string()];
    if let Some(existing) = env::var_os("PATH") {
        path.extend(env::split_paths(&existing).map(path::PathBuf::into_os_string));
    }
    let path = env::join_paths(path).unwrap();
    let spacedeck = |profile: &str| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env("SPACEDECK_CONFIG", &config)
            .env("XDG_STATE_HOME", dir.join("state"))
            .env("PATH", &path)
            .env("SPACEDECK_TEST_RSYNC_LOG", &log)
            .args(["--json", "sync", profile, "--on", "edge", "--watch"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    };

    let refused = spacedeck("back").output().expect("sync back --watch");
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("push profiles only")
            || String::from_utf8_lossy(&refused.stdout).contains("push profiles only"),
        "{refused:?}"
    );
    assert!(!log.exists(), "a refused watch starts no rsync");

    let mut child = spacedeck("watch").spawn().expect("sync watch --watch");
    let pid = child.id();
    let watchdog = Watchdog::arm(pid, Duration::from_secs(60));
    // The watcher arms some time after the process starts, so keep changing
    // the source until one change is seen and pushed.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut round = 0_u32;
    while !log.exists() && Instant::now() < deadline {
        round += 1;
        fs::write(&source, round.to_string()).unwrap();
        thread::sleep(Duration::from_millis(100));
    }
    let pushed = log.exists();

    let interrupted = Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .expect("failed to signal the watch");
    assert!(interrupted.success(), "the signal was not delivered");
    let status = watchdog.disarm_and_wait(&mut child);
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(pushed, "no change was pushed\n{stdout}\n{stderr}");
    assert_eq!(status.code(), Some(4), "{stdout}\n{stderr}");
    let summary: serde_json::Value = stdout
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|line| line["type"] == "summary" && line["outcome"] == "cancelled")
        .unwrap_or_else(|| panic!("no cancelled summary\n{stdout}\n{stderr}"));
    assert_eq!(summary["ok"], false, "{summary}");
    assert_eq!(summary["summary"]["cancelled"], 1, "{summary}");
    let calls = fs::read_to_string(&log).unwrap();
    assert!(calls.contains("source.txt"), "{calls}");
}

#[cfg(unix)]
#[test]
fn sync_plan_intersects_the_profile_hosts_and_does_not_execute() {
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-sync-plan-narrow-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let bin = dir.join("bin");
    fs::create_dir_all(&bin).unwrap();

    let log = dir.join("rsync.log");
    let rsync = bin.join("rsync");
    install_executable(
        &rsync,
        "#!/bin/sh\nprintf '%s\\n' called >> \"$SPACEDECK_TEST_RSYNC_LOG\"\nexit 0\n",
    );

    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            "{CONFIG}\n[sync.scoped]\ndirection = \"push\"\nsources = [\"/etc/hostname\"]\nto = \"@work:~/sync-target\"\n"
        ),
    )
    .unwrap();
    let mut path = vec![bin.into_os_string()];
    if let Some(existing) = env::var_os("PATH") {
        path.extend(env::split_paths(&existing).map(path::PathBuf::into_os_string));
    }
    let path = env::join_paths(path).unwrap();

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", dir.join("state"))
        .env("PATH", &path)
        .env("SPACEDECK_TEST_RSYNC_LOG", &log)
        .args(["--json", "sync", "scoped", "--on", "edge", "--plan"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let transfers = value["transfers"].as_array().unwrap();
    assert_eq!(transfers.len(), 1, "the override stays inside @work");
    assert_eq!(transfers[0]["host"], "edge");
    assert!(!log.exists(), "a plan must not invoke rsync");

    let empty = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", dir.join("state"))
        .env("PATH", &path)
        .env("SPACEDECK_TEST_RSYNC_LOG", &log)
        .args(["sync", "scoped", "--on", "vault", "--plan"])
        .output()
        .unwrap();
    assert_eq!(empty.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&empty.stderr).contains("no hosts in sync profile"),
        "{}",
        String::from_utf8_lossy(&empty.stderr)
    );
    assert!(!log.exists(), "an empty selection must not invoke rsync");

    fs::remove_dir_all(&dir).unwrap();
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
    fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("gate.toml");
    fs::write(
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
fn submit_json_plan_applies_required_tags_like_text() {
    let dir = state_dir().join("submit-require-plan");
    fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("required.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"required\"\non = \"@work\"\nrequire = [\"gpu\"]\n[job]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    let path = manifest.to_str().unwrap();

    let text = spacedeck(&["submit", "--plan", path]);
    assert_eq!(text.status.code(), Some(0), "{}", stdout(&text));
    assert!(stdout(&text).contains("  candidates: edge\n"));

    let json = spacedeck(&["--json", "submit", "--plan", path]);
    assert_eq!(json.status.code(), Some(0), "{}", stdout(&json));
    let value: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(value["candidates"], serde_json::json!(["edge"]));
}

#[test]
fn a_submit_record_replays_the_manifest_it_recorded_and_refuses_a_changed_file() {
    let dir = state_dir().join("replay-submit");
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("sweep.toml");
    fs::write(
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
    assert!(
        stdout(&out).starts_with("manifest sweep  jobs: 2  "),
        "{}",
        stdout(&out)
    );

    fs::write(&manifest, "[manifest]\nname = \"sweep\"\non = \"@work\"\n[matrix]\nseed = [1, 2, 3]\n[job]\ncommand = [\"true\"]\n").unwrap();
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

#[test]
fn a_human_wake_says_what_was_sent_and_that_it_cannot_confirm() {
    let out = spacedeck(&["wake", "sleeper"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(stdout(&out), "sleeper: magic packet broadcast from here\n");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("`spacedeck ping sleeper --wait 90s`"),
        "{out:?}"
    );
}

/// A `--via` that does not resolve is refused before any packet leaves this
/// machine, so exit 2 is still the truth: nothing was sent.
#[test]
fn wake_with_a_relay_set_that_does_not_resolve_sends_nothing() {
    let out = spacedeck(&["--json", "wake", "sleeper", "--via", "stranger"]);
    assert_eq!(out.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "wake");
    assert_eq!(body["code"], "unknown_host");
    assert_eq!(body["host"], "stranger");
    assert!(body.get("woken").is_none(), "a packet was sent: {body}");
    assert!(body.get("via").is_none(), "{body}");

    let out = spacedeck(&["wake", "sleeper", "--via", "stranger"]);
    assert_eq!(out.status.code(), Some(2));
    let text = stdout(&out);
    assert!(
        !text.contains("magic packet") && !text.contains("relayed"),
        "nothing may be reported as sent: {text}"
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("not in the inventory"));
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

#[test]
fn a_maximum_wait_cannot_become_an_unrepresentable_deadline() {
    for raw in ["18446744073709551615s", "18446744073709551615h"] {
        let out = spacedeck(&["ping", "--on", "edge", "--wait", raw]);
        assert_eq!(
            out.status.code(),
            Some(2),
            "{raw}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.stdout.is_empty(),
            "{raw}: contacted a host: {:?}",
            out.stdout
        );
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!error.contains("panicked"), "{raw}: {error}");
        assert!(error.contains(raw), "{raw}: {error}");
    }
}

/// A reader that stops reading is not a crash. `spacedeck … | head -1` closes
/// the pipe under the writer, and the default disposition of SIGPIPE would end
/// the process with a signal rather than an exit code — which an agent reads as
/// a fault in the fleet rather than in its own pipeline.
#[test]
fn a_closed_pipe_is_not_a_panic() {
    use std::io;

    let cases: &[&[&str]] = &[
        &["--json", "config", "hosts", "--on", "@all"],
        &["config", "hosts", "--on", "@all"],
        &["completions", "fish"],
        &["schema"],
    ];
    for args in cases {
        let (out_r, out_w) = io::pipe().expect("stdout pipe");
        drop(out_r);
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        private_env().apply(&mut cmd);
        let out = cmd
            .args(*args)
            .env("SPACEDECK_CONFIG", config_path())
            .env("XDG_STATE_HOME", state_dir())
            .stdout(Stdio::from(out_w))
            .stderr(Stdio::piped())
            .output()
            .expect("run with closed stdout");
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!error.contains("panicked"), "{args:?}: {error}");
        assert_eq!(out.status.code(), Some(0), "{args:?}: {out:?}");
    }

    let (err_r, err_w) = io::pipe().expect("stderr pipe");
    drop(err_r);
    let mut err_cmd = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut err_cmd);
    let err_status = err_cmd
        .args(["run", "nonexistent-host", "--", "true"])
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .stdout(Stdio::null())
        .stderr(Stdio::from(err_w))
        .status()
        .expect("run with closed stderr");
    assert_eq!(err_status.code(), Some(2), "closed stderr: {err_status:?}");

    #[cfg(unix)]
    if Path::new("/dev/full").exists() {
        let full = fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .expect("open /dev/full");
        let mut full_cmd = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        private_env().apply(&mut full_cmd);
        let full_out = full_cmd
            .arg("schema")
            .env("SPACEDECK_CONFIG", config_path())
            .env("XDG_STATE_HOME", state_dir())
            .stdout(Stdio::from(full))
            .stderr(Stdio::piped())
            .output()
            .expect("run with /dev/full stdout");
        let stderr = String::from_utf8_lossy(&full_out.stderr);
        assert!(!stderr.contains("panicked"), "/dev/full: {stderr}");
        assert_eq!(
            full_out.status.code(),
            Some(3),
            "/dev/full must fail non-zero without panicking: {full_out:?} stderr={stderr}"
        );
        assert!(
            stderr.contains("could not write to stdout"),
            "/dev/full stderr: {stderr}"
        );
    }
}

#[cfg(unix)]
fn write_early_close_proxy_fixture(scratch: &ScratchDir) -> (PathBuf, PathBuf, PathBuf) {
    use std::os::unix::fs::PermissionsExt as _;

    let home = scratch.path().join("home");
    let ssh_dir = home.join(".ssh");
    fs::create_dir_all(&ssh_dir).expect("create .ssh");
    let script = scratch.path().join("close_stdin.sh");
    fs::write(
        &script,
        "#!/bin/sh\nexec 0<&-\nprintf 'SSH-2.0-OpenSSH_9.6\\r\\n'\nprintf 'early-close-diag\\n' >&2\nsleep 0.2\n",
    )
    .expect("write script");
    fs::set_permissions(&script, Permissions::from_mode(0o755)).expect("chmod script");
    fs::write(
        ssh_dir.join("config"),
        format!(
            "Host boom\n    HostName 127.0.0.1\n    User nobody\n    ProxyCommand {}\n",
            script.display()
        ),
    )
    .expect("write ssh config");
    let cfg = scratch.path().join("config.toml");
    fs::write(
        &cfg,
        format!(
            "[ssh]\nproxy_commands = [{:?}]\n\n[hosts.boom]\naddr = \"boom\"\n",
            script.display().to_string()
        ),
    )
    .expect("write spacedeck config");
    let state = scratch.path().join("state");
    fs::create_dir_all(&state).expect("create state");
    (home, cfg, state)
}

#[cfg(unix)]
#[test]
fn proxy_command_closing_stdin_early_reports_failure_instead_of_sigpipe() {
    let scratch = ScratchDir::new("sigpipe-cli");
    let (home, cfg, state) = write_early_close_proxy_fixture(&scratch);
    for _ in 0..3 {
        let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
            .args(["--json", "run", "boom", "--", "true"])
            .env("HOME", &home)
            .env("SPACEDECK_CONFIG", &cfg)
            .env("XDG_STATE_HOME", &state)
            .output()
            .expect("run spacedeck");
        assert_eq!(
            out.status.code(),
            Some(3),
            "expected exit 3 (not SIGPIPE termination); status={:?} stdout={} stderr={}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let body: serde_json::Value =
            serde_json::from_slice(&out.stdout).expect("valid JSON envelope");
        assert_eq!(body["ok"], false, "{body}");
        assert_eq!(body["summary"]["unreachable"], 1, "{body}");
        let err = body["results"][0]["error"].as_str().unwrap_or("");
        assert!(err.contains("early-close-diag"), "{body}");
    }
}

#[cfg(unix)]
#[test]
fn mcp_stdio_survives_proxy_command_closing_stdin_early() {
    use std::io::{BufRead as _, Read as _, Write as _};

    let scratch = ScratchDir::new("sigpipe-mcp");
    let (home, cfg, state) = write_early_close_proxy_fixture(&scratch);
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .args(["mcp", "--stdio"])
        .env("HOME", &home)
        .env("SPACEDECK_CONFIG", &cfg)
        .env("XDG_STATE_HOME", &state)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn spacedeck mcp");
    let watchdog = Watchdog::arm(child.id(), time::Duration::from_secs(15));
    let mut stdin = child.stdin.take().expect("mcp stdin");
    let mut stdout_reader = BufReader::new(child.stdout.take().expect("mcp stdout"));
    let mut call = |stdin: &mut process::ChildStdin, msg: serde_json::Value| -> serde_json::Value {
        writeln!(stdin, "{msg}").expect("write mcp message");
        stdin.flush().expect("flush mcp message");
        let mut line = String::new();
        let n = stdout_reader.read_line(&mut line).expect("read mcp line");
        assert!(n > 0, "MCP server closed stdout unexpectedly");
        serde_json::from_str(&line).expect("jsonrpc line")
    };

    let init_reply = call(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "sigpipe-test", "version": "1" }
            }
        }),
    );
    assert_eq!(init_reply["id"], 1, "{init_reply}");

    writeln!(
        stdin,
        "{}",
        serde_json::json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })
    )
    .expect("write initialized");

    let run_reply = call(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "run", "arguments": { "hosts": "boom", "command": ["true"] } }
        }),
    );
    assert_eq!(run_reply["id"], 2, "{run_reply}");
    let run_sc = &run_reply["result"]["structuredContent"];
    assert_eq!(run_sc["ok"], false, "{run_reply}");
    assert_eq!(run_sc["summary"]["unreachable"], 1, "{run_reply}");
    assert!(
        run_sc["folded"][0]["error"]
            .as_str()
            .unwrap_or("")
            .contains("early-close-diag"),
        "{run_reply}"
    );

    let doctor_reply = call(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "doctor", "arguments": { "probe": false } }
        }),
    );
    assert_eq!(doctor_reply["id"], 3, "{doctor_reply}");
    assert_ne!(doctor_reply["result"]["isError"], true, "{doctor_reply}");
    assert_eq!(
        doctor_reply["result"]["structuredContent"]["summary"]["fail"], 0,
        "{doctor_reply}"
    );

    drop(stdin);
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("mcp stderr")
        .read_to_string(&mut stderr)
        .expect("read mcp stderr");
    let status = watchdog.disarm_and_wait(&mut child);
    assert!(
        status.success(),
        "mcp must exit cleanly on EOF, not SIGPIPE; status={status:?} stderr={stderr}"
    );
}

#[cfg(unix)]
#[test]
fn a_watch_stops_when_its_stdout_pipe_closes() {
    use std::io::Read as _;

    let scratch = ScratchDir::new("watch-pipe-close");
    let cfg = scratch.path().join("config.toml");
    fs::write(
        &cfg,
        "[defaults]\nconnect_timeout = \"1s\"\n\n[hosts.closed-loop]\naddr = \"127.0.0.1:1\"\n",
    )
    .expect("write watch config");
    let state = scratch.path().join("state");
    fs::create_dir_all(&state).expect("create state");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut cmd);
    let mut child = cmd
        .env("SPACEDECK_CONFIG", &cfg)
        .env("XDG_STATE_HOME", &state)
        .args([
            "--json",
            "status",
            "--on",
            "closed-loop",
            "--watch",
            "--interval",
            "100ms",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn watch");
    let watchdog = Watchdog::arm(child.id(), time::Duration::from_secs(15));
    let mut reader = child.stdout.take().expect("stdout");
    let mut byte = [0u8; 1];
    reader.read_exact(&mut byte).expect("first byte from watch");
    drop(reader);

    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("stderr")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    let status = watchdog.disarm_and_wait(&mut child);
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert_eq!(status.code(), Some(0), "status={status:?} stderr={stderr}");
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
        .stdout(Stdio::piped())
        .spawn()
        .expect("failed to start the watch");
    let pid = child.id();

    // A watch that never emits anything would otherwise hang the suite.
    let watchdog = Watchdog::arm(pid, time::Duration::from_secs(30));

    let mut out = BufReader::new(child.stdout.take().expect("stdout was piped"));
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
    let status = watchdog.disarm_and_wait(&mut child);
    assert_eq!(status.code(), Some(4), "a stopped watch is `Cancelled`");
    assert!(
        rest.contains("\"type\":\"summary\"") || rest.contains("\"type\": \"summary\""),
        "the closing summary is what says what the last tick found: {rest}"
    );
}

/// `ping --wait` listens for Ctrl-C during the probe, not only during the
/// pause between rounds.
///
/// The handler used to be created per round inside the sleep, so an interrupt
/// during the first round's probe took the signal's default disposition —
/// dead by signal, no envelope — and in later rounds the earlier-installed
/// handler swallowed it and the wait ran on. Now one handler is pinned before
/// the first probe, and an interrupt at any point exits 4 with what the last
/// completed round saw: nothing, when the first round never finished.
///
/// No network: the host is this test's own TCP listener on the loopback,
/// which accepts the dial and never speaks, so the probe stalls on the
/// handshake for as long as the (deliberately long) bounds allow. Accepting
/// the connection is also the marker that the child is inside its first
/// probe with the handler installed, so no timed sleep is needed.
#[test]
fn a_wait_interrupted_during_its_first_probe_exits_four_with_an_empty_round() {
    use std::io::Read as _;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let home = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ping-interrupt-{}", process::id()));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(home.join(".ssh")).unwrap();
    fs::write(
        home.join(".ssh/config"),
        format!("Host stall\n  HostName 127.0.0.1\n  Port {port}\n"),
    )
    .unwrap();
    let config = home.join("config.toml");
    fs::write(
        &config,
        "[defaults]\nconnect_timeout = \"60s\"\nhandshake_timeout = \"60s\"\n\n\
         [hosts.stall]\naddr = \"stall\"\n",
    )
    .unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(["--json", "ping", "--on", "stall", "--wait", "120s"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("failed to start the wait");
    let pid = child.id();
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + time::Duration::from_secs(10);
    // The child is dialling: past configuration, inside the first probe.
    let stalled = loop {
        match listener.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the probe did not dial the listener: {error}");
            }
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the first probe did not start within ten seconds");
        }
        thread::sleep(time::Duration::from_millis(10));
    };

    let interrupted = Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .expect("failed to signal the wait");
    assert!(interrupted.success(), "the signal was not delivered");

    let deadline = Instant::now() + time::Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().expect("inspect ping child") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the interrupted ping did not exit within five seconds");
        }
        thread::sleep(time::Duration::from_millis(10));
    };
    let mut out = String::new();
    let _ = child
        .stdout
        .take()
        .expect("stdout was piped")
        .read_to_string(&mut out);
    drop(stalled);
    assert_eq!(
        status.code(),
        Some(4),
        "an interrupted wait is `Cancelled`, not dead by signal: {out}"
    );
    let body: serde_json::Value = serde_json::from_str(out.trim()).expect("an envelope");
    assert_eq!(body["command"], "ping", "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(
        body["results"].as_array().map(Vec::len),
        Some(0),
        "no round completed, so there is nothing to report: {body}"
    );
    assert_eq!(body["summary"]["total"], 0, "{body}");
    fs::remove_dir_all(home).unwrap();
}

/// The pause between rounds is covered by the same handler: an interrupt
/// there exits 4 with the round that just finished.
///
/// Driven by the "waiting for" line rather than by a sleep, for the reason
/// the watch test gives: a fixed wait long enough on an idle machine is not
/// long enough on a busy one.
#[test]
fn a_wait_interrupted_between_rounds_exits_four_with_the_last_round() {
    use std::io::{BufRead as _, Read as _};

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .args(["ping", "--on", "ghost1", "--wait", "120s"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start the wait");
    let pid = child.id();
    let watchdog = Watchdog::arm(pid, time::Duration::from_secs(30));

    let mut err = BufReader::new(child.stderr.take().expect("stderr was piped"));
    let mut line = String::new();
    loop {
        line.clear();
        let read = err.read_line(&mut line).expect("stderr closed");
        assert!(read > 0, "the wait ended before it said it was waiting");
        if line.starts_with("waiting for ghost1") {
            break;
        }
    }

    let interrupted = Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .expect("failed to signal the wait");
    assert!(interrupted.success(), "the signal was not delivered");

    // Ping answers render on stdout; waiting and summary narration stay on
    // stderr. Both pipes are drained so the child cannot block on a full pipe.
    let mut rest = String::new();
    let _ = err.read_to_string(&mut rest);
    let mut out = String::new();
    let _ = child
        .stdout
        .take()
        .expect("stdout was piped")
        .read_to_string(&mut out);
    let status = watchdog.disarm_and_wait(&mut child);
    assert_eq!(
        status.code(),
        Some(4),
        "an interrupted wait is `Cancelled`: {out} {rest}"
    );
    assert!(
        out.lines().any(|line| line.starts_with("ghost1: ")),
        "the last round's answer row is on stdout: {out:?}"
    );
    assert!(
        rest.contains("1 host(s): 0 ok, 0 failed, 1 unreachable"),
        "the ping summary remains stderr narration: {rest:?}"
    );
}

/// `history --prune` says what it would delete and deletes nothing.
#[test]
fn a_prune_without_yes_leaves_every_file_exactly_as_it_was() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-prune-cli-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let state = dir.join("spacedeck");
    fs::create_dir_all(&state).unwrap();

    // Written through the type that reads them, so the fixture cannot drift
    // from the record shape the way a hand-written line does.
    let trail = state.join("audit.jsonl");
    let log = AuditLog::at(trail.clone());
    let now_ms = ring::now_unix_ms();
    let mut old = AuditEntry::new(Face::Cli, "run").on("@work").argv(["true"]);
    old.at_unix_ms = now_ms - 200 * 86_400_000;
    let mut recent = AuditEntry::new(Face::Cli, "run")
        .on("@work")
        .argv(["false"]);
    recent.at_unix_ms = now_ms - 86_400_000;
    log.append(&old).unwrap();
    log.append(&recent).unwrap();
    let before = fs::read_to_string(&trail).unwrap();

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
        fs::read_to_string(&trail).unwrap(),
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
    let after = fs::read_to_string(&trail).unwrap();
    assert!(!after.contains(&old.id), "{after}");
    assert!(after.contains(&kept), "{after}");

    let _ = fs::remove_dir_all(&dir);
}

/// A trail past the read budget is refused by `history`, which names the
/// prune as the way back, and the prune itself brings it under the budget.
#[test]
fn an_oversized_trail_names_the_prune_and_the_prune_recovers_it() {
    use std::io::Write as _;

    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-oversized-trail-cli-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let state = dir.join("spacedeck");
    fs::create_dir_all(&state).unwrap();
    let trail = state.join("audit.jsonl");
    let now_ms = ring::now_unix_ms();
    let mut old = AuditEntry::new(Face::Cli, "run").on("@work").argv(["true"]);
    old.at_unix_ms = now_ms - 200 * 86_400_000;
    let old_line = serde_json::to_string(&old).unwrap() + "\n";
    let mut recent = AuditEntry::new(Face::Cli, "run")
        .on("@work")
        .argv(["false"]);
    recent.at_unix_ms = now_ms - 86_400_000;
    {
        let mut file = BufWriter::new(File::create(&trail).unwrap());
        let budget = usize::try_from(statedir::MAX_STATE_READ_BYTES).unwrap();
        for _ in 0..=budget / old_line.len() {
            file.write_all(old_line.as_bytes()).unwrap();
        }
        writeln!(file, "{}", serde_json::to_string(&recent).unwrap()).unwrap();
    }

    let out = spacedeck_with_state(&dir, &["history", "--all-actors"]);
    assert!(!out.status.success());
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("read budget"), "{said}");
    assert!(said.contains("history --prune --older-than"), "{said}");

    let out = spacedeck_with_state(
        &dir,
        &["history", "--prune", "--older-than", "90d", "--yes"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = spacedeck_with_state(&dir, &["--json", "history", "--all-actors"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let listed = stdout(&out);
    assert!(listed.contains(&recent.id), "{listed}");
    assert!(!listed.contains(&old.id), "{listed}");

    let _ = fs::remove_dir_all(&dir);
}

/// Parses the one `--json` document a failing or listing verb printed.
fn json_body(out: &Output) -> serde_json::Value {
    serde_json::from_str(stdout(out).trim())
        .unwrap_or_else(|e| panic!("not one JSON document ({e}): {out:?}"))
}

#[test]
fn a_cancel_that_could_not_ask_any_host_is_unreachable_not_nothing_to_cancel() {
    // Every host running the manifest being down said "nothing to
    // cancel" (exit 2, `not_found`) while the jobs kept running. A host that
    // could not be asked is `unreachable`, exit 3, and the sentence names it.
    let out = spacedeck(&[
        "--json",
        "cancel",
        "--manifest",
        "sweep",
        "--on",
        "ghost[1-2]",
    ]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["command"], "cancel", "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("ghost1") && error.contains("ghost2"),
        "{body}"
    );
    // Two hosts did not answer, so there is no one host to name.
    assert!(body.get("host").is_none(), "{body}");

    // One host: named in the class too, with the transport's retry verdict.
    let out = spacedeck(&["--json", "cancel", "--manifest", "sweep", "--on", "ghost1"]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["host"], "ghost1", "{body}");
    assert!(body["retryable"].is_boolean(), "{body}");
}

#[test]
fn a_cancel_plan_that_could_not_see_any_host_is_unreachable() {
    let out = spacedeck(&[
        "--json",
        "cancel",
        "--all-mine",
        "--plan",
        "--on",
        "ghost[1-2]",
    ]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
}

#[test]
fn a_resume_without_configured_authority_is_refused_before_host_search() {
    // Coordinated discovery requires a pinned authority. The shared
    // fixture deliberately has none, so this must remain a typed usage refusal
    // rather than being classified as an unreachable search or missing run.
    let out = spacedeck(&["--json", "resume", "sweep", "--on", "ghost[1-2]"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["command"], "resume", "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("configured coordinated-run authority"),
        "{body}"
    );
}

#[test]
fn resume_rejects_a_noncanonical_run_id_before_contacting_hosts() {
    let run_id = "A".repeat(64);
    let out = spacedeck(&["--json", "resume", "sweep", "--run-id", &run_id]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["command"], "resume", "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("--run-id"),
        "{body}"
    );
}

#[test]
fn a_new_submit_without_pinned_authority_is_refused_before_host_contact() {
    let dir = state_dir().join("submit-without-authority");
    fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("sweep.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"authority-required\"\non = \"edge\"\n\n[job]\ncommand = [\"true\"]\n",
    )
    .unwrap();

    let out = spacedeck_with_state(&dir, &["--json", "submit", manifest.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["command"], "submit", "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("coordinated-run authority"),
        "{body}"
    );
}

#[test]
fn a_listing_that_reached_no_host_is_not_ok() {
    // Exit 3 beside `ok: true` told a reader of the body that an empty
    // list was a complete one. `status`, `ping` and `run` already say false.
    for verb in ["jobs", "sessions"] {
        let out = spacedeck(&["--json", verb, "--on", "ghost[1-2]"]);
        assert_eq!(out.status.code(), Some(3), "{verb}: {out:?}");
        let body = json_body(&out);
        assert_eq!(body["ok"], false, "{verb}: {body}");
        assert_eq!(body["command"], verb, "{body}");
        assert_eq!(body["summary"]["unreachable"], 2, "{verb}: {body}");
        if verb != "jobs" {
            continue;
        }
        // A listing names its incomplete reads, so the count alone
        // never has to be matched against the inventory to learn which host
        // to look at. The row is `cancel --plan`'s unanswered row; a `.invalid`
        // address never connects, which the transport calls retryable.
        let rows = body["unreachable"].as_array().expect("unreachable rows");
        let hosts: Vec<_> = rows.iter().map(|row| row["host"].clone()).collect();
        assert_eq!(hosts, ["ghost1", "ghost2"], "{body}");
        for row in rows {
            let fields = row.as_object().expect("an unreachable row is an object");
            assert_eq!(fields.len(), 3, "{row}");
            let error = row["error"].as_str().expect("error is a string");
            assert!(!error.is_empty(), "{row}");
            assert_eq!(row["retryable"], true, "{row}");
        }
    }
}

#[test]
fn a_jobs_listing_that_reached_some_hosts_names_only_the_others() {
    // The case a count could not explain: one host answers with
    // nothing running and one cannot be reached. The listing succeeds, its
    // empty answer covers only the host it read, and the missing host is
    // named with its reason. The answering host is the local shell under a
    // private state root, so nothing leaves this machine.
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-cli-partial-jobs-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let root = dir.join("target-state");
    fs::create_dir_all(&root).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        for private in [&dir, &root] {
            fs::set_permissions(private, Permissions::from_mode(0o700)).unwrap();
        }
    }
    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            // A wide read deadline: the local read is the one under test,
            // and a loaded machine must not turn it into a second gap.
            "[defaults]\nconnect_timeout = \"2s\"\ntelemetry_timeout = \"60s\"\n\n\
             [hosts.local]\nlocal = true\nslots = 1\nstate_root = {:?}\n\n\
             [hosts.ghost1]\naddr = \"ghost1.invalid\"\n",
            root.to_str().unwrap()
        ),
    )
    .unwrap();
    let jobs = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        private_env().apply(&mut command);
        command
            .env("SPACEDECK_CONFIG", &config)
            .env("XDG_STATE_HOME", dir.join("state"))
            .args(args)
            .output()
            .expect("failed to run the spacedeck binary")
    };

    let out = jobs(&["--json", "jobs", "--on", "local,ghost1"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"], serde_json::json!([]), "{body}");
    assert_eq!(body["summary"]["unreachable"], 1, "{body}");
    let rows = body["unreachable"].as_array().expect("unreachable rows");
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(rows[0]["host"], "ghost1", "{body}");
    assert_eq!(rows[0]["retryable"], true, "{body}");

    let out = jobs(&["jobs", "--on", "local,ghost1"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    assert!(text.contains("no active jobs"), "{text}");
    assert!(text.contains("1 of 2 host(s) unreachable"), "{text}");
    assert!(
        text.lines().any(|line| line.starts_with("  ghost1: ")),
        "{text}"
    );
    assert!(!text.contains("  local: "), "{text}");
    let _ = fs::remove_dir_all(&dir);
}

/// Runs the binary with a bearer token in the environment and kills it if it
/// outlives `deadline`, so a regression that serves instead of refusing fails
/// the test rather than hanging the suite.
fn spacedeck_with_serve_env(
    env: &[(&str, &str)],
    args: &[&str],
    deadline: time::Duration,
) -> Option<Output> {
    let state = state_dir();
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    command
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state)
        .env("XDG_CONFIG_HOME", state.join("config"))
        .env("XDG_CACHE_HOME", state.join("cache"))
        .env_remove("SPACEDECK_SERVE_TOKEN")
        .env_remove("SPACEDECK_SERVE_READONLY_TOKEN")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in env {
        command.env(name, value);
    }
    let mut child = command.args(args).spawn().unwrap();
    let started = Instant::now();
    loop {
        if child.try_wait().unwrap().is_some() {
            return Some(child.wait_with_output().unwrap());
        }
        if started.elapsed() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        thread::sleep(time::Duration::from_millis(20));
    }
}

#[test]
fn a_remote_cockpit_refuses_an_environment_token_that_differs_from_its_flag() {
    // The environment used to win silently, so the local mutating token
    // went to whatever server `--remote` named. A listener stands in for that
    // server; it must never see a connection.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let out = spacedeck_with_serve_env(
        &[("SPACEDECK_SERVE_TOKEN", "LOCAL-FULL-TOKEN")],
        &[
            "tui",
            "--remote",
            &url,
            "--token",
            "token-for-the-other-server",
        ],
        time::Duration::from_secs(20),
    )
    .expect("tui --remote with two different tokens should exit, not run");
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("SPACEDECK_SERVE_TOKEN"), "{stderr}");
    assert!(stderr.contains("--token"), "{stderr}");
    assert!(stderr.contains("differ"), "{stderr}");
    assert!(!stderr.contains("LOCAL-FULL-TOKEN"), "{stderr}");
    assert!(!stderr.contains("token-for-the-other-server"), "{stderr}");
    assert!(
        matches!(listener.accept(), Err(ref e) if e.kind() == ErrorKind::WouldBlock),
        "the remote server was contacted"
    );

    // The same value both ways is not a conflict: resolution goes on to the
    // next check, which without a terminal is the terminal one.
    let out = spacedeck_with_serve_env(
        &[("SPACEDECK_SERVE_TOKEN", "same-token")],
        &["tui", "--remote", &url, "--token", "same-token"],
        time::Duration::from_secs(20),
    )
    .expect("tui --remote without a terminal should exit");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("terminal"), "{stderr}");
    assert!(!stderr.contains("differ"), "{stderr}");
}

#[test]
fn serve_refuses_an_environment_token_that_differs_from_its_flag_before_binding() {
    // `serve --token X` with the environment set used to serve the
    // environment's token without a word. `127.0.0.1:0` would bind, so a
    // regression runs until the deadline instead of exiting 2.
    let cases: [(&str, &str, &str); 2] = [
        ("SPACEDECK_SERVE_TOKEN", "--token", "--readonly-token"),
        (
            "SPACEDECK_SERVE_READONLY_TOKEN",
            "--readonly-token",
            "--token",
        ),
    ];
    for (env_name, flag, other_flag) in cases {
        let other_value = format!("other-flag-value-{other_flag}");
        let out = spacedeck_with_serve_env(
            &[(env_name, "ENV-SECRET-VALUE")],
            &[
                "serve",
                "--addr",
                "127.0.0.1:0",
                flag,
                "FLAG-SECRET-VALUE",
                other_flag,
                &other_value,
            ],
            time::Duration::from_secs(20),
        )
        .unwrap_or_else(|| panic!("serve with a differing {env_name} and {flag} kept running"));
        assert_eq!(out.status.code(), Some(2), "{env_name}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(env_name), "{stderr}");
        assert!(stderr.contains(flag), "{stderr}");
        assert!(stderr.contains("differ"), "{stderr}");
        assert!(!stderr.contains("ENV-SECRET-VALUE"), "{stderr}");
        assert!(!stderr.contains("FLAG-SECRET-VALUE"), "{stderr}");
        assert!(!String::from_utf8_lossy(&out.stdout).contains("serving on"));
    }
}

#[test]
fn serve_refuses_a_read_only_token_equal_to_the_full_one_before_binding() {
    // Equal tokens would answer the read-only one with the full
    // grant. `127.0.0.1:0` would bind, so a regression runs until the
    // deadline instead of exiting 2.
    let out = spacedeck_with_serve_env(
        &[("SPACEDECK_SERVE_TOKEN", "SHARED-SECRET-VALUE")],
        &[
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--readonly-token",
            "SHARED-SECRET-VALUE",
        ],
        time::Duration::from_secs(20),
    )
    .expect("serve with equal tokens kept running");
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("the read-only token is the same string as the full one"),
        "{stderr}"
    );
    assert!(!stderr.contains("SHARED-SECRET-VALUE"), "{stderr}");
    assert!(!stderr.contains("serving on"), "{stderr}");
}

#[test]
fn serve_refuses_a_malformed_mcp_origin_before_binding() {
    // An origin with a path could never equal what a browser sends, so
    // it would admit nothing while looking configured.
    let out = spacedeck_with_serve_env(
        &[("SPACEDECK_SERVE_TOKEN", "SERVE-SECRET-VALUE")],
        &[
            "serve",
            "--addr",
            "127.0.0.1:0",
            "--mcp-origin",
            "https://deck.example/",
        ],
        time::Duration::from_secs(20),
    )
    .expect("serve with a malformed origin kept running");
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("`https://deck.example/` is not an origin"),
        "{stderr}"
    );
    assert!(!stderr.contains("serving on"), "{stderr}");
}

// --- and the CLI usability review ----------

/// A scratch directory of this test's own, removed when the test passes
/// and kept for inspection when it fails.
fn scratch(name: &str) -> ScratchDir {
    ScratchDir::new(&format!("usab-{name}"))
}

#[test]
fn run_flags_between_the_set_and_the_command_are_spacedecks() {
    // `run nas --json uptime` handed `--json` to the remote
    // shell and printed prose; the documented drift example sent `--diff --`.
    let out = spacedeck(&["run", "ghost1", "--json", "--plan", "uptime"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body = json_body(&out);
    assert_eq!(
        body["plan"]["argv"],
        serde_json::json!(["uptime"]),
        "{body}"
    );

    let out = spacedeck(&[
        "--json",
        "run",
        "@work",
        "--diff",
        "--plan",
        "--",
        "cat",
        "/etc/os-release",
    ]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        json_body(&out)["plan"]["argv"],
        serde_json::json!(["cat", "/etc/os-release"])
    );

    // A value-taking flag, in both spellings, and a flag before the set too.
    let out = spacedeck(&[
        "run",
        "--plan",
        "ghost1",
        "--timeout",
        "3s",
        "--cwd=/tmp",
        "--json",
        "true",
    ]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(json_body(&out)["plan"]["argv"], serde_json::json!(["true"]));
}

#[test]
fn a_command_that_starts_with_a_dash_goes_after_the_separator() {
    // `run nas -- --json` still sends `--json` to the host.
    let out = spacedeck(&["run", "ghost1", "--plan", "--", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    assert!(text.contains("[0] \"--json\""), "{text}");

    // Words after the command word are the command's, flags or not.
    let out = spacedeck(&[
        "--json", "run", "ghost1", "--plan", "echo", "--json", "--plan",
    ]);
    assert_eq!(
        json_body(&out)["plan"]["argv"],
        serde_json::json!(["echo", "--json", "--plan"])
    );

    // A dash word that is not a `run` flag is refused, not sent.
    let out = spacedeck(&["--json", "run", "ghost1", "--plan", "--dif", "x"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("spacedeck run ghost1 -- --dif"),
        "{body}"
    );
}

#[test]
fn a_misspelt_flag_in_the_set_position_is_not_offered_the_allowlist_bypass() {
    let out = spacedeck(&["--json", "run", "--stram", "@all", "uptime"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(error.contains("--stram"), "{body}");
    assert!(!error.contains("--unsafe-any-host"), "{body}");

    // A bare command word as the set does not echo itself as both halves.
    let out = spacedeck(&["run", "uptime"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("spacedeck run <set> uptime"), "{stderr}");
}

#[test]
fn an_unknown_host_is_pointed_at_the_inventory_before_the_override() {
    let out = spacedeck(&["--json", "run", "stranger", "--plan", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let error = json_body(&out)["error"].as_str().unwrap().to_owned();
    let inventory = error.find("[hosts.\"stranger\"]").expect(&error);
    let bypass = error.find("--unsafe-any-host").expect(&error);
    assert!(inventory < bypass, "{error}");
}

#[test]
fn refusals_carry_the_code_the_contract_names() {
    // (argv, exit, code): .
    let missing =
        spacedeck_test_support::scratch_root().join("spacedeck-usab-no-such-manifest.toml");
    let cases: &[(&[&str], i32, &str)] = &[
        (&["--json", "sync", "nope", "--plan"], 2, "not_found"),
        (&["--json", "job", "nonsense"], 2, "invalid_arguments"),
        (
            &["--json", "job", "sd-01M1EGZZZZZZZZZZZZZZZZZZZZZ"],
            2,
            "invalid_arguments",
        ),
        (&["--json", "peek", "stranger/x"], 2, "unknown_host"),
        (&["--json", "attach", "stranger"], 2, "unknown_host"),
        (
            &["--json", "submit", missing.to_str().unwrap(), "--plan"],
            2,
            "not_found",
        ),
    ];
    for (argv, exit, code) in cases {
        let out = spacedeck(argv);
        assert_eq!(out.status.code(), Some(*exit), "{argv:?}: {out:?}");
        let body = json_body(&out);
        assert_eq!(body["code"], *code, "{argv:?}: {body}");
    }
}

#[test]
fn a_missing_or_broken_inventory_is_classified_and_its_hint_keeps_the_config_flag() {
    let dir = scratch("inventory");
    let path = dir.join("alt fleet.toml");
    let out = spacedeck(&["--json", "--config", path.to_str().unwrap(), "status"]);
    assert_eq!(out.status.code(), Some(2));
    let body = json_body(&out);
    assert_eq!(body["code"], "not_found", "{body}");
    let error = body["error"].as_str().unwrap();
    // The suggested command writes the file that was asked about.
    assert!(
        error.contains(&format!(
            "spacedeck --config '{}' config init --write",
            path.display()
        )),
        "{error}"
    );

    fs::write(&path, "[hosts.a]\ntagz = []\n").unwrap();
    let out = spacedeck(&["--json", "--config", path.to_str().unwrap(), "status"]);
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(json_body(&out)["code"], "invalid_arguments");
}

#[test]
fn a_gang_plan_that_reached_no_candidate_is_unreachable_not_a_bad_manifest() {
    let dir = scratch("gang");
    let manifest = dir.join("gang.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"g\"\nkind = \"gang\"\nworkers = 2\non = \"ghost[1-2]\"\n\
         coord_port = 7000\n\n[job]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    let out = spacedeck(&["--json", "submit", manifest.to_str().unwrap(), "--plan"]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["retryable"], true, "{body}");
}

#[test]
fn copy_fetch_and_wake_take_the_set_as_a_flag_too() {
    let word = spacedeck(&[
        "--json",
        "copy",
        "@work",
        "/etc/hostname",
        "~/tmp",
        "--plan",
    ]);
    let flag = spacedeck(&[
        "--json",
        "copy",
        "--on",
        "@work",
        "/etc/hostname",
        "~/tmp",
        "--plan",
    ]);
    assert_eq!(word.status.code(), Some(0), "{word:?}");
    assert_eq!(stdout(&word), stdout(&flag));

    let word = spacedeck(&["--json", "fetch", "ghost1", "~/x", "/tmp/y", "--plan"]);
    let flag = spacedeck(&[
        "--json", "fetch", "--on", "ghost1", "~/x", "/tmp/y", "--plan",
    ]);
    assert_eq!(word.status.code(), Some(0), "{word:?}");
    assert_eq!(stdout(&word), stdout(&flag));

    // `ghost1` has no `mac`, so both are refused before any packet is sent.
    let word = spacedeck(&["--json", "wake", "ghost1"]);
    let flag = spacedeck(&["--json", "wake", "--on", "ghost1"]);
    assert_eq!(word.status.code(), Some(2), "{word:?}");
    assert_eq!(stdout(&word), stdout(&flag));
}

#[test]
fn a_copy_plan_names_a_local_source_that_is_not_there() {
    let missing = spacedeck_test_support::scratch_root().join("spacedeck-usab-missing-source");
    let out = spacedeck(&[
        "--json",
        "copy",
        "ghost1",
        missing.to_str().unwrap(),
        "~/dst",
        "--plan",
    ]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        json_body(&out)["missing_sources"],
        serde_json::json!([missing.to_str().unwrap()])
    );
    let out = spacedeck(&[
        "copy",
        "ghost1",
        missing.to_str().unwrap(),
        "~/dst",
        "--plan",
    ]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("does not exist"));
}

#[test]
fn duration_flags_take_a_unit_or_bare_seconds() {
    // Resolution fails on the unknown group after the flags parsed, so the
    // JSON refusal proves `10s` and `2s` were accepted; clap's own error is
    // plain text on stderr.
    for argv in [
        &[
            "--json",
            "cancel",
            "sd-01M1EGR1",
            "--grace",
            "10s",
            "--on",
            "@nope",
        ][..],
        &[
            "--json",
            "cancel",
            "sd-01M1EGR1",
            "--grace",
            "10",
            "--on",
            "@nope",
        ][..],
        &["--json", "watch", "g1", "--interval", "2s", "--on", "@nope"][..],
        &["--json", "watch", "g1", "--interval", "2", "--on", "@nope"][..],
    ] {
        let out = spacedeck(argv);
        assert_eq!(out.status.code(), Some(2), "{argv:?}: {out:?}");
        assert_eq!(json_body(&out)["code"], "unknown_group", "{argv:?}");
    }
}

#[test]
fn a_listing_no_host_answered_does_not_also_claim_an_empty_fleet() {
    let out = spacedeck(&["jobs", "--on", "ghost[1-2]"]);
    assert_eq!(out.status.code(), Some(3));
    let text = stdout(&out);
    assert!(!text.contains("no active jobs"), "{text}");
    assert!(text.contains("2 of 2 host(s) unreachable"), "{text}");
    // Each one by name and reason, as `cancel --plan` lists the hosts it
    // could not ask.
    for host in ["ghost1", "ghost2"] {
        let prefix = format!("  {host}: ");
        assert!(
            text.lines()
                .any(|line| line.len() > prefix.len() && line.starts_with(&prefix)),
            "{text}"
        );
    }
    // A host that could not be polled is not reported as a failed prune too.
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("could not finish pruning"), "{stderr}");

    let out = spacedeck(&["sessions", "--on", "ghost[1-2]"]);
    assert!(
        stdout(&out).is_empty(),
        "unreachable footer is narration: {}",
        stdout(&out)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("2 host(s) unreachable; their sessions are not listed"),
        "the unreachable footer is stderr narration: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn every_config_listing_keeps_the_json_contract_and_all_is_a_set() {
    let out = spacedeck(&["--json", "config", "profiles"]);
    assert_eq!(out.status.code(), Some(0));
    let body = json_body(&out);
    assert_eq!(body["command"], "config profiles");
    assert_eq!(body["profiles"], serde_json::json!([]));

    let body = json_body(&spacedeck(&["--json", "config", "print"]));
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["ok"], true);
    assert_eq!(body["command"], "config print");
    assert!(
        body["config"]["hosts"].is_object() || body["config"]["hosts"].is_array(),
        "{body}"
    );

    let body = json_body(&spacedeck(&["--json", "config", "sets"]));
    assert_eq!(body["groups"][0], "all", "{body}");
    assert!(
        stdout(&spacedeck(&["config", "sets"]))
            .lines()
            .any(|l| l == "@all")
    );
}

#[test]
fn status_help_lists_only_the_flags_status_accepts() {
    let status = stdout(&spacedeck(&["status", "--help"]));
    for flag in ["--idle", "--procs", "--idle-threshold"] {
        assert!(!status.contains(flag), "{flag}: {status}");
    }
    assert!(status.contains("--last"), "{status}");
    let gpus = stdout(&spacedeck(&["gpus", "--help"]));
    assert!(
        gpus.contains("--idle") && gpus.contains("--procs"),
        "{gpus}"
    );
    assert!(!gpus.contains("--last"), "{gpus}");
    assert!(!gpus.contains("spacedeck status @work"), "{gpus}");
}

#[test]
fn schema_examples_for_the_session_verbs_name_both_halves() {
    let body = json_body(&spacedeck(&["schema"]));
    let verbs = body["verbs"].as_array().unwrap();
    let example = |name: &str| {
        verbs
            .iter()
            .find(|v| v["name"] == name)
            .unwrap_or_else(|| panic!("{name}"))["example"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(example("peek").contains("<host>/<session>"));
    assert!(example("watch-session").contains("<host>/<session>"));
    let shell = verbs.iter().find(|v| v["name"] == "shell").unwrap();
    assert_eq!(shell["output"]["kind"], "json", "{shell}");
}

#[test]
fn config_init_follows_includes_and_keeps_bastions_and_negations_out_of_all() {
    let home = scratch("init-include");
    let ssh = home.join(".ssh");
    fs::create_dir_all(ssh.join("config.d")).unwrap();
    fs::write(
        ssh.join("config.d/extra"),
        "Host pi\n    HostName 192.0.2.50\n",
    )
    .unwrap();
    fs::write(
        ssh.join("config"),
        "Include config.d/*\n\nHost bastion\n    HostName 192.0.2.1\n\n\
         Host queue1\n    ProxyJump bastion\n\nHost web1 !web-prod\n    User deploy\n",
    )
    .unwrap();
    let config = home.join("config.toml");
    let out = spacedeck_check(&home, &config, &["config", "init"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    assert!(text.contains("[hosts.\"pi\"]\naddr = \"pi\""), "{text}");
    let bastion = text.split("[hosts.\"bastion\"]").nth(1).unwrap();
    let bastion = bastion.split("[hosts.").next().unwrap();
    assert!(bastion.contains("tags = [\"no-exec\"]"), "{bastion}");
    assert!(text.contains("# skipped: \"!web-prod\""), "{text}");

    // `config check` recognises the included alias rather than calling it an
    // unknown bare name.
    fs::write(&config, "[hosts.pi]\naddr = \"pi\"\n").unwrap();
    let out = spacedeck_check(&home, &config, &["config", "check", "--no-probe"]);
    assert!(
        !stdout(&out).contains("neither an ~/.ssh/config alias"),
        "{out:?}"
    );
}

/// Without `HOME` there is no user SSH configuration: `~/.ssh/config` used to
/// become the relative `.ssh/config`, read from whatever directory spacedeck
/// was started in.
#[test]
fn without_home_no_ssh_config_is_read_from_the_working_directory() {
    let cwd = scratch("no-home-cwd");
    fs::create_dir_all(cwd.join(".ssh")).unwrap();
    fs::write(
        cwd.join(".ssh/config"),
        "Host planted\n    HostName 192.0.2.9\n",
    )
    .unwrap();
    let init = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env_remove("HOME")
        .env("SPACEDECK_CONFIG", cwd.join("config.toml"))
        .env("XDG_STATE_HOME", cwd.join("state"))
        .current_dir(&cwd)
        .args(["config", "init"])
        .output()
        .expect("failed to run the spacedeck binary");

    assert!(!stdout(&init).contains("planted"), "{init:?}");
    assert!(!init.status.success(), "{init:?}");
    assert!(
        String::from_utf8_lossy(&init.stderr).contains("--ssh-config <PATH>"),
        "{init:?}"
    );
}

/// An empty or relative `HOME` is no home: `~/x` used to become `/x` (or a
/// path under the working directory) and the plan went ahead with it.
#[test]
fn a_sync_source_under_tilde_is_refused_without_an_absolute_home() {
    let dir = scratch("sync-tilde-home");
    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            "{CONFIG}\n[sync.tilde]\ndirection = \"push\"\nsources = [\"~/x\"]\nto = \"@work:~/sync-target\"\n"
        ),
    )
    .unwrap();
    for home in ["", "relative"] {
        let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
            .env("HOME", home)
            .env("SPACEDECK_CONFIG", &config)
            .env("XDG_STATE_HOME", dir.join("state"))
            .current_dir(&dir)
            .args(["sync", "tilde", "--on", "edge", "--plan"])
            .output()
            .expect("failed to run the spacedeck binary");
        assert!(!out.status.success(), "HOME={home:?}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("HOME is unavailable for ~ expansion"),
            "HOME={home:?}: {out:?}"
        );
    }
}

#[test]
fn config_check_refuses_a_port_in_addr_and_a_large_import_says_how_to_raise_the_cap() {
    let (home, config) = check_fixture("host-port", "[hosts.nas]\naddr = \"192.0.2.1:2222\"\n");
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    assert_eq!(json_body(&out)["verdict"], "fail");
    let out = spacedeck_check(&home, &config, &["config", "check", "--no-probe"]);
    let text = stdout(&out);
    assert!(
        text.contains("carries a port") && text.contains("Port 2222"),
        "{text}"
    );

    // A bare IPv6 literal has colons and no port.
    fs::write(&config, "[hosts.v6]\naddr = \"2001:db8::1\"\n").unwrap();
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_ne!(json_body(&out)["verdict"], "fail");

    let ssh = home.join("big_ssh_config");
    let hosts = (1..=70).fold(String::new(), |mut acc, n| {
        acc.push_str("Host node");
        acc.push_str(&n.to_string());
        acc.push('\n');
        acc
    });
    fs::write(&ssh, hosts).unwrap();
    let out = spacedeck_check(
        &home,
        &config,
        &["config", "init", "--ssh-config", ssh.to_str().unwrap()],
    );
    assert!(
        stdout(&out).contains("# [limits]\n# max_hosts_per_op = 70"),
        "{out:?}"
    );
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn the_served_faces_refuse_the_allowlist_override() {
    // MCP and HTTP have no override, so accepting the global flag on
    // `mcp` or `serve` implied one. Refused before anything is bound.
    for argv in [
        &["--json", "--unsafe-any-host", "mcp", "--stdio"][..],
        &[
            "--json",
            "--unsafe-any-host",
            "serve",
            "--addr",
            "127.0.0.1:0",
        ][..],
    ] {
        let out = spacedeck_with_serve_env(&[], argv, time::Duration::from_secs(20))
            .unwrap_or_else(|| panic!("{argv:?} kept running"));
        assert_eq!(out.status.code(), Some(2), "{argv:?}: {out:?}");
        let body = json_body(&out);
        assert_eq!(body["code"], "invalid_arguments", "{body}");
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("--unsafe-any-host")
        );
    }
}

// --- Review cycle 1 --------------------------------------------------------

#[test]
fn a_prune_window_without_a_unit_is_refused_rather_than_read_as_seconds() {
    // `--older-than` defaults to `90d`; `--older-than 90 --yes` read as ninety
    // seconds deleted every record older than a minute and a half.
    let dir = scratch("prune-unit");
    for window in ["90", "1"] {
        let out = spacedeck_with_state(&dir, &["history", "--prune", "--older-than", window]);
        assert_eq!(out.status.code(), Some(2), "{window}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains(&format!("{window}d")), "{stderr}");
    }
    // `gpus --idle` is written in hours and days, and has no seconds default
    // either.
    let out = spacedeck_with_state(&dir, &["--json", "gpus", "--idle", "24"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert!(json_body(&out)["error"].as_str().unwrap().contains("unit"));

    // The dry-run sentence names the window with its unit.
    let out = spacedeck_with_state(&dir, &["history", "--prune", "--older-than", "90d"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        stdout(&out).contains("older than 90 days"),
        "{}",
        stdout(&out)
    );
}

#[test]
fn with_on_a_dash_command_still_needs_the_separator() {
    let out = spacedeck(&[
        "--json", "run", "--on", "ghost1", "--plan", "--dif", "uptime",
    ]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("-- --dif"),
        "{body}"
    );

    let out = spacedeck(&["--json", "run", "--on", "ghost1", "--plan", "--", "--dif"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        json_body(&out)["plan"]["argv"],
        serde_json::json!(["--dif"])
    );
}

#[test]
fn a_spacedeck_flag_after_the_command_word_is_sent_and_said_to_be() {
    let out = spacedeck(&["run", "--plan", "ghost1", "uptime", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(stdout(&out).contains("[1] \"--json\""), "{}", stdout(&out));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("--json") && stderr.contains("before the command"),
        "{stderr}"
    );

    // Under `--json` stdout stays one document and nothing is added to it.
    let out = spacedeck(&["--json", "run", "--plan", "ghost1", "uptime", "--stream"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        json_body(&out)["plan"]["argv"],
        serde_json::json!(["uptime", "--stream"])
    );
}

#[test]
fn a_misplaced_on_or_a_flag_missing_its_value_is_named() {
    let out = spacedeck(&["--json", "run", "ghost1", "--on", "ghost1", "uptime"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let error = json_body(&out)["error"].as_str().unwrap().to_owned();
    assert!(error.contains("--on names the host set"), "{error}");
    assert!(!error.contains("-- --on"), "{error}");

    let out = spacedeck(&["--json", "run", "ghost1", "--timeout", "uptime"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let error = json_body(&out)["error"].as_str().unwrap().to_owned();
    assert!(error.contains("--timeout"), "{error}");
}

#[test]
fn one_broken_include_does_not_hide_the_hosts_other_files_define() {
    let home = scratch("include-broken");
    let ssh = home.join(".ssh");
    fs::create_dir_all(ssh.join("real")).unwrap();
    fs::write(ssh.join("real/r1"), "Host r1\n    HostName 192.0.2.60\n").unwrap();
    fs::write(
        ssh.join("config"),
        "Include real/*\nInclude nothere\nHost m3\n    HostName 192.0.2.61\n",
    )
    .unwrap();
    let config = home.join("config.toml");
    let out = spacedeck_check(&home, &config, &["config", "init"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    assert!(text.contains("[hosts.\"r1\"]"), "{text}");
    assert!(text.contains("[hosts.\"m3\"]"), "{text}");
    assert!(text.contains("nothere"), "{text}");
    assert!(text.contains("will not connect"), "{text}");

    // A zoned link-local address is an address, not an unknown bare name.
    fs::write(ssh.join("config"), "Host m3\n").unwrap();
    fs::write(&config, "[hosts.ll]\naddr = \"fe80::1%eth0\"\n").unwrap();
    let out = spacedeck_check(&home, &config, &["config", "check", "--no-probe"]);
    assert!(
        !stdout(&out).contains("neither an ~/.ssh/config alias"),
        "{out:?}"
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
}

// --- Review cycle 2 --------------------------------------------------------

#[test]
fn malformed_flag_values_are_invalid_arguments() {
    let dir = scratch("codes-r2");
    let missing = dir.join("no-such-script.sh");
    let cases: &[&[&str]] = &[
        &["--json", "history", "--prune", "--older-than", "90"],
        &["--json", "gpus", "@all", "--idle", "24"],
        &[
            "--json",
            "run",
            "ghost1",
            "--timeout",
            "5x",
            "--plan",
            "uptime",
        ],
        &["--json", "ping", "ghost1", "--wait", "soon"],
        &[
            "--json",
            "jobs",
            "--on",
            "ghost1",
            "--watch",
            "--interval",
            "soon",
        ],
        &[
            "--json",
            "status",
            "ghost1",
            "--watch",
            "--interval",
            "soon",
        ],
        &[
            "--json",
            "run",
            "ghost1",
            "--script",
            missing.to_str().unwrap(),
        ],
        &[
            "--json",
            "run",
            "ghost1",
            "--env",
            "SPACEDECK_TEST_SURELY_UNSET",
            "--plan",
            "true",
        ],
    ];
    for argv in cases {
        let out = spacedeck_with_state(&dir, argv);
        assert_eq!(out.status.code(), Some(2), "{argv:?}: {out:?}");
        assert_eq!(json_body(&out)["code"], "invalid_arguments", "{argv:?}");
    }
}

#[test]
fn the_trailing_flag_note_is_on_stderr_with_or_without_json() {
    for json in [false, true] {
        let mut argv = vec!["run", "--plan", "ghost1", "uptime", "--plan"];
        if json {
            argv.insert(0, "--json");
        }
        let out = spacedeck(&argv);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("part of the remote command"),
            "json={json}: {stderr}"
        );
        if json {
            // stdout is still exactly one document.
            assert_eq!(
                json_body(&out)["plan"]["argv"],
                serde_json::json!(["uptime", "--plan"])
            );
        } else {
            assert!(!stdout(&out).contains("part of the remote command"));
        }
    }
}

#[test]
fn an_unreadable_include_is_a_warning_that_nothing_will_connect() {
    let home = scratch("include-warn");
    let ssh = home.join(".ssh");
    fs::create_dir_all(&ssh).unwrap();
    fs::write(
        ssh.join("config"),
        "Include nothere\nHost nas2\n    HostName 127.0.0.1\n    Port 1\n",
    )
    .unwrap();
    let config = home.join("config.toml");
    let out = spacedeck_check(&home, &config, &["config", "init"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        stdout(&out).contains("will not connect"),
        "{}",
        stdout(&out)
    );

    fs::write(&config, "[hosts.nas2]\naddr = \"nas2\"\n").unwrap();
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    assert_eq!(json_body(&out)["verdict"], "warn");
    let out = spacedeck_check(&home, &config, &["config", "check", "--no-probe"]);
    let text = stdout(&out);
    assert!(
        text.contains("nothere") && text.contains("will not connect"),
        "{text}"
    );
}

#[test]
fn a_cancel_that_cannot_see_its_host_names_the_canonical_id() {
    let out = spacedeck(&[
        "--json",
        "cancel",
        "sd-01m1egr1yhkyjp90vw9kk3ds2k",
        "--plan",
        "--on",
        "ghost1",
    ]);
    assert_eq!(out.status.code(), Some(3), "{out:?}");
    let error = json_body(&out)["error"].as_str().unwrap().to_owned();
    assert!(error.contains("sd-01M1EGR1YHKYJP90VW9KK3DS2K"), "{error}");
    assert!(!error.contains("sd-01m1egr1"), "{error}");
}

// --- Review cycle 3 --------------------------------------------------------

#[test]
fn no_trailing_flag_note_after_an_explicit_separator() {
    for argv in [
        &["run", "--plan", "ghost1", "--", "uptime", "--plan"][..],
        &["run", "--plan", "--on", "ghost1", "--", "uptime", "--plan"][..],
    ] {
        let out = spacedeck(argv);
        assert_eq!(out.status.code(), Some(0), "{argv:?}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            !stderr.contains("part of the remote command"),
            "{argv:?}: {stderr}"
        );
    }
}

#[test]
fn an_unreadable_include_is_named_in_json_config_check_and_in_doctor() {
    let home = scratch("include-json");
    let ssh = home.join(".ssh");
    fs::create_dir_all(&ssh).unwrap();
    fs::write(
        ssh.join("config"),
        "Include nothere\nHost nas2\n    HostName 127.0.0.1\n",
    )
    .unwrap();
    let config = home.join("config.toml");
    fs::write(&config, "[hosts.nas2]\naddr = \"nas2\"\n").unwrap();

    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let body = json_body(&out);
    let checks = body["checks"].as_array().expect("checks array");
    let include = checks
        .iter()
        .find(|c| c["name"] == "ssh include")
        .unwrap_or_else(|| panic!("{body}"));
    assert_eq!(include["verdict"], "warn");
    assert!(
        include["detail"].as_str().unwrap().contains("nothere"),
        "{include}"
    );

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", home.join("state"))
        .env_remove("SSH_AUTH_SOCK")
        .args(["--json", "doctor", "--no-probe"])
        .output()
        .unwrap();
    let body = json_body(&out);
    let include = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "ssh include")
        .unwrap_or_else(|| panic!("{body}"))
        .clone();
    assert_eq!(include["verdict"], "warn");
    assert!(
        include["detail"]
            .as_str()
            .unwrap()
            .contains("will not connect")
    );
}

#[cfg(unix)]
/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = path::PathBuf::from(staging);
    fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = Command::new("/usr/bin/install")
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
    fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}

/// A relative `HOME` is no home for `workflow copy --source` either: `~/snap`
/// used to become `relative/snap` under the working directory and pass the
/// snapshot check there.
#[test]
fn a_workflow_copy_source_under_tilde_ignores_a_relative_home() {
    let dir = scratch("workflow-copy-tilde-home");
    fs::create_dir_all(dir.join("relative/snap")).unwrap();
    let config = dir.join("config.toml");
    fs::write(&config, CONFIG).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", "relative")
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", dir.join("state"))
        .current_dir(&dir)
        .args(["workflow", "copy", "--on", "edge", "--lease"])
        .arg(dir.join("no-lease.json"))
        .args(["--stage", "source", "--source", "~/snap", "--destination"])
        .arg(dir.join("destination"))
        .output()
        .expect("failed to run the spacedeck binary");
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("workflow source snapshot is unavailable"),
        "{out:?}"
    );
}

/// Kills a child that outlives `limit`, so a hung verb cannot hang the suite.
///
/// The kill is by process id, so it must never run after the child was
/// reaped: the kernel may have given the id to another process by then.
/// [`Watchdog::disarm_and_wait`] is therefore the only way to reap the
/// child. It stops the timer and joins its thread first, and a watchdog
/// dropped by a failing assertion kills at once, while the child is still
/// unreaped. A detached thread used to sleep its 30 s and then signal
/// whatever held the id.
struct Watchdog {
    disarm: mpsc::Sender<()>,
    timer: JoinHandle<()>,
}

impl Watchdog {
    fn arm(pid: u32, limit: time::Duration) -> Self {
        let (disarm, disarmed) = mpsc::channel::<()>();
        let timer = thread::spawn(move || {
            // A message disarms; a timeout or a dropped sender kills.
            if disarmed.recv_timeout(limit).is_err() {
                let _ = Command::new("kill")
                    .args(["-KILL", &pid.to_string()])
                    .status();
            }
        });
        Self { disarm, timer }
    }

    fn disarm_and_wait(self, child: &mut Child) -> ExitStatus {
        let _ = self.disarm.send(());
        self.timer.join().expect("the watchdog thread panicked");
        child.wait().expect("the child did not exit")
    }
}

/// The watchdog ends a child that outlives its limit, and a disarmed one
/// leaves the child's own exit alone.
#[cfg(unix)]
#[test]
fn a_watchdog_kills_only_a_child_that_outlives_its_limit() {
    use std::os::unix::process::ExitStatusExt as _;

    let mut hung = Command::new("sleep").arg("60").spawn().unwrap();
    let watchdog = Watchdog::arm(hung.id(), time::Duration::from_millis(100));
    let started = Instant::now();
    let status = hung.wait().unwrap();
    assert_eq!(status.signal(), Some(9), "{status:?}");
    assert!(started.elapsed() < time::Duration::from_secs(30));
    drop(watchdog);

    let mut quick = Command::new("sh").args(["-c", "exit 7"]).spawn().unwrap();
    let watchdog = Watchdog::arm(quick.id(), time::Duration::from_secs(30));
    let started = Instant::now();
    let status = watchdog.disarm_and_wait(&mut quick);
    assert_eq!(status.code(), Some(7), "{status:?}");
    assert!(
        started.elapsed() < time::Duration::from_secs(20),
        "disarming joins the timer at once rather than after its limit"
    );
}

/// `sync --preview` lists exactly what the same profile then deletes, with a
/// real rsync between two local trees: an excluded destination file is
/// protected and absent from the list, an extra option that deletes excluded
/// files puts it on the list, and the preview itself changes nothing.
#[cfg(unix)]
#[test]
#[allow(clippy::too_many_lines)]
fn a_sync_preview_lists_exactly_what_the_sync_then_deletes() {
    let dir = scratch("sync-preview");
    let source = dir.join("source");
    let state = dir.join("target-state");
    fs::create_dir_all(source.join("kept")).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::write(source.join("kept").join("same.txt"), b"same").unwrap();
    fs::write(source.join("new.txt"), b"new").unwrap();
    let plant = |name: &str| {
        let destination = dir.join(name);
        fs::create_dir_all(destination.join("kept")).unwrap();
        fs::create_dir_all(destination.join("gone dir")).unwrap();
        fs::write(destination.join("kept").join("same.txt"), b"same").unwrap();
        fs::write(destination.join("stale.txt"), b"stale").unwrap();
        fs::write(destination.join("gone dir").join("inner.txt"), b"x").unwrap();
        fs::write(destination.join("keep.log"), b"log").unwrap();
        destination
    };
    let protected = plant("protected");
    let unprotected = plant("unprotected");
    let config = dir.join("config.toml");
    fs::write(
        &config,
        format!(
            "[hosts.local]\nlocal = true\nslots = 1\nstate_root = {state:?}\n\n\
             [sync.protected]\ndirection = \"push\"\nsources = [\"{source}/\"]\n\
             to = \"local:{protected}/\"\ndelete = true\nexclude = [\"*.log\"]\n\n\
             [sync.unprotected]\ndirection = \"push\"\nsources = [\"{source}/\"]\n\
             to = \"local:{unprotected}/\"\nexclude = [\"*.log\"]\n\
             rsync_args = [\"--delete-excluded\"]\n",
            source = source.display(),
            protected = protected.display(),
            unprotected = unprotected.display(),
        ),
    )
    .unwrap();
    let run = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        private_env().apply(&mut command);
        command
            .env("SPACEDECK_CONFIG", &config)
            .env("XDG_STATE_HOME", dir.join("state"))
            .args(args)
            .output()
            .expect("failed to run the spacedeck binary")
    };
    let names = |root: &Path| {
        let mut found = Vec::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(next) = pending.pop() {
            for entry in fs::read_dir(&next).unwrap() {
                let path = entry.unwrap().path();
                let name = path.strip_prefix(root).unwrap().display().to_string();
                if path.is_dir() {
                    found.push(format!("{name}/"));
                    pending.push(path);
                } else {
                    found.push(name);
                }
            }
        }
        found.sort();
        found
    };

    for (profile, destination, expected) in [
        (
            "protected",
            &protected,
            vec!["gone dir/", "gone dir/inner.txt", "stale.txt"],
        ),
        (
            "unprotected",
            &unprotected,
            vec!["gone dir/", "gone dir/inner.txt", "keep.log", "stale.txt"],
        ),
    ] {
        let before = names(destination);
        let out = run(&["--json", "sync", profile, "--preview"]);
        assert_eq!(out.status.code(), Some(0), "{profile}: {out:?}");
        let body: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(body["preview"], true, "{body}");
        assert_eq!(body["ok"], true, "{body}");
        let result = &body["results"][0];
        assert_eq!(result["host"], "local", "{body}");
        assert_eq!(result["exact"], true, "{body}");
        let mut listed: Vec<String> = result["deletions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|path| path.as_str().unwrap().to_owned())
            .collect();
        listed.sort();
        assert_eq!(listed, expected, "{profile}: {body}");
        assert_eq!(body["summary"]["deletions"], expected.len(), "{body}");
        assert_eq!(
            names(destination),
            before,
            "{profile}: a preview changes nothing"
        );

        let human = run(&["sync", profile, "--preview"]);
        assert_eq!(human.status.code(), Some(0), "{profile}: {human:?}");
        let text = stdout(&human);
        assert!(
            text.contains(&format!("local: would delete {} path(s)", expected.len())),
            "{text}"
        );
        for path in &expected {
            assert!(text.contains(&format!("  {path}\n")), "{path}: {text}");
        }

        // The sync itself removes exactly the listed paths.
        let synced = run(&["--json", "sync", profile]);
        assert_eq!(synced.status.code(), Some(0), "{profile}: {synced:?}");
        let after = names(destination);
        let removed: Vec<&String> = before.iter().filter(|name| !after.contains(name)).collect();
        assert_eq!(removed, expected, "{profile}");
        let again = run(&["--json", "sync", profile, "--preview"]);
        let body: serde_json::Value = serde_json::from_slice(&again.stdout).unwrap();
        assert_eq!(
            body["results"][0]["deletions"],
            serde_json::json!([]),
            "{body}"
        );
    }
    assert!(protected.join("keep.log").is_file());

    // Neither a plan nor a watch is a preview.
    for other in ["--plan", "--watch"] {
        let out = run(&["sync", "protected", "--preview", other]);
        assert_eq!(out.status.code(), Some(2), "{other}: {out:?}");
    }
}

/// A retention sweep that fails is said on stderr, and the listing it rode on
/// stays one valid JSON document that answers the question asked.
///
/// The host is the local shell under a private state root, so nothing leaves
/// this machine. The sweep fails on a finished directory old enough to prune
/// whose identity cannot be verified, which the prune refuses to guess at.
#[cfg(unix)]
#[test]
fn a_failed_retention_sweep_warns_and_keeps_the_listing_usable() {
    const WARNING: &str = "warning: could not finish pruning finished job directories on local";

    let dir = scratch("prune-failed");
    let root = dir.join("target-state");
    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("the local backend reads /etc/machine-id")
        .trim()
        .to_owned();
    let stale = root
        .join(&machine_id)
        .join("jobs")
        .join("sd-01M789EGA0XY0VT9YHMJJ446V6");
    fs::create_dir_all(&stale).unwrap();
    let ended = File::create(stale.join("ended")).unwrap();
    ended
        .set_modified(SystemTime::now() - time::Duration::from_secs(30 * 86_400))
        .unwrap();
    drop(ended);
    let config = dir.join("config.toml");
    let write_config = |days: u32| {
        fs::write(
            &config,
            format!(
                "[defaults]\nconnect_timeout = \"2s\"\ntelemetry_timeout = \"60s\"\n\
                 job_retention_days = {days}\n\n\
                 [hosts.local]\nlocal = true\nslots = 1\nstate_root = {:?}\n",
                root.to_str().unwrap()
            ),
        )
        .unwrap();
    };
    let jobs = |args: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        private_env().apply(&mut command);
        command
            .env("SPACEDECK_CONFIG", &config)
            .env("XDG_STATE_HOME", dir.join("state"))
            .args(args)
            .output()
            .expect("failed to run the spacedeck binary")
    };
    write_config(7);
    let out = jobs(&["--json", "jobs", "--on", "local"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"], serde_json::json!([]), "{body}");
    assert_eq!(body["summary"]["unreachable"], 0, "{body}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(stderr.matches(WARNING).count(), 1, "{stderr}");
    assert!(!stdout(&out).contains("warning"), "{out:?}");

    let out = jobs(&["jobs", "--on", "local"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(stdout(&out).contains("no active jobs"), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(WARNING),
        "{out:?}"
    );
    assert!(
        stale.join("ended").is_file(),
        "a directory the sweep could not identify is left alone"
    );

    // No retention window, no sweep, and so nothing to warn about.
    write_config(0);
    let out = jobs(&["--json", "jobs", "--on", "local"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        !String::from_utf8_lossy(&out.stderr).contains("pruning"),
        "{out:?}"
    );
}

/// A human `run` folds the hosts that answered alike: one labelled line per
/// output line on stdout, the stderr lines on stderr, and a bare label for a
/// silent answer.
#[test]
fn a_human_run_folds_alike_answers_under_one_label() {
    let scratch = ScratchDir::new("cli-run-fold");
    let out = spacedeck_on_three_local_hosts(
        scratch.path(),
        &[
            "run",
            "--on",
            "l1,l2,l3",
            "--",
            "sh",
            "-c",
            "echo same; echo warned >&2",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    let rows: Vec<&str> = text.lines().collect();
    assert_eq!(rows.len(), 1, "one fold for three alike answers: {text}");
    assert!(
        rows[0].starts_with("l[") && rows[0].ends_with("]: same"),
        "{text}"
    );
    let label = rows[0].trim_end_matches(": same");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(&format!("{label}: warned")), "{stderr}");

    let out = spacedeck_on_three_local_hosts(scratch.path(), &["run", "--on", "l1", "--", "true"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(stdout(&out), "l1:\n", "{out:?}");
}

/// `history` lists what this machine did, one row per entry, and says so when
/// nothing matches.
#[test]
fn history_lists_each_recorded_action_and_names_an_empty_log() {
    let scratch = ScratchDir::new("cli-history-rows");
    let dir = scratch.path();
    let out = spacedeck_with_state(dir, &["history"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        stdout(&out).starts_with("no matching history in "),
        "{out:?}"
    );

    let _ = spacedeck_with_state(dir, &["wake", "sleeper"]);
    let out = spacedeck_with_state(dir, &["history"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let text = stdout(&out);
    let row = text
        .lines()
        .find(|line| line.contains(" wake "))
        .unwrap_or_else(|| panic!("no wake row: {text}"));
    assert!(row.contains("sleeper"), "{row}");
    assert!(!row.contains("(plan)"), "{row}");
}

/// `serve` announces where it listens and which requests need the token,
/// never the token itself, and on SIGTERM drains and exits 0.
#[cfg(unix)]
#[test]
fn serve_announces_its_address_and_stops_cleanly_on_sigterm() {
    let scratch = ScratchDir::new("cli-serve-banner");
    let addr = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free loopback port");
    let stderr_path = scratch.path().join("serve.stderr");
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    private_env().apply(&mut command);
    let mut child = command
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", scratch.path().join("state"))
        .env("SPACEDECK_SERVE_TOKEN", "SERVE-SECRET-VALUE")
        .env_remove("SPACEDECK_SERVE_READONLY_TOKEN")
        .args(["serve", "--addr", &addr.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(File::create(&stderr_path).expect("serve stderr file"))
        .spawn()
        .expect("spawn serve");
    let deadline = Instant::now() + time::Duration::from_secs(60);
    let wait_until = |child: &mut Child, done: &dyn Fn(&mut Child) -> bool, what: &str| {
        while !done(child) {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{what}: {}",
                    fs::read_to_string(&stderr_path).unwrap_or_default()
                );
            }
            thread::sleep(time::Duration::from_millis(50));
        }
    };
    wait_until(
        &mut child,
        &|child| TcpStream::connect(addr).is_ok() || child.try_wait().ok().flatten().is_some(),
        "serve did not listen",
    );
    if let Some(early) = child.try_wait().expect("poll serve") {
        panic!(
            "serve exited {early:?}: {}",
            fs::read_to_string(&stderr_path).unwrap_or_default()
        );
    }
    let kill = if Path::new("/usr/bin/kill").is_file() {
        "/usr/bin/kill"
    } else {
        "/bin/kill"
    };
    let signal = Command::new(kill)
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(signal.success(), "kill -TERM failed");
    wait_until(
        &mut child,
        &|child| child.try_wait().ok().flatten().is_some(),
        "serve did not stop",
    );
    let status = child.wait().expect("serve status");
    let stderr = fs::read_to_string(&stderr_path).expect("read serve stderr");
    assert_eq!(status.code(), Some(0), "{stderr}");
    assert!(
        stderr.contains(&format!("spacedeck: serving on http://{addr}")),
        "{stderr}"
    );
    assert!(stderr.contains("every API request needs"), "{stderr}");
    assert!(!stderr.contains("SERVE-SECRET-VALUE"), "{stderr}");
}

fn doctor_run(home: &Path, config: &Path, args: &[&str]) -> process::Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", home)
        .env("SPACEDECK_CONFIG", config)
        .env("XDG_STATE_HOME", home.join("state"))
        .env_remove("SSH_AUTH_SOCK")
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn config_check_and_doctor_preflight_proxy_commands_and_certificates() {
    let find_check = |body: &serde_json::Value, name: &str| -> serde_json::Value {
        body["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap_or_else(|| panic!("missing check {name:?} in {body}"))
            .clone()
    };

    let home = scratch("proxy-preflight");
    let ssh = home.join(".ssh");
    fs::create_dir_all(&ssh).unwrap();
    let proxy = env::current_exe().unwrap();
    let missing_proxy = home.join("no-such-proxy");
    let missing_cert = home.join("missing-cert.pub");
    fs::write(
        ssh.join("config"),
        format!(
            "Host gw\n  HostName gw.internal\n  ProxyCommand \"{}\" %h %p\n  CertificateFile \"{}\"\n",
            proxy.display(),
            missing_cert.display(),
        ),
    )
    .unwrap();

    let config = home.join("config.toml");
    fs::write(&config, "[hosts.gw]\naddr = \"gw\"\n").unwrap();
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let body = json_body(&out);
    assert_eq!(body["verdict"], "warn");
    let gw = find_check(&body, "ssh gw");
    assert_eq!(gw["verdict"], "warn");
    assert!(gw["detail"].as_str().unwrap().contains("proxy_commands"));

    fs::write(
        &config,
        format!(
            "[ssh]\nproxy_commands = [{}]\n[hosts.gw]\naddr = \"gw\"\n",
            toml::Value::String(missing_proxy.to_string_lossy().into_owned()),
        ),
    )
    .unwrap();
    let no_probe = json_body(&doctor_run(
        &home,
        &config,
        &["--json", "doctor", "--no-probe"],
    ));
    let proxy_check = find_check(&no_probe, "ssh proxy");
    assert_eq!(proxy_check["verdict"], "warn");
    assert!(
        proxy_check["detail"]
            .as_str()
            .unwrap()
            .contains("not found")
    );

    fs::write(
        &config,
        format!(
            "[ssh]\nproxy_commands = [{}]\n[hosts.local]\nlocal = true\n[hosts.gw]\naddr = \"gw\"\n",
            toml::Value::String(proxy.to_string_lossy().into_owned()),
        ),
    )
    .unwrap();
    let out = spacedeck_check(&home, &config, &["--json", "config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let body = json_body(&out);
    assert_eq!(find_check(&body, "ssh proxy")["verdict"], "ok");
    let gw = find_check(&body, "ssh gw");
    assert_eq!(gw["verdict"], "warn");
    assert!(gw["detail"].as_str().unwrap().contains("does not exist"));

    let no_probe = json_body(&doctor_run(
        &home,
        &config,
        &["--json", "doctor", "--no-probe"],
    ));
    let cert_check = find_check(&no_probe, "ssh cert");
    assert_eq!(cert_check["verdict"], "warn");
    assert!(cert_check["detail"].as_str().unwrap().contains("gw:"));
}

#[test]
fn doctor_on_scopes_ssh_certificate_checks_and_fails_fast_on_unknown_host() {
    let home = scratch("doctor-on-cert-scope");
    let ssh = home.join(".ssh");
    fs::create_dir_all(&ssh).unwrap();
    let proxy = env::current_exe().unwrap();
    let missing_cert = home.join("missing-cert.pub");
    fs::write(
        ssh.join("config"),
        format!(
            "Host gw\n  HostName gw.internal\n  ProxyCommand \"{}\" %h %p\n  CertificateFile \"{}\"\n",
            proxy.display(),
            missing_cert.display(),
        ),
    )
    .unwrap();
    let config = home.join("config.toml");
    fs::write(
        &config,
        format!(
            "[ssh]\nproxy_commands = [{}]\n[hosts.local]\nlocal = true\n[hosts.gw]\naddr = \"gw\"\n",
            toml::Value::String(proxy.to_string_lossy().into_owned()),
        ),
    )
    .unwrap();

    let local_doctor = json_body(&doctor_run(
        &home,
        &config,
        &["--json", "doctor", "--on", "local"],
    ));
    let local_checks = local_doctor["checks"].as_array().unwrap();
    assert!(
        local_checks
            .iter()
            .any(|check| check["name"] == "host local"),
        "{local_doctor}"
    );
    assert!(
        local_checks.iter().all(|check| check["name"] != "ssh cert"),
        "{local_doctor}"
    );

    let bogus = doctor_run(
        &home,
        &config,
        &["--json", "doctor", "--on", "no-such-host"],
    );
    assert_eq!(bogus.status.code(), Some(2), "{bogus:?}");
}

#[test]
fn default_doctor_and_config_check_enforce_max_hosts_per_op() {
    let home = scratch("default-diag-cap");
    let config = home.join("config.toml");
    fs::write(
        &config,
        "[limits]\nmax_hosts_per_op = 1\n\
         [hosts.a]\nlocal = true\n\
         [hosts.b]\nlocal = true\n",
    )
    .unwrap();

    for args in [
        &["--json", "doctor"][..],
        &["--json", "config", "check"][..],
    ] {
        let out = doctor_run(&home, &config, args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {out:?}");
        let body = json_body(&out);
        assert_eq!(body["code"], "too_many_hosts", "{args:?}: {body}");
    }
}

#[test]
fn mcp_stdio_keeps_stdout_clean_under_json_and_exits_on_broken_stdout() {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::process::{Command, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    let home = scratch("mcp-stdio-pipe");
    let config = home.join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\n").unwrap();

    let eof_out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .args(["--json", "--config"])
        .arg(&config)
        .args(["mcp", "--stdio"])
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(
        eof_out.stdout.is_empty(),
        "mcp --stdio must never emit a CLI JSON envelope on stdout: {:?}",
        String::from_utf8_lossy(&eof_out.stdout)
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .args(["--config"])
        .arg(&config)
        .args(["mcp", "--stdio"])
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "pipe-test", "version": "1"}
            }
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let mut init_line = String::new();
    let read = reader.read_line(&mut init_line).unwrap();
    assert!(read > 0, "expected initialize response");

    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
    )
    .unwrap();
    stdin.flush().unwrap();

    drop(reader);

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut ping_id = 2u64;
    let status = loop {
        let _ = writeln!(
            stdin,
            "{}",
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": ping_id,
                "method": "ping"
            })
        );
        let _ = stdin.flush();
        ping_id += 1;
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("mcp --stdio hung after stdout closed while stdin remained open");
        }
        thread::sleep(Duration::from_millis(25));
    };
    drop(stdin);
    assert_eq!(
        status.code(),
        Some(3),
        "mcp --stdio should exit 3 (not die by SIGPIPE or panic) after stdout write failure, got {status:?}"
    );
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn mcp_startup_failure_writes_stderr_only() {
    let home = scratch("mcp-startup-stderr");
    let missing = home.join("missing-config.toml");
    let output = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(["--config"])
        .arg(&missing)
        .args(["mcp", "--stdio"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        output.stdout.is_empty(),
        "mcp startup error must never write to protocol stdout, got: {:?}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        !output.stderr.is_empty(),
        "mcp startup error should be reported on stderr"
    );
    let _ = fs::remove_dir_all(&home);
}

#[cfg(unix)]
#[test]
fn mcp_stdio_exits_cleanly_on_sigterm() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;
    use std::thread;
    use std::time::{Duration, Instant};

    let home = scratch("mcp-stdio-sigterm");
    let config = home.join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\n").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(["--config"])
        .arg(&config)
        .args(["mcp", "--stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "1" }
            }
        })
    )
    .unwrap();
    stdin.flush().unwrap();

    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    assert!(line.contains("\"result\""), "expected init result: {line}");

    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
    )
    .unwrap();
    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ping"
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let mut ping_line = String::new();
    stdout.read_line(&mut ping_line).unwrap();
    assert!(
        ping_line.contains("\"id\":2"),
        "expected ping response before SIGTERM: {ping_line}"
    );

    let kill_status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(kill_status.success(), "kill -TERM failed: {kill_status}");

    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "mcp --stdio did not shut down cleanly after SIGTERM"
        );
        thread::sleep(Duration::from_millis(25));
    };
    drop(stdin);
    assert_eq!(
        status.code(),
        Some(0),
        "mcp --stdio should exit 0 after graceful SIGTERM shutdown, got {status:?}"
    );
    let _ = fs::remove_dir_all(&home);
}

#[cfg(unix)]
#[test]
fn mcp_stdio_exits_promptly_on_sigterm_with_full_stdout_pipe() {
    use std::io::{BufRead, BufReader, Write};
    use std::process::Stdio;
    use std::thread;
    use std::time::{Duration, Instant};

    let home = scratch("mcp-stdio-full-stdout");
    let config = home.join("config.toml");
    fs::write(&config, "[hosts.local]\nlocal = true\n").unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(["--config"])
        .arg(&config)
        .args(["mcp", "--stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "1" }
            }
        })
    )
    .unwrap();
    stdin.flush().unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    assert!(line.contains("\"result\""), "{line}");

    writeln!(
        stdin,
        "{}",
        serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
    )
    .unwrap();
    for id in 2..=60 {
        writeln!(
            stdin,
            "{}",
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/list"
            })
        )
        .unwrap();
    }
    stdin.flush().unwrap();
    thread::sleep(Duration::from_millis(300));

    let kill_status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(kill_status.success());

    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "mcp --stdio hung on SIGTERM with unread full stdout pipe"
        );
        thread::sleep(Duration::from_millis(25));
    };
    drop(stdin);
    drop(stdout);
    assert_eq!(status.code(), Some(0), "{status:?}");
    let _ = fs::remove_dir_all(&home);
}

#[cfg(unix)]
fn assert_cli_signal_reaps_proxy_descendants(signal: &str) {
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::Stdio;
    use std::thread;
    use std::time::{Duration, Instant};

    let home = scratch(&format!("cli-signal-proxy-{signal}"));
    let ssh_dir = home.join(".ssh");
    fs::create_dir_all(&ssh_dir).unwrap();
    let pids_file = home.join("pids.txt");
    let proxy_script = home.join("slow-proxy.sh");
    fs::write(
        &proxy_script,
        format!(
            "#!/bin/sh\nsleep 60 </dev/null >/dev/null 2>&1 &\nchild=$!\nprintf '%s\\n%s\\n' \"$$\" \"$child\" > \"{}.tmp\"\nmv \"{}.tmp\" \"{}\"\nwait\n",
            pids_file.display(),
            pids_file.display(),
            pids_file.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&proxy_script, fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(
        ssh_dir.join("config"),
        format!(
            "Host slow\n  HostName 127.0.0.1\n  Port 22\n  ProxyCommand {}\n",
            proxy_script.display()
        ),
    )
    .unwrap();
    let config = home.join("config.toml");
    fs::write(
        &config,
        format!(
            "[ssh]\nproxy_commands = [{:?}]\n\n[hosts.slow]\naddr = \"slow\"\n",
            proxy_script.to_string_lossy()
        ),
    )
    .unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .args(["--config"])
        .arg(&config)
        .args(["ping", "--on", "slow"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let wait_pids = Instant::now() + Duration::from_secs(5);
    while !pids_file.exists() {
        assert!(Instant::now() < wait_pids, "proxy did not start ({signal})");
        thread::sleep(Duration::from_millis(25));
    }
    let pids: Vec<String> = fs::read_to_string(&pids_file)
        .unwrap()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    assert_eq!(pids.len(), 2, "expected leader and grandchild: {pids:?}");
    assert!(
        Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "did not exit after {signal}");
        thread::sleep(Duration::from_millis(25));
    };
    assert_eq!(status.code(), Some(4), "signal {signal}: {status:?}");

    let reap_deadline = Instant::now() + Duration::from_secs(3);
    for pid in &pids {
        let mut gone = false;
        while Instant::now() < reap_deadline {
            let alive = Command::new("kill")
                .args(["-0", pid])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success();
            if !alive {
                gone = true;
                break;
            }
            thread::sleep(Duration::from_millis(25));
        }
        assert!(gone, "proxy process {pid} survived {signal}");
    }
    let _ = fs::remove_dir_all(&home);
}

#[cfg(unix)]
#[test]
fn cli_sigterm_and_sigint_stop_and_reap_proxy_command_descendants() {
    for signal in ["-TERM", "-INT"] {
        assert_cli_signal_reaps_proxy_descendants(signal);
    }
}
