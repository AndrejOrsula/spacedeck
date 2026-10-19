//! Public CLI regressions for the session peek contract.
//!
//! The child uses the production local-host router with the same account and
//! private HOME, target state root and PATH. Fake multiplexers are the only
//! session tools; the real base64 decoder remains behind the encoder shim used
//! to make a malformed pane response.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::fs::OpenOptions;
use std::io::Read as _;
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

const CHILD_TIMEOUT: Duration = Duration::from_secs(10);
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(5);
const HELPER_QUIESCENCE_TIMEOUT: Duration = Duration::from_secs(8);
const PROMPT_CANCEL_TIMEOUT: Duration = Duration::from_secs(1);
const SLOW_HELPER: Duration = Duration::from_secs(3);
const MAX_CHILD_OUTPUT: usize = 64 * 1024;

struct Sentinel {
    path: PathBuf,
    bytes: Vec<u8>,
    mode: u32,
}

struct Spawned {
    child: Child,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

impl Drop for Spawned {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

struct Fixture {
    root: PathBuf,
    home: PathBuf,
    config_home: PathBuf,
    config_dirs: PathBuf,
    cache: PathBuf,
    data: PathBuf,
    data_dirs: PathBuf,
    state: PathBuf,
    runtime: PathBuf,
    tmp: PathBuf,
    bin: PathBuf,
    config: PathBuf,
    mode: PathBuf,
    calls: PathBuf,
    helpers: PathBuf,
    sentinels: Vec<Sentinel>,
}

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-cli-session-peek-{}-{stamp}-{}",
            std::process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        private_root(&root);

        let home = private_dir(&root.join("home"));
        let config_home = private_dir(&root.join("xdg-config"));
        let config_dirs = private_dir(&root.join("xdg-config-dirs"));
        let cache = private_dir(&root.join("xdg-cache"));
        let data = private_dir(&root.join("xdg-data"));
        let data_dirs = private_dir(&root.join("xdg-data-dirs"));
        let state = private_dir(&root.join("xdg-state"));
        let runtime = private_dir(&root.join("xdg-runtime"));
        let tmp = private_dir(&root.join("tmp"));
        let target_state = private_dir(&root.join("target-state"));
        let bin = private_dir(&root.join("bin"));
        let mode = root.join("mode");
        let calls = root.join("tool-calls");
        let helpers = root.join("tool-helpers");
        private_file(&mode, b"empty\n");
        private_file(&calls, b"");
        private_file(&helpers, b"");

        let sentinel_specs = make_sentinels(&home, &state, &target_state);

        install_fake_tools(&bin, &mode, &calls, &helpers);

        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("machine-id")
            .trim()
            .to_owned();
        let config = root.join("config.toml");
        let path = format!("{}:/usr/bin:/bin", bin.display());
        let config_text = format!(
            r#"[defaults]
max_concurrent = 1
connect_timeout = "1s"
handshake_timeout = "1s"
command_timeout = "5s"

[usage]
enabled = false

[limits]
max_hosts_per_op = 1

[hosts.local]
local = true
slots = 1
path = {path:?}
state_root = {target_state:?}

[token_authority]
locator = "local"
machine_id = {machine_id:?}
namespace = "session-peek-test"
"#,
            path = path,
            target_state = target_state.display().to_string(),
            machine_id = machine_id,
        );
        std::fs::write(&config, config_text).expect("write private config");

        Self {
            root,
            home,
            config_home,
            config_dirs,
            cache,
            data,
            data_dirs,
            state,
            runtime,
            tmp,
            bin,
            config,
            mode,
            calls,
            helpers,
            sentinels: sentinel_specs,
        }
    }

    fn command(&self, args: &[String]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("USER", "spacedeck-session-peek")
            .env("LANG", "C.UTF-8")
            .env("TMPDIR", &self.tmp)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_CONFIG_DIRS", &self.config_dirs)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_DATA_DIRS", &self.data_dirs)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(args);
        command.process_group(0);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let args = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
        self.run_owned(&args)
    }

    fn run_owned(&self, args: &[String]) -> Output {
        let spawned = self.spawn_owned(args);
        let mut spawned = spawned;
        let deadline = Instant::now() + CHILD_TIMEOUT;
        let status = loop {
            if output_exceeded(&spawned) {
                terminate(&mut spawned);
                discard_output(&spawned);
                panic!("spacedeck exceeded {MAX_CHILD_OUTPUT} bytes");
            }
            match spawned.child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if Instant::now() >= deadline => {
                    terminate(&mut spawned);
                    discard_output(&spawned);
                    panic!("spacedeck exceeded {CHILD_TIMEOUT:?}");
                }
                Ok(None) => std::thread::sleep(Duration::from_millis(10)),
                Err(error) => {
                    terminate(&mut spawned);
                    discard_output(&spawned);
                    panic!("could not poll spacedeck: {error}");
                }
            }
        };
        wait_for_process_group_quiescence(spawned.child.id());
        finish_captured(status, &spawned)
    }

    fn spawn_owned(&self, args: &[String]) -> Spawned {
        let id = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let stdout_path = self.root.join(format!("child-{id}.stdout"));
        let stderr_path = self.root.join(format!("child-{id}.stderr"));
        let stdout = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&stdout_path)
            .expect("create child stdout file");
        let stderr = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&stderr_path)
            .expect("create child stderr file");
        let child = self
            .command(args)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout))
            .stderr(Stdio::from(stderr))
            .spawn()
            .expect("spawn spacedeck");
        Spawned {
            child,
            stdout_path,
            stderr_path,
        }
    }

    fn set_mode(&self, mode: &str) {
        std::fs::write(&self.mode, format!("{mode}\n")).expect("write fake mode");
    }

    fn spawn_watch(&self, mode: &str) -> Spawned {
        self.set_mode(mode);
        self.spawn_owned(&[
            "--json".to_owned(),
            "watch-session".to_owned(),
            "local/peek-session".to_owned(),
        ])
    }

    fn tool_calls(&self) -> Vec<String> {
        std::fs::read_to_string(&self.calls)
            .expect("read fake tool calls")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn assert_sentinels_unchanged(&self) {
        for sentinel in &self.sentinels {
            assert_eq!(
                std::fs::read(&sentinel.path).expect("read sentinel"),
                sentinel.bytes.as_slice(),
                "{}",
                sentinel.path.display()
            );
            let mode = std::fs::metadata(&sentinel.path)
                .expect("stat sentinel")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, sentinel.mode, "{}", sentinel.path.display());
        }
    }

    fn assert_tmp_empty(&self) {
        assert!(
            self.tmp
                .read_dir()
                .expect("read private tmp")
                .next()
                .is_none()
        );
    }

    fn wait_for_helper_ready(&self, phase: &str) {
        let deadline = Instant::now() + INTERRUPT_TIMEOUT;
        loop {
            let ready = self.helper_lines().into_iter().any(|line| {
                let mut fields = line.split_whitespace();
                fields.next() == Some("ready")
                    && fields.next().is_some()
                    && fields.next() == Some(phase)
            });
            if ready {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "fake helper did not become ready for {phase:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_for_json_type(spawned: &Spawned, kind: &str) {
        let deadline = Instant::now() + INTERRUPT_TIMEOUT;
        loop {
            let body = std::fs::read(&spawned.stdout_path).expect("read child stdout");
            let text = String::from_utf8_lossy(&body);
            if text.lines().any(|line| {
                serde_json::from_str::<Value>(line)
                    .ok()
                    .is_some_and(|value| value["type"] == kind)
            }) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "watch did not emit JSON event type {kind:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn interrupt_and_capture(&self, spawned: &mut Spawned) -> (Output, Duration) {
        let pid = spawned.child.id().to_string();
        let signal = Command::new("/bin/kill")
            .args(["-INT", &pid])
            .status()
            .expect("send SIGINT to watch");
        assert!(signal.success(), "SIGINT was not delivered to {pid}");

        let started = Instant::now();
        let status = Self::wait_for_status(spawned);
        let elapsed = started.elapsed();
        self.wait_for_helpers();
        wait_for_process_group_quiescence(spawned.child.id());
        (finish_captured(status, spawned), elapsed)
    }

    fn wait_for_status(spawned: &mut Spawned) -> ExitStatus {
        let deadline = Instant::now() + INTERRUPT_TIMEOUT;
        loop {
            match spawned.child.try_wait() {
                Ok(Some(status)) => return status,
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(None) => {
                    terminate(spawned);
                    panic!("interrupted watch did not exit within {INTERRUPT_TIMEOUT:?}");
                }
                Err(error) => {
                    terminate(spawned);
                    panic!("could not poll interrupted watch: {error}");
                }
            }
        }
    }

    fn wait_for_helpers(&self) {
        let deadline = Instant::now() + HELPER_QUIESCENCE_TIMEOUT;
        loop {
            let (started, done): (Vec<u32>, Vec<u32>) = self
                .helper_lines()
                .into_iter()
                .filter_map(|line| {
                    let mut fields = line.split_whitespace();
                    let is_start = match fields.next()? {
                        "start" => true,
                        "done" => false,
                        _ => return None,
                    };
                    let pid = fields.next()?.parse().ok()?;
                    Some((is_start, pid))
                })
                .fold(
                    (Vec::new(), Vec::new()),
                    |(mut started, mut done), (is_start, pid)| {
                        if is_start {
                            started.push(pid);
                        } else {
                            done.push(pid);
                        }
                        (started, done)
                    },
                );
            let finished = !started.is_empty()
                && started.iter().all(|pid| done.contains(pid))
                && started
                    .iter()
                    .all(|pid| !std::path::Path::new(&format!("/proc/{pid}")).exists());
            if finished {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "owned fake helper did not become quiescent: {}",
                self.helpers.display()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn helper_lines(&self) -> Vec<String> {
        std::fs::read_to_string(&self.helpers)
            .expect("read fake helper markers")
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

fn install_fake_tools(bin: &Path, mode: &Path, calls: &Path, helpers: &Path) {
    let mode_q = shell_quote(mode);
    let calls_q = shell_quote(calls);
    let helpers_q = shell_quote(helpers);
    let slow_seconds = SLOW_HELPER.as_secs();
    write_executable(
        &bin.join("zellij"),
        &format!(
            r#"#!/bin/sh
printf 'zellij %s\n' "$*" >> {calls_q}
printf 'start %s %s\n' "$$" "$*" >> {helpers_q}
finish() {{
    printf 'done %s\n' "$$" >> {helpers_q}
}}
mode=$(cat {mode_q}) || exit 97
if [ "$1" = list-sessions ]; then
    if [ "$mode" = slow-locate ]; then
        printf 'ready %s slow-locate\n' "$$" >> {helpers_q}
        sleep {slow_seconds}
    fi
    finish
    printf '%s\n' 'peek-session [Created 1s ago]'
    exit 0
fi
if [ "${{1%%=*}}" = --session ] && [ "$2" = action ] && [ "$3" = list-clients ]; then
    finish
    printf '%s\n' clients
    exit 0
fi
if [ "${{1%%=*}}" = --session ] && [ "$2" = action ] && [ "$3" = dump-screen ]; then
    dumps=$(grep -c 'dump-screen' {calls_q} 2>/dev/null || true)
    if [ "$mode" = slow-first-read ]; then
        printf 'ready %s slow-first-read\n' "$$" >> {helpers_q}
        sleep {slow_seconds}
    fi
    if [ "$mode" = slow-later-read ] && [ "$dumps" -gt 1 ]; then
        printf 'ready %s slow-later-read\n' "$$" >> {helpers_q}
        sleep {slow_seconds}
    fi
    if [ "$mode" = dump-fail ]; then
        finish
        exit 42
    fi
    if [ "$mode" = pane-then-error ] && [ "$dumps" -gt 1 ]; then
        finish
        exit 42
    fi
    if [ "$4" = --path ]; then
        path=$5
    else
        path=$4
    fi
    if [ "$mode" = empty ]; then
        : > "$path"
    else
        printf '%s\n' pane-body > "$path"
    fi
    finish
    exit 0
fi
finish
exit 127
"#
        ),
    );
    write_executable(&bin.join("tmux"), "#!/bin/sh\nexit 127\n");
    write_executable(
        &bin.join("base64"),
        &format!(
            r#"#!/bin/sh
case "$1" in
    -d|-D) exec /usr/bin/base64 "$@" ;;
esac
mode=$(cat {mode_q}) || exit 97
if [ "$mode" = malformed ]; then
    printf '%%%s\n' invalid
    exit 0
fi
if [ "$mode" = pane-then-malformed ]; then
    dumps=$(grep -c 'dump-screen' {calls_q} 2>/dev/null || true)
    if [ "$dumps" -gt 1 ]; then
        printf '%%%s\n' invalid
        exit 0
    fi
fi
exec /usr/bin/base64 "$@"
"#
        ),
    );
}

fn make_sentinels(home: &Path, state: &Path, target_state: &Path) -> Vec<Sentinel> {
    let home_state = private_dir(&home.join(".local"));
    let home_state = private_dir(&home_state.join("state"));
    let home_state = private_dir(&home_state.join("spacedeck"));
    let xdg_state = private_dir(&state.join("spacedeck"));
    [xdg_state, home_state, target_state.to_owned()]
        .into_iter()
        .flat_map(|base| {
            ["audit.jsonl", "usage.tsv", "ledger.jsonl"]
                .into_iter()
                .map(move |name| base.join(name))
        })
        .map(|path| {
            let bytes = Vec::new();
            private_file(&path, &bytes);
            Sentinel {
                path,
                bytes,
                mode: 0o600,
            }
        })
        .collect()
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        if panicking {
            eprintln!(
                "retained failed session-peek fixture: {}",
                self.root.display()
            );
            return;
        }
        if let Err(error) = std::fs::remove_dir_all(&self.root) {
            panic!(
                "session-peek fixture cleanup failed {}: {error}",
                self.root.display()
            );
        }
        assert!(
            !self.root.exists(),
            "session-peek fixture remained after cleanup: {}",
            self.root.display()
        );
    }
}

#[test]
fn cli_peek_public_dispatch_preserves_v1_empty_event_and_classifies_failures() {
    let fixture = Fixture::new();

    fixture.set_mode("empty");
    let empty = fixture.run(&["--json", "peek", "local/peek-session"]);
    assert_eq!(empty.status.code(), Some(0), "{empty:?}");
    let lines = json_lines(&empty);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["type"], "pane");
    assert_eq!(lines[0]["host"], "local");
    assert_eq!(lines[0]["session"], "peek-session");
    assert_eq!(lines[0]["backend"], "zellij");
    assert_eq!(lines[0]["text"], "");
    assert!(
        lines[0].get("ok").is_none(),
        "pane event became an envelope"
    );

    fixture.set_mode("malformed");
    let malformed = fixture.run(&["--json", "peek", "local/peek-session"]);
    assert_eq!(malformed.status.code(), Some(3), "{malformed:?}");
    assert_peek_error(&malformed, "internal", "local", Some(false));

    fixture.set_mode("dump-fail");
    let failed_dump = fixture.run(&["--json", "peek", "local/peek-session"]);
    assert_eq!(failed_dump.status.code(), Some(3), "{failed_dump:?}");
    assert_peek_error(&failed_dump, "internal", "local", Some(false));

    fixture.set_mode("empty");
    let missing = fixture.run(&["--json", "peek", "local/missing-session"]);
    assert_eq!(missing.status.code(), Some(2), "{missing:?}");
    assert_peek_error(&missing, "not_found", "local", Some(false));
    fixture.assert_sentinels_unchanged();
    fixture.assert_tmp_empty();
}

#[test]
fn cli_peek_rejects_invalid_session_before_listing_or_pane_request() {
    let fixture = Fixture::new();
    let before = fixture.tool_calls();
    let target = "local/bad\nname".to_owned();
    let args = vec!["--json".to_owned(), "peek".to_owned(), target];
    let output = fixture.run_owned(&args);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert_peek_error(&output, "invalid_arguments", "", Some(false));
    assert_eq!(
        fixture.tool_calls(),
        before,
        "invalid session reached a tool"
    );
    fixture.assert_sentinels_unchanged();
    fixture.assert_tmp_empty();
}

#[test]
fn cli_watch_session_lookup_failure_retains_dispatch_envelope() {
    let fixture = Fixture::new();
    let output = fixture.run(&["--json", "watch-session", "local/missing-session"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let lines = json_lines(&output);
    assert_eq!(lines.len(), 1, "{output:?}");
    assert_eq!(lines[0]["command"], "watch-session");
    assert_eq!(lines[0]["ok"], false);
    assert_eq!(lines[0]["code"], "not_found");
    assert_eq!(lines[0]["host"], "local");
    assert_eq!(lines[0]["retryable"], false);
    assert!(lines[0].get("type").is_none());
    assert!(
        fixture
            .tool_calls()
            .iter()
            .all(|call| !call.contains("dump-screen"))
    );
    fixture.assert_sentinels_unchanged();
    fixture.assert_tmp_empty();
}

#[test]
fn cli_watch_session_first_read_failures_close_once_with_typed_metadata() {
    for mode in ["malformed", "dump-fail"] {
        let fixture = Fixture::new();
        fixture.set_mode(mode);
        let output = fixture.run(&["--json", "watch-session", "local/peek-session"]);
        assert_eq!(output.status.code(), Some(1), "{mode}: {output:?}");

        let lines = json_lines(&output);
        assert_eq!(lines.len(), 1, "{mode}: expected one closing record");
        assert_watch_error(&lines);
        fixture.assert_sentinels_unchanged();
        fixture.assert_tmp_empty();
    }
}

#[test]
fn cli_watch_session_pane_then_error_closes_once_without_an_envelope() {
    for mode in ["pane-then-malformed", "pane-then-error"] {
        let fixture = Fixture::new();
        fixture.set_mode(mode);
        let output = fixture.run(&["--json", "watch-session", "local/peek-session"]);
        assert_eq!(output.status.code(), Some(1), "{mode}: {output:?}");

        let lines = json_lines(&output);
        assert_eq!(lines.len(), 2, "{mode}: expected pane and close records");
        assert_eq!(lines[0]["type"], "pane");
        assert_eq!(lines[0]["host"], "local");
        assert_eq!(lines[0]["session"], "peek-session");
        assert_eq!(lines[0]["backend"], "zellij");
        assert_eq!(lines[0]["text"], "pane-body\n");
        assert_watch_error(&lines[1..]);
        assert_eq!(
            lines
                .iter()
                .filter(|line| line["type"] == "summary")
                .count(),
            1,
            "{mode}: watch emitted more than one summary"
        );
        for line in &lines {
            assert!(line.get("command").is_none(), "{mode}: envelope field");
            assert!(line.get("results").is_none(), "{mode}: envelope field");
        }

        let dump_calls = fixture
            .tool_calls()
            .iter()
            .filter(|call| call.contains("dump-screen"))
            .count();
        let expected_dump_calls = if mode == "pane-then-error" { 3 } else { 2 };
        assert_eq!(dump_calls, expected_dump_calls, "{mode}: continued reading");
        fixture.assert_sentinels_unchanged();
        fixture.assert_tmp_empty();
    }
}

#[test]
fn cli_watch_session_ctrl_c_during_lookup_emits_one_cancelled_summary() {
    let fixture = Fixture::new();
    let mut spawned = fixture.spawn_watch("slow-locate");
    fixture.wait_for_helper_ready("slow-locate");

    let (output, elapsed) = fixture.interrupt_and_capture(&mut spawned);
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    assert!(
        elapsed < PROMPT_CANCEL_TIMEOUT,
        "lookup cancellation waited for the fake helper: {elapsed:?}"
    );
    assert_cancelled_watch(&output, 0);
    fixture.assert_sentinels_unchanged();
}

#[test]
fn cli_watch_session_ctrl_c_during_first_read_emits_one_cancelled_summary() {
    let fixture = Fixture::new();
    let mut spawned = fixture.spawn_watch("slow-first-read");
    fixture.wait_for_helper_ready("slow-first-read");

    let (output, elapsed) = fixture.interrupt_and_capture(&mut spawned);
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    assert!(
        elapsed < PROMPT_CANCEL_TIMEOUT,
        "first-read cancellation waited for the fake helper: {elapsed:?}"
    );
    assert_cancelled_watch(&output, 0);
    fixture.assert_sentinels_unchanged();
}

#[test]
fn cli_watch_session_ctrl_c_during_later_read_emits_one_cancelled_summary() {
    let fixture = Fixture::new();
    let mut spawned = fixture.spawn_watch("slow-later-read");
    fixture.wait_for_helper_ready("slow-later-read");

    let (output, elapsed) = fixture.interrupt_and_capture(&mut spawned);
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    assert!(
        elapsed < PROMPT_CANCEL_TIMEOUT,
        "later-read cancellation waited for the fake helper: {elapsed:?}"
    );
    assert_cancelled_watch(&output, 1);
    fixture.assert_sentinels_unchanged();
}

#[test]
fn cli_watch_session_ctrl_c_during_idle_emits_one_cancelled_summary() {
    let fixture = Fixture::new();
    let mut spawned = fixture.spawn_watch("empty");
    Fixture::wait_for_json_type(&spawned, "pane");

    let (output, elapsed) = fixture.interrupt_and_capture(&mut spawned);
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    assert!(
        elapsed < PROMPT_CANCEL_TIMEOUT,
        "idle cancellation was not prompt: {elapsed:?}"
    );
    assert_cancelled_watch(&output, 1);
    fixture.assert_sentinels_unchanged();
    assert_eq!(
        fixture
            .tool_calls()
            .iter()
            .filter(|call| call.contains("dump-screen"))
            .count(),
        1,
        "idle cancellation allowed another pane read"
    );
}

fn assert_watch_error(lines: &[Value]) {
    assert_eq!(lines.len(), 1);
    let summary = &lines[0];
    assert_eq!(summary["type"], "summary");
    assert_eq!(summary["ok"], false);
    assert_eq!(summary["code"], "internal");
    assert_eq!(summary["host"], "local");
    assert_eq!(summary["retryable"], false);
    assert!(summary["error"].as_str().is_some());
    assert!(summary.get("summary").is_none());
    assert!(summary.get("command").is_none());
    assert!(summary.get("results").is_none());
}

fn assert_cancelled_watch(output: &Output, pane_count: usize) {
    let lines = json_lines(output);
    assert_eq!(lines.len(), pane_count + 1, "{output:?}");
    assert_eq!(
        lines
            .iter()
            .filter(|line| line["type"] == "summary")
            .count(),
        1,
        "watch emitted more than one summary: {lines:?}"
    );
    for pane in &lines[..pane_count] {
        assert_eq!(pane["type"], "pane");
    }
    let summary = &lines[pane_count];
    assert_eq!(summary["schema"], "spacedeck/v1");
    assert_eq!(summary["type"], "summary");
    assert_eq!(summary["ok"], false);
    assert_eq!(summary["summary"]["total"], 1);
    assert_eq!(summary["summary"]["cancelled"], 1);
    for field in ["error", "code", "host", "retryable", "command", "results"] {
        assert!(summary.get(field).is_none(), "cancellation gained {field}");
    }
}

fn assert_peek_error(output: &Output, code: &str, host: &str, retryable: Option<bool>) {
    let body = json_lines(output);
    assert_eq!(body.len(), 1);
    assert_eq!(body[0]["ok"], false);
    assert_eq!(body[0]["command"], "peek");
    assert_eq!(body[0]["code"], code);
    if host.is_empty() {
        assert!(body[0].get("host").is_none());
    } else {
        assert_eq!(body[0]["host"], host);
    }
    match retryable {
        Some(value) => assert_eq!(body[0]["retryable"], value),
        None => assert!(body[0].get("retryable").is_none()),
    }
}

fn json_lines(output: &Output) -> Vec<Value> {
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON output"))
        .collect()
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &Path, text: &str) {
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

fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

fn private_root(path: &Path) {
    std::fs::create_dir(path).expect("create private root");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .expect("restrict private root");
}

fn private_dir(path: &Path) -> PathBuf {
    std::fs::create_dir(path).expect("create private directory");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .expect("restrict private directory");
    path.to_owned()
}

fn private_file(path: &Path, bytes: &[u8]) {
    assert!(
        path.parent().is_some_and(Path::is_dir),
        "private file parent must already be owned: {}",
        path.display()
    );
    std::fs::write(path, bytes).expect("write private file");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .expect("restrict private file");
}

fn read_bounded(path: &Path) -> Vec<u8> {
    let file = std::fs::File::open(path).expect("open child output");
    let mut bytes = Vec::new();
    file.take((MAX_CHILD_OUTPUT + 1) as u64)
        .read_to_end(&mut bytes)
        .expect("read child output");
    assert!(
        bytes.len() <= MAX_CHILD_OUTPUT,
        "child output exceeded {MAX_CHILD_OUTPUT} bytes"
    );
    bytes
}

fn output_exceeded(spawned: &Spawned) -> bool {
    [&spawned.stdout_path, &spawned.stderr_path]
        .into_iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .any(|metadata| metadata.len() > MAX_CHILD_OUTPUT as u64)
}

fn terminate(spawned: &mut Spawned) {
    if !matches!(spawned.child.try_wait(), Ok(Some(_))) {
        let _ = spawned.child.kill();
    }
    let _ = spawned.child.wait();
}

fn wait_for_process_group_quiescence(group: u32) {
    let deadline = Instant::now() + HELPER_QUIESCENCE_TIMEOUT;
    loop {
        if !process_group_has_live_process(group) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "owned session-peek process group {group} did not quiesce"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn process_group_has_live_process(group: u32) -> bool {
    let owner_uid = std::fs::metadata("/proc/self")
        .expect("stat own proc entry")
        .uid();
    for entry in std::fs::read_dir("/proc").expect("read proc for owned process group") {
        let entry = entry.expect("read proc entry");
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let process_dir = entry.path();
        let process_uid = match std::fs::metadata(&process_dir) {
            Ok(metadata) => metadata.uid(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("stat {}: {error}", process_dir.display()),
        };
        // Fixture children inherit and keep the test runner's UID, so other-UID
        // processes are outside the process groups this test creates.
        if process_uid != owner_uid {
            continue;
        }
        let stat_path = entry.path().join("stat");
        let stat = match std::fs::read(&stat_path) {
            Ok(stat) => stat,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("read {}: {error}", stat_path.display()),
        };
        let (state, process_group) = parse_proc_stat(&stat)
            .unwrap_or_else(|| panic!("parse {} for owned process {pid}", stat_path.display()));
        // Recheck ownership in case the PID exited and was reused during the
        // stat read. An indeterminate candidate remains a hard failure.
        let current_uid = match std::fs::metadata(&process_dir) {
            Ok(metadata) => metadata.uid(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("restat {}: {error}", process_dir.display()),
        };
        if current_uid != owner_uid {
            continue;
        }
        if process_group == group && state != b'Z' && state != b'X' {
            return true;
        }
    }
    false
}

fn parse_proc_stat(stat: &[u8]) -> Option<(u8, u32)> {
    // `comm` is parenthesized but may itself contain `)` or non-UTF-8 bytes.
    // The final `)` precedes the ASCII state, parent PID and process-group ID.
    let command_end = stat.iter().rposition(|byte| *byte == b')')?;
    let fields = stat.get(command_end + 1..)?;
    if fields.first() != Some(&b' ') {
        return None;
    }
    let mut fields = fields
        .split(u8::is_ascii_whitespace)
        .filter(|field| !field.is_empty());
    let state = fields.next()?;
    if state.len() != 1 {
        return None;
    }
    let _parent = fields.next()?;
    let process_group = std::str::from_utf8(fields.next()?).ok()?.parse().ok()?;
    Some((state[0], process_group))
}

#[test]
fn proc_stat_parser_handles_parentheses_and_non_utf8_command_names() {
    let stat = b"41 (name ) with non-utf8 \xff ) S 17 41 17 0 0 0";
    assert_eq!(parse_proc_stat(stat), Some((b'S', 41)));
    assert_eq!(parse_proc_stat(b"41 (unfinished\xff)"), None);
}

fn discard_output(spawned: &Spawned) {
    let _ = std::fs::remove_file(&spawned.stdout_path);
    let _ = std::fs::remove_file(&spawned.stderr_path);
}

fn finish_captured(status: ExitStatus, spawned: &Spawned) -> Output {
    let stdout = read_bounded(&spawned.stdout_path);
    let stderr = read_bounded(&spawned.stderr_path);
    let _ = std::fs::remove_file(&spawned.stdout_path);
    let _ = std::fs::remove_file(&spawned.stderr_path);
    Output {
        status,
        stdout,
        stderr,
    }
}
