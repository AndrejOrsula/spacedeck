//! Real CLI success paths through the production local-host transport.
//!
//! This test deliberately starts the installed test binary as a child with a
//! private account-shaped environment. The target has its own state root,
//! while the CLI's audit, usage, ledger and ring stores live under private
//! XDG roots. A local host must therefore behave like a real target without
//! touching the operator's files or opening SSH.

#![cfg(all(unix, target_os = "linux"))]
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::unwrap_used
)]

use std::fmt::Write as _;
use std::io::Read as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);
static NEXT_CHILD: AtomicU64 = AtomicU64::new(0);

const COMMAND_TIMEOUT: Duration = Duration::from_secs(45);
const WATCH_TIMEOUT: Duration = Duration::from_secs(8);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);
const CLEANUP_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_CHILD_OUTPUT: usize = 8 * 1024 * 1024;

struct Sentinel {
    path: PathBuf,
    present: bool,
    bytes: Vec<u8>,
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
            let _ = self.child.wait();
        }
        let _ = std::fs::remove_file(&self.stdout_path);
        let _ = std::fs::remove_file(&self.stderr_path);
    }
}

struct Fixture {
    root: PathBuf,
    home: PathBuf,
    state: PathBuf,
    config_home: PathBuf,
    cache: PathBuf,
    data: PathBuf,
    runtime: PathBuf,
    tmp: PathBuf,
    target_root: PathBuf,
    bin: PathBuf,
    source: PathBuf,
    config: PathBuf,
    tmux_socket: PathBuf,
    ssh_calls: PathBuf,
    gpu_calls: PathBuf,
    operator_sentinels: Vec<Sentinel>,
    user: String,
}

impl Fixture {
    fn new() -> Self {
        for path in [
            "/usr/bin/rsync",
            "/usr/bin/tmux",
            "/usr/bin/python3",
            "/usr/bin/setsid",
            "/bin/sh",
            "/usr/bin/base64",
        ] {
            assert!(
                Path::new(path).is_file(),
                "local CLI success fixture requires unavailable tool {path}"
            );
        }

        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "sd-ls-{:x}-{stamp:x}-{:x}",
            std::process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).expect("create fixture root");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict fixture root");

        let home = root.join("home");
        let state = root.join("state");
        let config_home = root.join("config-home");
        let cache = root.join("cache");
        let data = root.join("data");
        let runtime = root.join("runtime");
        let tmp = root.join("tmp");
        let target_root = root.join("target-state");
        let bin = root.join("bin");
        let source = home.join("source");
        for dir in [
            &home,
            &state,
            &config_home,
            &cache,
            &data,
            &runtime,
            &tmp,
            &target_root,
            &bin,
            &source,
        ] {
            std::fs::create_dir_all(dir).expect("create fixture directory");
        }

        let tmux_socket = root.join("t.sock");
        let ssh_calls = root.join("ssh.calls");
        let gpu_calls = root.join("gpu.calls");
        let config = root.join("config.toml");
        let user = std::env::var("USER").unwrap_or_else(|_| "spacedeck-fixture".to_owned());
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("local success fixture needs /etc/machine-id")
            .trim()
            .to_owned();
        assert!(
            !machine_id.is_empty(),
            "local success fixture needs machine id"
        );

        write_executable(
            &bin.join("tmux"),
            &format!(
                "#!/bin/sh\nexec /usr/bin/tmux -S {} \"$@\"\n",
                shell_quote(&tmux_socket)
            ),
        );
        write_executable(
            &bin.join("ssh"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\nexit 97\n",
                shell_quote(&ssh_calls)
            ),
        );
        // A fake tool is first on the target PATH. It is deliberately
        // unsupported and has no hardware side effects, so capability probes
        // cannot reach a real GPU utility on the test machine.
        write_executable(&bin.join("nvidia-smi"), "#!/bin/sh\nexit 127\n");
        // Keep session discovery on the private tmux socket even when the
        // operator has zellij installed or an active zellij server.
        write_executable(&bin.join("zellij"), "#!/bin/sh\nexit 127\n");

        std::fs::write(source.join("payload.txt"), b"sync-payload\n").expect("write source");
        let config_text = format!(
            r#"[defaults]
max_concurrent = 2
connect_timeout = "1s"
handshake_timeout = "1s"
command_timeout = "10s"
sampler_ttl = "1s"
telemetry_timeout = "2s"
ring_samples = 8
job_retention_days = 7

[limits]
max_hosts_per_op = 4
max_jobs_per_manifest = 16
max_running_per_manifest = 2

[hosts.local]
local = true
slots = 1
path = {path}
state_root = {target_root}

[token_authority]
locator = "local"
machine_id = {machine_id}
namespace = "local-success"

[sync.push-local]
direction = "push"
sources = [{source}]
to = "local:{target}/pushed/"
mkpath = true

[sync.pull-local]
direction = "pull"
from = "local:{target}/pushed/"
into = "~/pulled/{{host}}/"
"#,
            path = toml_string(&format!("{}:/usr/bin:/bin", bin.display())),
            target_root = toml_string(&target_root.display().to_string()),
            machine_id = toml_string(&machine_id),
            source = toml_string(&format!("{}/", source.display())),
            target = target_root.display(),
        );
        std::fs::write(&config, config_text).expect("write fixture config");

        Self {
            root,
            home,
            state,
            config_home,
            cache,
            data,
            runtime,
            tmp,
            target_root,
            bin,
            source,
            config,
            tmux_socket,
            ssh_calls,
            gpu_calls,
            operator_sentinels: operator_sentinels(),
            user,
        }
    }

    fn command(&self, args: &[String]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("USER", &self.user)
            .env("LOGNAME", &self.user)
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TERM", "dumb")
            .env("TMPDIR", &self.tmp)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(args);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let owned = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
        self.run_owned(&owned)
    }

    fn run_owned(&self, args: &[String]) -> Output {
        wait_captured(
            self.spawn_captured(args),
            COMMAND_TIMEOUT,
            &format!("spacedeck {args:?}"),
        )
    }

    fn spawn_captured(&self, args: &[String]) -> Spawned {
        spawn_captured_command(self.command(args), &self.root)
    }

    fn assert_success(&self, args: &[&str]) -> Output {
        let output = self.run(args);
        assert_eq!(
            output.status.code(),
            Some(0),
            "spacedeck {:?} failed\nstdout:\n{}\nstderr:\n{}",
            args,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn assert_success_owned(&self, args: &[String]) -> Output {
        let output = self.run_owned(args);
        assert_eq!(
            output.status.code(),
            Some(0),
            "spacedeck {:?} failed\nstdout:\n{}\nstderr:\n{}",
            args,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn json(&self, args: &[&str]) -> Value {
        let output = self.assert_success(args);
        one_json(&output, args)
    }

    fn json_lines(&self, args: &[&str]) -> Vec<Value> {
        let output = self.assert_success(args);
        parse_json_lines(&output, args)
    }

    fn wait_terminal(&self, id: &str) {
        let deadline = Instant::now() + Duration::from_secs(8);
        loop {
            let output = self.assert_success(&["--json", "jobs", "--on", "local", "--all"]);
            let body = one_json(&output, &["--json", "jobs", "--on", "local", "--all"]);
            let terminal = body["results"]
                .as_array()
                .and_then(|rows| rows.iter().find(|row| row["job_id"] == id))
                .is_none_or(|row| {
                    let status = row["status"].as_str().unwrap_or_default();
                    !matches!(status, "queued" | "launching" | "running" | "killing")
                });
            if terminal {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "job {id} did not reach terminal state"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn assert_operator_untouched(&self) {
        for sentinel in &self.operator_sentinels {
            assert_eq!(
                sentinel.present,
                sentinel.path.exists(),
                "operator sentinel presence changed: {}",
                sentinel.path.display()
            );
            if sentinel.present {
                assert_eq!(
                    sentinel.bytes,
                    std::fs::read(&sentinel.path).unwrap_or_else(|error| {
                        panic!(
                            "read operator sentinel {}: {error}",
                            sentinel.path.display()
                        )
                    }),
                    "operator sentinel changed: {}",
                    sentinel.path.display()
                );
            }
        }
    }

    fn active_jobs(&self) -> Vec<String> {
        fn visit(path: &Path, jobs: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(path) else {
                return;
            };
            for entry in entries.flatten() {
                let entry_path = entry.path();
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_dir() {
                    if entry.file_name() == "active" {
                        if let Ok(active) = std::fs::read_dir(&entry_path) {
                            jobs.extend(active.flatten().filter_map(|entry| {
                                entry
                                    .file_type()
                                    .ok()
                                    .filter(std::fs::FileType::is_file)
                                    .map(|_| entry.file_name().to_string_lossy().into_owned())
                            }));
                        }
                    } else {
                        visit(&entry_path, jobs);
                    }
                }
            }
        }

        let mut jobs = Vec::new();
        visit(&self.target_root, &mut jobs);
        jobs.sort();
        jobs.dedup();
        jobs
    }

    fn cleanup_active_jobs(&self) -> bool {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        while Instant::now() < deadline {
            let jobs = self.active_jobs();
            if jobs.is_empty() {
                return true;
            }
            for job in jobs {
                if Instant::now() >= deadline {
                    return false;
                }
                let args = vec![
                    "--json".to_owned(),
                    "cancel".to_owned(),
                    job,
                    "--on".to_owned(),
                    "local".to_owned(),
                    "--grace".to_owned(),
                    "1s".to_owned(),
                ];
                let _ = try_wait_captured(
                    self.spawn_captured(&args),
                    CLEANUP_COMMAND_TIMEOUT,
                    "fixture cleanup",
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        self.active_jobs().is_empty()
    }

    fn wait_for_no_active_jobs(&self) {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        while Instant::now() < deadline {
            if self.active_jobs().is_empty() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!(
            "private target jobs remained active after bounded cancellation: {:?}",
            self.active_jobs()
        );
    }

    fn create_tmux_session(&self) {
        let mut command = Command::new("/usr/bin/tmux");
        command
            .env_clear()
            .env("HOME", &self.home)
            .env("TMPDIR", &self.tmp)
            .args([
                "-S",
                self.tmux_socket.to_str().expect("tmux socket utf8"),
                "new-session",
                "-d",
                "-s",
                "$7",
                "/bin/sh",
                "-c",
                "i=0; while [ \"$i\" -lt 20 ]; do printf 'tmux-pane\\n'; i=$((i+1)); done; sleep 20",
            ]);
        let output = wait_captured(
            spawn_captured_command(command, &self.root),
            COMMAND_TIMEOUT,
            "create private tmux session",
        );
        assert_eq!(
            output.status.code(),
            Some(0),
            "tmux failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let failed = std::thread::panicking();
        let mut tmux = Command::new("/usr/bin/tmux");
        tmux.env_clear()
            .env("HOME", &self.home)
            .env("TMPDIR", &self.tmp)
            .args([
                "-S",
                self.tmux_socket.to_str().unwrap_or_default(),
                "kill-server",
            ]);
        let _ = try_wait_captured(
            spawn_captured_command(tmux, &self.root),
            CLEANUP_COMMAND_TIMEOUT,
            "fixture tmux cleanup",
        );
        // A panic can leave a submitted target job in the active index.
        // Cancel those private jobs before removing their marker root;
        // every cleanup command and poll has its own finite deadline.
        let clean = self.cleanup_active_jobs();
        if failed || !clean {
            eprintln!("retained failed local CLI fixture: {}", self.root.display());
        } else {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

fn spawn_captured_command(mut command: Command, root: &Path) -> Spawned {
    let output_id = NEXT_CHILD.fetch_add(1, Ordering::Relaxed);
    let stdout_path = root.join(format!("child-{output_id}.stdout"));
    let stderr_path = root.join(format!("child-{output_id}.stderr"));
    let stdout = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&stdout_path)
        .expect("create bounded child stdout file");
    let stderr = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&stderr_path)
        .expect("create bounded child stderr file");
    // Regular files keep stdout and stderr separate without a reader thread
    // that can outlive a detached target process. The wait loop checks their
    // sizes and kills a noisy child before the fixture can accumulate output.
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("spawn bounded child");
    Spawned {
        child,
        stdout_path,
        stderr_path,
    }
}

fn read_child_file(path: &Path) -> Vec<u8> {
    let file = std::fs::File::open(path).expect("read child output file");
    let mut bounded = file.take((MAX_CHILD_OUTPUT + 1) as u64);
    let mut bytes = Vec::new();
    bounded.read_to_end(&mut bytes).expect("read child output");
    bytes
}

fn finish_captured(status: std::process::ExitStatus, spawned: Spawned) -> Output {
    let stdout = read_child_file(&spawned.stdout_path);
    let stderr = read_child_file(&spawned.stderr_path);
    let _ = std::fs::remove_file(&spawned.stdout_path);
    let _ = std::fs::remove_file(&spawned.stderr_path);
    drop(spawned);
    Output {
        status,
        stdout,
        stderr,
    }
}

#[derive(Clone, Copy)]
enum WaitFailure {
    Timeout,
    Output,
}

fn output_exceeded(spawned: &Spawned) -> bool {
    [&spawned.stdout_path, &spawned.stderr_path]
        .into_iter()
        .filter_map(|path| std::fs::metadata(path).ok())
        .any(|metadata| metadata.len() > MAX_CHILD_OUTPUT as u64)
}

fn try_wait_captured(
    mut spawned: Spawned,
    timeout: Duration,
    label: &str,
) -> Result<Output, WaitFailure> {
    let deadline = Instant::now() + timeout;
    let status = loop {
        if output_exceeded(&spawned) {
            let _ = spawned.child.kill();
            let status = spawned.child.wait().expect("reap noisy child");
            let _ = finish_captured(status, spawned);
            return Err(WaitFailure::Output);
        }
        match spawned.child.try_wait().expect("poll bounded child") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = spawned.child.kill();
                let status = spawned.child.wait().expect("reap timed-out child");
                let _ = finish_captured(status, spawned);
                return Err(WaitFailure::Timeout);
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    };
    let output = finish_captured(status, spawned);
    if output.stdout.len() > MAX_CHILD_OUTPUT || output.stderr.len() > MAX_CHILD_OUTPUT {
        let _ = label;
        Err(WaitFailure::Output)
    } else {
        Ok(output)
    }
}

fn wait_captured(spawned: Spawned, timeout: Duration, label: &str) -> Output {
    try_wait_captured(spawned, timeout, label).unwrap_or_else(|failure| match failure {
        WaitFailure::Timeout => panic!("{label} exceeded {timeout:?}"),
        WaitFailure::Output => panic!("{label} exceeded {MAX_CHILD_OUTPUT} bytes"),
    })
}

fn wait_for_first_line(path: &Path, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let bytes = read_child_file(path);
        assert!(
            bytes.len() <= MAX_CHILD_OUTPUT,
            "watch stdout exceeded {MAX_CHILD_OUTPUT} bytes"
        );
        if let Some(end) = bytes.iter().position(|byte| *byte == b'\n') {
            return String::from_utf8(bytes[..=end].to_vec()).expect("watch stdout UTF-8");
        }
        assert!(
            Instant::now() < deadline,
            "jobs watch did not emit a bounded first tick"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn local_cli_success_matrix() {
    let fixture = Fixture::new();

    let config = fixture.json(&["--json", "config", "check", "--no-probe"]);
    assert_eq!(config["command"], "config check");
    assert_eq!(config["ok"], true);

    let ping = fixture.json(&["--json", "ping", "--on", "local"]);
    assert_eq!(ping["command"], "ping");
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["results"].as_array().map_or(0, Vec::len), 1);

    let status = fixture.json(&["--json", "status", "--on", "local"]);
    assert_eq!(status["command"], "status");
    assert_eq!(status["ok"], true);
    assert_eq!(status["summary"]["reachable"], 1);

    let doctor_output = fixture.run(&["--json", "doctor", "--no-probe"]);
    assert!(
        matches!(doctor_output.status.code(), Some(0 | 1)),
        "doctor failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&doctor_output.stdout),
        String::from_utf8_lossy(&doctor_output.stderr)
    );
    let doctor = one_json(&doctor_output, &["--json", "doctor", "--no-probe"]);
    assert_eq!(doctor["command"], "doctor");
    assert_eq!(doctor["summary"]["fail"], 0);

    let run = fixture.json_lines(&[
        "--json",
        "run",
        "--on",
        "local",
        "--",
        "printf",
        "run-output\\n",
    ]);
    let run = run.first().expect("run envelope");
    assert_eq!(run["command"], "run");
    assert_eq!(run["ok"], true);
    assert_eq!(run["results"][0]["status"], "ok");
    assert!(
        run["results"][0]["stdout"]
            .as_str()
            .unwrap()
            .contains("run-output")
    );

    let success_manifest = fixture.root.join("success.toml");
    std::fs::write(
        &success_manifest,
        r#"[manifest]
name = "success"
on = "local"

[job]
command = ["sh", "-c", "printf 'job-output\\n'; printf 'job-error\\n' >&2"]
"#,
    )
    .expect("write success manifest");
    let success_path = success_manifest.to_str().expect("success path utf8");
    let submit_args = [
        "--json",
        "submit",
        "--drain",
        "--token",
        "success-token",
        success_path,
    ];
    let submit = fixture.json_lines(&submit_args);
    let placed = submit
        .iter()
        .find(|line| line["type"] == "job_placed")
        .expect("submit placement event");
    let job_id = placed["job_id"].as_str().expect("job id").to_owned();
    let finished = submit
        .iter()
        .find(|line| line["type"] == "job_finished")
        .expect("submit finish event");
    assert_eq!(finished["job_id"], job_id);
    assert_eq!(finished["status"], "exited:0");
    let summary = submit
        .iter()
        .find(|line| line["type"] == "summary")
        .expect("submit summary");
    assert_eq!(summary["ok"], true);
    assert_eq!(summary["summary"]["ok"], 1);

    let duplicate = fixture.json(&[
        "--json",
        "submit",
        "--drain",
        "--token",
        "success-token",
        success_path,
    ]);
    assert_eq!(duplicate["command"], "submit");
    assert_eq!(duplicate["idempotent"], true);

    let jobs = fixture.json(&["--json", "jobs", "--on", "local", "--all"]);
    assert_eq!(jobs["command"], "jobs");
    assert_eq!(jobs["summary"]["total"], 1);
    assert_eq!(jobs["results"][0]["job_id"], job_id);
    let detail = fixture.json(&["--json", "job", &job_id, "--on", "local"]);
    assert_eq!(detail["command"], "job");
    assert_eq!(detail["job_id"], job_id);
    assert_eq!(detail["status"], "exited:0");
    assert_eq!(detail["telemetry_context"]["read_by"], "cli");
    assert!(detail["telemetry_context"].is_object());
    assert_eq!(detail["stderr_tail"], "job-error\n");
    assert!(detail.get("stderr_tail_truncated").is_none());

    let logs = fixture.json_lines(&["--json", "logs", &job_id, "--on", "local"]);
    assert!(
        logs.iter().any(|line| line["type"] == "line"
            && line["text"]
                .as_str()
                .unwrap_or_default()
                .contains("job-output")),
        "finite log output: {logs:?}"
    );
    assert!(logs.iter().any(|line| line["type"] == "summary"));
    let followed = fixture.json_lines(&["--json", "logs", &job_id, "--on", "local", "--follow"]);
    assert!(
        followed.iter().any(|line| line["type"] == "line"
            && line["text"]
                .as_str()
                .unwrap_or_default()
                .contains("job-output")),
        "followed log output: {followed:?}"
    );
    assert!(followed.iter().any(|line| line["type"] == "summary"));

    let cancel_manifest = fixture.root.join("cancel.toml");
    std::fs::write(
        &cancel_manifest,
        r#"[manifest]
name = "cancel"
on = "local"

[job]
command = ["sleep", "30"]
"#,
    )
    .expect("write cancel manifest");
    let cancel_path = cancel_manifest.to_str().expect("cancel path utf8");
    let cancel_submit =
        fixture.json_lines(&["--json", "submit", "--token", "cancel-token", cancel_path]);
    let cancel_id = cancel_submit
        .iter()
        .find(|line| line["type"] == "job_placed")
        .and_then(|line| line["job_id"].as_str())
        .expect("cancel placement event")
        .to_owned();
    let cancel_args = vec![
        "--json".to_owned(),
        "cancel".to_owned(),
        cancel_id.clone(),
        "--on".to_owned(),
        "local".to_owned(),
        "--grace".to_owned(),
        "1s".to_owned(),
    ];
    let cancel_output = fixture.run_owned(&cancel_args);
    assert!(
        matches!(cancel_output.status.code(), Some(0 | 4)),
        "cancel failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&cancel_output.stdout),
        String::from_utf8_lossy(&cancel_output.stderr)
    );
    let cancel = parse_json_lines(&cancel_output, &["--json", "cancel"]);
    let cancel_row = cancel.first().expect("cancel result");
    assert_eq!(cancel_row["command"], "cancel");
    assert_eq!(cancel_row["ok"], true);
    assert!(matches!(
        cancel_row["result"].as_str(),
        Some("terminated" | "killed" | "already-gone")
    ));
    fixture.wait_terminal(&cancel_id);
    fixture.wait_for_no_active_jobs();

    let watch_args = vec![
        "--json".to_owned(),
        "jobs".to_owned(),
        "--on".to_owned(),
        "local".to_owned(),
        "--watch".to_owned(),
        "--interval".to_owned(),
        "1s".to_owned(),
    ];
    let watch = fixture.spawn_captured(&watch_args);
    let first = wait_for_first_line(&watch.stdout_path, WATCH_TIMEOUT);
    assert!(!first.trim().is_empty(), "jobs watch first tick was empty");
    let kill = if Path::new("/usr/bin/kill").is_file() {
        "/usr/bin/kill"
    } else {
        "/bin/kill"
    };
    let status = watch.child.id();
    let signal = Command::new(kill)
        .args(["-INT", &status.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("interrupt jobs watch");
    assert_eq!(signal.code(), Some(0), "kill jobs watch failed");
    let watch_output = wait_captured(watch, WATCH_TIMEOUT, "jobs watch");
    assert_eq!(
        watch_output.status.code(),
        Some(4),
        "jobs watch cancellation code"
    );
    let watch_lines = parse_json_lines(&watch_output, &["jobs watch"]);
    assert!(watch_lines.iter().any(|line| line["type"] == "summary"));

    let resume_manifest = fixture.root.join("resume.toml");
    std::fs::write(
        &resume_manifest,
        r#"[manifest]
name = "resume"
on = "local"
max_parallel = 1

[matrix]
seed = ["one", "two"]

[job]
command = ["sh", "-c", "printf 'resume-{seed}\\n'; sleep 3"]
"#,
    )
    .expect("write resume manifest");
    let resume_path = resume_manifest.to_str().expect("resume path utf8");
    let resume_submit =
        fixture.json_lines(&["--json", "submit", "--token", "resume-token", resume_path]);
    assert!(
        resume_submit
            .iter()
            .any(|line| line["type"] == "job_placed")
    );
    let resume_plan = fixture.json(&["--json", "resume", "resume", "--on", "local", "--plan"]);
    assert_eq!(resume_plan["command"], "resume");
    assert_eq!(resume_plan["plan"], true);
    assert!(
        resume_plan["remaining"].as_u64().unwrap_or(0) >= 1,
        "{resume_plan}"
    );
    let resumed_args = vec![
        "--json".to_owned(),
        "resume".to_owned(),
        "resume".to_owned(),
        "--on".to_owned(),
        "local".to_owned(),
    ];
    let resumed_output = fixture.run_owned(&resumed_args);
    assert_eq!(
        resumed_output.status.code(),
        Some(3),
        "resume partial placement failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&resumed_output.stdout),
        String::from_utf8_lossy(&resumed_output.stderr)
    );
    let resumed = parse_json_lines(&resumed_output, &["--json", "resume", "resume"]);
    assert!(resumed.iter().any(|line| line["type"] == "summary"));
    assert!(resumed.iter().any(|line| line["ok"] == true));
    fixture.wait_for_no_active_jobs();

    let pushed = fixture.json(&["--json", "sync", "push-local"]);
    assert_eq!(pushed["command"], "sync");
    assert_eq!(pushed["ok"], true);
    assert!(fixture.target_root.join("pushed/payload.txt").is_file());
    let pulled = fixture.json(&["--json", "sync", "pull-local"]);
    assert_eq!(pulled["command"], "sync");
    assert_eq!(pulled["ok"], true);
    assert_eq!(
        std::fs::read_to_string(fixture.home.join("pulled/local/payload.txt"))
            .expect("read pulled sync payload"),
        "sync-payload\n"
    );

    let source_file = fixture.source.join("payload.txt").display().to_string();
    let copy_destination = fixture
        .target_root
        .join("copy/nested/")
        .display()
        .to_string();
    let copied = fixture.assert_success_owned(&[
        "--json".to_owned(),
        "copy".to_owned(),
        "--on".to_owned(),
        "local".to_owned(),
        "--mkpath".to_owned(),
        source_file,
        copy_destination,
    ]);
    let copied_lines = parse_json_lines(&copied, &["--json", "copy"]);
    assert_eq!(copied_lines[0]["command"], "copy");
    assert_eq!(copied_lines[0]["ok"], true);
    assert_eq!(
        std::fs::read_to_string(fixture.target_root.join("copy/nested/payload.txt"))
            .expect("read copied payload"),
        "sync-payload\n"
    );

    let fetch_remote = fixture
        .target_root
        .join("copy/nested/payload.txt")
        .display()
        .to_string();
    let fetch_into = fixture.home.join("fetched/{host}/").display().to_string();
    let fetched = fixture.assert_success_owned(&[
        "--json".to_owned(),
        "fetch".to_owned(),
        "--on".to_owned(),
        "local".to_owned(),
        fetch_remote,
        fetch_into,
    ]);
    let fetched_lines = parse_json_lines(&fetched, &["--json", "fetch"]);
    assert_eq!(fetched_lines[0]["command"], "fetch");
    assert_eq!(fetched_lines[0]["ok"], true);
    assert_eq!(
        std::fs::read_to_string(fixture.home.join("fetched/local/payload.txt"))
            .expect("read fetched payload"),
        "sync-payload\n"
    );

    fixture.create_tmux_session();
    let sessions = fixture.json(&["--json", "sessions", "--on", "local"]);
    assert_eq!(sessions["command"], "sessions");
    assert!(
        sessions["results"].as_array().unwrap().iter().any(|row| {
            row["name"] == "$7" && row["backend"] == "tmux" && row["exited"] == false
        })
    );
    let peek_deadline = Instant::now() + Duration::from_secs(5);
    let peek = loop {
        let candidate = fixture.json_lines(&["--json", "peek", "local/$7", "--lines", "10"]);
        let has_pane = candidate.iter().any(|line| {
            line["type"] == "pane"
                && line["text"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("tmux-pane")
        });
        if has_pane || Instant::now() >= peek_deadline {
            break candidate;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    assert!(
        peek.iter().any(|line| {
            line["type"] == "pane"
                && line["text"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("tmux-pane")
        }),
        "peek output missing tmux pane: {peek:?}"
    );
    let attach = fixture.json(&["--json", "attach", "local/$7"]);
    assert_eq!(attach["command"], "attach");
    assert_eq!(attach["host"], "local");
    assert_eq!(attach["session"], "$7");
    assert_eq!(attach["executed"], false);
    let argv = attach["argv"].as_array().expect("attach argv");
    assert_eq!(argv.first().and_then(Value::as_str), Some("tmux"));
    assert!(
        !argv.iter().any(|arg| arg.as_str() == Some("ssh")),
        "local attach used ssh: {attach}"
    );

    fixture.assert_operator_untouched();
    assert!(
        !fixture.ssh_calls.exists()
            || std::fs::read(&fixture.ssh_calls)
                .unwrap_or_default()
                .is_empty(),
        "local matrix invoked SSH: {}",
        fixture.ssh_calls.display()
    );
    assert!(!fixture.gpu_calls.exists(), "real GPU marker was touched");
}

#[test]
fn mixed_sync_preflights_remote_path_before_local_rsync() {
    let fixture = Fixture::new();
    let destination = fixture.tmp.join("mixed").join("a$b");
    let source = toml_string(&format!("{}/", fixture.source.display()));
    let mixed_destination = toml_string(&format!("@mixed:{}/", destination.display()));
    let local_destination = toml_string(&format!("local:{}/", destination.display()));
    let mut config = std::fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        r#"

[hosts.remote]
addr = "remote.invalid"
slots = 1

[groups]
mixed = ["local", "remote"]

[sync.mixed-dollar]
direction = "push"
sources = [{source}]
to = {mixed_destination}
mkpath = true

[sync.local-dollar]
direction = "push"
sources = [{source}]
to = {local_destination}
mkpath = true
"#,
    )
    .expect("format mixed sync fixture config");
    std::fs::write(&fixture.config, config).expect("append mixed sync fixture config");

    let mixed = fixture.run(&["--json", "sync", "mixed-dollar"]);
    assert_eq!(
        mixed.status.code(),
        Some(2),
        "mixed sync must be usage error"
    );
    let mixed_body = parse_json_lines(&mixed, &["--json", "sync", "mixed-dollar"]);
    assert_eq!(mixed_body.len(), 1);
    assert_eq!(mixed_body[0]["command"], "sync");
    assert_eq!(mixed_body[0]["ok"], false);
    assert_eq!(mixed_body[0]["code"], "invalid_arguments");
    assert!(
        mixed_body[0]["error"]
            .as_str()
            .unwrap_or_default()
            .contains("remote path")
    );
    assert!(
        !destination.exists(),
        "mixed preflight created local destination: {}",
        destination.display()
    );
    assert!(
        !destination
            .parent()
            .expect("dollar destination parent")
            .exists(),
        "mixed preflight created local destination parent"
    );
    assert!(
        !fixture.ssh_calls.exists()
            || std::fs::read(&fixture.ssh_calls)
                .unwrap_or_default()
                .is_empty(),
        "mixed preflight reached SSH"
    );

    let local = fixture.assert_success(&["--json", "sync", "local-dollar"]);
    let local_body = one_json(&local, &["--json", "sync", "local-dollar"]);
    assert_eq!(local_body["command"], "sync");
    assert_eq!(local_body["ok"], true);
    assert_eq!(
        std::fs::read_to_string(destination.join("payload.txt")).expect("local dollar payload"),
        "sync-payload\n"
    );
    assert!(
        !fixture.ssh_calls.exists()
            || std::fs::read(&fixture.ssh_calls)
                .unwrap_or_default()
                .is_empty(),
        "local dollar sync invoked SSH"
    );
    fixture.assert_operator_untouched();
}

fn write_executable(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .unwrap_or_else(|error| panic!("chmod {}: {error}", path.display()));
}

fn shell_quote(path: &Path) -> String {
    let text = path.to_string_lossy();
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn toml_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('\"', "\\\""))
}

fn operator_sentinels() -> Vec<Sentinel> {
    let mut bases = Vec::new();
    if let Some(path) = std::env::var_os("XDG_STATE_HOME") {
        bases.push(PathBuf::from(path));
    }
    if let Some(home) = std::env::var_os("HOME") {
        bases.push(PathBuf::from(home).join(".local/state"));
    }
    bases.sort();
    bases.dedup();
    bases
        .into_iter()
        .flat_map(|base| {
            [
                base.join("spacedeck/audit.jsonl"),
                base.join("spacedeck/usage.tsv"),
                base.join("spacedeck/ledger.jsonl"),
            ]
        })
        .map(|path| {
            let bytes = std::fs::read(&path).unwrap_or_default();
            Sentinel {
                present: path.is_file(),
                path,
                bytes,
            }
        })
        .collect()
}

fn one_json(output: &Output, args: &[&str]) -> Value {
    let lines = parse_json_lines(output, args);
    assert_eq!(
        lines.len(),
        1,
        "expected one JSON line for {args:?}: {lines:?}"
    );
    lines.into_iter().next().unwrap()
}

fn parse_json_lines(output: &Output, args: &[&str]) -> Vec<Value> {
    parse_json_text(
        &String::from_utf8_lossy(&output.stdout),
        &format!("{args:?}"),
    )
}

fn parse_json_text(text: &str, command: &str) -> Vec<Value> {
    if let Ok(value) = serde_json::from_str(text.trim()) {
        return vec![value];
    }
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line)
                .unwrap_or_else(|error| panic!("malformed JSON from {command}: {error}: {line}"))
        })
        .collect()
}
