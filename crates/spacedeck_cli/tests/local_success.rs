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
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
use spacedeck::contract;
use spacedeck::inventory::Host;
use spacedeck::job::{JobId, JobMeta, StateRoot};
use spacedeck::launch::PollScope;
use spacedeck::local::HostTransport;
use spacedeck::run::RunId;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck_test_support::Sentinels;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, FileType, OpenOptions, Permissions};
use std::process::ExitStatus;
use std::{env, fs, io, process, thread};
use tokio::{runtime, time};

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);
static NEXT_CHILD: AtomicU64 = AtomicU64::new(0);

const COMMAND_TIMEOUT: Duration = Duration::from_secs(45);
const WATCH_TIMEOUT: Duration = Duration::from_secs(8);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(8);
const CLEANUP_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_CHILD_OUTPUT: usize = 8 * 1024 * 1024;

struct Spawned {
    child: Child,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

#[derive(Default)]
struct TargetStateSnapshot {
    active: Vec<String>,
    retained: Vec<JobId>,
}

struct ReleaseGate {
    path: PathBuf,
    released: bool,
}

impl ReleaseGate {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            released: false,
        }
    }

    fn release(&mut self) -> io::Result<()> {
        if !self.released {
            fs::write(&self.path, b"release")?;
            self.released = true;
        }
        Ok(())
    }
}

impl Drop for ReleaseGate {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        let _ = fs::remove_file(&self.stdout_path);
        let _ = fs::remove_file(&self.stderr_path);
    }
}

struct Fixture {
    root: PathBuf,
    home: PathBuf,
    state: PathBuf,
    config_home: PathBuf,
    cache: PathBuf,
    data: PathBuf,
    config_dirs: PathBuf,
    data_dirs: PathBuf,
    runtime: PathBuf,
    tmp: PathBuf,
    target_root: PathBuf,
    bin: PathBuf,
    source: PathBuf,
    config: PathBuf,
    tmux_socket: PathBuf,
    ssh_calls: PathBuf,
    gpu_calls: PathBuf,
    state_sentinels: Sentinels,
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
        let root = spacedeck_test_support::scratch_root().join(format!(
            "sd-ls-{:x}-{stamp:x}-{:x}",
            process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).expect("create fixture root");
        fs::set_permissions(&root, Permissions::from_mode(0o700)).expect("restrict fixture root");

        let home = root.join("home");
        let state = root.join("state");
        let config_home = root.join("config-home");
        let cache = root.join("cache");
        let data = root.join("data");
        let config_dirs = root.join("config-dirs");
        let data_dirs = root.join("data-dirs");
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
            &config_dirs,
            &data_dirs,
            &runtime,
            &tmp,
            &bin,
            &source,
        ] {
            fs::create_dir_all(dir).expect("create fixture directory");
            fs::set_permissions(dir, Permissions::from_mode(0o700))
                .expect("restrict fixture directory");
        }
        fs::create_dir(&target_root).expect("create exclusive fixture target root");
        fs::set_permissions(&target_root, Permissions::from_mode(0o700))
            .expect("restrict fixture target root");
        assert!(root.is_absolute(), "fixture root must be absolute");
        assert!(target_root.is_absolute(), "target state must be absolute");

        let tmux_socket = root.join("t.sock");
        let ssh_calls = root.join("ssh.calls");
        let gpu_calls = root.join("gpu.calls");
        let config = root.join("config.toml");
        let user = env::var("USER").unwrap_or_else(|_| "spacedeck-fixture".to_owned());
        let machine_id = fs::read_to_string("/etc/machine-id")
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

        fs::write(source.join("payload.txt"), b"sync-payload\n").expect("write source");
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
        fs::write(&config, config_text).expect("write fixture config");
        // Every child runs with XDG_STATE_HOME set, so spacedeck's state must
        // land there and never in HOME's default location. Watching that
        // default proves the redirection without reading the account's real
        // state, which other spacedeck users change; an audit record in
        // the private state home shows the state did land there.
        let state_sentinels = Sentinels::capture(&home.join(".local/state"));

        Self {
            root,
            home,
            state,
            config_home,
            cache,
            data,
            config_dirs,
            data_dirs,
            runtime,
            tmp,
            target_root,
            bin,
            source,
            config,
            tmux_socket,
            ssh_calls,
            gpu_calls,
            state_sentinels,
            user,
        }
    }

    fn command(&self, args: &[String]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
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
            .env("XDG_CONFIG_DIRS", &self.config_dirs)
            .env("XDG_DATA_DIRS", &self.data_dirs)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(args);
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        let owned: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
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
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_running(&self, id: &str) {
        let deadline = Instant::now() + COMMAND_TIMEOUT;
        loop {
            let body = self.json(&["--json", "jobs", "--on", "local", "--all"]);
            let running = body["results"]
                .as_array()
                .and_then(|rows| rows.iter().find(|row| row["job_id"] == id))
                .is_some_and(|row| row["status"] == "running");
            if running {
                return;
            }
            assert!(Instant::now() < deadline, "job {id} did not start running");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn assert_state_redirected(&self) {
        self.state_sentinels.assert_unchanged();
        spacedeck_test_support::assert_audited(&self.state);
    }

    fn active_jobs(&self) -> Vec<String> {
        fn visit(path: &Path, jobs: &mut Vec<String>) {
            let Ok(entries) = fs::read_dir(path) else {
                return;
            };
            for entry in entries.flatten() {
                let entry_path = entry.path();
                let Ok(file_type) = entry.file_type() else {
                    continue;
                };
                if file_type.is_dir() {
                    if entry.file_name() == "active" {
                        if let Ok(active) = fs::read_dir(&entry_path) {
                            jobs.extend(active.flatten().filter_map(|entry| {
                                entry
                                    .file_type()
                                    .ok()
                                    .filter(FileType::is_file)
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

    fn cleanup_active_jobs(&self) -> Result<(), String> {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        while Instant::now() < deadline {
            let jobs = self.active_jobs_for_cleanup()?;
            if jobs.is_empty() {
                return self.prove_retained_jobs_quiescent();
            }
            for job in jobs {
                if Instant::now() >= deadline {
                    return Err("cleanup deadline expired before all owned cancels ran".to_owned());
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
            thread::sleep(Duration::from_millis(50));
        }
        let remaining = self.active_jobs_for_cleanup()?;
        if remaining.is_empty() {
            self.prove_retained_jobs_quiescent()
        } else {
            Err(format!(
                "active private jobs remain after bounded cancellation: {remaining:?}"
            ))
        }
    }

    fn active_jobs_for_cleanup(&self) -> Result<Vec<String>, String> {
        Ok(self.target_state_snapshot()?.active)
    }

    fn prove_retained_jobs_quiescent(&self) -> Result<(), String> {
        let expected = self.target_state_snapshot()?.retained;

        let host = Host {
            name: "local".to_owned(),
            addr: "local".to_owned(),
            local: true,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: true,
            strict_gpu: false,
            strict_runner: false,
            path: None,
            state_root: Some(self.target_root.to_string_lossy().into_owned()),
            mac: None,
            reserve: None,
            window: None,
            identity: None,
        };
        let transport = HostTransport::from_ssh(SshTransport::new(
            SshConfigFile::default(),
            self.user.clone(),
        ));
        let client = spacedeck::jobs::JobClient::new(&transport);
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("create bounded fixture cleanup runtime: {error}"))?;

        runtime.block_on(async {
            let deadline = time::Instant::now() + CLEANUP_TIMEOUT;
            let mut last = "all-jobs cleanup proof did not complete".to_owned();
            loop {
                let poll = time::timeout_at(
                    deadline,
                    client.poll_scoped(&host, &[], PollScope::All),
                )
                .await
                .map_err(|_| format!("{last}; cleanup poll deadline expired"))?
                .map_err(|error| format!("complete private all-jobs poll failed: {error}"))?;

                let mut observed = BTreeMap::new();
                for observation in &poll.jobs {
                    let id = observation.id.clone();
                    if observed.insert(id.clone(), observation).is_some() {
                        return Err(format!("duplicate all-jobs observation for {id}"));
                    }
                }
                let expected_set: BTreeSet<_> = expected.iter().cloned().collect();
                let observed_set: BTreeSet<_> = observed.keys().cloned().collect();
                if expected_set != observed_set {
                    last = format!(
                        "all-jobs poll identity set differed from retained target directories: expected={expected_set:?}, observed={observed_set:?}"
                    );
                } else if let Some((id, observation)) = observed.iter().find(|(_, observation)| {
                    !observation.status.is_terminal()
                        || observation.group_alive
                        || observation.supervisor_alive
                        || observation.liveness_error.is_some()
                        || observation.run_id_error.is_some()
                }) {
                    last = format!(
                        "job {id} lacks terminal, diagnostic-free quiescence: status={:?}, group_alive={}, supervisor_alive={}, liveness_error={:?}, run_id_error={:?}",
                        observation.status,
                        observation.group_alive,
                        observation.supervisor_alive,
                        observation.liveness_error,
                        observation.run_id_error
                    );
                } else {
                    return Ok(());
                }

                let remaining = deadline.saturating_duration_since(time::Instant::now());
                if remaining.is_zero() {
                    return Err(last);
                }
                time::sleep(remaining.min(Duration::from_millis(100))).await;
            }
        })
    }

    fn target_state_snapshot(&self) -> Result<TargetStateSnapshot, String> {
        fn require_private_directory(path: &Path, description: &str) -> Result<(), String> {
            let metadata = fs::symlink_metadata(path)
                .map_err(|error| format!("inspect {description} {}: {error}", path.display()))?;
            if !metadata.file_type().is_dir() || metadata.mode() & 0o777 != 0o700 {
                return Err(format!(
                    "{description} is not a private non-symlink directory: {}",
                    path.display()
                ));
            }
            Ok(())
        }

        fn validate_job_tree(path: &Path) -> Result<(), String> {
            let entries = fs::read_dir(path)
                .map_err(|error| format!("read retained job state {}: {error}", path.display()))?;
            for entry in entries {
                let entry = entry.map_err(|error| {
                    format!("read retained job entry under {}: {error}", path.display())
                })?;
                let entry_path = entry.path();
                let metadata = fs::symlink_metadata(&entry_path).map_err(|error| {
                    format!(
                        "inspect retained job state {}: {error}",
                        entry_path.display()
                    )
                })?;
                if metadata.file_type().is_dir() {
                    validate_job_tree(&entry_path)?;
                } else if !metadata.file_type().is_file() {
                    return Err(format!(
                        "symlink or unsupported file type in retained job state: {}",
                        entry_path.display()
                    ));
                }
            }
            Ok(())
        }

        fn visit(path: &Path, snapshot: &mut TargetStateSnapshot) -> Result<(), String> {
            let entries = fs::read_dir(path).map_err(|error| {
                format!("read private target state {}: {error}", path.display())
            })?;
            for entry in entries {
                let entry = entry.map_err(|error| {
                    format!(
                        "read private target state entry under {}: {error}",
                        path.display()
                    )
                })?;
                let entry_path = entry.path();
                let file_type = entry.file_type().map_err(|error| {
                    format!(
                        "inspect private target state {}: {error}",
                        entry_path.display()
                    )
                })?;
                if file_type.is_symlink() {
                    return Err(format!(
                        "symlink in private target state: {}",
                        entry_path.display()
                    ));
                }
                if !file_type.is_dir() && !file_type.is_file() {
                    return Err(format!(
                        "unsupported file type in private target state: {}",
                        entry_path.display()
                    ));
                }
                if !file_type.is_dir() {
                    continue;
                }
                let directory = entry.file_name();
                if directory == "active" {
                    for active in fs::read_dir(&entry_path).map_err(|error| {
                        format!(
                            "read private active index {}: {error}",
                            entry_path.display()
                        )
                    })? {
                        let active = active.map_err(|error| {
                            format!(
                                "read private active entry under {}: {error}",
                                entry_path.display()
                            )
                        })?;
                        let active_path = active.path();
                        if !active
                            .file_type()
                            .map_err(|error| {
                                format!(
                                    "inspect private active entry {}: {error}",
                                    active_path.display()
                                )
                            })?
                            .is_file()
                        {
                            return Err(format!(
                                "non-file in private active index: {}",
                                active_path.display()
                            ));
                        }
                        let name = active.file_name().into_string().map_err(|_| {
                            format!("non-UTF-8 private active job ID: {}", active_path.display())
                        })?;
                        JobId::parse(&name).map_err(|error| {
                            format!("invalid private active job ID {name:?}: {error}")
                        })?;
                        snapshot.active.push(name);
                    }
                } else if directory == "jobs" {
                    for job in fs::read_dir(&entry_path).map_err(|error| {
                        format!("read retained jobs under {}: {error}", entry_path.display())
                    })? {
                        let job = job.map_err(|error| {
                            format!("read retained job under {}: {error}", entry_path.display())
                        })?;
                        let job_path = job.path();
                        if !job
                            .file_type()
                            .map_err(|error| {
                                format!("inspect retained job {}: {error}", job_path.display())
                            })?
                            .is_dir()
                        {
                            return Err(format!(
                                "non-directory in retained jobs: {}",
                                job_path.display()
                            ));
                        }
                        let name = job.file_name().into_string().map_err(|_| {
                            format!("non-UTF-8 retained job ID: {}", job_path.display())
                        })?;
                        let id = JobId::parse(&name).map_err(|error| {
                            format!("invalid retained job ID {name:?}: {error}")
                        })?;
                        validate_job_tree(&job_path)?;
                        snapshot.retained.push(id);
                    }
                } else {
                    visit(&entry_path, snapshot)?;
                }
            }
            Ok(())
        }

        let mut snapshot = TargetStateSnapshot::default();
        if self.target_root.parent() != Some(self.root.as_path()) {
            return Err("private target root is outside the fixture root".to_owned());
        }
        require_private_directory(&self.root, "fixture root")?;
        require_private_directory(&self.target_root, "private target root")?;
        visit(&self.target_root, &mut snapshot)?;
        snapshot.active.sort();
        snapshot.retained.sort();
        if snapshot.active.windows(2).any(|pair| pair[0] == pair[1])
            || snapshot.retained.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err("duplicate job identity in private target state".to_owned());
        }
        Ok(snapshot)
    }

    fn wait_for_no_active_jobs(&self) {
        let deadline = Instant::now() + CLEANUP_TIMEOUT;
        while Instant::now() < deadline {
            if self.active_jobs().is_empty() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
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
        let failed = thread::panicking();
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
        if failed {
            eprintln!("retained failed local CLI fixture: {}", self.root.display());
        } else if let Err(error) = clean {
            eprintln!(
                "retained local CLI fixture without cleanup proof: {}; {error}",
                self.root.display()
            );
        } else if let Err(error) = fs::remove_dir_all(&self.root) {
            eprintln!(
                "could not remove proven local CLI fixture {}: {error}",
                self.root.display()
            );
        }
    }
}

fn spawn_captured_command(mut command: Command, root: &Path) -> Spawned {
    let output_id = NEXT_CHILD.fetch_add(1, Ordering::Relaxed);
    let stdout_path = root.join(format!("child-{output_id}.stdout"));
    let stderr_path = root.join(format!("child-{output_id}.stderr"));
    let stdout = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&stdout_path)
        .expect("create bounded child stdout file");
    let stderr = OpenOptions::new()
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
    let file = File::open(path).expect("read child output file");
    let mut bounded = file.take((MAX_CHILD_OUTPUT + 1) as u64);
    let mut bytes = Vec::new();
    bounded.read_to_end(&mut bytes).expect("read child output");
    bytes
}

fn finish_captured(status: ExitStatus, spawned: Spawned) -> Output {
    let stdout = read_child_file(&spawned.stdout_path);
    let stderr = read_child_file(&spawned.stderr_path);
    let _ = fs::remove_file(&spawned.stdout_path);
    let _ = fs::remove_file(&spawned.stderr_path);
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
        .filter_map(|path| fs::metadata(path).ok())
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
            None => thread::sleep(Duration::from_millis(20)),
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
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_file(path: &Path, timeout: Duration, label: &str) {
    let deadline = Instant::now() + timeout;
    while !path.is_file() {
        assert!(Instant::now() < deadline, "{label} did not appear");
        thread::sleep(Duration::from_millis(20));
    }
}

fn process_groups_started(path: &Path) -> Vec<i32> {
    fs::read_to_string(path)
        .expect("read private job process-group log")
        .lines()
        .map(|line| {
            line.split_whitespace()
                .nth(1)
                .expect("job process-group log field")
                .parse()
                .expect("job process-group id")
        })
        .collect()
}

fn process_group_is_alive(pgid: i32) -> bool {
    let kill = if Path::new("/usr/bin/kill").is_file() {
        "/usr/bin/kill"
    } else {
        "/bin/kill"
    };
    Command::new(kill)
        .args(["-0", "--", &format!("-{pgid}")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn wait_for_process_groups_to_exit(path: &Path) {
    let groups = process_groups_started(path);
    assert!(!groups.is_empty(), "no job process groups recorded");
    let deadline = Instant::now() + CLEANUP_TIMEOUT;
    loop {
        let alive: Vec<_> = groups
            .iter()
            .copied()
            .filter(|pgid| process_group_is_alive(*pgid))
            .collect();
        if alive.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "job process groups remained alive: {alive:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }
}

fn parse_framed_ndjson(output: &Output, args: &[&str]) -> Vec<Value> {
    let bytes = &output.stdout;
    assert!(!bytes.is_empty(), "empty NDJSON stdout for {args:?}");
    assert_eq!(
        bytes.last(),
        Some(&b'\n'),
        "NDJSON lacks final LF for {args:?}"
    );

    bytes[..bytes.len() - 1]
        .split(|byte| *byte == b'\n')
        .map(|line| {
            assert!(!line.is_empty(), "blank NDJSON record for {args:?}");
            assert!(!line.contains(&b'\r'), "CR in NDJSON record for {args:?}");
            serde_json::from_slice(line)
                .unwrap_or_else(|error| panic!("malformed NDJSON from {args:?}: {error}"))
        })
        .collect()
}

fn assert_stream_closes_for(events: &[Value], hosts: &[&str]) {
    let summaries: Vec<_> = events
        .iter()
        .enumerate()
        .filter(|(_, event)| event["type"] == "summary")
        .collect();
    let [summary] = summaries.as_slice() else {
        panic!("expected one summary: {events:?}");
    };
    assert_eq!(summary.0, events.len() - 1, "summary must be final");

    for host in hosts {
        let done: Vec<_> = events
            .iter()
            .enumerate()
            .filter(|(_, event)| event["type"] == "host_done" && event["host"] == *host)
            .collect();
        assert_eq!(
            done.len(),
            1,
            "expected one host_done for {host}: {events:?}"
        );
        assert!(
            events.iter().enumerate().all(|(index, event)| {
                event["host"] != *host || event["type"] != "line" || index < done[0].0
            }),
            "host_done preceded a line for {host}: {events:?}"
        );
    }
}

#[test]
fn local_cli_run_stream_emits_framed_ndjson_for_success_and_failures() {
    let fixture = Fixture::new();
    let stream_tool = fixture.bin.join("sd-stream-output");
    write_executable(
        &stream_tool,
        "#!/bin/sh\nprintf '%s\\n' 'stdout-é'\nprintf '%s\\n' 'literal\\n雪'\nprintf '%s\\n' 'stderr-λ' >&2\n",
    );

    let missing_root = fixture.root.join("missing-target-state");
    fs::create_dir(&missing_root).expect("create second private target root");
    let missing_path = toml_string("/usr/bin:/bin");
    let missing_root = toml_string(&missing_root.display().to_string());
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        "\n[hosts.missing]\nlocal = true\nslots = 1\npath = {missing_path}\nstate_root = {missing_root}\n",
    )
    .expect("append second private local host");
    fs::write(&fixture.config, config).expect("write private fixture config");

    let success_args = [
        "--json",
        "run",
        "--on",
        "local",
        "--stream",
        "--",
        "sd-stream-output",
    ];
    let success = fixture.run(&success_args);
    assert_eq!(success.status.code(), Some(0));
    let success_events = parse_framed_ndjson(&success, &success_args);
    assert!(
        success_events
            .iter()
            .all(|event| event["schema"] == "spacedeck/v1")
    );
    assert_stream_closes_for(&success_events, &["local"]);
    let success_lines: Vec<_> = success_events
        .iter()
        .filter(|event| event["type"] == "line")
        .collect();
    assert_eq!(
        success_lines.len(),
        3,
        "success stream lines: {success_events:?}"
    );
    assert!(success_lines.iter().any(|event| {
        event["host"] == "local" && event["stream"] == "stdout" && event["text"] == "stdout-é"
    }));
    assert!(success_lines.iter().any(|event| {
        event["host"] == "local" && event["stream"] == "stdout" && event["text"] == r"literal\n雪"
    }));
    assert!(success_lines.iter().any(|event| {
        event["host"] == "local" && event["stream"] == "stderr" && event["text"] == "stderr-λ"
    }));
    let escaped_literal = "\"text\":\"literal\\\\n雪\"".as_bytes();
    assert!(
        success
            .stdout
            .windows(escaped_literal.len())
            .any(|window| window == escaped_literal),
        "raw NDJSON did not escape literal backslash-n as JSON: {}",
        String::from_utf8_lossy(&success.stdout)
    );
    let done = success_events
        .iter()
        .find(|event| event["type"] == "host_done")
        .expect("success host_done");
    assert_eq!(done["host"], "local");
    assert_eq!(done["status"], "ok");
    assert_eq!(done["exit"], 0);
    let summary = success_events.last().expect("success summary");
    assert_eq!(summary["ok"], true);
    assert_eq!(summary["summary"]["total"], 1);
    assert_eq!(summary["summary"]["ok"], 1);
    assert_eq!(summary["summary"]["failed"], 0);

    let partial_args = [
        "--json",
        "run",
        "--on",
        "local,missing",
        "--stream",
        "--",
        "sd-stream-output",
    ];
    let partial = fixture.run(&partial_args);
    assert_eq!(partial.status.code(), Some(1));
    let partial_events = parse_framed_ndjson(&partial, &partial_args);
    assert!(
        partial_events
            .iter()
            .all(|event| event["schema"] == "spacedeck/v1")
    );
    assert_stream_closes_for(&partial_events, &["local", "missing"]);
    let partial_done: Vec<_> = partial_events
        .iter()
        .filter(|event| event["type"] == "host_done")
        .collect();
    assert_eq!(partial_done.len(), 2);
    assert!(partial_done.iter().any(|event| {
        event["host"] == "local" && event["status"] == "ok" && event["exit"] == 0
    }));
    assert!(partial_done.iter().any(|event| {
        event["host"] == "missing" && event["status"] == "failed" && event["exit"] == 127
    }));
    let partial_summary = partial_events.last().expect("partial summary");
    assert_eq!(partial_summary["ok"], false);
    assert_eq!(partial_summary["summary"]["total"], 2);
    assert_eq!(partial_summary["summary"]["ok"], 1);
    assert_eq!(partial_summary["summary"]["failed"], 1);
    assert_eq!(partial_summary["summary"]["unreachable"], 0);

    let missing_executable = fixture.root.join("never-created-stream-payload");
    assert!(
        !missing_executable.exists(),
        "all-fail payload unexpectedly exists"
    );
    let missing_executable = missing_executable
        .to_str()
        .expect("missing payload path is UTF-8");
    let failure_args = [
        "--json",
        "run",
        "--on",
        "local,missing",
        "--stream",
        "--",
        missing_executable,
    ];
    let failure = fixture.run(&failure_args);
    assert_eq!(failure.status.code(), Some(3));
    let failure_events = parse_framed_ndjson(&failure, &failure_args);
    assert!(
        failure_events
            .iter()
            .all(|event| event["schema"] == "spacedeck/v1")
    );
    assert_stream_closes_for(&failure_events, &["local", "missing"]);
    let failure_done: Vec<_> = failure_events
        .iter()
        .filter(|event| event["type"] == "host_done")
        .collect();
    assert_eq!(failure_done.len(), 2);
    assert!(
        failure_done
            .iter()
            .all(|event| { event["status"] == "failed" && event["exit"] == 127 })
    );
    let failure_summary = failure_events.last().expect("failure summary");
    assert_eq!(failure_summary["ok"], false);
    assert_eq!(failure_summary["summary"]["total"], 2);
    assert_eq!(failure_summary["summary"]["ok"], 0);
    assert_eq!(failure_summary["summary"]["failed"], 2);
    assert_eq!(failure_summary["summary"]["unreachable"], 0);

    fixture.assert_state_redirected();
    assert!(
        fixture.active_jobs().is_empty(),
        "stream run left private active jobs"
    );
    assert!(
        !fixture.ssh_calls.exists() || fs::read(&fixture.ssh_calls).unwrap_or_default().is_empty(),
        "local stream run invoked SSH"
    );
}

#[test]
fn local_cli_run_selection_is_exact_and_legacy_state_cannot_place() {
    let fixture = Fixture::new();
    let manifest = fixture.root.join("selection.toml");
    fs::write(
        &manifest,
        r#"[manifest]
name = "selection"
on = "local"

[job]
command = ["true"]
"#,
    )
    .expect("write coordinated selection manifest");
    let path = manifest.to_str().expect("selection manifest path UTF-8");

    let first = fixture.json_lines(&["--json", "submit", "--drain", path]);
    let second = fixture.json_lines(&["--json", "submit", "--drain", path]);
    let first_run_id = first
        .iter()
        .find_map(|line| line["run_id"].as_str())
        .expect("first independent run id")
        .to_owned();
    let second_run_id = second
        .iter()
        .find_map(|line| line["run_id"].as_str())
        .expect("second independent run id")
        .to_owned();
    assert_ne!(
        first_run_id, second_run_id,
        "explicit submits are independent runs"
    );
    assert!(first.iter().all(|line| line["run_id"] == first_run_id));
    assert!(second.iter().all(|line| line["run_id"] == second_run_id));

    let ambiguous_args = ["--json", "resume", "selection", "--on", "local"];
    let ambiguous = fixture.run(&ambiguous_args);
    assert_eq!(ambiguous.status.code(), Some(2));
    let ambiguous = one_json(&ambiguous, &ambiguous_args);
    assert_eq!(ambiguous["schema"], "spacedeck/v1");
    assert_eq!(ambiguous["ok"], false);
    assert_eq!(ambiguous["code"], "invalid_arguments");
    let ambiguous_error = ambiguous["error"].as_str().expect("ambiguity message");
    assert!(ambiguous_error.contains("--run-id"), "{ambiguous_error}");
    assert!(ambiguous_error.contains(&first_run_id), "{ambiguous_error}");
    assert!(
        ambiguous_error.contains(&second_run_id),
        "{ambiguous_error}"
    );

    let selected = fixture.json(&[
        "--json",
        "resume",
        "selection",
        "--run-id",
        &first_run_id,
        "--on",
        "local",
        "--plan",
    ]);
    assert_eq!(selected["command"], "resume");
    assert_eq!(selected["schema"], "spacedeck/v1");
    assert_eq!(selected["run_id"], first_run_id);

    let unknown_run_id = if first_run_id == "f".repeat(64) || second_run_id == "f".repeat(64) {
        "e".repeat(64)
    } else {
        "f".repeat(64)
    };
    let unknown_args = [
        "--json",
        "resume",
        "selection",
        "--run-id",
        &unknown_run_id,
        "--on",
        "local",
    ];
    let unknown = fixture.run(&unknown_args);
    assert_eq!(unknown.status.code(), Some(2));
    let unknown = one_json(&unknown, &unknown_args);
    assert_eq!(unknown["schema"], "spacedeck/v1");
    assert_eq!(unknown["ok"], false);
    assert_eq!(unknown["code"], "not_found");
    assert!(
        unknown["error"]
            .as_str()
            .unwrap_or_default()
            .contains(&unknown_run_id),
        "explicit unknown ID must not fall back to the manifest name: {unknown}"
    );

    let legacy_name = "legacy-selection";
    let legacy_dir = fixture.target_root.join("manifests").join(legacy_name);
    fs::create_dir_all(&legacy_dir).expect("create legacy manifest directory");
    fs::write(
        legacy_dir.join("manifest.toml"),
        format!(
            "[manifest]\nname = {legacy_name:?}\non = \"local\"\n\n[job]\ncommand = [\"true\"]\n"
        ),
    )
    .expect("write legacy name-path manifest");
    let legacy_args = ["--json", "resume", legacy_name, "--on", "local"];
    let legacy = fixture.run(&legacy_args);
    assert_eq!(legacy.status.code(), Some(2));
    let legacy = one_json(&legacy, &legacy_args);
    assert_eq!(legacy["schema"], "spacedeck/v1");
    assert_eq!(legacy["ok"], false);
    assert_eq!(legacy["code"], "invalid_arguments");
    assert!(
        legacy["error"]
            .as_str()
            .unwrap_or_default()
            .contains("legacy state is inspection-only"),
        "legacy name-path state must refuse placement: {legacy}"
    );
    assert!(
        fixture.active_jobs().is_empty(),
        "run selection fixture left active jobs"
    );
    fixture.assert_state_redirected();
}

#[test]
fn legacy_gang_watch_falls_back_only_for_an_empty_catalog() {
    fn private_directory(path: &Path) {
        fs::create_dir_all(path).expect("create private fixture state directory");
        fs::set_permissions(path, Permissions::from_mode(0o700))
            .expect("restrict private fixture state directory");
    }

    fn private_file(path: &Path, contents: &[u8]) {
        fs::write(path, contents).expect("write private fixture state file");
        fs::set_permissions(path, Permissions::from_mode(0o600))
            .expect("restrict private fixture state file");
    }

    let fixture = Fixture::new();
    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("read local machine id for the private fixture")
        .trim()
        .to_owned();
    let state_root = StateRoot::under(&fixture.target_root.to_string_lossy(), &machine_id);
    let state_root_dir = PathBuf::from(state_root.path());
    private_directory(&state_root_dir);
    private_directory(&state_root_dir.join("jobs"));
    private_directory(&state_root_dir.join("manifests"));
    let gang_id = "legacy-watch";
    let manifest_dir = PathBuf::from(state_root.manifest_dir(gang_id));
    private_directory(&manifest_dir);
    private_file(
        &manifest_dir.join("manifest.toml"),
        r#"[manifest]
name = "legacy-watch"
kind = "gang"
workers = 1
min_workers = 1
on = "local"
on_worker_exit = "ignore"

[job]
command = ["true"]
"#
        .as_bytes(),
    );

    let legacy_id = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").expect("canonical legacy job id");
    let coordinated_id =
        JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ1").expect("canonical coordinated job id");
    let run_id = RunId::parse("a".repeat(64)).expect("canonical run id");
    for (id, coordinated) in [(&legacy_id, false), (&coordinated_id, true)] {
        let mut axes = BTreeMap::new();
        axes.insert("rank".to_owned(), "0".to_owned());
        axes.insert("world_size".to_owned(), "1".to_owned());
        let mut meta = JobMeta {
            schema: contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: id.clone(),
            manifest_id: Some(gang_id.to_owned()),
            gang_id: Some(gang_id.to_owned()),
            rank: Some(0),
            tag: None,
            host: "local".to_owned(),
            owner: fixture.user.clone(),
            submitted_at: "2026-10-12T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 1024,
            axes,
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        };
        if coordinated {
            meta.set_run_id(run_id.clone());
        }
        let job_dir = PathBuf::from(state_root.job_dir(id));
        private_directory(&job_dir);
        private_file(
            &job_dir.join("meta.json"),
            &serde_json::to_vec(&meta).expect("serialize private gang metadata"),
        );
        private_file(&job_dir.join("status"), b"exited:0\n");
        if coordinated {
            private_file(
                &job_dir.join("run_identity"),
                format!("v2:{run_id}\n").as_bytes(),
            );
        } else {
            private_file(&job_dir.join("run_identity"), b"legacy\n");
        }
    }

    let watch_args = [
        "--json",
        "watch",
        gang_id,
        "--on",
        "local",
        "--interval",
        "1",
    ];
    let watch = fixture.json_lines(&watch_args);
    let worker_events: Vec<_> = watch
        .iter()
        .filter(|line| line["type"] == "worker_exited")
        .collect();
    assert_eq!(worker_events.len(), 1, "legacy watch events: {watch:?}");
    assert_eq!(worker_events[0]["job_id"], legacy_id.as_str());
    assert!(watch.iter().all(|line| line.get("run_id").is_none()));
    let summary = watch
        .iter()
        .find(|line| line["type"] == "summary")
        .expect("legacy watch summary");
    assert_eq!(summary["summary"]["total"], 1);

    let absent_run_id = "f".repeat(64);
    let explicit_args = [
        "--json",
        "watch",
        gang_id,
        "--run-id",
        &absent_run_id,
        "--on",
        "local",
        "--interval",
        "1",
    ];
    let explicit = fixture.run(&explicit_args);
    assert_eq!(explicit.status.code(), Some(2));
    let explicit_lines = parse_json_lines(&explicit, &explicit_args);
    let explicit_error = explicit_lines
        .first()
        .expect("explicit unknown run id error envelope");
    assert_eq!(explicit_error["ok"], false);
    assert_eq!(explicit_error["code"], "not_found");
    assert!(
        explicit_error["error"]
            .as_str()
            .unwrap_or_default()
            .contains(&absent_run_id),
        "explicit selector error must identify {absent_run_id}: {explicit_error}"
    );
    assert!(
        explicit_lines
            .iter()
            .all(|line| { !matches!(line["type"].as_str(), Some("worker_exited" | "summary")) }),
        "an explicit unknown selector must not emit a legacy watch event: {explicit_lines:?}"
    );
    fixture.assert_state_redirected();
}

/// Writes `manifest` and one finished job of it, legacy state with no
/// coordinated run record, into the fixture's host-scoped state root. A gang's
/// job is its rank 0; a matrix job is its `seed = 1` point.
fn write_legacy_state(fixture: &Fixture, name: &str, manifest: &str, gang: bool, job: &JobId) {
    let private_directory = |path: &Path| {
        fs::create_dir_all(path).expect("create private legacy state directory");
        fs::set_permissions(path, Permissions::from_mode(0o700))
            .expect("restrict private legacy state directory");
    };
    let private_file = |path: &Path, contents: &[u8]| {
        fs::write(path, contents).expect("write private legacy state file");
        fs::set_permissions(path, Permissions::from_mode(0o600))
            .expect("restrict private legacy state file");
    };
    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("read local machine id for the legacy fixture")
        .trim()
        .to_owned();
    let state_root = StateRoot::under(&fixture.target_root.to_string_lossy(), &machine_id);
    let root = PathBuf::from(state_root.path());
    for dir in [root.clone(), root.join("jobs"), root.join("manifests")] {
        private_directory(&dir);
    }
    let manifest_dir = PathBuf::from(state_root.manifest_dir(name));
    private_directory(&manifest_dir);
    private_file(&manifest_dir.join("manifest.toml"), manifest.as_bytes());

    let mut axes = BTreeMap::new();
    if gang {
        axes.insert("rank".to_owned(), "0".to_owned());
        axes.insert("world_size".to_owned(), "1".to_owned());
    } else {
        axes.insert("seed".to_owned(), "1".to_owned());
    }
    let meta = JobMeta {
        schema: contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: job.clone(),
        manifest_id: Some(name.to_owned()),
        gang_id: gang.then(|| name.to_owned()),
        rank: gang.then_some(0),
        tag: None,
        host: "local".to_owned(),
        owner: fixture.user.clone(),
        submitted_at: "2026-10-12T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes,
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    let job_dir = PathBuf::from(state_root.job_dir(job));
    private_directory(&job_dir);
    private_file(
        &job_dir.join("meta.json"),
        &serde_json::to_vec(&meta).expect("serialize legacy job metadata"),
    );
    private_file(&job_dir.join("status"), b"exited:0\n");
    private_file(&job_dir.join("run_identity"), b"legacy\n");
}

/// Legacy matrix state still answers `resume --plan`, counting the point its
/// job covers, though it can never authorize placement.
#[test]
fn legacy_matrix_state_answers_a_resume_plan() {
    let fixture = Fixture::new();
    let job = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ2").expect("canonical legacy job id");
    write_legacy_state(
        &fixture,
        "legacy-plan",
        "[manifest]\nname = \"legacy-plan\"\non = \"local\"\n\n[matrix]\nseed = [1, 2]\n\n\
         [job]\ncommand = [\"true\"]\n",
        false,
        &job,
    );
    let plan = fixture.json(&["--json", "resume", "legacy-plan", "--on", "local", "--plan"]);
    assert_eq!(plan["command"], "resume", "{plan}");
    assert_eq!(plan["found_on"], "local", "{plan}");
    assert_eq!(plan["total"], 2, "{plan}");
    assert_eq!(plan["already_placed"], 1, "{plan}");
    assert_eq!(plan["remaining"], 1, "{plan}");
    assert!(plan.get("run_id").is_none(), "{plan}");
    assert!(plan.get("type").is_none(), "a plan is not a stream: {plan}");

    let output = fixture.assert_success(&["resume", "legacy-plan", "--on", "local", "--plan"]);
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains(
            "manifest legacy-plan (read from local): 2 job(s), 1 already placed, 1 to go"
        ),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line.starts_with(&format!("  have  {}  local", job.as_str()))),
        "{text}"
    );
    assert!(text.contains("  remaining commands:"), "{text}");
    assert!(!text.contains("nothing left to place"), "{text}");
    assert!(
        fixture.active_jobs().is_empty(),
        "a legacy plan placed work"
    );
    fixture.assert_state_redirected();
}

/// A legacy gang's plan names the ranks resume would re-attach to.
#[test]
fn legacy_gang_state_answers_a_resume_plan_with_its_ranks() {
    let fixture = Fixture::new();
    let job = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ3").expect("canonical legacy job id");
    write_legacy_state(
        &fixture,
        "legacy-gang",
        "[manifest]\nname = \"legacy-gang\"\nkind = \"gang\"\nworkers = 1\nmin_workers = 1\n\
         on = \"local\"\non_worker_exit = \"ignore\"\n\n[job]\ncommand = [\"true\"]\n",
        true,
        &job,
    );
    let plan = fixture.json(&["--json", "resume", "legacy-gang", "--on", "local", "--plan"]);
    assert_eq!(plan["kind"], "gang", "{plan}");
    assert_eq!(plan["plan"], true, "{plan}");
    assert_eq!(plan["ranks"][0]["rank"], 0, "{plan}");
    assert_eq!(plan["ranks"][0]["host"], "local", "{plan}");
    assert_eq!(plan["ranks"][0]["job_id"], job.as_str(), "{plan}");
    assert!(plan.get("run_id").is_none(), "{plan}");

    let output = fixture.assert_success(&["resume", "legacy-gang", "--on", "local", "--plan"]);
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains(
            "gang legacy-gang — resume would re-attach supervision to 1 retained rank(s)"
        ),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|line| line.starts_with("  rank  0  local") && line.contains(job.as_str())),
        "{text}"
    );
    fixture.assert_state_redirected();
}

/// A gang whose `sync_before` fails is refused after its claim: the run is
/// named, the failure is total, and target state is called uncertain.
#[test]
fn a_gang_whose_sync_before_fails_is_a_total_gang_failure() {
    let fixture = Fixture::new();
    let manifest = fixture.root.join("hooked-gang.toml");
    // Nothing was ever pushed, so the pull's source is missing on its only
    // host and the hook fails.
    let hooked_gang = |name: &str| {
        format!(
            "[manifest]\nname = \"{name}\"\nkind = \"gang\"\nworkers = 1\nmin_workers = 1\n\
             on = \"local\"\non_worker_exit = \"ignore\"\nsync_before = [\"pull-local\"]\n\n\
             [job]\ncommand = [\"true\"]\n"
        )
    };
    fs::write(&manifest, hooked_gang("hooked-gang")).expect("write hooked gang manifest");
    let path = manifest.to_str().expect("hooked gang manifest path UTF-8");

    let args = ["--json", "submit", path];
    let output = fixture.run(&args);
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let events = parse_json_lines(&output, &args);
    let body = events.last().expect("a closing summary");
    assert_eq!(body["type"], "summary", "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["kind"], "gang", "{body}");
    assert_eq!(body["indeterminate"], true, "{body}");
    assert!(
        body["run_id"].as_str().is_some_and(|id| !id.is_empty()),
        "{body}"
    );

    let human = fixture.root.join("hooked-gang-human.toml");
    fs::write(&human, hooked_gang("hooked-gang-human")).expect("write second hooked gang");
    let path = human.to_str().expect("second hooked gang path UTF-8");
    let output = fixture.run(&["submit", path]);
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.lines().any(|line| line.starts_with("run ")),
        "{stderr}"
    );
    assert!(stderr.contains("spacedeck: "), "{stderr}");
    assert!(
        stderr.contains("reconcile target state before retrying"),
        "{stderr}"
    );
    assert!(
        fixture.active_jobs().is_empty(),
        "a refused gang left active jobs"
    );
    fixture.assert_state_redirected();
}

/// `cancel --plan` reads back the jobs a cancel would stop, and stops none.
#[test]
fn local_cli_cancel_plan_names_the_jobs_and_stops_none() {
    let fixture = Fixture::new();
    let manifest = fixture.root.join("cancel-plan.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"cancel-plan\"\non = \"local\"\n\n[job]\ncommand = [\"sleep\", \"30\"]\n",
    )
    .expect("write cancel plan manifest");
    let path = manifest.to_str().expect("cancel plan path utf8");
    let placed = fixture.json_lines(&["--json", "submit", path]);
    let id = placed
        .iter()
        .find(|line| line["type"] == "job_placed")
        .and_then(|line| line["job_id"].as_str())
        .expect("cancel plan placement event")
        .to_owned();

    let plan = fixture.json(&["--json", "cancel", &id, "--on", "local", "--plan"]);
    assert_eq!(plan["command"], "cancel", "{plan}");
    assert_eq!(plan["ok"], true, "{plan}");
    assert_eq!(plan["plan"]["jobs"][0]["job_id"], id.as_str(), "{plan}");
    assert_eq!(plan["plan"]["jobs"][0]["host"], "local", "{plan}");
    assert_eq!(plan["plan"]["unreachable"], serde_json::json!([]), "{plan}");

    let output =
        fixture.assert_success(&["cancel", &id, "--on", "local", "--plan", "--grace", "7s"]);
    let text = String::from_utf8_lossy(&output.stdout);
    let mut lines = text.lines();
    let head = lines.next().unwrap_or_default();
    assert!(head.starts_with("would cancel 1 job(s) for "), "{text}");
    assert!(head.ends_with(", 7s grace:"), "{text}");
    assert_eq!(
        lines.next(),
        Some(format!("  {id}  local").as_str()),
        "{text}"
    );
    assert!(!text.contains("could not ask"), "{text}");
    assert!(!fixture.active_jobs().is_empty(), "a plan stopped the job");

    let cancel = ["--json", "cancel", &id, "--on", "local", "--grace", "1s"];
    assert!(matches!(fixture.run(&cancel).status.code(), Some(0 | 4)));
    fixture.wait_terminal(&id);
    fixture.wait_for_no_active_jobs();
    fixture.assert_state_redirected();
}

/// A matrix `submit --drain` interrupted once its job is placed ends
/// cancelled, counting what it placed and naming the way back, in both faces.
#[test]
fn local_cli_interrupted_matrix_drain_counts_what_it_placed() {
    let fixture = Fixture::new();
    let manifest = fixture.root.join("interrupted-matrix.toml");
    fs::write(
        &manifest,
        "[manifest]\nname = \"interrupted-matrix\"\non = \"local\"\n\n\
         [job]\ncommand = [\"sleep\", \"60\"]\n",
    )
    .expect("write interrupted matrix manifest");
    let path = manifest.to_str().expect("matrix manifest path utf8");

    let args = ["--json", "submit", "--drain", path].map(str::to_owned);
    let mut submit = fixture.spawn_captured(&args);
    wait_for_stdout_record(&mut submit, COMMAND_TIMEOUT, |record| {
        record["type"] == "job_placed"
    });
    send_sigint(&submit);
    let output = wait_captured(submit, COMMAND_TIMEOUT, "matrix submit --drain");
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    let events = parse_json_lines(&output, &["--json", "submit"]);
    let summary = events.last().expect("a closing summary");
    assert_eq!(summary["type"], "summary", "{events:?}");
    assert_eq!(summary["command"], "submit", "{summary}");
    assert_eq!(summary["interrupted"], true, "{summary}");
    assert_eq!(summary["placed"], 1, "{summary}");
    assert_eq!(summary["manifest"], "interrupted-matrix", "{summary}");
    assert!(summary["run_id"].as_str().is_some(), "{summary}");
    fixture
        .cleanup_active_jobs()
        .expect("cancel the detached job");

    let args = ["submit", "--drain", path].map(str::to_owned);
    let submit = fixture.spawn_captured(&args);
    let deadline = Instant::now() + COMMAND_TIMEOUT;
    // The placement line is written once the printer has counted it.
    while !String::from_utf8_lossy(&read_child_file(&submit.stderr_path)).contains("placed  ") {
        assert!(Instant::now() < deadline, "the drain placed nothing");
        thread::sleep(Duration::from_millis(100));
    }
    send_sigint(&submit);
    let output = wait_captured(submit, COMMAND_TIMEOUT, "human matrix submit --drain");
    assert_eq!(output.status.code(), Some(4), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.lines().any(|line| line.starts_with("run ")),
        "{stdout}"
    );
    assert!(
        stdout.contains("interrupted: 1 job(s) were placed and are still running"),
        "{stdout}"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("`spacedeck resume interrupted-matrix` picks the queue up"),
        "{output:?}"
    );
    fixture
        .cleanup_active_jobs()
        .expect("cancel the detached job");
    fixture.assert_state_redirected();
}

/// The read-only migration plan scans the declared legacy authority: without
/// a token root absence cannot be proven, and an empty root is an empty,
/// ready plan.
#[test]
fn local_cli_token_migration_plan_scans_the_legacy_root() {
    let fixture = Fixture::new();
    let args = [
        "--json",
        "config",
        "token-migration-plan",
        "--legacy-authority",
        "local",
        "--namespace",
        "local-success",
        "--writers-fenced",
    ];
    let missing = fixture.run(&args);
    assert_eq!(missing.status.code(), Some(3), "{missing:?}");
    let missing: Value = serde_json::from_slice(&missing.stdout).expect("one JSON error body");
    assert_eq!(missing["code"], "unreachable", "{missing}");
    assert_eq!(missing["host"], "local", "{missing}");
    assert!(
        missing["error"]
            .as_str()
            .unwrap_or_default()
            .contains("has no readable token root"),
        "{missing}"
    );

    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("read local machine id")
        .trim()
        .to_owned();
    let state_root = StateRoot::under(&fixture.target_root.to_string_lossy(), &machine_id);
    let tokens = PathBuf::from(state_root.path()).join("tokens");
    fs::create_dir_all(&tokens).expect("create the empty legacy token root");
    fs::set_permissions(&tokens, Permissions::from_mode(0o700)).expect("restrict token root");

    let plan = fixture.json(&args);
    assert_eq!(plan["ok"], true, "{plan}");
    assert_eq!(plan["command"], "config token-migration-plan", "{plan}");
    assert_eq!(plan["plan"]["ready_to_cutover"], true, "{plan}");
    assert!(plan.get("error").is_none(), "{plan}");

    let output = fixture.assert_success(&args[1..]);
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(
        text.contains("Scanned 1 legacy authorities: 0 mergeable claims, 0 conflicts."),
        "{text}"
    );
    assert!(
        text.contains("Proposed authority: local (namespace \"local-success\")."),
        "{text}"
    );
    assert!(
        text.contains("Read-only plan ready for operator review; cutover has not run."),
        "{text}"
    );
}

#[test]
fn coordinated_matrix_watch_keeps_invalid_manifest_classification() {
    let fixture = Fixture::new();
    let manifest_path = fixture.root.join("matrix-watch.toml");
    fs::write(
        &manifest_path,
        r#"[manifest]
name = "matrix-watch"
kind = "matrix"
on = "local"

[job]
command = ["true"]
"#,
    )
    .expect("write private matrix manifest");
    let manifest_path = manifest_path.to_str().expect("manifest path utf8");
    let submitted = fixture.json_lines(&[
        "--json",
        "submit",
        "--drain",
        "--token",
        "matrix-watch-token",
        manifest_path,
    ]);
    let run_id = submitted
        .iter()
        .find_map(|line| line["run_id"].as_str())
        .expect("coordinated matrix run id")
        .to_owned();
    assert!(
        submitted
            .iter()
            .any(|line| line["type"] == "summary" && line["ok"] == true),
        "private matrix submit did not complete successfully: {submitted:?}"
    );

    for selector in [None, Some(run_id.as_str())] {
        let mut args = vec![
            "--json",
            "watch",
            "matrix-watch",
            "--on",
            "local",
            "--interval",
            "1",
        ];
        if let Some(selector) = selector {
            args.push("--run-id");
            args.push(selector);
        }
        let output = fixture.run(&args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "watching a matrix run must be a usage refusal"
        );
        let error = one_json(&output, &args);
        assert_eq!(error["ok"], false);
        assert_eq!(error["code"], "invalid_manifest");
        assert!(
            error["error"]
                .as_str()
                .unwrap_or_default()
                .contains("not a gang run"),
            "wrong-kind refusal lost its established message: {error}"
        );
    }
    fixture.assert_state_redirected();
}

#[test]
fn local_cli_success_matrix() {
    let fixture = Fixture::new();

    let config = fixture.json(&["--json", "config", "check", "--no-probe"]);
    assert_eq!(config["command"], "config check");
    assert_eq!(config["ok"], true);

    let config_on = fixture.json(&["--json", "config", "check", "--on", "local"]);
    assert_eq!(config_on["command"], "config check");
    assert_eq!(config_on["probed"].as_array().map_or(0, Vec::len), 1);
    assert_eq!(config_on["probed"][0]["host"], "local");

    let config_pos = fixture.json(&["--json", "config", "check", "local"]);
    assert_eq!(config_pos["probed"].as_array().map_or(0, Vec::len), 1);
    assert_eq!(config_pos["probed"][0]["host"], "local");

    let config_conflict =
        fixture.run(&["--json", "config", "check", "--no-probe", "--on", "local"]);
    assert_eq!(config_conflict.status.code(), Some(2));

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

    let doctor_on_output = fixture.run(&["--json", "doctor", "--on", "local"]);
    assert!(
        matches!(doctor_on_output.status.code(), Some(0 | 1)),
        "doctor --on local failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&doctor_on_output.stdout),
        String::from_utf8_lossy(&doctor_on_output.stderr)
    );
    let doctor_on = one_json(&doctor_on_output, &["--json", "doctor", "--on", "local"]);
    let host_lines: Vec<&str> = doctor_on["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(host_lines, ["host local"]);

    let doctor_conflict = fixture.run(&["--json", "doctor", "--no-probe", "local"]);
    assert_eq!(doctor_conflict.status.code(), Some(2));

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
    fs::write(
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
    let run_id = placed["run_id"]
        .as_str()
        .expect("coordinated submit run id")
        .to_owned();
    assert!(
        submit.iter().all(|line| line["run_id"] == run_id),
        "every submit event must carry its coordinated run id: {submit:?}"
    );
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
    assert_eq!(summary["schema"], "spacedeck/v1");
    assert_eq!(summary["run_id"], run_id);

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
    assert_eq!(
        duplicate["run_id"], run_id,
        "token retry keeps run identity"
    );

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
    fs::write(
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
    let resume_started = fixture.root.join("resume.started");
    let resume_release = fixture.root.join("resume.release");
    let mut resume_gate = ReleaseGate::new(resume_release.clone());
    // Covers submit's remainder, wait_running plus its last query, plan, resume,
    // the post-resume query, and one full command-timeout margin.
    let gate_deadline_secs = COMMAND_TIMEOUT.as_secs().saturating_mul(7);
    let held_job = r"import os, sys, time
started, release, timeout_secs = sys.argv[1:]
with open(started, 'a') as log:
    log.write('%d %d\\n' % (os.getpid(), os.getpgid(0)))
    log.flush()
deadline = time.monotonic() + float(timeout_secs)
while not os.path.exists(release):
    if time.monotonic() >= deadline:
        raise SystemExit(124)
    time.sleep(0.01)
";
    let held_job_toml = format!("\"{}\"", held_job.replace('\n', "\\n"));
    fs::write(
        &resume_manifest,
        format!(
            r#"[manifest]
name = "resume"
on = "local"
max_parallel = 1

[matrix]
seed = ["one", "two"]

[job]
command = ["python3", "-c", {job}, {started}, {release}, {deadline}]
"#,
            job = held_job_toml,
            started = toml_string(&resume_started.display().to_string()),
            release = toml_string(&resume_release.display().to_string()),
            deadline = toml_string(&gate_deadline_secs.to_string()),
        ),
    )
    .expect("write resume manifest");
    let resume_path = resume_manifest.to_str().expect("resume path utf8");
    let resume_submit =
        fixture.json_lines(&["--json", "submit", "--token", "resume-token", resume_path]);
    let initial_job = resume_submit
        .iter()
        .find(|line| line["type"] == "job_placed")
        .and_then(|line| line["job_id"].as_str())
        .expect("initial resume placement")
        .to_owned();
    let resume_run_id = resume_submit
        .iter()
        .find_map(|line| line["run_id"].as_str())
        .expect("coordinated resume submit run id")
        .to_owned();
    assert!(
        resume_submit
            .iter()
            .all(|line| line["run_id"] == resume_run_id),
        "every initial submit event must carry its run id: {resume_submit:?}"
    );
    assert_eq!(
        resume_submit
            .iter()
            .filter(|line| line["type"] == "job_placed")
            .count(),
        1,
        "max_parallel=1 must initially place one point"
    );
    wait_for_file(&resume_started, COMMAND_TIMEOUT, "resume job start marker");
    fixture.wait_running(&initial_job);
    let resume_plan = fixture.json(&[
        "--json",
        "resume",
        "resume",
        "--run-id",
        &resume_run_id,
        "--on",
        "local",
        "--plan",
    ]);
    assert_eq!(resume_plan["command"], "resume");
    assert_eq!(resume_plan["plan"], true);
    assert_eq!(resume_plan["schema"], "spacedeck/v1");
    assert_eq!(resume_plan["run_id"], resume_run_id);
    assert!(
        resume_plan["remaining"].as_u64().unwrap_or(0) >= 1,
        "{resume_plan}"
    );
    let resumed_args = vec![
        "--json".to_owned(),
        "resume".to_owned(),
        "resume".to_owned(),
        "--run-id".to_owned(),
        resume_run_id.clone(),
        "--on".to_owned(),
        "local".to_owned(),
    ];
    let mut resumed = fixture.spawn_captured(&resumed_args);
    let resume_head = wait_for_first_line(&resumed.stdout_path, COMMAND_TIMEOUT);
    let resume_head: Value = serde_json::from_str(&resume_head).expect("resume head JSON");
    assert_eq!(resume_head["command"], "resume");
    assert_eq!(resume_head["type"], "manifest");
    assert_eq!(resume_head["schema"], "spacedeck/v1");
    assert_eq!(resume_head["run_id"], resume_run_id);
    assert_eq!(resume_head["plan"], false);
    assert_eq!(resume_head["remaining"], 1);
    assert_eq!(resume_head["already_placed"], 1);
    assert!(
        resumed
            .child
            .try_wait()
            .expect("poll draining resume child")
            .is_none(),
        "resume completed before the held job released capacity"
    );
    assert_eq!(fixture.active_jobs(), vec![initial_job.clone()]);
    assert_eq!(
        fs::read_to_string(&resume_started)
            .expect("read initial job start")
            .lines()
            .count(),
        1,
        "pending matrix point launched before capacity release"
    );
    resume_gate
        .release()
        .expect("release bounded resume job barrier");
    let resumed_output = wait_captured(resumed, COMMAND_TIMEOUT, "draining matrix resume");
    assert_eq!(resumed_output.status.code(), Some(0), "resume should drain");
    let resumed_lines = parse_json_lines(&resumed_output, &["--json", "resume", "resume"]);
    let resumed_placements: Vec<_> = resumed_lines
        .iter()
        .filter(|line| line["type"] == "job_placed")
        .collect();
    assert_eq!(
        resumed_placements.len(),
        1,
        "resume must place the pending matrix point exactly once"
    );
    let pending_job = resumed_placements[0]["job_id"]
        .as_str()
        .expect("pending resumed job id");
    assert_ne!(pending_job, initial_job, "resume replayed the prior job");
    let resumed_finishes: Vec<_> = resumed_lines
        .iter()
        .filter(|line| line["type"] == "job_finished")
        .collect();
    assert_eq!(
        resumed_finishes.len(),
        1,
        "resume must report only the pending matrix point"
    );
    assert_eq!(resumed_finishes[0]["job_id"], pending_job);
    assert_eq!(resumed_finishes[0]["status"], "exited:0");
    let resume_summary = resumed_lines
        .iter()
        .find(|line| line["type"] == "summary")
        .expect("successful resume summary");
    assert_eq!(resume_summary["ok"], true);
    assert_eq!(resume_summary["run_id"], resume_run_id);
    assert_eq!(resume_summary["summary"]["placed"], 1);
    assert_eq!(resume_summary["summary"]["unplaced"], 0);
    assert_eq!(resume_summary["unplaced"].as_array().map(Vec::len), Some(0));
    assert_eq!(
        fs::read_to_string(&resume_started)
            .expect("read both matrix job starts")
            .lines()
            .count(),
        2,
        "initial and pending matrix points must each start once"
    );
    fixture.wait_terminal(&initial_job);
    fixture.wait_for_no_active_jobs();
    wait_for_process_groups_to_exit(&resume_started);

    let refusal_manifest = fixture.root.join("refusal.toml");
    let refusal_started = fixture.root.join("refusal.started");
    let completed_job = toml_string(
        "import os, sys; open(sys.argv[1], 'a').write('%d %d\\n' % (os.getpid(), os.getpgid(0)))",
    );
    fs::write(
        &refusal_manifest,
        format!(
            r#"[manifest]
name = "refusal"
on = "local"
max_parallel = 1

[matrix]
seed = ["one", "two"]

[job]
command = ["python3", "-c", {job}, {started}]
"#,
            job = completed_job,
            started = toml_string(&refusal_started.display().to_string()),
        ),
    )
    .expect("write capacity-refusal matrix");
    let refusal_path = refusal_manifest.to_str().expect("refusal manifest path");
    let refusal_submit =
        fixture.json_lines(&["--json", "submit", "--token", "refusal-token", refusal_path]);
    let completed_prior = refusal_submit
        .iter()
        .find(|line| line["type"] == "job_placed")
        .and_then(|line| line["job_id"].as_str())
        .expect("refusal matrix initial placement")
        .to_owned();
    fixture.wait_terminal(&completed_prior);
    assert!(
        fixture.active_jobs().is_empty(),
        "refusal matrix prior must be terminal before foreign admission"
    );
    wait_for_process_groups_to_exit(&refusal_started);

    let unrelated_manifest = fixture.root.join("unrelated-held.toml");
    let unrelated_started = fixture.root.join("unrelated.started");
    let unrelated_release = fixture.root.join("unrelated.release");
    let mut unrelated_gate = ReleaseGate::new(unrelated_release.clone());
    let unrelated_job = held_job_toml;
    fs::write(
        &unrelated_manifest,
        format!(
            r#"[manifest]
name = "unrelated-held"
on = "local"

[job]
command = ["python3", "-c", {job}, {started}, {release}, {deadline}]
"#,
            job = unrelated_job,
            started = toml_string(&unrelated_started.display().to_string()),
            release = toml_string(&unrelated_release.display().to_string()),
            deadline = toml_string(&gate_deadline_secs.to_string()),
        ),
    )
    .expect("write unrelated capacity holder");
    let unrelated_path = unrelated_manifest
        .to_str()
        .expect("unrelated manifest path");
    let unrelated_submit = fixture.json_lines(&[
        "--json",
        "submit",
        "--token",
        "unrelated-token",
        unrelated_path,
    ]);
    let unrelated_id = unrelated_submit
        .iter()
        .find(|line| line["type"] == "job_placed")
        .and_then(|line| line["job_id"].as_str())
        .expect("unrelated holder placement")
        .to_owned();
    wait_for_file(
        &unrelated_started,
        COMMAND_TIMEOUT,
        "unrelated holder start",
    );
    fixture.wait_running(&unrelated_id);

    let refusal_args = vec![
        "--json".to_owned(),
        "resume".to_owned(),
        "refusal".to_owned(),
        "--on".to_owned(),
        "local".to_owned(),
    ];
    let refusal = fixture.run_owned(&refusal_args);
    unrelated_gate
        .release()
        .expect("release unrelated capacity holder");
    fixture.wait_terminal(&unrelated_id);
    fixture.wait_for_no_active_jobs();
    wait_for_process_groups_to_exit(&unrelated_started);
    assert_eq!(
        refusal.status.code(),
        Some(3),
        "resume capacity refusal failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&refusal.stdout),
        String::from_utf8_lossy(&refusal.stderr)
    );
    let refusal_lines = parse_json_lines(&refusal, &["--json", "resume", "refusal"]);
    let refusal_summary = refusal_lines
        .iter()
        .find(|line| line["type"] == "summary")
        .expect("capacity refusal summary");
    assert_eq!(refusal_summary["ok"], false);
    assert_eq!(refusal_summary["summary"]["placed"], 0);
    assert_eq!(refusal_summary["summary"]["unplaced"], 1);
    assert_eq!(refusal_summary["unplaced"][0]["index"], 1);

    let pushed = fixture.json(&["--json", "sync", "push-local"]);
    assert_eq!(pushed["command"], "sync");
    assert_eq!(pushed["ok"], true);
    assert!(fixture.target_root.join("pushed/payload.txt").is_file());
    let pulled = fixture.json(&["--json", "sync", "pull-local"]);
    assert_eq!(pulled["command"], "sync");
    assert_eq!(pulled["ok"], true);
    assert_eq!(
        fs::read_to_string(fixture.home.join("pulled/local/payload.txt"))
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
        fs::read_to_string(fixture.target_root.join("copy/nested/payload.txt"))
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
        fs::read_to_string(fixture.home.join("fetched/local/payload.txt"))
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
        thread::sleep(Duration::from_millis(100));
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

    fixture.assert_state_redirected();
    assert!(
        !fixture.ssh_calls.exists() || fs::read(&fixture.ssh_calls).unwrap_or_default().is_empty(),
        "local matrix invoked SSH: {}",
        fixture.ssh_calls.display()
    );
    assert!(!fixture.gpu_calls.exists(), "real GPU marker was touched");
}

#[test]
fn coordinated_matrix_resume_writes_ledger_rows_during_its_drain() {
    let fixture = Fixture::new();
    let manifest = fixture.root.join("resume-ledger.toml");
    fs::write(
        &manifest,
        r#"[manifest]
name = "resume-ledger"
on = "local"
max_parallel = 1

[matrix]
seed = ["first", "second"]

[job]
command = ["true"]
"#,
    )
    .expect("write matrix manifest");
    let path = manifest.to_str().expect("manifest path utf8");

    let submitted = fixture.json_lines(&["--json", "submit", path]);
    let run_id = submitted
        .iter()
        .find_map(|line| line["run_id"].as_str())
        .expect("coordinated run id")
        .to_owned();
    let ledger_path = fixture.state.join("spacedeck/ledger.jsonl");
    let before = fs::read_to_string(&ledger_path).unwrap_or_default();
    let resumed = fixture.json_lines(&[
        "--json",
        "resume",
        "resume-ledger",
        "--run-id",
        &run_id,
        "--on",
        "local",
    ]);
    assert!(
        resumed.iter().any(|line| line["type"] == "job_finished"),
        "resume did not drain a remaining matrix point: {resumed:?}"
    );

    let ledger = fs::read_to_string(&ledger_path).expect("resume ledger file");
    let added = ledger
        .strip_prefix(&*before)
        .expect("the ledger only grows");
    assert!(
        added.lines().any(|row| row.contains("resume-ledger")),
        "resume placed a point without a ledger row: {ledger}"
    );
    fixture.assert_state_redirected();
}

/// A gang's human `--plan` names the commands its ranks would run and both
/// sync hooks, as the matrix plan always has.
#[test]
fn a_gang_plan_names_its_commands_and_both_sync_hooks() {
    let fixture = Fixture::new();
    let manifest = write_gang_drain_manifest(&fixture, "planned-gang", 47393, "echo gang-preview");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let output = fixture.assert_success(&["submit", "--plan", path]);
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("\n  commands:\n"), "{text}");
    assert!(text.contains("gang-preview"), "{text}");
    assert!(
        text.contains("  first, sync: push-local (and the submit stops if one fails)"),
        "{text}"
    );
    assert!(
        text.contains("  afterwards, sync: pull-local (when --drain sees the last rank finish)"),
        "{text}"
    );
    fixture.assert_state_redirected();
}

#[test]
fn mixed_sync_preflights_remote_path_before_local_rsync() {
    let fixture = Fixture::new();
    let destination = fixture.tmp.join("mixed").join("a$b");
    let source = toml_string(&format!("{}/", fixture.source.display()));
    let mixed_destination = toml_string(&format!("@mixed:{}/", destination.display()));
    let local_destination = toml_string(&format!("local:{}/", destination.display()));
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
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
    fs::write(&fixture.config, config).expect("append mixed sync fixture config");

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
        !fixture.ssh_calls.exists() || fs::read(&fixture.ssh_calls).unwrap_or_default().is_empty(),
        "mixed preflight reached SSH"
    );

    let local = fixture.assert_success(&["--json", "sync", "local-dollar"]);
    let local_body = one_json(&local, &["--json", "sync", "local-dollar"]);
    assert_eq!(local_body["command"], "sync");
    assert_eq!(local_body["ok"], true);
    assert_eq!(
        fs::read_to_string(destination.join("payload.txt")).expect("local dollar payload"),
        "sync-payload\n"
    );
    assert!(
        !fixture.ssh_calls.exists() || fs::read(&fixture.ssh_calls).unwrap_or_default().is_empty(),
        "local dollar sync invoked SSH"
    );
    fixture.assert_state_redirected();
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &Path, text: &str) {
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = PathBuf::from(staging);
    fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = process::Command::new("/usr/bin/install")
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

fn shell_quote(path: &Path) -> String {
    let text = path.to_string_lossy();
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn toml_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('\"', "\\\""))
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

/// `run --pick` runs on one host chosen from the set and names the rest:
/// the envelope's `placement`, stderr, a plan that executes
/// nothing, a refusal with the exclusions, a replay that stays on the
/// chosen host, and policy flags that need `--pick`.
#[test]
fn local_cli_run_pick_runs_on_one_host_and_names_every_exclusion() {
    let fixture = Fixture::new();
    let names = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
    let today = Timestamp::now()
        .to_zoned(TimeZone::UTC)
        .weekday()
        .to_monday_zero_offset();
    let today = usize::try_from(today).expect("weekday offset");
    let days = format!(
        "[{:?}, {:?}]",
        names[(today + 2) % 7],
        names[(today + 3) % 7]
    );
    let mut roots = Vec::new();
    for name in ["second", "reserved"] {
        let root = fixture.root.join(format!("{name}-pick-state"));
        fs::create_dir(&root).expect("create private target root");
        roots.push(toml_string(&root.display().to_string()));
    }
    let path = toml_string("/usr/bin:/bin");
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        "\n[hosts.second]\nlocal = true\nslots = 1\npath = {path}\nstate_root = {}\n\
         \n[hosts.reserved]\nlocal = true\nslots = 1\npath = {path}\nstate_root = {}\n\
         reserve = {{ tz = \"UTC\", days = {days} }}\n",
        roots[0], roots[1],
    )
    .expect("append pick hosts");
    fs::write(&fixture.config, &config).expect("write private fixture config");
    let marker = fixture.root.join("pick-ran");
    let touch = format!("touch {}", shell_quote(&marker));

    // Equally free, so the name decides; the reserved host is excluded.
    let picked = ["--json", "run", "--pick", "--on", "@all", "--", "true"];
    let output = fixture.run(&picked);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let body = one_json(&output, &picked);
    let ran: Vec<&str> = body["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|row| row["host"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(ran, ["local"], "{body}");
    assert_eq!(body["placement"]["chosen"], "local", "{body}");
    let excluded = body["placement"]["excluded"].as_array().expect("excluded");
    assert_eq!(excluded.len(), 1, "{body}");
    assert_eq!(excluded[0]["host"], "reserved", "{body}");
    assert!(
        excluded[0]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("(UTC); name the host to use it"),
        "{body}"
    );
    assert!(body.get("reserved").is_none(), "{body}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("picked local\n"), "{stderr}");
    assert!(
        stderr.contains("excluded reserved: reserved for "),
        "{stderr}"
    );

    // A replay re-runs on the host the pick chose, not on the whole set.
    let history = fixture.json(&["--json", "history"]);
    let record = &history["records"][0];
    assert_eq!(record["picked"], true, "{history}");
    assert_eq!(record["on"], "@all", "{history}");
    let id = record["id"].as_str().expect("record id");
    let replay = fixture.json(&["--json", "history", "--replay", id, "--plan"]);
    assert_eq!(
        replay["plan"]["hosts"],
        serde_json::json!(["local"]),
        "{replay}"
    );

    let plan = [
        "--json", "run", "--pick", "--plan", "--on", "@all", "--", "sh", "-c", &touch,
    ];
    let plan = fixture.json(&plan);
    assert_eq!(
        plan["plan"]["hosts"],
        serde_json::json!(["local"]),
        "{plan}"
    );
    assert_eq!(plan["plan"]["placement"]["chosen"], "local", "{plan}");
    assert_eq!(
        plan["plan"]["placement"]["excluded"][0]["host"], "reserved",
        "{plan}"
    );
    let prose = fixture.assert_success(&["run", "--pick", "--plan", "--on", "@all", "--", "true"]);
    let prose = String::from_utf8_lossy(&prose.stdout);
    assert!(prose.contains("would run on 1 host(s):"), "{prose}");
    assert!(
        prose.contains("  excluded reserved: reserved for "),
        "{prose}"
    );

    // Streamed, the choice is the first object, before any line event, and
    // the stream still ends in exactly one summary; an unpicked stream
    // carries no placement.
    let streamed = [
        "run",
        "--stream",
        "--pick",
        "--on",
        "@all",
        "--",
        "sh",
        "-c",
        "echo one; echo two",
    ];
    let output = fixture.run(&streamed);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let events = parse_json_lines(&output, &streamed);
    assert_eq!(events[0]["type"], "placement", "{events:?}");
    assert_eq!(events[0]["schema"], "spacedeck/v1", "{events:?}");
    assert_eq!(events[0]["chosen"], "local", "{events:?}");
    assert_eq!(
        events[0]["excluded"], body["placement"]["excluded"],
        "{events:?}"
    );
    let types: Vec<&str> = events
        .iter()
        .map(|event| event["type"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        types,
        ["placement", "line", "line", "host_done", "summary"],
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .filter(|event| event["type"] == "line")
            .all(|event| event["host"] == "local"),
        "{events:?}"
    );
    let unpicked = ["run", "--stream", "--on", "local", "--", "true"];
    let output = fixture.run(&unpicked);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let events = parse_json_lines(&output, &unpicked);
    assert!(
        events.iter().all(|event| event["type"] != "placement"),
        "{events:?}"
    );
    assert_eq!(events.last().unwrap()["type"], "summary", "{events:?}");

    // No host clears the floor: nothing runs, and each exclusion is named.
    let floor = [
        "--json",
        "run",
        "--pick",
        "--min-disk-avail",
        "1000T",
        "--on",
        "@all",
        "--",
        "sh",
        "-c",
        &touch,
    ];
    let output = fixture.run(&floor);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let refused = one_json(&output, &floor);
    assert_eq!(refused["code"], "no_eligible_host", "{refused}");
    let excluded: Vec<&str> = refused["excluded"]
        .as_array()
        .expect("excluded")
        .iter()
        .map(|e| e["host"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(excluded, ["local", "reserved", "second"], "{refused}");
    assert!(
        refused["excluded"][0]["reason"]
            .as_str()
            .unwrap_or_default()
            .starts_with("free disk "),
        "{refused}"
    );

    // A closed window excludes every host before any is read.
    let now = Timestamp::now().to_zoned(TimeZone::UTC);
    let at = |hours: i64| {
        now.checked_add(SignedDuration::from_hours(hours))
            .expect("window edge")
            .strftime("%H:%M")
            .to_string()
    };
    let window = format!("UTC,{},{}", at(2), at(3));
    let closed = [
        "--json", "run", "--pick", "--window", &window, "--on", "@all", "--", "sh", "-c", &touch,
    ];
    let output = fixture.run(&closed);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let refused = one_json(&output, &closed);
    assert_eq!(refused["code"], "no_eligible_host", "{refused}");
    assert!(
        refused["excluded"][0]["reason"]
            .as_str()
            .unwrap_or_default()
            .starts_with("outside the placement window: closed — UTC "),
        "{refused}"
    );
    assert!(
        !marker.exists(),
        "a refused or planned pick ran the command"
    );

    // Malformed values are invalid arguments; policy flags need `--pick`.
    for bad in ["Nowhere/Zone,22:00,06:00", "UTC,22:00", "UTC,22:00,22:00"] {
        let line = [
            "--json", "run", "--pick", "--window", bad, "--on", "@all", "--", "true",
        ];
        let output = fixture.run(&line);
        assert_eq!(output.status.code(), Some(2), "{bad}: {output:?}");
        assert_eq!(
            one_json(&output, &line)["code"],
            "invalid_arguments",
            "{bad}"
        );
    }
    let bad_size = [
        "--json",
        "run",
        "--pick",
        "--min-disk-avail",
        "lots",
        "@all",
        "true",
    ];
    let output = fixture.run(&bad_size);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert_eq!(one_json(&output, &bad_size)["code"], "invalid_arguments");
    for flag in [
        ["--window", "UTC,22:00,06:00"],
        ["--min-disk-avail", "1G"],
        ["--unattended-idle-hours", "8"],
        ["--prefer", "most-disk"],
    ] {
        let output = fixture.run(&["run", flag[0], flag[1], "--on", "@all", "--", "true"]);
        assert_eq!(output.status.code(), Some(2), "{flag:?}: {output:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("--pick"), "{flag:?}: {stderr}");
    }
    let output = fixture.run(&["run", "--pick", "--diff", "--on", "@all", "--", "true"]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    fixture.assert_state_redirected();
}

/// A pick the render then refuses. Once `placement` is written the
/// stream has begun, so under `--stream` and `--json --stream` alike it stays
/// typed NDJSON and closes with exactly one failed `summary`, which carries
/// the refusal's sentence and class as the unpicked error envelope does;
/// the exit is the refusal's 2 and the payload never runs. Without
/// `--pick` nothing precedes the refusal, which answers as it always has.
#[test]
fn local_cli_run_stream_pick_closes_a_refused_render_with_one_failed_summary() {
    let fixture = Fixture::new();
    let marker = fixture.root.join("oversized-ran");
    // Past the wire's one-argument ceiling once rendered and encoded, and
    // still under the kernel's limit for the one argument that carries it here.
    let script = format!(
        "touch {}\n# {}",
        shell_quote(&marker),
        "x".repeat(120 * 1024)
    );
    let mut picked_retryable = None;
    for json in [false, true] {
        let mut args = Vec::new();
        if json {
            args.push("--json");
        }
        args.extend([
            "run", "--stream", "--pick", "--on", "local", "--", "sh", "-c", &script,
        ]);
        let output = fixture.run(&args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "json={json}: {stderr}");
        let events = parse_json_lines(&output, &args);
        let types: Vec<&str> = events
            .iter()
            .map(|event| event["type"].as_str().unwrap_or_default())
            .collect();
        assert_eq!(types, ["placement", "summary"], "json={json}: {events:?}");
        assert_eq!(events[0]["chosen"], "local", "{events:?}");
        assert_eq!(events[1]["schema"], "spacedeck/v1", "{events:?}");
        assert_eq!(events[1]["ok"], false, "{events:?}");
        assert_eq!(events[1]["summary"]["total"], 1, "{events:?}");
        assert_eq!(events[1]["summary"]["ok"], 0, "{events:?}");
        assert_eq!(events[1]["code"], "invalid_arguments", "{events:?}");
        let error = events[1]["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("the rendered script encodes to"),
            "json={json}: {events:?}"
        );
        assert!(stderr.contains(error), "json={json}: {stderr}");
        picked_retryable = events[1].get("retryable").cloned();
        assert!(!marker.exists(), "json={json}: the refused payload ran");
    }

    let unpicked = [
        "--json", "run", "--stream", "--on", "local", "--", "sh", "-c", &script,
    ];
    let output = fixture.run(&unpicked);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let body = one_json(&output, &unpicked);
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(body.get("type").is_none(), "{body}");
    // The picked stream's summary and this envelope classify alike.
    assert_eq!(body.get("retryable"), picked_retryable.as_ref(), "{body}");
    assert!(!marker.exists(), "the refused payload ran");
}

/// A broad set skips and names hosts reserved for other days. Exact-host
/// selection cannot bypass reservations, and a machine-identity mismatch
/// runs nothing. A set containing only reserved hosts is refused.
#[test]
fn local_cli_run_skips_reserved_hosts_and_refuses_an_impostor() {
    let fixture = Fixture::new();
    // Two days that are neither today nor tomorrow in UTC, so the host stays
    // reserved even if the test crosses midnight.
    let names = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
    let today = Timestamp::now()
        .to_zoned(TimeZone::UTC)
        .weekday()
        .to_monday_zero_offset();
    let today = usize::try_from(today).expect("weekday offset");
    let days = format!(
        "[{:?}, {:?}]",
        names[(today + 2) % 7],
        names[(today + 3) % 7]
    );
    let mut roots = Vec::new();
    for name in ["reserved", "impostor"] {
        let root = fixture.root.join(format!("{name}-target-state"));
        fs::create_dir(&root).expect("create private target root");
        roots.push(toml_string(&root.display().to_string()));
    }
    let path = toml_string("/usr/bin:/bin");
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        "\n[hosts.reserved]\nlocal = true\nslots = 1\npath = {path}\nstate_root = {}\nreserve = {{ tz = \"UTC\", days = {days} }}\n",
        roots[0],
    )
    .expect("append reserved host");
    fs::write(&fixture.config, &config).expect("write private fixture config");

    let broad = ["--json", "run", "--on", "@all", "--", "true"];
    let output = fixture.run(&broad);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let body = one_json(&output, &broad);
    let ran: Vec<&str> = body["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|row| row["host"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(ran, ["local"], "{body}");
    assert_eq!(body["reserved"][0]["host"], "reserved", "{body}");
    let reason = body["reserved"][0]["reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("(UTC); name the host to use it"),
        "{reason}"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("skipped reserved: reserved for "),
        "{stderr}"
    );

    let plan = fixture.json(&["--json", "run", "--on", "@all", "--plan", "--", "true"]);
    assert_eq!(
        plan["plan"]["hosts"],
        serde_json::json!(["local"]),
        "{plan}"
    );
    assert_eq!(plan["plan"]["reserved"][0]["host"], "reserved", "{plan}");

    let by_name = fixture.json(&["--json", "run", "--on", "reserved", "--", "true"]);
    assert_eq!(by_name["results"][0]["host"], "reserved", "{by_name}");
    assert!(by_name.get("reserved").is_none(), "{by_name}");

    let only_reserved = ["--json", "run", "--on", "@all!local", "--", "true"];
    let refused = fixture.run(&only_reserved);
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let refused = one_json(&refused, &only_reserved);
    assert_eq!(refused["code"], "no_eligible_host", "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .unwrap_or_default()
            .contains("reserved now, so nothing ran"),
        "{refused}"
    );

    write!(
        config,
        "\n[hosts.impostor]\nlocal = true\nslots = 1\npath = {path}\nstate_root = {}\nmachine_id = \"00000000000000000000000000000000\"\n",
        roots[1],
    )
    .expect("append impostor host");
    fs::write(&fixture.config, &config).expect("write private fixture config");
    let marker = fixture.root.join("impostor-ran");
    let touch = format!("touch {}", shell_quote(&marker));
    let impostor = [
        "--json", "run", "--on", "impostor", "--", "sh", "-c", &touch,
    ];
    let output = fixture.run(&impostor);
    assert_ne!(output.status.code(), Some(0), "{output:?}");
    let body = one_json(&output, &impostor);
    let error = body["results"][0]["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("not the machine the inventory describes: machine_id expected"),
        "{body}"
    );
    assert_eq!(body["results"][0]["retryable"], false, "{body}");
    assert!(!marker.exists(), "the impostor ran the command");
    fixture.assert_state_redirected();
}

/// A UTC host window that opens two hours from now and closes an hour later,
/// so it is closed for the whole of a test that starts now.
fn closed_window_now() -> String {
    let minute = |offset: i64| {
        let at = Timestamp::now()
            .checked_add(SignedDuration::from_hours(offset))
            .expect("window edge")
            .to_zoned(TimeZone::UTC);
        format!("{:02}:{:02}", at.hour(), at.minute())
    };
    format!(
        "{{ tz = \"UTC\", open = {:?}, close = {:?} }}",
        minute(2),
        minute(3)
    )
}

/// A broad set skips and names hosts outside their placement windows.
/// Exact-host selection and plans cannot bypass a window; `config hosts`
/// shows the configured window.
#[test]
fn local_cli_run_starts_nothing_on_a_host_outside_its_window() {
    let fixture = Fixture::new();
    let root = fixture.root.join("windowed-target-state");
    fs::create_dir(&root).expect("create private target root");
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        "\n[hosts.windowed]\nlocal = true\nslots = 1\npath = {}\nstate_root = {}\nwindow = {}\n",
        toml_string("/usr/bin:/bin"),
        toml_string(&root.display().to_string()),
        closed_window_now(),
    )
    .expect("append windowed host");
    fs::write(&fixture.config, &config).expect("write private fixture config");

    let broad = ["--json", "run", "--on", "@all", "--", "true"];
    let output = fixture.run(&broad);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let body = one_json(&output, &broad);
    let ran: Vec<&str> = body["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|row| row["host"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(ran, ["local"], "{body}");
    assert_eq!(body["reserved"][0]["host"], "windowed", "{body}");
    let reason = body["reserved"][0]["reason"].as_str().unwrap_or_default();
    assert!(reason.starts_with("host window closed — UTC "), "{reason}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("host window closed"), "{stderr}");

    let marker = fixture.root.join("windowed-ran");
    let touch = format!("touch {}", shell_quote(&marker));
    for args in [
        vec![
            "--json", "run", "--on", "windowed", "--", "sh", "-c", &touch,
        ],
        vec![
            "--json", "run", "--on", "windowed", "--plan", "--", "sh", "-c", &touch,
        ],
        vec![
            "--json", "run", "--pick", "--on", "windowed", "--", "sh", "-c", &touch,
        ],
    ] {
        let refused = fixture.run(&args);
        assert_eq!(refused.status.code(), Some(2), "{args:?}: {refused:?}");
        let refused = one_json(&refused, &args);
        assert_eq!(refused["code"], "no_eligible_host", "{refused}");
        assert_eq!(refused["excluded"][0]["host"], "windowed", "{refused}");
        assert!(
            refused["excluded"][0]["reason"]
                .as_str()
                .unwrap_or_default()
                .starts_with("host window closed"),
            "{refused}"
        );
    }
    assert!(
        !marker.exists(),
        "a host outside its window ran the command"
    );

    // A workflow stage is new work too, whatever lease it carries.
    let lease = fixture.root.join("windowed-lease.json");
    fs::write(
        &lease,
        serde_json::json!({
            "host": "windowed",
            "state_base": root.display().to_string(),
            "machine_id": "machine",
            "boot_id": "boot",
            "lease_id": "lease",
            "owner": "owner",
            "operation_id": "operation",
            "attempt_id": "attempt",
            "source_digest": "a".repeat(64),
            "parameters_digest": "b".repeat(64),
            "generation": 1,
        })
        .to_string(),
    )
    .expect("write workflow lease");
    let lease = lease.display().to_string();
    for plan in [true, false] {
        let mut args = vec![
            "--json", "workflow", "submit", "--on", "windowed", "--lease", &lease, "--stage", "s1",
        ];
        if plan {
            args.push("--plan");
        }
        args.extend(["--", "sh", "-c", &touch]);
        let refused = fixture.run(&args);
        assert_eq!(refused.status.code(), Some(2), "{args:?}: {refused:?}");
        let refused = one_json(&refused, &args);
        assert_eq!(refused["code"], "no_eligible_host", "{refused}");
        assert!(
            refused["error"]
                .as_str()
                .unwrap_or_default()
                .contains("windowed: host window closed"),
            "{refused}"
        );
    }
    assert!(!marker.exists(), "a workflow stage ran outside its window");

    let hosts = fixture.json(&["--json", "config", "hosts"]);
    let windowed = hosts["hosts"]
        .as_array()
        .expect("hosts")
        .iter()
        .find(|host| host["name"] == "windowed")
        .expect("windowed host listed");
    assert_eq!(windowed["window"]["tz"], "UTC", "{windowed}");
    fixture.assert_state_redirected();
}

/// Placement windows also apply to copy, wake, shell and attach. These
/// operations refuse without writing; fetch can still read results and
/// jobs can still observe the host.
#[test]
fn local_cli_pushes_wakes_and_logins_refuse_a_host_outside_its_window() {
    let fixture = Fixture::new();
    let root = fixture.root.join("windowed-reach-state");
    fs::create_dir(&root).expect("create private target root");
    let pushed = fixture.root.join("windowed-pushed");
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    write!(
        config,
        "\n[sync.push-windowed]\ndirection = \"push\"\nsources = [{source}]\nto = {to}\nmkpath = true\n\
         \n[hosts.windowed]\nlocal = true\nslots = 1\npath = {path}\nstate_root = {root}\nwindow = {window}\n\
         \n[hosts.remote-windowed]\naddr = \"remote-windowed.invalid\"\nwindow = {window}\n\
         \n[hosts.sleeper]\naddr = \"sleeper.invalid\"\nmac = \"02:aa:bb:12:34:56\"\n",
        source = toml_string(&fixture.source.display().to_string()),
        to = toml_string(&format!("windowed:{}/", pushed.display())),
        path = toml_string("/usr/bin:/bin"),
        root = toml_string(&root.display().to_string()),
        window = closed_window_now(),
    )
    .expect("append windowed hosts");
    fs::write(&fixture.config, &config).expect("write private fixture config");

    let source_file = fixture.source.join("payload.txt").display().to_string();
    let copy_to = format!("{}/", pushed.display());
    for args in [
        vec![
            "--json",
            "copy",
            "--on",
            "windowed",
            "--mkpath",
            &source_file,
            &copy_to,
        ],
        vec![
            "--json",
            "copy",
            "--on",
            "windowed",
            "--plan",
            &source_file,
            &copy_to,
        ],
        vec!["--json", "sync", "push-windowed"],
        vec!["--json", "sync", "push-windowed", "--plan"],
        vec!["--json", "wake", "windowed"],
        vec!["--json", "wake", "sleeper", "--via", "windowed"],
        vec!["--json", "shell", "remote-windowed"],
        vec!["--json", "attach", "windowed/work"],
    ] {
        let output = fixture.run(&args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        let lines = parse_json_lines(&output, &args);
        let refusal = lines.last().expect("a refusal envelope");
        assert_eq!(refusal["code"], "no_eligible_host", "{args:?}: {refusal}");
        assert!(
            refusal["error"]
                .as_str()
                .unwrap_or_default()
                .contains("host window closed — UTC "),
            "{args:?}: {refusal}"
        );
    }
    assert!(!pushed.exists(), "a push reached a host outside its window");

    // Results still come back, and the host can still be observed.
    let fetch_into = fixture
        .home
        .join("fetched-windowed/{host}/")
        .display()
        .to_string();
    fixture.assert_success(&[
        "--json",
        "fetch",
        "--on",
        "windowed",
        &source_file,
        &fetch_into,
    ]);
    assert_eq!(
        fs::read_to_string(fixture.home.join("fetched-windowed/windowed/payload.txt"))
            .expect("read fetched payload"),
        "sync-payload\n"
    );
    fixture.assert_success(&["--json", "jobs", "--on", "windowed", "--all"]);
    fixture.assert_state_redirected();
}

/// Writes a one-rank gang manifest on `local` that pushes before and pulls
/// after, giving the fixture host the peer address gang admission needs.
fn write_gang_drain_manifest(fixture: &Fixture, name: &str, port: u16, script: &str) -> PathBuf {
    let config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    let config = config.replacen(
        "[hosts.local]\nlocal = true\n",
        "[hosts.local]\nlocal = true\npeer_addr = \"127.0.0.1\"\n",
        1,
    );
    assert!(config.contains("peer_addr"), "fixture config changed shape");
    fs::write(&fixture.config, config).expect("write private fixture config");
    let manifest = fixture.root.join(format!("{name}.toml"));
    fs::write(
        &manifest,
        format!(
            r#"[manifest]
name = "{name}"
kind = "gang"
workers = 1
on = "local"
coord_port = {port}
sync_before = ["push-local"]
sync_after = ["pull-local"]

[job]
command = ["sh", "-c", {}]
"#,
            toml_string(script)
        ),
    )
    .expect("write gang manifest");
    manifest
}

/// A gang `submit --drain` whose rank finishes runs `sync_after` after the
/// closing summary, once the last rank is terminal.
#[test]
fn local_cli_settled_gang_drain_runs_sync_after() {
    let fixture = Fixture::new();
    let manifest = write_gang_drain_manifest(&fixture, "settled-gang", 47392, "true");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let output = fixture.run_owned(&["--json", "submit", "--drain", path].map(str::to_owned));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let events = parse_json_lines(&output, &["--json", "submit"]);
    let summary = events
        .iter()
        .position(|event| event["type"] == "summary")
        .unwrap_or_else(|| panic!("no closing summary: {events:?}"));
    assert_eq!(events[summary]["outcome"], "complete", "{events:?}");
    let pulled = events
        .iter()
        .position(|event| event["command"] == "sync" && event["profile"] == "pull-local")
        .unwrap_or_else(|| panic!("sync_after did not run: {events:?}"));
    assert!(
        summary < pulled,
        "sync_after ran before the gang settled: {events:?}"
    );
    assert_eq!(events[pulled]["ok"], true, "{events:?}");
    assert!(fixture.home.join("pulled").exists(), "nothing was pulled");
    fixture.assert_state_redirected();
}

/// Waits until the captured child's stdout holds a complete line that
/// `wanted` accepts, and fails with its output if the child exits or
/// `timeout` passes first.
fn wait_for_stdout_line(spawned: &mut Spawned, timeout: Duration, wanted: impl Fn(&str) -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        let stdout = String::from_utf8_lossy(&read_child_file(&spawned.stdout_path)).into_owned();
        let complete = stdout.rsplit_once('\n').map_or("", |(lines, _)| lines);
        if complete.lines().any(&wanted) {
            return;
        }
        let exited = spawned.child.try_wait().expect("poll the captured child");
        if output_exceeded(spawned) {
            let _ = spawned.child.kill();
            let _ = spawned.child.wait();
            panic!("the captured child wrote more than {MAX_CHILD_OUTPUT} bytes");
        }
        if exited.is_some() || Instant::now() >= deadline {
            let _ = spawned.child.kill();
            let _ = spawned.child.wait();
            panic!(
                "the awaited line never appeared ({exited:?})\nstdout:\n{stdout}\nstderr:\n{}",
                String::from_utf8_lossy(&read_child_file(&spawned.stderr_path)),
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// [`wait_for_stdout_line`] for an NDJSON record that `wanted` accepts.
fn wait_for_stdout_record(
    spawned: &mut Spawned,
    timeout: Duration,
    wanted: impl Fn(&Value) -> bool,
) {
    wait_for_stdout_line(spawned, timeout, |line| {
        serde_json::from_str::<Value>(line).is_ok_and(|record| wanted(&record))
    });
}

/// Sends SIGINT to the captured child, as a Ctrl-C at its terminal would.
fn send_sigint(spawned: &Spawned) {
    let kill = if Path::new("/usr/bin/kill").is_file() {
        "/usr/bin/kill"
    } else {
        "/bin/kill"
    };
    let signal = Command::new(kill)
        .args(["-INT", &spawned.child.id().to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("send SIGINT");
    assert_eq!(signal.code(), Some(0), "kill -INT failed");
}

/// A gang `submit --drain` interrupted while its rank still runs.
/// The watch detaches and the rank keeps running, so the manifest's
/// `sync_after`, which runs once the last rank is terminal, must not run.
/// It used to: Ctrl-C started the pull of results that did not exist yet.
///
/// The interrupt goes in the moment the `launched` record is written, with
/// no pause for the watch to attach: a Ctrl-C at any point of the drain is
/// the operator's, and used to kill the process by signal when it arrived
/// before the watch first listened.
#[test]
fn local_cli_interrupted_gang_drain_skips_sync_after() {
    assert_gang_drain_interrupted_at(47391, |record| record["launched"][0]["job_id"].is_string());
}

/// A gang `submit --drain` interrupted at `sync_before`'s record, which is
/// written before the launch. The launch is never abandoned midway, so it
/// completes, and the watch then detaches at once: the drain still ends
/// cancelled, exit 4, without `sync_after`.
#[test]
fn local_cli_gang_drain_interrupted_before_launch_ends_cancelled() {
    assert_gang_drain_interrupted_at(47393, |record| {
        record["command"] == "sync" && record["profile"] == "push-local"
    });
}

/// Interrupts a one-rank gang `submit --drain` as soon as a stdout record
/// satisfies `when`, and checks that it ends as an interrupted drain does.
fn assert_gang_drain_interrupted_at(port: u16, when: impl Fn(&Value) -> bool) {
    let fixture = Fixture::new();
    let manifest = write_gang_drain_manifest(&fixture, "interrupted-gang", port, "sleep 60");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let args = ["--json", "submit", "--drain", path].map(str::to_owned);
    let mut submit = fixture.spawn_captured(&args);
    // The bound is the settled test's, because a loaded workspace run can
    // take longer than `WATCH_TIMEOUT` to start a gang.
    wait_for_stdout_record(&mut submit, COMMAND_TIMEOUT, when);
    send_sigint(&submit);
    let output = wait_captured(submit, COMMAND_TIMEOUT, "gang submit --drain");
    let events = parse_json_lines(&output, &["--json", "submit"]);
    let job_id = launched_job_id(&events);
    assert_gang_stream_interrupted(&fixture, &output, &events, &job_id);
}

/// The job id of the rank a one-rank gang submit's `launched` record names.
fn launched_job_id(events: &[Value]) -> String {
    events
        .iter()
        .find_map(|event| event["launched"][0]["job_id"].as_str())
        .unwrap_or_else(|| panic!("no launch record: {events:?}"))
        .to_owned()
}

/// Checks that an interrupted gang stream ended as an interrupt does: exit
/// 4, closed by a `cancelled` summary, without `sync_after`, and its rank
/// still running. Cancels the rank afterwards.
fn assert_gang_stream_interrupted(
    fixture: &Fixture,
    output: &Output,
    events: &[Value],
    job_id: &str,
) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(4), "{stderr}");
    let summary = events
        .iter()
        .find(|event| event["type"] == "summary")
        .unwrap_or_else(|| panic!("no closing summary: {events:?}"));
    assert_eq!(summary["outcome"], "cancelled", "{events:?}");
    let pulled = fixture.home.join("pulled");
    let ran = pulled.exists()
        || events
            .iter()
            .any(|event| event["command"] == "sync" && event["profile"] == "pull-local");

    cancel_detached_rank(fixture, job_id);
    assert!(
        !ran,
        "sync_after ran although the gang had not settled: {events:?}"
    );
    assert_eq!(
        events.last().map(|event| &event["type"]),
        Some(&Value::from("summary")),
        "the summary closes the stream"
    );
    fixture.assert_state_redirected();
}

/// Checks that a detached watch left the rank running, then cancels it and
/// waits until no job is active.
fn cancel_detached_rank(fixture: &Fixture, job_id: &str) {
    let detail = fixture.json(&["--json", "job", job_id, "--on", "local"]);
    let cancel = ["--json", "cancel", job_id, "--on", "local", "--grace", "1s"].map(str::to_owned);
    let cancelled = fixture.run_owned(&cancel);
    assert!(
        matches!(cancelled.status.code(), Some(0 | 4)),
        "cancel failed: {cancelled:?}"
    );
    fixture.wait_for_no_active_jobs();
    assert_eq!(
        detail["status"], "running",
        "the interrupt stopped the rank: {detail}"
    );
}

/// Submits a one-rank gang whose rank runs until cancelled, without a
/// drain, and returns its run and rank identities.
fn submit_running_gang(fixture: &Fixture, name: &str, port: u16) -> (String, String) {
    let manifest = write_gang_drain_manifest(fixture, name, port, "sleep 60");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let events = fixture.json_lines(&["--json", "submit", path]);
    let run_id = events
        .iter()
        .find_map(|event| event["run_id"].as_str())
        .unwrap_or_else(|| panic!("no run id: {events:?}"))
        .to_owned();
    (run_id, launched_job_id(&events))
}

/// A gang `resume` interrupted the moment its head record is written. The
/// stream has begun, so the Ctrl-C detaches the watch and the stream closes
/// cancelled, exit 4, without `sync_after`. The watch used to listen
/// only once it first polled, so this Ctrl-C killed the process by signal,
/// or, with SIGINT inherited as ignored, went unseen while the watch ran on.
#[test]
fn local_cli_gang_resume_interrupted_at_its_head_ends_cancelled() {
    let fixture = Fixture::new();
    let (run_id, job_id) = submit_running_gang(&fixture, "resumed-gang", 47394);
    let args = [
        "--json",
        "resume",
        "resumed-gang",
        "--run-id",
        &run_id,
        "--on",
        "local",
    ]
    .map(str::to_owned);
    let mut resume = fixture.spawn_captured(&args);
    wait_for_stdout_record(&mut resume, COMMAND_TIMEOUT, |record| {
        record["command"] == "resume" && record["type"] == "manifest"
    });
    send_sigint(&resume);
    let output = wait_captured(resume, COMMAND_TIMEOUT, "gang resume");
    let events = parse_json_lines(&output, &["--json", "resume"]);
    assert!(
        events.iter().all(|event| event["run_id"] == run_id),
        "every record carries the resumed run: {events:?}"
    );
    assert_gang_stream_interrupted(&fixture, &output, &events, &job_id);
}

/// `jobs --all-users --json` names each host whose scan of other users' jobs
/// failed, in the document: on stderr alone an unanswered scan read as
/// "nobody else runs anything here".
#[test]
fn local_cli_jobs_all_users_names_an_unread_foreign_scan() {
    let fixture = Fixture::new();
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    config.push_str("\n[hosts.gone]\naddr = \"gone.invalid\"\n");
    fs::write(&fixture.config, config).expect("write private fixture config");

    let listing = fixture.json(&["--json", "jobs", "--all-users", "--on", "local,gone"]);
    let unread = listing["foreign_unread"]
        .as_array()
        .unwrap_or_else(|| panic!("no foreign_unread: {listing}"));
    assert_eq!(unread.len(), 1, "{listing}");
    assert_eq!(unread[0]["host"], "gone", "{listing}");
    assert!(
        unread[0]["error"].as_str().is_some_and(|e| !e.is_empty()),
        "{listing}"
    );
    assert_eq!(listing["summary"]["foreign_unread"], 1, "{listing}");
}

/// A gang resume contacts only the hosts pinned by its permits. An unanswered
/// host outside the gang holds no rank, so the resumed watch settles and
/// exits successfully.
#[test]
fn local_cli_gang_resume_ignores_an_unanswering_host_outside_the_gang() {
    let fixture = Fixture::new();
    let manifest = write_gang_drain_manifest(&fixture, "settling-gang", 47397, "sleep 2");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let submitted = fixture.json_lines(&["--json", "submit", path]);
    let run_id = submitted
        .iter()
        .find_map(|event| event["run_id"].as_str())
        .unwrap_or_else(|| panic!("no run id: {submitted:?}"))
        .to_owned();
    let mut config = fs::read_to_string(&fixture.config).expect("read private fixture config");
    config.push_str("\n[hosts.gone]\naddr = \"gone.invalid\"\n");
    fs::write(&fixture.config, config).expect("write private fixture config");

    let args = [
        "--json",
        "resume",
        "settling-gang",
        "--run-id",
        &run_id,
        "--on",
        "local",
    ]
    .map(str::to_owned);
    let output = fixture.run_owned(&args);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stdout}{stderr}");
    let events = parse_json_lines(&output, &["--json", "resume"]);
    let summary = events
        .iter()
        .find(|event| event["type"] == "summary")
        .unwrap_or_else(|| panic!("no closing summary: {stdout}{stderr}"));
    assert_eq!(summary["outcome"], "complete", "{events:?}");
    fixture.wait_for_no_active_jobs();
    fixture.assert_state_redirected();
}

/// `watch` of a coordinated gang interrupted once it has attached: the
/// watch says it detached, exits 4, and leaves the rank running.
#[test]
fn local_cli_interrupted_gang_watch_detaches() {
    let fixture = Fixture::new();
    let (run_id, job_id) = submit_running_gang(&fixture, "watched-gang", 47395);
    let args = ["watch", "watched-gang", "--on", "local", "--interval", "1"].map(str::to_owned);
    let mut watch = fixture.spawn_captured(&args);
    wait_for_stdout_line(&mut watch, COMMAND_TIMEOUT, |line| {
        line.starts_with("watching gang watched-gang")
    });
    send_sigint(&watch);
    let output = wait_captured(watch, COMMAND_TIMEOUT, "gang watch");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(4), "{stdout}{stderr}");
    assert_eq!(
        stdout.lines().next(),
        Some(format!("run {run_id}").as_str()),
        "the watch names the selected run first: {stdout}"
    );
    assert!(
        stdout
            .lines()
            .any(|line| line == "watch detached; gang watched-gang remains running"),
        "{stdout}"
    );
    cancel_detached_rank(&fixture, &job_id);
    fixture.assert_state_redirected();
}

/// A gang `submit` repeated with its token once the first has completed
/// submits nothing and answers with the run the token already owns.
#[test]
fn local_cli_gang_resubmit_with_its_token_is_idempotent() {
    let fixture = Fixture::new();
    let manifest = write_gang_drain_manifest(&fixture, "token-gang", 47396, "true");
    let path = manifest.to_str().expect("gang manifest path utf8");
    let args = ["--json", "submit", "--drain", "--token", "gang-token", path];
    let first = fixture.json_lines(&args);
    let run_id = first
        .iter()
        .find_map(|event| event["run_id"].as_str())
        .unwrap_or_else(|| panic!("no run id: {first:?}"))
        .to_owned();
    let job_id = launched_job_id(&first);

    let again = fixture.json(&args);
    assert_eq!(again["command"], "submit", "{again}");
    assert_eq!(again["idempotent"], true, "{again}");
    assert_eq!(again["token"], "gang-token", "{again}");
    assert_eq!(again["run_id"], run_id, "a token retry keeps its run");
    let jobs = fixture.json(&["--json", "jobs", "--on", "local", "--all"]);
    assert_eq!(
        jobs["summary"]["total"], 1,
        "the retry launched again: {jobs}"
    );
    assert_eq!(jobs["results"][0]["job_id"], job_id, "{jobs}");
    fixture.assert_state_redirected();
}

#[test]
fn local_cli_config_check_and_doctor_filter_subset_and_refuse_no_exec() {
    let fixture = Fixture::new();
    let multi_config = fixture.root.join("multi.toml");
    let root_a = fixture.root.join("state-a");
    let root_b = fixture.root.join("state-b");
    fs::create_dir_all(&root_a).unwrap();
    fs::create_dir_all(&root_b).unwrap();
    let path_value = format!("{}:/usr/bin:/bin", fixture.bin.display());
    fs::write(
        &multi_config,
        format!(
            "[hosts.local-a]\nlocal = true\npath = {path}\nstate_root = {root_a}\n\n\
             [hosts.local-b]\nlocal = true\npath = {path}\nstate_root = {root_b}\n\n\
             [hosts.sync-only]\nlocal = true\ntags = [\"no-exec\"]\n",
            path = toml_string(&path_value),
            root_a = toml_string(&root_a.display().to_string()),
            root_b = toml_string(&root_b.display().to_string()),
        ),
    )
    .unwrap();
    let cfg = multi_config.to_str().unwrap();

    let check_a = fixture.json(&[
        "--config", cfg, "--json", "config", "check", "--on", "local-a",
    ]);
    let probed_a: Vec<&str> = check_a["probed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["host"].as_str())
        .collect();
    assert_eq!(probed_a, ["local-a"], "{check_a}");

    let check_b = fixture.json(&["--config", cfg, "--json", "config", "check", "local-b"]);
    let probed_b: Vec<&str> = check_b["probed"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["host"].as_str())
        .collect();
    assert_eq!(probed_b, ["local-b"], "{check_b}");

    let check_no_exec = fixture.run(&[
        "--config",
        cfg,
        "--json",
        "config",
        "check",
        "--on",
        "sync-only",
    ]);
    assert_eq!(check_no_exec.status.code(), Some(2));

    let first_doctor_out = fixture.run(&["--config", cfg, "--json", "doctor", "--on", "local-a"]);
    assert!(matches!(first_doctor_out.status.code(), Some(0 | 1)));
    let first_doctor = one_json(&first_doctor_out, &["doctor", "--on", "local-a"]);
    let first_hosts: Vec<&str> = first_doctor["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(first_hosts, ["host local-a"], "{first_doctor}");

    let second_doctor_out = fixture.run(&["--config", cfg, "--json", "doctor", "local-b"]);
    assert!(matches!(second_doctor_out.status.code(), Some(0 | 1)));
    let second_doctor = one_json(&second_doctor_out, &["doctor", "local-b"]);
    let second_hosts: Vec<&str> = second_doctor["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(second_hosts, ["host local-b"], "{second_doctor}");

    let doc_no_exec = fixture.run(&["--config", cfg, "--json", "doctor", "--on", "sync-only"]);
    assert_eq!(doc_no_exec.status.code(), Some(2));
}
