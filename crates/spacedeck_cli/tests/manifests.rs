//! Planning fixtures use a synthetic inventory and never contact targets.
//! Matrix and gang plans verify manifest behavior without transport I/O.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use spacedeck::gang::Admission;
use spacedeck::hostset::{Allowlist, Usage};
use spacedeck::inventory::{Inventory, Limits};
#[cfg(target_os = "linux")]
use spacedeck::manifest;
use spacedeck::manifest::{JobPreview, Manifest, ManifestKind, Prefer, RenderedCommand};
use spacedeck::schedule::{AdmissionResult, Candidate, Prepared, PreparedGang, PreparedSubmission};
use spacedeck::{hostset, schedule};
use std::collections::BTreeSet;
#[cfg(any(target_os = "linux", unix))]
use std::fs::Permissions;
#[cfg(target_os = "linux")]
use std::io;
#[cfg(target_os = "linux")]
use std::io::Read;
#[cfg(target_os = "linux")]
use std::path;
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::Child;
use std::process::{Command, Output};
#[cfg(target_os = "linux")]
use std::sync;
use std::sync::OnceLock;
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(target_os = "linux")]
use std::thread;
#[cfg(target_os = "linux")]
use std::thread::JoinHandle;
#[cfg(target_os = "linux")]
use std::time;
use std::time::Duration;
use std::{env, fs, process};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn fixture_dir(kind: &str) -> PathBuf {
    spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-manifests-{kind}-{}-{}",
        process::id(),
        FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

fn private_cli_command(kind: &str) -> (PathBuf, Command) {
    let dir = fixture_dir(kind);
    let paths = [
        ("HOME", "home"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_RUNTIME_DIR", "runtime"),
        ("XDG_CONFIG_DIRS", "config-dirs"),
        ("XDG_DATA_DIRS", "data-dirs"),
        ("TMPDIR", "tmp"),
    ];
    for (_, name) in paths {
        fs::create_dir_all(dir.join(name)).unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir.join("runtime"), Permissions::from_mode(0o700)).unwrap();
    }

    let path = env::var_os("PATH").expect("test runner PATH");
    let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
    command
        .env_clear()
        .envs(spacedeck_test_support::coverage_profile())
        .env("PATH", path)
        .env("SPACEDECK_CONFIG", config_path());
    for (variable, name) in paths {
        command.env(variable, dir.join(name));
    }
    (dir, command)
}

/// A fleet with the three shapes the manifests ask for: a GPU workstation, ten
/// aarch64 accelerators, and three archive machines with no GPU anywhere near
/// only `queue2`, the CI node, also `ci`, so the Queue manifests' `%queue!%ci`
/// in that set; the recipes' disk floor, not a name, keeps it from a job.
///
/// Addresses are `.example`, which is reserved and resolves nowhere, and are
/// dotted so that `peer_address` accepts them — a bare `edge` is refused as a
/// rendezvous address because it is as likely to be an `~/.ssh/config` alias as
/// a hostname.
const CONFIG: &str = r#"
[defaults]
max_concurrent = 4

[limits]
max_hosts_per_op = 20

[hosts.edge]
addr = "edge.example"
tags = ["gpu", "work"]
gpus = 2

[hosts.queue1]
addr = "queue1.example"
tags = ["gpu", "aarch64", "queue"]
gpus = 1

[hosts.queue2]
addr = "queue2.example"
tags = ["gpu", "aarch64", "queue", "ci"]
gpus = 1

[hosts."queue[3-10]"]
addr = "queue[3-10].example"
tags = ["gpu", "aarch64", "queue"]
gpus = 1

[hosts."archive[1-3]"]
addr = "archive[1-3].example"
tags = ["archive"]
slots = 1

[groups]
queues = ["queue[1-10]"]

[sync.push-code]
direction = "push"
sources = ["~/src/example-project"]
to = "@all:~/src/example-project"
mkpath = true

[sync.pull-logs]
direction = "pull"
from = "@all:~/runs"
into = "~/fleet/logs/{host}"

[sync.upload-workspace]
direction = "push"
sources = ["~/src/example-project"]
to = "@all:~/src/example-project"
mkpath = true

[sync.download-results]
direction = "pull"
from = "@all:~/src/example-project/lane-results"
into = "~/fleet/results/{host}"

[sync.plan-private]
direction = "push"
sources = ["/etc/hostname"]
to = "@all:~/private-target"
rsync_args = ["--rsh", "PRIVATE_OPTION_VALUE"]

[sync.plan-mkpath]
direction = "push"
sources = ["/etc/hostname"]
to = "@all:~/nested-target"
mkpath = true
"#;

fn config_path() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-manifests-{}", process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        fs::write(&path, CONFIG).unwrap();
        path
    })
}

/// fleet the inventory tags `release-gate`. `edge` keeps its `gpu` tag and
/// two cards, so a test that places nothing there proves the tag decided it.
const RELEASE_GATE_HOST: &str = r#"
[hosts.qualification]
addr = "qualification.example"
tags = ["gpu", "release-gate"]
gpus = 1
"#;

/// [`CONFIG`] with [`RELEASE_GATE_HOST`] added.
fn release_gate_config_text() -> String {
    format!("{CONFIG}{RELEASE_GATE_HOST}")
}

fn release_gate_config_path() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-manifests-release-gate-{}",
            process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        fs::write(&path, release_gate_config_text()).unwrap();
        path
    })
}

/// The repository's own `docs/manifests/`, whatever directory the tests run in.
fn manifest(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/manifests")
        .join(name)
}

/// Plans a manifest with `--json`, against the fixture fleet and a disposable
/// state directory.
fn plan(name: &str, extra: &[&str]) -> serde_json::Value {
    plan_against(config_path(), name, extra)
}

/// disposable state directory, whatever it exits with.
fn plan_output(config: &Path, name: &str, extra: &[&str]) -> Output {
    let (dir, mut command) = private_cli_command("state");
    command.env("SPACEDECK_CONFIG", config);
    let path = manifest(name);
    let mut args = vec!["--json", "submit", "--plan", path.to_str().unwrap()];
    args.extend_from_slice(extra);
    let out: Output = command
        .args(&args)
        .output()
        .expect("failed to run the spacedeck binary");
    let _ = fs::remove_dir_all(&dir);
    out
}

fn plan_against(config: &Path, name: &str, extra: &[&str]) -> serde_json::Value {
    let out = plan_output(config, name, extra);
    assert_eq!(
        out.status.code(),
        Some(0),
        "planning {name} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("the plan is not JSON")
}

fn transfer_plan(args: &[&str], paths: &[String]) -> serde_json::Value {
    let (dir, mut command) = private_cli_command("transfer");
    let out: Output = command
        .args(args)
        .args(paths)
        .output()
        .expect("failed to run the spacedeck binary");
    assert_eq!(
        out.status.code(),
        Some(0),
        "transfer planning failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body = serde_json::from_slice(&out.stdout).expect("the transfer plan is not JSON");
    let _ = fs::remove_dir_all(&dir);
    body
}

fn candidates(plan: &serde_json::Value) -> Vec<String> {
    plan["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h.as_str().unwrap().to_owned())
        .collect()
}

fn assert_queue_inference_recipe(
    prepared: &PreparedGang,
    previews: &[JobPreview],
    admission: &Admission,
) {
    assert_eq!(prepared.plan.workers, 2);
    // The CI node is never a rank. A gang takes no disk floor, so the Queue
    // short of disk stays a candidate; the recipe says to name ranks instead.
    assert_eq!(prepared.manifest.manifest.on, "%queue!%ci");
    let hosts: Vec<&str> = prepared.hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(
        hosts,
        [
            "queue1", "queue3", "queue4", "queue5", "queue6", "queue7", "queue8", "queue9",
            "queue10"
        ]
    );
    assert!(prepared.plan.ranks.iter().all(|rank| rank.slots == 1));
    assert!(
        prepared
            .plan
            .ranks
            .iter()
            .all(|rank| rank.require.as_slice() == ["gpu"])
    );
    assert_eq!(admission.coord_addr, "queue1.example");
    assert_eq!(admission.world_size, 2);
    assert_eq!(admission.coord_port, 6379);
    let rendezvous = admission.rendezvous("distributed-service-fixture", 0, None);
    assert_eq!(rendezvous["world_size"], "2");
    assert_eq!(rendezvous["coord"], "queue1.example:6379");

    let coordinator = match &previews[0].command {
        RenderedCommand::Argv(argv) => argv,
        RenderedCommand::Shell(_) => {
            panic!("queue coordinator must retain argv boundaries")
        }
    };
    let shell = coordinator
        .iter()
        .position(|argument| argument == "-c")
        .expect("queue coordinator invokes sh -c");
    assert!(shell > 0);
    assert_eq!(coordinator[shell - 1], "sh");
    assert_eq!(coordinator.len(), shell + 2);
    assert_eq!(
        coordinator[shell + 1],
        "ray start --head --port={coord_port} && vllm serve \"$MODEL\" --tensor-parallel-size {world_size} --distributed-executor-backend ray --host 0.0.0.0 --port 8000"
    );

    let worker = match &previews[1].command {
        RenderedCommand::Argv(argv) => argv,
        RenderedCommand::Shell(_) => {
            panic!("queue worker must retain argv boundaries")
        }
    };
    assert!(
        worker
            .windows(2)
            .any(|pair| pair[0] == "--address" && pair[1] == "{coord}")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn queue_coordinator_passes_the_model_as_one_container_argument() {
    use std::os::unix::fs::PermissionsExt;

    let dir = fixture_dir("queue-model-handoff");
    fs::create_dir(&dir).expect("create unique model-handoff fixture root");
    fs::set_permissions(&dir, Permissions::from_mode(0o700))
        .expect("restrict model-handoff fixture root");
    let mut cleanup = RemoveFixture::new(dir.clone());
    let fake_bin = dir.join("bin");
    fs::create_dir_all(&fake_bin).unwrap();

    let model = format!(
        "org/model with spaces; '$HOME' $(touch {}) [literal]*",
        dir.join("shell-injection-marker").display()
    );
    let mut manifest =
        Manifest::from_toml(&fs::read_to_string(manifest("distributed-service.toml")).unwrap())
            .unwrap();
    manifest.job.env.insert("MODEL".to_owned(), model.clone());
    let manifest_text = toml::to_string(&manifest).unwrap();

    let (config, inventory) = Inventory::from_toml(CONFIG).unwrap();
    let prepared =
        schedule::prepare_submission(&manifest_text, None, None, &config.limits, &|expression| {
            hostset::resolve_hosts(
                expression,
                &inventory,
                Allowlist::Enforced,
                &config.limits,
                Usage::Exec,
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let PreparedSubmission::Gang(prepared) = prepared else {
        panic!("distributed-service must prepare as a gang");
    };
    let candidates: Vec<_> = prepared
        .hosts
        .iter()
        .map(|host| (host.clone(), host.slots))
        .collect();
    let admission = prepared
        .plan
        .admit(&candidates, &|expression, host| {
            prepared
                .host_sets
                .get(expression)
                .is_some_and(|hosts| hosts.contains(&host.name))
        })
        .unwrap();
    let mut vars = admission.rendezvous("queue-model-fixture", 0, None);
    vars.insert("job_id".to_owned(), "queue-model-rank0".to_owned());
    vars.insert("host".to_owned(), "queue1.example".to_owned());
    let rendered =
        manifest::render_job(&prepared.plan.ranks[0].job, &prepared.plan.name, vars).unwrap();
    assert_eq!(rendered.env.get("MODEL"), Some(&model));
    let RenderedCommand::Argv(command) = rendered.command else {
        panic!("queue coordinator must retain argv boundaries");
    };

    let capture = dir.join("vllm-argv");
    write_fake_container_tools(&fake_bin, &capture);

    let mut docker = Command::new(fake_bin.join("docker"));
    docker.args(&command[1..]).env_clear();
    for (key, value) in &rendered.env {
        docker.env(key, value);
    }
    let output = run_fixture_command(docker, &mut cleanup, Duration::from_secs(5), 4096)
        .unwrap_or_else(|error| panic!("fake container command failed: {error}"));
    assert!(
        output.status.success(),
        "fake container invocation failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let actual: Vec<_> = fs::read_to_string(&capture)
        .expect("vLLM stub must run inside fake container")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        actual,
        vec![
            "serve".to_owned(),
            model,
            "--tensor-parallel-size".to_owned(),
            "2".to_owned(),
            "--distributed-executor-backend".to_owned(),
            "ray".to_owned(),
            "--host".to_owned(),
            "0.0.0.0".to_owned(),
            "--port".to_owned(),
            "8000".to_owned(),
        ]
    );
    assert!(!dir.join("shell-injection-marker").exists());
    cleanup.remove_and_assert_absent();
}

#[cfg(target_os = "linux")]
fn write_fake_container_tools(fake_bin: &Path, capture: &Path) {
    write_fixture_executable(
        &fake_bin.join("docker"),
        &format!(
            "#!/bin/sh\nset -eu\nforward_model=0\nwhile [ \"$#\" -gt 0 ]; do\n  case \"$1\" in\n    -e) [ \"$2\" = MODEL ] && forward_model=1; shift 2 ;;\n    nvcr.io/nvidia/vllm:pinned-by-you) shift; break ;;\n    *) shift ;;\n  esac\ndone\n[ \"$#\" -eq 3 ] && [ \"$1\" = sh ] && [ \"$2\" = -c ]\nif [ \"$forward_model\" -eq 1 ]; then\n  exec /usr/bin/env -i PATH={} MODEL=\"${{MODEL?}}\" /bin/sh -c \"$3\"\nelse\n  exec /usr/bin/env -i PATH={} /bin/sh -c \"$3\"\nfi\n",
            shell_quote(fake_bin.to_str().unwrap()),
            shell_quote(fake_bin.to_str().unwrap()),
        ),
    );
    write_fixture_executable(&fake_bin.join("ray"), "#!/bin/sh\nexit 0\n");
    write_fixture_executable(
        &fake_bin.join("vllm"),
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > {}\n",
            shell_quote(capture.to_str().unwrap()),
        ),
    );
}

#[cfg(target_os = "linux")]
struct RemoveFixture {
    path: PathBuf,
    child_quiescent: bool,
    preserve_reason: Option<String>,
    removed: bool,
}

#[cfg(target_os = "linux")]
impl RemoveFixture {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            child_quiescent: true,
            preserve_reason: None,
            removed: false,
        }
    }

    fn child_started(&mut self) {
        self.child_quiescent = false;
    }

    fn child_quiescence_proven(&mut self) {
        self.child_quiescent = true;
    }

    fn preserve(&mut self, reason: String) {
        self.preserve_reason = Some(reason);
    }

    fn remove_and_assert_absent(&mut self) {
        assert!(self.child_quiescent, "fixture child cleanup is unproven");
        fs::remove_dir_all(&self.path).expect("remove model-handoff fixture root");
        assert!(
            !self.path.exists(),
            "model-handoff fixture root remains after removal: {}",
            self.path.display()
        );
        self.removed = true;
    }
}

#[cfg(target_os = "linux")]
impl Drop for RemoveFixture {
    fn drop(&mut self) {
        if self.removed {
            return;
        }
        if let Some(reason) = &self.preserve_reason {
            eprintln!(
                "retained model-handoff fixture {}: {reason}",
                self.path.display()
            );
            return;
        }
        if !self.child_quiescent {
            eprintln!(
                "retained model-handoff fixture {}; child cleanup is unproven",
                self.path.display()
            );
            return;
        }
        match fs::remove_dir_all(&self.path) {
            Ok(()) if !self.path.exists() => {}
            Ok(()) => eprintln!(
                "retained model-handoff fixture {}; absence check failed",
                self.path.display()
            ),
            Err(error) => eprintln!(
                "retained model-handoff fixture {}; removal failed: {error}",
                self.path.display()
            ),
        }
    }
}

#[cfg(target_os = "linux")]
fn run_fixture_command(
    mut command: Command,
    fixture: &mut RemoveFixture,
    timeout: time::Duration,
    output_limit: usize,
) -> Result<Output, String> {
    use std::os::unix::process::CommandExt;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    command
        .process_group(0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command
        .spawn()
        .map_err(|error| format!("spawn fake container command: {error}"))?;
    let process_group = child.id();
    fixture.child_started();

    let overflow = Arc::new(AtomicBool::new(false));
    let stdout = capture_fixture_pipe(
        child.stdout.take().expect("stdout pipe configured"),
        output_limit,
        Arc::clone(&overflow),
    );
    let stderr = capture_fixture_pipe(
        child.stderr.take().expect("stderr pipe configured"),
        output_limit,
        Arc::clone(&overflow),
    );
    let deadline = Instant::now() + timeout;
    let status = loop {
        if overflow.load(Ordering::Relaxed) {
            terminate_fixture_group(&mut child, process_group, fixture)?;
            return Err(format!("fake command output exceeded {output_limit} bytes"));
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                if let Err(error) = wait_fixture_group_absent(process_group, Duration::from_secs(1))
                {
                    fixture.preserve(format!(
                        "parent exited but process group {process_group} remains or is uncertain: {error}"
                    ));
                    return Err("fake command left an unproven process group".to_owned());
                }
                break status;
            }
            Ok(None) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(None) => {
                terminate_fixture_group(&mut child, process_group, fixture)?;
                return Err(format!("fake command exceeded {timeout:?}"));
            }
            Err(error) => {
                terminate_fixture_group(&mut child, process_group, fixture)?;
                return Err(format!("poll fake command: {error}"));
            }
        }
    };
    fixture.child_quiescence_proven();
    let stdout = stdout
        .join()
        .map_err(|_| "stdout capture thread panicked".to_owned())?
        .map_err(|error| format!("read fake command stdout: {error}"))?;
    let stderr = stderr
        .join()
        .map_err(|_| "stderr capture thread panicked".to_owned())?
        .map_err(|error| format!("read fake command stderr: {error}"))?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

#[cfg(target_os = "linux")]
fn capture_fixture_pipe<R>(
    mut reader: R,
    limit: usize,
    overflow: sync::Arc<AtomicBool>,
) -> JoinHandle<io::Result<Vec<u8>>>
where
    R: Read + Send + 'static,
{
    thread::spawn(move || {
        use std::sync::atomic::Ordering;

        let mut captured = Vec::with_capacity(limit.min(1024));
        let mut chunk = [0_u8; 1024];
        loop {
            let read = reader.read(&mut chunk)?;
            if read == 0 {
                return Ok(captured);
            }
            let next_len = captured.len().saturating_add(read);
            if next_len <= limit {
                captured.extend_from_slice(&chunk[..read]);
            } else {
                overflow.store(true, Ordering::Relaxed);
            }
        }
    })
}

#[cfg(target_os = "linux")]
fn terminate_fixture_group(
    child: &mut Child,
    process_group: u32,
    fixture: &mut RemoveFixture,
) -> Result<(), String> {
    use std::process::Stdio;
    use std::time::Instant;

    match child.try_wait() {
        Ok(Some(_)) => {
            if let Err(error) = wait_fixture_group_absent(process_group, Duration::from_secs(1)) {
                fixture.preserve(format!(
                    "child reaped but process group {process_group} remains or is uncertain: {error}"
                ));
                return Err(error);
            }
            fixture.child_quiescence_proven();
            return Ok(());
        }
        Ok(None) => {}
        Err(error) => {
            // The child handle remains authoritative. Do not signal a numeric
            // process-group id while child liveness is uncertain.
            let _ = child.kill();
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                match child.try_wait() {
                    Ok(Some(_)) => {
                        if let Err(group_error) =
                            wait_fixture_group_absent(process_group, Duration::from_secs(1))
                        {
                            fixture.preserve(format!(
                                "child reaped but process group {process_group} remains or is uncertain: {group_error}"
                            ));
                            return Err(group_error);
                        }
                        fixture.child_quiescence_proven();
                        return Ok(());
                    }
                    Ok(None) => thread::sleep(Duration::from_millis(10)),
                    Err(poll_error) => {
                        fixture.preserve(format!(
                            "could not poll child {} after {error}: {poll_error}",
                            child.id()
                        ));
                        return Err(format!("could not reap child {}", child.id()));
                    }
                }
            }
            fixture.preserve(format!("could not reap child {} after {error}", child.id()));
            return Err(format!("could not reap fake child {}", child.id()));
        }
    }

    // The still-unreaped child pins its PID and process-group id. Once its
    // parent is reaped, this function never signals that numeric group id.
    let group = format!("-{process_group}");
    let _ = Command::new("/bin/kill")
        .args(["-KILL", "--", &group])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let _ = child.kill();
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        match child.try_wait() {
            Ok(Some(_)) => {
                if let Err(error) = wait_fixture_group_absent(process_group, Duration::from_secs(1))
                {
                    fixture.preserve(format!(
                        "child reaped but process group {process_group} remains or is uncertain: {error}"
                    ));
                    return Err(error);
                }
                fixture.child_quiescence_proven();
                return Ok(());
            }
            Ok(None) => {}
            Err(error) => {
                fixture.preserve(format!(
                    "could not poll child {} during cleanup: {error}",
                    child.id()
                ));
                return Err(format!(
                    "could not poll child {} during cleanup",
                    child.id()
                ));
            }
        }
        thread::sleep(Duration::from_millis(10));
    }
    fixture.preserve(format!(
        "could not prove child {} and group {process_group} stopped",
        child.id()
    ));
    Err(format!(
        "could not prove fake command child/group cleanup for {process_group}"
    ))
}

#[cfg(target_os = "linux")]
fn wait_fixture_group_absent(process_group: u32, timeout: time::Duration) -> Result<(), String> {
    use std::time::Instant;

    let deadline = Instant::now() + timeout;
    loop {
        if !linux_process_group_present(process_group)? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("process group {process_group} is still present"));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(target_os = "linux")]
fn linux_process_group_present(process_group: u32) -> Result<bool, String> {
    let entries = fs::read_dir("/proc").map_err(|error| format!("read /proc: {error}"))?;
    for entry in entries {
        let entry = entry.map_err(|error| format!("read /proc entry: {error}"))?;
        if !entry
            .file_name()
            .to_string_lossy()
            .bytes()
            .all(|byte| byte.is_ascii_digit())
        {
            continue;
        }
        let stat_path = entry.path().join("stat");
        let stat = match fs::read(&stat_path) {
            Ok(stat) => stat,
            Err(error) if spacedeck_test_support::process_gone(&error) => continue,
            Err(error) => return Err(format!("read {}: {error}", stat_path.display())),
        };
        let record = spacedeck_test_support::ProcStat::parse(&stat).ok_or_else(|| {
            format!(
                "malformed process stat at {}: {:?}",
                stat_path.display(),
                String::from_utf8_lossy(&stat)
            )
        })?;
        if record.process_group == Some(process_group) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(target_os = "linux")]
fn write_fixture_executable(path: &Path, contents: &str) {
    install_executable(path, contents);
}

#[cfg(target_os = "linux")]
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[test]
fn the_seed_sweep_plans_five_seeds_by_two_algorithms_onto_the_gpu_hosts() {
    let plan = plan("seed-sweep.toml", &[]);
    let jobs = plan["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 10, "five seeds by two supported algorithms");
    // The cartesian product, not ten copies of one point: every job differs
    // from every other, which is the property a hand-edited sweep loses first.
    let mut points: Vec<String> = jobs.iter().map(|j| j["axes"].to_string()).collect();
    points.sort();
    points.dedup();
    assert_eq!(points.len(), 10);
    // Each planned job consumes one configured slot.
    assert!(jobs.iter().all(|j| j["slots"] == 1));
    assert_eq!(
        candidates(&plan),
        [
            "edge", "queue1", "queue2", "queue3", "queue4", "queue5", "queue6", "queue7", "queue8",
            "queue9", "queue10"
        ]
    );
    assert_eq!(plan["sync_before"], serde_json::json!(["upload-workspace"]));
    assert_eq!(plan["sync_after"], serde_json::json!(["pull-logs"]));
    assert_eq!(plan["unknown_sync_profiles"], serde_json::json!([]));

    let command = jobs
        .iter()
        .find(|job| job["axes"]["seed"] == "0" && job["axes"]["algo"] == "ppo")
        .expect("seed 0 ppo point");
    for job in jobs {
        let seed = job["axes"]["seed"].as_str().unwrap();
        let algo = job["axes"]["algo"].as_str().unwrap();
        assert!(matches!(algo, "ppo" | "sac"));
        assert_eq!(
            job["command"],
            serde_json::json!([
                "scripts/with_exclusive_locks.sh",
                "--",
                "./train",
                "run",
                "--config",
                format!("configs/{algo}-s{seed}.toml"),
            ]),
            "each point needs its pre-generated producer config"
        );
    }
    assert_eq!(
        command["command"],
        serde_json::json!([
            "scripts/with_exclusive_locks.sh",
            "--",
            "./train",
            "run",
            "--config",
            "configs/ppo-s0.toml"
        ])
    );
    assert!(
        command.get("cwd").is_none(),
        "cwd is private projection data"
    );
    assert!(
        command.get("env").is_none(),
        "env is private projection data"
    );
}

#[test]
fn copy_mkpath_and_named_profile_plans_expose_the_effective_boolean() {
    let source = fixture_dir("transfer-source");
    fs::write(&source, "payload").unwrap();
    let one_off = transfer_plan(
        &["--json", "copy", "--plan", "--mkpath"],
        &[
            "edge".to_owned(),
            source.to_string_lossy().into_owned(),
            "~/nested/destination".to_owned(),
        ],
    );
    assert!(one_off["mkpath"].as_bool().is_some_and(|value| value));
    assert!(
        one_off["transfers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|transfer| transfer["mkpath"].as_bool().is_some_and(|value| value))
    );

    let named = transfer_plan(&["--json", "sync", "push-code", "--plan"], &[]);
    assert!(named["mkpath"].as_bool().is_some_and(|value| value));

    let private = transfer_plan(&["--json", "sync", "plan-private", "--plan"], &[]);
    let private_transfer = &private["transfers"][0];
    assert_eq!(private_transfer["argv_redacted"], serde_json::json!(true));
    assert!(
        !private_transfer["argv"]
            .to_string()
            .contains("PRIVATE_OPTION_VALUE")
    );

    let mkpath = transfer_plan(&["--json", "sync", "plan-mkpath", "--plan"], &[]);
    assert!(
        !mkpath["transfers"][0]["argv"]
            .to_string()
            .contains("--rsync-path")
    );

    let fetch = transfer_plan(
        &["--json", "fetch", "--plan"],
        &[
            "edge".to_owned(),
            "~/remote/payload".to_owned(),
            "./local".to_owned(),
        ],
    );
    assert!(!fetch["mkpath"].as_bool().unwrap_or(true));
    let _ = fs::remove_file(source);
}

/// Admission under a Queue recipe's own policy, against fixture telemetry for
/// every prepared host: 2 TiB free and nobody else logged in, except `queue5`
/// another account's session idle ten hours. Returns the admitted host names
/// and each exclusion as `(host, reason)`.
fn admitted_by_fixture_policy(prepared: &Prepared) -> (Vec<String>, Vec<(String, String)>) {
    use spacedeck::telemetry::{DiskPathSample, HostSample, SessionIdle, SessionSample};
    const GIB_IN_KIB: u64 = 1024 * 1024;
    let paths = prepared.manifest.placement_disk_paths();
    let candidates: Vec<_> = prepared
        .hosts
        .iter()
        .map(|host| {
            let available_kb = GIB_IN_KIB * if host.name == "queue5" { 171 } else { 2048 };
            let sessions = if host.name == "queue8" {
                vec![SessionSample {
                    user: "another-user".to_owned(),
                    line: "pts/0".to_owned(),
                    idle: SessionIdle::Minutes(600),
                }]
            } else {
                Vec::new()
            };
            spacedeck::schedule::Candidate {
                host,
                free: 1,
                sample: Some(HostSample {
                    host: host.name.clone(),
                    reachable: true,
                    disk_paths: paths
                        .iter()
                        .map(|path| DiskPathSample {
                            path: path.clone(),
                            total_kb: 3700 * GIB_IN_KIB,
                            available_kb,
                        })
                        .collect(),
                    probe_user: Some("fixture-user".to_owned()),
                    sessions,
                    ..HostSample::default()
                }),
            }
        })
        .collect();
    let AdmissionResult { admitted, excluded } =
        schedule::admit(&candidates, &prepared.manifest.manifest.policy(), |_| None);
    (
        admitted.iter().map(|c| c.host.name.clone()).collect(),
        excluded.into_iter().map(|e| (e.host, e.reason)).collect(),
    )
}

/// The exclusions [`admitted_by_fixture_policy`] must report for a Queue recipe
/// with a 200G floor and zero idle hours: the floor, not a name, keeps the
/// full Queue out, and any other account's session keeps its host out.
fn assert_full_and_occupied_queues_excluded(admitted: &[String], excluded: &[(String, String)]) {
    assert_eq!(
        admitted,
        [
            "queue1", "queue3", "queue4", "queue6", "queue7", "queue9", "queue10"
        ]
    );
    let hosts: Vec<&str> = excluded.iter().map(|(host, _)| host.as_str()).collect();
    assert_eq!(hosts, ["queue5", "queue8"]);
    assert!(excluded[0].1.contains("below"), "{excluded:?}");
    assert!(
        excluded[1].1.starts_with("session another-user"),
        "{excluded:?}"
    );
}

#[test]
fn the_cross_arch_lane_plans_one_job_per_repository_and_only_onto_arm64() {
    let text = fs::read_to_string(manifest("cross-arch-lane.toml")).unwrap();
    let (config, inventory) = Inventory::from_toml(CONFIG).unwrap();
    let prepared = prepare_matrix(&text, None, &inventory, &config.limits).unwrap();
    let meta = &prepared.manifest.manifest;
    assert_eq!(prepared.planned.len(), 5);
    // Vector has its own lane (`locked-arch-lane.toml`); tui asked to join.
    let mut repos: Vec<&str> = prepared
        .planned
        .iter()
        .map(|job| job.axes["repo"].as_str())
        .collect();
    repos.sort_unstable();
    assert_eq!(repos, ["cockpit", "core", "server", "spacedeck", "tui"]);
    // The whole point of the lane: the x86_64 workstation is the emptiest host
    // on this fleet and is still not a candidate, because its answer would be a
    // different architecture's answer. Every Queue but the CI node is one,
    // the Queue short of disk included.
    assert_eq!(meta.on, "%queue!%ci");
    let names: Vec<&str> = prepared.hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "queue1", "queue3", "queue4", "queue5", "queue6", "queue7", "queue8", "queue9",
            "queue10"
        ]
    );
    // Every job still requires the tag, so a `--on` that widens the set past
    // the Queues cannot place one on the workstation either.
    assert!(
        prepared
            .planned
            .iter()
            .all(|job| job.require == ["aarch64"])
    );
    assert_eq!(meta.sync_before, ["push-code"]);

    // The compute policy's Queue gates are enabled; the night window is not,
    // because interactive runs need none.
    assert_eq!(meta.min_disk_avail.as_deref(), Some("200G"));
    assert_eq!(meta.unattended.as_ref().map(|u| u.idle_hours), Some(0));
    assert_eq!(meta.prefer, Some(Prefer::MostDisk));
    assert!(meta.window.is_none());
    let (admitted, excluded) = admitted_by_fixture_policy(&prepared);
    assert_full_and_occupied_queues_excluded(&admitted, &excluded);
}

#[test]
fn the_release_gate_plans_both_suites_between_a_push_and_a_pull() {
    let plan = plan_against(release_gate_config_path(), "release-gate.toml", &[]);
    let jobs = plan["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    assert_eq!(plan["sync_before"], serde_json::json!(["push-code"]));
    assert_eq!(plan["sync_after"], serde_json::json!(["pull-logs"]));
    // A gate that names a profile this configuration does not define would stop
    // to say.
    assert_eq!(plan["unknown_sync_profiles"], serde_json::json!([]));
    // Both suites stay, and the qualification host is the only candidate:
    let suites: Vec<&str> = jobs
        .iter()
        .map(|job| job["axes"]["suite"].as_str().unwrap())
        .collect();
    assert_eq!(suites, ["smoke", "integration"]);
    assert_eq!(candidates(&plan), ["qualification"]);
    assert!(
        jobs.iter()
            .all(|job| job["require"] == serde_json::json!(["gpu", "release-gate"]))
    );
}

#[test]
fn the_release_gate_places_both_suites_on_the_qualification_host_and_none_on_edge() {
    // Even when `--on` widens the set to the GPU workstation, the requirement
    // keeps every suite off it: placement runs each job through `choose` with
    // free slots everywhere, as a drain round would see them.
    let (config, inventory) = Inventory::from_toml(&release_gate_config_text()).unwrap();
    let text = fs::read_to_string(manifest("release-gate.toml")).unwrap();
    let prepared = prepare_matrix(
        &text,
        Some("edge,qualification"),
        &inventory,
        &config.limits,
    )
    .unwrap();
    assert_eq!(prepared.planned.len(), 2);
    let hosts: Vec<&str> = prepared.hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(hosts, ["edge", "qualification"]);
    let pool: Vec<Candidate<'_>> = prepared
        .hosts
        .iter()
        .map(|host| spacedeck::schedule::Candidate {
            host,
            free: 2,
            sample: None,
        })
        .collect();
    let mut cursor = 0;
    for job in &prepared.planned {
        let chosen = schedule::choose(job, &pool, &mut cursor, None)
            .unwrap_or_else(|| panic!("suite {:?} placed nowhere", job.axes));
        assert_eq!(chosen.name, "qualification", "suite {:?}", job.axes);
        assert_eq!(
            schedule::no_room(job, &pool[0]).as_deref(),
            Some("lacks required tag \"release-gate\"")
        );
    }

    // whichever GPU it has.
    let refused = plan_output(config_path(), "release-gate.toml", &[]);
    assert_eq!(refused.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(body["code"], "matched_nothing");
    assert_eq!(
        body["error"],
        "%release-gate matched no hosts in the inventory"
    );
}

#[test]
fn the_backup_matrix_plans_three_trees_onto_hosts_with_no_gpu_in_sight() {
    let plan = plan("backup-matrix.toml", &[]);
    let jobs = plan["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 3);
    assert!(jobs.iter().all(|j| j["slots"] == 1));
    assert_eq!(candidates(&plan), ["archive1", "archive2", "archive3"]);
    assert!(jobs.iter().all(|j| j["require"] == serde_json::json!([])));
}

/// Expands a matrix manifest through the same preparation seam `submit`
/// uses, against `inventory` and with an optional `--on`, without a
/// transport.
fn prepare_matrix(
    text: &str,
    on: Option<&str>,
    inventory: &Inventory,
    limits: &Limits,
) -> Result<Prepared, String> {
    let prepared = schedule::prepare_submission(text, on, None, limits, &|expression| {
        hostset::resolve_hosts(
            expression,
            inventory,
            Allowlist::Enforced,
            limits,
            Usage::Exec,
        )
        .map_err(|error| error.to_string())
    })
    .map_err(|error| error.to_string())?;
    match prepared {
        PreparedSubmission::Matrix(prepared) => Ok(prepared),
        PreparedSubmission::Gang(_) => Err("expected a matrix".to_owned()),
    }
}

#[test]
fn the_vector_lane_runs_locked_workspace_tests_from_the_fleet_slot_under_the_night_policy() {
    // locks, from the S1 slot that holds the pinned siblings beside it.
    let text = fs::read_to_string(manifest("locked-arch-lane.toml")).unwrap();
    let parsed = Manifest::from_toml(&text).unwrap();
    let meta = &parsed.manifest;
    assert_eq!(meta.require, ["aarch64"]);
    assert_eq!(meta.sync_before, ["upload-workspace"]);
    assert_eq!(meta.sync_after, ["download-results"]);
    // The night policy is enabled, not left as a comment.
    let window = meta.window.as_ref().expect("the lane sets a window");
    assert_eq!(
        (
            window.tz.as_str(),
            window.open.as_str(),
            window.close.as_str()
        ),
        ("Europe/Paris", "22:00", "06:00")
    );
    assert_eq!(meta.min_disk_avail.as_deref(), Some("200G"));
    // Zero idle hours: any other account's session keeps a Queue out.
    assert_eq!(meta.unattended.as_ref().map(|u| u.idle_hours), Some(0));
    assert_eq!(meta.prefer, Some(Prefer::MostDisk));
    assert!(meta.policy().is_active());

    // Every Queue but queue2 (Vector's CI node, tagged `ci`) is a candidate;
    // queue5 (short of disk) too, until the floor judges it at placement.
    assert_eq!(meta.on, "%queue!%ci");
    let (config, inventory) = Inventory::from_toml(CONFIG).unwrap();
    let prepared = prepare_matrix(&text, None, &inventory, &config.limits).unwrap();
    let names: Vec<&str> = prepared.hosts.iter().map(|h| h.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "queue1", "queue3", "queue4", "queue5", "queue6", "queue7", "queue8", "queue9",
            "queue10"
        ]
    );
    assert_eq!(prepared.planned.len(), 1);
    assert_eq!(prepared.planned[0].slots, 1);
    let (admitted, excluded) = admitted_by_fixture_policy(&prepared);
    assert_full_and_occupied_queues_excluded(&admitted, &excluded);

    let rendered = prepared.planned[0]
        .render(&parsed, "sd-01TESTJOB", "queue7")
        .unwrap();
    assert_eq!(rendered.cwd.as_deref(), Some("~/src/example-project"));
    assert_eq!(rendered.tag.as_deref(), Some("arm64-workspace-tests"));
    let RenderedCommand::Argv(argv) = &rendered.command else {
        panic!("the lane runs an argv command, not {:?}", rendered.command);
    };
    // No `--wait`: Vector's rule 5 takes both locks with `flock -n`, so a busy
    // lock ends the job at once (exit 75) with nothing run.
    assert_eq!(
        *argv,
        [
            "scripts/with_exclusive_locks.sh",
            "--",
            "cargo",
            "test",
            "--locked",
            "--workspace"
        ]
    );
    assert!(!argv.iter().any(|arg| arg == "--all-features"));
}

#[test]
fn every_documented_manifest_parses_and_expands() {
    // Matrices retain CLI preview coverage. Gang planning and admission use
    // only the core's pure APIs and declared fixture occupancy; the documented
    // `.example` addresses are never contacted.
    let (config, inventory) = Inventory::from_toml(CONFIG).unwrap();
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/manifests");
    let mut checked = 0;
    for entry in fs::read_dir(docs).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "toml") {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        let parsed = Manifest::from_toml(&text)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        match parsed.manifest.kind {
            // so a manifest with one expands through the pure preparation
            ManifestKind::Matrix if parsed.manifest.policy().is_active() => {
                let prepared = prepare_matrix(
                    &text,
                    Some("edge,queue[1-4],archive[1-3]"),
                    &inventory,
                    &config.limits,
                )
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
                assert!(
                    !prepared.planned.is_empty(),
                    "{}: expanded to no jobs",
                    path.display()
                );
            }
            ManifestKind::Matrix => {
                let name = path.file_name().unwrap().to_str().unwrap();
                let body = plan(name, &["--on", "edge,queue[1-4],archive[1-3]"]);
                let jobs = body["jobs"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{}: no matrix jobs in {body}", path.display()));
                assert!(!jobs.is_empty(), "{}: expanded to no jobs", path.display());
            }
            ManifestKind::Gang => {
                let prepared = schedule::prepare_submission(
                    &text,
                    None,
                    None,
                    &config.limits,
                    &|expression| {
                        hostset::resolve_hosts(
                            expression,
                            &inventory,
                            Allowlist::Enforced,
                            &config.limits,
                            Usage::Exec,
                        )
                        .map_err(|error| error.to_string())
                    },
                )
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
                let PreparedSubmission::Gang(prepared) = prepared else {
                    panic!("{}: expected a gang", path.display());
                };
                let previews = prepared
                    .plan
                    .command_previews()
                    .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
                assert_eq!(previews.len(), prepared.plan.workers as usize);
                assert_eq!(previews.first().and_then(|preview| preview.rank), Some(0));

                // The fixture declares every candidate idle. Admission is
                // still rank-aware: it honors each resolved rank host set,
                // tag requirement and slot count without asking any target.
                let candidates: Vec<_> = prepared
                    .hosts
                    .iter()
                    .map(|host| (host.clone(), host.slots))
                    .collect();
                let admission = prepared
                    .plan
                    .admit(&candidates, &|expression, host| {
                        prepared
                            .host_sets
                            .get(expression)
                            .is_some_and(|hosts| hosts.contains(&host.name))
                    })
                    .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
                assert_eq!(admission.world_size, prepared.plan.workers);
                assert_eq!(admission.assignments.len(), prepared.plan.workers as usize);
                let placed: BTreeSet<_> = admission
                    .assignments
                    .iter()
                    .map(|assignment| assignment.host.as_str())
                    .collect();
                assert_eq!(placed.len(), admission.assignments.len());
                if prepared.manifest.manifest.name == "distributed-service" {
                    assert_queue_inference_recipe(&prepared, &previews, &admission);
                }
            }
        }
        checked += 1;
    }
    assert!(checked >= 6, "only {checked} manifests found");
}

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
#[test]
fn policy_plan_reads_private_local_hosts_and_reports_exclusions() {
    let (dir, base) = private_cli_command("placement-policy");
    let config = dir.join("policy-config.toml");
    let source = dir.join("policy.toml");
    let target_state = dir.join("target-state");
    fs::create_dir(&target_state).unwrap();
    fs::write(
        &config,
        format!(
            "[hosts.fixture]\nlocal = true\nslots = 2\nstate_root = {:?}\n",
            target_state.to_str().unwrap()
        ),
    )
    .unwrap();
    for (floor, rejected) in [("18446744073709551615", true), ("0", false)] {
        fs::write(&source, format!("[manifest]\nname = 'policy-plan'\non = 'fixture'\nmin_disk_avail = '{floor}'\nprefer = 'most-disk'\nwindow = {{ tz = 'Europe/Paris', open = '22:00', close = '06:00' }}\n[job]\ncommand = ['true']\n")).unwrap();
        let mut command = Command::new(base.get_program());
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .envs(
                base.get_envs()
                    .filter_map(|(key, value)| value.map(|value| (key, value))),
            )
            .env("SPACEDECK_CONFIG", &config)
            .args(["--json", "submit", "--plan"])
            .arg(&source);
        let output = command.output().unwrap();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(body["min_disk_avail"], floor);
        assert_eq!(body["prefer"], "most-disk");
        assert_eq!(body["window"]["tz"], "Europe/Paris");
        assert!(body["window"]["is_open"].is_boolean());
        if rejected {
            assert_eq!(body["excluded"][0]["host"], "fixture");
            assert!(
                body["excluded"][0]["reason"]
                    .as_str()
                    .unwrap()
                    .contains("below"),
                "{body}"
            );
            assert_eq!(body["ranked_candidates"][0]["hosts"], serde_json::json!([]));
        } else {
            assert_eq!(body["excluded"], serde_json::json!([]));
            assert_eq!(
                body["ranked_candidates"][0]["hosts"],
                serde_json::json!(["fixture"])
            );
        }
    }
    assert!(!contains_job_record(&target_state));
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(target_os = "linux")]
fn contains_job_record(path: &Path) -> bool {
    fs::read_dir(path).unwrap().any(|entry| {
        let entry = entry.unwrap();
        entry.file_name() == "meta.json"
            || (entry.file_type().unwrap().is_dir() && contains_job_record(&entry.path()))
    })
}

/// as it is and does not claim to have redacted anything.
#[test]
fn a_copy_plan_without_private_arguments_is_not_marked_redacted() {
    let source = fixture_dir("unredacted-source");
    fs::write(&source, "payload").unwrap();
    let plan = transfer_plan(
        &["--json", "copy", "--plan"],
        &[
            "edge".to_owned(),
            source.to_string_lossy().into_owned(),
            "~/destination".to_owned(),
        ],
    );
    fs::remove_file(&source).unwrap();
    let transfer = &plan["transfers"][0];
    assert_eq!(transfer["host"], "edge", "{plan}");
    assert!(transfer.get("argv_redacted").is_none(), "{plan}");
    assert!(
        transfer["argv"]
            .to_string()
            .contains(&*source.to_string_lossy()),
        "{plan}"
    );
}
