//! Native TUI success paths through the production local-host transport.
//!
//! The test runs in a child with a cleared, private account-shaped environment.
//! The inventory has one explicit `local = true` host, so every operation below
//! exercises `HostTransport` and the same target state roots used in production.

#![cfg(all(feature = "native", target_os = "linux"))]
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::unwrap_used
)]

use std::fmt::Debug;
use std::fs::{File, FileTimes};
use std::future::Future;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::FutureExt as _;
use spacedeck::HostTransport;
use spacedeck::Inventory;
use spacedeck::job::{JobId, JobStatus, StateRoot};
use spacedeck::ledger::Ledger;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck_tui::NativeOps;
use spacedeck_tui::ops::{
    CancelRequest, FleetOps, Gated, JobRow, ResumeAnswer, ResumeRequest, RunAnswer, SubmitAnswer,
    SubmitRequest, SyncRequest, WatchControlId, WatchControlRequest, WatchKind, WatchSpec,
    WatchStartAnswer, WatchStartRequest,
};

const OP_TIMEOUT: Duration = Duration::from_secs(30);
const EXERCISE_TIMEOUT: Duration = Duration::from_secs(180);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(120);
const CHILD_TIMEOUT: Duration = Duration::from_secs(300);

struct Sentinel {
    path: PathBuf,
    present: bool,
    bytes: Vec<u8>,
}

struct Fixture {
    root: PathBuf,
    home: PathBuf,
    state: PathBuf,
    tmp: PathBuf,
    target_state: PathBuf,
    machine_id: String,
    config: PathBuf,
    tmux_socket: PathBuf,
    ssh_calls: PathBuf,
    gpu_calls: PathBuf,
    user: String,
    cleanup_verified: bool,
}

struct PruneRetentionFixture {
    marker: PathBuf,
    marker_bytes: Vec<u8>,
    marker_modified: SystemTime,
    ended: PathBuf,
    ended_modified: SystemTime,
    aged_ended_modified: Option<SystemTime>,
    armed: bool,
}

impl PruneRetentionFixture {
    fn corrupt_and_age(job_dir: &Path, expected_run_id: &str) -> Self {
        let marker = job_dir.join("run_identity");
        let ended = job_dir.join("ended");
        let marker_bytes = std::fs::read(&marker).expect("read owned job run identity");
        assert_eq!(
            marker_bytes.as_slice(),
            format!("v2:{expected_run_id}\n").as_bytes(),
            "completed job does not have its expected coordinated run marker"
        );
        let marker_modified = std::fs::metadata(&marker)
            .expect("owned job run identity metadata")
            .modified()
            .expect("owned job run identity modification time");
        let ended_modified = std::fs::metadata(&ended)
            .expect("owned ended marker metadata")
            .modified()
            .expect("owned ended marker modification time");
        let mut fixture = Self {
            marker,
            marker_bytes,
            marker_modified,
            ended,
            ended_modified,
            aged_ended_modified: None,
            armed: true,
        };

        std::fs::write(&fixture.marker, b"unknown\n").expect("corrupt owned run identity");
        let old = SystemTime::now() - Duration::from_secs(8 * 24 * 60 * 60);
        File::open(&fixture.ended)
            .expect("open owned ended marker")
            .set_times(FileTimes::new().set_modified(old))
            .expect("age owned ended marker");
        fixture.aged_ended_modified = Some(
            std::fs::metadata(&fixture.ended)
                .expect("aged ended marker metadata")
                .modified()
                .expect("aged ended marker modification time"),
        );
        fixture
    }

    fn restore(&mut self) {
        self.restore_inner()
            .expect("restore owned retention fixture");
        self.armed = false;
    }

    fn restore_inner(&self) -> std::io::Result<()> {
        std::fs::write(&self.marker, &self.marker_bytes)?;
        File::open(&self.marker)?.set_times(FileTimes::new().set_modified(self.marker_modified))?;
        File::open(&self.ended)?.set_times(FileTimes::new().set_modified(self.ended_modified))?;
        Ok(())
    }
}

impl Drop for PruneRetentionFixture {
    fn drop(&mut self) {
        if self.armed
            && let Err(error) = self.restore_inner()
        {
            eprintln!("failed to restore owned retention fixture: {error}");
        }
    }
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
                "native local fixture requires unavailable tool {path}"
            );
        }

        let root = std::env::temp_dir().join(format!("n-{:x}", std::process::id()));
        std::fs::create_dir(&root).expect("create fixture root");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict fixture root");

        // HostTransport reads the private child account's HOME. Use that same
        // directory for tilde expansion and foreground session assertions.
        let home = PathBuf::from(std::env::var_os("HOME").expect("private child HOME"));
        let state =
            PathBuf::from(std::env::var_os("XDG_STATE_HOME").expect("private child state root"));
        let tmp = PathBuf::from(std::env::var_os("TMPDIR").expect("private child TMPDIR"));
        let target_state = root.join("target-state");
        let bin = root.join("bin");
        let source = root.join("source");
        for directory in [&home, &state, &tmp, &target_state, &bin, &source] {
            std::fs::create_dir_all(directory).expect("create fixture directory");
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                .expect("restrict fixture directory");
        }

        let tmux_socket = root.join("tmux.sock");
        let ssh_calls = root.join("ssh.calls");
        let gpu_calls = root.join("gpu.calls");
        let config = root.join("config.toml");
        let user = std::env::var("USER").unwrap_or_else(|_| "spacedeck-fixture".to_owned());
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("local fixture needs /etc/machine-id")
            .trim()
            .to_owned();
        assert!(!machine_id.is_empty(), "local fixture needs machine id");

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
        write_executable(
            &bin.join("nvidia-smi"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\ncase \"$1\" in\n  -L) printf 'GPU 0: Fake NVIDIA (UUID: GPU-fake)\\n' ;;\n  --query-gpu*) printf '0, Fake NVIDIA, 24564, 123, 9, 42, GPU-fake\\n' ;;\n  --query-compute-apps*) exit 0 ;;\n  -q|--help-query-gpu) printf 'Fake NVIDIA\\n' ;;\nesac\n",
                shell_quote(&gpu_calls)
            ),
        );
        write_executable(&bin.join("rocm-smi"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("xpu-smi"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("zellij"), "#!/bin/sh\nexit 127\n");

        std::fs::write(source.join("payload.txt"), b"native-sync-payload\n")
            .expect("write sync source");
        let path = format!("{}:/usr/bin:/bin", bin.display());
        let sync_root = target_state.join("sync-root");
        let config_text = format!(
            r#"[defaults]
max_concurrent = 1
connect_timeout = "1s"
handshake_timeout = "1s"
command_timeout = "10s"
sampler_ttl = "1s"
telemetry_timeout = "2s"
ring_samples = 4
job_retention_days = 7

[limits]
max_hosts_per_op = 4
max_jobs_per_manifest = 16
max_running_per_manifest = 2
autoconfirm_max_hosts = 4
max_watch_operations = 4

[usage]
enabled = true

[hosts.target]
local = true
gpus = 1
slots = 1
path = {path}
state_root = {target_state}

[token_authority]
locator = "target"
machine_id = {machine_id}
namespace = "tui-local-success"

[sync.push-local]
direction = "push"
sources = [{source}]
to = "target:{sync_root}/pushed/"
mkpath = true

[sync.pull-local]
direction = "pull"
from = "target:{sync_root}/pushed/"
into = "~/pulled/{{host}}/"
"#,
            path = toml_string(&path),
            target_state = toml_string(&target_state.display().to_string()),
            machine_id = toml_string(&machine_id),
            source = toml_string(&format!("{}/", source.display())),
            sync_root = sync_root.display(),
        );
        std::fs::write(&config, config_text).expect("write fixture config");

        Self {
            cleanup_verified: false,
            root,
            home,
            state,
            tmp,
            target_state,
            machine_id,
            config,
            tmux_socket,
            ssh_calls,
            gpu_calls,
            user,
        }
    }

    fn ops(&self) -> NativeOps {
        let text = std::fs::read_to_string(&self.config).expect("read fixture config");
        let (config, inventory) = Inventory::from_toml(&text).expect("parse fixture inventory");
        let ssh = SshTransport::new(SshConfigFile::default(), self.user.clone());
        let transport = HostTransport::from_ssh(ssh);
        NativeOps::new_with_ledger(
            config,
            inventory,
            transport,
            Some(Ledger::at(self.ledger_path())),
        )
        .expect("construct native operations")
    }

    fn audit_path(&self) -> PathBuf {
        self.state.join("spacedeck/audit.jsonl")
    }

    fn usage_path(&self) -> PathBuf {
        self.state.join("spacedeck/usage.tsv")
    }

    fn ledger_path(&self) -> PathBuf {
        self.state.join("spacedeck/ledger.jsonl")
    }

    fn plans_path(&self) -> PathBuf {
        self.state.join("spacedeck/plans")
    }

    fn telemetry_path(&self) -> PathBuf {
        self.state.join("spacedeck/telemetry")
    }

    fn target_state_path(&self) -> PathBuf {
        self.target_state.clone()
    }

    fn create_tmux_session(&self) {
        let output = Command::new("/usr/bin/tmux")
            .env_clear()
            .env("HOME", &self.home)
            .env("TMPDIR", &self.tmp)
            .args([
                "-S",
                self.tmux_socket.to_str().expect("tmux socket utf8"),
                "new-session",
                "-d",
                "-s",
                "native-session",
                "/bin/sh",
                "-c",
                "printf 'native-tmux-pane\\n'; sleep 30",
            ])
            .output()
            .expect("create private tmux session");
        assert_eq!(
            output.status.code(),
            Some(0),
            "tmux failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn stop_tmux(&self) {
        let _ = Command::new("/usr/bin/tmux")
            .env_clear()
            .env("HOME", &self.home)
            .env("TMPDIR", &self.tmp)
            .args([
                "-S",
                self.tmux_socket.to_str().unwrap_or_default(),
                "kill-server",
            ])
            .output();
    }

    fn assert_stores(&self) {
        for path in [self.audit_path(), self.usage_path(), self.ledger_path()] {
            assert!(path.is_file(), "missing private store {}", path.display());
            assert!(
                std::fs::metadata(&path).expect("store metadata").len() > 0,
                "empty private store {}",
                path.display()
            );
        }
        assert!(self.plans_path().is_dir(), "missing private plans store");
        assert!(
            self.telemetry_path().is_dir(),
            "missing private telemetry ring"
        );
        assert!(
            std::fs::read_dir(self.telemetry_path())
                .expect("read telemetry ring")
                .next()
                .is_some(),
            "fleet did not write a telemetry sample"
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop_tmux();
        if self.cleanup_verified {
            let _ = std::fs::remove_dir_all(&self.root);
        } else {
            eprintln!(
                "cleanup unverified; retaining fixture root {}",
                self.root.display()
            );
        }
    }
}

async fn bounded<F, T>(label: &str, future: F) -> T
where
    F: Future<Output = T>,
{
    tokio::time::timeout(OP_TIMEOUT, future)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out after {OP_TIMEOUT:?}"))
}

async fn cleanup_request<F, T, E>(label: &str, deadline: Instant, future: F) -> Result<T, String>
where
    F: Future<Output = Result<T, E>>,
    E: Debug,
{
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(format!("{label}: cleanup deadline reached"));
    }
    match tokio::time::timeout(remaining.min(OP_TIMEOUT), future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(format!("{label} failed: {error:?}")),
        Err(error) => Err(format!("{label} timed out: {error}")),
    }
}

fn assert_canonical_run_id(run_id: &str) {
    assert_eq!(run_id.len(), 64, "run ID is not 64 characters: {run_id:?}");
    assert!(
        run_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "run ID is not lowercase hexadecimal: {run_id:?}"
    );
}

async fn cancel_job(ops: &NativeOps, job: &str) {
    let result = bounded("cancel", ops.cancel(&CancelRequest::new(job)))
        .await
        .expect("cancel request");
    let Gated::Completed(cancelled) = result else {
        panic!("cancel unexpectedly returned a plan: {result:?}");
    };
    assert!(cancelled.ok, "cancel failed: {cancelled:?}");
    assert_eq!(cancelled.summary.not_stopped, 0, "cancel left live work");
    assert!(
        cancelled.cancelled.iter().any(|row| row.job_id == job),
        "cancel omitted {job}: {cancelled:?}"
    );
}

async fn assert_retention_warning(
    ops: &NativeOps,
    fixture: &Fixture,
    completed_job: &str,
    completed_run_id: &str,
    active_job: &str,
) {
    let job_id = JobId::parse(completed_job).expect("completed job ID");
    let state_root = StateRoot::under(
        &fixture.target_state_path().to_string_lossy(),
        &fixture.machine_id,
    );
    let completed_job_dir = PathBuf::from(state_root.job_dir(&job_id));
    let mut retention_fixture =
        PruneRetentionFixture::corrupt_and_age(&completed_job_dir, completed_run_id);
    let diagnostic_listing = bounded(
        "jobs with retention warning",
        ops.jobs_with_diagnostics(false),
    )
    .await
    .expect("read jobs despite retention warning");
    assert_eq!(
        std::fs::read(&retention_fixture.marker).expect("corrupted run identity remains"),
        b"unknown\n",
        "retention sweep changed the unknown run identity"
    );
    assert!(
        retention_fixture.ended.is_file(),
        "retention sweep deleted the aged ended marker"
    );
    assert_eq!(
        std::fs::metadata(&retention_fixture.ended)
            .expect("aged ended marker remains")
            .modified()
            .expect("aged ended marker modification time remains"),
        retention_fixture
            .aged_ended_modified
            .expect("recorded aged ended marker modification time"),
        "retention sweep changed the aged ended marker"
    );
    retention_fixture.restore();
    assert_eq!(
        std::fs::read(&retention_fixture.marker).expect("restored run identity"),
        retention_fixture.marker_bytes,
        "run identity bytes were not restored"
    );
    assert_eq!(
        std::fs::metadata(&retention_fixture.marker)
            .expect("restored run identity metadata")
            .modified()
            .expect("restored run identity modification time"),
        retention_fixture.marker_modified,
        "run identity modification time was not restored"
    );
    assert_eq!(
        std::fs::metadata(&retention_fixture.ended)
            .expect("restored ended marker metadata")
            .modified()
            .expect("restored ended marker modification time"),
        retention_fixture.ended_modified,
        "ended marker modification time was not restored"
    );
    assert_eq!(
        diagnostic_listing.retention_warnings.as_slice(),
        &["target".to_owned()]
    );
    assert_eq!(diagnostic_listing.listing.unreachable, 0);
    assert!(completed_job_dir.is_dir(), "aged job record was deleted");
    let active_row = diagnostic_listing
        .listing
        .rows
        .iter()
        .find(|row| row.id == active_job)
        .expect("active queue job remains readable");
    assert!(
        !active_row.status.is_terminal(),
        "active queue status was lost: {active_row:?}"
    );
    assert_eq!(active_row.liveness_error, None, "{active_row:?}");
}

async fn cleanup(ops: &NativeOps, watch: &mut Option<WatchControlRequest>) -> Result<(), String> {
    let deadline = Instant::now() + CLEANUP_TIMEOUT;
    let mut failures = Vec::new();
    if let Some(control) = watch.take() {
        match cleanup_request("watch stop", deadline, ops.watch_stop(&control)).await {
            Ok(stopped) if stopped.detached || stopped.lifecycle.is_terminal() => {}
            Ok(stopped) => failures.push(format!("watch did not stop: {stopped:?}")),
            Err(error) => failures.push(error),
        }
    }

    let mut terminal = false;
    for _ in 0..20 {
        match cleanup_request("jobs", deadline, ops.jobs(false)).await {
            Ok(listing) => {
                let live: Vec<JobRow> = listing
                    .rows
                    .into_iter()
                    .filter(|row| !row.status.is_terminal())
                    .collect();
                if listing.unreachable == 0 && live.is_empty() {
                    terminal = true;
                    break;
                }
                for row in &live {
                    match cleanup_request(
                        &format!("cancel {}", row.id),
                        deadline,
                        ops.cancel(&CancelRequest::new(&row.id)),
                    )
                    .await
                    {
                        Ok(Gated::Completed(cancelled)) if cancelled.ok => {}
                        Ok(answer) => failures.push(format!("cancel {}: {answer:?}", row.id)),
                        Err(error) => failures.push(error),
                    }
                }
            }
            Err(error) => failures.push(error),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if !terminal {
        failures.push("cleanup could not establish terminal local jobs".to_owned());
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

#[allow(clippy::too_many_lines)]
async fn exercise(ops: &NativeOps, fixture: &Fixture, watch: &mut Option<WatchControlRequest>) {
    ops.note("fleet");
    let fleet = bounded("fleet", ops.fleet()).await.expect("fleet");
    let sample = fleet
        .iter()
        .find(|sample| sample.host == "target")
        .expect("target fleet row");
    assert!(sample.reachable, "target is unreachable: {sample:?}");
    assert_eq!(sample.gpus.len(), 1, "fake NVIDIA GPU missing: {sample:?}");
    assert_eq!(sample.gpus[0].name, "Fake NVIDIA", "GPU probe mismatch");
    assert!(
        !bounded("trends", ops.trends())
            .await
            .expect("trends")
            .is_empty()
    );

    let ping = bounded("ping", ops.ping("target")).await.expect("ping");
    assert!(
        ping.contains("target") && ping.contains("answered"),
        "{ping}"
    );
    let free = bounded("free slots", ops.free_slots())
        .await
        .expect("free slots");
    assert_eq!(free.get("target").map(|row| row.free), Some(1), "{free:?}");
    assert!(
        !bounded("host detail", ops.host_detail("target"))
            .await
            .expect("host detail")
            .is_empty()
    );
    let checks = bounded("doctor", ops.checks()).await.expect("doctor");
    assert!(
        checks
            .iter()
            .any(|check| check.name == "state" && check.verdict == "ok"),
        "doctor did not report a healthy config: {checks:?}"
    );
    assert_eq!(ops.config_hosts().len(), 1);
    assert!(ops.config_sets().is_empty());
    assert!(
        ops.sync_profiles()
            .iter()
            .any(|row| row.name == "push-local")
    );
    ops.note("run");

    let command = ["printf".to_owned(), "native-run-ok".to_owned()];
    let RunAnswer::Rows(rows) = bounded("run", ops.run("target", &command, None, &[]))
        .await
        .expect("run")
    else {
        panic!("run unexpectedly returned a plan");
    };
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].exit, Some(0), "{rows:?}");
    assert!(rows[0].output.contains("native-run-ok"), "{rows:?}");

    let success_manifest = r#"
[manifest]
name = "native-success"
on = "target"

[job]
command = ["sh", "-c", "printf 'native-job\\nresult: native-job\\n'; printf 'native-stderr\\n' >&2"]
"#;
    let mut planned = SubmitRequest::text(success_manifest, "native-success-token");
    assert!(
        planned.run_id.is_none(),
        "new submit must not choose a run ID"
    );
    planned.on = Some("target".to_owned());
    planned.drain = true;
    planned.plan_only = true;
    let Gated::Plan(plan) = bounded("submit plan", ops.submit(&planned))
        .await
        .expect("submit plan")
    else {
        panic!("submit plan did not return a plan");
    };
    assert!(plan.summary.contains("target"), "{plan:?}");
    let success_run_id = plan.run_id.as_deref().expect("resolved submit run ID");
    assert_canonical_run_id(success_run_id);
    assert_eq!(plan.request.run_id.as_deref(), Some(success_run_id));
    let mut mismatch_plan = planned.clone();
    "native-success-mismatch-token".clone_into(&mut mismatch_plan.idempotency_token);
    mismatch_plan.on = Some("@all".to_owned());
    let Gated::Plan(mismatch) = bounded("mismatch submit plan", ops.submit(&mismatch_plan))
        .await
        .expect("mismatch submit plan")
    else {
        panic!("mismatch submit plan did not return a plan");
    };
    let mismatch_token = mismatch.token.clone();
    let mut altered = mismatch.request;
    altered.plan_only = false;
    altered.plan_token = Some(mismatch_token.clone());
    altered.run_id = Some("0".repeat(64));
    assert!(
        bounded("altered submit run confirmation", ops.submit(&altered))
            .await
            .is_err(),
        "changed submit run identity consumed an exact plan"
    );
    assert_eq!(
        bounded(
            "revoke altered submit plan",
            ops.revoke_plan(&mismatch_token)
        )
        .await
        .expect("revoke altered submit plan"),
        format!("{mismatch_token} revoked")
    );
    let mut confirmed = plan.request.clone();
    confirmed.plan_only = false;
    confirmed.plan_token = Some(plan.token);
    assert_eq!(confirmed.run_id.as_deref(), Some(success_run_id));
    let Gated::Completed(SubmitAnswer::Placed(submitted)) =
        bounded("successful submit", ops.submit(&confirmed))
            .await
            .expect("successful submit")
    else {
        panic!("successful submit did not place jobs");
    };
    assert!(submitted.ok, "successful submit failed: {submitted:?}");
    assert_eq!(submitted.total, 1);
    assert_eq!(submitted.run_id.as_deref(), Some(success_run_id));
    let success_job = submitted
        .finished
        .first()
        .map(|job| job.job_id.clone())
        .expect("finished native job id");

    ops.note("jobs");
    let jobs = bounded("completed jobs", ops.jobs(true))
        .await
        .expect("jobs");
    let row = jobs
        .rows
        .iter()
        .find(|row| row.id == success_job)
        .expect("completed job row");
    assert_eq!(row.status, JobStatus::Exited(0), "{row:?}");
    ops.note("job detail");
    let detail = bounded("job detail", ops.job_detail(&success_job))
        .await
        .expect("job detail");
    assert_eq!(detail.id, success_job);
    assert_eq!(detail.exit, Some(0), "{detail:?}");
    assert_eq!(detail.status, "exited:0", "{detail:?}");
    assert_eq!(detail.result_line.as_deref(), Some("result: native-job"));
    let stdout = bounded("stdout log", ops.logs(&success_job, 0, false))
        .await
        .expect("stdout log");
    assert!(stdout.text.contains("native-job"), "{stdout:?}");
    let stderr = bounded("stderr log", ops.logs(&success_job, 0, true))
        .await
        .expect("stderr log");
    assert!(stderr.text.contains("native-stderr"), "{stderr:?}");

    let queue_manifest = r#"
[manifest]
name = "native-queue"
on = "target"
max_parallel = 1

[matrix]
item = ["one", "two"]

[job]
command = ["sleep", "300"]
"#;
    let mut queue = SubmitRequest::text(queue_manifest, "native-queue-token");
    assert!(
        queue.run_id.is_none(),
        "new matrix submit must not choose a run ID"
    );
    queue.on = Some("target".to_owned());
    let Gated::Completed(SubmitAnswer::Placed(queued)) =
        bounded("queue submit", ops.submit(&queue))
            .await
            .expect("queue submit")
    else {
        panic!("queue submit did not place jobs");
    };
    assert_eq!(queued.total, 2, "{queued:?}");
    assert_eq!(queued.running.len(), 1, "{queued:?}");
    let queue_run_id = queued.run_id.as_deref().expect("coordinated matrix run ID");
    assert_canonical_run_id(queue_run_id);
    let first_queue_job = queued.running[0].job_id.clone();

    assert_retention_warning(ops, fixture, &success_job, success_run_id, &first_queue_job).await;

    cancel_job(ops, &first_queue_job).await;
    let mut free_after_cancel = false;
    for _ in 0..40 {
        if bounded("free after cancel", ops.free_slots())
            .await
            .expect("free after cancel")
            .get("target")
            .is_some_and(|row| row.free == 1)
        {
            free_after_cancel = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        free_after_cancel,
        "cancelled queue job did not release its slot"
    );

    let mut resume_plan = ResumeRequest::new("native-queue");
    resume_plan.run_id = Some(queue_run_id.to_owned());
    resume_plan.on = Some("target".to_owned());
    resume_plan.plan_only = true;
    let Gated::Plan(resume) = bounded("resume plan", ops.resume(&resume_plan))
        .await
        .expect("resume plan")
    else {
        panic!("resume did not return a plan");
    };
    assert_eq!(resume.run_id.as_deref(), Some(queue_run_id));
    let mut resume_mismatch_plan = ResumeRequest::new("native-queue");
    resume_mismatch_plan.on = Some("@all".to_owned());
    resume_mismatch_plan.plan_only = true;
    let Gated::Plan(resume_mismatch) =
        bounded("mismatch resume plan", ops.resume(&resume_mismatch_plan))
            .await
            .expect("mismatch resume plan")
    else {
        panic!("mismatch resume plan did not return a plan");
    };
    let resume_mismatch_token = resume_mismatch.token.clone();
    let mut resume_altered = resume_mismatch.request;
    resume_altered.plan_only = false;
    resume_altered.plan_token = Some(resume_mismatch_token.clone());
    resume_altered.run_id = Some("0".repeat(64));
    assert!(
        bounded(
            "altered resume run confirmation",
            ops.resume(&resume_altered)
        )
        .await
        .is_err(),
        "changed resume run identity consumed an exact plan"
    );
    assert_eq!(
        bounded(
            "revoke altered resume plan",
            ops.revoke_plan(&resume_mismatch_token)
        )
        .await
        .expect("revoke altered resume plan"),
        format!("{resume_mismatch_token} revoked")
    );
    let mut resume_confirm = resume.request;
    resume_confirm.plan_only = false;
    resume_confirm.plan_token = Some(resume.token);
    assert_eq!(resume_confirm.run_id.as_deref(), Some(queue_run_id));
    let Gated::Completed(ResumeAnswer::Placed(resumed)) =
        bounded("resume", ops.resume(&resume_confirm))
            .await
            .expect("resume")
    else {
        panic!("resume did not place remaining jobs");
    };
    assert!(resumed.ok, "resume failed: {resumed:?}");
    assert_eq!(resumed.run_id.as_deref(), Some(queue_run_id));
    assert_eq!(resumed.already_placed, 1, "{resumed:?}");
    let resumed_job = resumed
        .running
        .first()
        .map(|job| job.job_id.clone())
        .expect("resumed job");
    cancel_job(ops, &resumed_job).await;

    let mut push_plan = SyncRequest::new("push-local");
    push_plan.on = Some("target".to_owned());
    push_plan.plan_only = true;
    let Gated::Plan(sync_plan) = bounded("sync push plan", ops.sync(&push_plan))
        .await
        .expect("sync push plan")
    else {
        panic!("sync push plan did not return a plan");
    };
    assert!(sync_plan.summary.contains("mkpath"), "{sync_plan:?}");
    let mut sync_mismatch_plan = SyncRequest::new("push-local");
    sync_mismatch_plan.on = Some("@all".to_owned());
    sync_mismatch_plan.plan_only = true;
    let Gated::Plan(sync_mismatch) = bounded("mismatch sync plan", ops.sync(&sync_mismatch_plan))
        .await
        .expect("mismatch sync plan")
    else {
        panic!("mismatch sync plan did not return a plan");
    };
    let mut sync_altered = sync_mismatch.request;
    sync_altered.plan_only = false;
    sync_altered.plan_token = Some(sync_mismatch.token);
    sync_altered.on = Some("target".to_owned());
    assert!(
        bounded("altered sync confirmation", ops.sync(&sync_altered))
            .await
            .is_err(),
        "changed sync request consumed an exact plan"
    );
    let mut sync_confirm = sync_plan.request;
    sync_confirm.plan_only = false;
    sync_confirm.plan_token = Some(sync_plan.token);
    let Gated::Completed(pushed) = bounded("sync push", ops.sync(&sync_confirm))
        .await
        .expect("sync push")
    else {
        panic!("sync push did not complete");
    };
    assert!(pushed.ok, "sync push failed: {pushed:?}");
    assert!(
        fixture
            .target_state_path()
            .join("sync-root/pushed/payload.txt")
            .is_file(),
        "sync push did not write target payload"
    );
    let pulled = bounded("sync pull", ops.sync(&SyncRequest::new("pull-local")))
        .await
        .expect("sync pull");
    let Gated::Completed(pulled) = pulled else {
        panic!("sync pull did not complete");
    };
    assert!(pulled.ok, "sync pull failed: {pulled:?}");
    assert_eq!(
        std::fs::read_to_string(fixture.home.join("pulled/target/payload.txt"))
            .expect("read pulled payload"),
        "native-sync-payload\n"
    );

    let control_id = WatchControlId::new("native-sync-watch-control").expect("watch control id");
    let request = WatchStartRequest {
        control_id: control_id.clone(),
        spec: WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec {
            profile: "push-local".to_owned(),
            on: Some("target".to_owned()),
        }),
        plan_only: false,
        plan_token: None,
        snapshot: None,
    };
    let WatchStartAnswer::Started(started) = bounded("sync watch start", ops.watch_start(&request))
        .await
        .expect("sync watch start")
    else {
        panic!("sync watch unexpectedly returned a plan");
    };
    assert_eq!(started.kind, WatchKind::Sync);
    let control = WatchControlRequest::new(started.operation_id.clone(), control_id)
        .expect("sync watch control");
    *watch = Some(control.clone());
    let heartbeat = bounded("sync watch heartbeat", ops.watch_heartbeat(&control))
        .await
        .expect("sync watch heartbeat");
    assert_eq!(heartbeat.operation_id, control.operation_id);
    let status = bounded("sync watch status", ops.watch_status(&control))
        .await
        .expect("sync watch status");
    assert_eq!(status.kind, WatchKind::Sync);
    assert!(
        !status.lifecycle.is_terminal(),
        "sync watch stopped early: {status:?}"
    );
    let stopped = bounded("sync watch stop", ops.watch_stop(&control))
        .await
        .expect("sync watch stop");
    assert!(stopped.detached, "sync watch was not detached: {stopped:?}");
    *watch = None;

    fixture.create_tmux_session();
    let sessions = bounded("sessions", ops.sessions()).await.expect("sessions");
    let session = sessions
        .rows
        .iter()
        .find(|row| row.name == "native-session")
        .expect("private tmux session");
    assert_eq!(session.host, "target");
    assert_eq!(session.backend, "tmux");
    assert!(!session.exited);
    let peek = bounded("peek", ops.peek("target", "native-session"))
        .await
        .expect("peek");
    assert!(peek.contains("native-tmux-pane"), "{peek}");
    let argv = ops
        .attach_argv("target", "native-session", "tmux")
        .expect("local attach argv");
    assert_eq!(argv.first().map(String::as_str), Some("tmux"));
    assert!(
        !argv.iter().any(|arg| arg == "ssh"),
        "local attach used SSH: {argv:?}"
    );
    let mut preview = ops
        .foreground_command("target", &["tmux".to_owned(), "list-sessions".to_owned()])
        .expect("local foreground command");
    let preview_output = preview.output().expect("run local attach preview");
    assert!(preview_output.status.success(), "attach preview failed");
    assert!(
        String::from_utf8_lossy(&preview_output.stdout).contains("native-session"),
        "attach preview omitted local session: {}",
        String::from_utf8_lossy(&preview_output.stdout)
    );

    ops.note("doctor");
    let history = bounded("history", ops.history()).await.expect("history");
    assert!(history.rows.iter().any(|row| row.action == "run"));
    let ledger = bounded("ledger", ops.ledger()).await.expect("ledger");
    assert!(
        !ledger.rows.is_empty(),
        "ledger did not record completed jobs"
    );
    assert!(
        bounded("plans", ops.plans())
            .await
            .expect("plans")
            .is_empty()
    );
    fixture.assert_stores();
    assert!(
        !fixture.ssh_calls.exists()
            || std::fs::read(&fixture.ssh_calls)
                .unwrap_or_default()
                .is_empty(),
        "local matrix invoked SSH: {}",
        fixture.ssh_calls.display()
    );
    assert!(
        fixture.gpu_calls.is_file(),
        "fake GPU tool was not exercised"
    );
}

async fn run_isolated_child() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let root = std::env::temp_dir().join(format!("sd-ne-{}-{stamp:x}", std::process::id()));
    let home = root.join("home");
    let state = root.join("state");
    let cache = root.join("cache");
    let runtime = root.join("runtime");
    let tmp = root.join("tmp");
    for directory in [&home, &state, &cache, &runtime, &tmp] {
        std::fs::create_dir_all(directory).expect("create isolated child directory");
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
            .expect("restrict isolated child directory");
    }
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
        .expect("restrict isolated child root");
    let mut command =
        tokio::process::Command::new(std::env::current_exe().expect("native TUI test executable"));
    command
        .args(["--exact", "local_native_success_paths", "--nocapture"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("USER", "spacedeck-fixture")
        .env("LANG", "C.UTF-8")
        .env("HOME", &home)
        .env("TMPDIR", &tmp)
        .env("XDG_STATE_HOME", &state)
        .env("XDG_CONFIG_HOME", &cache)
        .env("XDG_CACHE_HOME", &cache)
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("SPACEDECK_TUI_NATIVE_LOCAL_CHILD", "1");
    let mut child = command.spawn().expect("spawn isolated native TUI test");
    let status = match tokio::time::timeout(CHILD_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(error)) => {
            let _ = child.start_kill();
            panic!(
                "native local child wait failed: {error}; root retained at {}",
                root.display()
            );
        }
        Err(error) => {
            let kill = child.start_kill();
            let reap = tokio::time::timeout(OP_TIMEOUT, child.wait()).await;
            panic!(
                "native local child timed out after {CHILD_TIMEOUT:?}: {error}; kill={kill:?} reap={reap:?}; root retained at {}",
                root.display()
            );
        }
    };
    assert!(
        status.success(),
        "native local child failed: {status:?}; root retained at {}",
        root.display()
    );
    std::fs::remove_dir_all(&root).expect("remove isolated child root");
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
        .map(|path| Sentinel {
            present: path.is_file(),
            bytes: std::fs::read(&path).unwrap_or_default(),
            path,
        })
        .collect()
}

fn assert_operator_sentinels(sentinels: &[Sentinel]) {
    for sentinel in sentinels {
        assert_eq!(
            sentinel.present,
            sentinel.path.is_file(),
            "operator sentinel presence changed: {}",
            sentinel.path.display()
        );
        if sentinel.present {
            assert_eq!(
                sentinel.bytes,
                std::fs::read(&sentinel.path).expect("read operator sentinel"),
                "operator sentinel changed: {}",
                sentinel.path.display()
            );
        }
    }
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
    let text = path.to_string_lossy();
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn toml_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

#[tokio::test]
async fn local_native_success_paths() {
    if std::env::var_os("SPACEDECK_TUI_NATIVE_LOCAL_CHILD").is_none() {
        let sentinels = operator_sentinels();
        run_isolated_child().await;
        assert_operator_sentinels(&sentinels);
        return;
    }

    let mut fixture = Fixture::new();
    let ops = fixture.ops();
    let mut watch = None;
    let outcome = tokio::time::timeout(
        EXERCISE_TIMEOUT,
        std::panic::AssertUnwindSafe(exercise(&ops, &fixture, &mut watch)).catch_unwind(),
    )
    .await;
    let cleanup_result = cleanup(&ops, &mut watch).await;
    fixture.cleanup_verified = cleanup_result.is_ok();
    fixture.stop_tmux();

    match outcome {
        Ok(Ok(())) => {
            if let Err(error) = cleanup_result {
                panic!("native local cleanup failed: {error}");
            }
        }
        Ok(Err(payload)) => {
            if let Err(error) = cleanup_result {
                eprintln!("native local cleanup after exercise failure: {error}");
            }
            std::panic::resume_unwind(payload);
        }
        Err(error) => {
            if let Err(cleanup_error) = cleanup_result {
                eprintln!("native local cleanup after timeout: {cleanup_error}");
            }
            panic!("native local exercise timed out: {error}");
        }
    }
}
