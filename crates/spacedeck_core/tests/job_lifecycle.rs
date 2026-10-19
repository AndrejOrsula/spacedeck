//! End-to-end exercise of the target-side job recipe.
//!
//! These tests run the generated scripts for real — through the same base64
//! wire form a host would receive, with the environment payload arriving on
//! stdin — and then read back what the recipe wrote. That is the only way to
//! check the properties that matter: that `submit` returns before the job does,
//! that a `SIGKILL`ed job still records an outcome, that a payload outliving its
//! leader keeps its slot, and that a value with a `$(...)` in it arrives as
//! text.
//!
//! The local machine is a legitimate target here rather than a stand-in: the
//! recipe is `sh`, `setsid` and `/proc`, all of which are the same locally as
//! over SSH. What the local run cannot exercise is the transport — a partition,
//! a reboot, a login shell that mangles the command string — which is what the
//! `SPACEDECK_LIVE_HOST` tests in `ssh.rs` are for.

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use spacedeck_core::job::{JobId, JobMeta, JobStatus, PollReport, StateRoot};
use spacedeck_core::launch::{
    LaunchSpec, PollScope, Reclaim, claim_slots_script, launch, outcome_script, parse_claim,
    parse_outcome, parse_prune, parse_reclaim, poll_script, prune_script, reclaim_slot_script,
};
use spacedeck_core::manifest::RenderedCommand;
use spacedeck_core::render::WireCommand;

/// A scratch directory that stands in for a target's `$HOME`.
struct Sandbox {
    home: PathBuf,
}

impl Sandbox {
    fn new(name: &str) -> Self {
        let home = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-lifecycle-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&home);
        std::fs::create_dir_all(&home).unwrap();
        Self { home }
    }

    fn state_root(&self) -> StateRoot {
        StateRoot::new(self.home.to_str().unwrap(), "test-machine")
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        // Best effort: a leaked job's supervisor may still hold the directory
        // open, and failing a passing test over that would be noise.
        let _ = std::fs::remove_dir_all(&self.home);
    }
}

/// Releases a gated payload even when a fixture assertion fails.
struct ReleaseOnDrop(PathBuf);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.0, "release");
    }
}

fn job_id(suffix: char) -> JobId {
    JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTT{suffix}A")).unwrap()
}

fn meta(id: &JobId, slots: Vec<String>) -> JobMeta {
    JobMeta {
        schema: "spacedeck/v1".to_owned(),
        run_id: None,
        job_id: id.clone(),
        manifest_id: None,
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
        gang_id: None,
        rank: None,
        tag: None,
        host: "localhost".to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-08-19T10:00:00Z".to_owned(),
        slots,
        log_cap_bytes: 0,
        axes: BTreeMap::new(),
    }
}

/// Runs a script the way a target would: through the base64 wire form, with a
/// payload on stdin.
fn run_wire(script: &str, stdin: &[u8]) -> (String, i32) {
    run_wire_with_path(script, stdin, None)
}

/// Runs a detached launch with a release-gated payload and bounds the launch
/// wait. On timeout, release the payload before collecting output so a
/// synchronous regression cannot strand a test process.
fn run_wire_detached(script: &str, stdin: &[u8], release: &Path) -> (String, i32, Duration) {
    let wire = WireCommand::default().render(script);
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&wire)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(stdin).unwrap();
    drop(child.stdin.take());

    let started = Instant::now();
    let deadline = started + Duration::from_secs(20);
    while Instant::now() < deadline && child.try_wait().unwrap().is_none() {
        std::thread::sleep(Duration::from_millis(10));
    }
    let elapsed = started.elapsed();
    let detached = child.try_wait().unwrap().is_some() && !release.exists();
    if !detached {
        std::fs::write(release, "release").unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        detached,
        "launch did not return within 20s while payload remained gated ({elapsed:?})"
    );
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        out.status.code().unwrap_or(-1),
        elapsed,
    )
}

/// Runs the wire form, optionally with a directory prepended to `PATH`.
///
/// The `PATH` hook exists for one test, and for a reason worth stating: GNU
/// `base64 -d` writes the bytes it managed to decode *before* it reports that
/// its input was malformed, so a recipe that quietly corrupts its own base64
/// still produces the right answer on the machine this suite runs on. Every
/// other decoder — BSD, macOS, busybox — is entitled to buffer and fail. The
/// only way to test the property rather than the platform is to put a strict
/// decoder in front.
fn run_wire_with_path(script: &str, stdin: &[u8], prepend: Option<&Path>) -> (String, i32) {
    let wire = WireCommand::default().render(script);
    let mut command = Command::new("sh");
    command.arg("-c").arg(&wire);
    if let Some(dir) = prepend {
        let existing = std::env::var("PATH").unwrap_or_default();
        command.env("PATH", format!("{}:{existing}", dir.display()));
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(stdin).unwrap();
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    if !out.status.success() {
        eprintln!("stderr: {}", String::from_utf8_lossy(&out.stderr));
    }
    (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        out.status.code().unwrap_or(-1),
    )
}

fn poll(root: &StateRoot, extra: &[JobId]) -> PollReport {
    let (stdout, code) = run_wire(&poll_script(root, extra, PollScope::Active), b"");
    assert_eq!(code, 0, "poll failed: {stdout}");
    PollReport::parse(&stdout).unwrap()
}

/// Polls until `job` reaches a terminal status, or the deadline passes.
fn await_terminal(root: &StateRoot, id: &JobId, timeout: Duration) -> JobStatus {
    let deadline = Instant::now() + timeout;
    let mut last = JobStatus::Launching;
    while Instant::now() < deadline {
        let report = poll(root, std::slice::from_ref(id));
        if let Some(observation) = report.jobs.iter().find(|j| &j.id == id) {
            last = observation.reconcile(&report.boot_id);
            if last.is_terminal() {
                return last;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    last
}

/// Polls until a job reaches the requested status, or the deadline passes.
fn await_status(
    root: &StateRoot,
    id: &JobId,
    expected: &JobStatus,
    timeout: Duration,
) -> JobStatus {
    let deadline = Instant::now() + timeout;
    let mut last = JobStatus::Launching;
    while Instant::now() < deadline {
        let report = poll(root, std::slice::from_ref(id));
        if let Some(observation) = report.jobs.iter().find(|j| &j.id == id) {
            last = observation.reconcile(&report.boot_id);
            if &last == expected {
                return last;
            }
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    last
}

fn assert_running_release_gate(root: &StateRoot, id: &JobId, release: &Path) {
    assert_eq!(
        await_status(root, id, &JobStatus::Running, Duration::from_secs(30)),
        JobStatus::Running
    );
    assert!(
        !release.exists(),
        "payload passed its release gate before launch returned"
    );
}

fn assert_initial_journal(events: &Path, id: &JobId, secret: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    let initial = loop {
        let text = std::fs::read_to_string(events).unwrap_or_default();
        if text.contains("payload_started") && text.contains("supervisor_started") {
            break text;
        }
        assert!(
            Instant::now() < deadline,
            "detached journal never recorded startup"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let mode = std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(events).unwrap());
    assert_eq!(mode & 0o777, 0o600, "lifecycle journal is not private");
    assert!(
        !initial.contains(secret),
        "environment leaked into lifecycle journal"
    );
    for line in initial.lines() {
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(value["schema"], "spacedeck/lifecycle-v1");
        assert_eq!(value["job_id"], id.to_string());
        assert!(
            matches!(
                value["event"].as_str(),
                Some(
                    "supervisor_started"
                        | "payload_started"
                        | "controller_ready"
                        | "payload_drained"
                )
            ),
            "unexpected detached lifecycle event: {line}"
        );
        assert!(
            value.get("env").is_none(),
            "journal record carried environment"
        );
    }
    initial
}

fn read(dir: &Path, name: &str) -> String {
    std::fs::read_to_string(dir.join(name))
        .unwrap_or_default()
        .trim_end()
        .to_owned()
}

/// Starts a real detached job with one slot and waits until both process-group
/// markers are published. Tests that damage a marker can then prove the lease
/// remains held while the payload is still alive.
fn start_live_slot_job(sandbox: &Sandbox, suffix: char) -> (JobId, String, u32, u32) {
    let root = sandbox.state_root();
    let id = job_id(suffix);
    let (claimed, code) = run_wire(&claim_slots_script(&root, &id, 1, 1), b"");
    assert_eq!(code, 0, "{claimed}");
    let slots = parse_claim(&claimed).expect("the live-job fixture needs one free slot");
    assert_eq!(slots.len(), 1);

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "sleep 30".to_owned(),
        ]),
        meta(&id, slots.clone()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (out, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{out}");

    let dir = PathBuf::from(root.job_dir(&id));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let (Ok(pgid), Ok(supervisor)) = (
            std::fs::read_to_string(dir.join("pgid")),
            std::fs::read_to_string(dir.join("supervisor_pgid")),
        ) {
            let pgid = pgid.trim().parse::<u32>();
            let supervisor = supervisor.trim().parse::<u32>();
            if let (Ok(pgid), Ok(supervisor)) = (pgid, supervisor) {
                let report = poll(&root, std::slice::from_ref(&id));
                if report
                    .jobs
                    .iter()
                    .any(|job| job.id == id && job.status == JobStatus::Running && job.group_alive)
                {
                    return (id, slots[0].clone(), pgid, supervisor);
                }
            }
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("live job did not publish running process-group markers");
}

fn kill_group(pgid: u32) {
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -KILL -{pgid}"))
        .status()
        .unwrap();
    assert!(status.success(), "could not kill process group {pgid}");
}

fn unknown_probe_path(sandbox: &Sandbox) -> PathBuf {
    let bin = sandbox.home.join("unknown-probe-bin");
    std::fs::create_dir_all(&bin).unwrap();
    let python = bin.join("python3");
    // This stands in for Python raising PermissionError from os.killpg: the
    // generated shell must classify the helper result as unknown and refuse
    // to reclaim, rather than treating the helper failure as absence.
    install_executable(&python, "#!/bin/sh\nprintf 'unknown\\n'\n");
    bin
}

/// Publishes a cancel frame the way `jobs::controller_cancel_script` does:
/// atomically, addressed to the launch-owned controller by the job's nonce.
fn request_cancel(dir: &Path, id: &JobId, grace: u32) {
    let frame = format!(
        "SPACDECK_CONTROL_V2\nnonce={}\nrequest={}\nop=cancel\ngrace={grace}\n",
        id.as_str(),
        std::process::id()
    );
    let tmp = dir.join("control.tmp.test");
    std::fs::write(&tmp, frame).unwrap();
    std::fs::rename(&tmp, dir.join("control")).unwrap();
}

/// Everything a drain test needs to know about a launched job.
struct ControlledJob {
    id: JobId,
    dir: PathBuf,
    pgid: u32,
    controller: u32,
    supervisor: u32,
}

/// Starts a detached job under the launch-owned controller and waits until
/// the payload group, the controller and the supervisor are all recorded.
fn start_controlled_job(
    sandbox: &Sandbox,
    suffix: char,
    payload: &str,
    setsid_wait: bool,
    path: Option<&Path>,
    slots: Vec<String>,
) -> ControlledJob {
    let root = sandbox.state_root();
    let id = job_id(suffix);
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), payload.to_owned()]),
        meta(&id, slots),
    );
    spec.log_cap_bytes = 0;
    spec.setsid_wait = setsid_wait;
    let rendered = launch(&spec).unwrap();
    let (out, code) = run_wire_with_path(&rendered.script, &rendered.stdin, path);
    assert_eq!(code, 0, "{out}");

    let dir = PathBuf::from(root.job_dir(&id));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let pgid = read(&dir, "pgid").parse::<u32>();
        let controller = read(&dir, "controller_pgid").parse::<u32>();
        let supervisor = read(&dir, "supervisor_pgid").parse::<u32>();
        if let (Ok(pgid), Ok(controller), Ok(supervisor)) = (pgid, controller, supervisor)
            && read(&dir, "controller_ready") == "ready"
        {
            return ControlledJob {
                id,
                dir,
                pgid,
                controller,
                supervisor,
            };
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("the job never published its group, controller and supervisor markers");
}

/// Turns a controlled launch into a legacy one: no controller process and no
/// controller markers, only the numeric group the pre-supervisor knew.
fn strip_controller(job: &ControlledJob) {
    let status = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -KILL {}", job.controller))
        .status()
        .unwrap();
    assert!(
        status.success(),
        "could not kill controller {}",
        job.controller
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && process_alive(job.controller) {
        std::thread::sleep(Duration::from_millis(20));
    }
    for marker in ["controller_pgid", "controller_ready", "controller_state"] {
        let _ = std::fs::remove_file(job.dir.join(marker));
    }
}

/// A process group that belongs to nobody spacedeck knows about, standing in
/// for a same-boot recycle of a finished job's pgid.
fn spawn_stranger_group() -> (std::process::Child, u32) {
    let child = Command::new("setsid")
        .arg("sleep")
        .arg("300")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let pgid = child.id();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !group_alive(pgid) {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(group_alive(pgid), "the stranger group never appeared");
    (child, pgid)
}

fn write_atomic(dir: &Path, name: &str, value: &str) {
    let tmp = dir.join(format!("{name}.tmp.test"));
    std::fs::write(&tmp, format!("{value}\n")).unwrap();
    std::fs::rename(&tmp, dir.join(name)).unwrap();
}

fn process_alive(pid: u32) -> bool {
    Command::new("sh")
        .arg("-c")
        .arg(format!("kill -0 {pid}"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Kills the process groups it holds when dropped.
///
/// Cleanup that runs after the assertions never runs on a failed one, and a
/// leaked `sleep 300` or supervisor loop then outlives the test binary. The
/// guard makes the kill unconditional; the groups are already dead on the
/// happy path and the extra signal is harmless.
struct GroupGuard {
    pgids: Vec<u32>,
    children: Vec<std::process::Child>,
}

impl GroupGuard {
    fn new(pgids: impl IntoIterator<Item = u32>) -> Self {
        Self {
            pgids: pgids.into_iter().collect(),
            children: Vec::new(),
        }
    }

    fn adopt(&mut self, child: std::process::Child) {
        self.children.push(child);
    }
}

impl Drop for GroupGuard {
    fn drop(&mut self) {
        for pgid in &self.pgids {
            let _ = Command::new("sh")
                .arg("-c")
                .arg(format!("kill -KILL -{pgid}"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        for child in &mut self.children {
            let _ = child.wait();
        }
    }
}

fn wait_until(timeout: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    done()
}

#[test]
fn a_finished_job_is_not_pinned_by_a_stranger_in_its_recycled_group() {
    // B04. A finished job's pgid can be handed to an unrelated process
    // in the same boot. The drain loop used to ask `kill -0 -$pgid`, which
    // that stranger satisfies, so the supervisor waited on someone else's
    // work: the job stayed `running` and its slot stayed held until the
    // stranger happened to exit. The in-group controller's `drained` is the
    // one observation a stranger cannot fake.
    for (suffix, setsid_wait) in [('S', true), ('T', false)] {
        let sandbox = Sandbox::new(&format!("stranger-{suffix}"));
        let root = sandbox.state_root();
        let job = start_controlled_job(&sandbox, suffix, "sleep 3", setsid_wait, None, Vec::new());

        let (stranger, stranger_pgid) = spawn_stranger_group();
        let mut guard = GroupGuard::new([stranger_pgid, job.pgid, job.supervisor]);
        guard.adopt(stranger);
        assert_ne!(stranger_pgid, job.pgid);
        write_atomic(&job.dir, "pgid", &stranger_pgid.to_string());

        let status = await_terminal(&root, &job.id, Duration::from_secs(20));
        assert!(
            group_alive(stranger_pgid),
            "the stranger died on its own; the run proves nothing"
        );
        assert_eq!(
            status,
            JobStatus::Exited(0),
            "setsid_wait={setsid_wait}: the supervisor waited on a stranger's group"
        );
        assert!(job.dir.join("ended").exists());
        assert!(!PathBuf::from(root.active_entry(&job.id)).exists());
    }
}

#[test]
fn a_legacy_launch_without_a_controller_still_drains_on_absence() {
    // Legacy records can lack a controller. The probe's
    // positive `absent` is still the end of the wait: an empty group
    // is the one answer a stranger cannot produce.
    let sandbox = Sandbox::new("legacy-drain");
    let root = sandbox.state_root();
    let job = start_controlled_job(&sandbox, 'U', "sleep 2", true, None, Vec::new());
    strip_controller(&job);

    assert_eq!(
        await_terminal(&root, &job.id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );
    assert!(!group_alive(job.pgid));
    assert!(!job.dir.join("controller_state").exists());
}

#[test]
fn an_unknown_probe_after_the_group_exits_never_releases() {
    // With no controller to prove emptiness and a probe that cannot answer,
    // the supervisor has no evidence at all. it keeps the record
    // `running` and the lease held rather than guessing; the poll side reports
    // that uncertainty through its own unavailable path.
    let sandbox = Sandbox::new("unknown-drain");
    let root = sandbox.state_root();
    let id = job_id('V');
    let (claimed, code) = run_wire(&claim_slots_script(&root, &id, 1, 1), b"");
    assert_eq!(code, 0, "{claimed}");
    let slots = parse_claim(&claimed).expect("one free slot");
    assert_eq!(slots.len(), 1);
    let fake_python = unknown_probe_path(&sandbox);
    let job = start_controlled_job(
        &sandbox,
        'V',
        "sleep 2",
        true,
        Some(&fake_python),
        slots.clone(),
    );
    let _guard = GroupGuard::new([job.pgid, job.supervisor]);
    strip_controller(&job);

    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline
        && (group_alive(job.pgid) || !job.dir.join("payload_done").exists())
    {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!group_alive(job.pgid), "the payload never finished");
    assert!(job.dir.join("payload_done").exists());

    // Give a supervisor that treats `unknown` as absence ample time to write
    // its verdict; a correct one writes nothing.
    std::thread::sleep(Duration::from_secs(4));
    let status = read(&job.dir, "status");
    assert!(
        matches!(status.as_str(), "launching" | "running"),
        "an unknown probe released the job: status={status}"
    );
    assert!(
        !job.dir.join("ended").exists(),
        "an unknown probe ended the job"
    );
    assert!(PathBuf::from(root.active_entry(&job.id)).exists());
    assert!(
        Path::new(&slots[0]).join(job.id.as_str()).exists(),
        "an unknown probe released the lease"
    );
    assert!(process_alive(job.supervisor), "the supervisor gave up");
}

#[test]
fn a_leader_killed_before_done_still_ends_the_job() {
    // The controller used to leave its loop only on `done` or on a cancel
    // frame. A leader that is SIGKILLed (or whose shell crashes) never writes
    // `done`, so once the payload drained the controller alone kept the group
    // non-empty, the supervisor's probe answered `alive` forever, and the job
    // stayed `running` with its slot held. The leader is the session leader
    // of the controller's own session, so its pid cannot be recycled while the
    // controller lives: its absence, with no `done` and an otherwise empty
    // group, is proof that nobody is left to write the marker.
    for (suffix, setsid_wait) in [('W', true), ('X', false)] {
        let sandbox = Sandbox::new(&format!("leader-killed-{suffix}"));
        let root = sandbox.state_root();
        let job = start_controlled_job(&sandbox, suffix, "sleep 2", setsid_wait, None, Vec::new());
        let _guard = GroupGuard::new([job.pgid, job.supervisor]);

        // The payload shell is the session leader and the group id.
        let status = Command::new("sh")
            .arg("-c")
            .arg(format!("kill -KILL {}", job.pgid))
            .status()
            .unwrap();
        assert!(status.success(), "could not kill the leader {}", job.pgid);

        let status = await_terminal(&root, &job.id, Duration::from_secs(15));
        // The recipe classifies this as `lost`, not `exited:137`: `exited` is
        // reserved for a payload that recorded its own end (`payload_done`),
        // and `killed` for a cancellation the controller accepted. A leader
        // destroyed by nobody spacedeck knows about, without a recorded
        // result, is precisely what `lost` means.
        assert_eq!(
            status,
            JobStatus::Lost,
            "setsid_wait={setsid_wait}: a leader killed without `done` pinned the job"
        );
        assert_eq!(read(&job.dir, "controller_state"), "drained");
        assert!(
            wait_until(Duration::from_secs(5), || !process_alive(job.controller)),
            "setsid_wait={setsid_wait}: the controller outlived its drained group"
        );
        assert!(job.dir.join("ended").exists());
        assert!(!PathBuf::from(root.active_entry(&job.id)).exists());
    }
}

#[test]
fn a_vanished_job_directory_releases_the_supervisor_and_the_controller() {
    // Once the job directory is gone there is nothing left to publish into
    // and nothing left to read: a supervisor that keeps waiting for a
    // controller state it can never see, and a controller that keeps waiting
    // for a `done` that can never be written, are two orphans per removed
    // job. Both must leave; the supervisor writes nothing, because there is
    // nowhere to write it.
    for (suffix, setsid_wait, payload) in [('Y', true, "sleep 3"), ('Z', false, "sleep 300")] {
        let sandbox = Sandbox::new(&format!("dir-vanished-{suffix}"));
        let job = start_controlled_job(&sandbox, suffix, payload, setsid_wait, None, Vec::new());
        let _guard = GroupGuard::new([job.pgid, job.supervisor]);

        std::fs::remove_dir_all(&job.dir).unwrap();

        assert!(
            wait_until(Duration::from_secs(15), || !process_alive(job.controller)),
            "setsid_wait={setsid_wait}: the controller outlived its job directory"
        );
        assert!(
            wait_until(Duration::from_secs(15), || !process_alive(job.supervisor)),
            "setsid_wait={setsid_wait}: the supervisor outlived its job directory"
        );
        assert!(
            !job.dir.exists(),
            "the supervisor recreated the job directory"
        );
    }
}

#[test]
fn a_live_payload_with_a_missing_pgid_keeps_its_lease() {
    let sandbox = Sandbox::new("missing-pgid-reclaim");
    let root = sandbox.state_root();
    let (id, slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'M');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::remove_file(dir.join("pgid")).unwrap();
    std::fs::write(dir.join("status"), "lost\n").unwrap();

    let (out, code) = run_wire(
        &reclaim_slot_script(&root, &slot, &id, "missing-pgid-tomb"),
        b"",
    );
    assert_eq!(code, 0, "{out}");
    assert_eq!(parse_reclaim(&out), Reclaim::OwnerUnknown, "{out}");
    assert!(
        PathBuf::from(&slot).exists(),
        "a live payload lost its lease"
    );
    kill_group(pgid);
}

#[test]
fn a_nonterminal_poll_with_a_missing_pgid_is_explicitly_unavailable() {
    let sandbox = Sandbox::new("missing-pgid-poll");
    let root = sandbox.state_root();
    let (id, _slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'U');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::remove_file(dir.join("pgid")).unwrap();
    let (_out, code) = run_wire(
        &poll_script(&root, std::slice::from_ref(&id), PollScope::Active),
        b"",
    );
    assert_ne!(
        code, 0,
        "unknown nonterminal liveness became a successful poll"
    );
    kill_group(pgid);
}

#[test]
fn a_complete_poll_keeps_healthy_terminal_and_unknown_rows() {
    let sandbox = Sandbox::new("mixed-poll");
    let root = sandbox.state_root();
    let (healthy, _slot, healthy_pgid, healthy_supervisor) = start_live_slot_job(&sandbox, 'H');
    let _groups = GroupGuard::new([healthy_supervisor, healthy_pgid]);

    let unknown = job_id('N');
    let terminal = job_id('R');
    std::fs::create_dir_all(root.active_dir()).unwrap();
    std::fs::create_dir_all(root.job_dir(&unknown)).unwrap();
    std::fs::write(root.active_entry(&unknown), b"").unwrap();
    std::fs::write(
        PathBuf::from(root.job_dir(&unknown)).join("status"),
        "running\n",
    )
    .unwrap();

    std::fs::create_dir_all(root.job_dir(&terminal)).unwrap();
    std::fs::write(root.active_entry(&terminal), b"").unwrap();
    let terminal_dir = PathBuf::from(root.job_dir(&terminal));
    std::fs::write(terminal_dir.join("status"), "exited:0\n").unwrap();
    // Terminal status remains authoritative, while malformed markers must be
    // reduced to empty safe fields rather than forging another poll frame.
    std::fs::write(terminal_dir.join("pgid"), "bad\tmarker\n").unwrap();
    std::fs::write(terminal_dir.join("start_key"), "bad\nkey\n").unwrap();

    let duplicate_extras = [terminal.clone(), terminal.clone()];
    let (stdout, code) = run_wire(
        &poll_script(&root, &duplicate_extras, PollScope::Active),
        b"",
    );
    assert_eq!(code, 75, "{stdout}");
    assert_eq!(
        stdout
            .lines()
            .filter(|line| line.starts_with("job\t"))
            .count(),
        5,
        "an uncertain row discarded healthy or terminal rows: {stdout:?}"
    );
    let report = PollReport::parse_complete(&stdout).unwrap();
    assert_eq!(report.jobs.len(), 5);
    assert_eq!(
        report
            .jobs
            .iter()
            .filter(|job| job.liveness_error.is_some())
            .count(),
        1
    );

    let uncertain = report.jobs.iter().find(|job| job.id == unknown).unwrap();
    assert_eq!(
        uncertain.liveness_error.as_deref(),
        Some("missing_process_group_id")
    );
    assert_eq!(uncertain.reconcile(&report.boot_id), JobStatus::Running);
    assert!(uncertain.status.holds_slots());
    assert!(uncertain.group_alive && uncertain.supervisor_alive);

    let good = report.jobs.iter().find(|job| job.id == healthy).unwrap();
    assert!(good.liveness_error.is_none());
    assert!(good.group_alive);
    assert_eq!(good.reconcile(&report.boot_id), JobStatus::Running);

    let finished = report.jobs.iter().find(|job| job.id == terminal).unwrap();
    assert_eq!(finished.status, JobStatus::Exited(0));
    assert!(finished.liveness_error.is_none());
    assert_eq!(finished.reconcile(&report.boot_id), JobStatus::Exited(0));
    assert!(
        !stdout.contains("marker"),
        "raw malformed marker reached the wire: {stdout:?}"
    );
}

#[test]
fn a_live_payload_with_a_malformed_pgid_keeps_its_lease() {
    let sandbox = Sandbox::new("malformed-pgid-reclaim");
    let root = sandbox.state_root();
    let (id, slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'X');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::write(dir.join("pgid"), "not-a-pgid\n").unwrap();
    std::fs::write(dir.join("status"), "lost\n").unwrap();

    let (out, code) = run_wire(
        &reclaim_slot_script(&root, &slot, &id, "malformed-pgid-tomb"),
        b"",
    );
    assert_eq!(code, 0, "{out}");
    assert_eq!(parse_reclaim(&out), Reclaim::OwnerUnknown, "{out}");
    assert!(
        PathBuf::from(&slot).exists(),
        "a live payload lost its lease"
    );
    kill_group(pgid);
}

#[test]
fn a_permission_denied_liveness_probe_keeps_the_owner_lease() {
    let sandbox = Sandbox::new("eperm-pgid-reclaim");
    let root = sandbox.state_root();
    let probe_path = unknown_probe_path(&sandbox);
    let (id, slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'E');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::write(dir.join("status"), "lost\n").unwrap();
    let (out, code) = run_wire_with_path(
        &reclaim_slot_script(&root, &slot, &id, "eperm-pgid-tomb"),
        b"",
        Some(&probe_path),
    );
    assert_eq!(code, 0, "{out}");
    assert_eq!(parse_reclaim(&out), Reclaim::OwnerUnknown, "{out}");
    assert!(
        PathBuf::from(&slot).exists(),
        "an unknown probe freed a lease"
    );
    kill_group(pgid);
}

#[test]
fn a_prepublication_launching_record_cannot_be_reclaimed() {
    let sandbox = Sandbox::new("prepublication-reclaim");
    let root = sandbox.state_root();
    let id = job_id('L');
    let (claimed, code) = run_wire(&claim_slots_script(&root, &id, 1, 1), b"");
    assert_eq!(code, 0, "{claimed}");
    let slots = parse_claim(&claimed).unwrap();
    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("status"), "launching\n").unwrap();

    let (out, code) = run_wire(
        &reclaim_slot_script(&root, &slots[0], &id, "prepublication-tomb"),
        b"",
    );
    assert_eq!(code, 0, "{out}");
    assert_eq!(parse_reclaim(&out), Reclaim::NotLost, "{out}");
    assert!(
        PathBuf::from(&slots[0]).exists(),
        "launching lease was reclaimed"
    );
}

#[test]
fn a_published_launching_group_is_not_reported_lost() {
    let sandbox = Sandbox::new("published-launching-poll");
    let root = sandbox.state_root();
    let (id, _slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'Q');

    // The payload has published both real process-group ids, but publication
    // of `running` has not happened yet from this reader's point of view.
    // Liveness probes must remain visible while the status is still launching.
    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::write(dir.join("status"), "launching\n").unwrap();
    let report = poll(&root, std::slice::from_ref(&id));
    let observation = report.jobs.iter().find(|job| job.id == id).unwrap();
    assert_eq!(observation.status, JobStatus::Launching);
    assert_eq!(observation.pgid, Some(pgid));
    assert!(
        observation.group_alive,
        "the published payload group was hidden"
    );
    assert!(
        observation.supervisor_alive,
        "the published supervisor group was hidden"
    );
    assert_eq!(
        observation.reconcile(&report.boot_id),
        JobStatus::Launching,
        "a live group in the launch handoff became lost"
    );

    // An ambiguous probe must fail the poll rather than turn its false wire
    // booleans into Lost while the status is still launching.
    let probe_path = unknown_probe_path(&sandbox);
    let (_out, code) = run_wire_with_path(
        &poll_script(&root, std::slice::from_ref(&id), PollScope::Active),
        b"",
        Some(&probe_path),
    );
    assert_ne!(code, 0, "an unknown launch probe became a successful poll");

    kill_group(supervisor);
    kill_group(pgid);
}

#[test]
fn malformed_start_key_cannot_hide_missing_pgid_from_poll() {
    let sandbox = Sandbox::new("malformed-start-key-poll");
    let root = sandbox.state_root();
    let (id, _slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'V');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::remove_file(dir.join("pgid")).unwrap();
    std::fs::write(dir.join("start_key"), "garbage\n").unwrap();
    std::fs::write(dir.join("status"), "running\n").unwrap();
    let (_out, code) = run_wire(
        &poll_script(&root, std::slice::from_ref(&id), PollScope::Active),
        b"",
    );
    assert_ne!(
        code, 0,
        "malformed identity made missing liveness look like old-boot absence"
    );

    kill_group(pgid);
}

#[test]
fn running_malformed_start_keys_are_diagnosed_without_frame_injection() {
    let sandbox = Sandbox::new("malformed-start-key-running");
    let root = sandbox.state_root();
    let (id, slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'Y');
    let _groups = GroupGuard::new([supervisor, pgid]);
    let dir = PathBuf::from(root.job_dir(&id));

    let assert_unknown = |stdout: &str, code: i32| {
        assert_eq!(
            code, 75,
            "malformed key was treated as a healthy poll: {stdout:?}"
        );
        let report = PollReport::parse_complete(stdout).unwrap();
        let observation = report.jobs.iter().find(|job| job.id == id).unwrap();
        assert_eq!(observation.status, JobStatus::Running);
        assert_eq!(
            observation.liveness_error.as_deref(),
            Some("malformed_start_key")
        );
        assert!(observation.group_alive && observation.supervisor_alive);
        assert!(observation.status.holds_slots());
        assert_eq!(observation.reconcile(&report.boot_id), JobStatus::Running);
        assert!(
            PathBuf::from(&slot).exists(),
            "unknown liveness released the lease"
        );
    };

    for raw in [
        "123\n",
        "boot 18446744073709551616\n",
        "boot\t1\n",
        "boot\n1\n",
    ] {
        std::fs::write(dir.join("start_key"), raw).unwrap();
        let (stdout, code) = run_wire(
            &poll_script(&root, std::slice::from_ref(&id), PollScope::Active),
            b"",
        );
        assert!(!stdout.contains(raw.trim_end()));
        assert_unknown(&stdout, code);
    }

    std::fs::remove_file(dir.join("start_key")).unwrap();
    let (stdout, code) = run_wire(
        &poll_script(&root, std::slice::from_ref(&id), PollScope::Active),
        b"",
    );
    assert_unknown(&stdout, code);
}

#[test]
fn malformed_start_key_cannot_reclaim_a_missing_pgid() {
    let sandbox = Sandbox::new("malformed-start-key-reclaim");
    let root = sandbox.state_root();
    let (id, slot, pgid, supervisor) = start_live_slot_job(&sandbox, 'W');
    kill_group(supervisor);

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::remove_file(dir.join("pgid")).unwrap();
    std::fs::write(dir.join("start_key"), "garbage\n").unwrap();
    std::fs::write(dir.join("status"), "lost\n").unwrap();
    let (out, code) = run_wire(
        &reclaim_slot_script(&root, &slot, &id, "malformed-start-key-tomb"),
        b"",
    );
    assert_eq!(code, 0, "{out}");
    assert_eq!(parse_reclaim(&out), Reclaim::OwnerUnknown, "{out}");
    assert!(
        PathBuf::from(&slot).exists(),
        "malformed identity freed a live owner's lease"
    );

    kill_group(pgid);
}

#[test]
fn a_terminal_poll_remains_readable_after_liveness_markers_disappear() {
    let sandbox = Sandbox::new("terminal-missing-markers");
    let root = sandbox.state_root();
    let id = job_id('T');
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["true".to_owned()]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (out, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{out}");
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );

    let dir = PathBuf::from(root.job_dir(&id));
    std::fs::remove_file(dir.join("pgid")).unwrap();
    std::fs::remove_file(dir.join("supervisor_pgid")).unwrap();
    let report = poll(&root, std::slice::from_ref(&id));
    let observation = report.jobs.iter().find(|job| job.id == id).unwrap();
    assert_eq!(observation.status, JobStatus::Exited(0));
    assert_eq!(observation.reconcile(&report.boot_id), JobStatus::Exited(0));
}

#[test]
fn a_job_runs_detached_and_records_its_own_outcome() {
    let sandbox = Sandbox::new("basic");
    let root = sandbox.state_root();
    let id = job_id('B');
    let release = sandbox.home.join("release-basic");
    let _release = ReleaseOnDrop(release.clone());

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            format!(
                "echo starting; while [ ! -e '{}' ]; do sleep 0.01; done; echo 'result: 0.42'; exit 7",
                release.display()
            ),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;

    let rendered = launch(&spec).unwrap();
    let (stdout, code, submit_time) =
        run_wire_detached(&rendered.script, &rendered.stdin, &release);

    assert_eq!(code, 0, "launch failed: {stdout}");
    assert_eq!(stdout.trim(), format!("job_id={id}"));

    // The release file keeps the payload alive while proving launch returned.
    assert!(submit_time < Duration::from_secs(5));
    assert_running_release_gate(&root, &id, &release);
    std::fs::write(&release, "release").unwrap();

    let status = await_terminal(&root, &id, Duration::from_secs(20));
    assert_eq!(status, JobStatus::Exited(7));

    let dir = PathBuf::from(root.job_dir(&id));
    assert_eq!(read(&dir, "stdout.log"), "starting\nresult: 0.42");
    // Extracted after exit from a bounded tail, never through a pipeline on the
    // payload — a pipeline makes `$?` the filter's status, and on dash, which
    // is `/bin/sh` on Debian and Ubuntu, every job would record exited:0.
    assert_eq!(read(&dir, "result_line"), "result: 0.42");
    assert!(!read(&dir, "started_at").is_empty());
    assert!(!read(&dir, "ended_at").is_empty());
    assert_eq!(
        read(&dir, "cmd"),
        format!(
            r#"["sh","-c","echo starting; while [ ! -e '{}' ]; do sleep 0.01; done; echo 'result: 0.42'; exit 7"]"#,
            release.display()
        )
    );

    // Terminal jobs leave the index, so a host with thousands of finished jobs
    // costs one poll the same as a host with none.
    assert!(!PathBuf::from(root.active_entry(&id)).exists());
}

#[test]
fn a_detached_job_journal_is_versioned_private_and_env_free() {
    let sandbox = Sandbox::new("detached-journal");
    let root = sandbox.state_root();
    let id = job_id('R');
    let release = sandbox.home.join("release-journal");
    let _release = ReleaseOnDrop(release.clone());
    let secret = "journal-only-secret-$(touch should-not-run)";

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            format!(
                "while [ ! -e '{}' ]; do sleep 0.01; done",
                release.display()
            ),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    spec.env
        .insert("JOURNAL_SECRET".to_owned(), secret.to_owned());

    let rendered = launch(&spec).unwrap();
    let (out, code, _) = run_wire_detached(&rendered.script, &rendered.stdin, &release);
    assert_eq!(code, 0, "{out}");

    let dir = PathBuf::from(root.job_dir(&id));
    assert_running_release_gate(&root, &id, &release);
    let events = dir.join("events.jsonl");
    assert_initial_journal(&events, &id, secret);

    std::fs::write(&release, "release").unwrap();
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );
    let final_events = std::fs::read_to_string(&events).unwrap();
    assert!(
        !final_events.contains(secret),
        "environment leaked after terminal write"
    );
    let mut event_names = BTreeSet::new();
    for line in final_events.lines() {
        let value: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(value["schema"], "spacedeck/lifecycle-v1");
        assert_eq!(value["job_id"], id.to_string());
        assert!(
            value.get("env").is_none(),
            "journal record carried environment"
        );
        event_names.insert(value["event"].as_str().unwrap().to_owned());
    }
    assert_eq!(
        event_names,
        BTreeSet::from([
            "controller_ready".to_owned(),
            "payload_drained".to_owned(),
            "payload_started".to_owned(),
            "status_written".to_owned(),
            "supervisor_started".to_owned(),
        ]),
        "concurrent detached journal writers lost an event"
    );
    let mode = std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(&events).unwrap());
    assert_eq!(
        mode & 0o777,
        0o600,
        "terminal journal write changed privacy"
    );
}

#[test]
fn terminal_status_survives_a_detached_journal_write_failure() {
    let sandbox = Sandbox::new("detached-journal-failure");
    let root = sandbox.state_root();
    let id = job_id('S');
    let release = sandbox.home.join("release-journal-failure");
    let _release = ReleaseOnDrop(release.clone());
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            format!(
                "while [ ! -e '{}' ]; do sleep 0.01; done; exit 7",
                release.display()
            ),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (out, code, _) = run_wire_detached(&rendered.script, &rendered.stdin, &release);
    assert_eq!(code, 0, "{out}");

    let dir = PathBuf::from(root.job_dir(&id));
    let status_deadline = Instant::now() + Duration::from_secs(10);
    while read(&dir, "status") != "running" {
        assert!(
            Instant::now() < status_deadline,
            "detached job never reached running before journal fault"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !release.exists(),
        "payload passed its release gate before journal fault"
    );

    // A directory cannot accept the append redirection used by the journal.
    // The helper deliberately ignores that failure; terminal status remains
    // the authoritative lifecycle record and must still publish the payload's
    // real exit code.
    let events = dir.join("events.jsonl");
    std::fs::remove_file(&events).unwrap();
    std::fs::create_dir(&events).unwrap();
    std::fs::write(&release, "release").unwrap();
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(7),
        "journal failure obscured terminal status"
    );
    assert!(events.is_dir(), "journal fault fixture was not retained");
    assert_eq!(read(&dir, "status"), "exited:7");
}

#[test]
fn detached_journal_retention_stays_bounded() {
    let sandbox = Sandbox::new("detached-journal-retention");
    let root = sandbox.state_root();
    let id = job_id('Z');
    let release = sandbox.home.join("release-journal-retention");
    let _release = ReleaseOnDrop(release.clone());
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            format!(
                "while [ ! -e '{}' ]; do sleep 0.01; done",
                release.display()
            ),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (out, code, _) = run_wire_detached(&rendered.script, &rendered.stdin, &release);
    assert_eq!(code, 0, "{out}");

    let dir = PathBuf::from(root.job_dir(&id));
    let status_deadline = Instant::now() + Duration::from_secs(10);
    while read(&dir, "status") != "running" {
        assert!(
            Instant::now() < status_deadline,
            "detached job never reached running before retention fixture"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !release.exists(),
        "payload passed its release gate before retention fixture"
    );

    let events = dir.join("events.jsonl");
    let record = format!(
        "{{\"schema\":\"spacedeck/lifecycle-v1\",\"event\":\"fixture\",\"job_id\":\"{id}\"}}\n"
    );
    let cap = usize::try_from(spacedeck_core::job::LIFECYCLE_EVENT_CAP_BYTES).unwrap();
    let mut oversized = String::new();
    while oversized.len() <= cap + record.len() {
        oversized.push_str(&record);
    }
    std::fs::write(&events, oversized).unwrap();

    std::fs::write(&release, "release").unwrap();
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );
    let retained = std::fs::read_to_string(&events).unwrap();
    assert!(
        retained.len() <= cap,
        "lifecycle journal exceeded its byte cap: {}",
        retained.len()
    );
    assert!(
        retained.contains("\"event\":\"status_written\""),
        "retention dropped the terminal journal event"
    );
}

#[test]
fn the_environment_arrives_as_data_and_never_as_code() {
    let sandbox = Sandbox::new("env");
    let root = sandbox.state_root();
    let id = job_id('C');
    let canary = sandbox.home.join("canary");

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "printf '%s|%s' \"$SECRET\" \"$MULTILINE\"".to_owned(),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    spec.env.insert(
        "SECRET".to_owned(),
        format!("$(touch {}) 'quoted' \"double\"", canary.display()),
    );
    spec.env
        .insert("MULTILINE".to_owned(), "one\ntwo\n".to_owned());

    let rendered = launch(&spec).unwrap();
    // The value is not in the command string, which becomes a world-readable
    // /proc/<pid>/cmdline on the target.
    assert!(!rendered.script.contains("quoted"));
    let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{stdout}");

    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );
    let dir = PathBuf::from(root.job_dir(&id));
    assert_eq!(
        std::fs::read_to_string(dir.join("stdout.log")).unwrap(),
        format!(
            "$(touch {}) 'quoted' \"double\"|one\ntwo\n",
            canary.display()
        )
    );
    assert!(
        !canary.exists(),
        "the environment value was executed instead of assigned"
    );

    // The env file holds secrets and is the reason the launcher sets umask 077.
    let mode = std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(dir.join("env")).unwrap());
    assert_eq!(mode & 0o077, 0, "env file is group- or world-readable");
}

#[test]
fn an_environment_value_survives_whatever_its_base64_padding_is() {
    // The regression this exists for: the payload split each record with
    // `IFS='='`, and field splitting drops a single trailing delimiter — so
    // every value whose length is not a multiple of three arrived with its
    // base64 padding removed. GNU `base64 -d` emits the decoded bytes before it
    // complains, which is the only reason the suite stayed green; a decoder
    // that fails cleanly would have turned those values into empty strings,
    // and the channel exists to carry secrets.
    //
    // One value per residue class, so the case that broke cannot be the case
    // nobody covers: length % 3 of 0, 1 and 2 produce zero, two and one `=`.
    let cases = [
        ("PAD_NONE", "abc"),         // YWJj      — no padding
        ("PAD_ONE", "ab"),           // YWI=      — one
        ("PAD_TWO", "a"),            // YQ==      — two
        ("PAD_LONG", "hello there"), // aGVsbG8gdGhlcmU= — one, on a longer value
        ("PAD_EQUALS", "k=v=w"),     // a value that contains the delimiter itself
    ];

    let sandbox = Sandbox::new("padding");
    let root = sandbox.state_root();
    let id = job_id('P');

    let print = cases
        .iter()
        .map(|(name, _)| format!("printf '%s\\n' \"${name}\""))
        .collect::<Vec<_>>()
        .join("; ");
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), print]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    for (name, value) in cases {
        spec.env.insert(name.to_owned(), value.to_owned());
    }

    // A decoder that refuses malformed input, which is what every base64 other
    // than GNU's is entitled to be. Without it this test passes against the
    // defect it exists to catch.
    let bin = sandbox.home.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let shim = bin.join("base64");
    install_executable(
        &shim,
        "#!/bin/sh\n\
         # Strict base64: refuse input whose length is not a multiple of four,\n\
         # rather than decoding what can be decoded and complaining afterwards.\n\
         if [ \"$1\" = -d ] || [ \"$1\" = -D ]; then\n\
         \x20 SD_IN=$(cat)\n\
         \x20 SD_LEN=${#SD_IN}\n\
         \x20 if [ $((SD_LEN % 4)) -ne 0 ]; then\n\
         \x20   echo 'strict base64: invalid input' >&2; exit 1\n\
         \x20 fi\n\
         \x20 printf %s \"$SD_IN\" | /usr/bin/base64 -d\n\
         else\n\
         \x20 exec /usr/bin/base64 \"$@\"\n\
         fi\n",
    );

    let rendered = launch(&spec).unwrap();
    let (stdout, code) = run_wire_with_path(&rendered.script, &rendered.stdin, Some(&bin));
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );

    let dir = PathBuf::from(root.job_dir(&id));
    let expected = cases.iter().fold(String::new(), |mut acc, (_, value)| {
        acc.push_str(value);
        acc.push('\n');
        acc
    });
    assert_eq!(
        std::fs::read_to_string(dir.join("stdout.log")).unwrap(),
        expected,
        "an environment value did not survive the stdin channel"
    );
}

#[test]
fn a_job_that_finishes_is_never_reported_as_vanished() {
    // A poll answers with a status and with liveness, and `reconcile` reads
    // them as one snapshot. They are not one: the script gathers them in
    // sequence, so an ordering that samples the status first can pair a stale
    // `running` with a group and supervisor that have since gone — which is
    // the definition of `lost`. The exit code is discarded and, because `lost`
    // is terminal, the client stops looking.
    //
    // Short jobs polled without pause is the shape that provokes it: every
    // poll lands somewhere in the job's brief life, including in the window.
    for round in 0..12 {
        let sandbox = Sandbox::new(&format!("never-lost-{round}"));
        let root = sandbox.state_root();
        let id = job_id('N');

        let mut spec = LaunchSpec::new(
            root.clone(),
            id.clone(),
            RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), "exit 3".to_owned()]),
            meta(&id, Vec::new()),
        );
        spec.log_cap_bytes = 0;
        let rendered = launch(&spec).unwrap();
        let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
        assert_eq!(code, 0, "{stdout}");

        // No sleep between polls, so the window is sampled as often as the
        // machine allows.
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut last = JobStatus::Launching;
        while Instant::now() < deadline {
            let report = poll(&root, std::slice::from_ref(&id));
            if let Some(observation) = report.jobs.iter().find(|j| j.id == id) {
                last = observation.reconcile(&report.boot_id);
                if last.is_terminal() {
                    break;
                }
            }
        }
        assert_eq!(
            last,
            JobStatus::Exited(3),
            "round {round}: a job that exited 3 was reported as {last}"
        );
    }
}

#[test]
fn the_result_line_and_the_payload_path_both_reach_the_client() {
    // Two inventory keys that were in the schema from the start and read by
    // nothing.
    //
    // `result_line` is the ecosystem convention for reporting an objective on
    // the last stdout line — optimizer reads one, trainer writes `checkpoint: …`. 03
    // says it is "surfaced as `result_line` in `job --json` and in the MCP
    // `job_status` return". The supervisor extracted it, wrote the file, and no
    // client ever opened it.
    //
    // `path` exists because jobs run under `sh -c`, which sources no rc file,
    // so a payload gets whatever `PATH` sshd handed the login shell. On a host
    // whose tools are in `~/.cargo/bin` that is the difference between running
    // and `command not found`.
    let sandbox = Sandbox::new("outcome");
    let root = sandbox.state_root();
    let id = job_id('O');

    let bin = sandbox.home.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let tool = bin.join("only-on-this-path");
    install_executable(
        &tool,
        "#!/bin/sh
echo tool-ran
",
    );

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            // The tool is only findable through the configured PATH, and the
            // last non-empty line is what the result line must be — with a
            // blank line after it, because "last line" and "last non-empty
            // line" are not the same thing.
            "only-on-this-path; echo 'result: 0.9917'; echo".to_owned(),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    spec.path = Some(format!("{}:/usr/bin:/bin", bin.display()));

    let rendered = launch(&spec).unwrap();
    let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );

    let dir = PathBuf::from(root.job_dir(&id));
    assert_eq!(
        read(&dir, "stdout.log"),
        "tool-ran
result: 0.9917",
        "the configured PATH did not reach the payload"
    );

    // And the client can read it back, which is the half that was missing.
    let (stdout, code) = run_wire(&outcome_script(&root, &id), b"");
    assert_eq!(code, 0, "{stdout}");
    let outcome = parse_outcome(&stdout, &id);
    assert_eq!(outcome.result_line.as_deref(), Some("result: 0.9917"));
    assert!(outcome.started_at.is_some());
    assert!(outcome.ended_at.is_some());
}

#[test]
fn the_lifecycle_journal_reads_back_in_order_through_the_outcome_read() {
    // The controller and supervisor have written `events.jsonl` since that change, and
    // no reader existed: an agent doing a post-mortem had the marker
    // files and no order of what happened. The journal rides on the same exec
    // as the result line, so reading it costs a face nothing extra.
    let sandbox = Sandbox::new("journal");
    let root = sandbox.state_root();
    let id = job_id('J');

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), "true".to_owned()]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );

    let (stdout, code) = run_wire(&outcome_script(&root, &id), b"");
    assert_eq!(code, 0, "{stdout}");
    let outcome = parse_outcome(&stdout, &id);
    let journal = &outcome.events;
    assert_eq!(journal.skipped, 0, "{journal:?}");
    let names: Vec<&str> = journal.events.iter().map(|e| e.event.as_str()).collect();
    assert!(
        journal
            .events
            .iter()
            .all(|e| e.schema == spacedeck_core::job::LIFECYCLE_EVENT_SCHEMA),
        "{journal:?}"
    );
    // The supervisor starts before it forks the payload, and the status is
    // written after the payload is gone: that order is the whole point of the
    // journal. The controller's own events (`controller_ready`,
    // `payload_drained`) come from a concurrent process and are only required
    // to be present.
    let position = |name: &str| {
        names
            .iter()
            .position(|n| *n == name)
            .unwrap_or_else(|| panic!("no {name} in {names:?}"))
    };
    assert!(
        position("supervisor_started") < position("payload_started"),
        "{names:?}"
    );
    assert!(
        position("payload_started") < position("status_written"),
        "{names:?}"
    );
    assert!(names.contains(&"controller_ready"), "{names:?}");
    assert!(names.contains(&"payload_drained"), "{names:?}");
    // Every writer went through the bounded append, so the journal itself is
    // under the cap the target trims to.
    assert!(journal.events.len() <= spacedeck_core::job::LIFECYCLE_EVENT_CAP_LINES);
    // And nothing in it moved the truth: the status file still says what
    // happened.
    assert_eq!(
        read(&PathBuf::from(root.job_dir(&id)), "status"),
        "exited:0"
    );
}

#[test]
fn pruning_removes_finished_jobs_and_never_a_live_one() {
    // The architecture says job dirs "older than a retention window are garbage-collected on
    // next contact", and nothing collected anything — so a target kept every
    // job it had ever run, logs and all, and each directory holds the
    // mode-0600 `env` file. A forwarded secret sat at rest indefinitely, on
    // every machine, with the architecture's own caveat bounding that exposure by a window
    // that did not exist.
    let sandbox = Sandbox::new("prune");
    let root = sandbox.state_root();
    let old = job_id('X');
    let live = job_id('Y');

    // One job that finishes, and one that is still running.
    for (id, argv) in [(&old, "exit 0"), (&live, "sleep 120")] {
        let mut spec = LaunchSpec::new(
            root.clone(),
            id.clone(),
            RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), argv.to_owned()]),
            meta(id, Vec::new()),
        );
        spec.log_cap_bytes = 0;
        let (stdout, code) = run_wire(&launch(&spec).unwrap().script, b"");
        assert_eq!(code, 0, "{stdout}");
    }
    assert_eq!(
        await_terminal(&root, &old, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );

    let finished = PathBuf::from(root.job_dir(&old));
    let running = PathBuf::from(root.job_dir(&live));

    // Nothing is old enough yet, so a prune with a one-day window removes
    // nothing at all — including the job that has finished.
    let (stdout, code) = run_wire(&prune_script(&root, 1), b"");
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(parse_prune(&stdout), 0);
    assert!(finished.exists());

    // Age the finished job past the window by backdating the `ended` file the
    // supervisor wrote, which is the file the check reads.
    let ended = finished.join("ended");
    assert!(ended.exists(), "the supervisor did not mark the job ended");
    let two_days_ago = std::time::SystemTime::now() - Duration::from_secs(2 * 86_400 + 60);
    let file = std::fs::File::options().write(true).open(&ended).unwrap();
    file.set_modified(two_days_ago).unwrap();

    let (stdout, code) = run_wire(&prune_script(&root, 1), b"");
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(parse_prune(&stdout), 1, "the finished job was not pruned");
    assert!(!finished.exists(), "the finished job's directory survived");

    // And the running one is untouched, whatever its age: it has no `ended`
    // file and it is still in the active index, and either alone is enough.
    assert!(running.exists(), "a live job's directory was removed");
    assert!(PathBuf::from(root.active_entry(&live)).exists());

    if let Ok(pgid) = read(&running, "pgid").parse::<u32>() {
        kill_group(pgid);
    }
}

#[test]
fn a_cancelled_job_still_records_an_outcome() {
    let sandbox = Sandbox::new("cancel");
    let root = sandbox.state_root();
    let id = job_id('D');

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        // `sh -c` wrapping a sleep is the shape that used to escape a naive
        // cancel: killing the leader left the sleep behind. The group kill is
        // what fixes it.
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "sleep 300".to_owned(),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{stdout}");

    // Wait for the payload to publish its pgid.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut pgid = None;
    while Instant::now() < deadline && pgid.is_none() {
        pgid = poll(&root, &[])
            .jobs
            .iter()
            .find(|j| j.id == id)
            .and_then(|j| j.pgid);
        std::thread::sleep(Duration::from_millis(50));
    }
    let pgid = pgid.expect("the payload never recorded a pgid");

    // The pre-controller `cancel_script` recipe is gone. Production
    // cancels by handing the launch-owned controller a frame through
    // `jobs::controller_cancel_script`; this test pins the supervisor's half
    // of that contract, so it publishes the same frame directly.
    let dir = PathBuf::from(root.job_dir(&id));
    request_cancel(&dir, &id, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline
        && !matches!(
            read(&dir, "controller_state").as_str(),
            "terminated" | "killed"
        )
    {
        std::thread::sleep(Duration::from_millis(50));
    }
    let state = read(&dir, "controller_state");
    assert!(
        matches!(state.as_str(), "terminated" | "killed"),
        "controller_state={state}"
    );

    // `killed`, not `exited:143`: the supervisor saw a cancel in flight and
    // said so. Getting here at all is the two-session recipe working — a
    // single-session status writer would have been in the group that was just
    // destroyed, and the job would be pinned `running` forever.
    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Killed
    );
    assert!(!group_alive(pgid), "the process group survived the cancel");
}

#[test]
fn a_job_whose_leader_exits_keeps_its_slot_until_the_group_drains() {
    // The case. `train.sh` ending in `tensorboard --logdir . &` outlives
    // its leader; a supervisor that released on `wait` would free a busy card
    // and mark the job terminal, which also makes the survivor uncancellable.
    let sandbox = Sandbox::new("group");
    let root = sandbox.state_root();
    let id = job_id('E');

    let (claim, code) = run_wire(&claim_slots_script(&root, &id, 1, 4), b"");
    assert_eq!(code, 0, "{claim}");
    let slots = parse_claim(&claim).expect("a free slot on an empty host");
    assert_eq!(slots.len(), 1);

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "sleep 3 & exit 0".to_owned(),
        ]),
        meta(&id, slots.clone()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    let (out, code) = run_wire(&rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "{out}");

    // A second and a half in: the leader is long gone, the background sleep is
    // not, and the job must still be running with its lease held.
    std::thread::sleep(Duration::from_millis(1500));
    let report = poll(&root, &[]);
    let observation = report
        .jobs
        .iter()
        .find(|j| j.id == id)
        .expect("the job left the index while its group was alive");
    assert!(
        observation.group_alive,
        "group liveness missed the survivor"
    );
    assert_eq!(observation.reconcile(&report.boot_id), JobStatus::Running);
    assert!(
        PathBuf::from(&slots[0]).exists(),
        "the slot was released while the group was alive"
    );

    assert_eq!(
        await_terminal(&root, &id, Duration::from_secs(20)),
        JobStatus::Exited(0)
    );
    assert!(
        !PathBuf::from(&slots[0]).exists(),
        "the slot was not released after the group drained"
    );
}

#[test]
fn a_slot_can_be_claimed_once() {
    let sandbox = Sandbox::new("slots");
    let root = sandbox.state_root();

    let (first, _) = run_wire(&claim_slots_script(&root, &job_id('F'), 2, 2), b"");
    assert_eq!(parse_claim(&first).unwrap().len(), 2);

    // A second client, with no knowledge of the first, finds the host full.
    // Client-local counting would have handed out the same two slots twice.
    let (second, _) = run_wire(&claim_slots_script(&root, &job_id('G'), 1, 2), b"");
    assert_eq!(parse_claim(&second), None);
    assert!(second.contains("held=0"), "{second}");
}

#[test]
fn a_partial_claim_is_given_back_rather_than_held() {
    let sandbox = Sandbox::new("partial");
    let root = sandbox.state_root();

    let (first, _) = run_wire(&claim_slots_script(&root, &job_id('H'), 1, 2), b"");
    assert_eq!(parse_claim(&first).unwrap().len(), 1);

    // Asking for two on a host with one free must leave nothing behind: a job
    // holding half its slots is a deadlock waiting for a second such job.
    let (second, _) = run_wire(&claim_slots_script(&root, &job_id('J'), 2, 2), b"");
    assert_eq!(parse_claim(&second), None);

    let (third, _) = run_wire(&claim_slots_script(&root, &job_id('K'), 1, 2), b"");
    assert_eq!(
        parse_claim(&third).unwrap().len(),
        1,
        "the failed claim leaked a slot"
    );
}

#[test]
fn a_record_from_another_boot_reconciles_as_lost_without_a_signal() {
    // The cancel-side boot guard moved into `jobs::controller_cancel_script`
    // with the design and is pinned there; the pre-controller recipe this test used
    // to drive is removed by What remains here is the read side: a
    // record whose start key names another boot reconciles as `lost`, and
    // nothing in that path signals the recycled number.
    let sandbox = Sandbox::new("reboot");
    let root = sandbox.state_root();
    let id = job_id('L');

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sleep".to_owned(), "300".to_owned()]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    run_wire(&rendered.script, &rendered.stdin);

    let dir = PathBuf::from(root.job_dir(&id));
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && !dir.join("start_key").exists() {
        std::thread::sleep(Duration::from_millis(50));
    }

    // Forge the boot id the payload recorded. This is what a reboot looks like
    // from the client's side, and without the guard the next cancel sends
    // SIGKILL to whatever now owns that recycled pgid — someone else's work.
    let key = read(&dir, "start_key");
    let ticks = key.split_once(' ').unwrap().1.to_owned();
    std::fs::write(dir.join("start_key"), format!("a-previous-boot {ticks}\n")).unwrap();

    let pgid = read(&dir, "pgid").parse::<u32>().unwrap();

    // Whatever holds that pgid today, it is not this job.
    let report = poll(&root, &[]);
    let observation = report.jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(observation.reconcile("a-different-boot"), JobStatus::Lost);
    assert!(group_alive(pgid), "a read-side poll signalled the group");

    // Clean up the group nobody signalled. KILL rather than TERM: the
    // controller ignores TERM by design and would otherwise outlive the test.
    kill_group(pgid);
}

/// Whether any process still carries `pgid`.
///
/// Deliberately the shell's `kill` builtin and not `/bin/kill`: util-linux's
/// external `kill` answers `0` for `kill -0 -<pgid>` on a group that does not
/// exist, which reads as "alive" and would make this helper agree with any
/// implementation at all. The generated scripts run under `sh`, where `kill` is
/// a POSIX builtin and returns the truth.
fn group_alive(pgid: u32) -> bool {
    Command::new("sh")
        .arg("-c")
        .arg(format!("kill -0 -{pgid}"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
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
