//! Real target-side lifecycle evidence for the bounded log watcher.
//!
//! The launch recipe is generated text, so this test executes the same wire
//! form a target receives. It covers both sessions, capped and uncapped logs,
//! controller cancellation and vanished directories. Every observed process
//! is identified through `/proc`; cleanup waits naturally and never signals a
//! guessed process group.

#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#![allow(
    clippy::fn_params_excessive_bools,
    clippy::struct_excessive_bools,
    clippy::too_many_arguments
)]

use std::collections::BTreeMap;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{panic, thread};

use serde::{Deserialize, Serialize};
use spacedeck_core::job::{JobId, JobMeta, StateRoot};
use spacedeck_core::launch::{LaunchSpec, claim_slots_script, launch, parse_claim};
use spacedeck_core::manifest::RenderedCommand;
use spacedeck_core::render::WireCommand;
use std::fs::Permissions;
use std::{fs, process};

const PROMPT_BOUND: Duration = Duration::from_secs(5);
const NATURAL_BOUND: Duration = Duration::from_secs(35);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProcessIdentity {
    pid: u32,
    ppid: u32,
    pgrp: u32,
    session: u32,
    start_time_ticks: u64,
    cmdline: String,
    wchan: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct CleanupEvidence {
    groups: BTreeMap<String, Vec<ProcessIdentity>>,
    controller: Option<ProcessIdentity>,
    all_empty: bool,
}

#[derive(Debug, Serialize)]
struct CaseEvidence {
    kind: String,
    cap_bytes: u64,
    setsid_wait: bool,
    job_id: String,
    state_root: String,
    groups: BTreeMap<String, u32>,
    controller_pid: u32,
    launch_script_has_watcher: bool,
    watcher_seen_before_event: bool,
    controller_before_event: Option<ProcessIdentity>,
    pre_event_members: BTreeMap<String, Vec<ProcessIdentity>>,
    terminal_status: Option<String>,
    controller_state: Option<String>,
    post_event_members: BTreeMap<String, Vec<ProcessIdentity>>,
    controller_after_event: Option<ProcessIdentity>,
    promptly_empty: bool,
    naturally_empty: bool,
    active_present_after: bool,
    slots_claimed: usize,
    slots_released: Option<bool>,
    directory_present_after: bool,
    cleanup: CleanupEvidence,
}

#[derive(Debug, Serialize)]
struct EvidenceReport {
    boot_id: String,
    environment: BTreeMap<String, String>,
    sentinels_before: BTreeMap<String, String>,
    sentinels_after: BTreeMap<String, String>,
    cases: Vec<CaseEvidence>,
}

struct Packet {
    root: PathBuf,
    target: PathBuf,
    env: BTreeMap<String, String>,
    sentinels: Vec<(PathBuf, Vec<u8>)>,
}

impl Packet {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-log-watcher-lifecycle-{}-{nonce}",
            process::id()
        ));
        private_dir(&root);

        let env_root = root.join("environment");
        private_dir(&env_root);
        let names = [
            ("HOME", "home"),
            ("XDG_CONFIG_HOME", "xdg-config"),
            ("XDG_STATE_HOME", "xdg-state"),
            ("XDG_CACHE_HOME", "xdg-cache"),
            ("XDG_DATA_HOME", "xdg-data"),
            ("XDG_RUNTIME_DIR", "xdg-runtime"),
            ("TMPDIR", "tmp"),
        ];
        let mut env = BTreeMap::new();
        for (name, suffix) in names {
            let path = env_root.join(suffix);
            private_dir(&path);
            env.insert(name.to_owned(), path.to_string_lossy().into_owned());
        }
        env.insert("PATH".to_owned(), "/usr/bin:/bin".to_owned());
        env.insert("LANG".to_owned(), "C.UTF-8".to_owned());
        env.insert("LC_ALL".to_owned(), "C.UTF-8".to_owned());
        env.insert("TZ".to_owned(), "UTC".to_owned());
        env.insert("USER".to_owned(), "spacedeck-test".to_owned());

        let target = root.join("target-state");
        private_dir(&target);
        let driver_state = PathBuf::from(env["XDG_STATE_HOME"].clone()).join("spacedeck");
        private_dir(&driver_state);
        let sentinels = [
            ("audit.jsonl", b"audit-sentinel\n".to_vec()),
            ("usage.tsv", b"usage-sentinel\n".to_vec()),
            ("ledger.jsonl", b"ledger-sentinel\n".to_vec()),
        ]
        .into_iter()
        .map(|(name, bytes)| {
            let path = driver_state.join(name);
            private_file(&path, &bytes);
            (path, bytes)
        })
        .collect();
        Self {
            root,
            target,
            env,
            sentinels,
        }
    }

    fn apply_env(&self, command: &mut Command) {
        command.env_clear();
        for (name, value) in &self.env {
            command.env(name, value);
        }
    }

    fn write<T: Serialize>(&self, name: &str, value: &T) {
        private_file(
            &self.root.join(name),
            &serde_json::to_vec_pretty(value).expect("serialize evidence"),
        );
    }

    fn sentinel_snapshot(&self) -> BTreeMap<String, String> {
        self.sentinels
            .iter()
            .map(|(path, _)| {
                (
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    String::from_utf8_lossy(&fs::read(path).expect("read sentinel")).into(),
                )
            })
            .collect()
    }

    fn verify_sentinels(&self) {
        for (path, expected) in &self.sentinels {
            assert_eq!(
                &fs::read(path).expect("sentinel disappeared"),
                expected,
                "sentinel changed: {}",
                path.display()
            );
        }
    }
}

fn private_dir(path: &Path) {
    fs::create_dir_all(path).expect("create private directory");
    fs::set_permissions(path, Permissions::from_mode(0o700)).expect("make directory private");
}

fn private_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("write private file");
    fs::set_permissions(path, Permissions::from_mode(0o600)).expect("make file private");
}

fn job_id(suffix: char) -> JobId {
    JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTT{suffix}A")).expect("job id")
}

fn meta(id: &JobId, cap_bytes: u64, slots: Vec<String>) -> JobMeta {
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
        owner: "log-watcher-test".to_owned(),
        submitted_at: "2026-09-27T00:00:00Z".to_owned(),
        slots,
        log_cap_bytes: cap_bytes,
        axes: BTreeMap::new(),
    }
}

fn spec(
    root: &StateRoot,
    id: &JobId,
    cap_bytes: u64,
    slots: Vec<String>,
    setsid_wait: bool,
    payload: &str,
) -> LaunchSpec {
    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sh".to_owned(), "-c".to_owned(), payload.to_owned()]),
        meta(id, cap_bytes, slots),
    );
    spec.log_cap_bytes = cap_bytes;
    spec.setsid_wait = setsid_wait;
    spec
}

fn run_wire(packet: &Packet, script: &str, stdin: &[u8]) -> (String, i32) {
    let wire = WireCommand::default().render(script);
    let mut command = Command::new("sh");
    packet.apply_env(&mut command);
    let mut child = command
        .arg("-c")
        .arg(wire)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn launch wire");
    child
        .stdin
        .as_mut()
        .expect("launch stdin")
        .write_all(stdin)
        .expect("write launch stdin");
    drop(child.stdin.take());
    let output = child.wait_with_output().expect("wait launch wire");
    if !output.status.success() {
        eprintln!("launch stderr: {}", String::from_utf8_lossy(&output.stderr));
    }
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        output.status.code().unwrap_or(-1),
    )
}

fn parse_proc_stat(raw: &str) -> Option<(u32, u32, u32, u64)> {
    let close = raw.rfind(')')?;
    let fields: Vec<_> = raw.get(close + 2..)?.split_whitespace().collect();
    // `fields[0]` is state (field 3 in procfs), followed by ppid, pgrp,
    // session; starttime is field 22, hence index 19 from this slice.
    Some((
        fields.get(1)?.parse().ok()?,
        fields.get(2)?.parse().ok()?,
        fields.get(3)?.parse().ok()?,
        fields.get(19)?.parse().ok()?,
    ))
}

fn process_identity(pid: u32) -> Option<ProcessIdentity> {
    let proc = PathBuf::from("/proc").join(pid.to_string());
    let stat = fs::read_to_string(proc.join("stat")).ok()?;
    let (parent_pid, process_group, session, start_time_ticks) = parse_proc_stat(&stat)?;
    let cmdline = fs::read(proc.join("cmdline"))
        .ok()
        .map(|bytes| {
            bytes
                .split(|byte| *byte == 0)
                .filter(|part| !part.is_empty())
                .map(|part| String::from_utf8_lossy(part).into_owned())
                .collect::<Vec<_>>()
                .join(" ")
        })
        .unwrap_or_default();
    let wchan = fs::read_to_string(proc.join("wchan"))
        .unwrap_or_default()
        .trim()
        .to_owned();
    Some(ProcessIdentity {
        pid,
        ppid: parent_pid,
        pgrp: process_group,
        session,
        start_time_ticks,
        cmdline,
        wchan,
    })
}

fn group_snapshot(pgid: u32) -> Vec<ProcessIdentity> {
    let mut members: Vec<_> = fs::read_dir("/proc")
        .expect("read proc")
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_string_lossy().parse::<u32>().ok())
        .filter_map(process_identity)
        .filter(|process| process.pgrp == pgid)
        .collect();
    members.sort_by_key(|process| process.pid);
    members
}

fn capture_groups(groups: &BTreeMap<String, u32>) -> BTreeMap<String, Vec<ProcessIdentity>> {
    groups
        .iter()
        .map(|(name, pgid)| (name.clone(), group_snapshot(*pgid)))
        .collect()
}

fn same_process(expected: &ProcessIdentity) -> Option<ProcessIdentity> {
    process_identity(expected.pid).filter(|actual| {
        actual.start_time_ticks == expected.start_time_ticks && actual.session == expected.session
    })
}

fn cleanup_empty(
    groups: &BTreeMap<String, u32>,
    controller: &ProcessIdentity,
    deadline: Instant,
) -> CleanupEvidence {
    let mut snapshots = capture_groups(groups);
    let mut controller_snapshot = same_process(controller);
    while Instant::now() < deadline {
        if snapshots.values().all(Vec::is_empty) && controller_snapshot.is_none() {
            return CleanupEvidence {
                groups: snapshots,
                controller: controller_snapshot,
                all_empty: true,
            };
        }
        thread::sleep(Duration::from_millis(50));
        snapshots = capture_groups(groups);
        controller_snapshot = same_process(controller);
    }
    CleanupEvidence {
        groups: snapshots,
        controller: controller_snapshot,
        all_empty: false,
    }
}

fn wait_for_numeric_until(path: &Path, deadline: Instant) -> Option<u32> {
    while Instant::now() < deadline {
        if let Ok(value) = fs::read_to_string(path)
            && let Ok(value) = value.trim().parse()
        {
            return Some(value);
        }
        thread::sleep(Duration::from_millis(20));
    }
    None
}

fn discover_cleanup_target(id: &JobId, dir: &Path) -> Option<CleanupTarget> {
    if !dir.is_dir() {
        return None;
    }
    let deadline = Instant::now() + PROMPT_BOUND;
    let supervisor = wait_for_numeric_until(&dir.join("supervisor_pgid"), deadline)?;
    let payload = wait_for_numeric_until(&dir.join("pgid"), deadline)?;
    let controller_pid = wait_for_numeric_until(&dir.join("controller_pgid"), deadline)?;
    let controller = loop {
        if Instant::now() >= deadline {
            return None;
        }
        if let Some(identity) = process_identity(controller_pid)
            && identity.cmdline.contains(dir.to_string_lossy().as_ref())
        {
            break identity;
        }
        thread::sleep(Duration::from_millis(20));
    };
    Some(CleanupTarget {
        id: id.clone(),
        dir: dir.to_path_buf(),
        groups: BTreeMap::from([
            ("payload".to_owned(), payload),
            ("supervisor".to_owned(), supervisor),
        ]),
        controller,
    })
}

fn recover_missing_job_dir(dir: &Path) -> bool {
    if dir.exists() || fs::create_dir(dir).is_err() {
        return false;
    }
    if fs::set_permissions(dir, Permissions::from_mode(0o700)).is_err() {
        let _ = fs::remove_dir(dir);
        return false;
    }
    let marker = dir.join("ended");
    if fs::write(&marker, []).is_err()
        || fs::set_permissions(&marker, Permissions::from_mode(0o600)).is_err()
    {
        let _ = fs::remove_dir_all(dir);
        return false;
    }
    true
}

fn wait_for_numeric(path: &Path, timeout: Duration) -> u32 {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(value) = fs::read_to_string(path)
            && let Ok(value) = value.trim().parse()
        {
            return value;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("marker did not become numeric: {}", path.display());
}

fn wait_for_process(pid: u32, timeout: Duration) -> ProcessIdentity {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(process) = process_identity(pid) {
            return process;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("controller process did not become observable: {pid}");
}

fn wait_for_status(path: &Path, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    let mut last = String::new();
    while Instant::now() < deadline {
        fs::read_to_string(path)
            .unwrap_or_default()
            .trim()
            .clone_into(&mut last);
        if last.starts_with("exited:") || last == "lost" || last == "killed" {
            return last;
        }
        thread::sleep(Duration::from_millis(25));
    }
    panic!("job did not reach terminal status: {last:?}");
}

fn wait_for_value(path: &Path, timeout: Duration, accepted: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + timeout;
    let mut last = String::new();
    while Instant::now() < deadline {
        fs::read_to_string(path)
            .unwrap_or_default()
            .trim()
            .clone_into(&mut last);
        if accepted(&last) {
            return last;
        }
        thread::sleep(Duration::from_millis(25));
    }
    last
}

fn wait_for_absent(path: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !path.exists() {
            return true;
        }
        thread::sleep(Duration::from_millis(25));
    }
    !path.exists()
}

fn has_sleep_30(members: &[ProcessIdentity]) -> bool {
    members.iter().any(|process| {
        let args: Vec<_> = process.cmdline.split_whitespace().collect();
        args.last().is_some_and(|last| *last == "30")
            && args.first().is_some_and(|first| first.ends_with("sleep"))
    })
}

struct Launched {
    id: JobId,
    root: StateRoot,
    dir: PathBuf,
    groups: BTreeMap<String, u32>,
    controller: ProcessIdentity,
    slots: Vec<String>,
    has_watcher: bool,
}

impl Launched {
    fn watcher_seen(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if has_sleep_30(&group_snapshot(self.groups["supervisor"])) {
                return true;
            }
            thread::sleep(Duration::from_millis(25));
        }
        false
    }

    fn active_path(&self) -> PathBuf {
        PathBuf::from(self.root.active_entry(&self.id))
    }

    fn slots_released(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.slots.iter().all(|slot| !Path::new(slot).exists()) {
                return true;
            }
            thread::sleep(Duration::from_millis(25));
        }
        self.slots.iter().all(|slot| !Path::new(slot).exists())
    }
}

#[derive(Debug, Clone)]
struct CleanupTarget {
    id: JobId,
    dir: PathBuf,
    groups: BTreeMap<String, u32>,
    controller: ProcessIdentity,
}

#[derive(Debug, Serialize, Deserialize)]
struct UnwindCleanupEvidence {
    job_id: String,
    groups: BTreeMap<String, u32>,
    controller_before: Option<ProcessIdentity>,
    watcher_seen_before_unwind: bool,
    directory_removed_before_unwind: bool,
    panic_caught: bool,
    marker_recovered: bool,
    cancel_published: bool,
    promptly_empty: bool,
    naturally_empty: bool,
    cleanup: CleanupEvidence,
    controller_after: Option<ProcessIdentity>,
    directory_present_after: bool,
}

struct FailureCleanupGuard {
    id: JobId,
    dir: PathBuf,
    evidence_path: PathBuf,
    target: Option<CleanupTarget>,
    finished: bool,
    watcher_seen_before_unwind: bool,
    directory_removed_before_unwind: bool,
    panic_caught: bool,
}

impl FailureCleanupGuard {
    fn new(packet: &Packet, suffix: char) -> Self {
        let id = job_id(suffix);
        let root = StateRoot::under(
            packet.target.to_str().expect("target root utf8"),
            &format!("machine-{suffix}"),
        );
        let dir = PathBuf::from(root.job_dir(&id));
        Self {
            id,
            dir,
            evidence_path: packet.root.join(format!("{suffix}-failure-cleanup.json")),
            target: None,
            finished: false,
            watcher_seen_before_unwind: false,
            directory_removed_before_unwind: false,
            panic_caught: false,
        }
    }

    fn arm(&mut self, job: &Launched) {
        self.target = Some(CleanupTarget {
            id: job.id.clone(),
            dir: job.dir.clone(),
            groups: job.groups.clone(),
            controller: job.controller.clone(),
        });
    }

    fn mark_unwind_context(
        &mut self,
        watcher_seen: bool,
        directory_removed: bool,
        panic_caught: bool,
    ) {
        self.watcher_seen_before_unwind = watcher_seen;
        self.directory_removed_before_unwind = directory_removed;
        self.panic_caught = panic_caught;
    }

    fn disarm(&mut self) {
        self.finished = true;
        self.target = None;
    }

    fn cleanup_now(&mut self) -> Option<UnwindCleanupEvidence> {
        if self.finished {
            return None;
        }
        self.finished = true;
        let target = self.target.take().or_else(|| {
            if self.dir.is_dir() {
                let _ = publish_cancel(&self.id, &self.dir, 1);
            }
            discover_cleanup_target(&self.id, &self.dir)
        });
        let target = target?;
        let controller_before = Some(target.controller.clone());
        let directory_removed_before_unwind =
            self.directory_removed_before_unwind || !target.dir.exists();
        let marker_recovered =
            directory_removed_before_unwind && recover_missing_job_dir(&target.dir);
        let cancel_published = target.dir.is_dir() && publish_cancel(&target.id, &target.dir, 1);
        let prompt = cleanup_empty(
            &target.groups,
            &target.controller,
            Instant::now() + PROMPT_BOUND,
        );
        let natural = if prompt.all_empty {
            CleanupEvidence {
                groups: prompt.groups.clone(),
                controller: prompt.controller.clone(),
                all_empty: true,
            }
        } else {
            cleanup_empty(
                &target.groups,
                &target.controller,
                Instant::now() + NATURAL_BOUND,
            )
        };
        if marker_recovered && natural.all_empty {
            let _ = fs::remove_dir_all(&target.dir);
        }
        let directory_present_after = target.dir.exists();
        Some(UnwindCleanupEvidence {
            job_id: target.id.to_string(),
            groups: target.groups,
            controller_before,
            watcher_seen_before_unwind: self.watcher_seen_before_unwind,
            directory_removed_before_unwind,
            panic_caught: self.panic_caught,
            marker_recovered,
            cancel_published,
            promptly_empty: prompt.all_empty,
            naturally_empty: natural.all_empty,
            cleanup: natural,
            controller_after: same_process(&target.controller),
            directory_present_after,
        })
    }

    fn write_cleanup_evidence(&self, evidence: &UnwindCleanupEvidence) {
        let Ok(bytes) = serde_json::to_vec_pretty(evidence) else {
            return;
        };
        if fs::write(&self.evidence_path, bytes).is_ok() {
            let _ = fs::set_permissions(&self.evidence_path, Permissions::from_mode(0o600));
        }
    }
}

impl Drop for FailureCleanupGuard {
    fn drop(&mut self) {
        if !self.finished && (self.target.is_some() || self.dir.exists()) {
            #[expect(
                clippy::disallowed_methods,
                reason = "the fixture must clean up even when the checked code panics"
            )]
            let evidence = panic::catch_unwind(AssertUnwindSafe(|| self.cleanup_now()))
                .ok()
                .flatten();
            if let Some(evidence) = evidence {
                self.write_cleanup_evidence(&evidence);
            }
        }
    }
}

fn launch_job(
    packet: &Packet,
    suffix: char,
    cap_bytes: u64,
    setsid_wait: bool,
    payload: &str,
    slots: Vec<String>,
) -> Launched {
    let id = job_id(suffix);
    let root = StateRoot::under(
        packet.target.to_str().expect("target root utf8"),
        &format!("machine-{suffix}"),
    );
    let rendered = launch(&spec(
        &root,
        &id,
        cap_bytes,
        slots.clone(),
        setsid_wait,
        payload,
    ))
    .expect("render launch");
    private_file(
        &packet.root.join(format!("{suffix}-launch.sh")),
        rendered.script.as_bytes(),
    );
    let has_watcher = rendered.script.contains("SD_WATCH=$!");
    let (stdout, code) = run_wire(packet, &rendered.script, &rendered.stdin);
    assert_eq!(code, 0, "launch failed: {stdout}");
    assert_eq!(stdout.trim(), format!("job_id={id}"));

    let dir = PathBuf::from(root.job_dir(&id));
    let supervisor = wait_for_numeric(&dir.join("supervisor_pgid"), Duration::from_secs(5));
    let payload_pgid = wait_for_numeric(&dir.join("pgid"), Duration::from_secs(5));
    let controller_pid = wait_for_numeric(&dir.join("controller_pgid"), Duration::from_secs(5));
    let controller = wait_for_process(controller_pid, Duration::from_secs(5));
    let groups = BTreeMap::from([
        ("payload".to_owned(), payload_pgid),
        ("supervisor".to_owned(), supervisor),
    ]);
    Launched {
        id,
        root,
        dir,
        groups,
        controller,
        slots,
        has_watcher,
    }
}

fn publish_cancel(id: &JobId, dir: &Path, grace: u32) -> bool {
    let frame = format!(
        "SPACDECK_CONTROL_V2\nnonce={}\nrequest={}\nop=cancel\ngrace={grace}\n",
        id,
        process::id()
    );
    let tmp = dir.join(format!("control.tmp.test-{}", process::id()));
    if fs::write(&tmp, frame.as_bytes()).is_err()
        || fs::set_permissions(&tmp, Permissions::from_mode(0o600)).is_err()
        || fs::rename(&tmp, dir.join("control")).is_err()
    {
        let _ = fs::remove_file(&tmp);
        return false;
    }
    true
}

fn request_cancel(job: &Launched, grace: u32) {
    assert!(
        publish_cancel(&job.id, &job.dir, grace),
        "publish controller cancel"
    );
}

fn case_record(
    kind: &str,
    cap_bytes: u64,
    setsid_wait: bool,
    job: &Launched,
    watcher_seen: bool,
    pre_event_members: BTreeMap<String, Vec<ProcessIdentity>>,
    terminal_status: Option<String>,
    controller_state: Option<String>,
    post_event_members: BTreeMap<String, Vec<ProcessIdentity>>,
    prompt: &CleanupEvidence,
    natural: CleanupEvidence,
    active_present_after: bool,
    slots_released: Option<bool>,
    directory_present_after: bool,
) -> CaseEvidence {
    let promptly_empty = prompt.all_empty;
    let naturally_empty = natural.all_empty;
    CaseEvidence {
        kind: kind.to_owned(),
        cap_bytes,
        setsid_wait,
        job_id: job.id.to_string(),
        state_root: job.root.path().to_owned(),
        groups: job.groups.clone(),
        controller_pid: job.controller.pid,
        launch_script_has_watcher: job.has_watcher,
        watcher_seen_before_event: watcher_seen,
        controller_before_event: Some(job.controller.clone()),
        pre_event_members,
        terminal_status,
        controller_state,
        post_event_members,
        controller_after_event: same_process(&job.controller),
        promptly_empty,
        naturally_empty,
        active_present_after,
        slots_claimed: job.slots.len(),
        slots_released,
        directory_present_after,
        cleanup: natural,
    }
}

fn natural_case(packet: &Packet, suffix: char, cap_bytes: u64, setsid_wait: bool) -> CaseEvidence {
    let mut guard = FailureCleanupGuard::new(packet, suffix);
    let job = launch_job(
        packet,
        suffix,
        cap_bytes,
        setsid_wait,
        "sleep 3; printf 'bounded-payload\\n'",
        Vec::new(),
    );
    guard.arm(&job);
    let watcher_seen = cap_bytes > 0 && job.watcher_seen(Duration::from_secs(4));
    let pre_event_members = capture_groups(&job.groups);
    let terminal_status = wait_for_status(&job.dir.join("status"), Duration::from_secs(15));
    let post_event_members = capture_groups(&job.groups);
    let prompt = cleanup_empty(&job.groups, &job.controller, Instant::now() + PROMPT_BOUND);
    let natural = if prompt.all_empty {
        CleanupEvidence {
            groups: prompt.groups.clone(),
            controller: prompt.controller.clone(),
            all_empty: true,
        }
    } else {
        cleanup_empty(&job.groups, &job.controller, Instant::now() + NATURAL_BOUND)
    };
    let active_present_after = !wait_for_absent(&job.active_path(), PROMPT_BOUND);
    let controller_state = fs::read_to_string(job.dir.join("controller_state"))
        .ok()
        .map(|value| value.trim().to_owned());
    let record = case_record(
        "natural",
        cap_bytes,
        setsid_wait,
        &job,
        watcher_seen,
        pre_event_members,
        Some(terminal_status),
        controller_state,
        post_event_members,
        &prompt,
        natural,
        active_present_after,
        None,
        job.dir.exists(),
    );
    if record.promptly_empty && record.naturally_empty && record.cleanup.all_empty {
        guard.disarm();
    }
    record
}

fn cancel_case(packet: &Packet, suffix: char, setsid_wait: bool) -> CaseEvidence {
    let mut guard = FailureCleanupGuard::new(packet, suffix);
    let id = job_id(suffix);
    let root = StateRoot::under(
        packet.target.to_str().expect("target root utf8"),
        &format!("machine-{suffix}"),
    );
    let (claimed, code) = run_wire(packet, &claim_slots_script(&root, &id, 1, 1), b"");
    assert_eq!(code, 0, "claim failed: {claimed}");
    let slots = parse_claim(&claimed).expect("cancellation slot claim");
    let job = launch_job(packet, suffix, 4096, setsid_wait, "sleep 60", slots);
    guard.arm(&job);
    let watcher_seen = job.watcher_seen(Duration::from_secs(4));
    let pre_event_members = capture_groups(&job.groups);
    request_cancel(&job, 1);
    let terminal_status = wait_for_status(&job.dir.join("status"), Duration::from_secs(20));
    let controller_state = wait_for_value(
        &job.dir.join("controller_state"),
        Duration::from_secs(10),
        |state| matches!(state, "term_sent" | "terminated" | "kill_sent" | "killed"),
    );
    let post_event_members = capture_groups(&job.groups);
    let prompt = cleanup_empty(&job.groups, &job.controller, Instant::now() + PROMPT_BOUND);
    let natural = if prompt.all_empty {
        CleanupEvidence {
            groups: prompt.groups.clone(),
            controller: prompt.controller.clone(),
            all_empty: true,
        }
    } else {
        cleanup_empty(&job.groups, &job.controller, Instant::now() + NATURAL_BOUND)
    };
    let active_present_after = !wait_for_absent(&job.active_path(), PROMPT_BOUND);
    let slots_released = job.slots_released(PROMPT_BOUND);
    let record = case_record(
        "cancel",
        4096,
        setsid_wait,
        &job,
        watcher_seen,
        pre_event_members,
        Some(terminal_status),
        Some(controller_state),
        post_event_members,
        &prompt,
        natural,
        active_present_after,
        Some(slots_released),
        job.dir.exists(),
    );
    if record.promptly_empty && record.naturally_empty && record.cleanup.all_empty {
        guard.disarm();
    }
    record
}

fn vanished_case(packet: &Packet, suffix: char, setsid_wait: bool) -> CaseEvidence {
    let mut guard = FailureCleanupGuard::new(packet, suffix);
    let job = launch_job(packet, suffix, 4096, setsid_wait, "sleep 3", Vec::new());
    guard.arm(&job);
    let watcher_seen = job.watcher_seen(Duration::from_secs(4));
    let pre_event_members = capture_groups(&job.groups);
    fs::remove_dir_all(&job.dir).expect("remove owned job directory");
    let post_event_members = capture_groups(&job.groups);
    let prompt = cleanup_empty(&job.groups, &job.controller, Instant::now() + PROMPT_BOUND);
    let natural = if prompt.all_empty {
        CleanupEvidence {
            groups: prompt.groups.clone(),
            controller: prompt.controller.clone(),
            all_empty: true,
        }
    } else {
        cleanup_empty(&job.groups, &job.controller, Instant::now() + NATURAL_BOUND)
    };
    let record = case_record(
        "vanished",
        4096,
        setsid_wait,
        &job,
        watcher_seen,
        pre_event_members,
        None,
        None,
        post_event_members,
        &prompt,
        natural,
        Path::new(&job.root.active_entry(&job.id)).exists(),
        None,
        job.dir.exists(),
    );
    if record.promptly_empty && record.naturally_empty && record.cleanup.all_empty {
        guard.disarm();
    }
    record
}

fn unwind_case(packet: &Packet) {
    let mut copied_target = None;
    #[expect(
        clippy::disallowed_methods,
        reason = "the fixture must clean up even when the checked code panics"
    )]
    let panic_caught = panic::catch_unwind(AssertUnwindSafe(|| {
        let mut guard = FailureCleanupGuard::new(packet, 'U');
        // Directory loss can end the controller before the guard recreates
        // its marker. Keep this payload within the prompt bound even then;
        // the cancellation cases separately prove stopping a longer payload.
        let job = launch_job(packet, 'U', 4096, true, "sleep 3", Vec::new());
        let watcher_seen = job.watcher_seen(Duration::from_secs(4));
        guard.arm(&job);
        copied_target = Some(CleanupTarget {
            id: job.id.clone(),
            dir: job.dir.clone(),
            groups: job.groups.clone(),
            controller: job.controller.clone(),
        });
        fs::remove_dir_all(&job.dir).expect("remove exact owned directory before unwind");
        let directory_removed_before_unwind = !job.dir.exists();
        guard.mark_unwind_context(watcher_seen, directory_removed_before_unwind, true);
        panic!("intentional early unwind after launch publication");
    }))
    .is_err();
    assert!(panic_caught);
    let target = copied_target.expect("copied unwind target");
    let evidence_path = packet.root.join("U-failure-cleanup.json");
    let evidence: UnwindCleanupEvidence =
        serde_json::from_slice(&fs::read(&evidence_path).expect("drop cleanup evidence"))
            .expect("decode drop cleanup evidence");

    assert!(evidence.panic_caught);
    assert!(evidence.watcher_seen_before_unwind);
    assert!(evidence.directory_removed_before_unwind);
    assert!(evidence.marker_recovered);
    assert!(evidence.cancel_published);
    assert!(
        evidence.promptly_empty,
        "unwind prompt cleanup failed: {evidence:?}"
    );
    assert!(
        evidence.naturally_empty,
        "unwind natural cleanup failed: {evidence:?}"
    );
    assert!(evidence.cleanup.all_empty);
    assert!(evidence.controller_after.is_none());
    assert!(!evidence.directory_present_after);
    let final_cleanup = cleanup_empty(
        &target.groups,
        &target.controller,
        Instant::now() + PROMPT_BOUND,
    );
    assert!(
        final_cleanup.all_empty,
        "post-drop cleanup failed: {final_cleanup:?}"
    );
    assert!(same_process(&target.controller).is_none());
    assert!(!target.dir.exists());
}

#[test]
fn generated_log_watcher_has_bounded_terminal_lifetime() {
    let packet = Packet::new();
    let environment = packet.env.clone();
    let sentinels_before = packet.sentinel_snapshot();
    let mut cases = Vec::new();
    for (suffix, cap_bytes, setsid_wait) in [
        ('P', 4096, true),
        ('Q', 0, true),
        ('R', 4096, false),
        ('S', 0, false),
    ] {
        cases.push(natural_case(&packet, suffix, cap_bytes, setsid_wait));
    }
    for (suffix, setsid_wait) in [('C', true), ('D', false)] {
        cases.push(cancel_case(&packet, suffix, setsid_wait));
    }
    for (suffix, setsid_wait) in [('V', true), ('W', false)] {
        cases.push(vanished_case(&packet, suffix, setsid_wait));
    }
    unwind_case(&packet);
    packet.verify_sentinels();
    let sentinels_after = packet.sentinel_snapshot();

    let report = EvidenceReport {
        boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .unwrap_or_else(|_| "unavailable".to_owned())
            .trim()
            .to_owned(),
        environment,
        sentinels_before,
        sentinels_after,
        cases,
    };
    packet.write("evidence.json", &report);
    eprintln!("log-watcher evidence: {}", packet.root.display());

    assert_eq!(report.sentinels_before, report.sentinels_after);
    for case in &report.cases {
        assert!(case.promptly_empty, "prompt cleanup failed: {case:?}");
        assert!(case.naturally_empty, "cleanup failed: {case:?}");
        assert!(case.cleanup.all_empty, "final cleanup failed: {case:?}");
        match case.kind.as_str() {
            "natural" => {
                assert_eq!(case.terminal_status.as_deref(), Some("exited:0"));
                assert!(!case.active_present_after, "active index leaked: {case:?}");
                assert_eq!(case.slots_claimed, 0);
                assert!(case.slots_released.is_none());
                if case.cap_bytes > 0 {
                    assert!(case.launch_script_has_watcher);
                    assert!(case.watcher_seen_before_event);
                } else {
                    assert!(!case.launch_script_has_watcher);
                    assert!(case.promptly_empty);
                }
            }
            "cancel" => {
                assert_eq!(case.terminal_status.as_deref(), Some("killed"));
                assert!(
                    !case.active_present_after,
                    "cancel left active index: {case:?}"
                );
                assert_eq!(case.slots_claimed, 1);
                assert_eq!(
                    case.slots_released,
                    Some(true),
                    "cancel left slot lease: {case:?}"
                );
                assert!(case.launch_script_has_watcher);
                assert!(case.watcher_seen_before_event);
            }
            "vanished" => {
                assert!(
                    !case.directory_present_after,
                    "job directory recreated: {case:?}"
                );
                assert_eq!(case.slots_claimed, 0);
                assert!(case.slots_released.is_none());
                assert!(case.launch_script_has_watcher);
                assert!(case.watcher_seen_before_event);
            }
            other => panic!("unknown case kind: {other}"),
        }
    }
}
