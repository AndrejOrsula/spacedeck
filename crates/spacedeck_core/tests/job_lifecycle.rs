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

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use spacedeck_core::job::{JobId, JobMeta, JobStatus, PollReport, StateRoot};
use spacedeck_core::launch::{
    cancel_script, claim_slots_script, launch, outcome_script, parse_claim, parse_outcome,
    parse_prune, poll_script, prune_script, LaunchSpec, PollScope,
};
use spacedeck_core::manifest::RenderedCommand;
use spacedeck_core::render::WireCommand;

/// A scratch directory that stands in for a target's `$HOME`.
struct Sandbox {
    home: PathBuf,
}

impl Sandbox {
    fn new(name: &str) -> Self {
        let home =
            std::env::temp_dir().join(format!("spacedeck-lifecycle-{}-{name}", std::process::id()));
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

fn job_id(suffix: char) -> JobId {
    JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTT{suffix}A")).unwrap()
}

fn meta(id: &JobId, slots: Vec<String>) -> JobMeta {
    JobMeta {
        schema: "spacedeck/v1".to_owned(),
        job_id: id.clone(),
        manifest_id: None,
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

fn read(dir: &Path, name: &str) -> String {
    std::fs::read_to_string(dir.join(name))
        .unwrap_or_default()
        .trim_end()
        .to_owned()
}

#[test]
fn a_job_runs_detached_and_records_its_own_outcome() {
    let sandbox = Sandbox::new("basic");
    let root = sandbox.state_root();
    let id = job_id('B');

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "echo starting; sleep 1; echo 'result: 0.42'; exit 7".to_owned(),
        ]),
        meta(&id, Vec::new()),
    );
    spec.log_cap_bytes = 0;

    let rendered = launch(&spec).unwrap();
    let started = Instant::now();
    let (stdout, code) = run_wire(&rendered.script, &rendered.stdin);
    let submit_time = started.elapsed();

    assert_eq!(code, 0, "launch failed: {stdout}");
    assert_eq!(stdout.trim(), format!("job_id={id}"));

    // The point of a detached job. The payload sleeps for a second; if the
    // supervisor had not detached its descriptors, sshd would hold the channel
    // open for that whole second and this would be a synchronous job runner
    // with extra steps.
    assert!(
        submit_time < Duration::from_millis(700),
        "submit blocked for {submit_time:?}, so the supervisor is not detached"
    );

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
        r#"["sh","-c","echo starting; sleep 1; echo 'result: 0.42'; exit 7"]"#
    );

    // Terminal jobs leave the index, so a host with thousands of finished jobs
    // costs one poll the same as a host with none.
    assert!(!PathBuf::from(root.active_entry(&id)).exists());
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
    std::fs::write(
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
    )
    .unwrap();
    std::fs::set_permissions(&shim, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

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
    std::fs::write(
        &tool,
        "#!/bin/sh
echo tool-ran
",
    )
    .unwrap();
    std::fs::set_permissions(&tool, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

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
    let outcome = parse_outcome(&stdout);
    assert_eq!(outcome.result_line.as_deref(), Some("result: 0.9917"));
    assert!(outcome.started_at.is_some());
    assert!(outcome.ended_at.is_some());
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

    let _ = run_wire(&cancel_script(&root, &live, 1), b"");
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

    let (out, code) = run_wire(&cancel_script(&root, &id, 3), b"");
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("result=terminated") || out.contains("result=killed"),
        "{out}"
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
fn cancelling_across_a_reboot_signals_nothing() {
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

    let (out, code) = run_wire(&cancel_script(&root, &id, 3), b"");
    assert_eq!(code, 0);
    assert!(out.contains("result=stale_boot"), "{out}");

    let pgid = read(&dir, "pgid").parse::<u32>().unwrap();
    assert!(group_alive(pgid), "the guard did not stop the signal");

    // Reconcile reaches the same conclusion from the read side: whatever holds
    // that pgid today, it is not this job.
    let report = poll(&root, &[]);
    let observation = report.jobs.iter().find(|j| j.id == id).unwrap();
    assert_eq!(observation.reconcile("a-different-boot"), JobStatus::Lost);

    // Clean up the process the guard correctly refused to kill.
    // Through the shell's builtin, not `/bin/kill`: util-linux's external
    // `kill` hangs on a bare `-<pgid>` argument, which is worth knowing given
    // the recipe signals process groups everywhere.
    let _ = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -TERM -{pgid}"))
        .status();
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
