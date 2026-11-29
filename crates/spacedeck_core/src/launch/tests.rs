#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt as _;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;

use super::{
    DEFAULT_LOG_CAP_BYTES, ForeignJobsRead, JobId, JobMeta, LaunchError, LaunchSpec,
    MAX_PRUNE_BATCH, MEMORY_LIMIT_REFUSAL, MEMORY_LIMIT_UNAVAILABLE_EXIT,
    MEMORY_LIMIT_UNAVAILABLE_MARKER, PollScope, PruneCandidate, PruneIdentity, Reclaim,
    RenderedCommand, RunId, STDERR_TAIL_MAX_ENCODED_BYTES, STDERR_TAIL_OUTPUT_BYTES,
    STDERR_TAIL_SOURCE_BYTES, StateRoot, launch, parse_claim,
};
use crate::job::LifecycleJournal;
#[cfg(unix)]
use crate::job::LogSlice;
#[cfg(unix)]
use crate::render;
use crate::{contract, job, test_exec};
use base64::engine::general_purpose;
#[cfg(unix)]
use std::env;
use std::ffi::OsStr;
#[cfg(unix)]
use std::ffi::OsString;
use std::fs::Permissions;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::io::ErrorKind;
use std::os::unix;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
#[cfg(unix)]
use std::str;
#[cfg(unix)]
use std::time;
#[cfg(unix)]
use std::time::SystemTime;
use std::time::{Duration, Instant};
use std::{fs, process, thread};

#[test]
fn prune_candidate_protocol_requires_complete_exact_bounded_frame() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let run = "a".repeat(64);
    let frame = format!(
        "prune-candidates-v1\ncandidate\t{id}\tlegacy\ncandidate\t{id}-x\tcoordinated:{run}\ncount\t2\ncomplete\n"
    );
    // Invalid job identifiers must fail the whole frame rather than
    // returning a partial success.
    assert!(super::parse_prune_candidates(&frame).is_err());

    let valid =
        format!("prune-candidates-v1\ncandidate\t{id}\tcoordinated:{run}\ncount\t1\ncomplete\n");
    let parsed = super::parse_prune_candidates(&valid).unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(
        parsed[0].identity,
        PruneIdentity::Coordinated(RunId::parse(run).unwrap())
    );
    assert!(super::parse_prune_candidates(&valid.replace("complete\n", "")).is_err());
    assert!(super::parse_prune_candidates(&valid.replace("count\t1", "count\t16385")).is_err());
}

#[test]
fn prune_selected_protocol_requires_exact_deletion_count_and_end_frame() {
    assert_eq!(
        super::parse_prune_selected("pruned-v1\t2\ncomplete\n", 2),
        Ok(2)
    );
    assert!(super::parse_prune_selected("pruned-v1\t1\ncomplete\n", 2).is_err());
    assert!(super::parse_prune_selected("pruned-v1\t2\n", 2).is_err());
    assert!(super::parse_prune_selected("pruned-v1\t2\ncomplete\nextra\n", 2).is_err());
}

#[test]
fn prune_scripts_keep_identity_and_liveness_guards() {
    let root = StateRoot::under("/state", "machine-a");
    let id = job_id();
    let candidate = PruneCandidate {
        job_id: id.clone(),
        identity: PruneIdentity::Legacy,
    };
    let scan = super::prune_candidates_script(&root, 7);
    assert!(scan.contains("prune-candidates-v1"));
    assert!(scan.contains("run_identity"));
    assert!(scan.contains("job_id"));
    assert!(scan.contains("-mtime +7"));
    assert!(scan.contains("active/"));

    let selected = super::prune_selected_script(&root, 7, &[candidate]).unwrap();
    assert!(selected.contains(&format!("SD_J='{}'", id.as_str())));
    assert!(selected.contains("[ ! -L \"$SD_D\" ]"));
    assert!(selected.contains("[ ! -e \"$SD_D\" ]"));
    assert!(selected.contains("[ ! -L \"$SD_STATE/jobs\" ]"));
    assert!(selected.contains("[ \"$(sd_identity \"$SD_D\")\" = \"$SD_EXPECTED\" ]"));
    assert!(super::prune_selected_script(&root, 7, &[]).is_none());
    assert!(
        super::prune_selected_script(
            &root,
            7,
            &vec![
                PruneCandidate {
                    job_id: id,
                    identity: PruneIdentity::Legacy,
                };
                MAX_PRUNE_BATCH + 1
            ]
        )
        .is_none()
    );
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum InvalidRunMarker {
    DanglingSymlink,
    Directory,
}

#[cfg(unix)]
impl InvalidRunMarker {
    fn label(self) -> &'static str {
        match self {
            Self::DanglingSymlink => "dangling-symlink",
            Self::Directory => "directory",
        }
    }

    fn install(self, path: &Path) -> io::Result<()> {
        match self {
            Self::DanglingSymlink => unix::fs::symlink("missing-marker", path),
            Self::Directory => fs::create_dir(path),
        }
    }
}

#[cfg(unix)]
struct PruneMarkerFixture {
    base: PathBuf,
    private_dirs: BTreeMap<&'static str, PathBuf>,
    root: StateRoot,
    job_id: JobId,
    job_dir: PathBuf,
}

#[cfg(unix)]
impl PruneMarkerFixture {
    fn new(marker_kind: InvalidRunMarker) -> Self {
        let base = private_prune_fixture_root(marker_kind);
        let private_dirs = private_prune_environment(&base);
        let root = StateRoot::under(
            private_dirs["SPACEDECK_TARGET_STATE"].to_str().unwrap(),
            "machine-a",
        );
        let job_id = job_id();
        let job_dir = PathBuf::from(root.job_dir(&job_id));
        fs::create_dir_all(&job_dir).unwrap();
        fs::write(
            job_dir.join("meta.json"),
            serde_json::to_vec(&meta()).unwrap(),
        )
        .unwrap();
        let ended = job_dir.join("ended");
        fs::write(&ended, "ended\n").unwrap();
        run_fixture_touch(&private_dirs, &ended);
        marker_kind.install(&job_dir.join("run_identity")).unwrap();
        Self {
            base,
            private_dirs,
            root,
            job_id,
            job_dir,
        }
    }

    fn configure_child(&self, command: &mut Command) {
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .env("TZ", "UTC");
        for (name, path) in &self.private_dirs {
            command.env(name, path);
        }
    }

    fn cleanup(self) {
        fs::remove_dir_all(&self.base).expect("remove exclusively owned prune fixture");
        assert!(!self.base.exists(), "owned prune fixture root remains");
    }
}

#[cfg(unix)]
fn private_prune_fixture_root(marker_kind: InvalidRunMarker) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let temp_root = spacedeck_test_support::scratch_root()
        .canonicalize()
        .expect("temporary directory must resolve without symlinks");
    let base = temp_root.join(format!(
        "spacedeck-prune-marker-{}-{nonce}-{}",
        process::id(),
        marker_kind.label(),
    ));
    fs::create_dir(&base).expect("exclusive private prune fixture root");
    fs::set_permissions(&base, Permissions::from_mode(0o700)).expect("protect prune fixture root");
    base
}

#[cfg(unix)]
fn private_prune_environment(base: &Path) -> BTreeMap<&'static str, PathBuf> {
    let mut private_dirs = BTreeMap::new();
    for (name, relative) in [
        ("HOME", "home"),
        ("XDG_CONFIG_HOME", "xdg-config"),
        ("XDG_CACHE_HOME", "xdg-cache"),
        ("XDG_DATA_HOME", "xdg-data"),
        ("XDG_STATE_HOME", "xdg-state"),
        ("XDG_RUNTIME_DIR", "xdg-runtime"),
        ("XDG_CONFIG_DIRS", "xdg-config-dirs"),
        ("XDG_DATA_DIRS", "xdg-data-dirs"),
        ("TMPDIR", "tmp"),
        ("SPACEDECK_TARGET_STATE", "target-state"),
    ] {
        let path = base.join(relative);
        fs::create_dir(&path).expect("create private child environment root");
        fs::set_permissions(&path, Permissions::from_mode(0o700))
            .expect("protect private child environment root");
        private_dirs.insert(name, path);
    }
    private_dirs
}

#[cfg(unix)]
fn run_fixture_touch(private_dirs: &BTreeMap<&'static str, PathBuf>, ended: &Path) {
    let mut touch = Command::new("/usr/bin/touch");
    touch
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("LC_ALL", "C")
        .env("TZ", "UTC");
    for (name, path) in private_dirs {
        touch.env(name, path);
    }
    assert!(
        touch
            .args(["-t", "200001010000"])
            .arg(ended)
            .status()
            .unwrap()
            .success()
    );
}

#[cfg(unix)]
#[test]
fn prune_scripts_refuse_invalid_present_run_identity_markers() {
    for marker_kind in [
        InvalidRunMarker::DanglingSymlink,
        InvalidRunMarker::Directory,
    ] {
        let fixture = PruneMarkerFixture::new(marker_kind);
        assert_marker_scan_is_unknown(&fixture, marker_kind);
        assert_marker_deletions_are_refused(&fixture, marker_kind);
        fixture.cleanup();
    }
}

#[cfg(unix)]
fn assert_marker_scan_is_unknown(fixture: &PruneMarkerFixture, marker_kind: InvalidRunMarker) {
    let mut command = Command::new("/bin/sh");
    fixture.configure_child(&mut command);
    let output = command
        .arg("-c")
        .arg(super::prune_candidates_script(&fixture.root, 7))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}: {output:?}",
        marker_kind.label()
    );
    let candidates =
        super::parse_prune_candidates(str::from_utf8(&output.stdout).unwrap()).unwrap();
    assert_eq!(candidates.len(), 1, "{}", marker_kind.label());
    assert_eq!(
        candidates[0].identity,
        PruneIdentity::Unknown,
        "{}",
        marker_kind.label()
    );
}

#[cfg(unix)]
fn assert_marker_deletions_are_refused(
    fixture: &PruneMarkerFixture,
    marker_kind: InvalidRunMarker,
) {
    let selected = super::prune_selected_script(
        &fixture.root,
        7,
        &[PruneCandidate {
            job_id: fixture.job_id.clone(),
            identity: PruneIdentity::Legacy,
        }],
    )
    .unwrap();
    assert_marker_script_refuses(fixture, marker_kind, selected, "selected");
    assert!(
        fixture.job_dir.exists(),
        "selected deletion removed {}",
        marker_kind.label()
    );
    assert_marker_script_refuses(
        fixture,
        marker_kind,
        super::prune_script(&fixture.root, 7),
        "compatibility",
    );
    assert!(
        fixture.job_dir.exists(),
        "compatibility prune removed {}",
        marker_kind.label()
    );
}

#[cfg(unix)]
fn assert_marker_script_refuses(
    fixture: &PruneMarkerFixture,
    marker_kind: InvalidRunMarker,
    script: String,
    action: &str,
) {
    let mut command = Command::new("/bin/sh");
    fixture.configure_child(&mut command);
    let status = command.arg("-c").arg(script).status().unwrap();
    assert!(!status.success(), "{} {action}", marker_kind.label());
}

static DEAD_PGID_MARKER: AtomicUsize = AtomicUsize::new(0);

fn job_id() -> JobId {
    JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap()
}

/// A job that appends between the script's size sample and its read must
/// not put bytes past the reported size into the slice, which the parser
/// rightly refuses: a reader polling a busy log failed intermittently.
#[cfg(unix)]
#[test]
fn a_log_read_stops_at_the_size_it_reports() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-read-grows-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let directory = PathBuf::from(root.job_dir(&job_id()));
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("stdout.log"), b"hello").unwrap();
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

    let script = super::log_script(&root, &job_id(), false, 0, 4096);
    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let output = Command::new("sh")
        .arg("-c")
        .arg(&script)
        .env("PATH", path)
        .output()
        .unwrap();
    let grew = fs::read(directory.join("stdout.log")).unwrap();
    let _ = fs::remove_dir_all(&base);

    assert_eq!(grew, b"helloEXTRA", "the shim must have appended");
    let slice = LogSlice::parse(str::from_utf8(&output.stdout).unwrap(), 0)
        .expect("a slice of a growing log is well formed");
    assert_eq!(slice.size, 5);
    assert_eq!(slice.data, b"hello");
    assert_eq!(slice.next_offset, 5);
}

/// The watcher bumps the generation before it trims. A read in between
/// took the old head under the new generation, and the caller then resumed
/// at that length inside the trimmed file, skipping its start.
#[cfg(unix)]
#[test]
fn a_log_read_waits_out_a_trim_in_progress() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-read-trim-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let directory = PathBuf::from(root.job_dir(&job_id()));
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("stdout.log"), b"old-head|kept").unwrap();
    fs::write(directory.join("log_generation"), b"1\n").unwrap();
    fs::write(directory.join("log_trimming"), b"").unwrap();
    // The watcher finishes while the reader waits: on the reader's first
    // `sleep`, which it reaches only by seeing the marker.
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_then_once(
        &bin,
        "sleep",
        &format!(
            "printf kept >{}; rm -f {}",
            render::sh_quote(&directory.join("stdout.log").to_string_lossy()),
            render::sh_quote(&directory.join("log_trimming").to_string_lossy()),
        ),
    );

    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let output = Command::new("sh")
        .arg("-c")
        .arg(super::log_script(&root, &job_id(), false, 0, 4096))
        .env("PATH", path)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&base);

    let text = str::from_utf8(&output.stdout).unwrap();
    assert!(text.starts_with("generation=1\n"), "{text}");
    let slice = LogSlice::parse(text, 0).unwrap();
    assert_eq!(slice.data, b"kept", "{text}");
}

/// A trim that starts after the read's marker check moves the generation
/// first; the read sees that and reads again rather than labelling what it
/// took with the generation it started under.
#[cfg(unix)]
#[test]
fn a_log_read_the_generation_moved_under_is_read_again() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-read-moved-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let directory = PathBuf::from(root.job_dir(&job_id()));
    fs::create_dir_all(&directory).unwrap();
    let log = directory.join("stdout.log");
    let generation = directory.join("log_generation");
    fs::write(&log, b"old-head|kept").unwrap();
    fs::write(&generation, b"1\n").unwrap();
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_then_once(
        &bin,
        "wc",
        &format!(
            "printf 2 >{}; printf kept >{}",
            render::sh_quote(&generation.to_string_lossy()),
            render::sh_quote(&log.to_string_lossy()),
        ),
    );

    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let output = Command::new("sh")
        .arg("-c")
        .arg(super::log_script(&root, &job_id(), false, 0, 4096))
        .env("PATH", path)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&base);

    let text = str::from_utf8(&output.stdout).unwrap();
    assert!(text.starts_with("generation=2\n"), "{text}");
    let slice = LogSlice::parse(text, 0).unwrap();
    assert_eq!(slice.size, 4, "{text}");
    assert_eq!(slice.data, b"kept", "{text}");
}

#[test]
fn a_log_read_at_the_top_of_the_offset_range_asks_for_the_end_and_not_the_start() {
    // `tail -c +N` is one-based, so the script adds one to the offset. In a
    // release build `u64::MAX + 1` is zero, and `tail -c +0` is the whole
    // file — the request for "anything after the end" would have returned
    // the log from the beginning, on every face that takes an offset.
    let root = StateRoot::new("/home/a", "machine");
    let script = super::log_script(&root, &job_id(), false, u64::MAX, 4096);
    assert!(
        script.contains(&format!("tail -c +{}", u64::MAX)),
        "{script}"
    );
    assert!(!script.contains("tail -c +0"), "{script}");
}

fn meta() -> JobMeta {
    JobMeta {
        schema: contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: job_id(),
        manifest_id: None,
        gang_id: None,
        rank: None,
        tag: None,
        host: "edge".to_owned(),
        owner: "alice".to_owned(),
        submitted_at: "2026-08-19T10:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: DEFAULT_LOG_CAP_BYTES,
        axes: BTreeMap::new(),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    }
}

#[test]
fn a_tilde_cwd_resolves_against_the_target_home() {
    let home = spacedeck_test_support::scratch("cwd-home");
    fs::create_dir_all(home.join("ws rs/it's")).unwrap();
    let odd = "$HOME `false` \n $(false)";
    fs::create_dir_all(home.join(odd)).unwrap();
    let resolve = |cwd: &str| {
        let output = Command::new("/bin/dash")
            .arg("-c")
            .arg(format!("cd -- {} && pwd -P", super::cd_target(cwd)))
            .env("HOME", &home)
            .current_dir(&home)
            .output()
            .unwrap();
        (
            output.status.success(),
            String::from_utf8(output.stdout).unwrap().trim().to_owned(),
        )
    };
    let real = home.canonicalize().unwrap();
    assert_eq!(resolve("~"), (true, real.display().to_string()));
    assert_eq!(resolve("~/"), (true, real.display().to_string()));
    // Expansions, substitutions and newlines after `~/` stay data.
    assert_eq!(
        resolve(&format!("~/{odd}")),
        (true, real.join(odd).display().to_string())
    );
    assert_eq!(
        resolve("~/ws rs/it's"),
        (true, real.join("ws rs/it's").display().to_string())
    );
    assert_eq!(
        resolve(&home.join("ws rs").display().to_string()),
        (true, real.join("ws rs").display().to_string())
    );
    // `~user` and a tilde that is not leading stay literal.
    assert!(!resolve("~nobody-spacedeck").0);
    assert!(!resolve("ws rs/~").0);
    fs::remove_dir_all(&home).unwrap();
}

fn spec() -> LaunchSpec {
    LaunchSpec::new(
        StateRoot::new("/home/user", "m1"),
        job_id(),
        RenderedCommand::Argv(vec!["sleep".to_owned(), "1".to_owned()]),
        meta(),
    )
}

/// Writes an executable fake tool `name` into `dir`.
fn install_fake(dir: &Path, name: &str, body: &str) {
    use std::os::unix::fs::PermissionsExt as _;

    let file = dir.join(name);
    fs::write(&file, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(&file, Permissions::from_mode(0o700)).unwrap();
}

/// The payload's own order: select on the inventory PATH, then let the
/// job's environment replace PATH and enter the job's cwd, then run the
/// bounded command.
fn memory_payload(job_path: Option<&Path>) -> String {
    let job_path = job_path.map_or_else(String::new, |path| {
        format!("export PATH={}\n", render::sh_quote(path.to_str().unwrap()))
    });
    format!(
        "{}\n{job_path}cd /\n{}",
        super::memory_backend_selection(),
        super::render_payload_command(Some(1024 * 1024), "printf payload")
    )
}

/// Fake tool directories under `root`: `systemd` (a user manager and
/// `systemd-run`), `fallback` (no user manager, `prlimit`) and `neither`.
/// The chosen fake records its arguments in `$PATH_MARKER` and runs the
/// wrapped `sh -c` with `/bin/sh` itself: the PATH it inherits holds only
/// the fakes.
fn memory_backends(root: &Path) -> [PathBuf; 3] {
    let dirs = ["systemd", "fallback", "neither"].map(|name| root.join(name));
    for dir in &dirs {
        fs::create_dir(dir).unwrap();
    }
    let [systemd, fallback, _] = &dirs;
    install_fake(systemd, "systemctl", "exit 0");
    install_fake(
        systemd,
        "systemd-run",
        "printf '%s\n' \"$*\" >\"$PATH_MARKER\"; shift 6; exec /bin/sh \"$@\"",
    );
    install_fake(systemd, "prlimit", "echo unexpected-prlimit >&2; exit 98");
    install_fake(fallback, "systemctl", "exit 1");
    install_fake(
        fallback,
        "systemd-run",
        "echo unexpected-systemd >&2; exit 98",
    );
    install_fake(
        fallback,
        "prlimit",
        "printf '%s\n' \"$*\" >\"$PATH_MARKER\"; shift 3; exec /bin/sh \"$@\"",
    );
    dirs
}

/// Runs `script` under dash with `path` as PATH from `cwd`; returns the
/// output and the arguments the chosen fake recorded.
fn run_memory_payload(script: &str, path: &OsStr, cwd: &Path, marker: &Path) -> (Output, String) {
    let _ = fs::remove_file(marker);
    let output = Command::new("/bin/dash")
        .arg("-c")
        .arg(script)
        .current_dir(cwd)
        .env("PATH", path)
        .env("PATH_MARKER", marker)
        .output()
        .unwrap();
    let recorded = fs::read_to_string(marker).unwrap_or_default();
    (output, recorded)
}

#[test]
fn memory_limit_launch_renders_both_backends_and_refuses_without_either() {
    let root = spacedeck_test_support::scratch("memory-max-launch");
    let [_, _, neither] = memory_backends(&root);
    let mut launch_spec = spec();
    launch_spec.state_root = StateRoot::under(root.to_str().unwrap(), "memory-test");
    launch_spec.memory_max_bytes = Some(1024 * 1024);
    let rendered = launch(&launch_spec).unwrap();
    for expected in [
        "systemctl --user show-environment",
        "\"$SD_MEM_SYSTEMD\" --user --scope -p MemoryMax=1048576 --",
        "\"$SD_MEM_PRLIMIT\" --as=1048576 --",
        "exit 69",
    ] {
        assert!(rendered.script.contains(expected), "missing {expected}");
    }

    let marker = root.join("called");
    let (refused, _) = run_memory_payload(&rendered.script, neither.as_os_str(), &root, &marker);
    assert!(MEMORY_LIMIT_REFUSAL.contains(MEMORY_LIMIT_UNAVAILABLE_MARKER));
    assert!(MEMORY_LIMIT_REFUSAL.ends_with(&format!("exit {MEMORY_LIMIT_UNAVAILABLE_EXIT}")));
    assert_eq!(
        refused.status.code(),
        Some(MEMORY_LIMIT_UNAVAILABLE_EXIT),
        "{refused:?}"
    );
    assert!(String::from_utf8_lossy(&refused.stderr).contains("spacedeck: memory_max unavailable"));
    assert!(!root.join("memory-test/jobs").exists());

    let (payload_refused, _) =
        run_memory_payload(&memory_payload(None), neither.as_os_str(), &root, &marker);
    assert_eq!(
        payload_refused.status.code(),
        Some(69),
        "{payload_refused:?}"
    );
    assert_eq!(
        super::render_payload_command(None, "echo original"),
        "echo original"
    );
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn memory_limit_payload_prefers_systemd_and_falls_back_to_prlimit() {
    let root = spacedeck_test_support::scratch("memory-max-backends");
    let [systemd, fallback, _] = memory_backends(&root);
    let marker = root.join("called");
    for (path, expected) in [(&systemd, "MemoryMax=1048576"), (&fallback, "--as=1048576")] {
        let (output, recorded) =
            run_memory_payload(&memory_payload(None), path.as_os_str(), &root, &marker);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"payload");
        assert!(recorded.contains(expected), "{recorded}");
    }
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn memory_limit_payload_keeps_the_tool_chosen_on_the_inventory_path() {
    let root = spacedeck_test_support::scratch("memory-max-path");
    let [_, fallback, _] = memory_backends(&root);
    let marker = root.join("called");
    let bare = root.join("bare");
    fs::create_dir(&bare).unwrap();
    unix::fs::symlink("/bin/sh", bare.join("sh")).unwrap();
    for (script, path) in [
        // A job that replaces PATH keeps the bound chosen on the inventory
        // PATH: the payload runs the chosen tool by absolute path rather
        // than looking again where only `sh` exists.
        (memory_payload(Some(&bare)), fallback.as_os_str()),
        // A tool found through a relative PATH entry still runs after the
        // payload has left the directory the lookup ran in.
        (memory_payload(None), OsStr::new("fallback")),
    ] {
        let (output, recorded) = run_memory_payload(&script, path, &root, &marker);
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"payload");
        assert!(recorded.contains("--as=1048576"), "{recorded}");
    }
    fs::remove_dir_all(&root).unwrap();
}

#[test]
fn launch_spec_run_id_builder_sets_the_metadata_version_fence() {
    let run_id =
        RunId::parse("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef").unwrap();
    let spec = spec().with_run_id(run_id.clone());
    assert_eq!(spec.meta.schema, job::JOB_META_V2_SCHEMA);
    assert_eq!(spec.meta.run_id.as_ref(), Some(&run_id));
    assert!(spec.meta.is_supported_version());
    let rendered = launch(&spec).unwrap();
    assert!(rendered.script.contains("run_identity"));
    assert!(rendered.script.contains(&format!("v2:{}", run_id.as_str())));
}

/// Creates and then drains a real process group, returning its now-absent
/// id. A made-up large number can fail with `EINVAL`/`EOVERFLOW` rather
/// than the positive `ESRCH` proof the reclaim protocol requires.
fn dead_process_group() -> u32 {
    let marker = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-dead-pgid-{}-{}-{}",
        process::id(),
        job_id().as_str(),
        DEAD_PGID_MARKER.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_file(&marker);
    let marker_text = render::sh_quote(marker.to_str().unwrap());
    let mut child = Command::new("setsid")
        .args([
            "sh",
            "-c",
            &format!("printf '%s\\n' \"$$\" >{marker_text}; sleep 30"),
        ])
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !marker.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    let pgid = fs::read_to_string(&marker)
        .unwrap()
        .trim()
        .parse::<u32>()
        .unwrap();
    let _ = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -KILL -{pgid}"))
        .status();
    let _ = child.wait();
    fs::remove_file(marker).unwrap();
    pgid
}

/// Runs a generated script through `sh -n`, which parses without executing.
///
/// Cheap, and it catches the whole class of defect that matters most here:
/// a script that is generated wrong is a job that fails on a remote host,
/// where the diagnosis costs a round trip and a puzzled human.
fn parses(script: &str) -> bool {
    let mut child = Command::new("sh")
        .arg("-n")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    if !out.status.success() {
        eprintln!("{}", String::from_utf8_lossy(&out.stderr));
        eprintln!("--- script ---\n{script}");
    }
    out.status.success()
}

#[test]
fn the_poll_reads_a_job_s_status_after_its_liveness_and_not_before() {
    // The two halves of a poll's answer have to come from the same moment,
    // or at least from moments ordered the safe way round.
    //
    // Reading the status first meant they were not. A status read as
    // `running`, a job finishing, and liveness checks a moment later
    // finding the group gone and the supervisor gone is exactly the triple
    // that defines `lost` — so a job that exited cleanly was reported as
    // vanished, its exit code discarded, and because `lost` is terminal the
    // client believed it and stopped looking. It showed up as an
    // intermittent `Lost` where `Exited(7)` belonged, under parallel load.
    //
    // Last is safe in a way first is not: a status only moves forwards, so
    // one read after the liveness checks is either the same or terminal,
    // and a terminal status is what `reconcile` trusts first.
    let script = super::poll_script(&StateRoot::new("/h", "m"), &[], PollScope::Active);

    let status_read = script.find("SD_ST=$(cat").expect("the poll reads a status");
    // One interpreter probes the group and then the supervisor, and the
    // halves of its answer are assigned before the status is read.
    let probe = script
        .find("SD_PAIR=$(python3 -c")
        .expect("the poll probes the group and the supervisor");
    assert!(
        script[probe..].contains("\"$SD_PG\" \"$SD_SP\""),
        "the group is probed before the supervisor:\n{script}"
    );
    let group_check = script
        .find("SD_GROUP_RESULT=${SD_PAIR%%,*}")
        .expect("the poll checks the process group");
    let supervisor_check = script
        .find("SD_SUPERVISOR_RESULT=${SD_PAIR#*,}")
        .expect("the poll checks the supervisor");
    assert!(probe < group_check && probe < supervisor_check, "{script}");

    assert!(
        group_check < status_read,
        "the status is read before the group check, so it can be stale by \
             the time the job is declared dead:\n{script}"
    );
    assert!(
        supervisor_check < status_read,
        "the status is read before the supervisor check:\n{script}"
    );
}

#[test]
fn a_gpu_process_of_ours_is_not_a_foreign_one() {
    // "Foreign" is decided by process group, not by pid: a job's GPU work
    // is usually a *child* of the payload — a python process, a CUDA worker
    // — and a child inherits its parent's group. Comparing pids would call
    // every one of our own workers a stranger and refuse the whole host.
    let mine_and_theirs = "mine\t100\nmine\t200\ngpu\t100\ngpu\t100\ngpu\t999\n";
    assert_eq!(
        super::parse_foreign_gpu(mine_and_theirs),
        1,
        "distinct groups, not processes: two workers of one neighbour are \
             one neighbour"
    );

    // Every card busy with our own work is not a reason to refuse a host.
    assert_eq!(super::parse_foreign_gpu("mine\t100\ngpu\t100\n"), 0);
    // A host with no GPUs, or an idle one, answers the same way.
    assert_eq!(super::parse_foreign_gpu("mine\t100\n"), 0);
    assert_eq!(super::parse_foreign_gpu(""), 0);
    // And a card busy with nothing of ours is entirely foreign.
    assert_eq!(super::parse_foreign_gpu("gpu\t7\ngpu\t8\n"), 2);
}

#[test]
fn the_foreign_gpu_probe_fails_when_nvidia_smi_does() {
    // A failing nvidia-smi used to read as an idle card, so a strict host
    // was scheduled onto blind. A listed process that ended before its
    // group was read is simply gone, though, and must not fail the probe
    // by being the loop's last test.
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-gpu-probe-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let probe = |name: &str, nvidia_smi: &str| {
        let bin = base.join(name);
        fs::create_dir_all(&bin).unwrap();
        test_exec::install_executable(bin.join("nvidia-smi"), nvidia_smi);
        Command::new("sh")
            .arg("-c")
            .arg(super::foreign_gpu_script(&root))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .output()
            .unwrap()
    };

    let failed = probe("failing", "#!/bin/sh\nexit 9\n");
    assert_eq!(
        failed.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert!(
        String::from_utf8_lossy(&failed.stderr).contains("could not list GPU compute"),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );

    let vanished = probe("vanished", "#!/bin/sh\necho 4194304999\n");
    assert!(
        vanished.status.success(),
        "{}",
        String::from_utf8_lossy(&vanished.stderr)
    );
    assert_eq!(
        super::parse_foreign_gpu(&String::from_utf8_lossy(&vanished.stdout)),
        0
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn the_outcome_read_decodes_what_the_payload_printed() {
    use base64::Engine as _;

    // A result line is whatever the payload put on its last non-empty line,
    // which is arbitrary bytes and routinely contains the delimiters a
    // plainer encoding would use — `checkpoint: /path/with=signs`.
    let line = "result: 0.42\tcheckpoint=/tmp/a=b";
    let encoded = general_purpose::STANDARD.encode(line);
    let id = job_id();
    let schema = job::LIFECYCLE_EVENT_SCHEMA;
    let journal = format!(
        "{{\"schema\":\"{schema}\",\"event\":\"supervisor_started\",\"job_id\":\"{id}\"}}\n\
             garbage\n"
    );
    let parsed = super::parse_outcome(
        &format!(
            "result_line={encoded}\nstarted_at=\nended_at={}\nevents={}\n",
            general_purpose::STANDARD.encode("2026-08-22T10:00:00Z"),
            general_purpose::STANDARD.encode(journal),
        ),
        &id,
    );
    assert_eq!(parsed.result_line.as_deref(), Some(line));
    // An empty file is an absent value rather than an empty string: a job
    // that printed nothing has no result line, and `Some("")` would read
    // like one that printed a blank.
    assert_eq!(parsed.started_at, None);
    assert_eq!(parsed.ended_at.as_deref(), Some("2026-08-22T10:00:00Z"));
    // The journal rides on the same exec: read, filtered, counted.
    assert_eq!(parsed.events.events.len(), 1);
    assert_eq!(parsed.events.events[0].event, "supervisor_started");
    assert_eq!(parsed.events.skipped, 1);
    let empty = super::parse_outcome("", &id);
    assert_eq!(empty.result_line, None);
    assert_eq!(empty.events, LifecycleJournal::default());
    assert_eq!(empty.stderr_tail, None);
    assert!(!empty.stderr_tail_truncated);
}

#[test]
fn the_stderr_tail_parser_keeps_complete_bounded_lines() {
    use base64::Engine as _;

    let id = job_id();
    let response = |bytes: &[u8], source_truncated: bool| {
        format!(
            "stderr_tail={}\nstderr_tail_truncated={}\n",
            general_purpose::STANDARD.encode(bytes),
            usize::from(source_truncated)
        )
    };

    let old = super::parse_outcome("started_at=\n", &id);
    assert_eq!(old.stderr_tail, None);
    assert!(!old.stderr_tail_truncated);

    let empty = super::parse_outcome(&response(b"", false), &id);
    assert_eq!(empty.stderr_tail.as_deref(), Some(""));
    assert!(!empty.stderr_tail_truncated);

    let source: String = (0..21).fold(String::new(), |mut text, index| {
        writeln!(text, "diagnostic-{index}").unwrap();
        text
    });
    let parsed = super::parse_outcome(&response(source.as_bytes(), false), &id);
    let expected: String = (1..21).fold(String::new(), |mut text, index| {
        writeln!(text, "diagnostic-{index}").unwrap();
        text
    });
    assert_eq!(parsed.stderr_tail.as_deref(), Some(expected.as_str()));
    assert!(parsed.stderr_tail_truncated);

    let exact = vec![b'x'; STDERR_TAIL_OUTPUT_BYTES];
    let parsed = super::parse_outcome(&response(&exact, false), &id);
    let expected_exact = "x".repeat(STDERR_TAIL_OUTPUT_BYTES);
    assert_eq!(parsed.stderr_tail.as_deref(), Some(expected_exact.as_str()));
    assert!(!parsed.stderr_tail_truncated);

    let over = vec![b'x'; STDERR_TAIL_SOURCE_BYTES];
    let parsed = super::parse_outcome(&response(&over, false), &id);
    assert_eq!(parsed.stderr_tail.as_deref(), Some(""));
    assert!(parsed.stderr_tail_truncated);

    let mut invalid = vec![0xff; 1400];
    invalid.extend_from_slice(b"\nlast\n");
    let parsed = super::parse_outcome(&response(&invalid, false), &id);
    assert_eq!(parsed.stderr_tail.as_deref(), Some("last\n"));
    assert!(parsed.stderr_tail_truncated);
    assert!(
        parsed
            .stderr_tail
            .as_ref()
            .is_some_and(|tail| tail.len() <= STDERR_TAIL_OUTPUT_BYTES)
    );

    let parsed = super::parse_outcome(&response(b"partial-leading\nknown\n", true), &id);
    assert_eq!(parsed.stderr_tail.as_deref(), Some("known\n"));
    assert!(parsed.stderr_tail_truncated);

    let oversized = format!(
        "stderr_tail={}\nstderr_tail_truncated=0\n",
        "A".repeat(STDERR_TAIL_MAX_ENCODED_BYTES + 1)
    );
    let parsed = super::parse_outcome(&oversized, &id);
    assert_eq!(parsed.stderr_tail, None);
    assert!(!parsed.stderr_tail_truncated);
}

/// The journal is read as a bounded tail. A journal longer than its
/// writer's cap loses the first line the cut may have split, so no
/// partial line reaches the parser as a skipped one; a journal within the
/// cap is read whole.
#[cfg(unix)]
#[test]
fn the_outcome_script_reads_the_journal_as_a_bounded_tail() {
    use crate::render::WireCommand;
    use std::path::PathBuf;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-outcome-events-tail-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::new(base.to_str().unwrap(), "machine");
    let id = job_id();
    let directory = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&directory).unwrap();
    let tmp = base.join("tmp");
    fs::create_dir_all(&tmp).unwrap();
    let line = |event: &str| {
        format!(
            "{{\"schema\":\"{}\",\"event\":\"{event}\",\"job_id\":\"{id}\"}}\n",
            job::LIFECYCLE_EVENT_SCHEMA
        )
    };
    let read = || {
        let wire = WireCommand::default().render(&super::outcome_script(&root, &id));
        let output = Command::new("sh")
            .arg("-c")
            .arg(wire)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        super::parse_outcome(&String::from_utf8(output.stdout).unwrap(), &id).events
    };
    let cap = usize::try_from(job::LIFECYCLE_EVENT_CAP_BYTES).unwrap();

    // One damaged line far longer than the cap, then a good one.
    let mut damaged = vec![b'x'; 2 * cap];
    damaged.push(b'\n');
    damaged.extend_from_slice(line("supervisor_started").as_bytes());
    fs::write(directory.join("events.jsonl"), damaged).unwrap();
    let journal = read();
    let names: Vec<&str> = journal.events.iter().map(|e| e.event.as_str()).collect();
    assert_eq!(names, ["supervisor_started"]);
    assert_eq!(journal.skipped, 0, "the cut line must not reach the parser");

    let whole = format!("{}{}", line("supervisor_started"), line("payload_started"));
    fs::write(directory.join("events.jsonl"), whole).unwrap();
    let journal = read();
    assert_eq!(journal.events.len(), 2);
    assert_eq!(journal.skipped, 0);

    fs::remove_file(directory.join("events.jsonl")).unwrap();
    let journal = read();
    assert!(journal.events.is_empty() && journal.skipped == 0);

    let _ = fs::remove_dir_all(base);
}

#[cfg(unix)]
#[test]
fn the_isolated_outcome_script_reads_a_bounded_stderr_tail() {
    use crate::render::WireCommand;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-outcome-stderr-tail-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::new(base.to_str().unwrap(), "machine");
    let id = job_id();
    let directory = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&directory).unwrap();
    let tmp = base.join("tmp");
    fs::create_dir_all(&tmp).unwrap();
    let source: String = (0..25).fold(String::new(), |mut text, index| {
        writeln!(text, "diagnostic-{index}").unwrap();
        text
    });
    fs::write(directory.join("stderr.log"), source).unwrap();
    let sentinel = base.join("sentinel");
    fs::write(&sentinel, b"untouched").unwrap();
    let planted = directory.join(format!(".spacedeck-outcome-stderr-tail.{}", process::id()));
    unix::fs::symlink(&sentinel, &planted).unwrap();
    fs::set_permissions(&directory, PermissionsExt::from_mode(0o555)).unwrap();

    let run = || {
        let wire = WireCommand::default().render(&super::outcome_script(&root, &id));
        let output = Command::new("sh")
            .arg("-c")
            .arg(wire)
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let stdout = run();
    let parsed = super::parse_outcome(&stdout, &id);
    let expected: String = (5..25).fold(String::new(), |mut text, index| {
        writeln!(text, "diagnostic-{index}").unwrap();
        text
    });
    assert_eq!(parsed.stderr_tail.as_deref(), Some(expected.as_str()));
    assert!(parsed.stderr_tail_truncated);
    assert_eq!(fs::read(&sentinel).unwrap(), b"untouched");
    assert!(planted.exists());
    fs::set_permissions(&directory, PermissionsExt::from_mode(0o755)).unwrap();

    fs::remove_file(directory.join("stderr.log")).unwrap();
    let missing = super::parse_outcome(&run(), &id);
    assert_eq!(missing.stderr_tail, None);
    assert!(!missing.stderr_tail_truncated);

    fs::write(directory.join("stderr.log"), b"").unwrap();
    let empty = super::parse_outcome(&run(), &id);
    assert_eq!(empty.stderr_tail.as_deref(), Some(""));
    assert!(!empty.stderr_tail_truncated);
    assert!(fs::read_dir(&tmp).unwrap().next().is_none());

    let _ = fs::remove_dir_all(base);
}

#[test]
fn every_generated_script_parses_as_posix_sh() {
    let mut spec = spec();
    let root = spec.state_root.clone();
    assert!(parses(&launch(&spec).unwrap().script));
    spec.setsid_wait = false;
    assert!(parses(&launch(&spec).unwrap().script));
    spec.log_cap_bytes = 0;
    assert!(parses(&launch(&spec).unwrap().script));
    assert!(parses(&super::poll_script(
        &root,
        &[job_id()],
        PollScope::Active
    )));
    assert!(parses(&super::poll_script(&root, &[], PollScope::All)));
    assert!(parses(&super::claim_slots_script(&root, &job_id(), 2, 8)));
    assert!(parses(&super::foreign_gpu_script(&root)));
    assert!(parses(&super::outcome_script(&root, &job_id())));
}

#[test]
fn the_generated_payload_and_supervisor_parse_on_their_own() {
    // They are written to files and run by a fresh `sh`, so a syntax error
    // in one of them would not be caught by parsing the launcher.
    let spec = spec();
    assert!(parses(&super::payload_script(&spec).unwrap()));
    assert!(parses(&super::supervisor_script(&spec)));
    let mut degraded = spec;
    degraded.setsid_wait = false;
    assert!(parses(&super::payload_script(&degraded).unwrap()));
    assert!(parses(&super::supervisor_script(&degraded)));
}

#[test]
fn a_failed_supervisor_handoff_records_lost_and_returns_its_lease() {
    // A failed `setsid` used to leave an active `launching` record and its
    // slot forever. Exercise the target script with a failing stand-in so
    // the recovery path is checked against a real shell and filesystem.
    use std::path::PathBuf;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-launch-failure-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(&base).unwrap();
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let id = job_id();
    let claim = Command::new("sh")
        .arg("-c")
        .arg(super::claim_slots_script(&root, &id, 1, 1))
        .output()
        .unwrap();
    assert!(
        claim.status.success(),
        "{}",
        String::from_utf8_lossy(&claim.stderr)
    );
    let slots = parse_claim(&String::from_utf8_lossy(&claim.stdout)).unwrap();
    let mut launch_spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["true".to_owned()]),
        JobMeta { slots, ..meta() },
    );
    launch_spec.log_cap_bytes = 0;

    let fake_bin = base.join("bin");
    fs::create_dir_all(&fake_bin).unwrap();
    let fake_setsid = fake_bin.join("setsid");
    test_exec::install_executable(&fake_setsid, "#!/bin/sh\nexit 1\n");
    let path = format!("{}:/usr/bin:/bin", fake_bin.display());
    let out = Command::new("sh")
        .arg("-c")
        .arg(launch(&launch_spec).unwrap().script)
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("launch=indeterminate"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert_eq!(
        fs::read_to_string(PathBuf::from(root.job_dir(&id)).join("status")).unwrap(),
        "lost\n"
    );
    assert!(!PathBuf::from(root.active_entry(&id)).exists());
    assert!(
        !PathBuf::from(&launch_spec.meta.slots[0])
            .join(id.as_str())
            .exists()
    );
    assert!(
        !PathBuf::from(root.path())
            .join("claims")
            .join(id.as_str())
            .exists()
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
#[allow(clippy::too_many_lines)]
fn concurrent_same_id_gpu_claims_leave_one_lease_during_delayed_publication() {
    // The absent-job probe happens before the target claim. Without a
    // target-side id reservation, callers can each reserve a different GPU,
    // then one loses the atomic job-directory mkdir while its child lease
    // remains stranded until a later cleanup path runs.
    use std::io::Write as _;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-same-id-gpu-race-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let id = job_id();
    let claim = super::claim_slots_script(&root, &id, 1, 2);

    let mut claimers = Vec::new();
    for _ in 0..2 {
        claimers.push(
            Command::new("sh")
                .arg("-c")
                .arg(&claim)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
    }
    let outputs: Vec<_> = claimers
        .into_iter()
        .map(|child| child.wait_with_output().unwrap())
        .collect();
    let claimed = outputs
        .iter()
        .filter(|output| String::from_utf8_lossy(&output.stdout).contains("result=claimed"))
        .count();
    let existing = outputs
        .iter()
        .filter(|output| String::from_utf8_lossy(&output.stdout).contains("result=existing"))
        .count();
    assert_eq!(claimed, 1, "claim outputs: {outputs:?}");
    assert_eq!(existing, 1, "claim outputs: {outputs:?}");

    let slots = outputs
        .iter()
        .find_map(|output| parse_claim(&String::from_utf8_lossy(&output.stdout)))
        .expect("the winning claim did not report its slot");
    assert_eq!(slots.len(), 1);

    let mut spec = LaunchSpec::new(
        root.clone(),
        id.clone(),
        RenderedCommand::Argv(vec!["sleep".to_owned(), "1".to_owned()]),
        JobMeta {
            slots: slots.clone(),
            ..meta()
        },
    );
    spec.log_cap_bytes = 0;
    let rendered = launch(&spec).unwrap();
    // Keep the winner between its atomic job-directory claim and metadata
    // publication. The losing claim must observe the reservation and must not
    // acquire a second GPU child lease in this interval.
    let marker = rendered.script.find("meta.json.tmp").unwrap();
    let line_start = rendered.script[..marker].rfind('\n').unwrap() + 1;
    let mut delayed_script = rendered.script;
    delayed_script.insert_str(line_start, "sleep 1\n");

    let mut winner = Command::new("sh")
        .arg("-c")
        .arg(delayed_script)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    winner.stdin.take().unwrap().write_all(&[]).unwrap();

    let job_dir = PathBuf::from(root.job_dir(&id));
    let deadline = Instant::now() + Duration::from_secs(3);
    while !job_dir.is_dir() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(job_dir.is_dir(), "winner never claimed its job directory");
    assert!(
        !job_dir.join("meta.json").exists(),
        "winner published metadata before the delayed window was checked"
    );

    let loser = Command::new("sh").arg("-c").arg(&claim).output().unwrap();
    assert!(loser.status.success(), "{loser:?}");
    assert_eq!(
        String::from_utf8_lossy(&loser.stdout).trim(),
        "result=existing"
    );
    let held_children = fs::read_dir(root.path().to_owned() + "/slots")
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|slot| fs::read_dir(slot.path()).ok())
        .flat_map(|children| children.filter_map(Result::ok))
        .filter(|child| child.file_name() == id.as_str())
        .count();
    assert_eq!(held_children, 1, "the loser acquired a second GPU lease");
    assert!(
        PathBuf::from(root.path())
            .join("claims")
            .join(id.as_str())
            .is_dir(),
        "the winner's id claim was lost during delayed publication"
    );

    let winner_output = winner.wait_with_output().unwrap();
    assert!(winner_output.status.success(), "{winner_output:?}");
    let release_deadline = Instant::now() + Duration::from_secs(8);
    while slots[0].is_empty() && Instant::now() < release_deadline {
        thread::sleep(Duration::from_millis(10));
    }
    while PathBuf::from(&slots[0]).exists() && Instant::now() < release_deadline {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !PathBuf::from(&slots[0]).exists(),
        "winner lease was not released after terminal completion"
    );
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn the_supervisor_detaches_its_standard_descriptors() {
    // Without this, sshd holds the channel open until the payload's fds
    // reach EOF and every submit blocks for the job's lifetime — 5.2 s
    // against 0.18 s, measured. Detachment is the entire point.
    let script = launch(&spec()).unwrap().script;
    assert!(script.contains("</dev/null >/dev/null 2>&1 &"), "{script}");
}

#[test]
fn the_payload_runs_in_a_second_session() {
    // Cancellation kills the payload's group. A supervisor sharing that
    // group would be killed by the cancel it is meant to record.
    let supervisor = super::supervisor_script(&spec());
    assert!(supervisor.contains("setsid --wait sh \"$SD_DIR/payload.sh\""));
}

#[test]
fn a_killing_record_without_a_code_never_writes_a_bare_exited() {
    // `payload_done` can exist while `SD_CODE` is empty (the degraded path
    // reads the code from a second marker). The `killing` arm used to
    // write `exited:` with nothing after the colon; it must demand a code,
    // exactly as the default arm does, and otherwise let the controller
    // state classify the outcome.
    for supervisor in [super::supervisor_script(&spec()), {
        let mut degraded = spec();
        degraded.setsid_wait = false;
        super::supervisor_script(&degraded)
    }] {
        assert!(
                supervisor.contains(
                    "if [ \"$SD_NATURAL\" = yes ] && [ -n \"$SD_CODE\" ]; then SD_ST=\"exited:$SD_CODE\""
                ),
                "{supervisor}"
            );
        assert!(
            !supervisor.contains("if [ \"$SD_NATURAL\" = yes ]; then"),
            "{supervisor}"
        );
    }
}

#[test]
fn the_drain_never_probes_group_zero_and_leaves_with_its_directory() {
    // `killpg(0, 0)` asks about the supervisor's own group, which is
    // always alive; the poll's guard rejects a leading zero and so must
    // the drain. And a job directory removed under the supervisor leaves
    // nothing to write into, so the loop exits rather than waiting on a
    // controller state it can never read.
    let mut uncapped = spec();
    uncapped.log_cap_bytes = 0;
    let supervisor = super::supervisor_script(&uncapped);
    assert!(
        supervisor.contains(
            "  ''|0*|*[!0-9]*) : ;;\n  *)\n    while :; do\n      [ -d \"$SD_DIR\" ] || exit 0\n"
        ),
        "{supervisor}"
    );
    let mut capped = spec();
    capped.log_cap_bytes = 4096;
    let capped = super::supervisor_script(&capped);
    assert!(
            capped.contains("if [ ! -d \"$SD_DIR\" ]; then\n        trap '' TERM\n        kill -TERM 0 2>/dev/null || true\n        wait \"$SD_WATCH\" 2>/dev/null || true\n        trap - TERM\n        exit 0\n      fi"),
            "{capped}"
        );
}

#[test]
fn the_supervisor_never_asks_setsid_to_fork() {
    // `--fork` makes `wait` return immediately, so the supervisor records
    // exited:0 while the payload runs on and the slot is released under a
    // live GPU job.
    let supervisor = super::supervisor_script(&spec());
    assert!(!supervisor.contains("--fork"), "{supervisor}");
}

#[test]
fn the_payload_is_never_a_pipeline() {
    // `$?` would become the filter's status. /bin/sh is dash on Debian and
    // Ubuntu, dash has no pipefail, and every job would record exited:0.
    let payload = super::payload_script(&spec()).unwrap();
    assert!(
        payload.lines().any(|line| line.trim() == "'sleep' '1'"),
        "{payload}"
    );
    assert!(payload.contains("payload_done.tmp"), "{payload}");
}

#[test]
fn the_payload_resets_the_signal_dispositions_it_inherited() {
    // Backgrounding sets SIGINT and SIGQUIT to ignore in a POSIX shell, and
    // an ignored disposition survives exec — the payload would inherit a
    // permanently deaf Ctrl-C.
    let payload = super::payload_script(&spec()).unwrap();
    assert!(payload.contains("trap - HUP INT QUIT"), "{payload}");
}

#[test]
fn secrets_never_appear_in_the_command_string() {
    // The command string becomes /proc/<pid>/cmdline, mode 0444, readable
    // by every other user on a shared lab host.
    let mut spec = spec();
    spec.env
        .insert("WANDB_API_KEY".to_owned(), "s3cret-value".to_owned());
    let launch = launch(&spec).unwrap();
    assert!(!launch.script.contains("s3cret-value"), "{}", launch.script);
    assert!(
        !launch.script.contains("WANDB_API_KEY"),
        "{}",
        launch.script
    );
    let payload = String::from_utf8(launch.stdin).unwrap();
    assert!(payload.starts_with("WANDB_API_KEY="));
    assert!(payload.ends_with('\0'));
    assert!(!payload.contains("s3cret-value"), "the value is encoded");
}

#[test]
fn reclaim_parser_preserves_unknown_liveness_and_prepublication_results() {
    assert_eq!(
        super::parse_reclaim("result=owner_unknown\n"),
        Reclaim::OwnerUnknown
    );
    assert_eq!(super::parse_reclaim("result=not_lost\n"), Reclaim::NotLost);
    assert!(
        super::reclaim_slot_script(&StateRoot::new("/h", "m"), "/h/slot", &job_id(), "tomb")
            .contains("os.killpg")
    );
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs setsid")]
fn reclaiming_a_lost_tenant_preserves_live_sibling_reservations() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-reclaim-tenant-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let tenants = Path::new(root.path()).join("tenants");
    let owner = job_id();
    fs::create_dir_all(tenants.join(owner.as_str())).unwrap();
    fs::create_dir_all(tenants.join("live-sibling")).unwrap();
    let job_dir_path = root.job_dir(&owner);
    let job_dir = Path::new(&job_dir_path);
    fs::create_dir_all(job_dir).unwrap();
    fs::write(job_dir.join("status"), "lost\n").unwrap();
    fs::write(job_dir.join("pgid"), format!("{}\n", dead_process_group())).unwrap();
    let script =
        super::reclaim_slot_script(&root, tenants.to_str().unwrap(), &owner, "tenant-tomb");
    let out = Command::new("sh").arg("-c").arg(script).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        super::parse_reclaim(&String::from_utf8_lossy(&out.stdout)),
        Reclaim::Reclaimed
    );
    assert!(!tenants.join(owner.as_str()).exists());
    assert!(
        tenants.join("live-sibling").is_dir(),
        "reclaim removed a live tenant's reservation"
    );
    fs::remove_dir_all(base).unwrap();
}

#[test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs setsid")]
fn reclaim_cannot_remove_a_new_owner_after_the_slot_parent_is_replaced() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-reclaim-replaced-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let slot = Path::new(root.path()).join("slots/0");
    let owner = job_id();
    fs::create_dir_all(slot.join(owner.as_str())).unwrap();
    let job_dir_path = root.job_dir(&owner);
    let job_dir = Path::new(&job_dir_path);
    fs::create_dir_all(job_dir).unwrap();
    fs::write(job_dir.join("status"), "lost\n").unwrap();
    fs::write(job_dir.join("pgid"), format!("{}\n", dead_process_group())).unwrap();
    // Interpose exactly at the namespace mutation, after the generated
    // ownership check: normal cleanup releases the old slot and a new job
    // claims the same parent before this reclaimer resumes.
    let intercept = format!(
        "mv() {{ rmdir {old}; rmdir {slot}; mkdir -p {new}; command mv \"$@\"; }}\n",
        old = render::sh_quote(slot.join(owner.as_str()).to_str().unwrap()),
        slot = render::sh_quote(slot.to_str().unwrap()),
        new = render::sh_quote(slot.join("new-owner").to_str().unwrap()),
    );
    let script = super::reclaim_slot_script(&root, slot.to_str().unwrap(), &owner, "replaced-tomb");
    let out = Command::new("sh")
        .arg("-c")
        .arg(format!("{intercept}{script}"))
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert_eq!(
        super::parse_reclaim(&String::from_utf8_lossy(&out.stdout)),
        Reclaim::Raced
    );
    assert!(
        slot.join("new-owner").is_dir(),
        "reclaim removed the replacement owner's reservation"
    );
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn an_environment_value_round_trips_through_the_payload_and_the_shell() {
    // The end-to-end property: whatever goes into `env`, the payload's
    // process sees the same bytes. Newlines and `$(...)` included — the
    // latter must arrive as text, not as an executed command.
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-env-test-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let mut env = BTreeMap::new();
    env.insert("PLAIN".to_owned(), "hello world".to_owned());
    env.insert("MULTI".to_owned(), "line1\nline2\n".to_owned());
    env.insert(
        "TRICKY".to_owned(),
        "$(touch /tmp/pwned) 'q' \"d\"".to_owned(),
    );
    let payload = super::env_payload(&env).unwrap();
    fs::write(dir.join("env"), &payload).unwrap();

    // The reader, lifted verbatim out of the generated payload script.
    let generated = super::payload_script(&spec()).unwrap();
    let reader_start = generated.find("if [ -s").unwrap();
    // Stop before the lifecycle status guard; ending at its `printf`
    // would include the newly added `if` without its closing `fi`.
    let reader_end = generated.find("SD_CURRENT=").unwrap();
    let reader = &generated[reader_start..reader_end];
    let script = format!(
        "SD_DIR={}\n{reader}\nprintf '%s|%s|%s' \"$PLAIN\" \"$MULTI\" \"$TRICKY\"\n",
        render::sh_quote(dir.to_str().unwrap())
    );
    let out = Command::new("sh").arg("-c").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "hello world|line1\nline2\n|$(touch /tmp/pwned) 'q' \"d\""
    );
    assert!(
        !Path::new("/tmp/pwned").exists(),
        "the value was executed rather than assigned"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_hostile_argv_element_cannot_become_a_second_command() {
    let mut spec = spec();
    spec.command = RenderedCommand::Argv(vec![
        "echo".to_owned(),
        "; rm -rf ~; echo".to_owned(),
        "$(whoami)".to_owned(),
    ]);
    let payload = super::payload_script(&spec).unwrap();
    assert!(
        payload
            .lines()
            .any(|line| line.trim() == r"'echo' '; rm -rf ~; echo' '$(whoami)'"),
        "{payload}"
    );
}

#[test]
fn the_shell_form_is_emitted_without_exec_so_a_pipeline_still_works() {
    let mut spec = spec();
    spec.command = RenderedCommand::Shell("ls | wc -l".to_owned());
    let payload = super::payload_script(&spec).unwrap();
    assert!(payload.lines().any(|line| line.trim() == "ls | wc -l"));
    assert!(parses(&payload));
}

#[test]
fn a_command_carrying_nul_is_refused_rather_than_dropped_on_the_target() {
    let mut spec = spec();
    spec.command = RenderedCommand::Argv(vec!["printf".to_owned(), "a\0b".to_owned()]);
    assert!(matches!(launch(&spec), Err(LaunchError::ContainsNul)));
    spec.command = RenderedCommand::Shell("printf 'a\0b'".to_owned());
    assert!(matches!(launch(&spec), Err(LaunchError::ContainsNul)));
}

#[test]
fn a_command_carrying_the_here_document_terminator_is_refused() {
    let mut spec = spec();
    spec.command = RenderedCommand::Shell(format!(
        "echo one\nSPACEDECK_EOF_{}\necho two",
        &job_id().as_str()[3..]
    ));
    assert!(matches!(
        launch(&spec),
        Err(LaunchError::TerminatorCollision { .. })
    ));
}

#[test]
fn the_here_document_terminators_are_quoted() {
    // An unquoted terminator would expand the generated scripts' own `$`
    // and backticks at write time, in the wrong process at the wrong
    // moment.
    let script = launch(&spec()).unwrap().script;
    assert!(script.contains("<<'SPACEDECK_EOF_"), "{script}");
}

#[test]
fn the_supervisor_waits_for_the_group_and_not_only_for_the_leader() {
    // `train.sh` ending in `tensorboard --logdir . &` outlives its leader.
    // Releasing the slot when `wait` returns frees a busy card, and marking
    // the job terminal makes the survivor uncancellable.
    let supervisor = super::supervisor_script(&spec());
    let wait = supervisor.find("SD_CODE=$?").unwrap();
    let drain = supervisor.find("SD_DRAIN_STATE=").unwrap();
    let release = supervisor.find("rmdir \"$SD_SLOT\"").unwrap();
    assert!(wait < drain && drain < release, "{supervisor}");
}

#[test]
fn the_supervisor_releases_slots_without_rm_rf() {
    // Between reading a lease's owner and deleting it, that owner may have
    // released and a new job claimed the slot; `rm -rf` would then destroy
    // a live lease.
    let supervisor = super::supervisor_script(&spec());
    assert!(supervisor.contains("rmdir \"$SD_SLOT\""), "{supervisor}");
    assert!(!supervisor.contains("rm -rf"), "{supervisor}");
}

#[test]
fn the_supervisor_leaves_the_active_index_after_writing_the_status() {
    let supervisor = super::supervisor_script(&spec());
    let status = supervisor.find("mv \"$SD_DIR/status.tmp\"").unwrap();
    let index = supervisor.find("rm -f \"$SD_STATE/active").unwrap();
    assert!(
        status < index,
        "the index entry must outlive the status write"
    );
}

#[test]
fn a_status_that_cannot_be_published_keeps_the_leases_and_the_index() {
    // A failed status write used to announce `status_written`, release the
    // slots and leave the active index anyway, so a job vanished from the
    // cheap poll with a status that never became terminal. Run the
    // epilogue against a real shell and filesystem, first with the write
    // failing and then with it succeeding.
    use std::path::PathBuf;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-status-unpublished-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.to_str().unwrap(), "machine");
    let id = job_id();
    let dir = PathBuf::from(root.job_dir(&id));
    let slot = PathBuf::from(root.path()).join("slots").join("0");
    let owner = slot.join(id.as_str());
    let active = PathBuf::from(root.active_entry(&id));
    let claim = PathBuf::from(root.path()).join("claims").join(id.as_str());
    fs::create_dir_all(&owner).unwrap();
    fs::create_dir_all(&claim).unwrap();
    fs::create_dir_all(active.parent().unwrap()).unwrap();
    fs::write(&active, "").unwrap();
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("status"), "running\n").unwrap();
    fs::write(dir.join("slots"), format!("{}\n", slot.display())).unwrap();
    fs::write(dir.join("payload_done"), "").unwrap();
    // A directory where the temporary status goes fails the write the way
    // a full disk does.
    fs::create_dir(dir.join("status.tmp")).unwrap();

    let mut script = "SD_DIR=\"$1\"\nSD_STATE=\"$2\"\nSD_JOB=\"$3\"\nSD_CODE=0\n".to_owned();
    super::write_supervisor_epilogue(&mut script, false);
    let run = || {
        let out = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .arg("sh")
            .arg(&dir)
            .arg(root.path())
            .arg(id.as_str())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    let events = || fs::read_to_string(dir.join("events.jsonl")).unwrap_or_default();

    run();
    assert_eq!(fs::read_to_string(dir.join("status")).unwrap(), "running\n");
    assert!(owner.exists(), "the lease was released");
    assert!(active.exists(), "the job left the active index");
    assert!(claim.exists(), "the claim was released");
    assert!(!events().contains("status_written"), "{}", events());

    fs::remove_dir(dir.join("status.tmp")).unwrap();
    run();
    assert_eq!(
        fs::read_to_string(dir.join("status")).unwrap(),
        "exited:0\n"
    );
    assert!(!owner.exists() && !slot.exists());
    assert!(!active.exists());
    assert!(!claim.exists());
    assert!(events().contains("status_written"), "{}", events());
    let _ = fs::remove_dir_all(&base);
}

#[test]
fn the_supervisor_drains_on_the_controller_and_never_on_a_bare_probe() {
    // Both branches end the wait on the controller's terminal
    // state or on a positive `absent`; neither branch asks `kill -0`.
    let mut spec = spec();
    for setsid_wait in [true, false] {
        spec.setsid_wait = setsid_wait;
        let supervisor = super::supervisor_script(&spec);
        assert!(
            !supervisor.contains("kill -0 -\"$SD_PG\""),
            "setsid_wait={setsid_wait}: {supervisor}"
        );
        assert!(
            supervisor.contains("drained|terminated|killed) break"),
            "setsid_wait={setsid_wait}: {supervisor}"
        );
        assert!(
            supervisor.contains("[ \"$SD_DRAIN_PROBE\" = absent ] && break"),
            "setsid_wait={setsid_wait}: {supervisor}"
        );
        let drain = supervisor.find("SD_DRAIN_STATE=").unwrap();
        let code = supervisor.find("SD_CODE=").unwrap();
        let status = supervisor.find("mv \"$SD_DIR/status.tmp\"").unwrap();
        assert!(drain < status, "the drain must precede the status write");
        if setsid_wait {
            assert!(code < drain, "the exit code is captured before draining");
        } else {
            assert!(drain < code, "the exit code is read after draining");
        }
    }
}

// A poll over every retained job (`PollScope::All`) runs the row body once
// per directory, so each interpreter start in it is paid per job: the
// group and supervisor probes used to start two.
#[test]
fn the_poll_script_starts_one_interpreter_per_row() {
    let script = super::poll_script(&StateRoot::new("/h", "m"), &[], PollScope::All);
    let starts = script.matches("python3 -c").count();
    // The row's pair probe, plus the start-key bound check, which only
    // runs for a 20-digit key.
    assert_eq!(starts, 2, "{script}");
    assert_eq!(
        script.matches("SD_PAIR=$(python3 -c").count(),
        1,
        "{script}"
    );
}

/// A requested job that the listing already reported gets one row, not a
/// second one read a moment later: a job that finished between the two
/// reads gave a gang watch two different rows for one member, which it
/// refuses as conflicting membership.
#[cfg(unix)]
#[test]
fn a_requested_job_the_listing_reported_gets_one_row() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-poll-one-row-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let listed = job_id();
    let retained = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEX").unwrap();
    let absent = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEZ").unwrap();
    for id in [&listed, &retained] {
        let directory = PathBuf::from(root.job_dir(id));
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("status"), b"succeeded\n").unwrap();
    }
    fs::create_dir_all(root.active_dir()).unwrap();
    fs::write(root.active_entry(&listed), b"").unwrap();
    let requested = [listed.clone(), retained.clone(), listed.clone(), absent];

    let rows = |scope| {
        let script = super::poll_script(&root, &requested, scope);
        let output = Command::new("sh").arg("-c").arg(&script).output().unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        let count = |id: &JobId| {
            stdout
                .lines()
                .filter(|line| line.starts_with(&format!("job\t{id}\t")))
                .count()
        };
        let complete = stdout
            .lines()
            .find_map(|line| line.strip_prefix("poll_complete\t"))
            .map(str::to_owned);
        (count(&listed), count(&retained), complete)
    };
    let active = rows(PollScope::Active);
    let all = rows(PollScope::All);
    let _ = fs::remove_dir_all(&base);

    assert_eq!(active, (1, 1, Some("2".to_owned())));
    assert_eq!(all, (1, 1, Some("2".to_owned())));
}

#[test]
fn the_poll_script_checks_the_group_and_not_the_leader() {
    let script = super::poll_script(&StateRoot::new("/h", "m"), &[], PollScope::Active);
    assert!(
        script.contains("SD_GROUP_RESULT=${SD_PAIR%%,*}")
            && script.contains("os.killpg(int(arg), 0)"),
        "{script}"
    );
    assert!(script.contains("SD_D/run_identity"), "{script}");
    assert!(script.contains("SD_META_SCHEMA"), "{script}");
    assert!(script.contains("SD_RUN_IDENTITY=invalid"), "{script}");
    assert!(
        script.contains("$SD_LIVENESS\" \"$SD_RUN_IDENTITY\""),
        "{script}"
    );
}

#[test]
fn the_token_and_foreign_scripts_parse_as_posix_sh() {
    let root = StateRoot::new("/h", "m");
    assert!(parses(&super::claim_token_script(&root, "abc123", "sd-x")));
    assert!(parses(&super::token_lookup_script(&root, "abc123")));
    assert!(parses(&super::foreign_jobs_script("/home/user")));
    assert!(parses(&super::store_manifest_script(
        &root,
        "sweep",
        "[manifest]\nname = \"x\"\n",
        "-d"
    )));
    assert!(parses(&super::store_manifest_script(
        &root,
        "sweep",
        "[manifest]\nname = \"x\"\n",
        "-D"
    )));
    assert!(parses(&super::read_manifest_script(&root, "sweep")));
}

#[test]
fn a_token_claim_parses_all_three_outcomes() {
    use crate::token::TokenClaim;

    assert_eq!(super::parse_token_claim("result=won\n"), TokenClaim::Won);
    assert_eq!(
        super::parse_token_claim("result=lost\nowner=sweep-a\n"),
        TokenClaim::Lost {
            owner: "sweep-a".to_owned()
        }
    );
    // A claim with no owner recorded yet is pending, never lost: the caller
    // must retry rather than report "already submitted, id unknown".
    assert_eq!(
        super::parse_token_claim("result=lost\n"),
        TokenClaim::Pending
    );
    assert_eq!(
        super::parse_token_claim("result=pending\n"),
        TokenClaim::Pending
    );
    assert_eq!(super::parse_token_claim(""), TokenClaim::Pending);
}

#[test]
fn a_stored_manifest_round_trips_through_its_encoding() {
    let root = StateRoot::new("/h", "m");
    let text = "[manifest]\nname = \"x\"\non = \"edge\"\n";
    let script = super::store_manifest_script(&root, "x", text, "-d");
    // The text is encoded, never inlined: a manifest is user-authored and
    // could contain any here-document terminator this code might invent.
    assert!(!script.contains("[manifest]"), "{script}");
    let encoded = general_purpose::STANDARD.encode(text.as_bytes());
    assert_eq!(
        super::parse_stored_manifest(&format!("result=found\ndata={encoded}\n")),
        Ok(Some(text.to_owned()))
    );
    assert_eq!(super::parse_stored_manifest("result=absent\n"), Ok(None));
}

#[test]
fn a_reply_with_more_than_one_result_line_is_not_an_answer() {
    // The script prints exactly one `result=` line. A reply with two was once
    // decided by whichever came first, so `absent` ahead of `found` read as a
    // manifest that was never stored, and a resume began from nothing.
    let encoded = general_purpose::STANDARD.encode(b"x");
    for reply in [
        format!("result=absent\nresult=found\ndata={encoded}\n"),
        format!("result=found\ndata={encoded}\nresult=absent\n"),
        "result=absent\nresult=absent\n".to_owned(),
    ] {
        assert_eq!(
            super::parse_stored_manifest(&reply),
            Err("more than one result line".to_owned()),
            "{reply:?}"
        );
    }
}

#[test]
fn storing_a_manifest_uses_the_probed_decoder_and_admits_failure() {
    // Two defects in one line, both of them only visible off Linux. The
    // decoder was hard-coded to `-d` while the probe already knew some
    // hosts spell it `-D`, and `result=stored` was printed unconditionally
    // — so on macOS the store failed and reported success, and `resume`
    // went looking for a manifest that had never been written.
    let root = StateRoot::new("/h", "m");
    let bsd = super::store_manifest_script(&root, "x", "[manifest]\n", "-D");
    assert!(bsd.contains("base64 -D"), "{bsd}");
    assert!(!bsd.contains("base64 -d"), "{bsd}");

    let gnu = super::store_manifest_script(&root, "x", "[manifest]\n", "-d");
    assert!(gnu.contains("base64 -d"), "{gnu}");

    for script in [&gnu, &bsd] {
        // The announcement is inside the success branch, and there is a
        // branch to be inside.
        assert!(script.contains("result=failed"), "{script}");
        let stored = script.find("result=stored").unwrap();
        let opens = script.find("if printf").unwrap();
        let closes = script.rfind("\nfi").unwrap();
        assert!(opens < stored && stored < closes, "{script}");
    }
}

#[test]
fn a_manifest_store_actually_writes_what_it_was_given() {
    // `sh -n` proves the script parses; this proves it does the thing.
    use std::io::Write as _;

    let home =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-store-{}", process::id()));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(&home).unwrap();
    let root = StateRoot::new(home.to_str().unwrap(), "m");
    let text = "[manifest]\nname = \"x\"\non = \"edge\"\n";

    let mut child = Command::new("sh")
        .arg("-c")
        .arg(super::store_manifest_script(&root, "sweep", text, "-d"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&super::manifest_stdin_payload(text))
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(String::from_utf8_lossy(&out.stdout).contains("result=stored"));
    assert_eq!(
        fs::read_to_string(Path::new(&root.manifest_dir("sweep")).join("manifest.toml")).unwrap(),
        text
    );

    // A malformed frame fails, and says so rather than leaving a truncated
    // file behind under a success report.
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(super::store_manifest_script(&root, "broken", text, "-d"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"not-a-manifest-frame\n")
        .unwrap();
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("result=failed"), "{stdout}");
    assert!(
        !Path::new(&root.manifest_dir("broken"))
            .join("manifest.toml")
            .exists()
    );

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn a_manifest_store_refuses_nuls_in_frame_boundaries() {
    use std::io::Write as _;

    let home = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-manifest-nul-boundaries-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(&home).unwrap();
    let root = StateRoot::new(home.to_str().unwrap(), "m");
    let old_text = "[manifest]\nname = \"old α\"\n# old line\n";
    let new_text = "[manifest]\nname = \"new β\"\n# new line\n";
    let manifest = Path::new(&root.manifest_dir("sweep")).join("manifest.toml");

    let store = |manifest_id: &str, script_text: &str, frame: &[u8], prefix: &str| {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "{prefix}{}",
                super::store_manifest_script(&root, manifest_id, script_text, "-d")
            ))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(frame).unwrap();
        child.wait_with_output().unwrap()
    };

    let initial = store(
        "sweep",
        old_text,
        &super::manifest_stdin_payload(old_text),
        "",
    );
    assert!(
        initial.status.success(),
        "{}",
        String::from_utf8_lossy(&initial.stdout)
    );
    assert_eq!(fs::read(&manifest).unwrap(), old_text.as_bytes());

    let mut header_nul = super::manifest_stdin_payload(new_text);
    header_nul.insert("SPACEDECK_MANIFEST_V1 ".len(), 0);
    let mut trailer_nul = super::manifest_stdin_payload(new_text);
    trailer_nul.insert(trailer_nul.len() - 1, 0);
    let mut tail_nul = super::manifest_stdin_payload(new_text);
    tail_nul.push(0);

    for (label, frame) in [
        ("header-nul", header_nul),
        ("trailer-nul", trailer_nul),
        ("tail-nul", tail_nul),
    ] {
        let out = store("sweep", new_text, &frame, "");
        assert!(!out.status.success(), "{label}: NUL frame was accepted");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "result=failed\n",
            "{label}: unexpected output"
        );
        assert_eq!(fs::read(&manifest).unwrap(), old_text.as_bytes(), "{label}");
        assert!(
            fs::read_dir(manifest.parent().unwrap())
                .unwrap()
                .all(|entry| entry.unwrap().file_name() == "manifest.toml"),
            "{label}: temporary frame remained"
        );
    }

    let replacement = store(
        "sweep",
        new_text,
        &super::manifest_stdin_payload(new_text),
        "",
    );
    assert!(
        replacement.status.success(),
        "{}",
        String::from_utf8_lossy(&replacement.stdout)
    );
    assert_eq!(fs::read(&manifest).unwrap(), new_text.as_bytes());

    let _ = fs::remove_dir_all(&home);
}

#[test]
fn a_manifest_store_refuses_colliding_frame_and_body_temps() {
    use std::io::Write as _;

    let home = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-manifest-temp-collision-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(&home).unwrap();
    let root = StateRoot::new(home.to_str().unwrap(), "m");
    let old_text = "[manifest]\nname = \"old γ\"\n# old line\n";
    let new_text = "[manifest]\nname = \"new δ\"\n# new line\n";
    let store = |manifest_id: &str, script_text: &str, frame: &[u8], prefix: &str| {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "{prefix}{}",
                super::store_manifest_script(&root, manifest_id, script_text, "-d")
            ))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(frame).unwrap();
        child.wait_with_output().unwrap()
    };

    let cases = [
        ("frame", "collision-frame", b"frame-sentinel\n".as_slice()),
        ("tmp", "collision-tmp", b"tmp-sentinel\n".as_slice()),
    ];

    for (kind, manifest_id, sentinel) in cases {
        let manifest_dir_value = root.manifest_dir(manifest_id);
        let manifest_dir = Path::new(&manifest_dir_value);
        let manifest = manifest_dir.join("manifest.toml");
        let initial = store(
            manifest_id,
            old_text,
            &super::manifest_stdin_payload(old_text),
            "",
        );
        assert!(initial.status.success());
        assert_eq!(fs::read(&manifest).unwrap(), old_text.as_bytes());

        let quoted_dir = render::sh_quote(&manifest_dir_value);
        let prefix = if kind == "frame" {
            format!("printf 'frame-sentinel\\n' > {quoted_dir}/.manifest.toml.frame.$$ && ")
        } else {
            format!("printf 'tmp-sentinel\\n' > {quoted_dir}/.manifest.toml.tmp.$$ && ")
        };
        let out = store(
            manifest_id,
            new_text,
            &super::manifest_stdin_payload(new_text),
            &prefix,
        );
        assert!(!out.status.success(), "{kind}: collision was accepted");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "result=failed\n",
            "{kind}: unexpected output"
        );
        assert_eq!(
            fs::read(&manifest).unwrap(),
            old_text.as_bytes(),
            "{kind}: old manifest changed"
        );

        let mut sentinel_path = None;
        let mut entries = 0;
        for entry in fs::read_dir(manifest_dir).unwrap() {
            let path = entry.unwrap().path();
            entries += 1;
            if path.file_name().unwrap() != "manifest.toml" {
                sentinel_path = Some(path);
            }
        }
        assert_eq!(entries, 2, "{kind}: created temporary was not cleaned");
        let sentinel_path = sentinel_path.unwrap();
        let name = sentinel_path.file_name().unwrap().to_str().unwrap();
        assert!(
            name.starts_with(&format!(".manifest.toml.{kind}.")),
            "{kind}: unexpected retained path {name:?}"
        );
        assert_eq!(fs::read(&sentinel_path).unwrap(), sentinel, "{kind}");

        let replacement = store(
            manifest_id,
            new_text,
            &super::manifest_stdin_payload(new_text),
            "",
        );
        assert!(
            replacement.status.success(),
            "{kind}: valid replacement failed"
        );
        assert_eq!(fs::read(&manifest).unwrap(), new_text.as_bytes(), "{kind}");
        assert_eq!(fs::read(&sentinel_path).unwrap(), sentinel, "{kind}");
        assert_eq!(fs::read_dir(manifest_dir).unwrap().count(), 2, "{kind}");
    }

    let _ = fs::remove_dir_all(&home);
}

#[cfg(unix)]
#[test]
fn a_manifest_store_refuses_an_owner_mismatch_before_chmod_or_replace() {
    use std::io::Write as _;
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    let home = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-manifest-owner-mismatch-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&home);
    let root = StateRoot::new(home.to_str().unwrap(), "m");
    let manifest_dir_path = root.manifest_dir("sweep");
    let manifest_dir = Path::new(&manifest_dir_path);
    fs::create_dir_all(manifest_dir).unwrap();
    let manifest = manifest_dir.join("manifest.toml");
    let old = b"old complete manifest\n";
    fs::write(&manifest, old).unwrap();
    fs::set_permissions(&manifest, Permissions::from_mode(0o640)).unwrap();
    let old_mode = fs::metadata(&manifest).unwrap().mode() & 0o777;
    let old_dir_mode = fs::metadata(manifest_dir).unwrap().mode() & 0o777;

    let bin = home.join("fake-bin");
    fs::create_dir_all(&bin).unwrap();
    let id = bin.join("id");
    test_exec::install_executable(&id, "#!/bin/sh\nprintf '1001\\n'\n");
    let stat = bin.join("stat");
    test_exec::install_executable(&stat, "#!/bin/sh\nprintf '2002\\n'\n");

    let text = "[manifest]\nname = \"new\"\n";
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(super::store_manifest_script(&root, "sweep", text, "-d"))
        .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let write_result = child
        .stdin
        .take()
        .unwrap()
        .write_all(&super::manifest_stdin_payload(text));
    let out = child.wait_with_output().unwrap();
    if let Err(error) = write_result {
        assert_eq!(
            error.kind(),
            ErrorKind::BrokenPipe,
            "writing the valid manifest frame failed unexpectedly"
        );
    }
    assert!(!out.status.success(), "owner mismatch was accepted");
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("result=failed"),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert_eq!(fs::read(&manifest).unwrap(), old);
    assert_eq!(
        fs::metadata(&manifest).unwrap().mode() & 0o777,
        old_mode,
        "owner refusal changed the existing file mode"
    );
    assert_eq!(
        fs::metadata(manifest_dir).unwrap().mode() & 0o777,
        old_dir_mode,
        "owner refusal changed the existing directory mode"
    );
    let entries: Vec<_> = fs::read_dir(manifest_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(
        entries,
        vec![OsString::from("manifest.toml")],
        "owner refusal changed the manifest directory contents"
    );
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn foreign_jobs_report_the_homes_they_could_not_read() {
    // "No other users" and "I could not look" are the same output without
    // this count, and they mean opposite things on a shared lab host.
    let ForeignJobsRead { jobs, denied } = super::parse_foreign_jobs(
        "foreign\talice\tsd-01\trunning\nforeign\tbob\tsd-02\tlaunching\ndenied\t3\n",
    );
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].owner, "alice");
    assert_eq!(jobs[1].status, "launching");
    assert_eq!(denied, 3);
}

#[test]
fn the_foreign_listing_never_reports_this_users_own_home() {
    let script = super::foreign_jobs_script("/home/user");
    assert!(script.contains("SD_MINE='/home/user'"), "{script}");
    assert!(script.contains("[ \"$SD_H\" != \"$SD_MINE\" ] || continue"));
}

#[test]
fn a_claim_parses_into_its_slot_paths() {
    let out = "result=claimed\nslot=/h/slots/0\nslot=/h/slots/3\n";
    assert_eq!(
        parse_claim(out),
        Some(vec!["/h/slots/0".to_owned(), "/h/slots/3".to_owned()])
    );
    assert_eq!(parse_claim("result=insufficient\nheld=1\n"), None);
}

#[test]
fn an_unexportable_env_name_is_refused_before_anything_is_sent() {
    let mut spec = spec();
    spec.env.insert("2BAD".to_owned(), "x".to_owned());
    assert!(matches!(
        launch(&spec),
        Err(LaunchError::InvalidEnvName { .. })
    ));
}

#[test]
fn the_log_watcher_moves_the_generation_before_it_moves_the_bytes() {
    // A follower reads `log_generation` to learn its offset is stale. While
    // the bump came after the truncation there was a window where the file
    // had been rewritten and the generation had not moved: a reader landing
    // there took new bytes at an old offset and had nothing to tell it so,
    // which is precisely what the log generation exists to prevent. The other
    // order leaves a generation ahead of the file, which `log_trimming`
    // covers; this test pins both.
    let script = super::supervisor_script(&spec());
    let bump = script
        .find("log_generation.tmp")
        .expect("the watcher bumps the generation");
    let rewrite = script
        .find("cat \"$SD_F.trim\" >\"$SD_F\"")
        .expect("the watcher rewrites the log");
    assert!(
        bump < rewrite,
        "the generation is bumped after the truncation:\n{script}"
    );
    // Readers wait while `log_trimming` exists, so it has to span both,
    // and only both: copying the kept tail can take long on a large log,
    // and a reader's wait is bounded.
    let copied = script
        .find("tail -c \"$((SD_CAP / 2))\"")
        .expect("the watcher copies the kept tail");
    let marked = script
        .find(": >\"$SD_DIR/log_trimming\"")
        .expect("the watcher marks the trim");
    let cleared = script
        .rfind("rm -f \"$SD_DIR/log_trimming\"")
        .expect("the watcher clears the mark");
    assert!(
        copied < marked && marked < bump && rewrite < cleared,
        "{script}"
    );
}

#[cfg(unix)]
#[test]
fn a_launch_script_too_large_for_the_wire_is_refused() {
    let mut oversized = spec();
    oversized.command = RenderedCommand::Argv(vec!["printf".to_owned(), "x".repeat(70 * 1024)]);
    let error = launch(&oversized).expect_err("an oversized launch is refused");
    assert!(
        matches!(
            error,
            LaunchError::ScriptTooLarge { bytes, ceiling: render::SCRIPT_CEILING }
                if bytes > render::SCRIPT_CEILING
        ),
        "{error:?}"
    );
}
