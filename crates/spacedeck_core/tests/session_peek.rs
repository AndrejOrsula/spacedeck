//! Executable regressions for the zellij and tmux pane-read recipes.
//!
//! The fake zellij and fake tmux are deliberately the only multiplexer
//! fixtures; neither touches a real server.  The script
//! still runs through the host's `/bin/sh`, `tail`, `base64`, `mktemp` and
//! `rm`, so these tests exercise the generated target command rather than a
//! Rust reimplementation of it.

#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::fs;
use std::fs::Permissions;
use std::io::Read;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use spacedeck_core::session;
use spacedeck_core::session::{Backend, SessionError};
use std::ffi::OsString;
use std::{process, thread};

const EXPECTED_SESSION: &str = "fixture session";
/// How the peek script names the session to zellij: one `--session=` word, so
/// a name that begins with `-` is a value rather than an option.
const SESSION_FLAG: &str = "--session=fixture session";
const MAX_OUTPUT: usize = 64 * 1024;
const COMMAND_BOUND: Duration = Duration::from_secs(5);

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

/// Writing a fake executable holds this exclusively and spawning shares it.
/// Otherwise another test's `fork` between the write's `open` and `close`
/// inherits the writable descriptor, the shim's `exec` fails with `ETXTBSY`,
/// and the shell's PATH search falls through to the real utility.
static EXEC_WRITE: RwLock<()> = RwLock::new(());

/// A private target environment and a fake zellij executable.
struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    no_mktemp_bin: PathBuf,
    home: PathBuf,
    config: PathBuf,
    state: PathBuf,
    cache: PathBuf,
    data: PathBuf,
    runtime: PathBuf,
    tmp: PathBuf,
    target: PathBuf,
    log: PathBuf,
    mode_log: PathBuf,
    sentinels: Vec<(PathBuf, Vec<u8>)>,
}

struct Run {
    status: ExitStatus,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
struct Call {
    args: Vec<String>,
    existed_before_action: bool,
    parent_mode: Option<u32>,
    target_mode: Option<u32>,
}

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos();
        let serial = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-session-peek-{}-{stamp}-{serial}",
            process::id()
        ));
        private_dir(&root);

        let env_root = root.join("environment");
        private_dir(&env_root);
        let home = private_dir(&env_root.join("home"));
        let config = private_dir(&env_root.join("xdg-config"));
        let state = private_dir(&env_root.join("xdg-state"));
        let cache = private_dir(&env_root.join("xdg-cache"));
        let data = private_dir(&env_root.join("xdg-data"));
        let runtime = private_dir(&env_root.join("xdg-runtime"));
        let tmp = private_dir(&env_root.join("tmp"));
        let target = private_dir(&env_root.join("target-state"));

        let operator_state = private_dir(&state.join("spacedeck"));
        let sentinels = [
            ("audit.jsonl", b"audit-sentinel\n".to_vec()),
            ("usage.tsv", b"usage-sentinel\n".to_vec()),
            ("ledger.jsonl", b"ledger-sentinel\n".to_vec()),
        ]
        .into_iter()
        .map(|(name, contents)| {
            let path = operator_state.join(name);
            private_file(&path, &contents);
            (path, contents)
        })
        .collect();

        let bin = private_dir(&root.join("bin"));
        let no_mktemp_bin = private_dir(&root.join("bin-no-mktemp"));
        let log = root.join("zellij-calls.log");
        private_file(&log, b"");
        let mode_log = root.join("read-modes.log");
        private_file(&mode_log, b"");
        let zellij = bin.join("zellij");
        private_executable(&zellij, FAKE_ZELLIJ.as_bytes());

        Self {
            root,
            bin,
            no_mktemp_bin,
            home,
            config,
            state,
            cache,
            data,
            runtime,
            tmp,
            target,
            log,
            mode_log,
            sentinels,
        }
    }

    fn apply_env(&self, command: &mut Command, path: &Path) {
        command.env_clear();
        command
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env("TMPDIR", &self.tmp)
            .env("SPACEDECK_TARGET_STATE", &self.target)
            .env("PATH", path)
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TZ", "UTC")
            .env("SD_EXPECTED_SESSION", EXPECTED_SESSION)
            .env("SD_FAKE_LOG", &self.log)
            .env("SD_MODE_LOG", &self.mode_log);
    }

    fn run(&self, mode: &str, bytes: &str, script: &str) -> Run {
        self.run_with_path(mode, bytes, script, &self.real_path())
    }

    fn run_with_path(&self, mode: &str, bytes: &str, script: &str, path: &Path) -> Run {
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", script])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        self.apply_env(&mut command, path);
        command
            .env("SD_FAKE_MODE", mode)
            .env("SD_FAKE_BYTES", bytes);
        bounded_output(command)
    }

    fn real_path(&self) -> PathBuf {
        let mut path = self.bin.to_string_lossy().into_owned();
        path.push_str(":/usr/bin:/bin");
        PathBuf::from(path)
    }

    /// A PATH containing real utilities except `mktemp`, for the mkdir
    /// fallback.  The zellij entry remains the same controlled fixture.
    fn path_without_mktemp(&self) -> PathBuf {
        let zellij = self.no_mktemp_bin.join("zellij");
        if !zellij.exists() {
            symlink(self.bin.join("zellij"), &zellij).expect("link fake zellij");
        }
        for name in [
            "base64", "cat", "chmod", "mkdir", "mv", "rm", "rmdir", "stat", "tail", "tr",
        ] {
            let destination = self.no_mktemp_bin.join(name);
            if !destination.exists() {
                let source = system_tool(name);
                symlink(source, destination).expect("link real target utility");
            }
        }
        PathBuf::from(self.no_mktemp_bin.to_string_lossy().into_owned())
    }

    fn path_with_shim(&self, name: &str, body: &str) -> PathBuf {
        self.path_with_shims(&[(name, body)])
    }

    /// A PATH whose first directory holds every given shim, ahead of the real
    /// utilities and the fake zellij.
    fn path_with_shims(&self, shims: &[(&str, &str)]) -> PathBuf {
        let label = shims
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join("-");
        let directory = private_dir(&self.root.join(format!("shim-{label}")));
        for (name, body) in shims {
            let executable = directory.join(name);
            private_executable(&executable, body.as_bytes());
        }
        let mut path = directory.to_string_lossy().into_owned();
        path.push(':');
        path.push_str(&self.real_path().to_string_lossy());
        PathBuf::from(path)
    }

    fn mode_log(&self) -> String {
        fs::read_to_string(&self.mode_log).expect("read dump mode log")
    }

    fn calls(&self) -> Vec<Call> {
        parse_calls(&fs::read_to_string(&self.log).expect("read fake zellij log"))
    }

    fn assert_scratch_empty(&self) {
        let entries: Vec<_> = fs::read_dir(&self.tmp)
            .expect("read private TMPDIR")
            .map(|entry| entry.expect("read TMPDIR entry").file_name())
            .collect();
        assert!(entries.is_empty(), "owned scratch residue: {entries:?}");
    }

    fn assert_roots_unchanged(&self) {
        for root in [
            &self.home,
            &self.config,
            &self.cache,
            &self.data,
            &self.runtime,
            &self.target,
        ] {
            assert_dir_empty(root);
        }
        for (path, expected) in &self.sentinels {
            assert_eq!(fs::read(path).expect("read state sentinel"), *expected);
            assert_eq!(mode(path), 0o600, "sentinel mode: {}", path.display());
        }
        assert_dir_entries(
            &self.state.join("spacedeck"),
            &self
                .sentinels
                .iter()
                .map(|(path, _)| path.file_name().unwrap().to_owned())
                .collect::<Vec<_>>(),
        );
    }

    fn restore_tmp_permissions(&self) {
        restore_permissions(&self.tmp);
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.restore_tmp_permissions();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn private_dir(path: &Path) -> PathBuf {
    fs::create_dir_all(path).expect("create private directory");
    fs::set_permissions(path, Permissions::from_mode(0o700)).expect("make directory private");
    path.to_owned()
}

fn private_file(path: &Path, contents: &[u8]) {
    fs::write(path, contents).expect("write private file");
    fs::set_permissions(path, Permissions::from_mode(0o600)).expect("make file private");
}

fn private_executable(path: &Path, contents: &[u8]) {
    let _exclusive = EXEC_WRITE
        .write()
        .expect("fake executable write lock poisoned");
    private_file(path, contents);
    fs::set_permissions(path, Permissions::from_mode(0o700)).expect("make file executable");
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path)
        .expect("stat private path")
        .permissions()
        .mode()
        & 0o777
}

fn system_tool(name: &str) -> PathBuf {
    ["/bin", "/usr/bin"]
        .into_iter()
        .map(|directory| Path::new(directory).join(name))
        .find(|path| path.exists())
        .unwrap_or_else(|| panic!("required target utility is unavailable: {name}"))
}

fn assert_dir_empty(path: &Path) {
    assert!(
        fs::read_dir(path)
            .expect("read private root")
            .next()
            .is_none(),
        "unexpected entry under {}",
        path.display()
    );
}

fn assert_dir_entries(path: &Path, expected: &[OsString]) {
    let mut actual: Vec<_> = fs::read_dir(path)
        .expect("read private state root")
        .map(|entry| entry.expect("read state entry").file_name())
        .collect();
    actual.sort();
    let mut expected = expected.to_vec();
    expected.sort();
    assert_eq!(actual, expected, "unexpected operator-state entries");
}

fn restore_permissions(path: &Path) {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return;
    };
    if metadata.file_type().is_dir() {
        let _ = fs::set_permissions(path, Permissions::from_mode(0o700));
        if let Ok(entries) = fs::read_dir(path) {
            for entry in entries.flatten() {
                restore_permissions(&entry.path());
            }
        }
    } else {
        let _ = fs::set_permissions(path, Permissions::from_mode(0o600));
    }
}

fn bounded_output(mut command: Command) -> Run {
    let mut child = {
        let _shared = EXEC_WRITE
            .read()
            .expect("fake executable write lock poisoned");
        command.spawn().expect("spawn generated peek script")
    };
    let deadline = Instant::now() + COMMAND_BOUND;
    let status = loop {
        match child.try_wait().expect("poll generated peek script") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                child.kill().expect("kill still-running peek script");
                let _ = child.wait().expect("reap timed-out peek script");
                panic!("generated peek script exceeded {COMMAND_BOUND:?}");
            }
            None => thread::sleep(Duration::from_millis(10)),
        }
    };
    let stdout = read_bounded(child.stdout.take().expect("peek stdout pipe"));
    let stderr = read_bounded(child.stderr.take().expect("peek stderr pipe"));
    Run {
        status,
        stdout,
        stderr,
    }
}

fn read_bounded(mut reader: impl Read) -> Vec<u8> {
    let mut output = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let read = reader.read(&mut chunk).expect("read generated peek output");
        if read == 0 {
            return output;
        }
        assert!(
            output.len() + read <= MAX_OUTPUT,
            "generated peek output exceeded {MAX_OUTPUT} bytes"
        );
        output.extend_from_slice(&chunk[..read]);
    }
}

fn parse_calls(log: &str) -> Vec<Call> {
    let mut calls = Vec::new();
    let mut current = None;
    for line in log.lines() {
        match line {
            "BEGIN" => {
                assert!(current.is_none(), "nested fake zellij call log");
                current = Some(Call {
                    args: Vec::new(),
                    existed_before_action: false,
                    parent_mode: None,
                    target_mode: None,
                });
            }
            "END" => calls.push(current.take().expect("fake zellij call start")),
            _ if line.starts_with("ARG:") => current
                .as_mut()
                .expect("fake zellij call start")
                .args
                .push(line[4..].to_owned()),
            _ if line.starts_with("EXISTS:") => {
                current
                    .as_mut()
                    .expect("fake zellij call start")
                    .existed_before_action = &line[7..] == "yes";
            }
            _ if line.starts_with("PARENT_MODE:") => {
                current
                    .as_mut()
                    .expect("fake zellij call start")
                    .parent_mode = u32::from_str_radix(&line[12..], 8).ok();
            }
            _ if line.starts_with("TARGET_MODE:") => {
                current
                    .as_mut()
                    .expect("fake zellij call start")
                    .target_mode = u32::from_str_radix(&line[12..], 8).ok();
            }
            _ => panic!("unknown fake zellij log line: {line:?}"),
        }
    }
    assert!(current.is_none(), "unterminated fake zellij call log");
    calls
}

fn assert_pane(run: &Run, expected: &[u8]) {
    assert!(
        run.status.success(),
        "peek failed: status={:?}, stderr={}",
        run.status,
        String::from_utf8_lossy(&run.stderr)
    );
    let stdout = String::from_utf8_lossy(&run.stdout);
    assert_eq!(
        stdout
            .lines()
            .filter(|line| line.starts_with("data="))
            .count(),
        1
    );
    assert_eq!(
        session::parse_peek(&stdout, "fixture"),
        Ok(expected.to_vec())
    );
}

fn assert_failed_without_data(run: &Run) {
    assert!(!run.status.success(), "peek unexpectedly succeeded");
    let stdout = String::from_utf8_lossy(&run.stdout);
    assert!(
        stdout.lines().all(|line| !line.starts_with("data=")),
        "failed peek emitted a success record: {stdout:?}"
    );
}

#[test]
fn modern_path_success_returns_tail_bounded_bytes_and_cleans_owned_scratch() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "modern",
        "line-1\nline-2\nline-3\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 2),
    );
    assert_pane(&run, b"line-2\nline-3\n");

    let calls = fixture.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].args[..4]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec![SESSION_FLAG, "action", "dump-screen", "--path",]
    );
    assert_eq!(calls[0].args.len(), 5);
    assert!(!calls[0].existed_before_action);
    assert_eq!(calls[0].parent_mode, Some(0o700));
    assert_eq!(calls[0].target_mode, Some(0o600));
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn positional_fallback_uses_exact_arguments_and_reads_the_produced_dump() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "fallback",
        "old-1\nold-2\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 10),
    );
    assert_pane(&run, b"old-1\nold-2\n");

    let calls = fixture.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(
        calls[0].args[..4]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec![SESSION_FLAG, "action", "dump-screen", "--path",]
    );
    assert_eq!(
        calls[1].args[..3]
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec![SESSION_FLAG, "action", "dump-screen"]
    );
    assert_eq!(calls[0].args.len(), 5);
    assert_eq!(calls[1].args.len(), 4);
    assert!(!calls[0].existed_before_action);
    assert!(!calls[1].existed_before_action);
    assert_eq!(calls[0].parent_mode, Some(0o700));
    assert_eq!(calls[1].parent_mode, Some(0o700));
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn a_produced_zero_byte_dump_is_a_successful_empty_pane() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "modern-empty",
        "ignored",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_pane(&run, b"");

    let calls = fixture.calls();
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].existed_before_action);
    assert_eq!(calls[0].target_mode, Some(0o600));
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn a_successful_no_write_action_fails_after_both_zellij_spellings() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "noop",
        "unused",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);

    let calls = fixture.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].args.get(3).map(String::as_str), Some("--path"));
    assert_eq!(calls[1].args.len(), 4);
    assert!(!calls[0].existed_before_action);
    assert!(!calls[1].existed_before_action);
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn a_successful_modern_no_write_does_not_trigger_the_old_fallback() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "modern-noop",
        "unused",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);

    let calls = fixture.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].args.get(3).map(String::as_str), Some("--path"));
    assert!(!calls[0].existed_before_action);
    assert_eq!(calls[0].target_mode, None);
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn both_action_failures_are_failures_without_scratch_residue() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "fail-both",
        "unused",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);
    assert_eq!(fixture.calls().len(), 2);
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn a_partial_failed_first_dump_cannot_be_reused_by_a_noop_fallback() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "partial",
        "stale-partial\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);

    let calls = fixture.calls();
    assert_eq!(calls.len(), 2);
    assert!(!calls[0].existed_before_action);
    assert!(!calls[1].existed_before_action);
    assert_eq!(calls[0].target_mode, Some(0o600));
    assert_eq!(calls[1].target_mode, None);
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn read_and_cleanup_failures_never_become_success_records() {
    let fixture = Fixture::new();
    let run = fixture.run(
        "tail-failure",
        "unreadable\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();

    let run = fixture.run(
        "cleanup-failure",
        "cleanup\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
    );
    assert_failed_without_data(&run);
    fixture.restore_tmp_permissions();
    assert!(
        fs::read_dir(&fixture.tmp)
            .expect("read retained failed-cleanup scratch")
            .next()
            .is_some(),
        "cleanup failure must not claim success after losing ownership"
    );
    fixture.assert_roots_unchanged();
}

#[test]
fn a_regular_dump_is_normalized_to_mode_0600_before_reading() {
    let fixture = Fixture::new();
    let tail = fixture.path_with_shim(
        "tail",
        "#!/bin/sh\nprintf 'TAIL_MODE:%s\\n' \"$(/bin/stat -c '%a' \"$3\")\" >> \"$SD_MODE_LOG\"\nexec /bin/tail \"$@\"\n",
    );
    let run = fixture.run_with_path(
        "modern-insecure",
        "mode-check\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
        &tail,
    );
    assert_pane(&run, b"mode-check\n");
    assert_eq!(fixture.mode_log(), "TAIL_MODE:600\n");
    assert_eq!(fixture.calls()[0].target_mode, Some(0o644));
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn pipeline_utility_failures_emit_no_data_and_clean_owned_scratch() {
    for (utility, body) in [
        ("tail", "#!/bin/sh\nprintf 'partial-tail'\nexit 42\n"),
        ("base64", "#!/bin/sh\nprintf 'partial-base64'\nexit 42\n"),
        ("tr", "#!/bin/sh\nprintf 'partial-tr'\nexit 42\n"),
        ("cat", "#!/bin/sh\nprintf 'partial-cat'\nexit 42\n"),
    ] {
        let fixture = Fixture::new();
        let path = fixture.path_with_shim(utility, body);
        let run = fixture.run_with_path(
            "modern",
            "pipeline\n",
            &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
            &path,
        );
        assert_failed_without_data(&run);
        fixture.assert_scratch_empty();
        fixture.assert_roots_unchanged();
    }
}

#[test]
fn mkdir_fallback_succeeds_and_cleans_when_mktemp_is_unavailable() {
    let fixture = Fixture::new();
    let path = fixture.path_without_mktemp();
    let run = fixture.run_with_path(
        "modern",
        "mkdir-fallback\n",
        &session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1),
        &path,
    );
    assert_pane(&run, b"mkdir-fallback\n");

    let calls = fixture.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].parent_mode, Some(0o700));
    assert_eq!(calls[0].target_mode, Some(0o600));
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn an_unavailable_mktemp_refuses_a_preexisting_fallback_directory() {
    let fixture = Fixture::new();
    let script = session::peek_script(Backend::Zellij, EXPECTED_SESSION, 1);
    let wrapped = format!("umask 077\nmkdir \"$TMPDIR/spacedeck-peek.$$\" || exit 97\n{script}");
    let path = fixture.path_without_mktemp();
    let run = fixture.run_with_path("modern", "would-not-run", &wrapped, &path);
    assert_failed_without_data(&run);
    assert!(fixture.calls().is_empty(), "collision reached zellij");

    let entries = fs::read_dir(&fixture.tmp)
        .expect("read collision directory")
        .collect::<Result<Vec<_>, _>>()
        .expect("read collision entry");
    assert_eq!(entries.len(), 1);
    assert_eq!(mode(&entries[0].path()), 0o700);
    fixture.assert_roots_unchanged();
}

#[test]
fn parse_peek_rejects_an_encoding_failure() {
    let error =
        session::parse_peek("data=not-valid-base64-%%%\n", "fixture").expect_err("invalid data");
    assert!(matches!(
        error,
        SessionError::MalformedPeek { host, reason }
            if host == "fixture" && !reason.is_empty()
    ));
}

fn run_tmux(fixture: &Fixture, mode: &str, bytes: &str, lines: u32, extra: &[(&str, &str)]) -> Run {
    let mut shims = vec![("tmux", FAKE_TMUX)];
    shims.extend_from_slice(extra);
    fixture.run_with_path(
        mode,
        bytes,
        &session::peek_script(Backend::Tmux, EXPECTED_SESSION, lines),
        &fixture.path_with_shims(&shims),
    )
}

#[test]
fn tmux_success_preserves_the_exact_tail_including_trailing_newlines() {
    // The capture is held in a shell variable, and command substitution strips
    // trailing newlines; the sentinel keeps them, so blank lines at the bottom
    // of a pane survive exactly as `tail` selected them.
    let fixture = Fixture::new();
    let run = run_tmux(&fixture, "ok", "one\ntwo\n\n\n", 3, &[]);
    assert_pane(&run, b"two\n\n\n");
    assert_eq!(
        fixture.mode_log(),
        format!("has-session -t ={EXPECTED_SESSION}:\ncapture-pane -p -t ={EXPECTED_SESSION}:\n")
    );
    fixture.assert_scratch_empty();
    fixture.assert_roots_unchanged();
}

#[test]
fn tmux_an_empty_capture_is_a_successful_empty_pane() {
    let fixture = Fixture::new();
    let run = run_tmux(&fixture, "ok", "", 10, &[]);
    assert_pane(&run, b"");
    fixture.assert_roots_unchanged();
}

#[test]
fn tmux_a_failed_capture_is_a_failure_rather_than_an_empty_pane() {
    // `capture-pane | tail | base64 | tr` reports `tr`'s status, so a
    // pane that vanished between the listing and the read used to arrive as
    // `data=` with nothing after it, which parses as a valid empty pane.
    for mode in ["capture-fails", "capture-partial"] {
        let fixture = Fixture::new();
        let run = run_tmux(&fixture, mode, "partial\n", 10, &[]);
        assert_failed_without_data(&run);
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert!(stderr.contains("can't find pane"), "{mode}: {stderr}");
        assert!(
            session::parse_peek(&String::from_utf8_lossy(&run.stdout), "fixture").is_err(),
            "{mode}: a failed capture parsed as a pane"
        );
        fixture.assert_roots_unchanged();
    }
}

#[test]
fn tmux_a_vanished_session_fails_before_any_capture() {
    let fixture = Fixture::new();
    let run = run_tmux(&fixture, "vanished", "unused", 10, &[]);
    assert_failed_without_data(&run);
    let stderr = String::from_utf8_lossy(&run.stderr);
    assert!(stderr.contains("can't find session"), "{stderr}");
    assert_eq!(
        fixture.mode_log(),
        format!("has-session -t ={EXPECTED_SESSION}:\n"),
        "a missing session must not reach capture-pane"
    );
    fixture.assert_roots_unchanged();
}

#[test]
fn tmux_pipeline_utility_failures_emit_no_data() {
    for (utility, body) in [
        ("tail", "#!/bin/sh\nprintf 'partial-tail'\nexit 42\n"),
        ("base64", "#!/bin/sh\nprintf 'partial-base64'\nexit 42\n"),
        ("tr", "#!/bin/sh\nprintf 'partial-tr'\nexit 42\n"),
    ] {
        let fixture = Fixture::new();
        let run = run_tmux(&fixture, "ok", "pipeline\n", 1, &[(utility, body)]);
        assert_failed_without_data(&run);
        fixture.assert_roots_unchanged();
    }
}

/// Fake target tmux.  It logs argv to the mode log, checks the exact
/// `=<name>:` target, and implements the success and failure modes above.
const FAKE_TMUX: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$SD_MODE_LOG"
SD_WANT="=$SD_EXPECTED_SESSION:"
case "$1" in
  has-session)
    [ "$#" -eq 3 ] && [ "$2" = -t ] && [ "$3" = "$SD_WANT" ] || exit 64
    if [ "$SD_FAKE_MODE" = vanished ]; then
      printf "can't find session: %s\n" "$SD_EXPECTED_SESSION" >&2
      exit 1
    fi
    exit 0
    ;;
  capture-pane)
    [ "$#" -eq 4 ] && [ "$2" = -p ] && [ "$3" = -t ] && [ "$4" = "$SD_WANT" ] || exit 64
    case "$SD_FAKE_MODE" in
      ok) printf '%s' "$SD_FAKE_BYTES"; exit 0 ;;
      capture-partial) printf '%s' "$SD_FAKE_BYTES"; printf "can't find pane\n" >&2; exit 1 ;;
      *) printf "can't find pane: %s\n" "$SD_WANT" >&2; exit 1 ;;
    esac
    ;;
esac
exit 64
"#;

/// Fake target zellij.  It logs argv and the scratch state before each action,
/// then implements the old/new CLI behaviors needed by the regressions.
const FAKE_ZELLIJ: &str = r#"#!/bin/sh
[ "$1" = "--session=$SD_EXPECTED_SESSION" ] || exit 64
[ "$2" = 'action' ] || exit 64
[ "$3" = 'dump-screen' ] || exit 64
case "$4" in
  --path)
    [ "$#" -eq 5 ] || exit 64
    SD_DUMP=$5
    ;;
  *)
    [ "$#" -eq 4 ] || exit 64
    SD_DUMP=$4
    ;;
esac
SD_PARENT=${SD_DUMP%/*}
{
  printf '%s\n' BEGIN
  for SD_ARG do printf 'ARG:%s\n' "$SD_ARG"; done
  if [ -e "$SD_DUMP" ]; then printf '%s\n' EXISTS:yes; else printf '%s\n' EXISTS:no; fi
  if [ -d "$SD_PARENT" ]; then
    printf 'PARENT_MODE:%s\n' "$(/bin/stat -c '%a' "$SD_PARENT" 2>/dev/null || printf unknown)"
  fi
} >> "$SD_FAKE_LOG"
case "$SD_FAKE_MODE:$4" in
  modern:--path|modern-empty:--path)
    if [ "$SD_FAKE_MODE" = modern-empty ]; then : > "$SD_DUMP"; else printf '%s' "$SD_FAKE_BYTES" > "$SD_DUMP"; fi
    printf 'TARGET_MODE:%s\n' "$(/bin/stat -c '%a' "$SD_DUMP" 2>/dev/null || printf unknown)" >> "$SD_FAKE_LOG"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  modern-noop:--path)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  modern-noop:*)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  modern-insecure:--path)
    printf '%s' "$SD_FAKE_BYTES" > "$SD_DUMP"
    chmod 644 "$SD_DUMP"
    printf 'TARGET_MODE:%s\n' "$(/bin/stat -c '%a' "$SD_DUMP" 2>/dev/null || printf unknown)" >> "$SD_FAKE_LOG"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  fallback:--path|noop:--path)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 42
    ;;
  fallback:*)
    printf '%s' "$SD_FAKE_BYTES" > "$SD_DUMP"
    printf 'TARGET_MODE:%s\n' "$(/bin/stat -c '%a' "$SD_DUMP" 2>/dev/null || printf unknown)" >> "$SD_FAKE_LOG"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  noop:*)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  fail-both:*)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 43
    ;;
  partial:--path)
    : > "$SD_DUMP"
    printf '%s' "$SD_FAKE_BYTES" > "$SD_DUMP"
    printf 'TARGET_MODE:%s\n' "$(/bin/stat -c '%a' "$SD_DUMP" 2>/dev/null || printf unknown)" >> "$SD_FAKE_LOG"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 43
    ;;
  partial:*)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  tail-failure:--path)
    rm -f "$SD_DUMP"
    ln -s "$SD_PARENT/missing-dump" "$SD_DUMP"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  cleanup-failure:--path)
    printf '%s' "$SD_FAKE_BYTES" > "$SD_DUMP"
    printf 'foreign\n' > "$SD_PARENT/foreign-entry"
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 0
    ;;
  *)
    printf '%s\n' END >> "$SD_FAKE_LOG"
    exit 64
    ;;
esac
"#;
