use std::process::Command;

use base64::Engine;

use super::{
    DECODE_AND_RUN, RenderError, SCRIPT_CEILING, SCRIPT_ENV_VAR, SUPERVISION_DIRECTORY_PROOF,
    Script, WireCommand, append_process_group_pair_probe, body_refusal, controller_script,
    kill_script, sh_display, sh_quote, supervision_ack_path, supervision_broker_path,
    supervision_control_path, supervision_controller_path, supervision_done_path,
    supervision_events_path, supervision_exit_path, supervision_fallback_collector,
    supervision_path, supervision_ready_path, supervision_state_path, supervision_wrapper,
    supervision_wrapper_with_controller,
};

/// A `{:?}` in a log or a panic message must not carry what the design keeps
/// off every argv: secret values, the launch's stdin, a job's environment.
#[test]
fn debug_forms_name_secrets_without_their_values() {
    const SECRET: &str = "hunter2-do-not-print";
    let script = Script {
        secret_env: vec![("TOKEN".to_owned(), SECRET.to_owned())],
        argv: vec!["true".to_owned()],
        ..Script::default()
    };
    let launch = crate::launch::Launch {
        script: "true".to_owned(),
        stdin: SECRET.as_bytes().to_vec(),
    };
    let job = crate::manifest::RenderedJob {
        cwd: None,
        command: crate::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
        env: [("TOKEN".to_owned(), SECRET.to_owned())].into(),
        tag: None,
    };
    for shown in [
        format!("{script:?}"),
        format!("{launch:?}"),
        format!("{job:?}"),
    ] {
        assert!(!shown.contains(SECRET), "{shown}");
        assert!(!shown.contains("hunter2"), "{shown}");
    }
    assert!(format!("{script:?}").contains("TOKEN=<redacted>"));
    assert!(format!("{launch:?}").contains(&format!("stdin_bytes: {}", SECRET.len())));
    assert!(format!("{job:?}").contains("TOKEN"));
}

#[test]
fn a_script_that_would_not_fit_in_one_argument_is_refused_by_name() {
    // `body_refusal` measures the body, which is what a caller writes. What
    // the wire carries is the body plus the prologue, the working directory
    // and every environment assignment — so a body just under the body's
    // ceiling with a large `--env` beside it passed that check and then
    // failed on the target as an opaque `E2BIG`.
    let big = "x".repeat(90 * 1024);
    let script = Script::from_body("true").with_env("BIG", &big);
    let refusal = WireCommand::default().render_script(&script);
    assert!(
        matches!(refusal, Err(RenderError::ScriptTooLarge { .. })),
        "{refusal:?}"
    );

    // A body the caller could have written still renders.
    let ordinary = Script::from_body("true").with_env("SMALL", "x");
    assert!(WireCommand::default().render_script(&ordinary).is_ok());
}

#[test]
fn a_decoder_that_could_close_the_quote_is_not_spliced() {
    // The decoder is the probe's answer, and the probe's answer arrives
    // over the wire. Everything else in this module is quoted or encoded;
    // this was the one string still concatenated into a command line.
    let hostile = WireCommand {
        decoder: vec!["base64".to_owned(), "-d'; id #".to_owned()],
    };
    let command = hostile.render("true");
    assert!(!command.contains("id #"), "{command}");
    // Falls back to the portable spelling rather than to nothing: the
    // target then fails to decode and says so, which is a message about the
    // real problem.
    assert!(command.contains("base64 -d"), "{command}");

    // The spelling an older BSD userland needs is a bare word and survives.
    let bsd = WireCommand {
        decoder: vec!["base64".to_owned(), "-D".to_owned()],
    };
    assert!(bsd.render("true").contains("base64 -D"));
}

/// A `secret_env` value reaches the process and appears in no command line.
///
/// The claim, made checkable. `Script::env` is rendered into the script,
/// the script is base64-encoded into the SSH exec command string, and that
/// string is the remote process's `/proc/<pid>/cmdline` at mode 0444 — so on
/// a shared host every other user can read it. These values travel as
/// channel data instead. The assertion that matters is the second one:
/// the value is nowhere in the wire command.
#[test]
fn a_supervised_payload_keeps_its_own_exit_status_and_its_own_output() {
    // The wrapper must be invisible: same stdout, same stderr, same code.
    // A supervision layer that changed any of the three would have to be
    // opt-in per command, and then the primary verb would still lie by
    // default.
    let tmp = private_tmp("status");
    let token = format!("test{}", std::process::id());
    let script =
        Script::new(["sh", "-c", "printf out; printf err >&2; exit 7"]).supervised(token.clone());
    let source = script.render().unwrap();
    let out = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout), "out", "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stderr), "err", "{out:?}");
    assert_eq!(out.status.code(), Some(7));

    // And the file it recorded the group in is gone afterwards: it lives in
    // a temporary directory, one per run, and a fleet that leaves them
    // behind fills `/tmp` a byte at a time.
    let resolved = marker(&tmp, &token, "pg");
    assert!(!resolved.exists(), "{}", resolved.display());
}

#[test]
fn a_supervised_body_keeps_set_e_and_reports_the_body_failure() {
    let tmp = private_tmp("body");
    let token = format!("body{}", std::process::id());
    let script = Script::from_body("printf before\nfalse\necho after").supervised(token.clone());
    let source = script.render().unwrap();
    let out = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&out.stdout), "before", "{out:?}");
    assert_eq!(out.status.code(), Some(1), "{out:?}");
}

#[test]
fn a_supervised_payload_records_events_at_their_named_path() {
    let token = format!(
        "journal{}{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let tmp = private_tmp("journal");
    let events = marker(&tmp, &token, "events");
    let events = sh_quote(events.to_str().unwrap());
    let body = format!(
        "__sd_i=0\nwhile [ ! -s {events} ] && [ \"$__sd_i\" -lt 100 ]; do sleep 0.01; __sd_i=$((__sd_i + 1)); done\ncat {events}"
    );
    let script = Script::from_body(body).supervised(token.clone());
    let out = Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(&format!(
            "\"schema\":\"{}\"",
            crate::job::LIFECYCLE_EVENT_SCHEMA
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains("\"event\":\"controller_ready\""),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!("\"job_id\":\"{token}\"")),
        "{stdout}"
    );
    assert!(!marker(&tmp, &token, "events").exists());
}

#[test]
fn the_controller_uses_ps_for_group_identity_without_proc() {
    if !Command::new("setsid")
        .arg("--wait")
        .arg("true")
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
    {
        eprintln!("skipping: setsid is not installed");
        return;
    }
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-controller-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let control = root.join("control");
    let ready = root.join("ready");
    let controller = root.join("controller");
    let ack = root.join("ack");
    let done = root.join("done");
    let state = root.join("state");
    let events = root.join("events");
    let marker = root.join("child-finished");
    let quote = |path: &std::path::Path| sh_quote(path.to_str().unwrap());
    let body = controller_script()
        .replace(
            "SD_GROUP=$(sed 's/.*) //' \"/proc/$$/stat\" 2>/dev/null | cut -d' ' -f3)",
            "SD_GROUP=''",
        )
        .replace("if [ -d /proc ]; then", "if false; then");
    let body = format!(
        ": > {}\n(sleep 1; : > {}) &\n{}",
        quote(&done),
        quote(&marker),
        body
    );
    let mut command = Command::new("setsid");
    command
        .args(["sh", "-c", &body, "spacedeck-controller"])
        .args([
            control.to_str().unwrap(),
            "fallback-nonce",
            ready.to_str().unwrap(),
            controller.to_str().unwrap(),
            ack.to_str().unwrap(),
            done.to_str().unwrap(),
            state.to_str().unwrap(),
            events.to_str().unwrap(),
            "fallback-job",
            "0",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let status = command.status().unwrap();
    assert!(status.success(), "{status:?}");
    assert!(marker.exists(), "controller left its process group early");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn the_kill_script_stops_a_supervised_payload_and_says_so() {
    // The whole of in one test: start something that would outlive
    // the client, then kill it the way a cancel does — through the token,
    // over a second connection, with nothing but the file to go on.
    let tmp = private_tmp("kill");
    let token = format!("kill{}", std::process::id());
    let script = Script::new(["sh", "-c", "trap ':' TERM; sleep 30"]).supervised(token.clone());
    let source = script.render().unwrap();
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .env("TMPDIR", &tmp)
        .spawn()
        .unwrap();

    // Wait for the payload to record its group. It is a file write inside
    // a shell start-up, so it is quick, but not instant.
    let resolved = marker(&tmp, &token, "pg");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !resolved.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the supervised payload never recorded its process group"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    let kill = kill_script(&token, 1).unwrap();
    let killed = Command::new("sh")
        .arg("-c")
        .arg(&kill)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&killed.stdout).contains("killed=yes"),
        "{killed:?}"
    );

    // The payload is gone, and the wrapper returned rather than hanging:
    // this is the assertion the old behaviour could not make, because the
    // process outlived every client that thought it had cancelled it.
    let status = child.wait().unwrap();
    assert!(!status.success(), "{status:?}");
    assert!(!resolved.exists(), "{}", resolved.display());
}

#[test]
fn a_controller_failure_before_kill_stays_indeterminate() {
    if !Command::new("setsid")
        .arg("--wait")
        .arg("true")
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
    {
        eprintln!("skipping: setsid is not installed");
        return;
    }
    let token = format!("failure{}", std::process::id());
    let root = private_tmp("failure");

    // Stop the controller after it publishes kill_sent, before its KILL
    // syscall. The broker must not turn the resulting natural drain into a
    // false `killed` state.
    let injected = controller_script().replacen(
        "kill -KILL 0 2>/dev/null || :",
        "exit 125\n        kill -KILL 0 2>/dev/null || :",
        1,
    );
    assert_ne!(injected, controller_script());
    let wrapper = supervision_wrapper_with_controller(
        &token,
        "trap 'sleep 2; exit 0' TERM\nsleep 30",
        &injected,
    )
    .unwrap();
    let source = format!("set -e\ntrap - TERM HUP INT QUIT\n{wrapper}");
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .env("TMPDIR", &root)
        .spawn()
        .unwrap();

    let path = |suffix: &str| marker(&root, &token, suffix);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !path("ready").exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the injected controller never became ready"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let control = path("control");
    let temporary = marker(&root, &token, "control.tmp");
    std::fs::write(
        &temporary,
        format!("SPACDECK_CONTROL_V2\nnonce={token}\nrequest=1\nop=cancel\ngrace=0\n"),
    )
    .unwrap();
    std::fs::rename(&temporary, &control).unwrap();

    while std::fs::read_to_string(path("state")).map_or(true, |state| state != "controller_lost\n")
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the broker confirmed or failed to classify the injected controller loss"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(125), "{status:?}");
    assert_eq!(
        std::fs::read_to_string(path("state")).unwrap(),
        "controller_lost\n"
    );
    assert!(
        !std::fs::read_to_string(path("events"))
            .unwrap_or_default()
            .contains("\"event\":\"killed\"")
    );
}

#[test]
fn a_process_group_marker_counts_only_once_its_line_is_complete() {
    let tmp = private_tmp("pgline");
    let path = tmp.join("run.pg");
    assert_eq!(recorded_group(&path), None);
    for partial in ["", "4242", "\n"] {
        std::fs::write(&path, partial).unwrap();
        assert_eq!(recorded_group(&path), None, "{partial:?}");
    }
    std::fs::write(&path, "4242\n").unwrap();
    assert_eq!(recorded_group(&path), Some(4242));
}

#[test]
fn cancellation_still_reaches_a_descendant_after_the_leader_exits() {
    let tmp = private_tmp("leaderless");
    let token = format!("leaderless{}", std::process::id());
    let script = Script::new(["sh", "-c", "sleep 30 & exit 0"]).supervised(token.clone());
    let source = script.render().unwrap();
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .env("TMPDIR", &tmp)
        .spawn()
        .unwrap();

    let resolved = marker(&tmp, &token, "pg");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let pgid = loop {
        // The payload's shell creates the marker before `printf` fills it,
        // so an existing file may still be empty.
        if let Some(pgid) = recorded_group(&resolved) {
            break pgid;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the supervised payload never recorded its process group"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let done = marker(&tmp, &token, "done");
    while !done.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "the foreground leader never finished"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }

    let kill = kill_script(&token, 1).unwrap();
    let killed = Command::new("sh")
        .arg("-c")
        .arg(&kill)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&killed.stdout).contains("killed=yes"),
        "{killed:?}"
    );
    assert!(child.wait().unwrap().success());
    let group = Command::new("sh")
        .arg("-c")
        .arg(format!("kill -0 -{pgid}"))
        .status()
        .unwrap();
    assert!(!group.success(), "the descendant process group survived");
    assert!(!resolved.exists(), "{}", resolved.display());
}

#[test]
fn the_broker_accepts_its_killed_publication_as_terminal() {
    let source = supervision_wrapper("broker-killed-test", "true").unwrap();
    let snapshot = source
        .find("__sd_state_value=killed")
        .expect("the broker advances its local state snapshot");
    let validation = source
        .find("case \"$__sd_state_value\" in drained|terminated|killed)")
        .expect("the broker validates a terminal state");
    assert!(snapshot < validation, "{source}");
}

#[test]
fn a_token_that_could_end_a_quote_is_refused() {
    assert!(supervision_path("../../etc/passwd").is_none());
    assert!(supervision_path("a\"; rm -rf /; #").is_none());
    assert!(supervision_path("").is_none());
    assert!(supervision_path("abc-123_XYZ").is_some());
}

#[test]
fn the_public_marker_paths_expand_into_the_account_directory() {
    let tmp = private_tmp("expand");
    let token = "expand-token";
    for (path, suffix) in [
        (supervision_path(token), "pg"),
        (supervision_control_path(token), "control"),
        (supervision_controller_path(token), "controller"),
        (supervision_ready_path(token), "ready"),
        (supervision_ack_path(token), "ack"),
        (supervision_done_path(token), "done"),
        (supervision_state_path(token), "state"),
        (supervision_exit_path(token), "exit"),
        (supervision_events_path(token), "events"),
        (supervision_broker_path(token), "broker"),
    ] {
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("printf %s \"{}\"", path.unwrap()))
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            marker(&tmp, token, suffix).to_string_lossy()
        );
    }
}

/// A fresh directory for one test to use as `TMPDIR`, removed on drop.
///
/// Every script-running test points `TMPDIR` here so markers never land
/// in the operator's real temporary directory, and so a refusal test can
/// shape the per-account directory without racing another test. Removal
/// lives in `Drop` rather than at the end of each test, so a failing
/// assertion does not leave a `spacedeck-render-*` directory behind.
struct PrivateTmp(std::path::PathBuf);

impl std::ops::Deref for PrivateTmp {
    type Target = std::path::Path;

    fn deref(&self) -> &std::path::Path {
        &self.0
    }
}

impl AsRef<std::ffi::OsStr> for PrivateTmp {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.0.as_os_str()
    }
}

impl Drop for PrivateTmp {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt as _;

        // A test may have made the directory unusual on purpose; give it
        // back an ordinary mode so removal is not refused.
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o700));
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn private_tmp(label: &str) -> PrivateTmp {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-render-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    // Explicitly private: under the common `umask 002` the directory would
    // be group-writable, which the launch rightly refuses as a parent.
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    PrivateTmp(root)
}

/// The effective uid, as the target's `id -u` reports it.
fn effective_uid() -> String {
    let out = Command::new("id").arg("-u").output().unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// The per-account supervision directory under a test's `TMPDIR`.
fn account_dir(tmp: &std::path::Path) -> std::path::PathBuf {
    tmp.join(format!("spacedeck-{}", effective_uid()))
}

/// The process group a supervised run's `pg` marker records, once its
/// whole line is written; `None` while the file is missing or partial.
fn recorded_group(path: &std::path::Path) -> Option<u32> {
    let text = std::fs::read_to_string(path).ok()?;
    text.strip_suffix('\n')?.parse().ok()
}

/// Where one supervised-run marker lives under a test's `TMPDIR`.
fn marker(tmp: &std::path::Path, token: &str, suffix: &str) -> std::path::PathBuf {
    account_dir(tmp).join(format!("spacedeck-run-{token}.{suffix}"))
}

fn entries(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .map(|read| {
            read.map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

/// The `mktemp` siblings of the canonical account directory under `tmp`.
fn fallback_dirs(tmp: &std::path::Path) -> Vec<String> {
    let prefix = format!("spacedeck-{}.", effective_uid());
    entries(tmp)
        .into_iter()
        .filter(|name| name.starts_with(&prefix))
        .collect()
}

const FALLBACK_MARKERS: [&str; 12] = [
    "pg",
    "control",
    "controller",
    "ready",
    "ack",
    "done",
    "runner_exit",
    "state",
    "exit",
    "events",
    "broker",
    "outer",
];

fn fallback_dir(tmp: &std::path::Path, suffix: &str) -> std::path::PathBuf {
    tmp.join(format!("spacedeck-{}.{}", effective_uid(), suffix))
}

fn dead_pid() -> String {
    let mut child = Command::new("sh").args(["-c", "exit 0"]).spawn().unwrap();
    let pid = child.id();
    assert!(child.wait().unwrap().success());
    pid.to_string()
}

fn process_alive(pid: &str) -> bool {
    Command::new("sh")
        .arg("-c")
        .arg(format!("kill -0 {pid}"))
        .status()
        .is_ok_and(|status| status.success())
}

fn write_terminal_fallback(
    tmp: &std::path::Path,
    suffix: &str,
    token: &str,
    state: &str,
) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt as _;

    let dir = fallback_dir(tmp, suffix);
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    for marker_suffix in FALLBACK_MARKERS {
        let value = match marker_suffix {
            "pg" | "broker" | "controller" | "outer" => format!("{}\n", dead_pid()),
            "ready" => "ready\n".to_owned(),
            "state" => format!("{state}\n"),
            "exit" => "0\n".to_owned(),
            _ => String::new(),
        };
        std::fs::write(
            dir.join(format!("spacedeck-run-{token}.{marker_suffix}")),
            value,
        )
        .unwrap();
    }
    dir
}

fn run_fallback_collector(tmp: &std::path::Path) -> std::process::Output {
    let source = format!(
        "set -e\n{SUPERVISION_DIRECTORY_PROOF}{}__sd_collect_fallbacks\n",
        supervision_fallback_collector()
    );
    Command::new("sh")
        .arg("-c")
        .arg(source)
        .env("TMPDIR", tmp)
        .output()
        .unwrap()
}

#[test]
fn supervised_markers_live_in_a_private_per_account_directory() {
    // The shared temporary directory is where another account can
    // create files. Every marker belongs one level down, in a directory
    // only this account can write.
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = private_tmp("layout");
    let token = "layout-token";
    // The controller publishes `ready` in the background while the payload
    // starts, so the payload waits for it (bounded) before listing, or the
    // listing races the controller under a loaded test run.
    let script = Script::from_body(format!(
            "i=0; while [ ! -f \"$TMPDIR/spacedeck-$(id -u)/spacedeck-run-{token}.ready\" ] && [ \"$i\" -lt 200 ]; do sleep 0.05; i=$((i + 1)); done\n\
             ls -a \"$TMPDIR\"\necho ---\nls -a \"$TMPDIR/spacedeck-$(id -u)\""
        ))
        .supervised(token);
    let out = Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let (shared, private) = stdout.split_once("---\n").unwrap();
    assert!(!shared.contains("spacedeck-run-"), "{stdout}");
    assert!(
        private.contains(&format!("spacedeck-run-{token}.pg")),
        "{stdout}"
    );
    assert!(
        private.contains(&format!("spacedeck-run-{token}.ready")),
        "{stdout}"
    );

    let dir = account_dir(&tmp);
    let metadata = std::fs::symlink_metadata(&dir).unwrap();
    assert!(metadata.is_dir(), "{metadata:?}");
    assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
    // The run cleaned up its own markers and left the reusable directory.
    assert!(entries(&dir).is_empty(), "{:?}", entries(&dir));
    assert!(
        entries(&tmp)
            .iter()
            .all(|name| !name.starts_with("spacedeck-run-")),
        "{:?}",
        entries(&tmp)
    );
    // A usable canonical directory never costs a `mktemp` sibling.
    assert!(fallback_dirs(&tmp).is_empty(), "{:?}", entries(&tmp));
}

/// Runs a supervised script that would create `ran` under `tmp` and print
/// the directory its markers live in, returning its output.
fn run_supervised_marker_payload(tmp: &std::path::Path, token: &str) -> std::process::Output {
    let ran = sh_quote(tmp.join("ran").to_str().unwrap());
    let script = Script::from_body(format!(
        ": > {ran}\ndirname \"$(ls -d \"$TMPDIR\"/spacedeck-$(id -u)*/spacedeck-run-{token}.pg)\""
    ))
    .supervised(token);
    Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", tmp)
        .output()
        .unwrap()
}

fn assert_supervision_refused(
    tmp: &std::path::Path,
    out: &std::process::Output,
    token: &str,
    reason: &str,
) {
    assert_eq!(out.status.code(), Some(125), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        format!("control=unsupported token={token} reason={reason}\n"),
        "{out:?}"
    );
    assert!(!tmp.join("ran").exists(), "the payload ran unsupervised");
}

/// Asserts that a supervised run went ahead in a fresh `mktemp` sibling of
/// an unusable canonical directory, and that the sibling is gone again.
fn assert_supervised_in_a_fallback_directory(tmp: &std::path::Path, out: &std::process::Output) {
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(tmp.join("ran").exists(), "the payload never ran");
    let used = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let prefix = format!("{}.", account_dir(tmp).display());
    assert!(
        used.starts_with(&prefix) && used.len() == prefix.len() + 8,
        "the markers were not in a mktemp sibling: {out:?}"
    );
    assert!(fallback_dirs(tmp).is_empty(), "{:?}", entries(tmp));
}

#[test]
fn a_symlinked_account_directory_is_bypassed_not_written_into() {
    // Another account can create `spacedeck-<uid>` in a sticky
    // `/tmp`, and the victim cannot remove it. Refusing there used to
    // stop every supervised run the victim started; now the launch never
    // writes into it and supervises from a private `mktemp` sibling.
    let tmp = private_tmp("symlinked");
    let elsewhere = tmp.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

    let out = run_supervised_marker_payload(&tmp, "symlinked-token");
    assert_supervised_in_a_fallback_directory(&tmp, &out);
    assert!(entries(&elsewhere).is_empty(), "{:?}", entries(&elsewhere));
    assert!(
        std::fs::symlink_metadata(account_dir(&tmp))
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn a_group_or_other_writable_account_directory_is_bypassed_not_repaired() {
    // Bypassed rather than repaired: a loose directory may already hold
    // entries someone else placed, and `chmod` cannot remove those.
    use std::os::unix::fs::PermissionsExt as _;

    for mode in [0o720, 0o702, 0o777] {
        let tmp = private_tmp("loose");
        let dir = account_dir(&tmp);
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();

        let out = run_supervised_marker_payload(&tmp, "loose-token");
        assert_supervised_in_a_fallback_directory(&tmp, &out);
        assert!(entries(&dir).is_empty(), "{mode:o}: {:?}", entries(&dir));
        let kept = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(kept, mode, "the launch changed the directory mode");
    }
}

#[test]
fn a_world_writable_parent_without_the_sticky_bit_refuses_supervision() {
    // Anyone may rename or replace entries in such a directory, so no
    // child of it — canonical or `mktemp` — can be proved to stay private.
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = private_tmp("unsafe-parent");
    std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(0o777)).unwrap();
    let out = run_supervised_marker_payload(&tmp, "unsafe-parent-token");
    assert_supervision_refused(
        &tmp,
        &out,
        "unsafe-parent-token",
        &format!("unsafe_parent path={}", tmp.display()),
    );
    assert!(
        entries(&tmp)
            .iter()
            .all(|name| !name.starts_with("spacedeck-")),
        "{:?}",
        entries(&tmp)
    );

    // The sticky bit is what makes the shared `/tmp` usable at all.
    std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(0o1777)).unwrap();
    let out = run_supervised_marker_payload(&tmp, "sticky-parent-token");
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        account_dir(&tmp).display().to_string()
    );
}

#[test]
fn a_group_writable_parent_without_the_sticky_bit_is_accepted() {
    // User private groups make a `TMPDIR` created under `umask 002` mode
    // 0775 with the account as its group's only member; refusing it would
    // refuse every run for that account. Other-writable without the
    // sticky bit stays refused.
    use std::os::unix::fs::PermissionsExt as _;

    for mode in [0o707, 0o777] {
        let tmp = private_tmp(&format!("group-parent-{mode:o}"));
        std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(mode)).unwrap();
        let out = run_supervised_marker_payload(&tmp, "group-parent-token");
        assert_supervision_refused(
            &tmp,
            &out,
            "group-parent-token",
            &format!("unsafe_parent path={}", tmp.display()),
        );
        assert!(
            entries(&tmp)
                .iter()
                .all(|name| !name.starts_with("spacedeck-")),
            "mode {mode:o}: {:?}",
            entries(&tmp)
        );
    }

    // Sticky, group-writable only, or private: accepted.
    for mode in [0o1777, 0o1775, 0o770, 0o775, 0o700] {
        let tmp = private_tmp(&format!("safe-parent-{mode:o}"));
        std::fs::set_permissions(&*tmp, std::fs::Permissions::from_mode(mode)).unwrap();
        let out = run_supervised_marker_payload(&tmp, "safe-parent-token");
        assert_eq!(out.status.code(), Some(0), "mode {mode:o}: {out:?}");
        assert_eq!(
            String::from_utf8_lossy(&out.stdout).trim(),
            account_dir(&tmp).display().to_string(),
            "mode {mode:o}"
        );
    }
}

#[test]
fn a_pre_existing_marker_refuses_with_a_reason() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = private_tmp("marker-exists");
    let token = "marker-exists-token";
    let dir = account_dir(&tmp);
    std::fs::create_dir(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(marker(&tmp, token, "events"), "").unwrap();

    let out = run_supervised_marker_payload(&tmp, token);
    assert_supervision_refused(&tmp, &out, token, "marker_exists");
    assert_eq!(entries(&dir), vec![format!("spacedeck-run-{token}.events")]);
}

#[test]
fn a_host_without_setsid_refuses_with_a_reason_before_any_directory() {
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = private_tmp("no-setsid");
    let bin = tmp.join("bin");
    std::fs::create_dir(&bin).unwrap();
    // Only what runs before the `setsid` check; `sh` is started by path.
    for tool in ["id", "ls"] {
        let found = Command::new("sh")
            .args(["-c", &format!("command -v {tool}")])
            .output()
            .unwrap();
        let found = String::from_utf8(found.stdout).unwrap();
        std::os::unix::fs::symlink(found.trim(), bin.join(tool)).unwrap();
    }
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let ran = sh_quote(tmp.join("ran").to_str().unwrap());
    let script = Script::from_body(format!(": > {ran}")).supervised("no-setsid-token");
    let out = Command::new("/bin/sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .env("PATH", &bin)
        .output()
        .unwrap();
    assert_supervision_refused(&tmp, &out, "no-setsid-token", "no_setsid");
    assert!(
        entries(&tmp)
            .iter()
            .all(|name| !name.starts_with("spacedeck-")),
        "{:?}",
        entries(&tmp)
    );
}

#[test]
fn a_host_without_a_usable_id_refuses_supervision() {
    let tmp = private_tmp("no-id");
    let bin = tmp.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let id = bin.join("id");
    crate::test_exec::install_executable(&id, "#!/bin/sh\nexit 1\n");
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let ran = sh_quote(tmp.join("ran").to_str().unwrap());
    let script = Script::from_body(format!(": > {ran}")).supervised("no-id-token");
    let out = Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .env("PATH", path)
        .output()
        .unwrap();
    assert_supervision_refused(&tmp, &out, "no-id-token", "no_uid");
    assert!(
        entries(&tmp)
            .iter()
            .all(|name| !name.starts_with("spacedeck-")),
        "{:?}",
        entries(&tmp)
    );
}

#[test]
fn a_symlinked_control_file_is_blocked_and_the_run_completes() {
    let tmp = private_tmp("control-link");
    let token = "control-link-token";
    let target = tmp.join("target");
    std::fs::write(
        &target,
        format!("SPACDECK_CONTROL_V2\nnonce={token}\nrequest=1\nop=cancel\ngrace=0\n"),
    )
    .unwrap();
    let target_word = sh_quote(target.to_str().unwrap());
    let body = format!(
        "__sd_d=\"$TMPDIR/spacedeck-$(id -u)\"\n\
             ln -s {target_word} \"$__sd_d/spacedeck-run-{token}.control\"\n\
             __sd_i=0\n\
             while ! grep -q control_blocked \"$__sd_d/spacedeck-run-{token}.events\" 2>/dev/null && [ \"$__sd_i\" -lt 500 ]; do sleep 0.02; __sd_i=$((__sd_i + 1)); done\n\
             grep -c control_blocked \"$__sd_d/spacedeck-run-{token}.events\"\n\
             [ -L \"$__sd_d/spacedeck-run-{token}.control\" ] && echo link-kept || echo link-removed\n\
             echo finished"
    );
    let script = Script::from_body(body).supervised(token);
    let out = Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.starts_with("1\n"), "{stdout}");
    assert!(stdout.contains("link-removed\n"), "{stdout}");
    assert!(stdout.ends_with("finished\n"), "{stdout}");
    // The frame behind the link was neither acted on nor removed.
    assert!(target.exists());
}

/// Plants, under `tmp`, the directories another account could create for
/// `token`: a canonical directory that is a symlink, and `mktemp`-shaped
/// siblings — one a symlink, one mode 0777 — each holding a ready marker.
///
/// Returns the directories a cancel frame must never be written into.
fn plant_hostile_candidates(tmp: &std::path::Path, token: &str) -> Vec<std::path::PathBuf> {
    use std::os::unix::fs::PermissionsExt as _;

    let ready = format!("spacedeck-run-{token}.ready");
    let linked = tmp.join("elsewhere");
    std::fs::create_dir(&linked).unwrap();
    std::fs::write(linked.join(&ready), "ready\n").unwrap();
    std::os::unix::fs::symlink(&linked, account_dir(tmp)).unwrap();
    let evil_link = tmp.join(format!("spacedeck-{}.evil", effective_uid()));
    std::os::unix::fs::symlink(&linked, &evil_link).unwrap();
    let loose = tmp.join(format!("spacedeck-{}.loose", effective_uid()));
    std::fs::create_dir(&loose).unwrap();
    std::fs::write(loose.join(&ready), "ready\n").unwrap();
    std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o777)).unwrap();
    vec![linked, loose]
}

#[test]
fn the_kill_script_never_writes_into_a_directory_that_fails_the_proof() {
    let tmp = private_tmp("kill-link");
    let token = "kill-link-token";
    let planted = plant_hostile_candidates(&tmp, token);

    let kill = kill_script(token, 1).unwrap();
    let out = Command::new("sh")
        .arg("-c")
        .arg(&kill)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    // Markers for this token exist only where the proof fails, so the
    // answer is the refusal — after the ordinary wait for a real run.
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "killed=no\ncontrol=unsupported\n",
        "{out:?}"
    );
    for dir in planted {
        assert_eq!(
            entries(&dir),
            vec![format!("spacedeck-run-{token}.ready")],
            "{}",
            dir.display()
        );
    }
}

#[test]
fn the_kill_script_cancels_a_run_that_used_the_fallback_directory() {
    let tmp = private_tmp("kill-fallback");
    let token = format!("killfallback{}", std::process::id());
    let planted = plant_hostile_candidates(&tmp, &token);
    let script = Script::new(["sh", "-c", "trap ':' TERM; sleep 30"]).supervised(token.clone());
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(script.render().unwrap())
        .env("TMPDIR", &tmp)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let prefix = format!("spacedeck-{}.", effective_uid());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let fallback = loop {
        let found = entries(&tmp).into_iter().find(|name| {
            name.starts_with(&prefix)
                && name.len() == prefix.len() + 8
                && tmp
                    .join(name)
                    .join(format!("spacedeck-run-{token}.ready"))
                    .exists()
        });
        if let Some(name) = found {
            break tmp.join(name);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the supervised payload never became ready in a fallback directory: {:?}",
            entries(&tmp)
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };

    let kill = kill_script(&token, 1).unwrap();
    let killed = Command::new("sh")
        .arg("-c")
        .arg(&kill)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&killed.stdout),
        "killed=yes\n",
        "{killed:?}"
    );
    let status = child.wait().unwrap();
    assert!(!status.success(), "{status:?}");
    assert!(!fallback.exists(), "the fallback directory was left behind");
    for dir in planted {
        assert_eq!(
            entries(&dir),
            vec![format!("spacedeck-run-{token}.ready")],
            "{}",
            dir.display()
        );
    }
}

#[test]
fn later_supervised_contact_collects_a_fallback_after_outer_shell_death() {
    let tmp = private_tmp("fallback-later-contact");
    let elsewhere = tmp.join("canonical-target");
    std::fs::create_dir(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

    let token = format!("orphan{}", std::process::id());
    let source = Script::new(["sh", "-c", "sleep 1"]) // broker remains after this shell dies
        .supervised(token.clone())
        .render()
        .unwrap();
    let mut outer = Command::new("sh")
        .arg("-c")
        .arg(source)
        .env("TMPDIR", &tmp)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let prefix = format!("spacedeck-{}.", effective_uid());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let fallback = loop {
        let found = entries(&tmp).into_iter().find(|name| {
            name.starts_with(&prefix)
                && name.len() == prefix.len() + 8
                && tmp
                    .join(name)
                    .join(format!("spacedeck-run-{token}.ready"))
                    .exists()
        });
        if let Some(name) = found {
            break tmp.join(name);
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the supervised payload never became ready in a fallback directory: {:?}",
            entries(&tmp)
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    };

    // This is the launch shell itself. Its broker and payload sessions are
    // separate setsid children and must finish without its wait loop.
    let _ = outer.kill();
    let _ = outer.wait();

    let broker_path = fallback.join(format!("spacedeck-run-{token}.broker"));
    while !fallback
        .join(format!("spacedeck-run-{token}.exit"))
        .exists()
        || std::fs::read_to_string(&broker_path)
            .ok()
            .is_some_and(|pid| process_alive(pid.trim()))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the detached broker did not publish finite terminal evidence: {:?}",
            entries(&fallback)
        );
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(
        fallback.exists(),
        "the dead outer shell cleaned the fallback"
    );

    let later = Script::new(["true"])
        .supervised(format!("later{}", std::process::id()))
        .render()
        .unwrap();
    let contacted = Command::new("sh")
        .arg("-c")
        .arg(later)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(
        contacted.status.success(),
        "{}",
        String::from_utf8_lossy(&contacted.stderr)
    );
    assert!(
        !fallback.exists(),
        "later contact retained a completed fallback: {:?}",
        entries(&fallback)
    );
    assert!(
        std::fs::symlink_metadata(account_dir(&tmp))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(fallback_dirs(&tmp).is_empty(), "{:?}", entries(&tmp));
}

#[test]
fn fallback_collection_retains_a_concurrent_live_sibling() {
    let tmp = private_tmp("fallback-live");
    let elsewhere = tmp.join("canonical-target");
    std::fs::create_dir(&elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, account_dir(&tmp)).unwrap();

    let token = format!("live{}", std::process::id());
    let source = Script::new(["sh", "-c", "sleep 30"])
        .supervised(token.clone())
        .render()
        .unwrap();
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(source)
        .env("TMPDIR", &tmp)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let prefix = format!("spacedeck-{}.", effective_uid());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let fallback = loop {
        let found = entries(&tmp).into_iter().find(|name| {
            name.starts_with(&prefix)
                && name.len() == prefix.len() + 8
                && tmp
                    .join(name)
                    .join(format!("spacedeck-run-{token}.ready"))
                    .exists()
        });
        if let Some(name) = found {
            break tmp.join(name);
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(20));
    };

    let collected = run_fallback_collector(&tmp);
    assert!(collected.status.success(), "{collected:?}");
    assert!(fallback.exists(), "collector removed a live sibling");

    let kill = Command::new("sh")
        .arg("-c")
        .arg(kill_script(&token, 1).unwrap())
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&kill.stdout).contains("killed=yes"),
        "{kill:?}"
    );
    assert!(!child.wait().unwrap().success());
    assert!(!fallback.exists());
}

#[test]
fn fallback_collection_retains_malformed_symlink_loose_and_foreign_candidates() {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;

    let tmp = private_tmp("fallback-hostile");
    let malformed = write_terminal_fallback(&tmp, "11111111", "malformed", "drained\njunk");

    // Fallbacks produced before the outer-PID marker was introduced have
    // no positive proof that their original wrapper is gone.
    let legacy = write_terminal_fallback(&tmp, "00000000", "legacy", "drained");
    std::fs::remove_file(legacy.join("spacedeck-run-legacy.outer")).unwrap();

    let trailing = write_terminal_fallback(&tmp, "99999999", "trailing", "drained");
    let broker = trailing.join("spacedeck-run-trailing.broker");
    std::fs::OpenOptions::new()
        .append(true)
        .open(broker)
        .unwrap()
        .write_all(b"trailing")
        .unwrap();

    let full_buffer = write_terminal_fallback(&tmp, "88888888", "full-buffer", "drained");
    std::fs::write(
        full_buffer.join("spacedeck-run-full-buffer.broker"),
        format!("{}\n", "7".repeat(34)),
    )
    .unwrap();
    std::fs::write(
        full_buffer.join("spacedeck-run-full-buffer.exit"),
        format!("{}\n", "8".repeat(34)),
    )
    .unwrap();

    let symlinked = write_terminal_fallback(&tmp, "22222222", "symlinked", "drained");
    let state_target = tmp.join("state-target");
    std::fs::write(&state_target, "drained\n").unwrap();
    std::fs::remove_file(symlinked.join("spacedeck-run-symlinked.state")).unwrap();
    std::os::unix::fs::symlink(
        &state_target,
        symlinked.join("spacedeck-run-symlinked.state"),
    )
    .unwrap();

    let loose = write_terminal_fallback(&tmp, "33333333", "loose", "drained");
    std::fs::set_permissions(&loose, std::fs::Permissions::from_mode(0o777)).unwrap();

    let foreign = write_terminal_fallback(&tmp, "44444444", "foreign", "drained");
    let nobody = Command::new("id")
        .args(["-u", "nobody"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_owned());
    let foreign_owned = nobody
        .as_deref()
        .filter(|uid| *uid != effective_uid())
        .is_some_and(|uid| {
            Command::new("chown")
                .args([uid, foreign.to_str().unwrap()])
                .status()
                .is_ok_and(|status| status.success())
        });

    let collected = run_fallback_collector(&tmp);
    assert!(collected.status.success(), "{collected:?}");
    assert!(malformed.exists());
    assert!(legacy.exists());
    assert!(trailing.exists());
    assert!(full_buffer.exists());
    assert!(symlinked.exists());
    assert!(loose.exists());
    assert!(!foreign_owned || foreign.exists());
}

/// Runs the pair probe over `(first_id, first_ok, second_id, second_ok)`
/// and returns `first second`; an invalid side keeps `kept`.
fn pair_probe(args: [&str; 4], path: Option<&std::path::Path>) -> String {
    let mut source = String::from(
        "A=kept; A_ID=$1; A_OK=$2; B=kept; B_ID=$3; B_OK=$4\n\
             case \"$A_ID\" in self) A_ID=$(ps -o pgid= -p $$ | tr -d ' ') ;; gone) true & A_ID=$!; wait ;; esac\n\
             case \"$B_ID\" in self) B_ID=$(ps -o pgid= -p $$ | tr -d ' ') ;; gone) true & B_ID=$!; wait ;; esac\n",
    );
    append_process_group_pair_probe(
        &mut source,
        ("A", "A_ID", "A_OK"),
        ("B", "B_ID", "B_OK"),
        "",
    );
    source.push_str("printf '%s %s\\n' \"$A\" \"$B\"\n");
    let mut command = Command::new("sh");
    command.arg("-c").arg(source).arg("sh").args(args);
    if let Some(bin) = path {
        command.env(
            "PATH",
            format!(
                "{}:{}",
                bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        );
    }
    let out = command.output().unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

// The poll probes a job's group and its supervisor in one interpreter.
// Each valid side gets the single-probe vocabulary, in order; an invalid
// side keeps what validation said; and an answer that is not exactly one
// pair is no evidence for either side.
#[test]
fn the_pair_probe_answers_each_valid_group_and_only_those() {
    assert_eq!(
        pair_probe(["self", "yes", "gone", "yes"], None),
        "alive absent"
    );
    assert_eq!(
        pair_probe(["gone", "yes", "self", "yes"], None),
        "absent alive"
    );
    assert_eq!(pair_probe(["self", "yes", "", "no"], None), "alive kept");
    assert_eq!(pair_probe(["", "no", "gone", "yes"], None), "kept absent");
    assert_eq!(pair_probe(["", "no", "", "no"], None), "kept kept");

    let tmp = private_tmp("pair-probe-answers");
    let bin = tmp.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let python = bin.join("python3");
    for (answer, expected) in [
        ("exit 127", "unknown unknown"),
        ("echo alive", "unknown unknown"),
        ("echo alive,alive,alive", "unknown unknown"),
        ("echo 'alive,alive x'", "unknown unknown"),
        ("echo alive,dead", "alive unknown"),
        ("echo -,absent", "unknown absent"),
    ] {
        crate::test_exec::install_executable(&python, format!("#!/bin/sh\n{answer}\n"));
        assert_eq!(
            pair_probe(["1", "yes", "2", "yes"], Some(&bin)),
            expected,
            "python3 answering {answer:?}"
        );
    }
    // A stub answering for a side that was not asked about changes nothing.
    crate::test_exec::install_executable(&python, "#!/bin/sh\necho alive,alive\n");
    assert_eq!(pair_probe(["1", "yes", "", "no"], Some(&bin)), "alive kept");
}

#[test]
fn fallback_collection_retains_when_python_is_unavailable() {
    let tmp = private_tmp("fallback-no-python");
    let fallback = write_terminal_fallback(&tmp, "55555555", "no-python", "drained");
    let bin = tmp.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let python = bin.join("python3");
    crate::test_exec::install_executable(&python, "#!/bin/sh\nexit 127\n");
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let source = format!(
        "set -e\n{SUPERVISION_DIRECTORY_PROOF}{}__sd_collect_fallbacks\n",
        supervision_fallback_collector()
    );
    let collected = Command::new("sh")
        .arg("-c")
        .arg(source)
        .env("TMPDIR", &tmp)
        .env("PATH", path)
        .output()
        .unwrap();
    assert!(collected.status.success(), "{collected:?}");
    assert!(fallback.exists(), "missing python was treated as absence");
}

#[test]
fn a_stdin_environment_value_arrives_and_is_in_no_command_line() {
    use std::io::Write as _;

    const SECRET: &str = "hunter2 with a space and a 'quote'";
    let script = Script::new(["sh", "-c", "printf %s \"$TOKEN\""]).with_secret_env("TOKEN", SECRET);

    let wire = WireCommand::default();
    let command = wire.render_script(&script).unwrap();
    assert!(
        !command.contains("hunter2"),
        "the value must not be in the exec command string: {command}"
    );
    // Split on the variable's own name rather than on the first `=`: base64
    // padding is `=`, so the naive split cut the encoding in half as soon
    // as the script's length made it pad.
    let encoded = command
        .split_once(&format!("{SCRIPT_ENV_VAR}="))
        .expect("the command carries the encoded script")
        .1
        .split(' ')
        .next()
        .unwrap();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .unwrap();
    let source = String::from_utf8(decoded).unwrap();
    assert!(
        !source.contains("hunter2"),
        "nor in the script it decodes to: {source}"
    );

    let payload = script.stdin_payload().unwrap().expect("there is a payload");
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(&payload).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), SECRET);
}

#[test]
fn a_stdin_environment_value_preserves_trailing_newlines() {
    use std::io::Write as _;

    const SECRET: &str = "first line\nsecond line\n\n";
    let script = Script::new(["sh", "-c", "printf %s \"$TOKEN\""]).with_secret_env("TOKEN", SECRET);
    let source = script.render().unwrap();
    let payload = script.stdin_payload().unwrap().unwrap();
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(&payload).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), SECRET);
}

#[test]
fn a_nul_secret_value_is_refused_before_render_or_transport() {
    let script = Script::new(["true"]).with_secret_env("TOKEN", "before\0after");
    assert!(matches!(
        script.render(),
        Err(RenderError::InvalidEnvValue { ref name }) if name == "TOKEN"
    ));
    assert!(matches!(
        script.stdin_payload(),
        Err(RenderError::InvalidEnvValue { ref name }) if name == "TOKEN"
    ));
}

#[test]
fn a_nul_in_the_command_is_refused_rather_than_dropped_on_the_target() {
    // The target decodes the script in a command substitution, and dash
    // drops NUL there without a word: `a<NUL>b` ran as `ab`.
    assert_eq!(
        Script::new(["printf", "a\0b"]).render(),
        Err(RenderError::ContainsNul)
    );
    assert_eq!(
        Script::from_body("printf 'a\0b'").render(),
        Err(RenderError::ContainsNul)
    );
    assert!(matches!(
        Script::new(["true"]).with_env("PLAIN", "a\0b").render(),
        Err(RenderError::InvalidEnvValue { ref name }) if name == "PLAIN"
    ));
    assert!(Script::new(["printf", "a b"]).render().is_ok());
}

/// A truncated environment block stops the payload instead of running it.
#[test]
fn a_payload_whose_environment_block_ends_early_does_not_run() {
    // The write that carries this block used to have its error discarded
    // client-side, so a partial send reached the target as a clean EOF: the
    // read loop ended, the payload ran with some or none of its secrets,
    // and the exit status said everything was fine. Failing closed here is
    // the other half of that repair — the target refuses whatever the wire
    // did.
    use std::io::Write as _;

    let script = Script::new(["sh", "-c", "printf ran"]).with_secret_env("TOKEN", "hunter2");
    let source = Script::render(&script).unwrap();

    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&source)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // The first line of the block and then EOF: no terminator.
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"TOKEN aHVudGVyMg==\n")
        .unwrap();
    let out = child.wait_with_output().unwrap();

    assert!(!out.status.success(), "the payload ran without its secrets");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("ended before its terminator"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !String::from_utf8_lossy(&out.stdout).contains("ran"),
        "the payload ran anyway"
    );
}

/// An ordinary script still leaves stdin alone.
#[test]
fn a_script_with_no_stdin_environment_has_no_payload_and_no_prologue() {
    let script = Script::new(["true"]);
    assert_eq!(script.stdin_payload().unwrap(), None);
    assert!(!script.render().unwrap().contains("__sd_name"));
}

/// A name that is not a POSIX name is refused rather than escaped.
#[test]
fn a_stdin_environment_name_that_is_not_a_name_is_refused() {
    let script = Script::new(["true"]).with_secret_env("NOT A NAME", "x");
    assert!(matches!(
        script.stdin_payload(),
        Err(RenderError::InvalidEnvName { .. })
    ));
}

#[test]
fn a_secret_environment_name_reserved_for_the_prologue_is_refused() {
    let script = Script::new(["true"]).with_secret_env("__sd_name", "x");
    assert!(matches!(
        script.render(),
        Err(RenderError::InvalidEnvName { ref name }) if name == "__sd_name"
    ));
    assert!(matches!(
        script.stdin_payload(),
        Err(RenderError::InvalidEnvName { ref name }) if name == "__sd_name"
    ));
}

#[test]
fn quoting_wraps_an_ordinary_word_in_single_quotes() {
    assert_eq!(sh_quote("hello"), "'hello'");
}

#[test]
fn quoting_an_empty_argument_yields_an_empty_word_rather_than_nothing() {
    assert_eq!(sh_quote(""), "''");
}

#[test]
fn quoting_closes_and_reopens_around_an_embedded_single_quote() {
    assert_eq!(sh_quote("it's"), r"'it'\''s'");
}

#[test]
fn a_plan_line_can_be_pasted_into_a_shell_and_mean_the_same_thing() {
    // Joining on spaces made `/media/Backup Disk/logs` two arguments and let
    // the shell expand `--include=*/` against the reader's own directory.
    let argv = vec![
        "rsync".to_owned(),
        "-a".to_owned(),
        "--include=*/".to_owned(),
        "host:~/logs".to_owned(),
        "/media/Backup Disk/logs".to_owned(),
    ];
    assert_eq!(
        sh_display(&argv),
        "rsync -a '--include=*/' 'host:~/logs' '/media/Backup Disk/logs'"
    );
}

#[test]
fn quoting_leaves_a_backslash_alone_because_single_quotes_are_literal() {
    assert_eq!(sh_quote(r"a\b"), r"'a\b'");
}

/// The rendered script is only half the job; these run the real thing.
fn run_sh(script: &str) -> String {
    let out = Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .output()
        .expect("failed to spawn /bin/sh");
    assert!(
        out.status.success(),
        "script failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn a_hostile_argument_survives_the_round_trip_through_a_real_shell() {
    // Each of these breaks at least one naive escaping scheme.
    let hostile = [
        "plain",
        "with space",
        "it's",
        r"back\slash",
        r"double\\slash",
        "$(id -un)",
        "`id -un`",
        "semi;colon",
        "pipe|char",
        "new\nline",
        "star*glob",
        "quote\"dquote",
        "tilde~home",
        "!bang",
        "unicode-ü-λ",
        "",
    ];
    for arg in hostile {
        let script = Script::new(["printf", "%s", arg]).render().unwrap();
        let got = run_sh(&script);
        assert_eq!(got, arg, "argument {arg:?} did not survive rendering");
    }
}

#[test]
fn an_argument_cannot_inject_a_second_command() {
    let script = Script::new(["printf", "%s", "; echo INJECTED"])
        .render()
        .unwrap();
    let got = run_sh(&script);
    assert_eq!(got, "; echo INJECTED");
    assert!(!got.contains("INJECTED\n"));
}

#[test]
fn rendering_rejects_an_empty_argv_array() {
    let empty: Vec<String> = Vec::new();
    assert_eq!(Script::new(empty).render(), Err(RenderError::EmptyArgv));
}

#[test]
fn rendering_rejects_an_environment_name_that_would_become_a_second_command() {
    let script = Script::new(["true"]).with_env("BAD;echo hi", "1");
    assert!(matches!(
        script.render(),
        Err(RenderError::InvalidEnvName { .. })
    ));
}

#[test]
fn the_environment_reaches_the_command_intact() {
    let script = Script::new(["sh", "-c", "printf %s \"$GREETING\""])
        .with_env("GREETING", "hello 'world'")
        .render()
        .unwrap();
    assert_eq!(run_sh(&script), "hello 'world'");
}

#[test]
fn the_working_directory_is_applied_before_the_command_runs() {
    let script = Script::new(["pwd"]).with_cwd("/tmp").render().unwrap();
    assert_eq!(run_sh(&script).trim(), "/tmp");
}

// ---- the wire encoding ----------------------------------------

/// The characters whose meaning differs between sh, bash, zsh, fish and
/// tcsh. If none of them appears, no shell can disagree about the string.
const SHELL_HOSTILE: [char; 4] = ['\\', '`', '!', '$'];

#[test]
fn the_encoded_payload_uses_only_the_base64_alphabet() {
    let script = Script::new(["echo", r#"\\ ` ! $ ' " ;"#]).render().unwrap();
    let wire = WireCommand::default().render(&script);
    let payload = wire
        .split_once(&format!("{SCRIPT_ENV_VAR}="))
        .unwrap()
        .1
        .split_once(' ')
        .unwrap()
        .0;
    assert!(
        payload
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/' || c == '='),
        "payload left the base64 alphabet: {payload}"
    );
}

#[test]
fn the_fixed_prefix_contains_nothing_shells_disagree_about() {
    // The single-quoted fragment is what every shell must pass through
    // untouched, so it may not contain a single quote of its own, and it
    // may not contain csh history expansion or backslash escapes.
    assert!(!DECODE_AND_RUN.contains('\''));
    for hostile in ['\\', '`', '!'] {
        assert!(
            !DECODE_AND_RUN.contains(hostile),
            "fixed prefix contains {hostile:?}, which not every shell treats literally"
        );
    }
    // `$` is present and intended: it is inside single quotes, where every
    // shell leaves it alone, and it is the target `sh` that expands it.
    assert!(DECODE_AND_RUN.contains('$'));
    assert!(SHELL_HOSTILE.contains(&'$'));
}

#[test]
fn environment_values_are_recoverable_from_the_remote_command_line() {
    // This is a boundary stated in executable form, not a bug enshrined.
    //
    // The wire command becomes the remote process's /proc/<pid>/cmdline,
    // which is mode 0444 — world-readable — and base64 is encoding, not
    // secrecy. So anything placed in `Script::env` can be read by every
    // other user on that host after a single `base64 -d`.
    //
    // That is precisely why routes secret values over stdin instead,
    // and why this field is for PATH and similar. The stdin path arrives
    // with the job engine in Until then, this test exists so the hazard
    // is rediscovered here rather than on a shared lab machine.
    let script = Script::new(["true"]).with_env("EXAMPLE_TOKEN", "hunter2");
    let wire = WireCommand::default().render_script(&script).unwrap();
    let payload = wire
        .split_once(&format!("{SCRIPT_ENV_VAR}="))
        .unwrap()
        .1
        .split_once(' ')
        .unwrap()
        .0;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(payload)
        .unwrap();
    let decoded = String::from_utf8(decoded).unwrap();
    assert!(
        decoded.contains("hunter2"),
        "if this no longer holds, the secret path changed and the \
             stdin mechanism may now be in use: update the docs on Script::env"
    );
}

#[test]
fn the_wire_command_does_not_occupy_standard_input() {
    // `… | sh` would put the script on fd 0, which belongs to the env
    // payload. The encoding must not introduce such a pipe into
    // the launched shell.
    let wire = WireCommand::default().render("true\n");
    assert!(!wire.contains("| sh"));
    assert!(wire.contains("sh -c"));
}

/// Runs a wire command through a named login shell, skipping when that
/// shell is not installed.
fn run_through_login_shell(shell: &str, wire: &str) -> Option<String> {
    let out = Command::new(shell).arg("-c").arg(wire).output().ok()?;
    assert!(
        out.status.success(),
        "{shell} failed on the wire command: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

#[test]
fn a_hostile_argument_survives_a_posix_login_shell() {
    let arg = r"a\\b 'c' $(id) `id` ;|&!";
    let script = Script::new(["printf", "%s", arg]).render().unwrap();
    let wire = WireCommand::default().render(&script);
    let got = run_through_login_shell("/bin/sh", &wire).expect("/bin/sh must exist");
    assert_eq!(got, arg);
}

#[test]
fn a_hostile_argument_survives_a_fish_login_shell() {
    // This is the measurement rests on. fish halves `\\` in a bare
    // command string; going through the encoding it must not.
    let arg = r"a\\b 'c' $(id) `id` ;|&!";
    let script = Script::new(["printf", "%s", arg]).render().unwrap();
    let wire = WireCommand::default().render(&script);
    let Some(got) = run_through_login_shell("fish", &wire) else {
        eprintln!("skipping: fish is not installed");
        return;
    };
    assert_eq!(got, arg, "fish mangled the command string");
}

#[test]
fn a_hostile_argument_survives_a_tcsh_login_shell() {
    let arg = r"a\\b 'c' $(id) `id` ;|&";
    let script = Script::new(["printf", "%s", arg]).render().unwrap();
    let wire = WireCommand::default().render(&script);
    let Some(got) = run_through_login_shell("tcsh", &wire) else {
        eprintln!("skipping: tcsh is not installed");
        return;
    };
    assert_eq!(got, arg, "tcsh mangled the command string");
}

#[test]
fn the_naive_unencoded_form_is_the_thing_that_actually_breaks() {
    // Guards the reasoning rather than the code: if a future change makes
    // the plain rendered script survive fish, the encoding could be
    // reconsidered. Today it does not, and this test says so out loud.
    let arg = r"a\\b";
    let script = Script::new(["printf", "%s", arg]).render().unwrap();
    let Some(got) = run_through_login_shell("fish", &script) else {
        eprintln!("skipping: fish is not installed");
        return;
    };
    assert_ne!(
        got, arg,
        "fish no longer mangles unencoded POSIX escaping; revisit this behavior"
    );
}
#[test]
fn a_body_runs_after_the_prologue_under_set_e_and_its_failure_is_the_exit_status() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-body-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let script =
        Script::from_body("printf '%s %s\n' \"$PWD\" \"$GREETING\"\nfalse\necho not reached")
            .with_cwd(dir.to_str().unwrap())
            .with_env("GREETING", "hi there");
    let source = script.render().unwrap();
    assert!(source.starts_with("set -e\n"), "{source}");
    assert!(!source.contains("exec "), "a body is not exec'd: {source}");
    assert!(source.ends_with("echo not reached\n"), "{source}");

    let out = Command::new("sh").arg("-c").arg(&source).output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        stdout.trim_end(),
        format!("{} hi there", dir.display()),
        "{stdout}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn an_empty_body_and_one_past_the_ceiling_are_refused_by_name() {
    assert!(body_refusal("uptime\n").is_none());
    let empty = body_refusal("  \n\t").unwrap();
    assert!(empty.contains("nothing to run"), "{empty}");
    let long = "x".repeat(SCRIPT_CEILING + 1);
    let refused = body_refusal(&long).unwrap();
    assert!(
        refused.contains(&(SCRIPT_CEILING + 1).to_string()),
        "{refused}"
    );
    assert!(refused.contains("`sync`"), "{refused}");
}

#[test]
fn a_body_with_no_argv_is_not_an_empty_script() {
    assert!(Script::from_body("true").render().is_ok());
    assert_eq!(
        Script::new(Vec::<String>::new()).render(),
        Err(RenderError::EmptyArgv)
    );
}
