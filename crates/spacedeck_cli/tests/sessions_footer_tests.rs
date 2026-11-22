//! Human session footer behavior through the isolated local transport.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fs, process};

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    root: PathBuf,
    config: PathBuf,
    no_live: PathBuf,
    no_exited: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-sessions-footer-{}-{}",
            process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        private_dir(&root);
        private_dir(&root.join("home"));
        private_dir(&root.join("state"));
        let bin = private_dir(&root.join("bin"));
        let state = private_dir(&root.join("target-state"));
        let no_live = root.join("no-live");
        let no_exited = root.join("no-exited");
        write_tool(
            &bin.join("tmux"),
            &format!(
                "#!/bin/sh\nif [ -e {:?} ]; then exit 1; fi\nprintf 'tmux\\t123\\t0\\t1\\tlive\\n'\n",
                no_live.display().to_string(),
            ),
        );
        write_tool(
            &bin.join("zellij"),
            &format!(
                "#!/bin/sh\nif [ -e {:?} ]; then exit 0; fi\nif [ \"$1\" = list-sessions ]; then printf 'gone [Created 1d ago] (EXITED - status 0)\\n'; fi\n",
                no_exited.display().to_string(),
            ),
        );
        let config = root.join("config.toml");
        fs::write(
            &config,
            format!(
                "[hosts.local]\nlocal = true\npath = {:?}\nstate_root = {:?}\n",
                format!("{}:/usr/bin:/bin", bin.display()),
                state.display().to_string(),
            ),
        )
        .expect("write isolated inventory");
        Self {
            root,
            config,
            no_live,
            no_exited,
        }
    }

    fn list(&self, all: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env("USER", "fixture")
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("PATH", "/usr/bin:/bin")
            .env("SPACEDECK_CONFIG", &self.config)
            .env("XDG_STATE_HOME", self.root.join("state"))
            .args(["sessions", "--on", "local"]);
        if all {
            command.arg("--all");
        }
        command.output().expect("run local sessions listing")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).expect("remove private fixture");
        assert!(
            !self.root.exists(),
            "fixture remains: {}",
            self.root.display()
        );
    }
}

#[test]
fn hidden_sessions_are_named_only_when_live_rows_make_the_footer_relevant() {
    let fixture = Fixture::new();
    let output = fixture.list(false);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stdout.contains("local/live"), "{stdout}");
    assert!(
        stderr.contains("1 exited session(s) hidden; --all shows them"),
        "{stderr}"
    );
    assert!(!stderr.contains("host(s) unreachable"), "{stderr}");

    let all = fixture.list(true);
    assert_eq!(all.status.code(), Some(0), "{all:?}");
    let all_stdout = String::from_utf8_lossy(&all.stdout);
    let all_stderr = String::from_utf8_lossy(&all.stderr);
    assert!(all_stdout.contains("local/gone"), "{all_stdout}");
    assert!(
        !all_stderr.contains("exited session(s) hidden"),
        "{all_stderr}"
    );

    fs::write(&fixture.no_live, b"").expect("hide the live tmux session");
    let empty = fixture.list(false);
    assert_eq!(empty.status.code(), Some(0), "{empty:?}");
    let empty_stdout = String::from_utf8_lossy(&empty.stdout);
    let empty_stderr = String::from_utf8_lossy(&empty.stderr);
    assert!(
        empty_stdout.contains("no live sessions (1 exited; --all shows them)"),
        "{empty_stdout}"
    );
    assert!(
        !empty_stderr.contains("exited session(s) hidden"),
        "{empty_stderr}"
    );
}

#[test]
fn a_listing_with_nothing_hidden_has_no_footer() {
    let fixture = Fixture::new();
    fs::write(&fixture.no_exited, b"").expect("remove the exited zellij session");
    let output = fixture.list(false);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("local/live"), "{stdout}");
    assert!(!stdout.contains("local/gone"), "{stdout}");
    assert_eq!(String::from_utf8_lossy(&output.stderr), "", "{output:?}");
}

fn private_dir(path: &Path) -> PathBuf {
    fs::create_dir(path).expect("create private directory");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).expect("restrict directory");
    path.to_path_buf()
}

fn write_tool(path: &Path, script: &str) {
    fs::write(path, script).expect("write fake multiplexer");
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).expect("restrict fake tool");
}
