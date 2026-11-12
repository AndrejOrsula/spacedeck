//! Public CLI regression for `attach --exec` JSON output when the client fails.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

struct Fixture {
    root: PathBuf,
    home: PathBuf,
    config_home: PathBuf,
    config_dirs: PathBuf,
    cache: PathBuf,
    data: PathBuf,
    data_dirs: PathBuf,
    state: PathBuf,
    runtime: PathBuf,
    tmp: PathBuf,
    bin: PathBuf,
    config: PathBuf,
    calls: PathBuf,
    removed: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-cli-attach-exec-{}-{stamp}",
            std::process::id()
        ));
        private_dir(&root);

        let home = private_dir(&root.join("home"));
        let config_home = private_dir(&root.join("xdg-config"));
        let config_dirs = private_dir(&root.join("xdg-config-dirs"));
        let cache = private_dir(&root.join("xdg-cache"));
        let data = private_dir(&root.join("xdg-data"));
        let data_dirs = private_dir(&root.join("xdg-data-dirs"));
        let state = private_dir(&root.join("xdg-state"));
        let runtime = private_dir(&root.join("xdg-runtime"));
        let tmp = private_dir(&root.join("tmp"));
        let target_state = private_dir(&root.join("target-state"));
        let bin = private_dir(&root.join("bin"));
        let calls = root.join("tmux-calls");
        let removed = root.join("tmux-removed");
        std::fs::write(&calls, "").expect("create call log");
        std::fs::set_permissions(&calls, std::fs::Permissions::from_mode(0o600))
            .expect("restrict call log");

        write_executable(
            &bin.join("tmux"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\nif [ \"$1\" = -u ] && [ \"$2\" = list-sessions ]; then\n  printf 'tmux\\t0\\t0\\t1\\twork\\n'\n  : > {}\n  /bin/rm -- \"$0\"\n  exit 0\nfi\nexit 97\n",
                shell_quote(&calls),
                shell_quote(&removed)
            ),
        );
        write_executable(&bin.join("date"), "#!/bin/sh\nprintf '0\\n'\n");
        write_executable(
            &bin.join("uname"),
            "#!/bin/sh\ncase \"$1\" in\n  -sm) printf 'Linux x86_64\\n' ;;\n  -n) printf 'attach-exec-host\\n' ;;\n  *) exit 1 ;;\nesac\n",
        );
        write_executable(
            &bin.join("cat"),
            "#!/bin/sh\nif [ \"$1\" = /etc/machine-id ]; then\n  printf 'attach-exec-machine-id\\n'\n  exit 0\nfi\nexit 1\n",
        );
        for (name, target) in [
            ("env", "/usr/bin/env"),
            ("sh", "/bin/sh"),
            ("base64", "/usr/bin/base64"),
        ] {
            symlink(target, bin.join(name)).expect("install private probe utility");
        }

        let config = root.join("config.toml");
        let path = bin.display().to_string();
        std::fs::write(
            &config,
            format!(
                "[defaults]\nmax_concurrent = 1\nconnect_timeout = \"1s\"\nhandshake_timeout = \"1s\"\ncommand_timeout = \"5s\"\n\n[usage]\nenabled = false\n\n[limits]\nmax_hosts_per_op = 1\n\n[hosts.local]\nlocal = true\nslots = 1\npath = {path:?}\nstate_root = {:?}\n",
                target_state.display().to_string()
            ),
        )
        .expect("write private config");

        Self {
            root,
            home,
            config_home,
            config_dirs,
            cache,
            data,
            data_dirs,
            state,
            runtime,
            tmp,
            bin,
            config,
            calls,
            removed,
        }
    }

    fn run(&self) -> Output {
        Command::new(env!("CARGO_BIN_EXE_spacedeck"))
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", &self.home)
            .env("USER", "spacedeck-attach-exec")
            .env("LANG", "C.UTF-8")
            .env("TMPDIR", &self.tmp)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_CONFIG_DIRS", &self.config_dirs)
            .env("XDG_CACHE_HOME", &self.cache)
            .env("XDG_DATA_HOME", &self.data)
            .env("XDG_DATA_DIRS", &self.data_dirs)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_RUNTIME_DIR", &self.runtime)
            .env("PATH", format!("{}:/usr/bin:/bin", self.bin.display()))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(["--json", "attach", "local/work", "--exec"])
            .output()
            .expect("run spacedeck attach")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        if panicking {
            eprintln!(
                "retained failed attach-exec fixture: {}",
                self.root.display()
            );
            return;
        }
        std::fs::remove_dir_all(&self.root).expect("remove attach-exec fixture");
        assert!(
            !self.root.exists(),
            "fixture remained: {}",
            self.root.display()
        );
    }
}

#[test]
fn attach_exec_emits_only_failure_when_local_client_cannot_attach() {
    let fixture = Fixture::new();
    let output = fixture.run();

    let calls = std::fs::read_to_string(&fixture.calls)
        .unwrap_or_else(|error| panic!("read fake tmux calls ({error}); output: {output:?}"));
    assert!(
        calls
            .lines()
            .any(|line| line.starts_with("-u list-sessions -F ")),
        "session query did not run: calls={calls:?}; output: {output:?}"
    );
    assert!(
        fixture.removed.is_file(),
        "fake tmux removal marker missing; output: {output:?}"
    );
    assert!(
        !fixture.bin.join("tmux").exists(),
        "fake tmux remains on PATH; output: {output:?}"
    );

    assert_eq!(output.status.code(), Some(3), "child output: {output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines = stdout
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line)
                .unwrap_or_else(|error| panic!("invalid JSON ({error}); output: {output:?}"))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        lines.len(),
        1,
        "expected one terminal failure envelope; output: {output:?}"
    );
    assert_eq!(
        lines[0]["schema"],
        spacedeck::contract::SCHEMA,
        "output: {output:?}"
    );
    assert_eq!(lines[0]["command"], "attach", "output: {output:?}");
    assert_eq!(lines[0]["ok"], false, "output: {output:?}");
    assert!(
        lines[0]["error"]
            .as_str()
            .is_some_and(|error| error.contains("could not run tmux attach")),
        "expected failed exec diagnostic; output: {output:?}"
    );
    assert!(
        lines[0].get("code").is_none(),
        "unclassified exec errors omit code; output: {output:?}"
    );
}

fn write_executable(path: &Path, text: &str) {
    std::fs::write(path, text).unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .unwrap_or_else(|error| panic!("chmod {}: {error}", path.display()));
}

fn private_dir(path: &Path) -> PathBuf {
    std::fs::create_dir(path).expect("create private directory");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .expect("restrict private directory");
    path.to_owned()
}

fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}
