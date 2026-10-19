//! Regression coverage for the generated fish completion script.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CONFIG: &str = r#"
[hosts.edge]
addr = "edge"

[groups]
work = ["edge"]
"#;

fn scratch_root() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-fish-completion-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("scratch root");
    for name in ["home", "config", "state", "cache", "data", "tmp"] {
        std::fs::create_dir_all(root.join(name)).expect("scratch directory");
    }
    root
}

fn fish_available() -> bool {
    Command::new("fish")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn generated_script(config: &Path) -> Vec<u8> {
    let output = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config)
        .env("HOME", config.parent().expect("config parent").join("home"))
        .env(
            "XDG_CONFIG_HOME",
            config.parent().expect("config parent").join("config"),
        )
        .env(
            "XDG_STATE_HOME",
            config.parent().expect("config parent").join("state"),
        )
        .env(
            "XDG_CACHE_HOME",
            config.parent().expect("config parent").join("cache"),
        )
        .env(
            "XDG_DATA_HOME",
            config.parent().expect("config parent").join("data"),
        )
        .env(
            "TMPDIR",
            config.parent().expect("config parent").join("tmp"),
        )
        .args(["completions", "fish"])
        .output()
        .expect("generate fish completion");
    assert!(output.status.success(), "{:?}", output.status);
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    output.stdout
}

fn complete(script: &Path, line: &str, config: &Path) -> String {
    let root = config.parent().expect("config parent");
    let binary_dir = Path::new(env!("CARGO_BIN_EXE_spacedeck"))
        .parent()
        .expect("binary parent");
    let path = match std::env::var_os("PATH") {
        Some(path) => {
            let mut paths = vec![binary_dir.to_owned()];
            paths.extend(std::env::split_paths(&path));
            std::env::join_paths(paths).expect("PATH")
        }
        None => binary_dir.as_os_str().to_owned(),
    };
    let mut child = Command::new("fish")
        .args([
            "--no-config",
            "-c",
            "source \"$SPACEDECK_COMPLETION_SCRIPT\"; complete -C \"$SPACEDECK_COMPLETION_LINE\"",
        ])
        .env("SPACEDECK_COMPLETION_SCRIPT", script)
        .env("SPACEDECK_COMPLETION_LINE", line)
        .env("SPACEDECK_CONFIG", config)
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("TMPDIR", root.join("tmp"))
        .env("PATH", path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run fish completion");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if child.try_wait().expect("poll fish completion").is_some() {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let output = child.wait_with_output().expect("collect timed-out fish");
            panic!("fish completion timed out: {output:?}");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().expect("fish completion output");
    assert!(output.status.success(), "{output:?}");
    assert!(
        output.stderr.is_empty(),
        "fish completion wrote stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("fish completion is utf8")
}

#[test]
fn fish_completion_parses_value_flags_before_host_and_payload() {
    if !fish_available() {
        eprintln!("skipping fish completion regression: fish is unavailable");
        return;
    }

    let root = scratch_root();
    let config = root.join("config.toml");
    std::fs::write(&config, CONFIG).expect("config");
    let script = root.join("spacedeck.fish");
    std::fs::write(&script, generated_script(&config)).expect("fish script");

    let host = complete(&script, "spacedeck run --cwd /tmp @w", &config);
    assert!(host.contains("@work"), "{host}");

    let host_after_values = complete(
        &script,
        "spacedeck run --timeout 30s --env TOKEN --cwd /tmp @w",
        &config,
    );
    assert!(host_after_values.contains("@work"), "{host_after_values}");

    let status_host = complete(&script, "spacedeck status --interval 1s @w", &config);
    assert!(status_host.contains("@work"), "{status_host}");

    let payload = complete(&script, "spacedeck run --cwd /tmp @work s", &config);
    assert!(
        payload.lines().any(|line| line.starts_with("sh\t")),
        "{payload}"
    );

    let payload_after_separator = complete(&script, "spacedeck run --cwd /tmp @work -- s", &config);
    assert!(
        payload_after_separator
            .lines()
            .any(|line| line.starts_with("sh\t")),
        "{payload_after_separator}"
    );

    let payload_after_host_flag = complete(&script, "spacedeck run @work --cwd /tmp s", &config);
    assert!(
        payload_after_host_flag
            .lines()
            .any(|line| line.starts_with("sh\t")),
        "{payload_after_host_flag}"
    );

    let no_set = complete(&script, "spacedeck run --cwd /tmp -- s", &config);
    assert!(!no_set.contains("@work"), "{no_set}");

    let outside_run = complete(&script, "spacedeck completions f", &config);
    assert!(!outside_run.contains("@work"), "{outside_run}");

    std::fs::remove_dir_all(root).expect("scratch cleanup");
}

/// The dynamic values come from the file `--config` names, before or
/// after the subcommand, and from the default one only when the line names
/// none.
#[test]
fn fish_completion_reads_the_configuration_the_line_names() {
    if !fish_available() {
        eprintln!("skipping fish completion regression: fish is unavailable");
        return;
    }

    let root = scratch_root();
    let config = root.join("config.toml");
    std::fs::write(&config, CONFIG).expect("config");
    let other = root.join("other.toml");
    std::fs::write(
        &other,
        "[hosts.edge]\naddr = \"edge\"\n\n[groups]\nelsewhere = [\"edge\"]\n\n\
         [sync.papers]\ndirection = \"push\"\nsources = [\"~/papers\"]\nto = \"@elsewhere:papers\"\n",
    )
    .expect("other config");
    let script = root.join("spacedeck.fish");
    std::fs::write(&script, generated_script(&config)).expect("fish script");
    let other = other.display();

    let before = complete(
        &script,
        &format!("spacedeck --config {other} run @"),
        &config,
    );
    assert!(before.contains("@elsewhere"), "{before}");
    assert!(!before.contains("@work"), "{before}");

    let after = complete(
        &script,
        &format!("spacedeck run --config {other} @"),
        &config,
    );
    assert!(after.contains("@elsewhere"), "{after}");

    let on = complete(
        &script,
        &format!("spacedeck --config={other} status --on @"),
        &config,
    );
    assert!(on.contains("@elsewhere"), "{on}");

    let profiles = complete(
        &script,
        &format!("spacedeck --config {other} sync "),
        &config,
    );
    assert!(profiles.contains("papers"), "{profiles}");

    let default = complete(&script, "spacedeck run @", &config);
    assert!(
        default.contains("@work") && !default.contains("@elsewhere"),
        "{default}"
    );

    std::fs::remove_dir_all(root).expect("scratch cleanup");
}
