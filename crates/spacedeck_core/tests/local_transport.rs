//! Production local-router checks with private process roots.

#![cfg(all(unix, feature = "system"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::PathBuf;
use std::time::Duration;

use spacedeck_core::inventory::{Host, Inventory};
use spacedeck_core::local::HostTransport;
use spacedeck_core::ssh::{SshConfigFile, SshTransport};
use spacedeck_core::transport::Transport;

fn local_host() -> Host {
    Inventory::from_toml(
        "[hosts.local]
local = true
",
    )
    .expect("local inventory")
    .1
    .hosts()
    .first()
    .cloned()
    .expect("local host")
}

fn transport() -> HostTransport {
    HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    ))
}

fn private_tmpdir() -> PathBuf {
    let path = std::env::var_os("TMPDIR").map_or_else(std::env::temp_dir, PathBuf::from);
    std::fs::create_dir_all(&path).expect("private TMPDIR");
    path
}

fn expected_term() -> Option<String> {
    let term = std::env::var("TERM").ok()?;
    if term.is_empty() || term.len() > 64 {
        return None;
    }
    term.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'+'))
        .then_some(term)
}

#[tokio::test]
async fn local_process_uses_home_and_clears_inherited_secrets() {
    let host = local_host();
    let expected_home = std::env::var("HOME").expect("isolated HOME");
    let expected_user = std::env::var("USER").expect("isolated USER");
    let expected_path = std::env::var("PATH").expect("isolated PATH");
    let expected_lang = std::env::var("LANG").expect("isolated LANG");
    let expected_tmpdir = std::env::var("TMPDIR").expect("isolated TMPDIR");
    let out = transport()
        .exec(
            &host,
            "printf '%s\\n' \"$HOME\" \"$PWD\" \"$USER\" \"$PATH\" \"$LANG\" \"$TMPDIR\"; /usr/bin/env | /bin/grep -E '^(SPACEDECK_|SSH_AUTH_SOCK=|XDG_CONFIG_HOME=|TERM=)' || :",
            None,
        )
        .await
        .expect("local process");
    let mut lines = out.stdout.lines();
    assert_eq!(lines.next(), Some(expected_home.as_str()));
    assert_eq!(lines.next(), Some(expected_home.as_str()));
    assert_eq!(lines.next(), Some(expected_user.as_str()));
    assert_eq!(lines.next(), Some(expected_path.as_str()));
    assert_eq!(lines.next(), Some(expected_lang.as_str()));
    assert_eq!(lines.next(), Some(expected_tmpdir.as_str()));
    assert_eq!(lines.next(), None, "ambient secret reached local child");
}

#[tokio::test]
async fn production_async_children_apply_the_configured_host_path() {
    let mut host = local_host();
    host.path = Some("/private/payload/bin".to_owned());
    let out = transport()
        .exec(&host, "printf '%s' \"$PATH\"", None)
        .await
        .expect("local process");
    assert_eq!(out.stdout, "/private/payload/bin");
}

#[tokio::test]
async fn local_process_preserves_stdin_streaming_and_output_limits() {
    let host = local_host();
    let transport = transport();
    let payload = b"managed value\n";
    let stdin = transport
        .exec(&host, "cat", Some(payload))
        .await
        .expect("managed stdin")
        .stdout;
    assert_eq!(stdin, "managed value\n");

    let limited = transport
        .exec_with_limit(&host, "printf '%064d' 0", None, 11)
        .await
        .expect("bounded output");
    assert_eq!(limited.stdout.len(), 11);
    assert!(limited.truncated);

    let (sender, mut receiver) = tokio::sync::mpsc::channel(4);
    let streamed = transport
        .exec_streaming_with_limit(&host, "printf streamed", None, sender, 64)
        .await
        .expect("streamed output");
    let mut chunks = String::new();
    while let Some(chunk) = receiver.recv().await {
        chunks.push_str(&chunk.text);
    }
    assert_eq!(chunks, "streamed");
    assert_eq!(streamed.stdout, "streamed");
}

#[tokio::test]
async fn production_streaming_forwards_before_exit_and_drains_after_consumer_drop() {
    let host = local_host();
    let transport = transport();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let future = transport.exec_streaming(
        &host,
        "printf first; sleep 0.5; printf second",
        None,
        sender,
    );
    tokio::pin!(future);
    let first = tokio::time::timeout(Duration::from_millis(300), async {
        tokio::select! {
            result = &mut future => {
                Err(format!("stream finished before first chunk: {result:?}"))
            }
            chunk = receiver.recv() => {
                chunk
                    .map(|chunk| chunk.text)
                    .ok_or_else(|| "stream sender closed before first chunk".to_owned())
            }
        }
    })
    .await
    .expect("first chunk before child exit")
    .expect("first chunk");
    assert_eq!(first, "first");

    drop(receiver);
    let outcome = tokio::time::timeout(Duration::from_secs(2), future)
        .await
        .expect("stream drains after receiver drop")
        .expect("local streaming");
    assert_eq!(outcome.stdout, "firstsecond");
}

#[tokio::test]
async fn production_streaming_preserves_split_utf8_and_cap_boundaries() {
    let host = local_host();
    let transport = transport();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    let outcome = transport
        .exec_streaming_with_limit(
            &host,
            "printf x; printf '\\342'; /bin/sleep 0.1; printf '\\202\\254'",
            None,
            sender,
            64,
        )
        .await
        .expect("split UTF-8 local stream");
    let mut chunks = String::new();
    while let Some(chunk) = receiver.recv().await {
        chunks.push_str(&chunk.text);
    }
    assert_eq!(outcome.stdout, "x€");
    assert_eq!(chunks, outcome.stdout);

    let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
    let outcome = transport
        .exec_streaming_with_limit(&host, "printf '\\342\\202\\254'", None, sender, 2)
        .await
        .expect("capped UTF-8 local stream");
    let mut chunks = String::new();
    while let Some(chunk) = receiver.recv().await {
        chunks.push_str(&chunk.text);
    }
    assert!(outcome.truncated);
    assert_eq!(outcome.stdout, "");
    assert_eq!(chunks, outcome.stdout);
}

#[test]
fn foreground_local_command_uses_the_sanitized_context_and_host_path() {
    let mut host = local_host();
    host.path = Some("/private/payload/bin".to_owned());
    let expected_home = std::env::var("HOME").expect("isolated HOME");
    let expected_user = std::env::var("USER").expect("isolated USER");
    let expected_tmpdir = std::env::var("TMPDIR").expect("isolated TMPDIR");
    let argv = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "printf '%s\\n' \"$HOME\" \"$PWD\" \"$USER\" \"$PATH\" \"$TMPDIR\"; /usr/bin/env | /bin/grep -E '^(SPACEDECK_|SSH_AUTH_SOCK=|XDG_CONFIG_HOME=|TERM=)' || :".to_owned(),
    ];
    let output = transport()
        .local_command(&host, &argv)
        .expect("local command")
        .output()
        .expect("foreground local command");
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).expect("command output");
    let mut lines = stdout.lines();
    assert_eq!(lines.next(), Some(expected_home.as_str()));
    assert_eq!(lines.next(), Some(expected_home.as_str()));
    assert_eq!(lines.next(), Some(expected_user.as_str()));
    assert_eq!(lines.next(), Some("/private/payload/bin"));
    assert_eq!(lines.next(), Some(expected_tmpdir.as_str()));
    let remainder: Vec<_> = lines.collect();
    match expected_term() {
        Some(term) => assert_eq!(remainder, vec![format!("TERM={term}")]),
        None => assert!(remainder.is_empty(), "ambient variable reached local child"),
    }
}

#[test]
fn foreground_local_command_resolves_the_configured_host_path() {
    let mut host = local_host();
    let bin_dir = private_tmpdir().join(format!("spacedeck-local-bin-{}", std::process::id()));
    std::fs::create_dir_all(&bin_dir).expect("private local bin");
    let executable = bin_dir.join("spacedeck-local-path-tool");
    // Reuse an installed executable rather than executing a newly written
    // script, which can transiently return ETXTBSY during parallel tests.
    std::os::unix::fs::symlink("/bin/sh", &executable).expect("private path tool");
    host.path = Some(bin_dir.to_string_lossy().into_owned());
    let argv = vec![
        "spacedeck-local-path-tool".to_owned(),
        "-c".to_owned(),
        "printf resolved".to_owned(),
    ];
    let output = transport()
        .local_command(&host, &argv)
        .expect("local command")
        .output()
        .expect("foreground local command");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"resolved");
    std::fs::remove_dir_all(bin_dir).expect("private local bin cleanup");
}

#[tokio::test]
async fn local_tmpdir_is_caller_owned_after_transport_drop_and_detach() {
    let host = local_host();
    let tmpdir = private_tmpdir();
    let marker = format!(
        "spacedeck-local-detached-{}-{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("test")
    );
    let marker = marker.replace(|character: char| !character.is_ascii_alphanumeric(), "-");
    let marker_path = tmpdir.join(&marker);
    let _ = std::fs::remove_file(&marker_path);
    let command = format!("(/bin/sleep 0.3; printf done >\"$TMPDIR/{marker}\") >/dev/null 2>&1 &");

    let transport = transport();
    transport
        .exec(&host, &command, None)
        .await
        .expect("detached local process");
    assert!(
        !marker_path.exists(),
        "detached child completed before transport drop"
    );
    drop(transport);

    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(tmpdir.is_dir(), "production TMPDIR was removed");
    assert_eq!(
        std::fs::read_to_string(&marker_path).expect("detached marker"),
        "done"
    );
    let _ = std::fs::remove_file(marker_path);
}

#[test]
fn local_approval_identity_is_backend_typed_and_nonprobing() {
    let host = local_host();
    let transport = transport();
    let identity = transport
        .approval_identity(&host)
        .expect("local approval identity");
    assert_eq!(identity["backend"], "local");
    assert!(identity["uid"].is_u64());
    assert!(identity["hostname"].is_string());
    assert_eq!(
        identity["home"],
        std::env::var("HOME").expect("isolated HOME")
    );
    assert_eq!(
        identity["path"],
        std::env::var("PATH").expect("isolated PATH")
    );
    assert_eq!(
        identity["lang"],
        std::env::var("LANG").expect("isolated LANG")
    );
    assert_eq!(
        identity["tmpdir"],
        std::env::var("TMPDIR").expect("isolated TMPDIR")
    );
}

#[test]
fn local_approval_identity_binds_the_effective_host_path() {
    let mut host = local_host();
    let transport = transport();
    let baseline = transport
        .approval_identity(&host)
        .expect("baseline local approval identity");
    host.path = Some("/private/payload/bin".to_owned());
    let configured = transport
        .approval_identity(&host)
        .expect("configured local approval identity");

    assert_ne!(baseline["path"], configured["path"]);
    assert_eq!(configured["path"], "/private/payload/bin");
    assert_eq!(baseline["home"], configured["home"]);
    assert_eq!(baseline["tmpdir"], configured["tmpdir"]);
}
