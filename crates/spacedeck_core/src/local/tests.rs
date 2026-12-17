use super::{
    AtomicBool, Host, HostTransport, LocalProcessContext, LocalTransport, OnceLock, SshTransport,
};
use crate::ssh::SshConfigFile;
use crate::transport::Transport;
use std::path::PathBuf;
use std::process::Command;

fn host(path: Option<&str>) -> Host {
    Host {
        name: "local".to_owned(),
        addr: "local".to_owned(),
        local: true,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: path.map(str::to_owned),
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn context(path: &str, term: Option<&str>) -> LocalProcessContext {
    LocalProcessContext {
        home: PathBuf::from("/tmp"),
        user: "spacedeck-test".to_owned(),
        path: path.to_owned(),
        lang: "C".to_owned(),
        tmpdir: PathBuf::from("/tmp"),
        term: term.map(str::to_owned),
    }
}

fn router(context: LocalProcessContext) -> HostTransport {
    let local = OnceLock::new();
    local
        .set(Ok(LocalTransport::new().with_process_context(context)))
        .expect("test local context");
    HostTransport {
        ssh: SshTransport::new(SshConfigFile::default(), "fixture-user".to_owned()),
        local,
        shutting_down: AtomicBool::new(false),
    }
}

#[test]
fn approval_identity_binds_an_explicit_effective_path() {
    let mut host = host(None);
    let transport = router(context("/baseline/bin", None));
    let baseline = transport
        .approval_identity(&host)
        .expect("baseline identity");
    host.path = Some("/configured/bin".to_owned());
    let configured = transport
        .approval_identity(&host)
        .expect("configured identity");

    assert_eq!(baseline["path"], "/baseline/bin");
    assert_eq!(configured["path"], "/configured/bin");
    assert_ne!(baseline, configured);
}

#[test]
fn approval_identity_binds_cached_baseline_path_without_environment_races() {
    let host = host(None);
    let first = router(context("/baseline/one", None))
        .approval_identity(&host)
        .expect("first identity");
    let second = router(context("/baseline/two", None))
        .approval_identity(&host)
        .expect("second identity");

    assert_eq!(first["path"], "/baseline/one");
    assert_eq!(second["path"], "/baseline/two");
    assert_ne!(first, second);
}

#[test]
fn foreground_keeps_validated_term_and_excludes_other_environment() {
    let transport = router(context("/baseline/bin", Some("xterm-256color")));
    let mut command = Command::new("/bin/sh");
    command
        .args([
            "-c",
            "printf '%s\\n' \"${TERM-unset}\"; env | grep '^SPACEDECK_SECRET=' || :",
        ])
        .env("SPACEDECK_SECRET", "must-not-cross");
    transport
        .configure_local_command(&host(None), &mut command)
        .expect("foreground context");
    let output = command.output().expect("foreground child");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"xterm-256color\n");
}

#[tokio::test]
#[cfg_attr(not(target_os = "linux"), ignore = "the macOS sh sets TERM")]
async fn async_children_do_not_receive_term() {
    let transport = router(context("/baseline/bin", Some("xterm-256color")));
    let output = transport
        .exec(&host(None), "printf '%s' \"${TERM-unset}\"", None)
        .await
        .expect("async child");
    assert_eq!(output.stdout, "unset");
}

#[test]
fn term_validation_rejects_unbounded_and_shell_shaped_values() {
    assert_eq!(
        super::validate_term("screen-256color".to_owned()).as_deref(),
        Some("screen-256color")
    );
    assert!(super::validate_term("screen value".to_owned()).is_none());
    assert!(super::validate_term("xterm\nTERM=secret".to_owned()).is_none());
    assert!(super::validate_term("x".repeat(65)).is_none());
}
