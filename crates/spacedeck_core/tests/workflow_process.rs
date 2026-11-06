//! Real local target-helper integration, using only private temporary state.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::os::unix::fs::DirBuilderExt as _;
use std::path::PathBuf;
use std::process::Command;

use spacedeck_core::inventory::Host;
use spacedeck_core::render::{WireCommand, sh_quote};
use spacedeck_core::transport::{LocalTransport, Transport as _};
use spacedeck_core::workflow::{self, Acquire};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        // Tests run on parallel threads, and two can read the same clock
        // value: the counter keeps their roots apart.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let sequence = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-rust-{}-{nonce}-{sequence}",
            std::process::id()
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        Self(path)
    }

    fn host(&self) -> Host {
        Host {
            name: "workflow-fixture".into(),
            addr: "local-fixture.invalid".into(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            strict_runner: false,
            path: None,
            state_root: Some(self.0.join("state").to_string_lossy().into_owned()),
            mac: None,
            reserve: None,
            window: None,
            identity: None,
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        // Removing only this test's authority makes an unexpectedly surviving
        // controller refuse further renewal and stop its own mutation group.
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn actual_helper_roundtrip_preserves_binary_stdin_and_stage_attribution() {
    let scratch = Scratch::new();
    let host = scratch.host();
    let transport = LocalTransport::default();
    let absent = workflow::query(&transport, &host).await.unwrap();
    assert!(absent.lease.is_none());
    assert!(
        !scratch.0.join("state").exists(),
        "query created target state"
    );
    let request = Acquire {
        machine_id: absent.machine_id,
        boot_id: absent.boot_id,
        owner: "rust-fixture".into(),
        operation_id: "operation-one".into(),
        attempt_id: "attempt-one".into(),
        source_digest: "1".repeat(64),
        parameters_digest: "2".repeat(64),
        token_digest: "3".repeat(64),
        ttl_seconds: 300,
    };
    let acquired = workflow::acquire(&transport, &host, &request)
        .await
        .unwrap();
    let context = acquired.lease.unwrap().context;
    workflow::renew(&transport, &host, &context, 300)
        .await
        .unwrap();
    let argv = workflow::guarded_argv(
        &context,
        "binary-input",
        &[
            "python3".into(),
            "-c".into(),
            "import sys; print(sys.stdin.buffer.read().hex())".into(),
        ],
    )
    .unwrap();
    let script = format!(
        "exec {}",
        argv.iter()
            .map(|arg| sh_quote(arg))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let command = WireCommand::default().render(&script);
    assert!(command.len() <= spacedeck_core::render::WIRE_ARG_CEILING);
    let output = transport
        .exec(&host, &command, Some(b"a\0b\n"))
        .await
        .unwrap();
    assert_eq!(output.exit, Some(0), "{}", output.stderr);
    assert_eq!(output.stdout.trim(), "6100620a");
    let observed = workflow::query(&transport, &host).await.unwrap();
    let stage = &observed.lease.as_ref().unwrap().stages[0];
    assert_eq!(stage.stage_id, "binary-input");
    assert_eq!(stage.state, "completed");
    assert_eq!(stage.exit, Some(0));
    let released = workflow::release(&transport, &host, &context)
        .await
        .unwrap();
    assert_eq!(released.lease.unwrap().state, "released");
}

#[test]
fn target_authority_process_regressions() {
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("workflow_target.py");
    let output = Command::new("python3")
        .arg(script)
        .output()
        .expect("workflow process gates require Linux Python 3.9+");
    assert!(
        output.status.success(),
        "target workflow regressions failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn directory_copy_creates_parents_only_under_current_authority() {
    let scratch = Scratch::new();
    let host = scratch.host();
    let transport = LocalTransport::default();
    let absent = workflow::query(&transport, &host).await.unwrap();
    let acquired = workflow::acquire(
        &transport,
        &host,
        &Acquire {
            machine_id: absent.machine_id,
            boot_id: absent.boot_id,
            owner: "directory-fixture".into(),
            operation_id: "directory-operation".into(),
            attempt_id: "directory-attempt".into(),
            source_digest: "1".repeat(64),
            parameters_digest: "2".repeat(64),
            token_digest: "4".repeat(64),
            ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    let context = acquired.lease.unwrap().context;
    let bin = scratch.0.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let rsync = bin.join("rsync");
    install_executable(
        &rsync,
        "#!/usr/bin/env python3\nimport pathlib,sys\ndestination=pathlib.Path(sys.argv[1])\nassert destination.parent.is_dir()\nassert not destination.exists()\ndestination.mkdir()\nassert sys.argv[2:] == [\"space ' argument\"]\nprint(sys.stdin.buffer.read().hex())\n",
    );
    let home = scratch.0.join("home");
    let quoted = scratch.0.join("missing parent\n/literal '$()' directory");
    for (stage, destination, expected) in [
        (
            "quoted-directory",
            quoted.to_string_lossy().into_owned(),
            quoted,
        ),
        (
            "home-directory",
            "~/nested/copy".into(),
            home.join("nested/copy"),
        ),
    ] {
        assert!(!expected.exists());
        let path = workflow::rsync_path_for_directory(&context, stage, &destination).unwrap();
        let command = format!(
            "HOME={} PATH={}:\"$PATH\" {path} {} {}",
            sh_quote(&home.to_string_lossy()),
            sh_quote(&bin.to_string_lossy()),
            sh_quote(&expected.to_string_lossy()),
            sh_quote("space ' argument")
        );
        let output = transport
            .exec(&host, &command, Some(b"a\0b\n"))
            .await
            .unwrap();
        assert_eq!(output.exit, Some(0), "{}", output.stderr);
        assert_eq!(output.stdout.trim(), "6100620a");
        assert!(expected.is_dir());
    }
    workflow::release(&transport, &host, &context)
        .await
        .unwrap();
    let rejected = scratch.0.join("must-not-create/nested");
    let path = workflow::rsync_path_for_directory(
        &context,
        "stale-directory",
        &rejected.to_string_lossy(),
    )
    .unwrap();
    let output = transport.exec(&host, &path, None).await.unwrap();
    assert_ne!(output.exit, Some(0));
    assert!(!rejected.parent().unwrap().exists());
    for destination in ["", "~another-user/tree", "contains\0nul"] {
        assert!(workflow::rsync_path_for_directory(&context, "invalid", destination).is_err());
    }
}

#[tokio::test]
async fn guarded_local_directory_copy_creates_nested_tree_and_stale_copy_does_not() {
    let scratch = Scratch::new();
    let host = scratch.host();
    let transport = LocalTransport::default();
    let absent = workflow::query(&transport, &host).await.unwrap();
    let acquired = workflow::acquire(
        &transport,
        &host,
        &Acquire {
            machine_id: absent.machine_id,
            boot_id: absent.boot_id,
            owner: "local-copy-fixture".into(),
            operation_id: "local-copy-operation".into(),
            attempt_id: "local-copy-attempt".into(),
            source_digest: "1".repeat(64),
            parameters_digest: "2".repeat(64),
            token_digest: "5".repeat(64),
            ttl_seconds: 300,
        },
    )
    .await
    .unwrap();
    let context = acquired.lease.unwrap().context;
    let bin = scratch.0.join("bin");
    std::fs::create_dir(&bin).unwrap();
    let rsync = bin.join("rsync");
    install_executable(
        &rsync,
        "#!/usr/bin/env python3\nimport pathlib,sys\ndestination=pathlib.Path(sys.argv[-1])\nassert destination.parent.is_dir()\ndestination.mkdir()\n(destination / 'payload.txt').write_text('nested-copy\\n')\n",
    );

    let destination = scratch.0.join("nested/target/tree");
    let argv = workflow::guarded_argv_for_directory(
        &context,
        "local-copy",
        &destination.to_string_lossy(),
        &[
            "rsync".to_owned(),
            "-a".to_owned(),
            scratch.0.join("source").to_string_lossy().into_owned(),
            destination.to_string_lossy().into_owned(),
        ],
    )
    .unwrap();
    let command = format!(
        "PATH={}:\"$PATH\" {}",
        sh_quote(&bin.to_string_lossy()),
        argv.iter()
            .map(|arg| sh_quote(arg))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let output = transport.exec(&host, &command, None).await.unwrap();
    assert_eq!(output.exit, Some(0), "{}", output.stderr);
    assert_eq!(
        std::fs::read_to_string(destination.join("payload.txt")).unwrap(),
        "nested-copy\n"
    );

    workflow::release(&transport, &host, &context)
        .await
        .unwrap();
    let stale = scratch.0.join("stale/nested/target");
    let argv = workflow::guarded_argv_for_directory(
        &context,
        "stale-copy",
        &stale.to_string_lossy(),
        &[
            "rsync".to_owned(),
            "-a".to_owned(),
            scratch.0.join("source").to_string_lossy().into_owned(),
            stale.to_string_lossy().into_owned(),
        ],
    )
    .unwrap();
    let command = format!(
        "PATH={}:\"$PATH\" {}",
        sh_quote(&bin.to_string_lossy()),
        argv.iter()
            .map(|arg| sh_quote(arg))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let output = transport.exec(&host, &command, None).await.unwrap();
    assert_ne!(output.exit, Some(0), "stale workflow copy ran");
    assert!(!stale.parent().unwrap().exists());
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}
