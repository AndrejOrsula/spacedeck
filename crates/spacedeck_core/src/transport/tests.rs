use super::{
    Host, LocalProcessContext, LocalTransport, Transport, TransportError, finalize_bounded_bytes,
    read_bounded, read_bounded_streaming, retain_bounded_bytes, utf8_lossy_owned,
};
use crate::render::{Script, WireCommand};
use tokio::io::AsyncWriteExt;

#[test]
fn finished_output_decodes_in_place_and_lossily_only_when_invalid() {
    let valid = "naïve output\n".as_bytes().to_vec();
    let address = valid.as_ptr();
    let text = utf8_lossy_owned(valid);
    assert_eq!(text, "naïve output\n");
    assert_eq!(text.as_ptr(), address, "valid output was copied");
    assert_eq!(utf8_lossy_owned(vec![b'a', 0xff, b'b']), "a\u{fffd}b");
}

fn host(name: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

/// The conformance suite every transport must pass.
///
/// Kept as free functions taking `&dyn Transport` so a future russh-backed
/// implementation inherits it verbatim rather than growing its own.
pub(crate) async fn conformance_a_command_runs_and_reports_its_output(t: &dyn Transport) {
    let wire = WireCommand::default()
        .render_script(&Script::new(["printf", "%s", "hello"]))
        .unwrap();
    let out = t.exec(&host("h"), &wire, None).await.unwrap();
    assert_eq!(out.stdout, "hello");
    assert_eq!(out.exit, Some(0));
}

pub(crate) async fn conformance_a_failing_command_reports_its_code(t: &dyn Transport) {
    let wire = WireCommand::default()
        .render_script(&Script::new(["sh", "-c", "exit 42"]))
        .unwrap();
    let out = t.exec(&host("h"), &wire, None).await.unwrap();
    assert_eq!(out.exit, Some(42));
}

pub(crate) async fn conformance_standard_error_is_kept_separate(t: &dyn Transport) {
    let wire = WireCommand::default()
        .render_script(&Script::new(["sh", "-c", "echo out; echo err >&2"]))
        .unwrap();
    let out = t.exec(&host("h"), &wire, None).await.unwrap();
    assert_eq!(out.stdout.trim(), "out");
    assert_eq!(out.stderr.trim(), "err");
}

pub(crate) async fn conformance_standard_input_reaches_the_command(t: &dyn Transport) {
    let wire = WireCommand::default()
        .render_script(&Script::new(["cat"]))
        .unwrap();
    let out = t.exec(&host("h"), &wire, Some(b"payload")).await.unwrap();
    assert_eq!(out.stdout, "payload");
}

pub(crate) async fn conformance_a_hostile_argument_arrives_intact(t: &dyn Transport) {
    let arg = r"a\\b 'c' $(id) `id` ;|&";
    let wire = WireCommand::default()
        .render_script(&Script::new(["printf", "%s", arg]))
        .unwrap();
    let out = t.exec(&host("h"), &wire, None).await.unwrap();
    assert_eq!(out.stdout, arg);
}

macro_rules! conformance_suite {
    ($name:ident, $make:expr) => {
        mod $name {
            use super::{
                LocalTransport, conformance_a_command_runs_and_reports_its_output,
                conformance_a_failing_command_reports_its_code,
                conformance_a_hostile_argument_arrives_intact,
                conformance_standard_error_is_kept_separate,
                conformance_standard_input_reaches_the_command,
            };

            #[tokio::test]
            async fn a_command_runs_and_reports_its_output() {
                conformance_a_command_runs_and_reports_its_output(&$make).await;
            }
            #[tokio::test]
            async fn a_failing_command_reports_its_code() {
                conformance_a_failing_command_reports_its_code(&$make).await;
            }
            #[tokio::test]
            async fn standard_error_is_kept_separate() {
                conformance_standard_error_is_kept_separate(&$make).await;
            }
            #[tokio::test]
            async fn standard_input_reaches_the_command() {
                conformance_standard_input_reaches_the_command(&$make).await;
            }
            #[tokio::test]
            async fn a_hostile_argument_arrives_intact() {
                conformance_a_hostile_argument_arrives_intact(&$make).await;
            }
        }
    };
}

conformance_suite!(local_transport, LocalTransport::new());

#[test]
fn retained_output_is_a_prefix_for_every_chunk_partition() {
    for text in ["", "abc", "ab€cd", "aé中🦀z"] {
        for cap in 0..=text.len() + 1 {
            let mut expected = text.to_owned();
            let expected_truncation = crate::contract::truncate_utf8(&mut expected, cap);
            for first in 0..=text.len() {
                for second in first..=text.len() {
                    let mut buffer = Vec::new();
                    let mut truncated = false;
                    for chunk in [
                        &text.as_bytes()[..first],
                        &text.as_bytes()[first..second],
                        &text.as_bytes()[second..],
                    ] {
                        truncated |= retain_bounded_bytes(&mut buffer, chunk, cap);
                        assert!(buffer.len() <= cap);
                    }
                    truncated |= finalize_bounded_bytes(&mut buffer);
                    assert_eq!(
                        buffer,
                        expected.as_bytes(),
                        "{text:?}, cap {cap}, cuts {first}/{second}"
                    );
                    assert_eq!(truncated, expected_truncation);
                }
            }
        }
    }
}

#[tokio::test]
async fn bounded_readers_never_refill_a_cut_scalar() {
    for streaming in [false, true] {
        let (mut writer, reader) = tokio::io::duplex(1);
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let write = async move {
            writer.write_all("ab€cd".as_bytes()).await.unwrap();
        };
        let read = async move {
            if streaming {
                read_bounded_streaming(reader, 3, tx, crate::contract::Stream::Stdout).await
            } else {
                drop(tx);
                read_bounded(reader, 3).await
            }
        };
        let ((), output) = tokio::join!(write, read);
        assert_eq!(output.unwrap(), (b"ab".to_vec(), true));
        let mut streamed = String::new();
        while let Some(chunk) = rx.recv().await {
            streamed.push_str(&chunk.text);
        }
        assert_eq!(streamed, if streaming { "ab" } else { "" });
    }
}

fn production_local() -> LocalTransport {
    LocalTransport::new().with_process_context(LocalProcessContext {
        home: std::env::var_os("HOME").unwrap().into(),
        user: "fixture".to_owned(),
        path: std::env::var("PATH").unwrap(),
        lang: "C.UTF-8".to_owned(),
        tmpdir: spacedeck_test_support::scratch_root(),
        term: None,
    })
}

async fn assert_duplex_execution(streaming: bool) {
    // Both output pipes fill before the child reads stdin. A writer that
    // waits for all input before starting its readers deadlocks here.
    let command = r#"exec python3 -c 'import sys; sys.stdout.buffer.write(b"x" * 131072); sys.stdout.buffer.flush(); sys.stderr.buffer.write(b"z" * 131072); sys.stderr.buffer.flush(); data = sys.stdin.buffer.read(); sys.exit(0 if data == b"y" * 131072 else 42)'"#;
    let input = vec![b'y'; 131_072];
    let t = production_local();
    let h = host("h");
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let output = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        if streaming {
            t.exec_streaming_with_limit(&h, command, Some(&input), tx, 8)
                .await
        } else {
            drop(tx);
            t.exec_with_limit(&h, command, Some(&input), 8).await
        }
    })
    .await
    .expect("local stdin and output must progress concurrently")
    .unwrap();
    assert_eq!(output.exit, Some(0));
    assert_eq!(output.stdout, "xxxxxxxx");
    assert_eq!(output.stderr, "zzzzzzzz");
    assert!(output.truncated);
    let mut stdout = String::new();
    let mut stderr = String::new();
    while let Some(chunk) = rx.recv().await {
        match chunk.stream {
            crate::contract::Stream::Stdout => stdout.push_str(&chunk.text),
            crate::contract::Stream::Stderr => stderr.push_str(&chunk.text),
        }
    }
    assert_eq!(
        stdout,
        if streaming {
            output.stdout.as_str()
        } else {
            ""
        }
    );
    assert_eq!(
        stderr,
        if streaming {
            output.stderr.as_str()
        } else {
            ""
        }
    );
}

#[tokio::test]
async fn local_collected_execution_drains_while_writing_stdin() {
    assert_duplex_execution(false).await;
}

#[tokio::test]
async fn local_streaming_execution_drains_while_writing_stdin() {
    assert_duplex_execution(true).await;
}

#[tokio::test]
async fn closed_stream_receivers_do_not_block_duplex_execution() {
    let t = production_local();
    let input = vec![b'x'; 131_072];
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(rx);
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        t.exec_streaming_with_limit(&host("h"), "cat", Some(&input), tx, 8),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(output.stdout, "xxxxxxxx");
    assert_eq!(output.exit, Some(0));
    assert!(output.truncated);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cancelling_local_io_terminates_and_reaps_the_owned_child() {
    let t = production_local();
    let h = host("h");
    let input = vec![b'x'; 131_072];
    let pid = {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let execution = t.exec_streaming_with_limit(
            &h,
            "exec python3 -c 'import os,time; print(os.getpid(), flush=True); time.sleep(30)'",
            Some(&input),
            tx,
            64,
        );
        tokio::pin!(execution);
        let chunk = tokio::select! {
            output = &mut execution => panic!("child exited before cancellation: {output:?}"),
            chunk = rx.recv() => chunk.unwrap(),
            () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("child did not start"),
        };
        chunk.text.trim().parse::<u32>().unwrap()
        // Dropping execution closes its pipes and kills only its direct
        // owned child. Tokio retains reaping responsibility.
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while std::path::Path::new(&format!("/proc/{pid}")).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled transport child must be reaped");
}

/// On the local transport: a command that closes its
/// stdin before the environment payload has been written makes the write
/// fail with `EPIPE`. That must surface as `PostSpawnFailed`, not as a
/// command that ran with a truncated environment and reported success.
#[tokio::test]
async fn a_failed_environment_write_is_a_post_spawn_failure() {
    let t = LocalTransport::new();
    // Larger than any pipe buffer, so the write cannot complete before
    // the reader is gone.
    let payload = vec![b'x'; 8 * 1024 * 1024];
    let err = t
        .exec(&host("h"), "exec 0<&-; exit 0", Some(&payload))
        .await
        .unwrap_err();
    assert!(
        matches!(&err, TransportError::PostSpawnFailed { host, message }
                if host == "h" && message.contains("environment payload")),
        "{err}"
    );
    assert!(!err.is_retryable());
}

#[tokio::test]
async fn an_unreachable_host_is_a_transport_error_not_a_failed_command() {
    let t = LocalTransport::new().with_unreachable("down");
    let err = t.exec(&host("down"), "true", None).await.unwrap_err();
    assert!(matches!(err, TransportError::Unreachable { .. }));
    assert!(err.is_retryable());
}

#[test]
fn an_authentication_failure_is_deliberately_not_retryable() {
    let err = TransportError::AuthFailed {
        host: "h".to_owned(),
        message: "no key".to_owned(),
    };
    assert!(!err.is_retryable());
}

#[test]
fn default_approval_identity_is_the_typed_host_projection() {
    let host = host("h");
    let expected = serde_json::to_value(&host).unwrap();
    assert_eq!(
        LocalTransport::new().approval_identity(&host).unwrap(),
        expected
    );
}
