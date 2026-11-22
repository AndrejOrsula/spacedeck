//! Log read and log-follow tests.

use base64::Engine as _;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus, StateRoot};
use crate::jobs::{
    JobClient, JobClientError, LOG_FOLLOW_CHUNK_BYTES, LogFollowEnd, LogFollowReport,
};
use crate::transport::{Transport, TransportError};
use tokio::sync::mpsc;

use crate::transport::Chunk;

use crate::contract::{ErrorCode, Stream};
use crate::jobs::logs;
use crate::jobs::logs::LogFollowDecoder;
#[cfg(unix)]
use crate::render;
#[cfg(unix)]
use crate::test_exec;
use crate::transport::{BoxFuture, ExecOutcome};
use base64::engine::general_purpose;
#[cfg(unix)]
use std::env;
#[cfg(unix)]
use std::io::BufReader;
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, atomic};
use std::{fs, future, process, str};
use tokio::sync::Notify;

struct FollowTransport {
    chunks: Vec<Chunk>,
    outcome: Result<ExecOutcome, TransportError>,
}

impl Transport for FollowTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let probe = super::follow_probe();
        Box::pin(async move { Ok(probe) })
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        sender: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let chunks = self.chunks.clone();
        let outcome = self.outcome.clone();
        Box::pin(async move {
            for chunk in chunks {
                if sender.send(chunk).await.is_err() {
                    break;
                }
            }
            outcome
        })
    }
}

struct CountingFollowTransport {
    calls: AtomicUsize,
}

impl Transport for CountingFollowTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        Box::pin(async move { Ok(super::follow_probe()) })
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        _sender: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        Box::pin(async move { Ok(super::follow_probe()) })
    }
}

#[tokio::test]
async fn zero_byte_log_follow_is_rejected_before_transport() {
    let transport = CountingFollowTransport {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let (sender, _receiver) = mpsc::channel(1);
    let result = client
        .log_follow(
            &super::follow_host(),
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            false,
            0,
            0,
            sender,
        )
        .await;

    let error = result.expect_err("zero-byte streaming limit was accepted");
    assert!(matches!(error, JobClientError::LogFollowZeroBytes));
    assert_eq!(ErrorCode::from(&error), ErrorCode::InvalidArguments);
    assert_eq!(transport.calls.load(atomic::Ordering::SeqCst), 0);
}

#[test]
fn finite_log_bounds_keep_zero_and_oversized_read_behavior() {
    assert_eq!(logs::check_log_bound(0), Ok(()));
    assert_eq!(
        logs::check_log_bound(LOG_FOLLOW_CHUNK_BYTES + 1),
        Err(JobClientError::LogReadTooLarge {
            requested: LOG_FOLLOW_CHUNK_BYTES + 1,
            ceiling: LOG_FOLLOW_CHUNK_BYTES,
        })
    );
}

#[tokio::test]
async fn log_follow_decodes_split_frames_and_returns_terminal_summary() {
    let encoded = general_purpose::STANDARD.encode("hello");
    let frame = format!("slice\t3\t5\t0\texited:0\t{encoded}\n");
    let transport = FollowTransport {
        chunks: vec![
            Chunk {
                stream: Stream::Stdout,
                text: frame[..11].to_owned(),
            },
            Chunk {
                stream: Stream::Stdout,
                text: frame[11..].to_owned(),
            },
        ],
        outcome: Ok(ExecOutcome {
            exit: Some(0),
            stdout: String::new(),
            stderr: String::new(),
            truncated: false,
        }),
    };
    let client = JobClient::new(&transport);
    let (sender, mut receiver) = mpsc::channel(2);
    let report = client
        .log_follow(
            &super::follow_host(),
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            false,
            0,
            LOG_FOLLOW_CHUNK_BYTES,
            sender,
        )
        .await
        .unwrap();
    let record = receiver.recv().await.unwrap();
    assert_eq!(record.slice.data, b"hello");
    assert_eq!(record.slice.next_offset, 5);
    assert_eq!(record.slice.generation, 3);
    assert_eq!(record.status, JobStatus::Exited(0));
    assert_eq!(
        report,
        LogFollowReport {
            end: LogFollowEnd::Terminal(JobStatus::Exited(0)),
            next_offset: 5,
            generation: 3,
        }
    );
}

struct LongLivedFollowTransport {
    release: Arc<Notify>,
}

impl Transport for LongLivedFollowTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move { Ok(super::follow_probe()) })
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        sender: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            let encoded = general_purpose::STANDARD.encode("hello");
            sender
                .send(Chunk {
                    stream: Stream::Stdout,
                    text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
                })
                .await
                .unwrap();
            release.notified().await;
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn log_follow_delivers_records_before_the_long_lived_channel_ends() {
    let release = Arc::new(Notify::new());
    let transport = LongLivedFollowTransport {
        release: Arc::clone(&release),
    };
    let client = JobClient::new(&transport);
    let (sender, mut receiver) = mpsc::channel(1);
    let host = super::follow_host();
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let mut follow =
        Box::pin(client.log_follow(&host, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES, sender));

    let record = tokio::select! {
        result = &mut follow => panic!("follow ended before its channel was released: {result:?}"),
        record = receiver.recv() => record.expect("long-lived follow record"),
    };
    assert_eq!(record.slice.text(), "hello");

    release.notify_waiters();
    let report = follow.await.unwrap();
    assert!(matches!(report.end, LogFollowEnd::Disconnected { .. }));
}

#[tokio::test]
async fn log_follow_reports_disconnect_with_resume_cursor() {
    let encoded = general_purpose::STANDARD.encode("hello");
    let transport = FollowTransport {
        chunks: vec![Chunk {
            stream: Stream::Stdout,
            text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
        }],
        outcome: Ok(ExecOutcome {
            exit: None,
            stdout: String::new(),
            stderr: String::new(),
            truncated: false,
        }),
    };
    let client = JobClient::new(&transport);
    let (sender, mut receiver) = mpsc::channel(2);
    let report = client
        .log_follow(
            &super::follow_host(),
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            false,
            0,
            LOG_FOLLOW_CHUNK_BYTES,
            sender,
        )
        .await
        .unwrap();
    assert_eq!(receiver.recv().await.unwrap().slice.next_offset, 5);
    assert!(matches!(
        report.end,
        LogFollowEnd::Disconnected { ref reason }
            if reason.contains("without an exit status")
    ));
    assert_eq!(report.next_offset, 5);
    assert_eq!(report.generation, 3);
}

#[tokio::test]
async fn log_follow_rejects_a_truncated_final_frame() {
    let encoded = general_purpose::STANDARD.encode("hello");
    let transport = FollowTransport {
        chunks: vec![Chunk {
            stream: Stream::Stdout,
            text: format!("slice\t3\t5\t0\trunning\t{encoded}"),
        }],
        outcome: Ok(ExecOutcome {
            exit: Some(0),
            stdout: String::new(),
            stderr: String::new(),
            truncated: false,
        }),
    };
    let client = JobClient::new(&transport);
    let (sender, mut receiver) = mpsc::channel(2);
    let error = client
        .log_follow(
            &super::follow_host(),
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            false,
            0,
            LOG_FOLLOW_CHUNK_BYTES,
            sender,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("middle of a frame"));
    assert!(receiver.try_recv().is_err());
}

struct ResumeTransport {
    exec_calls: AtomicUsize,
}

impl Transport for ResumeTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.exec_calls.fetch_add(1, atomic::Ordering::Relaxed);
        Box::pin(async move {
            if call == 0 {
                return Ok(super::follow_probe());
            }
            let encoded = general_purpose::STANDARD.encode(" world");
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!("generation=3\nsize=11\ndata={encoded}\n"),
                stderr: String::new(),
                truncated: false,
            })
        })
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        sender: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let encoded = general_purpose::STANDARD.encode("hello");
            let _ = sender
                .send(Chunk {
                    stream: Stream::Stdout,
                    text: format!("slice\t3\t11\t0\trunning\t{encoded}\n"),
                })
                .await;
            Ok(ExecOutcome {
                exit: None,
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn log_follow_disconnect_resumes_with_the_reported_offset() {
    let transport = ResumeTransport {
        exec_calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let (sender, mut receiver) = mpsc::channel(2);
    let report = client
        .log_follow(
            &super::follow_host(),
            &id,
            false,
            0,
            LOG_FOLLOW_CHUNK_BYTES,
            sender,
        )
        .await
        .unwrap();
    assert_eq!(receiver.recv().await.unwrap().slice.text(), "hello");
    assert_eq!(report.next_offset, 5);

    let resumed = client
        .log(
            &super::follow_host(),
            &id,
            false,
            report.next_offset,
            LOG_FOLLOW_CHUNK_BYTES,
        )
        .await
        .unwrap();
    assert_eq!(resumed.data, b" world");
    assert_eq!(resumed.next_offset, 11);
    assert_eq!(
        transport.exec_calls.load(atomic::Ordering::Relaxed),
        2,
        "the cached probe plus one bounded fallback read"
    );
}

struct DropAwareFollowTransport {
    dropped: Arc<AtomicBool>,
}

impl Transport for DropAwareFollowTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move { Ok(super::follow_probe()) })
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        sender: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        struct DropMarker(Arc<AtomicBool>);
        impl Drop for DropMarker {
            fn drop(&mut self) {
                self.0.store(true, atomic::Ordering::Relaxed);
            }
        }

        let dropped = Arc::clone(&self.dropped);
        Box::pin(async move {
            let _marker = DropMarker(dropped);
            let encoded = general_purpose::STANDARD.encode("hello");
            let _ = sender
                .send(Chunk {
                    stream: Stream::Stdout,
                    text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
                })
                .await;
            future::pending::<Result<ExecOutcome, TransportError>>().await
        })
    }
}

#[tokio::test]
async fn log_follow_drops_the_transport_when_the_consumer_closes() {
    let dropped = Arc::new(AtomicBool::new(false));
    let transport = DropAwareFollowTransport {
        dropped: Arc::clone(&dropped),
    };
    let client = JobClient::new(&transport);
    let (sender, receiver) = mpsc::channel(1);
    drop(receiver);
    let report = client
        .log_follow(
            &super::follow_host(),
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            false,
            0,
            LOG_FOLLOW_CHUNK_BYTES,
            sender,
        )
        .await
        .unwrap();
    assert!(matches!(report.end, LogFollowEnd::ConsumerClosed));
    assert!(dropped.load(atomic::Ordering::Relaxed));
}

#[test]
fn log_follow_accepts_an_initial_offset_clamped_to_file_end() {
    let mut decoder = LogFollowDecoder::new(99, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
    let record = decoder
        .parse_frame("slice\t7\t10\t10\texited:0\t")
        .unwrap()
        .unwrap();
    assert!(record.slice.data.is_empty());
    assert_eq!(record.slice.next_offset, 10);
    assert_eq!(decoder.next_offset(), 10);
}

#[test]
fn log_follow_rejects_a_slice_that_runs_past_the_reported_size() {
    let encoded = general_purpose::STANDARD.encode("hello");
    let mut decoder = LogFollowDecoder::new(0, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
    let error = decoder
        .parse_frame(&format!("slice\t7\t4\t0\texited:0\t{encoded}"))
        .unwrap_err();
    assert!(error.to_string().contains("past the reported log size"));
}

#[test]
fn log_follow_resets_the_cursor_when_the_log_generation_changes() {
    let old = general_purpose::STANDARD.encode("old");
    let new = general_purpose::STANDARD.encode("new");
    let mut decoder = LogFollowDecoder::new(0, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());

    let first = decoder
        .parse_frame(&format!("slice\t1\t3\t0\trunning\t{old}"))
        .unwrap()
        .unwrap();
    assert_eq!(first.slice.data, b"old");
    assert_eq!(first.slice.next_offset, 3);

    let rotated = decoder
        .parse_frame(&format!("slice\t2\t3\t0\trunning\t{new}"))
        .unwrap()
        .unwrap();
    assert_eq!(rotated.slice.data, b"new");
    assert_eq!(rotated.slice.next_offset, 3);
    assert_eq!(rotated.slice.generation, 2);
    assert_eq!(decoder.next_offset(), 3);
}

#[test]
fn log_follow_script_keeps_cursor_and_protocol_bounded() {
    let root = StateRoot::under("/state", "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let script = logs::log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
    assert!(script.contains("while :; do"), "{script}");
    assert!(script.contains("tail -c +$((SD_O + 1))"), "{script}");
    assert!(script.contains("head -c \"$SD_R\""), "{script}");
    assert!(
        script.contains("slice\\t%s\\t%s\\t%s\\t%s\\t%s"),
        "{script}"
    );
    assert!(script.contains("LC_ALL=C sort"), "{script}");
    assert!(script.contains("trap 'rm -f"), "{script}");
}

/// A job that appends between the follow script's size sample and its
/// read must not put bytes past the frame's size into it, which the
/// decoder refuses, ending the follow.
#[cfg(unix)]
#[test]
fn log_follow_frames_stop_at_the_size_they_report() {
    use std::process::Command;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-follow-grows-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let directory = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("stdout.log"), b"hello").unwrap();
    fs::write(directory.join("log_generation"), b"3\n").unwrap();
    fs::write(directory.join("status"), b"exited:0\n").unwrap();
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

    let script = logs::log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let output = Command::new("sh")
        .arg("-c")
        .arg(&script)
        .env("PATH", path)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&base);

    assert!(output.status.success(), "{output:?}");
    let stdout = str::from_utf8(&output.stdout).unwrap();
    assert_eq!(
        stdout.lines().next(),
        Some("slice\t3\t5\t0\texited:0\taGVsbG8="),
        "{stdout}"
    );
}

/// The watcher bumps the generation, then trims. A frame read across the
/// trim must not reach the client: it would label bytes from either side
/// with one generation, and the cursor would resume inside the new file.
#[cfg(unix)]
#[test]
fn log_follow_frames_never_straddle_a_trim() {
    use std::process::Command;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-follow-trim-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let directory = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&directory).unwrap();
    let log = directory.join("stdout.log");
    let generation = directory.join("log_generation");
    fs::write(directory.join("status"), b"exited:0\n").unwrap();
    let script = logs::log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);

    // A trim already in progress: marked, generation bumped, bytes not yet
    // in place.
    fs::write(&log, b"old-head|kept").unwrap();
    fs::write(&generation, b"4\n").unwrap();
    fs::write(directory.join("log_trimming"), b"").unwrap();
    // The watcher finishes on the follower's first `sleep`, which it
    // reaches only by seeing the marker.
    let waiting = base.join("waiting");
    fs::create_dir_all(&waiting).unwrap();
    test_exec::install_then_once(
        &waiting,
        "sleep",
        &format!(
            "printf kept >{}; rm -f {}",
            render::sh_quote(&log.to_string_lossy()),
            render::sh_quote(&directory.join("log_trimming").to_string_lossy()),
        ),
    );
    let path = format!("{}:{}", waiting.display(), env::var("PATH").unwrap());
    let waited = Command::new("sh")
        .arg("-c")
        .arg(&script)
        .env("PATH", path)
        .output()
        .unwrap();

    // A trim that starts after the marker check, during the read.
    fs::write(&log, b"old-head|kept").unwrap();
    fs::write(&generation, b"3\n").unwrap();
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_then_once(
        &bin,
        "wc",
        &format!(
            "printf 4 >{}; printf kept >{}",
            render::sh_quote(&generation.to_string_lossy()),
            render::sh_quote(&log.to_string_lossy()),
        ),
    );
    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let moved = Command::new("sh")
        .arg("-c")
        .arg(&script)
        .env("PATH", path)
        .output()
        .unwrap();
    let _ = fs::remove_dir_all(&base);

    for output in [waited, moved] {
        assert!(output.status.success(), "{output:?}");
        let stdout = str::from_utf8(&output.stdout).unwrap();
        assert_eq!(
            stdout.lines().collect::<Vec<_>>(),
            ["slice\t4\t4\t0\texited:0\ta2VwdA=="],
            "{stdout}"
        );
    }
}

/// An offset past the end of a running job's log is clamped to the end.
/// The follow must report that clamp before any appended bytes, since the
/// decoder adopts a lower cursor only from an empty first frame.
#[cfg(unix)]
#[test]
fn a_follow_clamped_to_the_end_reports_it_before_new_bytes() {
    use std::io::BufRead as _;
    use std::process::{Command, Stdio};

    // The follow never ends while the job runs; stop it however the
    // assertions below leave.
    struct Follow(Child, PathBuf);
    impl Drop for Follow {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            let _ = fs::remove_dir_all(&self.1);
        }
    }

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-follow-clamped-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let directory = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("stdout.log"), b"hello").unwrap();
    fs::write(directory.join("log_generation"), b"3\n").unwrap();
    fs::write(directory.join("status"), b"running\n").unwrap();
    let bin = base.join("bin");
    fs::create_dir_all(&bin).unwrap();
    test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

    let script = logs::log_follow_script(&root, &id, false, 99, LOG_FOLLOW_CHUNK_BYTES);
    let path = format!("{}:{}", bin.display(), env::var("PATH").unwrap());
    let mut follow = Follow(
        Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
        base,
    );
    let mut lines = BufReader::new(follow.0.stdout.take().unwrap()).lines();

    let mut decoder = LogFollowDecoder::new(99, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
    let first = lines.next().unwrap().unwrap();
    let caught_up = decoder.parse_frame(&first).unwrap().unwrap();
    assert!(caught_up.slice.data.is_empty(), "{first}");
    assert_eq!(decoder.next_offset(), 5);
    let second = lines.next().unwrap().unwrap();
    let appended = decoder.parse_frame(&second).unwrap().unwrap();
    assert_eq!(appended.slice.data, b"EXTRA", "{second}");
    assert_eq!(decoder.next_offset(), 10);
}

#[test]
fn log_follow_script_reads_real_sizes_and_cleans_its_scratch_files() {
    use std::process::Command;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-log-follow-script-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(&base.to_string_lossy(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let directory = root.job_dir(&id);
    fs::create_dir_all(&directory).unwrap();
    fs::write(format!("{directory}/stdout.log"), b"hello").unwrap();
    fs::write(format!("{directory}/log_generation"), b"3\n").unwrap();
    fs::write(format!("{directory}/status"), b"exited:0\n").unwrap();

    let script = logs::log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
    let output = Command::new("sh").arg("-c").arg(&script).output().unwrap();
    let _ = fs::remove_dir_all(&base);

    assert!(output.status.success(), "{output:?}");
    let stdout = str::from_utf8(&output.stdout).unwrap();
    assert_eq!(
        stdout, "slice\t3\t5\t0\texited:0\taGVsbG8=\n",
        "the target script must preserve wc's padded size and payload"
    );
    assert!(output.stderr.is_empty(), "{output:?}");
}

/// A first frame may start below the cursor only when it is empty and sits
/// at the end of the log the target clamped to; any other earlier start is
/// refused.
#[test]
fn log_follow_refuses_a_first_data_frame_before_the_cursor() {
    let data = general_purpose::STANDARD.encode("ab");
    let mut decoder = LogFollowDecoder::new(5, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
    let error = decoder
        .parse_frame(&format!("slice\t1\t10\t3\trunning\t{data}"))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("first frame starts at 3, expected 5"),
        "{error}"
    );
    assert_eq!(decoder.next_offset(), 5);
}

/// A frame whose six fields do not begin with `slice` is not a slice frame.
#[test]
fn log_follow_refuses_a_six_field_frame_that_is_not_a_slice() {
    let mut decoder = LogFollowDecoder::new(0, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
    let error = decoder.parse_frame("slab\t1\t0\t0\trunning\t").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("expected six fields in a slice frame, got 6"),
        "{error}"
    );
}

/// A frame may carry exactly the decoder's byte ceiling; one byte more is
/// refused.
#[test]
fn log_follow_frames_may_fill_the_byte_ceiling_exactly() {
    let mut decoder = LogFollowDecoder::new(0, 4);
    let full = general_purpose::STANDARD.encode("abcd");
    let record = decoder
        .parse_frame(&format!("slice\t1\t9\t0\trunning\t{full}"))
        .unwrap()
        .unwrap();
    assert_eq!(record.slice.data, b"abcd");
    let over = general_purpose::STANDARD.encode("efghi");
    let error = decoder
        .parse_frame(&format!("slice\t1\t9\t4\trunning\t{over}"))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("slice carries 5 bytes, above the 4 byte frame ceiling"),
        "{error}"
    );
}
