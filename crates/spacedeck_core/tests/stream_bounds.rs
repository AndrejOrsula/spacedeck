//! Regression coverage for the finite stream and output budgets (B08/A06).

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use spacedeck_core::contract::{Envelope, Fold, HostResult, HostStatus, Stream, StreamEvent};
use spacedeck_core::exec::RunOptions;
use spacedeck_core::inventory::Host;
use spacedeck_core::render::{Script, WireCommand};
use spacedeck_core::transport::{
    BoxFuture, Chunk, ExecOutcome, LINE_REMAINDER_CEILING_BYTES, OUTPUT_CEILING_BYTES,
    STREAM_CHUNK_CEILING_BYTES, Transport, TransportError,
};
use spacedeck_core::{contract, diff, exec, transport};
use std::str;
use tokio::sync::mpsc;
use tokio::time;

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

fn hosts(count: usize) -> Vec<Host> {
    (0..count).map(|n| host(&format!("h{n}"))).collect()
}

struct FixedOutput {
    output: String,
}

impl Transport for FixedOutput {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let output = self.output.clone();
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: output,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct OversizedNoStatus;

impl Transport for OversizedNoStatus {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async {
            Ok(ExecOutcome {
                exit: None,
                stdout: "x".repeat(OUTPUT_CEILING_BYTES + 1),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct DecoderSelecting {
    selections: Arc<AtomicUsize>,
}

impl Transport for DecoderSelecting {
    fn wire_command_for<'a>(
        &'a self,
        _host: &'a Host,
        _wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
        self.selections.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            Ok(WireCommand {
                decoder: vec!["base64".to_owned(), "-D".to_owned()],
            })
        })
    }

    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        assert!(command.contains("base64 -D"), "{command}");
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "killed=yes\n".to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn direct_run_and_cancel_resolve_the_host_decoder_before_rendering() {
    let selections = Arc::new(AtomicUsize::new(0));
    let transport = DecoderSelecting {
        selections: Arc::clone(&selections),
    };
    let options = RunOptions {
        supervision: None,
        ..RunOptions::default()
    };
    let script = Script::new(["true"]).with_secret_env("TOKEN", "private");
    let results = exec::run(
        &transport,
        &[host("bsd")],
        &script,
        &WireCommand::default(),
        &options,
    )
    .await
    .expect("the selected decoder must render");
    assert_eq!(results[0].status, HostStatus::Ok);

    let killed = exec::cancel_supervised(
        &transport,
        &[host("bsd")],
        "stream-test-token",
        Duration::ZERO,
    )
    .await;
    assert_eq!(killed, vec!["bsd"]);
    assert_eq!(selections.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn an_unterminated_line_over_eight_mib_is_fragmented_and_marked() {
    let output = "λ".repeat(OUTPUT_CEILING_BYTES / 'λ'.len_utf8() + 8);
    assert!(output.len() > OUTPUT_CEILING_BYTES);
    let transport = FixedOutput { output };
    let (events, mut received) = mpsc::channel(512);
    let options = RunOptions {
        max_concurrent: 1,
        supervision: None,
        ..RunOptions::default()
    };

    let (results, stats) = time::timeout(
        Duration::from_secs(5),
        exec::run_streamed_with_stats(
            &transport,
            &[host("one")],
            &Script::new(["true"]),
            &WireCommand::default(),
            &options,
            events,
        ),
    )
    .await
    .expect("stream run must terminate")
    .expect("stream run must execute");

    let mut lines = Vec::new();
    let mut summary = None;
    while let Some(event) = received.recv().await {
        match event {
            StreamEvent::Line {
                text,
                truncated,
                unterminated,
                ..
            } => {
                assert!(truncated || unterminated || !text.is_empty());
                lines.push(text);
            }
            StreamEvent::Summary {
                output_truncated, ..
            } => summary = Some(output_truncated),
            _ => {}
        }
    }

    assert!(stats.output_truncated);
    assert!(results[0].stdout.len() <= OUTPUT_CEILING_BYTES);
    assert!(
        lines
            .iter()
            .all(|line| line.len() <= LINE_REMAINDER_CEILING_BYTES)
    );
    assert!(
        lines
            .iter()
            .any(|line| line.len() == LINE_REMAINDER_CEILING_BYTES)
    );
    assert!(summary.expect("a terminal summary"));
}

#[tokio::test]
async fn chunks_keep_unicode_scalars_whole_at_the_transport_ceiling() {
    let text = format!(
        "{}🌍{}",
        "a".repeat(STREAM_CHUNK_CEILING_BYTES - 1),
        "é".repeat(STREAM_CHUNK_CEILING_BYTES / 2),
    );
    let (sender, mut receiver) = mpsc::channel(8);
    transport::send_bounded_chunks(&sender, Stream::Stdout, &text).await;
    drop(sender);

    let mut rebuilt = String::new();
    while let Some(chunk) = receiver.recv().await {
        assert!(chunk.text.len() <= STREAM_CHUNK_CEILING_BYTES);
        assert!(str::from_utf8(chunk.text.as_bytes()).is_ok());
        rebuilt.push_str(&chunk.text);
    }
    assert_eq!(rebuilt, text);
}

#[test]
fn fragmented_utf8_is_retained_until_it_can_be_decoded() {
    let mut buffer = Vec::new();
    assert!(!transport::retain_bounded_bytes(
        &mut buffer,
        &[b'a', 0xe2],
        8
    ));
    assert!(!transport::retain_bounded_bytes(
        &mut buffer,
        &[0x82, 0xac],
        8
    ));
    assert_eq!(str::from_utf8(&buffer), Ok("a€"));

    let mut capped = Vec::new();
    assert!(transport::retain_bounded_bytes(
        &mut capped,
        "ééé".as_bytes(),
        5
    ));
    assert_eq!(capped.len(), 5, "the raw cap stays occupied until EOF");
    assert!(transport::retain_bounded_bytes(&mut capped, b"later", 5));
    assert!(transport::finalize_bounded_bytes(&mut capped));
    assert_eq!(str::from_utf8(&capped), Ok("éé"));

    let mut incomplete = vec![b'a', 0xe2, 0x82];
    assert!(transport::finalize_bounded_bytes(&mut incomplete));
    assert_eq!(str::from_utf8(&incomplete), Ok("a"));
}

struct Flood {
    calls: Arc<AtomicUsize>,
}

impl Transport for Flood {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "done\n".to_owned(),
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
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            for _ in 0..256 {
                if chunks
                    .send(Chunk {
                        stream: Stream::Stdout,
                        text: "flood\n".to_owned(),
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "done\n".to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_dropped_observer_does_not_block_or_invoke_explicit_cancel() {
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = Flood {
        calls: Arc::clone(&calls),
    };
    let (events, received) = mpsc::channel(1);
    drop(received);
    let options = RunOptions {
        supervision: None,
        ..RunOptions::default()
    };

    let (_, stats) = time::timeout(
        Duration::from_secs(2),
        exec::run_streamed_with_stats(
            &transport,
            &[host("one")],
            &Script::new(["true"]),
            &WireCommand::default(),
            &options,
            events,
        ),
    )
    .await
    .expect("a closed observer must not deadlock")
    .expect("the run itself still completes");

    assert!(stats.observer_lost);
    assert!(stats.events_dropped > 0);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn a_full_observer_queue_still_receives_the_terminal_summary() {
    let transport = Flood {
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let (events, mut received) = mpsc::channel(1);
    let options = RunOptions {
        supervision: None,
        ..RunOptions::default()
    };

    let (_, stats) = time::timeout(
        Duration::from_secs(2),
        exec::run_streamed_with_stats(
            &transport,
            &[host("one")],
            &Script::new(["true"]),
            &WireCommand::default(),
            &options,
            events,
        ),
    )
    .await
    .expect("a full observer queue must not deadlock")
    .expect("the run itself still completes");

    let mut summaries = 0;
    while let Some(event) = received.recv().await {
        if let StreamEvent::Summary {
            observer_lost,
            events_dropped,
            ..
        } = event
        {
            summaries += 1;
            assert!(observer_lost);
            assert!(events_dropped > 0);
        }
    }
    assert_eq!(summaries, 1);
    assert!(stats.observer_lost);
}

struct KillReply {
    calls: Arc<AtomicUsize>,
}

impl Transport for KillReply {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "killed=yes\n".to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn explicit_cancel_remains_a_separate_transport_action() {
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = KillReply {
        calls: Arc::clone(&calls),
    };
    let killed = exec::cancel_supervised(
        &transport,
        &[host("one")],
        "stream-test-token",
        Duration::ZERO,
    )
    .await;
    assert_eq!(killed, vec!["one"]);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn aggregate_output_stays_bounded_across_hosts() {
    let transport = FixedOutput {
        output: "x".repeat(32),
    };
    let options = RunOptions {
        aggregate_output_bytes: 100,
        supervision: None,
        ..RunOptions::default()
    };
    let results = exec::run(
        &transport,
        &hosts(8),
        &Script::new(["true"]),
        &WireCommand::default(),
        &options,
    )
    .await
    .expect("all local test transports answer");
    let retained: usize = results
        .iter()
        .map(|result| result.stdout.len() + result.stderr.len())
        .sum();
    assert!(retained <= 100);
    assert_eq!(results[0].stdout.len(), 32);
    assert!(results[3].stdout.len() <= 18);

    let envelope = Envelope::new("run", results);
    assert!(envelope.output_truncated);
    assert!(
        envelope
            .results
            .iter()
            .map(|result| result.stdout.len() + result.stderr.len())
            .sum::<usize>()
            <= 100
    );
}

#[tokio::test]
async fn tiny_budget_preserves_truncation_when_status_is_missing() {
    let options = RunOptions {
        aggregate_output_bytes: 1,
        supervision: None,
        ..RunOptions::default()
    };
    let results = exec::run(
        &OversizedNoStatus,
        &[host("one")],
        &Script::new(["true"]),
        &WireCommand::default(),
        &options,
    )
    .await
    .expect("the custom transport returns an outcome");

    assert!(
        results[0]
            .error
            .as_deref()
            .is_some_and(|error| error.starts_with("spacedeck: output passed "))
    );
    let envelope = Envelope::new("run", results);
    assert!(envelope.output_truncated);
}

struct ConcurrentLargeOutput {
    active: Arc<AtomicUsize>,
    peak_active: Arc<AtomicUsize>,
    accounted: Arc<AtomicUsize>,
    peak_accounted: Arc<AtomicUsize>,
}

impl Transport for ConcurrentLargeOutput {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }

    fn exec_with_limit<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let active = Arc::clone(&self.active);
        let peak_active = Arc::clone(&self.peak_active);
        let accounted = Arc::clone(&self.accounted);
        let peak_accounted = Arc::clone(&self.peak_accounted);
        Box::pin(async move {
            let now_active = active.fetch_add(1, Ordering::AcqRel) + 1;
            peak_active.fetch_max(now_active, Ordering::AcqRel);
            let bytes = max_bytes.saturating_mul(2);
            let now_accounted = accounted.fetch_add(bytes, Ordering::AcqRel) + bytes;
            peak_accounted.fetch_max(now_accounted, Ordering::AcqRel);
            time::sleep(Duration::from_millis(20)).await;
            active.fetch_sub(1, Ordering::AcqRel);
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "x".repeat(max_bytes),
                stderr: "y".repeat(max_bytes),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn large_output_admission_keeps_active_and_completed_bytes_bounded() {
    let transport = ConcurrentLargeOutput {
        active: Arc::new(AtomicUsize::new(0)),
        peak_active: Arc::new(AtomicUsize::new(0)),
        accounted: Arc::new(AtomicUsize::new(0)),
        peak_accounted: Arc::new(AtomicUsize::new(0)),
    };
    let aggregate = 3 * 2 * OUTPUT_CEILING_BYTES;
    let options = RunOptions {
        aggregate_output_bytes: aggregate,
        max_concurrent: 3,
        supervision: None,
        ..RunOptions::default()
    };
    let results = exec::run(
        &transport,
        &hosts(6),
        &Script::new(["true"]),
        &WireCommand::default(),
        &options,
    )
    .await
    .expect("all bounded transport calls answer");

    assert_eq!(transport.peak_active.load(Ordering::Acquire), 3);
    assert!(transport.peak_accounted.load(Ordering::Acquire) <= aggregate);
    let retained: usize = results
        .iter()
        .map(|result| result.stdout.len() + result.stderr.len())
        .sum();
    assert!(retained <= aggregate);
}

#[test]
fn folds_and_diffs_report_budget_metadata_without_merging_distinct_answers() {
    let results = vec![
        HostResult::ok("z", 0, "same-prefix-A".to_owned(), 1),
        HostResult::ok("a", 0, "same-prefix-B".to_owned(), 1),
        HostResult::ok("m", 0, "other-answer".to_owned(), 1),
    ];
    let folds = contract::fold_results_with_budget(&results, 5);
    assert_eq!(folds.len(), 3);
    assert_eq!(folds[0].hosts, vec!["z"]);
    assert!(folds.iter().map(|fold| fold.retained_bytes).sum::<usize>() <= 5);
    assert!(folds.iter().any(|fold| fold.truncated));

    let base = Fold {
        hosts: vec!["base".to_owned()],
        output: "base\n".to_owned(),
        stderr: String::new(),
        exit: Some(0),
        truncated: false,
        retained_bytes: 5,
    };
    let drift = Fold {
        hosts: vec!["drift".to_owned()],
        output: "d".repeat(1024 * 1024),
        stderr: "warning".repeat(100),
        exit: Some(0),
        truncated: false,
        retained_bytes: 1024 * 1024 + 700,
    };
    let report =
        diff::diff_folds_with_budget(&[base, drift], 128).expect("two folds make a report");
    assert!(report.truncated);
    assert!(report.retained_bytes <= 128);
    assert!(
        report
            .diffs
            .iter()
            .map(|diff| diff.retained_bytes)
            .sum::<usize>()
            <= 128
    );

    let bounded = diff::unified_with_budget(
        &"x".repeat(1024 * 1024),
        &"y".repeat(1024 * 1024),
        "base",
        "drift",
        128,
    );
    assert!(bounded.truncated);
    assert!(bounded.text.len() <= 128);
    assert_eq!(bounded.retained_bytes, bounded.text.len());
}

#[test]
fn direct_result_bounds_report_actual_utf8_bytes() {
    let mut results = vec![HostResult::ok("one", 0, "éé".to_owned(), 1)];
    let bound = contract::bound_results(&mut results, 3);
    assert!(bound.truncated);
    assert_eq!(bound.retained_bytes, results[0].stdout.len());
    assert_eq!(results[0].stdout, "é");
}
