//! Tests for reading and following logs.

use super::{LogCursor, LogSink, LogView};
use crate::job_cmds::test_support::{FOLLOW_JOB_ID, RefusingTransport, test_host};
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode, Stream};
use spacedeck::job::{JobId, JobStatus};
use spacedeck::jobs::JobClient;

#[test]
fn a_log_that_is_still_arriving_is_its_own_proof_the_job_is_running() {
    // `--follow` issued two execs a tick — the log and the status — twice a
    // second, per follower. Bytes arriving are evidence the job is alive;
    // the status is worth asking for once they stop, which is also when the
    // loop has to decide whether to stop.
    assert!(!super::status_worth_reading(true));
    assert!(super::status_worth_reading(false));
}

#[test]
fn a_log_generation_change_restarts_rendering_at_zero() {
    let cli = crate::Cli {
        config: None,
        json: false,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let host = spacedeck::Host {
        name: "edge".to_owned(),
        addr: "edge".to_owned(),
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
    };
    let id = JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").unwrap();
    let view = LogView::new(&cli, &id, &host, false);
    let mut cursor = LogCursor::new(9, false);
    let record = |generation, data: &[u8], next_offset, size| spacedeck::jobs::LogFollowRecord {
        slice: spacedeck::job::LogSlice {
            data: data.to_vec(),
            next_offset,
            size,
            generation,
        },
        status: spacedeck::job::JobStatus::Running,
    };

    super::render_follow_record(&view, record(1, b"new", 3, 3), &mut cursor);
    assert_eq!(cursor.generation, Some(1));
    assert_eq!(cursor.offset, 3);
    assert!(cursor.emitted);

    super::render_follow_record(&view, record(2, b"", 0, 0), &mut cursor);
    assert_eq!(cursor.generation, Some(2));
    assert_eq!(cursor.offset, 0);
}

#[derive(Default)]
struct CapturedLogSink {
    events: std::sync::Mutex<Vec<crate::output::LogEvent>>,
    lines: std::sync::Mutex<Vec<String>>,
    diagnostics: std::sync::Mutex<Vec<String>>,
}

impl LogSink for CapturedLogSink {
    fn event(&self, event: &crate::output::LogEvent) {
        self.events
            .lock()
            .expect("captured log events lock")
            .push(event.clone());
    }

    fn line(&self, text: &str) {
        self.lines
            .lock()
            .expect("captured log lines lock")
            .push(text.to_owned());
    }

    fn diagnostic(&self, text: &str) {
        self.diagnostics
            .lock()
            .expect("captured log diagnostics lock")
            .push(text.to_owned());
    }
}

/// A target that drops the long-lived channel after one framed prefix.
///
/// Subsequent bounded reads model a rotation followed by a terminal log.
/// The call order is deliberately strict: it catches an extra status read,
/// a duplicated reconnect, or a skipped slice while exercising the real
/// `JobClient` adapter and its wire parsers.
struct ReconnectingLogTransport {
    calls: std::sync::Arc<std::sync::Mutex<usize>>,
}

impl ReconnectingLogTransport {
    fn next_call(&self) -> usize {
        let mut calls = self.calls.lock().expect("reconnecting log calls lock");
        let call = *calls;
        *calls += 1;
        call
    }
}

impl spacedeck::transport::Transport for ReconnectingLogTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        let call = self.next_call();
        let stdout = match call {
            // Capability probe, before any log operation.
            0 => format!(
                "uname=Linux x86_64\nhost={}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={}\nboot_id=boot-{}\nhome=/tmp\n",
                host.name, host.name, host.name
            ),
            // Resume after the dropped channel at byte offset three.
            1 => "generation=1\nsize=6\ndata=ZGVm\n".to_owned(),
            // Call 2 announces rotation; call 4 requests a status check;
            // call 6 is the empty slice after terminal status is observed.
            2 | 4 | 6 => "generation=2\nsize=3\ndata=\n".to_owned(),
            3 => "generation=2\nsize=3\ndata=WFla\n".to_owned(),
            5 => format!(
                "boot_id\tboot-{}\njob\t{}\texited:0\t\tno,no\t\t\t\tno\t\tliveness=ok\npoll_complete\t1\n",
                host.name, FOLLOW_JOB_ID
            ),

            _ => panic!("unexpected reconnecting log exec {call}"),
        };
        Box::pin(async move {
            Ok(spacedeck::transport::ExecOutcome {
                exit: Some(0),
                stdout,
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
        sender: tokio::sync::mpsc::Sender<spacedeck::transport::Chunk>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        Box::pin(async move {
            let _ = sender
                .send(spacedeck::transport::Chunk {
                    stream: Stream::Stdout,
                    text: "slice\t1\t6\t0\trunning\tYWJj\n".to_owned(),
                })
                .await;
            Ok(spacedeck::transport::ExecOutcome {
                // No exit status is the transport evidence that selects
                // the bounded polling fallback.
                exit: None,
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_log_follow_reconnects_by_cursor_without_duplicate_bytes() {
    let cli = crate::Cli {
        config: None,
        json: true,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let host = test_host("edge");
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let sink = CapturedLogSink::default();
    let view = LogView::with_sink(&cli, &id, &host, false, &sink);
    let transport = ReconnectingLogTransport {
        calls: std::sync::Arc::new(std::sync::Mutex::new(0)),
    };
    let client = spacedeck::jobs::JobClient::new(&transport);

    let result =
        super::follow_logs_stream(&view, &client, JobStatus::Running, LogCursor::new(0, true))
            .await;
    assert_eq!(result, Ok(ExitCode::Success));
    assert_eq!(
        *transport.calls.lock().expect("reconnecting log calls lock"),
        7,
        "probe, resumed data/rotation/final slices, quiet read, and status poll"
    );

    let events = sink.events.lock().expect("captured log events lock");
    let values: Vec<_> = events
        .iter()
        .map(|event| serde_json::to_value(event).expect("log event json"))
        .collect();
    assert_eq!(values.len(), 7, "one mode, lines, rotation, and summary");
    assert_eq!(values[0]["type"], "log_mode");
    assert_eq!(values[0]["mode"], "streaming");
    assert_eq!(values[1]["type"], "line");
    assert_eq!(values[1]["text"], "abc");
    assert_eq!(values[1]["next_offset"], 3);
    assert_eq!(values[1]["generation"], 1);
    assert_eq!(values[2]["type"], "log_mode");
    assert_eq!(values[2]["mode"], "polling_fallback");
    assert_eq!(
        values[2]["reason"],
        "long-lived log channel closed without an exit status"
    );
    assert_eq!(values[3]["type"], "line");
    assert_eq!(values[3]["text"], "def");
    assert_eq!(values[3]["next_offset"], 6);
    assert_eq!(values[3]["generation"], 1);
    assert_eq!(values[4]["type"], "log_rotated");
    assert_eq!(values[4]["generation"], 2);
    assert_eq!(values[5]["type"], "line");
    assert_eq!(values[5]["text"], "XYZ");
    assert_eq!(values[5]["next_offset"], 3);
    assert_eq!(values[5]["generation"], 2);
    assert_eq!(values[6]["type"], "summary");
    assert_eq!(values[6]["ok"], true);
    assert_eq!(values[6]["eof"], true);
    assert_eq!(values[6]["terminal"], true);
    assert_eq!(values[6]["termination"], "exited:0");
    assert_eq!(values[6]["next_offset"], 3);
    assert_eq!(values[6]["generation"], 2);
    assert_eq!(
        values
            .iter()
            .filter(|value| value["type"] == "summary")
            .count(),
        1
    );

    // The fallback receives exactly the bytes after the stream prefix; a
    // fresh read from zero would produce `abc` a second time.
    let text: String = values
        .iter()
        .filter_map(|value| value["text"].as_str())
        .collect();
    assert_eq!(text, "abcdefXYZ");
}

#[tokio::test]
async fn a_log_read_that_cannot_reach_its_host_is_a_transport_failure_not_a_usage_error() {
    let transport = RefusingTransport;
    let client = JobClient::new(&transport);
    let host = test_host("edge");
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let cli = crate::Cli {
        config: None,
        json: true,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let sink = CapturedLogSink::default();
    let view = LogView::with_sink(&cli, &id, &host, false, &sink);

    // The cursor a plain `logs` read starts from: nothing emitted yet.
    let error = super::read_logs(&view, &client, JobStatus::Running, LogCursor::new(0, false))
        .await
        .expect_err("no byte was read, so the failure is the error itself");

    assert_eq!(error.exit, ExitCode::TotalFailure);
    assert_eq!(error.code, Some(ErrorCode::Unreachable));
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert_eq!(error.retryable, Some(true));
}
