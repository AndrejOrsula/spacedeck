//! Tests for the HTTP-backed fleet operations.

use super::{FleetEnvelope, FreeCandidateEnvelope, FreeEnvelope, HttpOps, RESPONSE_CEILING_BYTES};
use crate::ops;
#[cfg(feature = "native")]
use crate::ops::CancelUnreachable;
use crate::ops::{
    CancelRequest, FleetOps, GangWatchMember, GangWatchSnapshot, GangWatchSpec, Gated, OpsError,
    OpsErrorKind, RunAnswer, Trends, WakeRequest, WatchControlId, WatchPolicy, WatchSpec,
    WatchStartAnswer, WatchStartRequest,
};
#[cfg(feature = "native")]
use axum::extract;
#[cfg(feature = "native")]
use axum::extract::Path;
#[cfg(feature = "native")]
use axum::extract::Query;
#[cfg(feature = "native")]
use axum::extract::Request;
#[cfg(feature = "native")]
use axum::http;
#[cfg(feature = "native")]
use axum::middleware;
#[cfg(feature = "native")]
use axum::middleware::Next;
#[cfg(feature = "native")]
use axum::response::Response;
use reqwest::StatusCode;
use spacedeck::contract;
#[cfg(feature = "native")]
use spacedeck::contract::Envelope;
#[cfg(feature = "native")]
use spacedeck::contract::HostResult;
#[cfg(feature = "native")]
use spacedeck::listing::UnreachableHost;
use spacedeck::run::RunId;
#[cfg(feature = "native")]
use spacedeck::session::Backend;
use spacedeck::telemetry::HostSample;
#[cfg(feature = "native")]
use std::collections::BTreeMap;
#[cfg(feature = "native")]
use std::fs;
#[cfg(feature = "native")]
use std::io;
#[cfg(feature = "native")]
use std::iter;
#[cfg(feature = "native")]
use std::net as std_net;
#[cfg(feature = "native")]
use std::net::Ipv4Addr;
#[cfg(feature = "native")]
use std::net::TcpStream;
#[cfg(feature = "native")]
use std::path::PathBuf;
#[cfg(feature = "native")]
use std::process;
#[cfg(feature = "native")]
use std::process::Child;
#[cfg(feature = "native")]
use std::sync::Arc;
#[cfg(feature = "native")]
use std::sync::Mutex;
#[cfg(feature = "native")]
use std::sync::atomic;
#[cfg(feature = "native")]
use std::sync::atomic::AtomicUsize;
#[cfg(feature = "native")]
use std::thread;
#[cfg(feature = "native")]
use std::time as std_time;
#[cfg(feature = "native")]
use std::time::Duration;
#[cfg(feature = "native")]
use std::time::Instant;
#[cfg(feature = "native")]
use std::time::SystemTime;
#[cfg(feature = "native")]
use tokio::net;
#[cfg(feature = "native")]
use tokio::sync::oneshot;
#[cfg(feature = "native")]
use tokio::task::JoinHandle;
#[cfg(feature = "native")]
use tokio::time;

fn test_run_id(digit: char) -> RunId {
    RunId::parse(digit.to_string().repeat(64)).expect("canonical test run ID")
}

#[cfg(feature = "native")]
struct EchoServer {
    base: String,
    requests: Arc<Mutex<Vec<String>>>,
    task: Option<JoinHandle<Result<(), io::Error>>>,
}

#[cfg(feature = "native")]
impl Drop for EchoServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[cfg(feature = "native")]
impl EchoServer {
    async fn start() -> Self {
        use axum::routing;

        let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let router = axum::Router::new()
            .route(
                "/prefix/api/v1/sessions/peek",
                routing::get(echo_alias_request),
            )
            .route(
                "/prefix/api/v1/sessions/{host}/{session}",
                routing::get(echo_path_request),
            )
            .fallback(|| async { http::StatusCode::NOT_FOUND })
            .layer(middleware::from_fn_with_state(
                Arc::clone(&requests),
                record_echo_request,
            ));
        let task = tokio::spawn(async move { axum::serve(listener, router).await });
        Self {
            base: format!("http://{bound}/prefix"),
            requests,
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let outcome = time::timeout(Duration::from_secs(2), task)
                .await
                .expect("echo server did not stop");
            assert!(outcome.is_err_and(|error| error.is_cancelled()));
        }
    }
}

#[cfg(feature = "native")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EchoAliasQuery {
    host: String,
    session: String,
    backend: Option<String>,
    lines: Option<u32>,
}

#[cfg(feature = "native")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EchoPathQuery {
    backend: Option<String>,
    lines: Option<u32>,
}

#[cfg(feature = "native")]
fn echo_body(host: &str, session: &str) -> Response {
    use axum::response::IntoResponse as _;

    axum::Json(serde_json::json!({
        "schema": "spacedeck/v1",
        "host": host,
        "session": session,
        "backend": "tmux",
        "text": "echo",
    }))
    .into_response()
}

#[cfg(feature = "native")]
async fn record_echo_request(
    state: extract::State<Arc<Mutex<Vec<String>>>>,
    request: Request,
    next: Next,
) -> Response {
    state.0.lock().unwrap().push(request.uri().to_string());
    next.run(request).await
}

#[cfg(feature = "native")]
async fn echo_path_request(
    Path((host, session)): Path<(String, String)>,
    Query(EchoPathQuery { backend, lines }): Query<EchoPathQuery>,
) -> Response {
    let _ = (backend, lines);
    echo_body(&host, &session)
}

#[cfg(feature = "native")]
async fn echo_alias_request(Query(query): Query<EchoAliasQuery>) -> Response {
    let _ = (query.backend, query.lines);
    echo_body(&query.host, &query.session)
}

#[test]
fn fleet_responses_preserve_measured_support_and_old_servers_remain_unknown() {
    use spacedeck::capability::JobSupport;

    let response = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "results": [
            {"host": "old-server", "reachable": true, "slots": 4},
            {"host": "supported", "reachable": true, "slots": 4,
             "job_support": "supported"},
            {"host": "degraded", "reachable": true, "slots": 4,
             "job_support": "degraded"},
            {"host": "unsupported", "reachable": true, "slots": 4,
             "job_support": "unsupported"},
            {"host": "probe-failed", "reachable": true, "slots": 4,
             "job_support_error": "capability probe timed out"}
        ],
        "trends": {}
    });
    let envelope: FleetEnvelope = serde_json::from_value(response).unwrap();
    assert_eq!(
        envelope
            .results
            .iter()
            .map(|row| row.job_support)
            .collect::<Vec<_>>(),
        vec![
            None,
            Some(JobSupport::Supported),
            Some(JobSupport::Degraded),
            Some(JobSupport::Unsupported),
            None
        ]
    );
    assert!(envelope.results[0].job_support_error.is_none());
    let failed = &envelope.results[4];
    assert_eq!(
        failed.job_support_error.as_deref(),
        Some("capability probe timed out")
    );
    assert!(failed.reachable);
    assert!(failed.error.is_none());
    assert_eq!(failed.slots, 4);
}

#[test]
fn fleet_responses_preserve_per_card_memory_and_decode_old_wire_values() {
    use spacedeck::telemetry::GpuMemoryStatus;

    let unsupported = serde_json::to_value(GpuMemoryStatus::Unsupported).unwrap();
    let unknown = serde_json::to_value(GpuMemoryStatus::Unknown).unwrap();
    let response = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "results": [{
            "host": "dgx-queue-01",
            "reachable": true,
            "slots": 4,
            "gpus": [
                {
                    "index": 0,
                    "name": "NVIDIA A100",
                    "memory_total_mb": 8192,
                    "memory_used_mb": 4096,
                    "utilization_pct": 40,
                    "temperature_c": 65
                },
                {
                    "index": 1,
                    "name": "NVIDIA GB10",
                    "memory": unsupported,
                    "utilization_pct": 0,
                    "temperature_c": 28
                },
                {
                    "index": 2,
                    "name": "NVIDIA GB10",
                    "memory_total_mb": 16384,
                    "memory": unknown,
                    "utilization_pct": 1,
                    "temperature_c": 29
                }
            ]
        }],
        "trends": {}
    });
    let envelope: FleetEnvelope = serde_json::from_value(response).unwrap();
    let gpus = &envelope.results[0].gpus;
    assert_eq!(gpus[0].memory, None, "old wire has no marker");
    assert_eq!(
        gpus[0].memory_status(),
        GpuMemoryStatus::Supported,
        "numeric old wire remains supported"
    );
    assert_eq!(gpus[1].memory_status(), GpuMemoryStatus::Unsupported);
    assert_eq!(gpus[2].memory_status(), GpuMemoryStatus::Unknown);
}

#[test]
fn free_responses_carry_fresh_capacity_policy_and_old_wire_defaults() {
    let response = serde_json::json!({
        "candidates": [
            {
                "host": "healthy",
                "free": 3,
                "capacity_policy": {
                    "configured": 4,
                    "effective": 4,
                    "recovery": {
                        "state": "healthy",
                        "cards": [],
                    }
                }
            },
            {"host": "old-server", "free": 1}
        ]
    });
    let envelope: FreeEnvelope = serde_json::from_value(response).unwrap();
    let FreeCandidateEnvelope::Free(healthy) = &envelope.candidates[0] else {
        panic!("healthy free row decoded as unreachable");
    };
    assert_eq!(
        healthy
            .capacity_policy
            .as_ref()
            .map(|policy| policy.effective),
        Some(4)
    );
    let FreeCandidateEnvelope::Free(old) = &envelope.candidates[1] else {
        panic!("old free row decoded as unreachable");
    };
    assert!(
        old.capacity_policy.is_none(),
        "old wire must remain readable"
    );
}

/// A server that accepts the connection and never answers is a failure
/// the cockpit hears about, not one it waits on forever.
///
/// `Client::new()` has no bound at all. The fleet sweep then never
/// completes, `busy` never clears, and no refresh runs again — a cockpit
/// that looks alive and is not, which is exactly the failure a cockpit
/// exists to show.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_server_that_never_answers_is_a_timeout_not_a_hang() {
    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    // Accept and hold: the socket stays open and nothing is ever written.
    let hold = tokio::spawn(async move {
        let mut kept = Vec::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            kept.push(socket);
        }
    });
    let ops = HttpOps::try_new(&format!("http://{bound}"), "t")
        .unwrap()
        .with_request_timeout(Duration::from_millis(300))
        .unwrap();
    let started = Instant::now();
    let error = ops.fleet().await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5), "{error}");
    assert!(
        error.message.contains("timed out") || error.message.contains("timeout"),
        "{error}"
    );
    hold.abort();
}

/// A raw HTTP/1.1 responder: answers the first request on `listener` with
/// `head` and then `chunks`, each written as one write, and holds the
/// connection open until `release` fires. `sent` counts the chunks written.
#[cfg(feature = "native")]
async fn respond_and_withhold(
    listener: net::TcpListener,
    head: String,
    chunks: Vec<Vec<u8>>,
    sent: Arc<AtomicUsize>,
    release: oneshot::Receiver<()>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut buffer = [0_u8; 4096];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = socket.read(&mut buffer).await.unwrap();
        assert_ne!(read, 0, "the client closed before sending its request");
        request.extend_from_slice(&buffer[..read]);
    }
    socket.write_all(head.as_bytes()).await.unwrap();
    for chunk in chunks {
        if socket.write_all(&chunk).await.is_err() {
            return;
        }
        sent.fetch_add(1, atomic::Ordering::SeqCst);
    }
    let _ = release.await;
}

/// A body with no `Content-Length` that runs past the bound is
/// refused while it is still arriving. The responder sends chunks past
/// the bound and then withholds the rest of the body; a reader that waited
/// for the whole body before checking its size would wait here for the
/// test's deadline and fail.
#[cfg(feature = "native")]
#[tokio::test]
async fn an_oversized_streamed_body_is_refused_before_the_sender_finishes() {
    const CEILING: usize = 64 * 1024;
    const CHUNK: usize = 16 * 1024;
    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    // Chunked transfer coding: the length is never declared.
    let chunks: Vec<Vec<u8>> = (0..(CEILING / CHUNK + 2))
        .map(|_| {
            let mut framed = format!("{CHUNK:x}\r\n").into_bytes();
            framed.extend(iter::repeat_n(b' ', CHUNK));
            framed.extend_from_slice(b"\r\n");
            framed
        })
        .collect();
    let sent = Arc::new(AtomicUsize::new(0));
    let (release, withheld) = oneshot::channel();
    let responder = tokio::spawn(respond_and_withhold(
        listener,
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
         transfer-encoding: chunked\r\n\r\n"
            .to_owned(),
        chunks,
        Arc::clone(&sent),
        withheld,
    ));
    let ops = HttpOps::try_new(&format!("http://{bound}"), "t")
        .unwrap()
        .with_response_ceiling(CEILING);

    let error = time::timeout(Duration::from_secs(10), ops.fleet())
        .await
        .expect("the reader waited for a body that never ends")
        .unwrap_err();

    assert_eq!(error.kind, OpsErrorKind::Transport, "{error}");
    assert!(!error.retryable, "{error}");
    assert!(error.message.contains("65536-byte bound"), "{error}");
    assert!(
        sent.load(atomic::Ordering::SeqCst) > CEILING / CHUNK,
        "the bound was not passed"
    );
    assert!(!responder.is_finished(), "the sender finished first");
    let _ = release.send(());
    responder.abort();
}

/// A declared length above the bound is refused before the body is read,
/// even though the responder sends only a few bytes and then withholds
/// the rest: the header alone settles it.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_declared_length_above_the_bound_is_refused_before_the_body() {
    const CEILING: usize = 64 * 1024;
    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let sent = Arc::new(AtomicUsize::new(0));
    let (release, withheld) = oneshot::channel();
    let responder = tokio::spawn(respond_and_withhold(
        listener,
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
             content-length: {}\r\n\r\n",
            CEILING + 1
        ),
        vec![b"{\"hosts\":[".to_vec()],
        sent,
        withheld,
    ));
    let ops = HttpOps::try_new(&format!("http://{bound}"), "t")
        .unwrap()
        .with_response_ceiling(CEILING);

    let error = time::timeout(Duration::from_secs(10), ops.fleet())
        .await
        .expect("the reader waited for a body it should have refused")
        .unwrap_err();

    assert_eq!(error.kind, OpsErrorKind::Transport, "{error}");
    assert!(error.message.contains("at least 65537 bytes"), "{error}");
    let _ = release.send(());
    responder.abort();
}

/// A `Content-Length` far below what the responder sends does not
/// let the longer body through. The whole text would decode as a valid
/// fleet answer; the client frames the body by the declared 16 bytes,
/// which are not JSON, so the call fails as a body-less success instead
/// of returning hosts or trends from bytes past the declared length.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_misleading_short_content_length_does_not_admit_a_longer_body() {
    const CEILING: usize = 64 * 1024;
    const DECLARED: usize = 16;
    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let sample = HostSample {
        host: "dgx-queue-01".to_owned(),
        reachable: true,
        slots: 4,
        ..HostSample::default()
    };
    let body = serde_json::to_vec(&serde_json::json!({
        "schema": contract::SCHEMA,
        "ok": true,
        "results": [sample],
        "trends": Trends::from([("dgx-queue-01".to_owned(), vec![Some(1)])]),
    }))
    .unwrap();
    let whole: FleetEnvelope = serde_json::from_slice(&body).unwrap();
    assert_eq!(whole.results.len(), 1, "the whole body is a fleet answer");
    assert!(body.len() > 4 * DECLARED, "{}", body.len());
    let sent = Arc::new(AtomicUsize::new(0));
    let (release, withheld) = oneshot::channel();
    let responder = tokio::spawn(respond_and_withhold(
        listener,
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
             content-length: {DECLARED}\r\n\r\n"
        ),
        vec![body],
        sent,
        withheld,
    ));
    let ops = HttpOps::try_new(&format!("http://{bound}"), "t")
        .unwrap()
        .with_response_ceiling(CEILING);

    let error = time::timeout(Duration::from_secs(10), ops.fleet())
        .await
        .expect("the reader waited past the declared length")
        .unwrap_err();

    assert_eq!(error.kind, OpsErrorKind::Transport, "{error}");
    assert!(!error.retryable, "{error}");
    assert_eq!(error.message, "200 OK: the server sent no JSON body");
    assert!(
        ops.trends().await.unwrap().is_empty(),
        "trends were admitted"
    );
    let _ = release.send(());
    responder.abort();
}

/// The production bound is the arithmetic: 6 × 64 MiB of escaped run
/// output plus 16 MiB of envelope and per-host metadata, 400 MiB.
#[test]
fn the_response_ceiling_is_the_largest_run_answer_the_contract_admits() {
    assert_eq!(
        RESPONSE_CEILING_BYTES,
        6 * contract::AGGREGATE_OUTPUT_CEILING_BYTES + (16 << 20)
    );
    assert_eq!(RESPONSE_CEILING_BYTES, 400 << 20);
    let ops = HttpOps::try_new("http://127.0.0.1:9", "t").unwrap();
    assert_eq!(ops.response_ceiling, RESPONSE_CEILING_BYTES);
}

/// A run answer at the bound's own formula — every output byte a control
/// byte that JSON writes as `\u0001`, spread over three hosts with their
/// metadata — is read whole by a client whose bound is that formula for
/// the same output and hosts, and refused one byte below its own length.
/// The production bound is the same formula at 64 MiB and 16,384 hosts,
/// so this is the maximal valid run at a size a test can serve.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_maximal_escaped_run_answer_is_read_whole_at_the_formula_bound() {
    const HOSTS: usize = 3;
    const OUTPUT_PER_HOST: usize = 16 * 1024;
    let results: Vec<_> = (0..HOSTS)
        .map(|index| {
            HostResult::ok(
                format!("host-{index}"),
                0,
                "\u{1}".repeat(OUTPUT_PER_HOST),
                1_250,
            )
        })
        .collect();
    let body = serde_json::to_vec(&Envelope::new("run", results)).unwrap();
    let formula = super::response_ceiling(HOSTS * OUTPUT_PER_HOST, HOSTS);
    assert!(body.len() > 6 * HOSTS * OUTPUT_PER_HOST, "{}", body.len());
    assert!(body.len() <= formula, "{} > {formula}", body.len());

    for (ceiling, accepted) in [(formula, true), (body.len(), true), (body.len() - 1, false)] {
        let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let (release, withheld) = oneshot::channel::<()>();
        drop(release);
        let mut framed = format!("{:x}\r\n", body.len()).into_bytes();
        framed.extend_from_slice(&body);
        framed.extend_from_slice(b"\r\n0\r\n\r\n");
        let responder = tokio::spawn(respond_and_withhold(
            listener,
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
             transfer-encoding: chunked\r\n\r\n"
                .to_owned(),
            vec![framed],
            Arc::new(AtomicUsize::new(0)),
            withheld,
        ));
        let response = reqwest::Client::new()
            .get(format!("http://{bound}/api/v1/run"))
            .send()
            .await
            .unwrap();
        let answer = HttpOps::answer(response, ceiling).await;
        match (accepted, answer) {
            (true, Ok((RunAnswer::Rows(rows), _))) => {
                assert_eq!(rows.len(), 1, "identical outputs fold into one row");
                assert_eq!(rows[0].output.len(), OUTPUT_PER_HOST);
            }
            (false, Err(error)) => {
                assert!(error.message.contains("bound"), "{error}");
            }
            (accepted, other) => panic!("ceiling {ceiling}, accepted {accepted}: {other:?}"),
        }
        responder.abort();
    }
}

/// Native HTTPS uses certificate verification, and a caller can add a
/// test CA to one client without changing the process trust store.
///
/// The fixture is an already-installed OpenSSL subprocess so this checks
/// the real rustls client path rather than an HTTP-only test server.
#[cfg(feature = "native")]
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn native_https_rejects_untrusted_and_accepts_explicit_test_ca() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    struct DirectoryGuard(PathBuf);

    impl Drop for DirectoryGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    let suffix = format!(
        "{}-{}",
        process::id(),
        SystemTime::now()
            .duration_since(std_time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let directory =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-tui-tls-{suffix}"));
    fs::create_dir(&directory).unwrap();
    let _directory = DirectoryGuard(directory.clone());
    let root_certificate = directory.join("root.pem");
    let root_key = directory.join("root-key.pem");
    let certificate = directory.join("certificate.pem");
    let key = directory.join("key.pem");
    let csr = directory.join("certificate.csr");
    let extensions = directory.join("extensions.cnf");
    fs::write(directory.join("index.json"), br#"{"ok":true}"#).unwrap();

    let generated = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-days",
            "1",
            "-nodes",
            "-subj",
            "/CN=spacedeck test CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ])
        .arg("-keyout")
        .arg(&root_key)
        .arg("-out")
        .arg(&root_certificate)
        .output()
        .unwrap();
    assert!(
        generated.status.success(),
        "openssl test CA generation failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );

    let generated = Command::new("openssl")
        .args([
            "req",
            "-new",
            "-newkey",
            "rsa:2048",
            "-sha256",
            "-nodes",
            "-subj",
            "/CN=127.0.0.1",
        ])
        .arg("-keyout")
        .arg(&key)
        .arg("-out")
        .arg(&csr)
        .output()
        .unwrap();
    assert!(
        generated.status.success(),
        "openssl server CSR generation failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );
    fs::write(
        &extensions,
        "[server]\nsubjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nextendedKeyUsage=serverAuth\n",
    )
    .unwrap();
    let generated = Command::new("openssl")
        .args(["x509", "-req", "-sha256", "-days", "1"])
        .arg("-in")
        .arg(&csr)
        .arg("-CA")
        .arg(&root_certificate)
        .arg("-CAkey")
        .arg(&root_key)
        .args(["-CAcreateserial", "-out"])
        .arg(&certificate)
        .args(["-extfile"])
        .arg(&extensions)
        .args(["-extensions", "server"])
        .output()
        .unwrap();
    assert!(
        generated.status.success(),
        "openssl server certificate signing failed: {}",
        String::from_utf8_lossy(&generated.stderr)
    );

    let listener = std_net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let server = Command::new("openssl")
        .current_dir(&directory)
        .args(["s_server", "-4", "-quiet", "-WWW"])
        .arg("-accept")
        .arg(format!("127.0.0.1:{port}"))
        .arg("-cert")
        .arg(&certificate)
        .arg("-key")
        .arg(&key)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _server = ChildGuard(server);
    let address = format!("127.0.0.1:{port}");
    let mut ready = false;
    for _ in 0..100 {
        if let Ok(mut socket) = TcpStream::connect(&address) {
            // Complete and close a deliberately invalid TLS connection so
            // s_server returns to accept before the real requests.
            let _ = socket.write_all(b"not tls");
            ready = true;
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    assert!(ready, "openssl s_server did not start");

    let base = format!("https://{address}");
    let untrusted = HttpOps::try_new(&base, "test-token")
        .unwrap()
        .with_request_timeout(Duration::from_secs(3))
        .unwrap();
    let error = untrusted.get("/index.json").await.unwrap_err();
    assert_eq!(error.kind, ops::OpsErrorKind::Transport);
    assert!(
        error.message.to_ascii_lowercase().contains("certificate"),
        "{error}"
    );

    let root = reqwest::Certificate::from_pem(&fs::read(&root_certificate).unwrap()).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(root)
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let mut trusted = HttpOps::try_new(&base, "test-token").unwrap();
    trusted.client = client.clone();
    let body = trusted.get("/index.json").await.unwrap();
    assert_eq!(body["ok"], serde_json::json!(true));

    // Trusting the test CA must not turn off hostname verification. The
    // leaf certificate is valid for the loopback IP only, so `localhost`
    // is a deliberate wrong-hostname request against the same server.
    let mut wrong_host =
        HttpOps::try_new(&format!("https://localhost:{port}"), "test-token").unwrap();
    wrong_host.client = client.clone();
    let error = wrong_host.get("/index.json").await.unwrap_err();
    let message = error.message.to_ascii_lowercase();
    assert_eq!(error.kind, ops::OpsErrorKind::Transport);
    assert!(message.contains("certificate"), "{error}");
    assert!(
        message.contains("localhost") || message.contains("hostname") || message.contains("name"),
        "{error}"
    );
}

/// The same for sessions. The server's `unreachable` rows
/// reach the listing beside the rows it could read; a server that predates
/// them still lists, with the count alone.
#[cfg(feature = "native")]
#[tokio::test]
async fn the_servers_silent_hosts_reach_the_session_listing_named_or_counted() {
    use axum::routing;
    let down = UnreachableHost {
        host: "down".to_owned(),
        error: "could not reach down: connection refused".to_owned(),
        retryable: true,
    };
    let older = serde_json::json!({
        "ok": true,
        "sessions": [{"host": "edge", "name": "train", "backend": "tmux", "exited": false}],
        "summary": {"total": 1, "hosts": 2, "unreachable": 1},
    });
    let mut current = older.clone();
    current["unreachable"] = serde_json::json!([down.to_json()]);
    let named = CancelUnreachable {
        host: down.host,
        error: down.error,
        retryable: down.retryable,
    };
    for (body, expected) in [(current, vec![named]), (older, Vec::new())] {
        let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/api/v1/sessions",
            routing::get(move || {
                let body = body.clone();
                async move { axum::Json(body) }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let ops = HttpOps::try_new(&format!("http://{bound}"), "t").unwrap();
        let result = ops.sessions_with_diagnostics().await.unwrap();
        assert_eq!(result.listing.rows.len(), 1, "{result:?}");
        assert_eq!(result.listing.unreachable, 1, "{result:?}");
        assert_eq!(result.unreachable_hosts, expected, "{result:?}");
        assert_eq!(ops.sessions().await.unwrap().unreachable, 1);
        server.abort();
    }
}

/// The hosts the server could not poll reach the listing: counted, and named
/// with why when the server sends its `unreachable` array. A server
/// that predates the array still lists, with the count alone.
#[cfg(feature = "native")]
#[tokio::test]
async fn the_servers_unreachable_hosts_reach_the_listing_named_or_counted() {
    use axum::routing;
    // The server's own row builder, so a renamed field fails here as well.
    let down = UnreachableHost {
        host: "down".to_owned(),
        error: "could not reach down: connection refused".to_owned(),
        retryable: true,
    };
    let locked = UnreachableHost {
        host: "locked".to_owned(),
        error: "authentication failed for locked: publickey".to_owned(),
        retryable: false,
    };
    let older = serde_json::json!({
        "ok": true,
        "results": [{"job_id": "sd-1", "host": "edge", "status": "running"}],
        "summary": {"total": 1, "hosts": 3, "unreachable": 2},
    });
    let mut current = older.clone();
    current["unreachable"] = serde_json::json!([down.to_json(), locked.to_json()]);
    let named = [down, locked].map(|host| CancelUnreachable {
        host: host.host,
        error: host.error,
        retryable: host.retryable,
    });
    for (body, expected) in [(current, named.to_vec()), (older, Vec::new())] {
        let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let router = axum::Router::new().route(
            "/api/v1/jobs",
            routing::get(move || {
                let body = body.clone();
                async move { axum::Json(body) }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let ops = HttpOps::try_new(&format!("http://{bound}"), "t").unwrap();
        let result = ops.jobs_with_diagnostics(false).await.unwrap();
        assert_eq!(result.listing.rows.len(), 1, "{result:?}");
        assert_eq!(result.listing.unreachable, 2, "{result:?}");
        assert_eq!(result.unreachable_hosts, expected, "{result:?}");
        assert_eq!(ops.jobs(false).await.unwrap().unreachable, 2);
        server.abort();
    }
}

#[test]
fn a_refusal_becomes_the_message_the_server_sent() {
    // 400 with the server's own sentence. This used to be handed on as a
    // body, and `logs` then read `text` out of it — absent — so the pane
    // was blank and said nothing, for a job that does not exist.
    let body = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": false,
        "error": "no job sd-01M0 on any host in that set",
    });
    assert_eq!(
        super::interpret(StatusCode::BAD_REQUEST, body),
        Err(OpsError::refused("no job sd-01M0 on any host in that set"))
    );
}

#[test]
fn a_failure_with_no_body_still_says_something() {
    // A 404 from the router carries no JSON at all, and "expected value at
    // line 1" is not an answer to what went wrong.
    let error = super::interpret(StatusCode::NOT_FOUND, serde_json::Value::Null).unwrap_err();
    assert!(error.message.contains("404"), "{error}");
}

#[test]
fn a_server_error_is_not_an_empty_fleet() {
    // The shape that mattered: 500 used to arrive as a body with no
    // `results`, which `jobs` read as an empty array — a broken server and
    // an idle fleet looking identical.
    let error = super::interpret(
        StatusCode::INTERNAL_SERVER_ERROR,
        serde_json::json!({"ok": false, "error": "the inventory could not be read"}),
    )
    .unwrap_err();
    assert_eq!(error.message, "the inventory could not be read");
}

#[test]
fn a_failed_browser_fetch_names_the_server_and_drops_the_script_wrapper() {
    assert_eq!(
        super::browser_unanswered(
            Some("http://127.0.0.1:47878/deck/api/v1/fleet?x=1"),
            "error sending request: JsValue(TypeError: NetworkError when attempting to fetch resource.)"
        ),
        "cannot reach the spacedeck server at http://127.0.0.1:47878: TypeError: \
         NetworkError when attempting to fetch resource."
    );
    assert_eq!(
        super::browser_unanswered(None, ""),
        "cannot reach the spacedeck server"
    );
}

#[test]
fn an_unreachable_host_is_its_own_row_with_its_reason_beside_it() {
    use spacedeck::contract::{HostResult, HostStatus};
    let mut ok = HostResult::ok("up".to_owned(), 0, String::new(), 5);
    ok.status = HostStatus::Ok;
    let mut down = ok.clone();
    down.host = "down".to_owned();
    down.status = HostStatus::Unreachable;
    down.exit = None;
    down.error = Some("192.0.2.1:22: No route to host".to_owned());
    let mut also_down = down.clone();
    also_down.host = "gone".to_owned();
    let (answer, outcomes) = super::fold_run_results(&[ok, down, also_down]);
    let RunAnswer::Rows(rows) = answer else {
        panic!("rows expected");
    };
    // The host that ran and printed nothing does not share a row with the
    // two that were never reached; those two share one.
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows.iter()
            .any(|row| row.hosts == "up" && row.exit == Some(0))
    );
    assert!(
        rows.iter().any(|row| row.hosts.contains("down")
            && row.hosts.contains("gone")
            && row.exit.is_none())
    );
    assert_eq!(outcomes.len(), 2);
    assert!(
        outcomes
            .iter()
            .all(|outcome| outcome.status == HostStatus::Unreachable
                && outcome.error.as_deref() == Some("192.0.2.1:22: No route to host"))
    );
}

#[test]
fn a_listing_no_host_answered_is_a_retryable_failure_in_the_server_s_words() {
    // `GET /api/v1/jobs` and `/sessions` answer 503 with the listing
    // fields still in the body when no host answered. That must reach the
    // cockpit as a failure — which keeps the previous rows — and never be
    // decoded as the empty listing the body also carries.
    let error = super::interpret(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({
            "ok": false,
            "code": "unreachable",
            "retryable": true,
            "error": "no host answered the jobs listing: 2 of 2 host(s) could not be asked",
            "results": [],
            "summary": {"hosts": 2, "unreachable": 2},
        }),
    )
    .expect_err("a listing nobody answered is not an answer");
    assert_eq!(error.kind, ops::OpsErrorKind::Transport);
    assert!(error.retryable, "{error:?}");
    assert!(
        error
            .message
            .starts_with("no host answered the jobs listing"),
        "{error}"
    );
}

#[test]
fn a_listing_no_host_answered_names_the_hosts_the_server_could_not_ask() {
    // The 503 body still carries the `unreachable` array. Dropping
    // it left the cockpit naming the hosts of an earlier listing only.
    let error = super::interpret(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({
            "ok": false,
            "code": "unreachable",
            "error": "no host answered the jobs listing: 2 of 2 host(s) could not be asked",
            "results": [],
            "unreachable": [
                {"host": "nova", "error": "connection refused", "retryable": true},
                {"host": "zeus", "error": "timed out"},
            ],
            "summary": {"hosts": 2, "unreachable": 2},
        }),
    )
    .expect_err("a listing nobody answered is not an answer");
    assert_eq!(
        error.message,
        "no host answered the jobs listing: 2 of 2 host(s) could not be asked \
         — nova: connection refused; zeus: timed out"
    );
    // A body whose `unreachable` is not a list of named hosts adds nothing.
    let count_only = super::interpret(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({"code": "unreachable", "error": "nobody", "unreachable": 2}),
    )
    .unwrap_err();
    assert_eq!(count_only.message, "nobody");
}

#[test]
fn peek_http_error_codes_preserve_kind_host_and_retryability() {
    let cases = [
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            OpsErrorKind::Other,
            true,
            false,
        ),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "unreachable",
            OpsErrorKind::Transport,
            false,
            false,
        ),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "unreachable",
            OpsErrorKind::Transport,
            true,
            true,
        ),
        (
            StatusCode::NOT_FOUND,
            "not_found",
            OpsErrorKind::NotFound,
            true,
            false,
        ),
        (
            StatusCode::BAD_REQUEST,
            "invalid_arguments",
            OpsErrorKind::Refused,
            true,
            false,
        ),
    ];

    for (status, code, kind, body_retryable, retryable) in cases {
        let error = super::interpret(
            status,
            serde_json::json!({
                "schema": "spacedeck/v1",
                "ok": false,
                "code": code,
                "host": "edge",
                "retryable": body_retryable,
                "error": format!("peek {code}"),
            }),
        )
        .expect_err("a failed peek response is not a success value");
        assert_eq!(error.kind, kind, "{code}: {error:?}");
        assert_eq!(error.host.as_deref(), Some("edge"), "{code}: {error:?}");
        assert_eq!(error.retryable, retryable, "{code}: {error:?}");
        assert_eq!(error.message, format!("peek {code}"));
    }
}

#[test]
fn peek_missing_or_unknown_error_code_keeps_status_fallback() {
    let unknown = super::interpret(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({
            "ok": false,
            "code": "future_code",
            "host": "edge",
            "retryable": false,
            "error": "legacy unavailable",
        }),
    )
    .expect_err("an unknown peek code is not a success value");
    assert_eq!(unknown.kind, OpsErrorKind::Transport, "{unknown:?}");
    assert!(unknown.retryable, "{unknown:?}");
    assert_eq!(unknown.message, "legacy unavailable");

    let missing = super::interpret(
        StatusCode::BAD_REQUEST,
        serde_json::json!({
            "ok": false,
            "host": "edge",
            "retryable": true,
            "error": "legacy refusal",
        }),
    )
    .expect_err("a missing peek code is not a success value");
    assert_eq!(missing.kind, OpsErrorKind::Refused, "{missing:?}");
    assert!(!missing.retryable, "{missing:?}");
    assert_eq!(missing.message, "legacy refusal");
}

#[test]
fn peek_success_preserves_a_valid_empty_pane() {
    let body = serde_json::json!({
        "schema": "spacedeck/v1",
        "host": "edge",
        "session": "main",
        "backend": "tmux",
        "text": "",
    });
    assert_eq!(super::interpret(StatusCode::OK, body.clone()), Ok(body));
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_reads_empty_and_preserves_internal_failure_from_fixture() {
    use axum::routing;

    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = axum::Router::new()
        .route(
            "/api/v1/sessions/edge/main",
            routing::get(|| async {
                axum::Json(serde_json::json!({
                    "schema": "spacedeck/v1",
                    "host": "edge",
                    "session": "main",
                    "backend": "tmux",
                    "text": "",
                }))
            }),
        )
        .route(
            "/api/v1/sessions/edge/broken",
            routing::get(|| async {
                (
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(serde_json::json!({
                        "schema": "spacedeck/v1",
                        "ok": false,
                        "code": "internal",
                        "host": "edge",
                        "retryable": false,
                        "error": "pane dump failed",
                    })),
                )
            }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ops = HttpOps::try_new(&format!("http://{bound}"), "test-token").unwrap();
    let empty = time::timeout(Duration::from_secs(2), ops.peek("edge", "main")).await;
    let internal = time::timeout(Duration::from_secs(2), ops.peek("edge", "broken")).await;
    server.abort();
    let _ = server.await;

    assert_eq!(empty.expect("empty peek fixture timed out").unwrap(), "");
    let error = internal
        .expect("internal peek fixture timed out")
        .expect_err("internal peek response unexpectedly succeeded");
    assert_eq!(error.kind, OpsErrorKind::Other, "{error:?}");
    assert_eq!(error.host.as_deref(), Some("edge"), "{error:?}");
    assert!(!error.retryable, "{error:?}");
    assert_eq!(error.message, "pane dump failed");
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_decode_and_mismatch_failures_keep_requested_host() {
    use axum::http::StatusCode;
    use axum::routing;

    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = axum::Router::new()
        .route(
            "/api/v1/sessions/edge/malformed",
            routing::get(|| async { (StatusCode::OK, "not json") }),
        )
        .route(
            "/api/v1/sessions/edge/shape",
            routing::get(|| async { axum::Json(serde_json::json!({"schema": "spacedeck/v1"})) }),
        )
        .route(
            "/api/v1/sessions/edge/identity",
            routing::get(|| async {
                axum::Json(serde_json::json!({
                    "schema": "spacedeck/v1",
                    "host": "other",
                    "session": "identity",
                    "backend": "tmux",
                    "text": "pane",
                }))
            }),
        )
        .route(
            "/api/v1/sessions/edge/backend",
            routing::get(|| async {
                axum::Json(serde_json::json!({
                    "schema": "spacedeck/v1",
                    "host": "edge",
                    "session": "backend",
                    "backend": "screen",
                    "text": "pane",
                }))
            }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ops = HttpOps::try_new(&format!("http://{bound}"), "test-token").unwrap();
    let malformed = time::timeout(Duration::from_secs(2), ops.peek("edge", "malformed"))
        .await
        .expect("malformed peek fixture timed out")
        .expect_err("malformed peek response unexpectedly succeeded");
    let shape = time::timeout(Duration::from_secs(2), ops.peek("edge", "shape"))
        .await
        .expect("shape peek fixture timed out")
        .expect_err("misshapen peek response unexpectedly succeeded");
    let identity = time::timeout(Duration::from_secs(2), ops.peek("edge", "identity"))
        .await
        .expect("identity peek fixture timed out")
        .expect_err("mismatched identity response unexpectedly succeeded");
    let backend = time::timeout(
        Duration::from_secs(2),
        ops.peek_for_backend("edge", "backend", Backend::Tmux),
    )
    .await
    .expect("backend peek fixture timed out")
    .expect_err("mismatched backend response unexpectedly succeeded");
    server.abort();
    let _ = server.await;

    for error in [&malformed, &shape, &identity, &backend] {
        assert_eq!(error.kind, OpsErrorKind::Transport, "{error:?}");
        assert_eq!(error.host.as_deref(), Some("edge"), "{error:?}");
        assert!(!error.retryable, "{error:?}");
    }
    // A body that is not JSON fails in the bounded reader, one that is
    // JSON of the wrong shape in the decode; both name the host.
    assert_eq!(malformed.message, "200 OK: the server sent no JSON body");
    assert!(
        shape.message.starts_with("invalid session peek response:"),
        "{shape:?}"
    );
    assert_eq!(
        identity.message,
        "session peek response named other/identity (\"tmux\"); expected edge/identity"
    );
    assert_eq!(
        backend.message,
        "session peek response named edge/backend (\"screen\"); expected edge/backend (tmux)"
    );
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_keeps_literal_identity_and_prefix_for_path_route() {
    let server = EchoServer::start().await;
    let ops = HttpOps::try_new(&server.base, "test-token").unwrap();
    let cases = [
        ("edge", "main"),
        ("peek", "main"),
        ("host with space", "session with space"),
        ("mix;?#[=]", "name;?#[=]"),
        ("hôte λ", "séssion 🚀"),
        ("host/part", "session/part"),
        (r"host\part", r"session\part"),
        ("host%2E", "session%2E"),
    ];
    for (host, session) in cases {
        let text = time::timeout(Duration::from_secs(2), ops.peek(host, session))
            .await
            .unwrap()
            .unwrap_or_else(|error| panic!("peek {host:?}/{session:?}: {error}"));
        assert_eq!(text, "echo", "peek {host:?}/{session:?}");
    }
    let requests = server.requests.lock().unwrap().clone();
    server.stop().await;

    assert_eq!(requests.len(), cases.len(), "{requests:?}");
    for (request, (host, session)) in requests.iter().zip(cases.iter().copied()) {
        let parsed = reqwest::Url::parse(&format!("http://fixture{request}")).unwrap();
        let path = parsed.path();
        assert_eq!(
            parsed.query(),
            None,
            "legacy path unexpectedly has query: {request}"
        );
        let suffix = path.strip_prefix("/prefix/api/v1/sessions/").unwrap();
        let (raw_host, raw_session) = suffix.split_once('/').unwrap();
        assert!(
            !raw_session.contains('/'),
            "session escaped as extra path: {request}"
        );
        assert!(!raw_host.contains(['/', '?', '#', '\\', ' ']));
        assert!(!raw_session.contains(['/', '?', '#', '\\', ' ']));
        if host == "host/part" || session == "session/part" {
            assert!(
                raw_host.contains("%2F") || raw_session.contains("%2F"),
                "slash was not encoded as a path component: {request}"
            );
        }
        if session == "session%2E" {
            assert!(raw_session.contains("%252E"), "{request}");
        }
    }
    assert_eq!(
        requests[0].split('?').next(),
        Some("/prefix/api/v1/sessions/edge/main"),
        "ordinary names retain the legacy route"
    );
    assert_eq!(
        requests[1].split('?').next(),
        Some("/prefix/api/v1/sessions/peek/main"),
        "a host named peek retains the legacy two-component route"
    );
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_uses_prefixed_query_alias_for_dot_components() {
    let server = EchoServer::start().await;
    let ops = HttpOps::try_new(&server.base, "test-token").unwrap();
    let cases = [(".", "main"), ("edge", ".."), ("..", ".")];
    for (host, session) in cases {
        let text = time::timeout(Duration::from_secs(2), ops.peek(host, session))
            .await
            .unwrap()
            .unwrap_or_else(|error| panic!("dot peek {host:?}/{session:?}: {error}"));
        assert_eq!(text, "echo", "dot peek {host:?}/{session:?}");
    }
    let requests = server.requests.lock().unwrap().clone();
    server.stop().await;

    assert_eq!(requests.len(), cases.len(), "{requests:?}");
    for (request, (host, session)) in requests.iter().zip(cases) {
        let parsed = reqwest::Url::parse(&format!("http://fixture{request}")).unwrap();
        assert_eq!(
            parsed.path(),
            "/prefix/api/v1/sessions/peek",
            "dot identity used the wrong route: {request}"
        );
        let query: Vec<_> = parsed.query_pairs().into_owned().collect();
        assert_eq!(query.len(), 2, "unexpected query fields: {request}");
        let query: BTreeMap<_, _> = query.into_iter().collect();
        assert_eq!(query.get("host").map(String::as_str), Some(host));
        assert_eq!(query.get("session").map(String::as_str), Some(session));
        assert!(!query.contains_key("backend"), "{request}");
        assert!(!query.contains_key("lines"), "{request}");
    }
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_refuses_empty_and_control_session_before_network() {
    let server = EchoServer::start().await;
    let ops = HttpOps::try_new(&server.base, "test-token").unwrap();
    for session in ["", "bad\nname", "bad\u{7f}name"] {
        let error = time::timeout(Duration::from_secs(2), ops.peek("edge", session))
            .await
            .unwrap()
            .expect_err("invalid session unexpectedly reached HTTP");
        assert_eq!(error.kind, OpsErrorKind::Refused, "{session:?}: {error:?}");
    }
    assert!(server.requests.lock().unwrap().is_empty());
    server.stop().await;
}

#[cfg(feature = "native")]
#[tokio::test]
async fn http_peek_for_backend_sends_and_checks_selected_backend() {
    let server = EchoServer::start().await;
    let ops = HttpOps::try_new(&server.base, "test-token").unwrap();

    let text = ops
        .peek_for_backend("edge", "main", Backend::Tmux)
        .await
        .expect("selected-backend peek");
    assert_eq!(text, "echo");
    let requests = server.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "unexpected requests: {requests:?}");
    let parsed = reqwest::Url::parse(&format!("http://fixture{}", requests[0])).unwrap();
    let query: BTreeMap<_, _> = parsed.query_pairs().into_owned().collect();
    assert_eq!(query.get("backend").map(String::as_str), Some("tmux"));
    assert_eq!(query.get("lines").map(String::as_str), None);
}

#[test]
fn the_token_refusal_keeps_its_own_words() {
    assert_eq!(
        super::interpret(StatusCode::UNAUTHORIZED, serde_json::Value::Null),
        Err(OpsError::refused("the server refused the token"))
    );
}

#[test]
fn a_gateway_failure_is_worth_asking_again_and_a_refusal_is_not() {
    // The distinction the seam exists to carry: a 502 is the server
    // having failed to reach the fleet, which the next refresh may well
    // find working; a 403 is an answer, and asking again gets the same
    // one.
    let gateway = super::interpret(StatusCode::BAD_GATEWAY, serde_json::Value::Null)
        .expect_err("a 502 is not an answer");
    assert_eq!(gateway.kind, ops::OpsErrorKind::Transport);
    assert!(gateway.retryable, "{gateway:?}");
    let refused = super::interpret(StatusCode::FORBIDDEN, serde_json::Value::Null)
        .expect_err("a 403 is not an answer");
    assert_eq!(refused.kind, ops::OpsErrorKind::Refused);
    assert!(!refused.retryable, "{refused:?}");
}

#[test]
fn a_success_is_passed_through_whole() {
    let body = serde_json::json!({"ok": true, "results": [1, 2, 3]});
    assert_eq!(super::interpret(StatusCode::OK, body.clone()), Ok(body));
}

/// Cancel and wake must retain a 202 plan as a plan, with its token and
/// canonical request available to the caller for the second request.
#[cfg(feature = "native")]
#[tokio::test]
async fn gated_cancel_and_wake_responses_remain_plans() {
    use axum::routing;

    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = axum::Router::new()
        .route(
            "/api/v1/capabilities",
            routing::get(|| async {
                axum::Json(serde_json::json!({
                    "schema": "spacedeck/v1",
                    "api_version": "spacedeck/http/v1",
                    "approval_version": "spacedeck/approval/v2",
                    "features": {
                        "plan_only": true,
                        "narrowed_sync": true,
                        "safe_plan_summaries": true,
                        "typed_mutations": true,
                    },
                }))
            }),
        )
        .route(
            "/api/v1/jobs/{id}/cancel",
            routing::post(|| async {
                (
                    StatusCode::ACCEPTED,
                    axum::Json(serde_json::json!({
                        "confirmation_required": true,
                        "plan_token": "plan-cancel",
                        "expires_at": 2_000_000_000u64,
                        "action": "job_cancel",
                        "summary": "cancel one job on edge",
                        "hosts": ["edge"],
                        "next_step": "confirm job cancellation",
                    })),
                )
            }),
        )
        .route(
            "/api/v1/wake",
            routing::post(|| async {
                (
                    StatusCode::ACCEPTED,
                    axum::Json(serde_json::json!({
                        "confirmation_required": true,
                        "plan_token": "plan-wake",
                        "expires_at": 2_000_000_000u64,
                        "action": "wake",
                        "summary": "wake edge",
                        "hosts": ["edge"],
                        "next_step": "confirm wake",
                    })),
                )
            }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ops = HttpOps::try_new(&format!("http://{bound}"), "test-token").unwrap();

    let cancel = ops
        .cancel(&CancelRequest::new("sd-01JQZ0000000000000000000"))
        .await
        .unwrap();
    let Gated::Plan(cancel_plan) = cancel else {
        panic!("cancel confirmation was reported as completed: {cancel:?}");
    };
    assert_eq!(cancel_plan.token, "plan-cancel");
    assert_eq!(cancel_plan.request.job, "sd-01JQZ0000000000000000000");

    let wake = ops.wake(&WakeRequest::new("edge")).await.unwrap();
    let Gated::Plan(wake_plan) = wake else {
        panic!("wake confirmation was reported as completed: {wake:?}");
    };
    assert_eq!(wake_plan.token, "plan-wake");
    assert_eq!(wake_plan.request.host, "edge");
    server.abort();
}

#[test]
fn server_watch_status_decodes_the_canonical_snapshot() {
    let body = serde_json::json!({
        "schema": contract::SCHEMA,
        "ok": true,
        "operation_id": "watch-1",
        "kind": "gang",
        "state": "running",
        "attached": true,
        "lease_remaining_secs": 20,
        "heartbeat_after_secs": null,
        "events": [],
        "events_truncated": false,
        "summary": "watch gang \"study-42\"",
        "error": null,
        "snapshot": {
            "manifest_id": "manifest-1",
            "found_on": "edge",
            "members": [{"job_id": "job-1", "host": "edge", "rank": 0}],
            "policy": "notify",
            "grace_secs": 7,
        },
    });

    let status = HttpOps::watch_status_answer(body).expect("canonical status decodes");
    assert_eq!(
        status.snapshot,
        Some(GangWatchSnapshot {
            manifest_id: "manifest-1".to_owned(),
            run_id: None,
            found_on: "edge".to_owned(),
            members: vec![GangWatchMember {
                job_id: "job-1".to_owned(),
                host: "edge".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Notify,
            grace_secs: 7,
        })
    );
}

#[test]
fn watch_confirmation_uses_the_canonical_snapshot_wire_shape() {
    let request = WatchStartRequest {
        control_id: WatchControlId::try_new("browser-watch-control").expect("control id"),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 7,
        }),
        plan_only: false,
        plan_token: Some("plan-1".to_owned()),
        snapshot: Some(GangWatchSnapshot {
            manifest_id: "manifest-1".to_owned(),
            run_id: None,
            found_on: "edge".to_owned(),
            members: vec![GangWatchMember {
                job_id: "job-1".to_owned(),
                host: "edge".to_owned(),
                rank: Some(0),
            }],
            policy: WatchPolicy::Kill,
            grace_secs: 7,
        }),
    };

    let body = super::watch_request(&request);
    assert_eq!(body["on_worker_exit"], serde_json::json!("kill"));
    assert_eq!(body["snapshot"]["found_on"], serde_json::json!("edge"));
    assert_eq!(body["snapshot"]["policy"], serde_json::json!("kill"));
    assert!(body.get("run_id").is_none());
    assert!(body["snapshot"].get("run_id").is_none());
    assert!(body["snapshot"].get("manifest_host").is_none());
    assert!(body["snapshot"].get("on_worker_exit").is_none());

    let run_id = test_run_id('1');
    let mut selected = request;
    let WatchSpec::Gang(spec) = &mut selected.spec else {
        panic!("selected watch request must remain a gang");
    };
    spec.run_id = Some(run_id.clone());
    selected.snapshot.as_mut().unwrap().run_id = Some(run_id.clone());
    let body = super::watch_request(&selected);
    assert_eq!(body["run_id"], serde_json::json!(run_id.as_str()));
    assert_eq!(
        body["snapshot"]["run_id"],
        serde_json::json!(run_id.as_str())
    );
}

#[test]
fn gang_watch_plan_binds_top_level_and_snapshot_run_identity() {
    let run_id = test_run_id('2');
    let request = WatchStartRequest {
        control_id: WatchControlId::try_new("watch-plan-control").expect("control id"),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 7,
        }),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    };
    let body = serde_json::json!({
        "confirmation_required": true,
        "plan_token": "watch-plan",
        "expires_at": 100,
        "action": "watch",
        "summary": "watch gang study-42",
        "hosts": ["edge"],
        "next_step": "confirm",
        "run_id": run_id.as_str(),
        "snapshot": {
            "manifest_id": "study-42",
            "run_id": run_id.as_str(),
            "found_on": "authority",
            "members": [{"job_id": "job-1", "host": "edge", "rank": 0}],
            "policy": "kill",
            "grace_secs": 7,
        }
    });

    let answer = HttpOps::watch_start_answer(body, &request).expect("valid gang plan");
    let WatchStartAnswer::Planned { request, .. } = answer else {
        panic!("gang watch plan executed: {answer:?}");
    };
    let WatchSpec::Gang(spec) = request.spec else {
        panic!("gang watch plan changed kind");
    };
    assert_eq!(spec.run_id, Some(run_id.clone()));
    assert_eq!(
        request
            .snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.run_id.clone()),
        Some(run_id)
    );
}

#[test]
fn gang_watch_plan_refuses_changed_run_identity() {
    let requested = test_run_id('3');
    let resolved = test_run_id('4');
    let request = WatchStartRequest {
        control_id: WatchControlId::try_new("watch-plan-change").expect("control id"),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id: Some(requested),
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 7,
        }),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    };
    let body = serde_json::json!({
        "confirmation_required": true,
        "plan_token": "watch-plan",
        "expires_at": 100,
        "action": "watch",
        "summary": "watch gang study-42",
        "hosts": ["edge"],
        "next_step": "confirm",
        "run_id": resolved.as_str(),
        "snapshot": {
            "manifest_id": "study-42",
            "run_id": resolved.as_str(),
            "found_on": "authority",
            "members": [{"job_id": "job-1", "host": "edge", "rank": 0}],
            "policy": "kill",
            "grace_secs": 7,
        }
    });

    let error = HttpOps::watch_start_answer(body, &request).unwrap_err();
    assert!(error.message.contains("selected run ID changed"), "{error}");
}

/// A browser timestamp becomes whole Unix seconds; one that is not a time —
/// negative, infinite or not a number — is zero rather than a wrapped value.
#[test]
fn a_browser_timestamp_becomes_whole_seconds_or_zero() {
    assert_eq!(super::secs_from_millis(1_700_000_000_999.0), 1_700_000_000);
    assert_eq!(super::secs_from_millis(999.0), 0);
    assert_eq!(super::secs_from_millis(0.0), 0);
    assert_eq!(super::secs_from_millis(-1_000.0), 0);
    assert_eq!(super::secs_from_millis(f64::NAN), 0);
    assert_eq!(super::secs_from_millis(f64::INFINITY), 0);
}

fn gang_watch_plan_request(run_id: Option<RunId>) -> WatchStartRequest {
    WatchStartRequest {
        control_id: WatchControlId::try_new("watch-plan-checks").expect("control id"),
        spec: WatchSpec::Gang(GangWatchSpec {
            gang_id: "study-42".to_owned(),
            run_id,
            on: "@all".to_owned(),
            interval_secs: 2,
            grace_secs: 7,
        }),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    }
}

/// A watch plan body with the given top-level run ID and snapshot.
fn watch_plan_body(
    run_id: Option<&RunId>,
    snapshot: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut body = serde_json::json!({
        "confirmation_required": true,
        "plan_token": "watch-plan",
        "expires_at": 100,
        "action": "watch",
        "summary": "watch gang study-42",
        "hosts": ["edge"],
        "next_step": "confirm",
    });
    if let Some(run_id) = run_id {
        body["run_id"] = serde_json::Value::String(run_id.as_str().to_owned());
    }
    if let Some(snapshot) = snapshot {
        body["snapshot"] = snapshot;
    }
    body
}

fn watch_plan_snapshot(manifest_id: &str, run_id: Option<&RunId>) -> serde_json::Value {
    let mut snapshot = serde_json::json!({
        "manifest_id": manifest_id,
        "found_on": "authority",
        "members": [{"job_id": "job-1", "host": "edge", "rank": 0}],
        "policy": "kill",
        "grace_secs": 7,
    });
    if let Some(run_id) = run_id {
        snapshot["run_id"] = serde_json::Value::String(run_id.as_str().to_owned());
    }
    snapshot
}

/// A gang watch plan is confirmable only with the membership it was planned
/// against: a plan with no snapshot, an unreadable one, or one for another
/// gang is refused as a broken answer, never retried.
#[test]
fn gang_watch_plan_needs_the_membership_snapshot_of_the_requested_gang() {
    let request = gang_watch_plan_request(None);
    let refusals = [
        (None, "membership snapshot is missing"),
        (
            Some(serde_json::json!({"manifest_id": 7})),
            "invalid gang watch plan snapshot: ",
        ),
        (
            Some(watch_plan_snapshot("another-gang", None)),
            "membership snapshot does not match request",
        ),
    ];
    for (snapshot, said) in refusals {
        let error = HttpOps::watch_start_answer(watch_plan_body(None, snapshot), &request)
            .expect_err("a plan without its membership was accepted");
        assert!(error.message.contains(said), "{said}: {error}");
        assert_eq!(error.kind, OpsErrorKind::Transport, "{said}");
        assert!(!error.retryable, "{said}");
    }
}

/// The run a gang watch plan names must be the run its snapshot names: an
/// uncoordinated plan binds no run, and a plan whose two run identities
/// disagree, or that names one in only one place, is refused.
#[test]
fn gang_watch_plan_run_identity_must_agree_with_its_snapshot() {
    let (planned, other) = (test_run_id('5'), test_run_id('6'));

    let body = watch_plan_body(None, Some(watch_plan_snapshot("study-42", None)));
    let answer = HttpOps::watch_start_answer(body, &gang_watch_plan_request(None))
        .expect("an uncoordinated gang plan");
    let WatchStartAnswer::Planned { request, .. } = answer else {
        panic!("gang watch plan executed: {answer:?}");
    };
    assert_eq!(request.plan_token.as_deref(), Some("watch-plan"));
    assert!(!request.plan_only);
    let WatchSpec::Gang(spec) = &request.spec else {
        panic!("gang watch plan changed kind");
    };
    assert_eq!(spec.run_id, None);
    assert_eq!(
        request.snapshot.map(|snapshot| snapshot.manifest_id),
        Some("study-42".to_owned())
    );

    let mismatched = watch_plan_body(
        Some(&planned),
        Some(watch_plan_snapshot("study-42", Some(&other))),
    );
    let error = HttpOps::watch_start_answer(mismatched, &gang_watch_plan_request(None))
        .expect_err("a snapshot of another run was accepted");
    assert!(
        error
            .message
            .contains("snapshot run ID does not match selector"),
        "{error}"
    );

    let one_sided = [
        watch_plan_body(Some(&planned), Some(watch_plan_snapshot("study-42", None))),
        watch_plan_body(None, Some(watch_plan_snapshot("study-42", Some(&planned)))),
    ];
    for body in one_sided {
        let error = HttpOps::watch_start_answer(body, &gang_watch_plan_request(None))
            .expect_err("a run named in one place only was accepted");
        assert!(
            error
                .message
                .contains("coordinated run selector and snapshot do not match"),
            "{error}"
        );
    }
    // An uncoordinated plan cannot answer a request that selected a run.
    let body = watch_plan_body(None, Some(watch_plan_snapshot("study-42", None)));
    let error = HttpOps::watch_start_answer(body, &gang_watch_plan_request(Some(planned)))
        .expect_err("a selected run was dropped");
    assert!(
        error
            .message
            .contains("coordinated run selector and snapshot do not match"),
        "{error}"
    );
}

/// A sync watch plan carries no membership: its confirmation is the request
/// that was planned, with the plan's token.
#[test]
fn sync_watch_plan_confirms_the_planned_request_with_the_plan_token() {
    let request = WatchStartRequest {
        control_id: WatchControlId::try_new("watch-plan-sync-profile").expect("control id"),
        spec: WatchSpec::Sync(ops::SyncWatchSpec {
            profile: "nightly".to_owned(),
            on: Some("edge".to_owned()),
        }),
        plan_only: true,
        plan_token: None,
        snapshot: None,
    };

    let answer = HttpOps::watch_start_answer(watch_plan_body(None, None), &request)
        .expect("a sync watch plan");

    let WatchStartAnswer::Planned {
        plan_token,
        request: planned,
        ..
    } = answer
    else {
        panic!("sync watch plan executed: {answer:?}");
    };
    assert_eq!(plan_token, "watch-plan");
    assert_eq!(planned.plan_token.as_deref(), Some("watch-plan"));
    assert!(!planned.plan_only);
    assert_eq!(planned.spec, request.spec);
    assert_eq!(planned.snapshot, None);
}

/// An HTTP submit whose plan flag, plan token and run ID do not belong
/// together is refused before the server is asked anything.
#[tokio::test]
async fn http_submit_refuses_plan_fields_that_do_not_belong_together() {
    // Port 1 answers nothing: a request that reached the network would be an
    // unanswered transport failure, not one of these refusals.
    let ops = HttpOps::try_new("http://127.0.0.1:1", "test-token").unwrap();
    let run_id = test_run_id('7').as_str().to_owned();
    let request = |plan_only: bool, plan_token: Option<&str>, run_id: Option<&str>| {
        let mut request = ops::SubmitRequest::text("name = 'matrix'", "idempotency");
        request.plan_only = plan_only;
        request.plan_token = plan_token.map(str::to_owned);
        request.run_id = run_id.map(str::to_owned);
        request
    };
    let refusals = [
        (
            request(true, Some("plan"), Some(&run_id)),
            "a plan-only request cannot also consume a plan token",
        ),
        (
            request(false, None, Some(&run_id)),
            "a submit run ID is accepted only while confirming its plan",
        ),
        (
            request(false, Some("plan"), None),
            "the coordinated run ID from the submit plan is required for confirmation",
        ),
    ];
    for (request, said) in refusals {
        let error = ops.submit(&request).await.expect_err(said);
        assert_eq!(error.message, said);
        assert_eq!(error.kind, OpsErrorKind::Refused, "{said}");
    }
    let mut file = request(true, None, None);
    file.manifest = ops::ManifestInput::File("sweep.toml".to_owned());
    let error = ops.submit(&file).await.expect_err("a file path was sent");
    assert_eq!(
        error.message,
        "HTTP submit accepts manifest text, not a server-side file path"
    );
    let malformed = request(false, Some("plan"), Some("not-a-run-id"));
    let error = ops
        .submit(&malformed)
        .await
        .expect_err("a malformed run ID");
    assert_eq!(error.kind, OpsErrorKind::Refused, "{error:?}");
}

/// Serves one capabilities document and counts the mutations that got past it.
#[cfg(feature = "native")]
async fn capabilities_server(
    capabilities: serde_json::Value,
) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
    use axum::routing;

    let listener = net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let posted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&posted);
    let router = axum::Router::new()
        .route(
            "/api/v1/capabilities",
            routing::get(move || async move { axum::Json(capabilities) }),
        )
        .route(
            "/api/v1/wake",
            routing::post(move || async move {
                counter.fetch_add(1, atomic::Ordering::SeqCst);
                StatusCode::INTERNAL_SERVER_ERROR
            }),
        );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{bound}"), posted, server)
}

/// A server that does not advertise the mutation protocol or every safety
/// feature this client relies on is never sent the mutation: an old server
/// would run a preview or widen a narrowed sync.
#[cfg(feature = "native")]
#[tokio::test]
async fn a_server_without_the_mutation_contract_is_never_sent_a_mutation() {
    let features = |typed_mutations: bool| {
        serde_json::json!({
            "plan_only": true,
            "narrowed_sync": true,
            "safe_plan_summaries": true,
            "typed_mutations": typed_mutations,
        })
    };
    let documents = [
        (
            serde_json::json!({
                "schema": "spacedeck/v1",
                "api_version": "spacedeck/http/v1",
                "approval_version": "spacedeck/approval/v1",
                "features": features(true),
            }),
            OpsErrorKind::Unsupported,
            "the server does not advertise the supported mutation protocol",
        ),
        (
            serde_json::json!({
                "schema": "spacedeck/v1",
                "api_version": "spacedeck/http/v1",
                "approval_version": "spacedeck/approval/v2",
                "features": features(false),
            }),
            OpsErrorKind::Unsupported,
            "the server does not advertise all required mutation safety features",
        ),
        (
            serde_json::json!({"schema": "spacedeck/v1"}),
            OpsErrorKind::Transport,
            "invalid capabilities response: ",
        ),
    ];
    for (document, kind, said) in documents {
        let (base, posted, server) = capabilities_server(document).await;
        let ops = HttpOps::try_new(&base, "test-token").unwrap();

        let error = ops
            .wake(&WakeRequest::new("edge"))
            .await
            .expect_err("a mutation was sent to a server without the contract");

        assert!(error.message.contains(said), "{said}: {error}");
        assert_eq!(error.kind, kind, "{said}");
        assert_eq!(posted.load(atomic::Ordering::SeqCst), 0, "{said}");
        server.abort();
    }
}
