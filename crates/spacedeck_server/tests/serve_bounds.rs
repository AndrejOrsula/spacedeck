//! The listener's own bounds, driven through the path `spacedeck serve` takes
//!
//!
//! `axum::serve` set no header timer, so a peer that sent half a request head
//! held its connection open indefinitely (300 of them stayed open 55 s), and
//! the sixteen pre-authentication WebSocket slots were global, so one
//! token-less peer could keep the browser cockpit out. A request body was read
//! before its token was checked, with nothing bounding the read, so a head
//! promising a body and then silence held a connection without any token. The
//! per-address shares exempt loopback peers — every client behind `tailscale
//! serve` is one — so they are unit-tested on their keying in `http.rs`, and
//! what these tests prove over loopback is that the global connection cap and
//! the loopback peers' one shared pre-authentication bucket still hold.
//! These tests serve through [`spacedeck_server::http::serve_listener`], which is what
//! `serve_http` calls, with limits short enough that none of them waits more
//! than a couple of seconds.

#![cfg(feature = "http")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use spacedeck::Inventory;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::Spacedeck;
use spacedeck_server::http::{ServeLimits, serve_listener};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const TOKEN: &str = "correct-horse-battery-staple";
static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

/// Synthetic unreachable fleet: listener tests never open an SSH connection.
struct UnreachableTransport;

impl Transport for UnreachableTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "synthetic unavailable host".to_owned(),
            })
        })
    }
}

fn deck() -> Spacedeck {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let (config, inventory) = Inventory::from_toml("[hosts.h1]\naddr = \"h1.example\"\n").unwrap();
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-serve-bounds-{}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    Spacedeck::new_with_transport(
        config,
        inventory,
        std::sync::Arc::new(UnreachableTransport),
        PlanStore::at(dir),
        None,
        None,
        None,
    )
}

/// Serves `app` on a loopback port until `shutdown` fires.
async fn serve(
    app: axum::Router,
    limits: ServeLimits,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(serve_listener(listener, app, limits, async move {
        let _ = stopped.await;
    }));
    (bound, stop, server)
}

/// Reads until the peer closes, and says how long that took.
async fn time_until_closed(stream: &mut tokio::net::TcpStream, bound: Duration) -> Duration {
    let started = Instant::now();
    let mut buffer = [0_u8; 1024];
    loop {
        let Ok(read) =
            tokio::time::timeout_at((started + bound).into(), stream.read(&mut buffer)).await
        else {
            panic!("the connection was still open after {bound:?}");
        };
        match read {
            Ok(0) | Err(_) => return started.elapsed(),
            // A 408 or similar before the close is fine; the close is the point.
            Ok(_) => {}
        }
    }
}

type Socket = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

async fn event_socket(server: SocketAddr) -> Result<Socket, tokio_tungstenite::tungstenite::Error> {
    let stream = tokio::net::TcpStream::connect(server).await.unwrap();
    tokio_tungstenite::client_async(format!("ws://{server}/api/v1/events"), stream)
        .await
        .map(|(socket, _)| socket)
}

#[tokio::test]
async fn a_partial_request_head_is_closed_at_the_header_deadline() {
    let mut limits = ServeLimits::default();
    limits.header_read_timeout = Duration::from_millis(400);
    let app = spacedeck_server::http::router(deck(), TOKEN.to_owned());
    let (bound, stop, server) = serve(app, limits).await;

    let mut stream = tokio::net::TcpStream::connect(bound).await.unwrap();
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\n")
        .await
        .unwrap();
    let elapsed = time_until_closed(&mut stream, Duration::from_secs(3)).await;
    assert!(
        elapsed >= Duration::from_millis(300),
        "closed before the deadline: {elapsed:?}"
    );

    // A complete request on a fresh connection is still answered.
    let mut stream = tokio::net::TcpStream::connect(bound).await.unwrap();
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("the listener stopped")
        .unwrap();
}

/// The global ceiling on sockets waiting for their token frame (`http.rs`).
const MAX_UNAUTHENTICATED_SOCKETS: usize = 16;

/// The share of that ceiling every loopback peer together may hold (`http.rs`).
const MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS: usize = 12;
const _: () = assert!(MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS < MAX_UNAUTHENTICATED_SOCKETS);

#[tokio::test]
async fn loopback_peers_share_one_pre_authentication_bucket_below_the_ceiling() {
    let app = spacedeck_server::http::router(deck(), TOKEN.to_owned());
    let (bound, stop, server) = serve(app, ServeLimits::default()).await;

    // Loopback has no per-address share — behind `tailscale serve` it is every
    // client at once — so it may take more than one peer's quota of token-less
    // sockets. It may not take the whole ceiling: another local account used
    // to hold all sixteen, renewing them every deadline, and keep out a
    // cockpit connecting to a directly bound tailnet address.
    assert!(
        ServeLimits::default().max_pending_sockets_per_peer < MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS
    );
    let mut held = Vec::new();
    for _ in 0..MAX_LOOPBACK_UNAUTHENTICATED_SOCKETS {
        held.push(
            event_socket(bound)
                .await
                .expect("a socket within the loopback share"),
        );
    }
    // The share holds: the next one is refused at the HTTP boundary, with
    // places left under the global ceiling for peers that are not loopback.
    match event_socket(bound).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        Ok(_) => panic!("a loopback socket past the loopback share was upgraded"),
        Err(other) => panic!("unexpected refusal: {other:?}"),
    }

    // A held socket that goes away gives its place back, and the token opens
    // the stream exactly as before.
    drop(held.pop());
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut cockpit = loop {
        match event_socket(bound).await {
            Ok(socket) => break socket,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("the released place never came back: {error:?}"),
        }
    };
    {
        use futures::{SinkExt as _, StreamExt as _};
        cockpit
            .send(tokio_tungstenite::tungstenite::Message::Text(
                TOKEN.to_owned().into(),
            ))
            .await
            .unwrap();
        // An unreachable host still yields a valid sample. EOF, timeout,
        // socket errors and unrelated frames cannot establish a usable stream.
        let frame = tokio::time::timeout(Duration::from_secs(3), cockpit.next())
            .await
            .expect("authenticated event stream timed out")
            .expect("authenticated event stream ended")
            .expect("authenticated event stream socket error");
        let tokio_tungstenite::tungstenite::Message::Text(text) = frame else {
            panic!("expected an authenticated sample, received {frame:?}");
        };
        let event: serde_json::Value = serde_json::from_str(&text).expect("sample JSON");
        assert_eq!(event["schema"], "spacedeck/v1");
        assert_eq!(event["type"], "sample");
        assert_eq!(event["sample"]["host"], "h1");
        assert_eq!(event["sample"]["reachable"], false);
    }

    drop(held);
    drop(cockpit);
    stop.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}

#[tokio::test]
async fn loopback_peers_are_held_to_the_global_connection_cap() {
    let mut limits = ServeLimits::default();
    limits.max_connections = 2;
    limits.max_connections_per_peer = 1;
    let app = axum::Router::new().route("/", axum::routing::get(|| async { "ok" }));
    let (bound, stop, server) = serve(app, limits).await;

    // Past the per-peer quota of one, and still served: loopback has no share.
    let mut first = tokio::net::TcpStream::connect(bound).await.unwrap();
    let mut second = tokio::net::TcpStream::connect(bound).await.unwrap();
    for stream in [&mut first, &mut second] {
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .unwrap();
        let mut buffer = [0_u8; 256];
        let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buffer))
            .await
            .expect("a loopback connection past the per-peer quota was answered")
            .unwrap();
        assert!(buffer[..read].starts_with(b"HTTP/1.1 200"));
    }

    // The global cap holds: a third is not served while both are open...
    let mut third = tokio::net::TcpStream::connect(bound).await.unwrap();
    third
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buffer = [0_u8; 256];
    assert!(
        tokio::time::timeout(Duration::from_millis(500), third.read(&mut buffer))
            .await
            .is_err(),
        "a connection past the global cap was served"
    );
    // ...and is, once one of them closes.
    drop(first);
    let mut answer = String::new();
    tokio::time::timeout(Duration::from_secs(2), third.read_to_string(&mut answer))
        .await
        .expect("the queued connection was served once a place was free")
        .unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");

    drop(second);
    stop.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}

#[tokio::test]
async fn shutdown_stops_accepting_and_lets_an_in_flight_request_finish() {
    let request_started = std::sync::Arc::new(tokio::sync::Notify::new());
    let handler_started = std::sync::Arc::clone(&request_started);
    let app = axum::Router::new().route(
        "/slow",
        axum::routing::get(move || async move {
            handler_started.notify_one();
            tokio::time::sleep(Duration::from_millis(500)).await;
            "finished"
        }),
    );
    let (bound, stop, server) = serve(app, ServeLimits::default()).await;

    let mut stream = tokio::net::TcpStream::connect(bound).await.unwrap();
    stream
        .write_all(b"GET /slow HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), request_started.notified())
        .await
        .expect("the handler started before shutdown");
    stop.send(()).unwrap();

    let mut answer = String::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_string(&mut answer))
        .await
        .expect("the in-flight response arrived and the connection closed")
        .unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(answer.ends_with("finished"), "{answer}");

    tokio::time::timeout(Duration::from_secs(3), server)
        .await
        .expect("the listener returned once the request finished")
        .unwrap();
    assert!(
        tokio::net::TcpStream::connect(bound).await.is_err(),
        "the listener still accepted after shutdown"
    );
}

/// Sends a request head that promises a body, and then nothing.
async fn stalled_post(bound: SocketAddr, token: Option<&str>) -> tokio::net::TcpStream {
    let mut stream = tokio::net::TcpStream::connect(bound).await.unwrap();
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    stream
        .write_all(
            format!(
                "POST /api/v1/run HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
                 {authorization}Content-Length: 100000\r\n\r\n{{\"hosts\":"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stream
}

/// Reads what the listener sends until it closes, within `bound`.
async fn read_until_closed(
    stream: &mut tokio::net::TcpStream,
    bound: Duration,
) -> (String, Duration) {
    let started = Instant::now();
    let mut answer = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let Ok(read) =
            tokio::time::timeout_at((started + bound).into(), stream.read(&mut buffer)).await
        else {
            panic!(
                "the connection was still open after {bound:?}; it had sent {:?}",
                String::from_utf8_lossy(&answer)
            );
        };
        match read {
            Ok(0) | Err(_) => {
                return (
                    String::from_utf8_lossy(&answer).into_owned(),
                    started.elapsed(),
                );
            }
            Ok(read) => answer.extend_from_slice(&buffer[..read]),
        }
    }
}

#[tokio::test]
async fn a_token_less_request_is_refused_before_its_body_is_read() {
    // The body used to be extracted before the token was checked, and nothing
    // bounded that read: a head promising 100 kB and then silence held the
    // connection for as long as the peer liked, without any token at all.
    let app = spacedeck_server::http::router(deck(), TOKEN.to_owned());
    let (bound, stop, server) = serve(app, ServeLimits::default()).await;

    let mut stream = stalled_post(bound, None).await;
    let (answer, elapsed) = read_until_closed(&mut stream, Duration::from_secs(2)).await;
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    assert!(
        answer.contains("a valid bearer token is required"),
        "{answer}"
    );
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");

    stop.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}

#[tokio::test]
async fn an_authenticated_body_that_stalls_is_cut_off_at_the_body_deadline() {
    // The token opens the route, not an unbounded wait: an upload that stalls
    // after its head is answered and closed once the body deadline passes.
    let mut limits = ServeLimits::default();
    limits.body_read_timeout = Duration::from_millis(500);
    let app = spacedeck_server::http::router(deck(), TOKEN.to_owned());
    let (bound, stop, server) = serve(app, limits).await;

    let mut stream = stalled_post(bound, Some(TOKEN)).await;
    let (answer, elapsed) = read_until_closed(&mut stream, Duration::from_secs(3)).await;
    assert!(
        elapsed >= Duration::from_millis(400),
        "closed before the deadline: {elapsed:?}"
    );
    // Answered as a timed-out body, in the API's JSON error envelope: it used
    // to be axum's plain-text 400 "Failed to buffer the request body", which
    // read as a malformed request rather than a slow one.
    assert!(answer.starts_with("HTTP/1.1 408"), "{answer}");
    assert!(
        answer.contains("content-type: application/json"),
        "{answer}"
    );
    let body = answer
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_default();
    let envelope: serde_json::Value = serde_json::from_str(body).expect(body);
    assert_eq!(envelope["ok"], false, "{envelope}");
    assert!(
        envelope["error"]
            .as_str()
            .is_some_and(|error| error.contains("body deadline")),
        "{envelope}"
    );

    // A complete authenticated body inside the deadline is still read: the
    // host set is refused on its merits, which means the body was parsed.
    let mut stream = tokio::net::TcpStream::connect(bound).await.unwrap();
    let body = r#"{"hosts":"nowhere","command":["true"]}"#;
    stream
        .write_all(
            format!(
                "POST /api/v1/run HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
                 Authorization: Bearer {TOKEN}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let (answer, _) = read_until_closed(&mut stream, Duration::from_secs(3)).await;
    assert!(answer.starts_with("HTTP/1.1 400"), "{answer}");

    stop.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}

#[tokio::test]
async fn the_read_only_token_is_refused_before_a_mutating_body_is_read() {
    let app = spacedeck_server::http::router_with_tokens(
        deck(),
        TOKEN.to_owned(),
        Some("read-only-token".to_owned()),
        None,
    );
    let (bound, stop, server) = serve(app, ServeLimits::default()).await;

    let mut stream = stalled_post(bound, Some("read-only-token")).await;
    let (answer, elapsed) = read_until_closed(&mut stream, Duration::from_secs(2)).await;
    assert!(answer.starts_with("HTTP/1.1 403"), "{answer}");
    assert!(answer.contains("read-only token"), "{answer}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");

    stop.send(()).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), server).await;
}
