//! Regression coverage for authenticated event-socket bounds (/A06).

#![cfg(feature = "http")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use futures::{SinkExt as _, StreamExt as _};
use spacedeck::Inventory;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::Spacedeck;

const TOKEN: &str = "correct-horse-battery-staple";
static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone)]
struct TelemetryTransport {
    output: Arc<String>,
}

impl Transport for TelemetryTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let output = Arc::clone(&self.output);
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: output.as_ref().clone(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

fn deck(limit: usize, transport: Arc<dyn Transport>) -> Spacedeck {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let text = format!(
        r#"
[limits]
max_event_connections = {limit}

[hosts.h1]
addr = "h1"
"#
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-ws-bounds-{}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    Spacedeck::new_with_transport(
        config,
        inventory,
        transport,
        PlanStore::at(dir),
        None,
        None,
        None,
    )
}

async fn served(limit: usize, output: &str) -> (String, tokio::task::JoinHandle<()>) {
    let transport = Arc::new(TelemetryTransport {
        output: Arc::new(output.to_owned()),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck(limit, transport), TOKEN.to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("ws://{bound}/api/v1/events"), server)
}

async fn header_socket(
    uri: &str,
) -> Result<
    (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::handshake::client::Response,
    ),
    tokio_tungstenite::tungstenite::Error,
> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let mut request = uri.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {TOKEN}").parse().unwrap());
    tokio_tungstenite::connect_async(request).await
}

async fn header_socket_until_released(
    uri: &str,
) -> Result<
    (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        tokio_tungstenite::tungstenite::handshake::client::Response,
    ),
    tokio_tungstenite::tungstenite::Error,
> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        match header_socket(uri).await {
            Ok(socket) => return Ok(socket),
            Err(error) if tokio::time::Instant::now() < deadline => {
                let _ = error;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

#[tokio::test]
async fn authenticated_socket_limit_releases_after_disconnect() {
    let (uri, server) = served(1, "uptime=1\n").await;

    let (mut first, _) = header_socket(&uri).await.unwrap();
    let refused = header_socket(&uri).await.unwrap_err();
    match refused {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        other => panic!("second authenticated socket was not refused: {other:?}"),
    }

    first.close(None).await.unwrap();
    let (mut replacement, _) = header_socket_until_released(&uri)
        .await
        .expect("the disconnected socket released its permit");
    replacement.close(None).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn first_frame_auth_transfers_the_permit_and_reports_refusal() {
    let (uri, server) = served(1, "uptime=1\n").await;

    let (mut first, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    first
        .send(tokio_tungstenite::tungstenite::Message::Text(
            TOKEN.to_owned().into(),
        ))
        .await
        .unwrap();
    let sample = tokio::time::timeout(Duration::from_secs(2), first.next())
        .await
        .expect("first authenticated socket produced an event")
        .expect("first socket stayed open")
        .expect("first event was readable");
    assert!(sample.is_text(), "{sample:?}");

    let (mut second, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    second
        .send(tokio_tungstenite::tungstenite::Message::Text(
            TOKEN.to_owned().into(),
        ))
        .await
        .unwrap();
    let refusal = tokio::time::timeout(Duration::from_secs(2), second.next())
        .await
        .expect("the second socket was refused")
        .expect("the refusal had a close frame")
        .expect("the refusal was readable");
    match refusal {
        tokio_tungstenite::tungstenite::Message::Close(Some(frame)) => {
            assert!(frame.reason.contains("authenticated socket limit"));
        }
        other => panic!("second first-frame socket was not closed: {other:?}"),
    }

    first.close(None).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let (mut replacement, sample) = loop {
        let (mut replacement, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
        replacement
            .send(tokio_tungstenite::tungstenite::Message::Text(
                TOKEN.to_owned().into(),
            ))
            .await
            .unwrap();
        match tokio::time::timeout(Duration::from_millis(100), replacement.next()).await {
            Ok(Some(Ok(sample))) if sample.is_text() => break (replacement, sample),
            _ if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            result => panic!("the first socket's permit was not returned: {result:?}"),
        }
    };
    assert!(sample.is_text(), "{sample:?}");
    replacement.close(None).await.unwrap();
    server.abort();
}

#[tokio::test]
async fn oversized_event_frame_is_closed_with_a_visible_size_reason() {
    let output = format!("gpu=0, {}, 1, 1, 1, 1\n", "x".repeat(70_000));
    let (uri, server) = served(1, &output).await;
    let (mut socket, _) = header_socket(&uri).await.unwrap();
    let close = tokio::time::timeout(Duration::from_secs(2), socket.next())
        .await
        .expect("the oversized event was rejected")
        .expect("the server sent a close frame")
        .expect("the close frame was readable");
    match close {
        tokio_tungstenite::tungstenite::Message::Close(Some(frame)) => {
            assert_eq!(u16::from(frame.code), 1009);
            assert!(frame.reason.contains("frame exceeded"));
        }
        other => panic!("oversized event was not closed: {other:?}"),
    }
    server.abort();
}

/// Reads the next message and returns its close frame's code and reason.
async fn close_of(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> (u16, String) {
    let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("the server answered within the deadline")
        .expect("the server sent a frame before closing")
        .expect("the frame was readable");
    match message {
        tokio_tungstenite::tungstenite::Message::Close(Some(frame)) => {
            (u16::from(frame.code), frame.reason.to_string())
        }
        other => panic!("expected a close frame, got {other:?}"),
    }
}

/// The global ceiling on sockets waiting for a token frame (`http.rs`).
const MAX_UNAUTHENTICATED_SOCKETS: usize = 16;
/// WebSocket close code 1008, policy violation.
const POLICY: u16 = 1008;

#[tokio::test]
async fn an_oversized_first_frame_is_refused_with_policy_and_frees_its_place() {
    let (uri, server) = served(1, "uptime=1\n").await;

    // Hold every waiting place but one, so a leaked place would be visible as
    // a refused upgrade below. Each holder sends nothing; the deadline that
    // would close them (5 s) is longer than this test.
    let mut held = Vec::new();
    for _ in 0..MAX_UNAUTHENTICATED_SOCKETS - 1 {
        held.push(tokio_tungstenite::connect_async(&uri).await.unwrap().0);
    }

    let (mut oversized, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    let frame = "t".repeat(spacedeck_server::http::MAX_CLIENT_FRAME_BYTES + 1);
    oversized
        .send(tokio_tungstenite::tungstenite::Message::Text(frame.into()))
        .await
        .unwrap();
    let (code, reason) = close_of(&mut oversized).await;
    assert_eq!(code, POLICY, "{reason}");
    assert!(reason.contains("longer than 4096 bytes"), "{reason}");
    drop(oversized);

    // The refused socket gave its place back: the last place opens again,
    // and the one after it is refused, which shows the ceiling is still held.
    let mut admitted = None;
    for _ in 0..50 {
        match tokio_tungstenite::connect_async(&uri).await {
            Ok((socket, _)) => {
                admitted = Some(socket);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    let admitted = admitted.expect("the oversized frame's waiting place was released");
    match tokio_tungstenite::connect_async(&uri).await.unwrap_err() {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        other => panic!("the ceiling was not held: {other:?}"),
    }
    drop((admitted, held));
    server.abort();
}

#[tokio::test]
async fn a_first_frame_at_the_bound_is_read_and_compared() {
    let (uri, server) = served(1, "uptime=1\n").await;
    let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    let frame = "t".repeat(spacedeck_server::http::MAX_CLIENT_FRAME_BYTES);
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(frame.into()))
        .await
        .unwrap();
    // Read in full and compared: refused as the wrong token, not as too long.
    let (code, reason) = close_of(&mut socket).await;
    assert_eq!(code, POLICY, "{reason}");
    assert_eq!(reason, "event stream token was refused");
    server.abort();
}

#[tokio::test]
async fn a_wrong_or_empty_first_frame_token_is_refused_without_a_stream() {
    for offered in ["not-the-token", "", "   "] {
        let (uri, server) = served(1, "uptime=1\n").await;
        let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
        socket
            .send(tokio_tungstenite::tungstenite::Message::Text(
                offered.to_owned().into(),
            ))
            .await
            .unwrap();
        let (code, reason) = close_of(&mut socket).await;
        assert_eq!(code, POLICY, "{offered:?}: {reason}");
        assert_eq!(reason, "event stream token was refused", "{offered:?}");

        // A refusal opens nothing: the only authenticated place is still free
        // for the right token, which then gets its first event.
        let (mut good, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
        good.send(tokio_tungstenite::tungstenite::Message::Text(
            TOKEN.to_owned().into(),
        ))
        .await
        .unwrap();
        let sample = tokio::time::timeout(Duration::from_secs(3), good.next())
            .await
            .expect("the right token was admitted after a refusal")
            .expect("the admitted socket stayed open")
            .expect("its event was readable");
        assert!(sample.is_text(), "{offered:?}: {sample:?}");
        server.abort();
    }
}

#[tokio::test]
async fn a_binary_first_frame_is_refused_as_not_a_text_token() {
    let (uri, server) = served(1, "uptime=1\n").await;
    let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    socket
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            TOKEN.as_bytes().to_vec().into(),
        ))
        .await
        .unwrap();
    let (code, reason) = close_of(&mut socket).await;
    assert_eq!(code, POLICY, "{reason}");
    assert_eq!(
        reason,
        "event stream requires a text token as its first frame"
    );
    server.abort();
}
