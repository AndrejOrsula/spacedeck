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
    let dir = std::env::temp_dir().join(format!(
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
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (mut replacement, _) = header_socket(&uri)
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
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (mut replacement, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    replacement
        .send(tokio_tungstenite::tungstenite::Message::Text(
            TOKEN.to_owned().into(),
        ))
        .await
        .unwrap();
    let sample = tokio::time::timeout(Duration::from_secs(2), replacement.next())
        .await
        .expect("the first socket's permit returned")
        .expect("replacement stayed open")
        .expect("replacement event was readable");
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
