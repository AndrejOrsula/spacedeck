//! The event stream's own door: the token a browser has no other way to send.
//!
//! `WebSocket` in a browser takes a URL and nothing else, so the bearer header
//! every other route requires cannot be set on this one. The route therefore
//! accepts the upgrade and then requires the token as the first frame — and
//! that check is the whole of the authorisation on a socket that streams the
//! fleet's telemetry, so it is tested rather than taken on trust.

#![cfg(feature = "http")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use futures::{SinkExt as _, StreamExt as _};
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck::Inventory;
use spacedeck_server::Spacedeck;

const TOKEN: &str = "correct-horse-battery-staple";

/// A server on a loopback port, over three hosts nobody can reach.
async fn served() -> (String, tokio::task::JoinHandle<()>) {
    let text = r#"
[hosts."h[1-3]"]
addr = "h[1-3].example"
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let dir = std::env::temp_dir().join(format!("spacedeck-ws-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir),
        None,
        None,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("ws://{bound}/api/v1/events"), server)
}

#[tokio::test]
async fn the_event_stream_says_nothing_until_the_token_arrives() {
    let (uri, server) = served().await;

    // The wrong token: closed, and not one sample of telemetry sent first.
    let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            "not-the-token".into(),
        ))
        .await
        .unwrap();
    let mut frames = Vec::new();
    while let Some(Ok(frame)) = socket.next().await {
        if frame.is_close() {
            break;
        }
        frames.push(frame);
    }
    assert!(
        frames.is_empty(),
        "an unauthenticated socket was sent {frames:?}"
    );

    // No token at all: the same, once the deadline passes. Not waited out
    // here — what matters is that nothing is sent before one arrives.
    let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    let early = tokio::time::timeout(std::time::Duration::from_millis(300), socket.next()).await;
    assert!(early.is_err(), "{early:?}");

    // The right token: the fleet, one event per host, even though no host in
    // it answers — an unreachable host is a sample that says so.
    let (mut socket, _) = tokio_tungstenite::connect_async(&uri).await.unwrap();
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(TOKEN.into()))
        .await
        .unwrap();
    let mut hosts = Vec::new();
    for _ in 0..3 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
            .await
            .expect("a sample within ten seconds")
            .expect("a frame")
            .expect("a readable frame");
        let text = frame.into_text().unwrap();
        let event: serde_json::Value = serde_json::from_str(&text).unwrap();
        hosts.push(
            event["sample"]["host"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        );
    }
    hosts.sort();
    assert_eq!(hosts, vec!["h1", "h2", "h3"], "{hosts:?}");

    server.abort();
}
