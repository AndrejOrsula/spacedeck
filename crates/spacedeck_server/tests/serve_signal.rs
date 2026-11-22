//! `serve_http` end to end: it refuses what it cannot serve, answers on the
//! address it was given, and stops cleanly on SIGTERM and on SIGINT.
//!
//! Kept in its own test binary: the signals are sent to this process, and no
//! other test should share a process with them.

#![cfg(all(feature = "http", unix))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::net::SocketAddr;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use std::{fs, process};

use spacedeck::Inventory;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::http::{ServeError, ServeOptions};
use spacedeck_server::{Spacedeck, http};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time;

const TOKEN: &str = "correct-horse-battery-staple";

/// Synthetic unreachable fleet: these tests never open an SSH connection.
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

fn deck(name: &str) -> Spacedeck {
    let (config, inventory) = Inventory::from_toml("[hosts.h1]\naddr = \"h1.example\"\n").unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-serve-signal-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(UnreachableTransport),
        PlanStore::at(dir),
        None,
        None,
        None,
    )
}

fn options(addr: SocketAddr, token: &str) -> ServeOptions {
    ServeOptions {
        addr,
        token: token.to_owned(),
        readonly_token: None,
        allow_public_bind: false,
        cockpit_dir: None,
        mcp_origins: Vec::new(),
    }
}

/// A loopback address nothing is listening on.
async fn free_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

/// The status line of `GET /health` once the listener answers.
async fn health_status_line(addr: SocketAddr) -> String {
    let answered = time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(mut stream) = TcpStream::connect(addr).await {
                stream
                    .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).await.unwrap();
                return answer;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the listener never answered");
    answered.lines().next().unwrap_or_default().to_owned()
}

fn signal_this_process(signal: &str) {
    let status = Command::new("kill")
        .args([signal, &process::id().to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill {signal} failed: {status}");
}

#[tokio::test]
async fn serve_http_answers_until_a_signal_and_then_stops_cleanly() {
    for signal in ["-TERM", "-INT"] {
        let addr = free_address().await;
        let server = tokio::spawn(http::serve_http(deck(signal), options(addr, TOKEN)));
        // The handlers are installed before the first accept, so an answer
        // means the signal below is caught rather than fatal.
        assert_eq!(health_status_line(addr).await, "HTTP/1.1 200 OK");
        assert!(!server.is_finished(), "the listener stopped unasked");

        signal_this_process(signal);
        let stopped = time::timeout(Duration::from_secs(20), server)
            .await
            .unwrap_or_else(|_| panic!("the listener ignored {signal}"))
            .expect("serve task");
        assert!(stopped.is_ok(), "{signal}: {stopped:?}");
        assert!(
            TcpStream::connect(addr).await.is_err(),
            "the listener still accepts after {signal}"
        );
    }
}

#[tokio::test]
async fn serve_http_refuses_what_it_cannot_serve() {
    let addr = free_address().await;
    let no_token = http::serve_http(deck("no-token"), options(addr, "")).await;
    assert!(matches!(no_token, Err(ServeError::NoToken)), "{no_token:?}");

    let public: SocketAddr = "0.0.0.0:0".parse().unwrap();
    let refused = http::serve_http(deck("public"), options(public, TOKEN)).await;
    assert!(
        matches!(refused, Err(ServeError::PublicBind { addr }) if addr == public),
        "{refused:?}"
    );

    let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let busy = taken.local_addr().unwrap();
    let Err(ServeError::Bind { addr, message }) =
        http::serve_http(deck("busy"), options(busy, TOKEN)).await
    else {
        panic!("a second listener bound an address already in use");
    };
    assert_eq!(addr, busy);
    assert!(!message.is_empty());
}
