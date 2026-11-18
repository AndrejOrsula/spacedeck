#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::{Backend, SessionError};
use crate::ops::FleetError;
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use std::future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn host(local: bool) -> crate::Host {
    crate::Host {
        name: "workstation".to_owned(),
        addr: "workstation".to_owned(),
        local,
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

#[derive(Clone, Default)]
struct LookupTransport {
    commands: Arc<Mutex<Vec<String>>>,
}

impl Transport for LookupTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a crate::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let commands = Arc::clone(&self.commands);
        let command = command.to_owned();
        Box::pin(async move {
            commands.lock().unwrap().push(command);
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "$7\n".to_owned(),
                ..ExecOutcome::default()
            })
        })
    }
}

#[derive(Clone)]
enum Reply {
    Outcome(ExecOutcome),
    Error(TransportError),
    Pending,
}

#[derive(Clone)]
struct ReplyTransport {
    reply: Reply,
}

impl ReplyTransport {
    fn outcome(outcome: ExecOutcome) -> Self {
        Self {
            reply: Reply::Outcome(outcome),
        }
    }

    fn error(error: TransportError) -> Self {
        Self {
            reply: Reply::Error(error),
        }
    }

    fn pending() -> Self {
        Self {
            reply: Reply::Pending,
        }
    }
}

impl Transport for ReplyTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        match self.reply.clone() {
            Reply::Outcome(outcome) => Box::pin(async move { Ok(outcome) }),
            Reply::Error(error) => Box::pin(async move { Err(error) }),
            Reply::Pending => Box::pin(future::pending()),
        }
    }
}

#[tokio::test]
async fn local_zellij_attach_is_literal_direct_argv() {
    let transport = LookupTransport::default();
    let argv = super::local_attach_argv(&transport, &host(true), Backend::Zellij, "work run")
        .await
        .unwrap();
    assert_eq!(argv, ["zellij", "attach", "work run"]);
    assert!(transport.commands.lock().unwrap().is_empty());
}

#[tokio::test]
async fn local_tmux_numeric_name_is_resolved_once_through_transport() {
    let transport = LookupTransport::default();
    let argv = super::local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
        .await
        .unwrap();
    assert_eq!(argv, ["tmux", "attach", "-t", "=$7"]);
    let commands = transport.commands.lock().unwrap();
    assert_eq!(commands.len(), 1);
    assert!(commands[0].contains("list-sessions"));
    assert!(commands[0].contains("name='$0'"), "{}", commands[0]);
}

#[tokio::test]
async fn local_tmux_lookup_failure_is_typed() {
    let transport = ReplyTransport::error(TransportError::Unreachable {
        host: "workstation".to_owned(),
        message: "test failure".to_owned(),
    });
    let error = super::local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SessionError::Transport {
            source: TransportError::Unreachable { ref host, .. },
            ..
        } if host == "workstation"
    ));
}

#[tokio::test]
async fn local_tmux_lookup_truncation_is_typed() {
    let transport = ReplyTransport::outcome(ExecOutcome {
        exit: Some(0),
        stdout: "$7\n".to_owned(),
        truncated: true,
        ..ExecOutcome::default()
    });
    let error = super::local_attach_argv(&transport, &host(true), Backend::Tmux, "$0")
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SessionError::Transport {
            source: TransportError::PostSpawnFailed { ref message, .. },
            ..
        } if message.contains("output limit")
    ));
}

#[tokio::test]
async fn local_tmux_lookup_timeout_is_a_retryable_read_deadline() {
    let transport = ReplyTransport::pending();
    let error = super::local_attach_argv_with_timeout(
        &transport,
        &host(true),
        Backend::Tmux,
        "$0",
        Duration::from_millis(1),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            SessionError::Transport {
                source: TransportError::ReadTimedOut { ref host, timeout_ms: 1 },
                ..
            } if host == "workstation"
        ),
        "{error:?}"
    );
    // The lookup is a read-only `tmux list-sessions`, so the retry verdict a
    // face receives must invite asking again.
    let fleet = FleetError::from(error);
    assert!(fleet.retryable, "{fleet:?}");
}

#[tokio::test]
async fn local_attach_refuses_ssh_hosts_before_lookup() {
    let transport = LookupTransport::default();
    let error = super::local_attach_argv(&transport, &host(false), Backend::Tmux, "work")
        .await
        .unwrap_err();
    assert!(matches!(error, SessionError::NotLocal { ref host } if host == "workstation"));
    assert!(transport.commands.lock().unwrap().is_empty());
}
