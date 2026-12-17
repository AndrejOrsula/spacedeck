#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::{HostKeyPolicy, SshConfigFile, SshTransport, black_hole, collect_chunks};
use crate::contract::Stream;
use crate::transport::Transport;
use futures::stream;
use russh::keys::agent::client::AgentClient;
use russh::keys::agent::server as agent_server;
use russh::keys::ssh_key::LineEnding;
use russh::keys::{Algorithm, PrivateKey, PublicKey, key};
use russh::server::{ChannelOpenHandle, Msg, Session, VerifiedPublicKey};
use russh::{Channel, ChannelId, Error as RusshError, server};
use spacedeck_test_support::ScratchDir;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::{env, fs, process};
use tokio::net::{TcpListener, TcpStream, UnixListener};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::{io, task, time};

#[tokio::test]
async fn ssh_streams_stdin_and_output_through_a_local_bastion() {
    const TEST: &str = concat!(
        module_path!(),
        "::ssh_streams_stdin_and_output_through_a_local_bastion"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(10), local_bastion_round_trip())
            .await
            .expect("local SSH channels must finish");
        return;
    }

    // russh locates known_hosts using the process home. Only the child
    // can learn these temporary host keys and access the fixture agent.
    let home = ScratchDir::new("ssh-bastion");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env("SSH_AUTH_SOCK", home.join("agent.sock"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

async fn local_bastion_round_trip() {
    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let key_file = home.join("test-key");
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    fs::write(
        &key_file,
        user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();
    let malformed = home.join("bad-key");
    fs::write(&malformed, "not a private key").unwrap();

    let target_port = start_test_ssh(user_key.public_key(), None).await;
    let bastion_port = start_test_ssh(user_key.public_key(), Some(target_port)).await;
    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port {target_port}\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  IdentityFile \"{}\"\n  IdentityFile \"{}\"\n",
        home.join("missing-key").display(),
        malformed.display(),
        key_file.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let (sender, receiver) = mpsc::channel(16);
    let out = transport
        .exec_streaming_with_limit(
            &black_hole(),
            "echo-stdin",
            Some("a€".as_bytes()),
            sender,
            3,
        )
        .await
        .unwrap();

    assert_eq!(out.exit, Some(17));
    assert_eq!(out.stdout, "a");
    assert_eq!(out.stderr, "war");
    assert!(out.truncated);
    let chunks = collect_chunks(receiver).await;
    let text = |stream| {
        chunks
            .iter()
            .filter(|chunk| chunk.stream == stream)
            .map(|chunk| chunk.text.as_str())
            .collect::<String>()
    };
    assert_eq!(text(Stream::Stdout), "a€");
    assert_eq!(text(Stream::Stderr), "warning");
    assert_eq!(transport.connections_opened(), 2);

    assert_agent_authentication(&home, &user_key).await;
    transport.close().await;
}

async fn assert_agent_authentication(home: &Path, user_key: &PrivateKey) {
    let socket = home.join("agent.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let incoming = stream::poll_fn(move |cx| {
        listener
            .poll_accept(cx)
            .map_ok(|(stream, _)| stream)
            .map(Some)
    });
    tokio::spawn(agent_server::serve(incoming, ()));
    AgentClient::connect_uds(&socket)
        .await
        .unwrap()
        .add_identity(user_key, &[])
        .await
        .unwrap();

    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n  IdentityFile \"{}\"\n",
        home.join("missing-key").display()
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let out = transport
        .exec(&black_hole(), "echo-stdin", Some(b"agent-auth"))
        .await
        .unwrap();
    assert_eq!(out.exit, Some(17));
    assert_eq!(out.stdout, "agent-auth");
    transport.close().await;
}

async fn start_test_ssh(key: &PublicKey, target: Option<u16>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let server = TestSsh {
        key: key.clone(),
        target,
    };
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let _ = server::run_stream(config, socket, server)
            .await
            .unwrap()
            .await;
    });
    port
}

struct TestSsh {
    key: PublicKey,
    target: Option<u16>,
}

impl server::Handler for TestSsh {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host: &str,
        port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let Some(target) = self.target else {
            return Err(RusshError::Disconnect);
        };
        if host != "127.0.0.1" || port != u32::from(target) {
            return Err(RusshError::Disconnect);
        }
        let mut socket = TcpStream::connect(("127.0.0.1", target)).await?;
        reply.accept().await;
        tokio::spawn(async move {
            let _ = io::copy_bidirectional(&mut channel.into_stream(), &mut socket).await;
        });
        Ok(())
    }

    async fn channel_open_session(
        &mut self,
        _channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if self.target.is_some() {
            return Err(RusshError::Disconnect);
        }
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if data == b"echo-stdin" {
            session.channel_success(channel)
        } else {
            session.channel_failure(channel)
        }
    }

    async fn data(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if self.target.is_some() {
            return Ok(());
        }
        session.data(channel, data.to_vec())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if self.target.is_some() {
            return Ok(());
        }
        session.extended_data(channel, 1, &b"warning"[..])?;
        session.extended_data(channel, 2, &b"ignored"[..])?;
        session.exit_status_request(channel, 17)?;
        session.close(channel)
    }
}

/// Each rejected key, from the agent or a key file, is skipped for the next
/// candidate; and a stderr cut at the limit marks the outcome truncated even
/// when stdout fits.
#[tokio::test]
async fn ssh_skips_rejected_keys_and_reports_a_truncated_stderr() {
    const TEST: &str = concat!(
        module_path!(),
        "::ssh_skips_rejected_keys_and_reports_a_truncated_stderr"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(10), rejected_keys_round_trip())
            .await
            .expect("local SSH channels must finish");
        return;
    }

    // As above: the child owns HOME, its known_hosts and the agent socket.
    let home = ScratchDir::new("ssh-rejected-keys");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env("SSH_AUTH_SOCK", home.join("agent.sock"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

async fn rejected_keys_round_trip() {
    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    let stranger = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    let (accepted, rejected) = (home.join("accepted-key"), home.join("rejected-key"));
    for (path, key) in [(&accepted, &user_key), (&rejected, &stranger)] {
        fs::write(path, key.to_openssh(LineEnding::LF).unwrap().as_bytes()).unwrap();
    }

    // The agent holds only the key the server rejects.
    let socket = home.join("agent.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let incoming = stream::poll_fn(move |cx| {
        listener
            .poll_accept(cx)
            .map_ok(|(stream, _)| stream)
            .map(Some)
    });
    tokio::spawn(agent_server::serve(incoming, ()));
    AgentClient::connect_uds(&socket)
        .await
        .unwrap()
        .add_identity(&stranger, &[])
        .await
        .unwrap();

    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n  IdentityFile \"{}\"\n  IdentityFile \"{}\"\n",
        rejected.display(),
        accepted.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let (sender, _receiver) = mpsc::channel(16);
    let out = transport
        .exec_streaming_with_limit(&black_hole(), "echo-stdin", Some(b"ab"), sender, 3)
        .await
        .unwrap();
    assert_eq!(
        (
            out.exit,
            out.stdout.as_str(),
            out.stderr.as_str(),
            out.truncated
        ),
        (Some(17), "ab", "war", true)
    );
    transport.close().await;
}

#[tokio::test]
async fn a_late_failure_leaves_a_reconnected_session_pooled() {
    const TEST: &str = concat!(
        module_path!(),
        "::a_late_failure_leaves_a_reconnected_session_pooled"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(10), late_failure_round_trip())
            .await
            .expect("local SSH reconnect check must finish");
        return;
    }

    let home = ScratchDir::new("ssh-late-evict");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env_remove("SSH_AUTH_SOCK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

async fn late_failure_round_trip() {
    let scratch = PathBuf::from(env::var_os("HOME").unwrap());
    let key_file = scratch.join("id_ed25519");
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    fs::write(
        &key_file,
        user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();
    let known_hosts = scratch.join("known_hosts");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pub_key = user_key.public_key().clone();
    let accept_task = tokio::spawn(async move {
        for _ in 0..2 {
            if let Ok((socket, _)) = listener.accept().await {
                let cfg = Arc::clone(&server_config);
                let srv = TestSsh {
                    key: pub_key.clone(),
                    target: None,
                };
                tokio::spawn(async move {
                    let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
                });
            }
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let host = black_hole();
    let resolved = transport.resolve(&host);
    let endpoint = super::super::DirectEndpoint::from_target(&resolved);

    let stale = transport.session(&host).await.unwrap();
    transport.forget(&host.name).await;
    let fresh = transport.session(&host).await.unwrap();
    assert!(!Arc::ptr_eq(&stale, &fresh));

    transport.forget_direct_session(&endpoint, &stale);
    assert!(
        transport.is_direct_session_current(&endpoint, &fresh),
        "stale eviction must leave the reconnected session pooled"
    );

    transport.forget_direct_session(&endpoint, &fresh);
    assert!(
        transport.direct_sessions.lock().unwrap().is_empty(),
        "current eviction must remove and prune the empty endpoint cell"
    );

    transport.close().await;
    accept_task.abort();
}

struct DelayedBastion {
    key: PublicKey,
    opens: Arc<AtomicUsize>,
    opened_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    confirm_gate: Arc<Notify>,
    closed_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl server::Handler for DelayedBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        mut channel: Channel<Msg>,
        _host: &str,
        _port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        if let Some(tx) = self.opened_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let gate = Arc::clone(&self.confirm_gate);
        let closed_tx = Arc::clone(&self.closed_tx);
        tokio::spawn(async move {
            gate.notified().await;
            reply.accept().await;
            while channel.wait().await.is_some() {}
            if let Some(tx) = closed_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
        });
        Ok(())
    }
}

#[tokio::test]
async fn late_bastion_channel_confirmation_after_reap_wait_is_closed() {
    const TEST: &str = concat!(
        module_path!(),
        "::late_bastion_channel_confirmation_after_reap_wait_is_closed"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(
            Duration::from_secs(10),
            late_bastion_channel_close_round_trip(),
        )
        .await
        .expect("late bastion channel close test must finish");
        return;
    }

    let home = ScratchDir::new("ssh-late-bastion-close");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env_remove("SSH_AUTH_SOCK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

async fn late_bastion_channel_close_round_trip() {
    use super::super::{BastionChannelError, DirectAttemptBudget, proxy_command};

    let scratch = PathBuf::from(env::var_os("HOME").unwrap());
    let key_file = scratch.join("id_ed25519");
    let known_hosts = scratch.join("known_hosts");
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    fs::write(
        &key_file,
        user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();

    let opens = Arc::new(AtomicUsize::new(0));
    let (opened_tx, opened_rx) = oneshot::channel();
    let confirm_gate = Arc::new(Notify::new());
    let (closed_tx, closed_rx) = oneshot::channel();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let srv = DelayedBastion {
        key: user_key.public_key().clone(),
        opens: Arc::clone(&opens),
        opened_tx: Arc::new(Mutex::new(Some(opened_tx))),
        confirm_gate: Arc::clone(&confirm_gate),
        closed_tx: Arc::new(Mutex::new(Some(closed_tx))),
    };
    let accept_task = tokio::spawn(async move {
        if let Ok((socket, _)) = listener.accept().await {
            let _ = server::run_stream(server_config, socket, srv)
                .await
                .unwrap()
                .await;
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port 22222\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let target = transport.resolve(&black_hole());
    let jump = target.proxy_jump.clone().unwrap();
    let (bastion, _, _) = transport.jump_session(&jump, 0).await.unwrap();

    let cancelled_budget =
        DirectAttemptBudget::new(Duration::from_millis(80), Duration::from_secs(1));
    let mut cancelled_open = Box::pin(transport.open_bastion_channel(
        &bastion,
        &target,
        "mute",
        &jump,
        cancelled_budget,
        0,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        cancelled_open.as_mut().poll(&mut cx),
        Poll::Pending
    ));
    drop(cancelled_open);
    task::yield_now().await;
    time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        opens.load(Ordering::SeqCst),
        0,
        "dropped open_bastion_channel must not initiate direct-tcpip before spawned task runs"
    );

    let budget = DirectAttemptBudget::new(Duration::from_millis(60), Duration::from_secs(1));
    let result = transport
        .open_bastion_channel(&bastion, &target, "mute", &jump, budget, 0)
        .await;
    assert!(
        matches!(result, Err(BastionChannelError::Failure(_))),
        "expected dialing timeout failure"
    );
    time::timeout(Duration::from_secs(2), opened_rx)
        .await
        .expect("bastion must receive direct-tcpip open")
        .unwrap();

    time::sleep(proxy_command::REAP_WAIT + Duration::from_millis(150)).await;
    confirm_gate.notify_one();

    time::timeout(Duration::from_secs(2), closed_rx)
        .await
        .expect("late-confirmed bastion channel must still receive SSH_MSG_CHANNEL_CLOSE")
        .unwrap();
    assert!(
        !bastion.is_closed(),
        "closing the abandoned channel must keep the pooled bastion alive"
    );

    transport.close().await;
    accept_task.abort();
}

struct RetryBudgetBastion {
    key: PublicKey,
    disconnect_after: Option<Duration>,
}

impl server::Handler for RetryBudgetBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        _channel: Channel<Msg>,
        _host: &str,
        _port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if let Some(delay) = self.disconnect_after {
            time::sleep(delay).await;
            return Err(RusshError::Disconnect);
        }
        tokio::spawn(async move {
            time::sleep(Duration::from_secs(5)).await;
            drop(reply);
        });
        Ok(())
    }
}

#[tokio::test]
async fn dead_bastion_retry_deducts_first_dial_time_from_second_open() {
    const TEST: &str = concat!(
        module_path!(),
        "::dead_bastion_retry_deducts_first_dial_time_from_second_open"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(
            Duration::from_secs(10),
            dead_bastion_retry_budget_round_trip(),
        )
        .await
        .expect("dead bastion retry budget test must finish");
        return;
    }

    let home = ScratchDir::new("ssh-dead-bastion-retry-budget");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env_remove("SSH_AUTH_SOCK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

async fn dead_bastion_retry_budget_round_trip() {
    let scratch = PathBuf::from(env::var_os("HOME").unwrap());
    let key_file = scratch.join("id_ed25519");
    let known_hosts = scratch.join("known_hosts");
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    fs::write(
        &key_file,
        user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pub_key = user_key.public_key().clone();
    let accept_task = tokio::spawn(async move {
        for disconnect_after in [Some(Duration::from_millis(160)), None] {
            if let Ok((socket, _)) = listener.accept().await {
                let cfg = Arc::clone(&server_config);
                let srv = RetryBudgetBastion {
                    key: pub_key.clone(),
                    disconnect_after,
                };
                tokio::spawn(async move {
                    let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
                });
            }
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port 22222\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew)
        .with_connect_timeout(Duration::from_millis(280))
        .with_handshake_timeout(Duration::from_secs(2));
    let target = transport.resolve(&black_hole());
    let jump = target.proxy_jump.clone().unwrap();
    let (_primed_bastion, _, _) = transport.jump_session(&jump, 0).await.unwrap();

    let err = transport
        .exec(&black_hole(), "true", None)
        .await
        .expect_err("second stalled bastion open must time out with remaining dial budget");
    let message = err.to_string();
    let reported_ms: u64 = message
        .split("within ")
        .nth(1)
        .and_then(|rest| rest.split(" ms").next())
        .and_then(|digits| digits.parse().ok())
        .unwrap_or_else(|| panic!("expected timeout duration in error: {message}"));
    assert!(
        reported_ms <= 160,
        "second bastion open must deduct the first ~160 ms dial from the 280 ms budget; got {reported_ms} ms ({message})"
    );

    transport.close().await;
    accept_task.abort();
}

fn run_isolated_loopback_child(test: &str, prefix: &str) {
    let home = ScratchDir::new(prefix);
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env_remove("SSH_AUTH_SOCK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

fn named_host(name: &str) -> super::Host {
    let mut h = black_hole();
    h.name = name.to_owned();
    h.addr = name.to_owned();
    h
}

fn setup_loopback_key(home: &Path) -> (PathBuf, PathBuf, PrivateKey) {
    let key_file = home.join("id_ed25519");
    let known_hosts = home.join("known_hosts");
    let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    fs::write(
        &key_file,
        user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
    )
    .unwrap();
    (key_file, known_hosts, user_key)
}

struct SilentBastion {
    key: PublicKey,
    opens: Arc<AtomicUsize>,
    opened_notify: Arc<Notify>,
    parked: Arc<Mutex<Vec<ChannelOpenHandle>>>,
}

impl server::Handler for SilentBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        _channel: Channel<Msg>,
        _host: &str,
        _port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        self.parked.lock().unwrap().push(reply);
        self.opened_notify.notify_waiters();
        Ok(())
    }
}

#[tokio::test]
async fn abandoned_bastion_opens_release_retired_bastion_and_retire_on_overflow() {
    const TEST: &str = concat!(
        module_path!(),
        "::abandoned_bastion_opens_release_retired_bastion_and_retire_on_overflow"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(
            Duration::from_secs(10),
            abandoned_bastion_opens_round_trip(),
        )
        .await
        .expect("abandoned bastion opens test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-abandoned-bastion-opens");
}

async fn start_silent_bastion_accept_loop(
    listener: TcpListener,
    server_config: Arc<server::Config>,
    pub_key: PublicKey,
    opens: Arc<AtomicUsize>,
    opened_notify: Arc<Notify>,
    parked: Arc<Mutex<Vec<ChannelOpenHandle>>>,
    disconnect_senders: Vec<Option<oneshot::Sender<()>>>,
) {
    let mut disconnect_senders = disconnect_senders;
    for disc in &mut disconnect_senders {
        if let Ok((socket, _)) = listener.accept().await {
            let cfg = Arc::clone(&server_config);
            let srv = SilentBastion {
                key: pub_key.clone(),
                opens: Arc::clone(&opens),
                opened_notify: Arc::clone(&opened_notify),
                parked: Arc::clone(&parked),
            };
            let disc_tx = disc.take();
            tokio::spawn(async move {
                let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
                if let Some(tx) = disc_tx {
                    let _ = tx.send(());
                }
            });
        }
    }
}

async fn abandoned_bastion_opens_round_trip() {
    use super::super::{BastionChannelError, DirectAttemptBudget, MAX_ABANDONED_CHANNEL_OPENS};

    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let opens = Arc::new(AtomicUsize::new(0));
    let opened_notify = Arc::new(Notify::new());
    let parked = Arc::new(Mutex::new(Vec::new()));
    let (disc1_tx, disc1_rx) = oneshot::channel();
    let (disc2_tx, disc2_rx) = oneshot::channel();
    let accept_task = tokio::spawn(start_silent_bastion_accept_loop(
        listener,
        server_config,
        user_key.public_key().clone(),
        Arc::clone(&opens),
        Arc::clone(&opened_notify),
        Arc::clone(&parked),
        vec![Some(disc1_tx), Some(disc2_tx), None],
    ));

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port 22222\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let target = transport.resolve(&black_hole());
    let jump = target.proxy_jump.clone().unwrap();

    let (bastion1, ep1, _) = transport.jump_session(&jump, 0).await.unwrap();
    let budget = DirectAttemptBudget::new(Duration::from_millis(50), Duration::from_secs(1));
    let (r1, r2) = tokio::join!(
        transport.open_bastion_channel(&bastion1, &target, "mute", &jump, budget, 0),
        transport.open_bastion_channel(&bastion1, &target, "mute", &jump, budget, 0),
    );
    assert!(matches!(r1, Err(BastionChannelError::Failure(_))));
    assert!(matches!(r2, Err(BastionChannelError::Failure(_))));
    while opens.load(Ordering::SeqCst) < 2 {
        opened_notify.notified().await;
    }

    transport.forget_direct_session(&ep1, &bastion1);
    drop(bastion1);
    time::timeout(Duration::from_secs(2), disc1_rx)
        .await
        .expect("two abandoned opens must not mutually retain a retired bastion")
        .unwrap();

    let (bastion2, _ep2, _) = transport.jump_session(&jump, 0).await.unwrap();
    for attempt in 0..=MAX_ABANDONED_CHANNEL_OPENS {
        let res = transport
            .open_bastion_channel(&bastion2, &target, "mute", &jump, budget, 0)
            .await;
        if attempt < MAX_ABANDONED_CHANNEL_OPENS {
            assert!(matches!(res, Err(BastionChannelError::Failure(_))));
            assert!(!bastion2.is_retired());
        } else {
            assert!(matches!(res, Err(BastionChannelError::BastionDead(_))));
            assert!(bastion2.is_retired());
        }
    }
    drop(bastion2);
    time::timeout(Duration::from_secs(2), disc2_rx)
        .await
        .expect(
            "overflowed abandoned opens must evict and disconnect bastion without follow-up calls",
        )
        .unwrap();

    let before = transport.connections_opened();
    let (_bastion3, _, reused) = transport.jump_session(&jump, 0).await.unwrap();
    assert!(!reused);
    assert_eq!(transport.connections_opened(), before + 1);

    parked.lock().unwrap().clear();
    transport.close().await;
    accept_task.abort();

    assert_retired_bastion_retained_by_tunnel_closes_late_channel(
        &key_file,
        &known_hosts,
        &user_key,
    )
    .await;
}

struct GatedForwardBastion {
    key: PublicKey,
    target_port: u16,
    gated_open_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    confirm_gate: Arc<Notify>,
    closed_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl server::Handler for GatedForwardBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        mut channel: Channel<Msg>,
        _host: &str,
        port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if port == u32::from(self.target_port) {
            reply.accept().await;
            let target_port = self.target_port;
            tokio::spawn(async move {
                if let Ok(mut downstream) = TcpStream::connect(("127.0.0.1", target_port)).await {
                    let mut stream = channel.into_stream();
                    let _ = io::copy_bidirectional(&mut stream, &mut downstream).await;
                }
            });
            return Ok(());
        }
        if let Some(tx) = self.gated_open_tx.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let gate = Arc::clone(&self.confirm_gate);
        let closed_tx = Arc::clone(&self.closed_tx);
        tokio::spawn(async move {
            gate.notified().await;
            reply.accept().await;
            while channel.wait().await.is_some() {}
            if let Some(tx) = closed_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
        });
        Ok(())
    }
}

async fn assert_retired_bastion_retained_by_tunnel_closes_late_channel(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    use super::super::{BastionChannelError, DirectAttemptBudget};

    let target_port = start_test_ssh(user_key.public_key(), None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = listener.local_addr().unwrap().port();
    let cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let (gated_tx, gated_rx) = oneshot::channel();
    let confirm_gate = Arc::new(Notify::new());
    let (closed_tx, closed_rx) = oneshot::channel();
    let (disc_tx, disc_rx) = oneshot::channel();
    let srv = GatedForwardBastion {
        key: user_key.public_key().clone(),
        target_port,
        gated_open_tx: Arc::new(Mutex::new(Some(gated_tx))),
        confirm_gate: Arc::clone(&confirm_gate),
        closed_tx: Arc::new(Mutex::new(Some(closed_tx))),
    };
    let accept_task = tokio::spawn(async move {
        if let Ok((socket, _)) = listener.accept().await {
            let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
            let _ = disc_tx.send(());
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host good\n  HostName 127.0.0.1\n  Port {target_port}\n  ProxyJump bastion\n\
         Host mute\n  HostName 127.0.0.1\n  Port 22222\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let good = named_host("good");
    assert_eq!(
        transport
            .exec(&good, "echo-stdin", Some(b"tunnel-up"))
            .await
            .unwrap()
            .stdout,
        "tunnel-up"
    );

    let mute_target = transport.resolve(&black_hole());
    let jump = mute_target.proxy_jump.clone().unwrap();
    let (bastion, ep, reused) = transport.jump_session(&jump, 0).await.unwrap();
    assert!(reused);

    let budget = DirectAttemptBudget::new(Duration::from_millis(50), Duration::from_secs(1));
    let res = transport
        .open_bastion_channel(&bastion, &mute_target, "mute", &jump, budget, 0)
        .await;
    assert!(matches!(res, Err(BastionChannelError::Failure(_))));
    time::timeout(Duration::from_secs(2), gated_rx)
        .await
        .expect("bastion must receive gated direct-tcpip open")
        .unwrap();

    transport.forget_direct_session(&ep, &bastion);
    assert!(bastion.is_retired());
    drop(bastion);

    confirm_gate.notify_one();
    time::timeout(Duration::from_secs(2), closed_rx)
        .await
        .expect("retired bastion retained by active tunnel must still close late-confirmed channel")
        .unwrap();

    assert_eq!(
        transport
            .exec(&good, "echo-stdin", Some(b"still-up"))
            .await
            .unwrap()
            .stdout,
        "still-up"
    );

    transport.close().await;
    time::timeout(Duration::from_secs(2), disc_rx)
        .await
        .expect("bastion must disconnect once retaining tunnel closes")
        .unwrap();
    accept_task.abort();
}

struct DelayedExecServer {
    key: PublicKey,
    session_opens: Arc<AtomicUsize>,
    gated_open_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    confirm_gate: Arc<Notify>,
    closed_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    queued_open_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    queued_closed_tx: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

impl server::Handler for DelayedExecServer {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_session(
        &mut self,
        mut channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let index = self.session_opens.fetch_add(1, Ordering::SeqCst);
        if index == 1 {
            if let Some(tx) = self.gated_open_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let gate = Arc::clone(&self.confirm_gate);
            let closed_tx = Arc::clone(&self.closed_tx);
            tokio::spawn(async move {
                gate.notified().await;
                reply.accept().await;
                while channel.wait().await.is_some() {}
                if let Some(tx) = closed_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            });
            return Ok(());
        }
        if index == 2 {
            reply.accept().await;
            if let Some(tx) = self.queued_open_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let closed_tx = Arc::clone(&self.queued_closed_tx);
            tokio::spawn(async move {
                while channel.wait().await.is_some() {}
                if let Some(tx) = closed_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            });
            return Ok(());
        }
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        _data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)?;
        session.data(channel, b"ok".to_vec())?;
        session.exit_status_request(channel, 0)?;
        session.eof(channel)?;
        session.close(channel)?;
        Ok(())
    }
}

#[tokio::test]
async fn cancelled_exec_channel_open_closes_late_confirmed_channel() {
    const TEST: &str = concat!(
        module_path!(),
        "::cancelled_exec_channel_open_closes_late_confirmed_channel"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(10), cancelled_exec_open_round_trip())
            .await
            .expect("cancelled exec channel open test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-cancelled-exec-open");
}

async fn cancelled_exec_open_round_trip() {
    use crate::render::WireCommand;

    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let session_opens = Arc::new(AtomicUsize::new(0));
    let (gated_open_tx, gated_open_rx) = oneshot::channel();
    let confirm_gate = Arc::new(Notify::new());
    let (closed_tx, closed_rx) = oneshot::channel();
    let (queued_open_tx, queued_open_rx) = oneshot::channel();
    let (queued_closed_tx, queued_closed_rx) = oneshot::channel();
    let srv = DelayedExecServer {
        key: user_key.public_key().clone(),
        session_opens: Arc::clone(&session_opens),
        gated_open_tx: Arc::new(Mutex::new(Some(gated_open_tx))),
        confirm_gate: Arc::clone(&confirm_gate),
        closed_tx: Arc::new(Mutex::new(Some(closed_tx))),
        queued_open_tx: Arc::new(Mutex::new(Some(queued_open_tx))),
        queued_closed_tx: Arc::new(Mutex::new(Some(queued_closed_tx))),
    };
    let accept_task = tokio::spawn(async move {
        if let Ok((socket, _)) = listener.accept().await {
            let _ = server::run_stream(server_config, socket, srv)
                .await
                .unwrap()
                .await;
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = Arc::new(
        SshTransport::new(config, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew),
    );
    let target = black_hole();

    let primed = transport.exec(&target, "prime", None).await.unwrap();
    assert_eq!(primed.stdout, "ok");

    let t = Arc::clone(&transport);
    let h = target.clone();
    let probe_task = tokio::spawn(async move {
        let _ = t.wire_command_for(&h, &WireCommand::default()).await;
    });
    time::timeout(Duration::from_secs(2), gated_open_rx)
        .await
        .expect("server must receive gated exec channel open")
        .unwrap();
    probe_task.abort();
    let _ = probe_task.await;

    confirm_gate.notify_one();
    time::timeout(Duration::from_secs(2), closed_rx)
        .await
        .expect("late-confirmed exec channel must receive SSH_MSG_CHANNEL_CLOSE")
        .unwrap();

    let session = transport.session(&target).await.unwrap();
    assert_queued_exec_drop_outside_runtime(&transport, &session, queued_open_rx, queued_closed_rx)
        .await;

    let after = transport.exec(&target, "after", None).await.unwrap();
    assert_eq!(after.stdout, "ok");
    assert_eq!(transport.connections_opened(), 1);

    let unpolled = (0..3)
        .map(|_| transport.spawn_exec_channel_open(&session, 0))
        .collect::<Vec<_>>();
    let closing_at = time::Instant::now();
    transport.close().await;
    assert!(
        closing_at.elapsed() < Duration::from_secs(1),
        "close() must not stall on unpolled ChannelOpenReceiver instances"
    );
    drop(unpolled);
    accept_task.abort();
}

async fn assert_queued_exec_drop_outside_runtime(
    transport: &SshTransport,
    session: &super::super::Session,
    queued_open_rx: oneshot::Receiver<()>,
    queued_closed_rx: oneshot::Receiver<()>,
) {
    use std::thread;

    let queued_rx = transport.spawn_exec_channel_open(session, 0);
    time::timeout(Duration::from_secs(2), queued_open_rx)
        .await
        .expect("server must confirm queued exec channel")
        .unwrap();
    let wait_queued = time::Instant::now() + Duration::from_secs(2);
    while queued_rx.state.load(Ordering::Acquire) != super::super::CHANNEL_OPEN_DONE {
        assert!(
            time::Instant::now() < wait_queued,
            "channel-open task must finish queuing confirmed channel before drop"
        );
        time::sleep(Duration::from_millis(2)).await;
    }
    thread::spawn(move || drop(queued_rx))
        .join()
        .expect("dropping a queued channel receiver outside Tokio must not panic");
    time::timeout(Duration::from_secs(2), queued_closed_rx)
        .await
        .expect("dropped receiver with queued confirmed channel must send SSH_MSG_CHANNEL_CLOSE")
        .unwrap();
}

struct CapabilityTestServer {
    key: PublicKey,
    probe_execs: Arc<AtomicUsize>,
    mode: Arc<AtomicUsize>,
}

impl server::Handler for CapabilityTestServer {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_session(
        &mut self,
        _channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let cmd = String::from_utf8_lossy(data);
        session.channel_success(channel)?;
        if cmd == "prime" {
            session.data(channel, b"primed".to_vec())?;
            session.exit_status_request(channel, 0)?;
            session.eof(channel)?;
            session.close(channel)?;
            return Ok(());
        }
        let call = self.probe_execs.fetch_add(1, Ordering::SeqCst);
        let mode = self.mode.load(Ordering::SeqCst);
        if mode == 1 {
            session.data(channel, b"uname=Linux x86_64\nbase64=-d\n".to_vec())?;
            session.exit_status_request(channel, 0)?;
            session.eof(channel)?;
            session.close(channel)?;
            return Ok(());
        }
        match call {
            0 => {
                time::sleep(Duration::from_millis(80)).await;
                session.data(channel, b"uname=Linux x86_64\nbase64=-d\n".to_vec())?;
                session.exit_status_request(channel, 1)?;
                session.eof(channel)?;
                session.close(channel)?;
            }
            1 => {
                session.data(channel, b"uname=Linux x86_64\nbase64=-d\n".to_vec())?;
                session.eof(channel)?;
                session.close(channel)?;
            }
            2 => {
                session.data(channel, b"uname=Linux x86_64\n".to_vec())?;
                session.exit_status_request(channel, 0)?;
                session.eof(channel)?;
                session.close(channel)?;
            }
            3 => {
                use crate::transport::OUTPUT_CEILING_BYTES;

                let mut oversized = b"uname=Linux x86_64\nbase64=-d\n".to_vec();
                oversized.resize(OUTPUT_CEILING_BYTES + 128, b'x');
                for chunk in oversized.chunks(16 * 1024) {
                    session.data(channel, chunk.to_vec())?;
                }
                session.exit_status_request(channel, 0)?;
                session.eof(channel)?;
                session.close(channel)?;
            }
            _ => {
                session.data(channel, b"uname=Linux x86_64\nbase64=-d\n".to_vec())?;
                session.exit_status_request(channel, 0)?;
                session.eof(channel)?;
                session.close(channel)?;
            }
        }
        Ok(())
    }
}

struct DelayedForwardBastion {
    key: PublicKey,
    target_port: u16,
    forward_delay: Duration,
}

impl server::Handler for DelayedForwardBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        _host: &str,
        _port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let port = self.target_port;
        let delay = self.forward_delay;
        tokio::spawn(async move {
            time::sleep(delay).await;
            reply.accept().await;
            if let Ok(mut downstream) = TcpStream::connect(("127.0.0.1", port)).await {
                let mut stream = channel.into_stream();
                let _ = io::copy_bidirectional(&mut stream, &mut downstream).await;
            }
        });
        Ok(())
    }
}

#[tokio::test]
async fn capability_probe_singleflight_recovery_and_budget_isolation() {
    const TEST: &str = concat!(
        module_path!(),
        "::capability_probe_singleflight_recovery_and_budget_isolation"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(15), capability_probe_round_trip())
            .await
            .expect("capability probe test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-capability-probe-singleflight");
}

async fn start_capability_probe_servers(
    pub_key: &PublicKey,
    probe_execs: &Arc<AtomicUsize>,
    mode: &Arc<AtomicUsize>,
) -> (u16, u16, task::JoinHandle<()>, task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_port = listener.local_addr().unwrap().port();
    let server_config = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pk1 = pub_key.clone();
    let execs_srv = Arc::clone(probe_execs);
    let mode_srv = Arc::clone(mode);
    let target_accept = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let cfg = Arc::clone(&server_config);
            let srv = CapabilityTestServer {
                key: pk1.clone(),
                probe_execs: Arc::clone(&execs_srv),
                mode: Arc::clone(&mode_srv),
            };
            tokio::spawn(async move {
                let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
            });
        }
    });

    let bastion_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = bastion_listener.local_addr().unwrap().port();
    let bastion_cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pk2 = pub_key.clone();
    let bastion_accept = tokio::spawn(async move {
        while let Ok((socket, _)) = bastion_listener.accept().await {
            let cfg = Arc::clone(&bastion_cfg);
            let srv = DelayedForwardBastion {
                key: pk2.clone(),
                target_port,
                forward_delay: Duration::from_millis(1200),
            };
            tokio::spawn(async move {
                let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
            });
        }
    });

    (target_port, bastion_port, target_accept, bastion_accept)
}

async fn capability_probe_round_trip() {
    use crate::render::WireCommand;

    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);
    let probe_execs = Arc::new(AtomicUsize::new(0));
    let mode = Arc::new(AtomicUsize::new(0));
    let (target_port, bastion_port, target_accept, bastion_accept) =
        start_capability_probe_servers(user_key.public_key(), &probe_execs, &mode).await;

    let config = SshConfigFile::parse(&format!(
        "Host alpha\n  HostName 127.0.0.1\n  Port {target_port}\n\
         Host beta\n  HostName 127.0.0.1\n  Port {target_port}\n\
         Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host fast\n  HostName 127.0.0.1\n  Port {target_port}\n  ProxyJump bastion\n  ConnectTimeout 1\n\
         Host slow\n  HostName 127.0.0.1\n  Port {target_port}\n  ProxyJump bastion\n  ConnectTimeout 4\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew)
        .with_connect_timeout(Duration::from_secs(5))
        .with_handshake_timeout(Duration::from_secs(5));
    let alpha = named_host("alpha");
    let beta = named_host("beta");
    let wire = WireCommand::default();

    assert_eq!(
        transport.exec(&alpha, "prime", None).await.unwrap().stdout,
        "primed"
    );
    assert_eq!(
        transport.exec(&beta, "prime", None).await.unwrap().stdout,
        "primed"
    );

    let (r1, r2, r3, r4) = tokio::join!(
        transport.wire_command_for(&alpha, &wire),
        transport.wire_command_for(&beta, &wire),
        transport.wire_command_for(&alpha, &wire),
        transport.wire_command_for(&beta, &wire),
    );
    for (name, res) in [("alpha", r1), ("beta", r2), ("alpha", r3), ("beta", r4)] {
        let err = res.expect_err("failed capability probe must fail caller");
        assert_eq!(err.host(), name, "caller alias must be preserved: {err}");
    }
    assert_eq!(probe_execs.load(Ordering::SeqCst), 1);

    let missing_exit = transport
        .wire_command_for(&alpha, &wire)
        .await
        .expect_err("probe without exit status must fail even with valid output");
    assert_eq!(missing_exit.host(), "alpha");
    assert_eq!(probe_execs.load(Ordering::SeqCst), 2);

    let missing_base64 = transport
        .wire_command_for(&alpha, &wire)
        .await
        .expect_err("probe missing base64= line must fail even with exit status 0");
    assert_eq!(missing_base64.host(), "alpha");
    assert_eq!(probe_execs.load(Ordering::SeqCst), 3);

    let truncated = transport
        .wire_command_for(&alpha, &wire)
        .await
        .expect_err("truncated probe must fail even with valid header and exit status 0");
    assert_eq!(truncated.host(), "alpha");
    assert_eq!(probe_execs.load(Ordering::SeqCst), 4);

    let recovered = transport.wire_command_for(&beta, &wire).await.unwrap();
    assert_eq!(recovered.decoder, vec!["base64", "-d"]);
    assert_eq!(probe_execs.load(Ordering::SeqCst), 5);

    let cached = transport.wire_command_for(&alpha, &wire).await.unwrap();
    assert_eq!(cached.decoder, vec!["base64", "-d"]);
    assert_eq!(probe_execs.load(Ordering::SeqCst), 5);

    mode.store(1, Ordering::SeqCst);
    let fast = named_host("fast");
    let slow = named_host("slow");
    let (fast_res, slow_res) = tokio::join!(
        transport.wire_command_for(&fast, &wire),
        transport.wire_command_for(&slow, &wire),
    );
    assert_eq!(fast_res.unwrap_err().host(), "fast");
    assert_eq!(slow_res.unwrap().decoder, vec!["base64", "-d"]);
    assert_eq!(
        transport
            .wire_command_for(&fast, &wire)
            .await
            .unwrap()
            .decoder,
        vec!["base64", "-d"]
    );

    transport.close().await;
    target_accept.abort();
    bastion_accept.abort();
}

struct ReconnectPauseBastion {
    key: PublicKey,
    target_port: u16,
    disconnect_after: Option<Duration>,
    auth_delay: Duration,
}

impl server::Handler for ReconnectPauseBastion {
    type Error = RusshError;

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<server::Auth, Self::Error> {
        if !self.auth_delay.is_zero() {
            time::sleep(self.auth_delay).await;
        }
        if user == "fixture" && key.public_key == &self.key {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        _host: &str,
        _port: u32,
        _originator: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if let Some(delay) = self.disconnect_after {
            time::sleep(delay).await;
            return Err(RusshError::Disconnect);
        }
        let port = self.target_port;
        tokio::spawn(async move {
            reply.accept().await;
            if let Ok(mut downstream) = TcpStream::connect(("127.0.0.1", port)).await {
                let mut stream = channel.into_stream();
                let _ = io::copy_bidirectional(&mut stream, &mut downstream).await;
            }
        });
        Ok(())
    }
}

#[tokio::test]
async fn jump_phase_accounting_and_dead_bastion_reconnect_live_loopback() {
    const TEST: &str = concat!(
        module_path!(),
        "::jump_phase_accounting_and_dead_bastion_reconnect_live_loopback"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(
            Duration::from_secs(15),
            jump_phase_accounting_and_reconnect_round_trip(),
        )
        .await
        .expect("jump phase accounting and reconnect test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-jump-phase-and-reconnect");
}

async fn assert_jump_multi_leader_handshake_accounting(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_port = stall_listener.local_addr().unwrap().port();
    let stall_accepts = Arc::new(AtomicUsize::new(0));
    let stall_notify = Arc::new(Notify::new());
    let stall_accepts_srv = Arc::clone(&stall_accepts);
    let stall_notify_srv = Arc::clone(&stall_notify);
    let stall_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = stall_listener.accept().await {
            stall_accepts_srv.fetch_add(1, Ordering::SeqCst);
            stall_notify_srv.notify_waiters();
            held.push(socket);
        }
    });

    let bastion_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_bastion_port = bastion_listener.local_addr().unwrap().port();
    let bastion_cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pub_key = user_key.public_key().clone();
    let bastion_task = tokio::spawn(async move {
        while let Ok((socket, _)) = bastion_listener.accept().await {
            let cfg = Arc::clone(&bastion_cfg);
            let srv = DelayedForwardBastion {
                key: pub_key.clone(),
                target_port: stall_port,
                forward_delay: Duration::from_millis(60),
            };
            tokio::spawn(async move {
                let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
            });
        }
    });

    let stall_config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {stall_bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port {stall_port}\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let stall_transport = Arc::new(
        SshTransport::new(stall_config, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew)
            .with_connect_timeout(Duration::from_millis(800))
            .with_handshake_timeout(Duration::from_millis(240)),
    );
    let target_host = black_hole();
    let jump = stall_transport
        .resolve(&target_host)
        .proxy_jump
        .clone()
        .unwrap();
    let _ = stall_transport.jump_session(&jump, 0).await.unwrap();

    let spawn_exec = || {
        let (t, h) = (Arc::clone(&stall_transport), target_host.clone());
        tokio::spawn(async move { t.exec(&h, "true", None).await })
    };
    let leader1 = spawn_exec();
    time::sleep(Duration::from_millis(15)).await;
    let (leader2, waiter3) = (spawn_exec(), spawn_exec());

    while stall_accepts.load(Ordering::SeqCst) < 1 {
        stall_notify.notified().await;
    }
    time::sleep(Duration::from_millis(150)).await;
    leader1.abort();
    let _ = leader1.await;

    let promoted_at = time::Instant::now();
    let (leader2_res, waiter3_res) = tokio::join!(leader2, waiter3);
    let leader2_elapsed = promoted_at.elapsed();
    let leader2_msg = leader2_res.unwrap().unwrap_err().to_string();
    assert!(
        leader2_msg.contains("reached through bastion") && !leader2_msg.contains("240 ms"),
        "leader2 must inherit leader1's handshake spend rather than reset to 240 ms: {leader2_msg}"
    );
    assert!(
        leader2_elapsed < Duration::from_millis(230),
        "leader2 took {leader2_elapsed:?}, indicating handshake budget reset instead of remaining ~90 ms"
    );
    let waiter_msg = waiter3_res.unwrap().unwrap_err().to_string();
    assert!(
        waiter_msg.contains("240 ms") && waiter_msg.contains("while waiting for shared connection"),
        "waiter3 must fail from cumulative shared wait budget rather than memoized leader timeout, got: {waiter_msg}"
    );
    assert_eq!(
        stall_accepts.load(Ordering::SeqCst),
        2,
        "waiter3 must not open a third target channel after prior leaders exhausted handshake budget"
    );
    stall_transport.close().await;
    stall_task.abort();
    bastion_task.abort();
}

async fn assert_dead_bastion_reconnect_pauses_waiter_target_dial_budget(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    let target_host = black_hole();
    let good_target_port = start_test_ssh(user_key.public_key(), None).await;
    let reconnect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let reconnect_bastion_port = reconnect_listener.local_addr().unwrap().port();
    let reconnect_cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let pub_key = user_key.public_key().clone();
    let reconnect_accept = tokio::spawn(async move {
        let specs = [
            (Some(Duration::from_millis(40)), Duration::ZERO),
            (None, Duration::from_millis(320)),
        ];
        for (disconnect_after, auth_delay) in specs {
            if let Ok((socket, _)) = reconnect_listener.accept().await {
                let cfg = Arc::clone(&reconnect_cfg);
                let srv = ReconnectPauseBastion {
                    key: pub_key.clone(),
                    target_port: good_target_port,
                    disconnect_after,
                    auth_delay,
                };
                tokio::spawn(async move {
                    let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
                });
            }
        }
    });

    let reconnect_config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {reconnect_bastion_port}\n\
         Host mute\n  HostName 127.0.0.1\n  Port {good_target_port}\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let reconnect_transport = Arc::new(
        SshTransport::new(reconnect_config, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew)
            .with_connect_timeout(Duration::from_millis(220))
            .with_handshake_timeout(Duration::from_secs(2)),
    );
    let reconnect_jump = reconnect_transport
        .resolve(&target_host)
        .proxy_jump
        .clone()
        .unwrap();
    let _ = reconnect_transport
        .jump_session(&reconnect_jump, 0)
        .await
        .unwrap();

    let rt1 = Arc::clone(&reconnect_transport);
    let rh1 = target_host.clone();
    let rt2 = Arc::clone(&reconnect_transport);
    let rh2 = target_host.clone();
    let (res1, res2) = tokio::join!(
        tokio::spawn(async move { rt1.exec(&rh1, "echo-stdin", Some(b"ok1")).await }),
        tokio::spawn(async move { rt2.exec(&rh2, "echo-stdin", Some(b"ok2")).await }),
    );
    assert_eq!(res1.unwrap().unwrap().stdout, "ok1");
    assert_eq!(res2.unwrap().unwrap().stdout, "ok2");

    reconnect_transport.close().await;
    reconnect_accept.abort();
}

async fn jump_phase_accounting_and_reconnect_round_trip() {
    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);
    assert_jump_multi_leader_handshake_accounting(&key_file, &known_hosts, &user_key).await;
    assert_dead_bastion_reconnect_pauses_waiter_target_dial_budget(
        &key_file,
        &known_hosts,
        &user_key,
    )
    .await;
}

#[tokio::test]
async fn connected_direct_wait_outcome_upgrades_real_pooled_session_at_zero_budget() {
    const TEST: &str = concat!(
        module_path!(),
        "::connected_direct_wait_outcome_upgrades_real_pooled_session_at_zero_budget"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(10), connected_wait_upgrade_round_trip())
            .await
            .expect("connected wait upgrade test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-connected-wait-upgrade");
}

async fn connected_wait_upgrade_round_trip() {
    use super::super::{
        DirectAttemptBudget, DirectEndpoint, DirectFlight, DirectFlightOutcome, DirectFlightPhase,
        DirectFlightWait, DirectOwner, PhaseTimeline,
    };
    use std::sync::atomic::AtomicBool;
    use tokio::sync::watch;

    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);

    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let target_host = black_hole();
    let target = transport.resolve(&target_host);
    let endpoint = DirectEndpoint::from_target(&target);

    let real_session = transport.session(&target_host).await.unwrap();
    assert_eq!(transport.connections_opened(), 1);
    let prune = transport.get_direct_cell(&endpoint).unwrap();

    let (tx, outcome) = watch::channel(Some(DirectFlightOutcome::Connected(Arc::downgrade(
        &real_session,
    ))));
    let (phase, _) = watch::channel(PhaseTimeline::new(
        DirectFlightPhase::Dialing,
        time::Instant::now(),
    ));
    let flight = DirectFlight {
        outcome,
        tx,
        phase,
        stop: Mutex::new(None),
        closed: AtomicBool::new(false),
    };
    let mut budget =
        DirectAttemptBudget::new(Duration::from_millis(100), Duration::from_millis(200));
    budget.spend(DirectFlightPhase::Dialing, Duration::from_millis(100));
    let owner = DirectOwner::Pending(999);
    let wait = DirectFlightWait {
        label: "mute",
        owner: &owner,
        close_epoch: 0,
    };

    let upgraded = transport
        .await_direct_flight(&prune.cell, Arc::new(flight), &wait, &mut budget)
        .await
        .expect("Connected outcome must upgrade the real pooled session even at zero phase budget")
        .expect("await_direct_flight must succeed");
    assert!(upgraded.1);
    assert!(Arc::ptr_eq(&upgraded.0, &real_session));
    assert_eq!(transport.connections_opened(), 1);

    let out = transport
        .exec(&target_host, "echo-stdin", Some(b"reused"))
        .await
        .unwrap();
    assert_eq!(out.stdout, "reused");
    assert_eq!(transport.connections_opened(), 1);

    drop(prune);
    transport.close().await;
}

#[tokio::test]
async fn session_cleanup_and_abortable_stream_safety() {
    const TEST: &str = concat!(
        module_path!(),
        "::session_cleanup_and_abortable_stream_safety"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(
            Duration::from_secs(20),
            session_cleanup_and_abortable_stream_round_trip(),
        )
        .await
        .expect("session cleanup and abortable stream test must finish");
        return;
    }
    run_isolated_loopback_child(test, "ssh-session-cleanup-abortable");
}

async fn session_cleanup_and_abortable_stream_round_trip() {
    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let (key_file, known_hosts, user_key) = setup_loopback_key(&home);

    assert_abortable_channel_stream_drop_outside_runtime(&key_file, &known_hosts, &user_key).await;
    assert_forget_evicts_sibling_alias_session(&key_file, &known_hosts, &user_key).await;
    assert_cancelled_forget_still_evicts_sibling_alias(&key_file, &known_hosts, &user_key).await;
    assert_close_stops_retained_bastion_proxy(&key_file, &known_hosts, &user_key).await;
    assert_open_exec_channel_rejects_queued_channel_after_close(&key_file, &known_hosts, &user_key)
        .await;
    assert_close_disconnects_stalled_proxies_concurrently(&key_file, &known_hosts, &user_key).await;
}

async fn assert_abortable_channel_stream_drop_outside_runtime(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    use super::super::{AbortableStream, HandshakeCancel};
    use std::thread;

    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let session = transport.session(&black_hole()).await.unwrap();

    let ch1 = session.channel_open_session().await.unwrap().into_stream();
    let (cancel1, abort1) = HandshakeCancel::new();
    let stream1 = AbortableStream::new(ch1, &cancel1, abort1);
    thread::spawn(move || drop(stream1))
        .join()
        .expect("dropping AbortableStream<ChannelStream> outside Tokio must not panic");

    let ch2 = session.channel_open_session().await.unwrap().into_stream();
    let (cancel2, abort2) = HandshakeCancel::new();
    let _stream2 = AbortableStream::new(ch2, &cancel2, abort2);
    thread::spawn(move || cancel2.cancel())
        .join()
        .expect("cancelling AbortableStream<ChannelStream> outside Tokio must not panic");

    transport.close().await;
}

async fn assert_forget_evicts_sibling_alias_session(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let (disc_tx, disc_rx) = oneshot::channel();
    let pub_key = user_key.public_key().clone();
    let accept_task = tokio::spawn(async move {
        if let Ok((socket, _)) = listener.accept().await {
            let srv = TestSsh {
                key: pub_key,
                target: None,
            };
            let _ = server::run_stream(cfg, socket, srv).await.unwrap().await;
            let _ = disc_tx.send(());
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host alpha\n  HostName 127.0.0.1\n  Port {port}\n\
         Host beta\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let alpha = named_host("alpha");
    let beta = named_host("beta");

    assert_eq!(
        transport
            .exec(&alpha, "echo-stdin", Some(b"a"))
            .await
            .unwrap()
            .stdout,
        "a"
    );
    assert_eq!(
        transport
            .exec(&beta, "echo-stdin", Some(b"b"))
            .await
            .unwrap()
            .stdout,
        "b"
    );
    assert_eq!(transport.connections_opened(), 1);

    transport.forget("alpha").await;
    time::timeout(Duration::from_secs(2), disc_rx)
        .await
        .expect("forgetting one shared alias must evict sibling aliases and disconnect session")
        .unwrap();

    transport.close().await;
    accept_task.abort();
}

async fn assert_close_stops_retained_bastion_proxy(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    use super::super::{DirectEndpoint, LiveSession, PooledSession, SetOnDrop};
    use std::sync::atomic::AtomicBool;
    use tokio::sync::watch;

    let target_port = start_test_ssh(user_key.public_key(), None).await;
    let bastion_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bastion_port = bastion_listener.local_addr().unwrap().port();
    let bastion_cfg = Arc::new(server::Config {
        keys: vec![PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()],
        ..server::Config::default()
    });
    let (disc_tx, disc_rx) = oneshot::channel();
    let pub_key = user_key.public_key().clone();
    let bastion_task = tokio::spawn(async move {
        if let Ok((socket, _)) = bastion_listener.accept().await {
            let srv = TestSsh {
                key: pub_key,
                target: Some(target_port),
            };
            let _ = server::run_stream(bastion_cfg, socket, srv)
                .await
                .unwrap()
                .await;
            let _ = disc_tx.send(());
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port {bastion_port}\n\
         Host good\n  HostName 127.0.0.1\n  Port {target_port}\n  ProxyJump bastion\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let good = named_host("good");
    assert_eq!(
        transport
            .exec(&good, "echo-stdin", Some(b"ok"))
            .await
            .unwrap()
            .stdout,
        "ok"
    );

    let cell = transport
        .sessions
        .lock()
        .await
        .get("good")
        .cloned()
        .unwrap();
    let original = cell.lock().await.take().unwrap();
    let proxy_stop = Arc::new(Notify::new());
    let wrapped_bastion = Arc::new(LiveSession {
        handle: Arc::clone(&original.session.bastion.as_ref().unwrap().handle),
        proxy_stop: Some(Arc::clone(&proxy_stop)),
        proxy_reaped: None,
        bastion: None,
        retired: AtomicBool::new(false),
        abandoned_opens: Mutex::new(0),
        session_dropped: SetOnDrop(watch::channel(false).0),
    });
    let wrapped_tunnel = Arc::new(LiveSession {
        handle: Arc::clone(&original.session.handle),
        proxy_stop: None,
        proxy_reaped: None,
        bastion: Some(Arc::clone(&wrapped_bastion)),
        retired: AtomicBool::new(false),
        abandoned_opens: Mutex::new(0),
        session_dropped: SetOnDrop(watch::channel(false).0),
    });
    let _pinned = Arc::clone(&wrapped_tunnel);
    *cell.lock().await = Some(PooledSession {
        endpoint: original.endpoint.clone(),
        direct_endpoint: None,
        session: wrapped_tunnel,
        close_epoch: 0,
    });
    let jump = transport.resolve(&good).proxy_jump.unwrap();
    let bastion_ep = DirectEndpoint::from_target(&transport.resolve_jump(&jump).unwrap());
    transport.forget_direct_session(&bastion_ep, original.session.bastion.as_ref().unwrap());
    drop(original);

    let notified = proxy_stop.notified();
    transport.close().await;
    time::timeout(Duration::from_secs(2), notified)
        .await
        .expect("close() must stop proxy on retained parent bastion even when tunnel is shared");
    assert!(wrapped_bastion.is_retired());
    time::timeout(Duration::from_secs(2), disc_rx)
        .await
        .expect("close() must disconnect retained parent bastion")
        .unwrap();
    bastion_task.abort();
}

async fn assert_cancelled_forget_still_evicts_sibling_alias(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host alpha\n  HostName 127.0.0.1\n  Port {port}\n\
         Host beta\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = Arc::new(
        SshTransport::new(config, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew),
    );
    let alpha = named_host("alpha");
    let beta = named_host("beta");
    assert_eq!(
        transport
            .exec(&alpha, "echo-stdin", Some(b"a"))
            .await
            .unwrap()
            .stdout,
        "a"
    );
    assert_eq!(
        transport
            .exec(&beta, "echo-stdin", Some(b"b"))
            .await
            .unwrap()
            .stdout,
        "b"
    );

    let alpha_cell = transport
        .sessions
        .lock()
        .await
        .get("alpha")
        .cloned()
        .unwrap();
    let beta_cell = transport
        .sessions
        .lock()
        .await
        .get("beta")
        .cloned()
        .unwrap();
    let beta_lock = beta_cell.lock().await;

    let transport_for_forget = Arc::clone(&transport);
    let forget_task = tokio::spawn(async move {
        transport_for_forget.forget("alpha").await;
    });
    time::timeout(Duration::from_secs(2), async {
        while alpha_cell.lock().await.is_some() {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("forget must clear originating host cell");
    time::sleep(Duration::from_millis(20)).await;
    forget_task.abort();
    let _ = forget_task.await;
    drop(beta_lock);

    time::timeout(Duration::from_secs(2), async {
        while beta_cell.lock().await.is_some() {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("cancelled forget must still complete sibling alias eviction");
    transport.close().await;
}

async fn assert_open_exec_channel_rejects_queued_channel_after_close(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    use crate::transport::TransportError;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let port = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host mute\n  HostName 127.0.0.1\n  Port {port}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let mute = black_hole();
    let session = transport.session(&mute).await.unwrap();

    transport.prune_finished_cleanup();
    let mut open_fut = Box::pin(transport.open_exec_channel(&mute, &session, 0));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(open_fut.as_mut().poll(&mut cx), Poll::Pending));
    let mut open_done = transport
        .pending_cleanup
        .lock()
        .unwrap()
        .last()
        .expect("spawn_exec_channel_open must register a cleanup waiter")
        .reaped
        .clone();
    time::timeout(Duration::from_secs(2), open_done.wait_for(|done| *done))
        .await
        .expect("channel open must complete and queue Ok(channel) before close()")
        .unwrap();

    transport.forget("mute").await;
    transport.close().await;

    let err = open_fut
        .await
        .expect_err("queued exec channel must be rejected once close() advances the epoch");
    assert!(
        matches!(err, TransportError::Unreachable { ref message, .. } if message.contains("closed")),
        "expected closed transport error, got {err:?}"
    );
}

async fn assert_close_disconnects_stalled_proxies_concurrently(
    key_file: &Path,
    known_hosts: &Path,
    user_key: &PrivateKey,
) {
    use super::super::{LiveSession, PooledSession, SetOnDrop};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::{Barrier, watch};

    let p1 = start_test_ssh(user_key.public_key(), None).await;
    let p2 = start_test_ssh(user_key.public_key(), None).await;
    let p3 = start_test_ssh(user_key.public_key(), None).await;
    let config = SshConfigFile::parse(&format!(
        "Host s1\n  HostName 127.0.0.1\n  Port {p1}\n\
         Host s2\n  HostName 127.0.0.1\n  Port {p2}\n\
         Host s3\n  HostName 127.0.0.1\n  Port {p3}\n\
         Host *\n  IdentityFile \"{}\"\n  UserKnownHostsFile \"{}\"\n",
        key_file.display(),
        known_hosts.display(),
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    for name in ["s1", "s2", "s3"] {
        assert_eq!(
            transport
                .exec(&named_host(name), "echo-stdin", Some(b"ok"))
                .await
                .unwrap()
                .stdout,
            "ok"
        );
    }

    let barrier = Arc::new(Barrier::new(3));
    let all_stopped_together = Arc::new(AtomicBool::new(false));
    let mut helpers = Vec::new();
    for name in ["s1", "s2", "s3"] {
        let cell = transport.sessions.lock().await.get(name).cloned().unwrap();
        let original = cell.lock().await.take().unwrap();
        let ep = original.direct_endpoint.clone().unwrap();
        transport.forget_direct_session_cell(&ep, &original.session);
        let stop = Arc::new(Notify::new());
        let (reap_tx, reap_rx) = watch::channel(false);
        let wrapped = Arc::new(LiveSession {
            handle: Arc::clone(&original.session.handle),
            proxy_stop: Some(Arc::clone(&stop)),
            proxy_reaped: Some(reap_rx),
            bastion: None,
            retired: AtomicBool::new(false),
            abandoned_opens: Mutex::new(0),
            session_dropped: SetOnDrop(watch::channel(false).0),
        });
        *cell.lock().await = Some(PooledSession {
            endpoint: original.endpoint,
            direct_endpoint: None,
            session: wrapped,
            close_epoch: 0,
        });
        drop(original.session);
        let barrier_clone = Arc::clone(&barrier);
        let flag = Arc::clone(&all_stopped_together);
        helpers.push(tokio::spawn(async move {
            stop.notified().await;
            if barrier_clone.wait().await.is_leader() {
                flag.store(true, Ordering::SeqCst);
            }
            let _ = reap_tx.send(true);
        }));
    }

    time::timeout(Duration::from_millis(1500), transport.close())
        .await
        .expect("close() must disconnect stalled proxies concurrently rather than sequentially");
    for helper in helpers {
        helper.await.unwrap();
    }
    assert!(all_stopped_together.load(Ordering::SeqCst));
}

#[cfg(unix)]
#[tokio::test]
async fn shutdown_transport_refuses_new_connections_and_never_spawns_proxy_command() {
    use crate::inventory::Host;
    use crate::transport::TransportError;

    let dir = ScratchDir::new("ssh-shutdown-refuses");
    let marker = dir.join("proxy-ran");
    let script = dir.join("proxy.sh");
    fs::write(
        &script,
        format!("#!/bin/sh\necho ran > \"{}\"\nexit 1\n", marker.display()),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let config = SshConfigFile::parse(&format!(
        "Host direct\n  HostName 127.0.0.1\n  Port 1\n\
         Host proxied\n  HostName 127.0.0.1\n  Port 22\n  ProxyCommand {}\n",
        script.display()
    ));
    let transport = SshTransport::new(config, "fixture".to_owned())
        .with_proxy_commands(vec![script.to_string_lossy().into_owned()]);
    transport.shutdown().await;

    let direct_host = Host {
        name: "direct".to_owned(),
        addr: "direct".to_owned(),
        ..black_hole()
    };
    let proxied_host = Host {
        name: "proxied".to_owned(),
        addr: "proxied".to_owned(),
        ..black_hole()
    };
    let direct_err = transport
        .exec(&direct_host, "true", None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &direct_err,
            TransportError::Unreachable { message, .. } if message.contains("closed")
        ),
        "expected closed-transport error after shutdown, got {direct_err:?}"
    );
    let proxied_err = transport
        .exec(&proxied_host, "true", None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            &proxied_err,
            TransportError::Unreachable { message, .. } if message.contains("closed")
        ),
        "expected closed-transport error after shutdown, got {proxied_err:?}"
    );
    assert!(
        !marker.exists(),
        "shutdown transport must never spawn ProxyCommand"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn identity_file_none_does_not_load_cwd_none_or_default_home_keys() {
    use crate::inventory::Host;
    use crate::transport::TransportError;

    const TEST: &str = concat!(
        module_path!(),
        "::identity_file_none_does_not_load_cwd_none_or_default_home_keys"
    );
    let test = TEST.strip_prefix("spacedeck_core::").unwrap();
    if let Some(sandbox) = env::var_os("SPACEDECK_SSH_TEST_CHILD") {
        let sandbox = PathBuf::from(sandbox);
        let home = PathBuf::from(env::var_os("HOME").unwrap());
        assert_eq!(home, sandbox, "HOME must point to isolated test sandbox");
        assert_eq!(
            env::current_dir().unwrap(),
            sandbox,
            "cwd must point to isolated test sandbox"
        );
        let ssh_dir = home.join(".ssh");
        fs::create_dir_all(&ssh_dir).unwrap();
        let user_key = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
        let pem = user_key.to_openssh(LineEnding::LF).unwrap();
        fs::write(ssh_dir.join("id_ed25519"), pem.as_bytes()).unwrap();
        fs::write(sandbox.join("none"), pem.as_bytes()).unwrap();

        let port = start_test_ssh(user_key.public_key(), None).await;
        let host = Host {
            name: "box".to_owned(),
            addr: "box".to_owned(),
            ..black_hole()
        };

        let none_cfg = SshConfigFile::parse(&format!(
            "Host box\n  HostName 127.0.0.1\n  Port {port}\n  IdentityFile none\n"
        ));
        let none_transport = SshTransport::new(none_cfg, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew);
        let err = none_transport
            .exec(&host, "echo-stdin", None)
            .await
            .expect_err("IdentityFile none must refuse default ~/.ssh keys and ./none");
        assert!(
            matches!(err, TransportError::AuthFailed { .. }),
            "unexpected error: {err:?}"
        );

        let ok_port = start_test_ssh(user_key.public_key(), None).await;
        let default_cfg = SshConfigFile::parse(&format!(
            "Host ok\n  HostName 127.0.0.1\n  Port {ok_port}\n"
        ));
        let ok_host = Host {
            name: "ok".to_owned(),
            addr: "ok".to_owned(),
            ..black_hole()
        };
        let default_transport = SshTransport::new(default_cfg, "fixture".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew);
        let out = default_transport
            .exec(&ok_host, "echo-stdin", None)
            .await
            .expect(
                "default ~/.ssh/id_ed25519 should authenticate when IdentityFile none is absent",
            );
        assert_eq!(out.exit, Some(17));
        return;
    }

    let dir = ScratchDir::new("ssh-identity-none");
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .current_dir(dir.path())
        .env("HOME", dir.path())
        .env("SPACEDECK_SSH_TEST_CHILD", dir.path())
        .env_remove("SSH_AUTH_SOCK")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}
