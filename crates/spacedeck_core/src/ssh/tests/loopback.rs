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
use std::sync::Arc;
use std::time::Duration;
use std::{env, fs, process};
use tokio::net::{TcpListener, TcpStream, UnixListener};
use tokio::sync::mpsc;
use tokio::{io, time};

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
