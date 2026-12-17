#![allow(clippy::unwrap_used, clippy::expect_used)]

//! A loopback server that proves itself with a host certificate and accepts
//! only a user certificate, reached directly and through a `ProxyCommand`.

use super::{Host, HostKeyPolicy, SshConfigFile, SshTransport, TransportError, black_hole};
use crate::transport::Transport;
use russh::keys::ssh_key::LineEnding;
use russh::keys::ssh_key::certificate::{Builder, CertType};
use russh::keys::ssh_key::public::KeyData;
use russh::keys::{Algorithm, Certificate, PrivateKey, key};
use russh::server::{ChannelOpenHandle, Msg, Session};
use russh::{Channel, ChannelId, Error as RusshError, server};
use spacedeck_test_support::ScratchDir;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{env, fs, process};
use tokio::io;
use tokio::net::{TcpListener, TcpStream};
use tokio::time;

/// Copies bytes between its standard streams and a TCP port, the way `tsh
/// proxy ssh` or `nc` does for a `ProxyCommand`. Before connecting it leaves
/// a file named after its process id, holding its last argument, so a test
/// can tell that it ran and what its tokens expanded to.
const RELAY: &str = r#"import os
import socket
import sys
import threading

host, port, started, expanded = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
with open(os.path.join(started, str(os.getpid())), "w") as marker:
    marker.write(expanded)
target = socket.create_connection((host, port))


def upstream():
    while True:
        data = os.read(0, 65536)
        if not data:
            break
        if len(sys.argv) > 5 and os.path.exists(sys.argv[5]):
            os.unlink(sys.argv[5])
            os._exit(0)
        target.sendall(data)
    target.shutdown(socket.SHUT_WR)


threading.Thread(target=upstream, daemon=True).start()
while True:
    data = target.recv(65536)
    if not data:
        break
    while data:
        data = data[os.write(1, data):]
"#;

/// Runs the named test again in a child whose `HOME` is `home` and which has
/// no agent, as the loopback tests beside this one do: russh finds
/// `known_hosts` through the process home.
fn run_in_private_home(test: &str, home: &ScratchDir) {
    let test = test.strip_prefix("spacedeck_core::").unwrap();
    let output = process::Command::new(env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env("HOME", home.path())
        .env("SPACEDECK_SSH_TEST_CHILD", "1")
        .env("SSH_AUTH_SOCK", home.join("agent.sock"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if stderr.contains("SKIPPED:") {
        eprintln!("{stderr}");
    }
    assert!(
        output.status.success() && stdout.contains(&format!("test {test} ... ok")),
        "{stdout}\n{stderr}"
    );
}

fn fresh_key() -> PrivateKey {
    PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn issue(
    authority: &PrivateKey,
    subject: &PrivateKey,
    cert_type: CertType,
    principals: &[&str],
    valid: (u64, u64),
) -> Certificate {
    let mut builder = Builder::new(
        [9_u8; 16],
        subject.public_key().key_data().clone(),
        valid.0,
        valid.1,
    )
    .unwrap();
    builder.cert_type(cert_type).unwrap();
    for principal in principals {
        builder.valid_principal(*principal).unwrap();
    }
    builder.sign(authority).unwrap()
}

/// The credentials and known-hosts files of one fixture, under its `HOME`.
struct Fixture {
    home: PathBuf,
    port: u16,
    host_public_key: String,
    identity: PathBuf,
    certificate: PathBuf,
    expired: PathBuf,
    known: PathBuf,
    wrong_known: PathBuf,
}

impl Fixture {
    /// Starts a server whose host certificate lists `principals`, and writes
    /// a user key with a valid and an expired certificate, a known-hosts
    /// file naming the authority for `patterns`, and one naming a stranger.
    async fn start(principals: &[&str], patterns: &str) -> Self {
        let home = PathBuf::from(env::var_os("HOME").unwrap());
        Self::start_in(home, principals, patterns).await
    }

    async fn start_in(dir: PathBuf, principals: &[&str], patterns: &str) -> Self {
        fs::create_dir_all(&dir).unwrap();
        let (authority, stranger, host_key, user_key) =
            (fresh_key(), fresh_key(), fresh_key(), fresh_key());
        let host_public_key = host_key.public_key().to_openssh().unwrap();
        let now = unix_now();
        let window = (now - 60, now + 600);
        let host_certificate = issue(&authority, &host_key, CertType::Host, principals, window);
        let port = start_certificate_ssh(
            host_key,
            host_certificate,
            authority.public_key().key_data().clone(),
        )
        .await;

        let fixture = Self {
            port,
            host_public_key,
            identity: dir.join("user-key"),
            certificate: dir.join("user-cert.pub"),
            expired: dir.join("expired-cert.pub"),
            known: dir.join("ca_known_hosts"),
            wrong_known: dir.join("wrong_known_hosts"),
            home: dir,
        };
        fs::write(
            &fixture.identity,
            user_key.to_openssh(LineEnding::LF).unwrap().as_bytes(),
        )
        .unwrap();
        for (path, valid) in [
            (&fixture.certificate, window),
            (&fixture.expired, (now - 600, now - 60)),
        ] {
            let certificate = issue(&authority, &user_key, CertType::User, &["fixture"], valid);
            fs::write(path, certificate.to_openssh().unwrap()).unwrap();
        }
        for (path, trusted) in [
            (&fixture.known, &authority),
            (&fixture.wrong_known, &stranger),
        ] {
            let patterns = patterns.replace("{port}", &port.to_string());
            let public = trusted.public_key().to_openssh().unwrap();
            fs::write(
                path,
                format!("@cert-authority {patterns} {public} type=host\n"),
            )
            .unwrap();
        }
        fixture
    }

    /// Whether anything was recorded in the default `known_hosts`.
    fn learned_anything(&self) -> bool {
        self.home.join(".ssh").join("known_hosts").exists()
    }
}

fn host(alias: &str) -> Host {
    Host {
        name: alias.to_owned(),
        addr: alias.to_owned(),
        ..black_hole()
    }
}

/// A server with a host certificate that accepts one login: user `fixture`
/// with a user certificate from `authority`. A bare key is refused.
async fn start_certificate_ssh(
    host_key: PrivateKey,
    certificate: Certificate,
    authority: KeyData,
) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = Arc::new(server::Config {
        keys: vec![host_key],
        certificates: vec![certificate],
        auth_rejection_time: Duration::from_millis(10),
        auth_rejection_time_initial: Some(Duration::ZERO),
        ..server::Config::default()
    });
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let config = Arc::clone(&config);
            let handler = CertificateSsh {
                authority: authority.clone(),
                sessions: HashSet::new(),
            };
            tokio::spawn(async move {
                if let Ok(session) = server::run_stream(config, socket, handler).await {
                    let _ = session.await;
                }
            });
        }
    });
    port
}

struct CertificateSsh {
    authority: KeyData,
    sessions: HashSet<ChannelId>,
}

impl server::Handler for CertificateSsh {
    type Error = RusshError;

    async fn auth_openssh_certificate(
        &mut self,
        user: &str,
        certificate: &Certificate,
    ) -> Result<server::Auth, Self::Error> {
        // russh has already verified the signature and the key's ownership.
        let trusted = certificate.cert_type() == CertType::User
            && certificate.signature_key() == &self.authority
            && certificate
                .valid_principals()
                .iter()
                .any(|name| name == user);
        if user == "fixture" && trusted {
            Ok(server::Auth::Accept)
        } else {
            Ok(server::Auth::reject())
        }
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.sessions.insert(channel.id());
        reply.accept().await;
        Ok(())
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host_to_connect: &str,
        port_to_connect: u32,
        _originator_address: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let Ok(port) = u16::try_from(port_to_connect) else {
            reply.reject(russh::ChannelOpenFailure::ConnectFailed).await;
            return Err(RusshError::Disconnect);
        };
        let Ok(mut upstream) = TcpStream::connect((host_to_connect, port)).await else {
            reply.reject(russh::ChannelOpenFailure::ConnectFailed).await;
            return Ok(());
        };
        reply.accept().await;
        let mut downstream = channel.into_stream();
        tokio::spawn(async move {
            let _ = io::copy_bidirectional(&mut downstream, &mut upstream).await;
        });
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
        if self.sessions.contains(&channel) {
            session.data(channel, data.to_vec())?;
        }
        Ok(())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if self.sessions.remove(&channel) {
            session.exit_status_request(channel, 17)?;
            session.close(channel)?;
        }
        Ok(())
    }
}

/// A host certificate is checked against the authority on file, a user
/// certificate logs in, and no policy records anything along the way.
#[tokio::test]
async fn ssh_checks_a_host_certificate_and_logs_in_with_a_user_certificate() {
    const TEST: &str = concat!(
        module_path!(),
        "::ssh_checks_a_host_certificate_and_logs_in_with_a_user_certificate"
    );
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        time::timeout(Duration::from_secs(60), certificate_round_trip())
            .await
            .expect("local SSH channels must finish");
        return;
    }
    run_in_private_home(TEST, &ScratchDir::new("ssh-certificates"));
}

async fn certificate_round_trip() {
    let fixture = Fixture::start(&["127.0.0.1"], "[127.0.0.1]:{port}").await;
    let block = |alias: &str, certificate: &Path, known: &Path| {
        format!(
            "Host {alias}\n  HostName 127.0.0.1\n  Port {}\n  User fixture\n  \
             UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
            fixture.port,
            known.display(),
            certificate.display(),
            fixture.identity.display(),
        )
    };
    let config = SshConfigFile::parse(&format!(
        "{}{}{}",
        block("trusted", &fixture.certificate, &fixture.known),
        block("impostor", &fixture.certificate, &fixture.wrong_known),
        block("stale", &fixture.expired, &fixture.known),
    ));

    // The strict policy is enough: the authority vouches for the host, so
    // there is no unknown key to accept.
    let transport = SshTransport::new(config.clone(), "nobody".to_owned());
    let out = transport
        .exec(&host("trusted"), "echo-stdin", Some(b"certified"))
        .await
        .unwrap();
    assert_eq!((out.exit, out.stdout.as_str()), (Some(17), "certified"));
    assert_eq!(transport.connections_opened(), 1);
    transport.close().await;
    assert!(!fixture.learned_anything());

    // An authority that is not on file is refused, and `--accept-new` does
    // not record it: neither file changes and no default one appears.
    let before = fs::read(&fixture.wrong_known).unwrap();
    let lenient = SshTransport::new(config, "nobody".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let error = lenient
        .exec(&host("impostor"), "echo-stdin", None)
        .await
        .expect_err("a certificate from an unknown authority is refused");
    assert!(
        matches!(error, TransportError::Unreachable { .. }),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains("presented a host certificate"),
        "{message}"
    );
    assert!(
        message.contains("signed by an authority that no"),
        "{message}"
    );
    assert!(message.contains("never records one"), "{message}");
    assert_eq!(fs::read(&fixture.wrong_known).unwrap(), before);
    assert!(!fixture.learned_anything());
    assert_eq!(lenient.connections_opened(), 0);

    let pinned_known = fixture.home.join("pinned_known_hosts");
    fs::write(
        &pinned_known,
        format!(
            "{}[127.0.0.1]:{} {}\n",
            String::from_utf8_lossy(&before),
            fixture.port,
            fixture.host_public_key,
        ),
    )
    .unwrap();
    let pinned_cfg = SshConfigFile::parse(&block("pinned", &fixture.certificate, &pinned_known));
    let pinned_transport = SshTransport::new(pinned_cfg, "nobody".to_owned());
    let pinned_err = pinned_transport
        .exec(&host("pinned"), "echo-stdin", Some(b"pinned-leaf"))
        .await
        .expect_err("a pinned plain leaf key must not bypass host certificate authority checks");
    assert!(
        matches!(pinned_err, TransportError::Unreachable { .. }),
        "{pinned_err}"
    );
    let pinned_msg = pinned_err.to_string();
    assert!(
        pinned_msg.contains("presented a host certificate")
            && pinned_msg.contains("signed by an authority"),
        "{pinned_msg}"
    );
    pinned_transport.close().await;

    // On a direct connection an expired certificate is one credential that
    // did not work, and the failure says which and what to do about it.
    let error = lenient
        .exec(&host("stale"), "echo-stdin", None)
        .await
        .expect_err("an expired certificate does not log in");
    assert!(
        matches!(error, TransportError::AuthFailed { .. }),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("expired-cert.pub expired at"), "{message}");
    assert!(message.contains("`tsh login`"), "{message}");
    lenient.close().await;
}

fn python3() -> Option<PathBuf> {
    ["/usr/bin/python3", "/bin/python3", "/usr/local/bin/python3"]
        .into_iter()
        .map(PathBuf::from)
        .find(|path| path.exists())
}

/// The whole route a Teleport node takes: an allowed `ProxyCommand` carries
/// the session, the node's certificate is checked against a wildcard
/// authority line, and a user certificate logs in.
#[tokio::test]
async fn ssh_reaches_a_certificate_host_through_a_granted_proxy_command() {
    const TEST: &str = concat!(
        module_path!(),
        "::ssh_reaches_a_certificate_host_through_a_granted_proxy_command"
    );
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        let Some(python) = python3() else {
            eprintln!("SKIPPED: python3 is unavailable");
            return;
        };
        time::timeout(Duration::from_secs(120), proxy_command_round_trip(&python))
            .await
            .expect("local SSH channels must finish");
        return;
    }
    run_in_private_home(TEST, &ScratchDir::new("ssh-proxy-command"));
}

/// The relays that have started, by process id, with what each recorded.
fn started(directory: &Path) -> Vec<(String, String)> {
    let mut relays: Vec<(String, String)> = fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                fs::read_to_string(entry.path()).unwrap(),
            )
        })
        .collect();
    relays.sort();
    relays
}

#[allow(clippy::too_many_lines)]
async fn proxy_command_round_trip(python: &Path) {
    // The name the node is known by resolves nowhere: only the command can
    // reach it. The authority line is the shape Teleport writes, and covers
    // the node by wildcard once the lookup is retried without the port.
    let fixture = Fixture::start(
        &["node.fixture.example"],
        "proxy.fixture.example,fixture.example,*.fixture.example",
    )
    .await;
    let relay = fixture.home.join("relay.py");
    fs::write(&relay, RELAY).unwrap();
    let relays = fixture.home.join("started");
    fs::create_dir(&relays).unwrap();
    let block = |alias: &str, hostname: &str, certificate: &Path, known: &Path| {
        format!(
            "Host {alias}\n  HostName {hostname}\n  Port 3022\n  User fixture\n  \
             ProxyCommand \"{}\" -I \"{}\" 127.0.0.1 {} \"{}\" --seen=%r@%h:%p/%n\n  \
             UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
            python.display(),
            relay.display(),
            fixture.port,
            relays.display(),
            known.display(),
            certificate.display(),
            fixture.identity.display(),
        )
    };
    let node = "node.fixture.example";
    let config = SshConfigFile::parse(&format!(
        "{}{}{}{}{}",
        block("ws", node, &fixture.certificate, &fixture.known),
        block("stale", node, &fixture.expired, &fixture.known),
        block(
            "logged-out",
            node,
            &fixture.home.join("absent-cert.pub"),
            &fixture.known
        ),
        block("impostor", node, &fixture.certificate, &fixture.wrong_known),
        block(
            "renamed",
            "other.fixture.example",
            &fixture.certificate,
            &fixture.known
        ),
    ));
    let grant = vec![python.display().to_string()];

    // Refusal is the default: without the grant nothing is started.
    let ungranted = SshTransport::new(config.clone(), "nobody".to_owned());
    let error = ungranted
        .exec(&host("ws"), "echo-stdin", None)
        .await
        .expect_err("a ProxyCommand nobody allowed is refused");
    assert!(
        matches!(error, TransportError::ExecFailed { .. }),
        "{error}"
    );
    let message = error.to_string();
    assert!(message.contains("proxy_commands under [ssh]"), "{message}");
    assert!(message.contains(&grant[0]), "{message}");
    assert!(started(&relays).is_empty());

    // With it, under the strict policy, the session runs over the command.
    let transport =
        SshTransport::new(config.clone(), "nobody".to_owned()).with_proxy_commands(grant.clone());
    let out = transport
        .exec(&host("ws"), "echo-stdin", Some(b"through the relay"))
        .await
        .unwrap();
    assert_eq!(
        (out.exit, out.stdout.as_str()),
        (Some(17), "through the relay")
    );
    // A second command shares the session, and so the one relay.
    let out = transport
        .exec(&host("ws"), "echo-stdin", Some(b"again"))
        .await
        .unwrap();
    assert_eq!(out.stdout, "again");
    assert_eq!(transport.connections_opened(), 1);
    let ran = started(&relays);
    assert_eq!(ran.len(), 1, "{ran:?}");
    assert_eq!(ran[0].1, "--seen=fixture@node.fixture.example:3022/ws");
    assert!(!fixture.learned_anything());

    // Closing the session ends the relay, and it is reaped rather than left
    // as a zombie: its process entry goes away.
    transport.close().await;
    #[cfg(target_os = "linux")]
    {
        let process_entry = Path::new("/proc").join(&ran[0].0);
        for _ in 0..200 {
            if !process_entry.exists() {
                break;
            }
            time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!process_entry.exists(), "relay {} is still there", ran[0].0);
    }

    // A certificate that cannot log in stops the connection before the
    // command is started: a relay may answer a stale login by opening a
    // browser nobody is watching.
    for (alias, problem) in [("stale", "expired at"), ("logged-out", "does not exist")] {
        let error = transport
            .exec(&host(alias), "echo-stdin", None)
            .await
            .expect_err(alias);
        assert!(
            matches!(error, TransportError::AuthFailed { .. }),
            "{error}"
        );
        let message = error.to_string();
        assert!(message.contains(problem), "{message}");
        assert!(message.contains("`tsh login`"), "{message}");
        assert!(
            message.contains("The ProxyCommand was not started"),
            "{message}"
        );
        assert_eq!(started(&relays).len(), 1, "{alias}");
    }

    // The relay reaches the same server, and the certificate it presents is
    // still judged here: the wrong authority and the wrong name are refused,
    // and `--accept-new` records nothing.
    let lenient = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(grant.clone())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let before = fs::read(&fixture.wrong_known).unwrap();
    for (alias, reason) in [
        ("impostor", "signed by an authority that no"),
        ("renamed", "not issued for the name other.fixture.example"),
    ] {
        let error = lenient
            .exec(&host(alias), "echo-stdin", None)
            .await
            .expect_err(alias);
        assert!(
            matches!(error, TransportError::Unreachable { .. }),
            "{error}"
        );
        let message = error.to_string();
        assert!(
            message.contains(&format!("through ProxyCommand {}", grant[0])),
            "{message}"
        );
        assert!(message.contains(reason), "{message}");
    }
    assert_eq!(started(&relays).len(), 3);
    assert_eq!(fs::read(&fixture.wrong_known).unwrap(), before);
    assert!(!fixture.learned_anything());
    assert_eq!(lenient.connections_opened(), 0);
    lenient.close().await;
}

#[tokio::test]
async fn proxy_jump_reaches_a_target_through_a_granted_proxy_command_bastion_and_host_key_alias() {
    const TEST: &str = concat!(
        module_path!(),
        "::proxy_jump_reaches_a_target_through_a_granted_proxy_command_bastion_and_host_key_alias"
    );
    if env::var_os("SPACEDECK_SSH_TEST_CHILD").is_some() {
        let Some(python) = python3() else {
            eprintln!("SKIPPED: python3 is unavailable");
            return;
        };
        Box::pin(time::timeout(
            Duration::from_secs(60),
            proxy_jump_through_proxy_command_round_trip(&python),
        ))
        .await
        .expect("local SSH channels must finish");
        return;
    }
    run_in_private_home(TEST, &ScratchDir::new("ssh-proxy-jump-command"));
}

async fn proxy_jump_through_proxy_command_round_trip(python: &Path) {
    let home = PathBuf::from(env::var_os("HOME").unwrap());
    let bastion =
        Fixture::start_in(home.join("bastion"), &["bastion-alias"], "bastion-alias").await;
    let target = Fixture::start_in(home.join("target"), &["target-alias"], "target-alias").await;
    let relays = home.join("jump-relays");
    fs::create_dir(&relays).unwrap();
    let script = home.join("jump-relay.py");
    fs::write(&script, RELAY).unwrap();

    let inner_block = |alias: &str, cert: &Path| {
        format!(
            "Host {alias}\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
             User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
             CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
            target.port,
            target.known.display(),
            cert.display(),
            target.identity.display(),
        )
    };
    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port 3022\n  HostKeyAlias bastion-alias\n  \
         User fixture\n  ProxyCommand \"{}\" -I \"{}\" 127.0.0.1 {} \"{}\" --seen=%r@%h:%p/%n\n  \
         UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host direct-target\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  \
         IdentityFile \"{}\"\n\
         Host wrong-kh-inner\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
         CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host wrong-id-inner\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
         CertificateFile \"{}\"\n  IdentityFile \"{}\"\n{}{}{}{}",
        python.display(),
        script.display(),
        bastion.port,
        relays.display(),
        bastion.known.display(),
        bastion.certificate.display(),
        bastion.identity.display(),
        target.port,
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.wrong_known.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.known.display(),
        target.certificate.display(),
        home.join("missing-key").display(),
        inner_block("inner", &target.certificate),
        inner_block("inner-two", &target.certificate),
        inner_block("inner-three", &target.certificate),
        inner_block("stale-inner", &target.expired),
    ));
    let grant = vec![python.display().to_string()];

    let ungranted = SshTransport::new(config.clone(), "nobody".to_owned());
    let err = ungranted
        .exec(&host("inner"), "echo-stdin", Some(b"blocked"))
        .await
        .expect_err("bastion ProxyCommand without grant must be refused");
    assert!(
        err.to_string().contains("proxy_commands under [ssh]"),
        "{err}"
    );
    assert!(started(&relays).is_empty());

    let transport = SshTransport::new(config, "nobody".to_owned()).with_proxy_commands(grant);
    let stale_err = transport
        .exec(&host("stale-inner"), "echo-stdin", Some(b"expired"))
        .await
        .expect_err("expired target certificate must refuse before starting bastion ProxyCommand");
    assert!(
        matches!(stale_err, TransportError::AuthFailed { .. }),
        "{stale_err}"
    );
    assert!(started(&relays).is_empty());

    let (inner, inner_two) = (host("inner"), host("inner-two"));
    let (first, second) = tokio::join!(
        transport.exec(&inner, "echo-stdin", Some(b"via bastion relay")),
        transport.exec(&inner_two, "echo-stdin", Some(b"second target")),
    );
    let first = first.unwrap();
    assert_eq!(
        (first.exit, first.stdout.as_str()),
        (Some(17), "via bastion relay")
    );
    assert_eq!(second.unwrap().stdout, "second target");
    let ran = started(&relays);
    assert_eq!(ran.len(), 1, "{ran:?}");
    assert_eq!(ran[0].1, "--seen=fixture@127.0.0.1:3022/bastion");

    let revoked = verify_revocation_and_retarget(transport).await;
    revoked.close().await;
    assert_relay_reaped(&ran[0].0).await;
    verify_dead_bastion_recovery(python, &script, &home, &bastion, &target).await;
    verify_shared_direct_and_bastion_session(python, &script, &home, &bastion, &target).await;
    verify_replaced_proxy_relay_reaped(python, &script, &home, &target).await;
    verify_plain_host_key_alias(&target).await;
}

fn shared_bastion_config(
    python: &Path,
    script: &Path,
    relays: &Path,
    bastion: &Fixture,
    target: &Fixture,
) -> SshConfigFile {
    let target_block = |name: &str, jump: &str| {
        format!(
            "Host {name}\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
             User fixture\n{jump}  UserKnownHostsFile \"{}\"\n  \
             CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
            target.port,
            target.known.display(),
            target.certificate.display(),
            target.identity.display(),
        )
    };
    SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port 3022\n  HostKeyAlias bastion-alias\n  \
         User fixture\n  ProxyCommand \"{}\" -I \"{}\" 127.0.0.1 {} \"{}\" --seen=%n\n  \
         UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n{}{}{}",
        python.display(),
        script.display(),
        bastion.port,
        relays.display(),
        bastion.known.display(),
        bastion.certificate.display(),
        bastion.identity.display(),
        target_block("inner", "  ProxyJump bastion\n"),
        target_block("inner-two", "  ProxyJump bastion\n"),
        target_block("other-direct", ""),
    ))
}

async fn verify_shared_direct_and_bastion_session(
    python: &Path,
    script: &Path,
    home: &Path,
    bastion: &Fixture,
    target: &Fixture,
) {
    let relays = home.join("shared-bastion-relays");
    fs::create_dir(&relays).unwrap();
    let config = shared_bastion_config(python, script, &relays, bastion, target);
    let grant = vec![python.display().to_string()];

    let transport =
        SshTransport::new(config.clone(), "nobody".to_owned()).with_proxy_commands(grant.clone());
    let (bastion_host, inner_host) = (host("bastion"), host("inner"));
    let (direct_res, jumped_res) = tokio::join!(
        transport.exec(&bastion_host, "echo-stdin", Some(b"direct-bastion")),
        transport.exec(&inner_host, "echo-stdin", Some(b"via-bastion")),
    );
    assert_eq!(direct_res.unwrap().stdout, "direct-bastion");
    assert_eq!(jumped_res.unwrap().stdout, "via-bastion");
    let first_relays = started(&relays);
    assert_eq!(first_relays.len(), 1, "{first_relays:?}");
    assert_eq!(transport.connections_opened(), 2);

    let retargeted_bastion = Host {
        addr: "other-direct".to_owned(),
        ..host("bastion")
    };
    assert_eq!(
        transport
            .exec(&retargeted_bastion, "echo-stdin", Some(b"other"))
            .await
            .unwrap()
            .stdout,
        "other"
    );
    assert_eq!(
        transport
            .exec(&host("inner-two"), "echo-stdin", Some(b"still-shared"))
            .await
            .unwrap()
            .stdout,
        "still-shared"
    );
    assert_eq!(started(&relays).len(), 1);
    assert_eq!(transport.connections_opened(), 4);
    transport.close().await;
    assert_relay_reaped(&first_relays[0].0).await;

    verify_forget_and_retarget_keeps_active_tunnel(config, grant, &relays).await;
}

async fn verify_forget_and_retarget_keeps_active_tunnel(
    config: SshConfigFile,
    grant: Vec<String>,
    relays: &Path,
) {
    let second = SshTransport::new(config, "nobody".to_owned()).with_proxy_commands(grant);
    let bastion_alias_b = Host {
        name: "bastion-b".to_owned(),
        addr: "bastion".to_owned(),
        ..host("bastion")
    };
    for (target_host, payload) in [
        (host("bastion"), b"before-forget".as_slice()),
        (bastion_alias_b.clone(), b"alias-b-shared".as_slice()),
        (host("inner"), b"shared-before-forget".as_slice()),
    ] {
        assert_eq!(
            second
                .exec(&target_host, "echo-stdin", Some(payload))
                .await
                .unwrap()
                .stdout,
            str::from_utf8(payload).unwrap()
        );
    }
    assert_eq!(started(relays).len(), 2);
    assert_eq!(second.connections_opened(), 2);

    second.forget("bastion").await;
    let retargeted_alias_b = Host {
        addr: "other-direct".to_owned(),
        ..bastion_alias_b
    };
    assert_eq!(
        second
            .exec(&retargeted_alias_b, "echo-stdin", Some(b"retarget-b"))
            .await
            .unwrap()
            .stdout,
        "retarget-b"
    );
    assert_eq!(
        second
            .exec(&host("inner"), "echo-stdin", Some(b"tunnel-survived"))
            .await
            .unwrap()
            .stdout,
        "tunnel-survived"
    );
    assert_eq!(second.connections_opened(), 3);

    assert_eq!(
        second
            .exec(&host("bastion"), "echo-stdin", Some(b"after-forget"))
            .await
            .unwrap()
            .stdout,
        "after-forget"
    );
    assert_eq!(
        second
            .exec(&host("inner-two"), "echo-stdin", Some(b"reuses-fresh"))
            .await
            .unwrap()
            .stdout,
        "reuses-fresh"
    );
    let all_relays = started(relays);
    assert_eq!(all_relays.len(), 3, "{all_relays:?}");
    assert_eq!(second.connections_opened(), 5);
    second.close().await;
    for (pid, _) in all_relays {
        assert_relay_reaped(&pid).await;
    }
}

async fn verify_dead_bastion_recovery(
    python: &Path,
    script: &Path,
    home: &Path,
    bastion: &Fixture,
    target: &Fixture,
) {
    use std::net::TcpListener;

    let relays = home.join("dead-bastion-relays");
    fs::create_dir(&relays).unwrap();
    let drop_trigger = home.join("dead-bastion-drop-next");
    let unused_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  Port 3022\n  HostKeyAlias bastion-alias\n  \
         User fixture\n  ProxyCommand \"{}\" -I \"{}\" 127.0.0.1 {} \"{}\" --seen=%n \"{}\"\n  \
         UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host one\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
         CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host two\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
         CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host closed-target\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyJump bastion\n  UserKnownHostsFile \"{}\"\n  \
         CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
        python.display(),
        script.display(),
        bastion.port,
        relays.display(),
        drop_trigger.display(),
        bastion.known.display(),
        bastion.certificate.display(),
        bastion.identity.display(),
        target.port,
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
        unused_port,
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![python.display().to_string()]);
    assert_eq!(
        transport
            .exec(&host("one"), "echo-stdin", Some(b"before-kill"))
            .await
            .unwrap()
            .stdout,
        "before-kill"
    );
    let ran = started(&relays);
    assert_eq!(ran.len(), 1, "{ran:?}");

    assert!(
        transport
            .exec(&host("closed-target"), "echo-stdin", Some(b"refused"))
            .await
            .is_err()
    );
    assert_eq!(started(&relays).len(), 1);

    fs::write(&drop_trigger, b"drop").unwrap();

    assert_eq!(
        transport
            .exec(&host("two"), "echo-stdin", Some(b"after-kill-two"))
            .await
            .unwrap()
            .stdout,
        "after-kill-two"
    );
    assert!(!drop_trigger.exists());
    assert_eq!(
        transport
            .exec(&host("one"), "echo-stdin", Some(b"after-kill-one"))
            .await
            .unwrap()
            .stdout,
        "after-kill-one"
    );
    let after = started(&relays);
    assert_eq!(after.len(), 2, "{after:?}");
    let replacement = after
        .iter()
        .find(|entry| !ran.contains(entry))
        .expect("fresh relay must be spawned after live bastion drops on channel open");
    transport.close().await;
    assert_relay_reaped(&replacement.0).await;
}

async fn verify_revocation_and_retarget(transport: SshTransport) -> SshTransport {
    let no_exec_inner = Host {
        tags: vec!["no-exec".to_owned()],
        ..host("inner")
    };
    assert!(
        transport
            .exec(&no_exec_inner, "echo-stdin", Some(b"refused"))
            .await
            .expect_err("no-exec host must not reuse a pooled session")
            .to_string()
            .contains("no-exec")
    );

    let stale_retargeted = Host {
        addr: "stale-inner".to_owned(),
        ..host("inner")
    };
    assert!(matches!(
        transport
            .exec(&stale_retargeted, "echo-stdin", Some(b"stale"))
            .await
            .expect_err("retargeting to expired certificate must not reuse pooled session"),
        TransportError::AuthFailed { .. }
    ));

    let wrong_kh = Host {
        addr: "wrong-kh-inner".to_owned(),
        ..host("inner")
    };
    assert!(matches!(
        transport
            .exec(&wrong_kh, "echo-stdin", Some(b"wrong-kh"))
            .await
            .expect_err("changing UserKnownHostsFile must not reuse pooled session"),
        TransportError::Unreachable { .. }
    ));

    let wrong_id = Host {
        addr: "wrong-id-inner".to_owned(),
        ..host("inner")
    };
    assert!(matches!(
        transport
            .exec(&wrong_id, "echo-stdin", Some(b"wrong-id"))
            .await
            .expect_err("changing IdentityFile must not reuse pooled session"),
        TransportError::AuthFailed { .. }
    ));

    let revoked = transport.with_proxy_commands(Vec::new());
    for alias in ["inner", "inner-three"] {
        assert!(
            revoked
                .exec(&host(alias), "echo-stdin", Some(b"revoked"))
                .await
                .expect_err("revoked grant must not reuse pooled target or bastion")
                .to_string()
                .contains("proxy_commands under [ssh]"),
            "{alias}"
        );
    }
    let before_retarget = revoked.connections_opened();
    let retargeted = Host {
        addr: "direct-target".to_owned(),
        ..host("inner")
    };
    assert_eq!(
        revoked
            .exec(&retargeted, "echo-stdin", Some(b"direct"))
            .await
            .unwrap()
            .stdout,
        "direct"
    );
    assert_eq!(revoked.connections_opened(), before_retarget + 1);
    revoked
}

async fn verify_replaced_proxy_relay_reaped(
    python: &Path,
    script: &Path,
    home: &Path,
    target: &Fixture,
) {
    let relays = home.join("replace-relays");
    fs::create_dir(&relays).unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host via-cmd\n  HostName 127.0.0.1\n  Port 3022\n  HostKeyAlias target-alias\n  \
         User fixture\n  ProxyCommand \"{}\" -I \"{}\" 127.0.0.1 {} \"{}\" --seen=%n\n  \
         UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host via-tcp\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias target-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  \
         IdentityFile \"{}\"\n",
        python.display(),
        script.display(),
        target.port,
        relays.display(),
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.known.display(),
        target.certificate.display(),
        target.identity.display(),
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![python.display().to_string()]);
    let slot = Host {
        name: "slot".to_owned(),
        addr: "via-cmd".to_owned(),
        ..black_hole()
    };
    assert_eq!(
        transport
            .exec(&slot, "echo-stdin", Some(b"first"))
            .await
            .unwrap()
            .stdout,
        "first"
    );
    let ran = started(&relays);
    assert_eq!(ran.len(), 1, "{ran:?}");

    let replaced = Host {
        addr: "via-tcp".to_owned(),
        ..slot
    };
    assert_eq!(
        transport
            .exec(&replaced, "echo-stdin", Some(b"second"))
            .await
            .unwrap()
            .stdout,
        "second"
    );
    assert_relay_reaped(&ran[0].0).await;
    transport.close().await;
}

async fn assert_relay_reaped(pid: &str) {
    #[cfg(target_os = "linux")]
    {
        let process_entry = Path::new("/proc").join(pid);
        for _ in 0..200 {
            if !process_entry.exists() {
                break;
            }
            time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!process_entry.exists(), "relay {pid} is still there");
    }
    #[cfg(not(target_os = "linux"))]
    let _ = pid;
}

async fn verify_plain_host_key_alias(target: &Fixture) {
    let config = SshConfigFile::parse(&format!(
        "Host aliased\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host unaliased\n  HostName 127.0.0.1\n  Port {}\n  \
         User fixture\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
        target.port,
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.certificate.display(),
        target.identity.display(),
    ));
    let learn = SshTransport::new(config.clone(), "nobody".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    assert_eq!(
        learn
            .exec(&host("aliased"), "echo-stdin", Some(b"learned"))
            .await
            .unwrap()
            .stdout,
        "learned"
    );
    learn.close().await;

    let known =
        fs::read_to_string(PathBuf::from(env::var_os("HOME").unwrap()).join(".ssh/known_hosts"))
            .unwrap();
    assert!(
        known.lines().any(|line| line.starts_with("plain-alias ")),
        "{known}"
    );

    let strict = SshTransport::new(config, "nobody".to_owned());
    assert_eq!(
        strict
            .exec(&host("aliased"), "echo-stdin", Some(b"verified"))
            .await
            .unwrap()
            .stdout,
        "verified"
    );
    assert!(
        strict
            .exec(&host("unaliased"), "echo-stdin", Some(b"unknown"))
            .await
            .is_err()
    );
    strict.close().await;
    verify_custom_known_hosts(target).await;
}

async fn verify_custom_known_hosts(target: &Fixture) {
    let custom_kh = PathBuf::from(env::var_os("HOME").unwrap()).join("custom_known_hosts");
    let custom_cfg = SshConfigFile::parse(&format!(
        "Host custom\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host no-kh\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  UserKnownHostsFile none\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
        target.port,
        custom_kh.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        target.certificate.display(),
        target.identity.display(),
    ));
    let strict_custom = SshTransport::new(custom_cfg.clone(), "nobody".to_owned());
    assert!(
        strict_custom
            .exec(&host("custom"), "echo-stdin", Some(b"not-in-custom"))
            .await
            .is_err()
    );
    assert!(
        strict_custom
            .exec(&host("no-kh"), "echo-stdin", Some(b"none"))
            .await
            .is_err()
    );
    strict_custom.close().await;

    let learn_custom = SshTransport::new(custom_cfg.clone(), "nobody".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    assert_eq!(
        learn_custom
            .exec(&host("custom"), "echo-stdin", Some(b"learned-custom"))
            .await
            .unwrap()
            .stdout,
        "learned-custom"
    );
    let no_kh_err = learn_custom
        .exec(&host("no-kh"), "echo-stdin", Some(b"cannot-learn-none"))
        .await
        .expect_err("UserKnownHostsFile none must not allow learning");
    assert!(
        no_kh_err.to_string().contains("UserKnownHostsFile none"),
        "{no_kh_err}"
    );
    learn_custom.close().await;

    let learned_content = fs::read_to_string(&custom_kh).unwrap();
    let learned_line = learned_content
        .lines()
        .find(|line| line.starts_with("plain-alias "))
        .unwrap_or_else(|| panic!("expected plain-alias entry in {learned_content:?}"));
    let key_part = learned_line
        .strip_prefix("plain-alias ")
        .expect("learned line starts with alias");
    let hashed_alias = "|1|JVKG/tUWG94RoVQ6WP13jVBATX4=|rFqQWQJ3W58o4QS7rjUYqPAbKB0=";
    for revoked_entry in [
        format!("{learned_line}\n@revoked {learned_line}\n"),
        format!("{learned_line}\n@revoked {hashed_alias} {key_part}\n"),
    ] {
        fs::write(&custom_kh, revoked_entry).unwrap();
        let strict_revoked = SshTransport::new(custom_cfg.clone(), "nobody".to_owned());
        let err = strict_revoked
            .exec(&host("custom"), "echo-stdin", Some(b"revoked"))
            .await
            .expect_err("revoked plain host key must be refused");
        let message = err.to_string();
        assert!(message.contains("REVOKED"), "{message}");
        assert!(message.contains("custom_known_hosts"), "{message}");
        strict_revoked.close().await;
    }

    verify_multi_file_known_hosts(target, &custom_kh, learned_line).await;
}

async fn verify_multi_file_known_hosts(target: &Fixture, custom_kh: &Path, learned_line: &str) {
    let stale_kh = PathBuf::from(env::var_os("HOME").unwrap()).join("stale_known_hosts");
    let other_key =
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl";
    fs::write(&stale_kh, format!("plain-alias {other_key}\n")).unwrap();
    fs::write(custom_kh, format!("{learned_line}\n")).unwrap();
    let multi_cfg = SshConfigFile::parse(&format!(
        "Host multi\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\" \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n\
         Host conflict\n  HostName 127.0.0.1\n  Port {}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
        target.port,
        stale_kh.display(),
        custom_kh.display(),
        target.certificate.display(),
        target.identity.display(),
        target.port,
        stale_kh.display(),
        target.certificate.display(),
        target.identity.display(),
    ));
    let multi_transport = SshTransport::new(multi_cfg.clone(), "nobody".to_owned());
    assert_eq!(
        multi_transport
            .exec(&host("multi"), "echo-stdin", Some(b"second-file-matches"))
            .await
            .unwrap()
            .stdout,
        "second-file-matches"
    );
    let conflict_err = multi_transport
        .exec(&host("conflict"), "echo-stdin", Some(b"changed"))
        .await
        .expect_err("conflicting plain key must be refused");
    let conflict_msg = conflict_err.to_string();
    assert!(conflict_msg.contains("CHANGED"), "{conflict_msg}");
    assert!(
        conflict_msg.contains(&format!("ssh-keygen -f {}", stale_kh.display())),
        "{conflict_msg}"
    );
    multi_transport.close().await;

    fs::write(custom_kh, format!("@revoked {learned_line}\n")).unwrap();
    let second_revoked = SshTransport::new(multi_cfg, "nobody".to_owned());
    let second_err = second_revoked
        .exec(&host("multi"), "echo-stdin", Some(b"revoked-in-second"))
        .await
        .expect_err("revocation in second configured file must refuse");
    let second_msg = second_err.to_string();
    assert!(second_msg.contains("REVOKED"), "{second_msg}");
    assert!(second_msg.contains("custom_known_hosts"), "{second_msg}");
    second_revoked.close().await;

    let ca_only_kh = PathBuf::from(env::var_os("HOME").unwrap()).join("ca_only_known_hosts");
    let ca_line = format!("@cert-authority plain-alias {other_key}\n");
    fs::write(&ca_only_kh, &ca_line).unwrap();
    let plain_port = start_plain_ssh(fresh_key()).await;
    let ca_only_cfg = SshConfigFile::parse(&format!(
        "Host ca-only\n  HostName 127.0.0.1\n  Port {plain_port}\n  HostKeyAlias plain-alias\n  \
         User fixture\n  UserKnownHostsFile \"{}\"\n  CertificateFile \"{}\"\n  IdentityFile \"{}\"\n",
        ca_only_kh.display(),
        target.certificate.display(),
        target.identity.display(),
    ));
    let downgrade_attempt = SshTransport::new(ca_only_cfg, "nobody".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew);
    let err = downgrade_attempt
        .exec(&host("ca-only"), "echo-stdin", Some(b"plain-downgrade"))
        .await
        .expect_err("--accept-new must refuse plain key when @cert-authority covers host");
    let err_msg = err.to_string();
    assert!(
        err_msg.contains("refused to record an unrecognized plain host key"),
        "{err_msg}"
    );
    assert_eq!(fs::read_to_string(&ca_only_kh).unwrap(), ca_line);
    downgrade_attempt.close().await;
}

async fn start_plain_ssh(host_key: PrivateKey) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let authority = fresh_key().public_key().key_data().clone();
    let config = Arc::new(server::Config {
        keys: vec![host_key],
        certificates: Vec::new(),
        auth_rejection_time: Duration::from_millis(10),
        auth_rejection_time_initial: Some(Duration::ZERO),
        ..server::Config::default()
    });
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let config = Arc::clone(&config);
            let handler = CertificateSsh {
                authority: authority.clone(),
                sessions: HashSet::new(),
            };
            tokio::spawn(async move {
                if let Ok(session) = server::run_stream(config, socket, handler).await {
                    let _ = session.await;
                }
            });
        }
    });
    port
}
