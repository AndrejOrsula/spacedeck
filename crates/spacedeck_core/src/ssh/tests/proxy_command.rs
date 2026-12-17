#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::{Host, SshConfigFile, SshTransport, TransportError, black_hole};
use crate::ssh::proxy_command::{self, STDERR_KEEP_BYTES, TokenValues};
use crate::ssh::{CapabilityProbeBudget, CapabilitySlot};
use crate::transport::Transport;
use spacedeck_test_support::ScratchDir;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::{task, time};

fn words(command: &str) -> Vec<String> {
    proxy_command::split_words(command).unwrap()
}

fn refusal(command: &str) -> String {
    proxy_command::split_words(command).expect_err(command)
}

const VALUES: TokenValues<'static> = TokenValues {
    hostname: "node.lab.example",
    port: 3022,
    user: "alice",
    alias: "ws",
};

fn expand(word: &str, values: &TokenValues<'_>) -> Result<String, String> {
    proxy_command::expand_tokens(&[word.to_owned()], values).map(|mut argv| argv.remove(0))
}

/// A program every POSIX system has, by the absolute path a grant needs.
fn system_tool(name: &str) -> String {
    ["/bin", "/usr/bin"]
        .into_iter()
        .map(|directory| Path::new(directory).join(name))
        .find(|path| path.exists())
        .unwrap_or_else(|| panic!("required utility is unavailable: {name}"))
        .display()
        .to_string()
}

fn host(alias: &str) -> Host {
    Host {
        name: alias.to_owned(),
        addr: alias.to_owned(),
        ..black_hole()
    }
}

#[test]
fn a_command_splits_into_words_the_way_a_shell_splits_it() {
    assert_eq!(
        words("\"/opt/teleport/bin/tsh\" proxy ssh --cluster=lab %r@%h:%p"),
        [
            "/opt/teleport/bin/tsh",
            "proxy",
            "ssh",
            "--cluster=lab",
            "%r@%h:%p"
        ]
    );
    // Quotes group and vanish; adjacent spans are one word.
    assert_eq!(
        words("/bin/relay 'a b'\"c d\"e  \t f"),
        ["/bin/relay", "a bc de", "f"]
    );
    // Inside single quotes nothing is special, and an empty span is a word.
    assert_eq!(
        words("/bin/relay '$HOME `x` | > *' ''"),
        ["/bin/relay", "$HOME `x` | > *", ""]
    );
    // A backslash escapes one character outside quotes, and only the four a
    // shell escapes inside double quotes.
    assert_eq!(
        words(r#"/bin/relay a\ b \$x "q\"q" "p\\p" "n\n""#),
        ["/bin/relay", "a b", "$x", "q\"q", r"p\p", r"n\n"]
    );
    // A `#` or `~` inside a word is data.
    assert_eq!(
        words("/bin/relay a#b a~b -o=x"),
        ["/bin/relay", "a#b", "a~b", "-o=x"]
    );
}

#[test]
fn a_command_that_needs_a_shell_is_refused_and_says_what_needed_one() {
    for (command, character) in [
        ("/bin/relay $HOME", '$'),
        ("/bin/relay \"$HOME\"", '$'),
        ("/bin/relay `id`", '`'),
        ("/bin/relay \"`id`\"", '`'),
        ("/bin/relay a | b", '|'),
        ("/bin/relay a && b", '&'),
        ("/bin/relay a; b", ';'),
        ("/bin/relay < in", '<'),
        ("/bin/relay 2>/dev/null", '>'),
        ("/bin/relay (a)", '('),
        ("/bin/relay a)", ')'),
        ("/bin/relay {a,b}", '{'),
        ("/bin/relay a}", '}'),
        ("/bin/relay *.conf", '*'),
        ("/bin/relay a?", '?'),
        ("/bin/relay [ab]", '['),
        ("/bin/relay ~/key", '~'),
        ("/bin/relay # note", '#'),
    ] {
        let reason = refusal(command);
        assert!(
            reason.contains(&format!("{character:?}")),
            "{command}: {reason}"
        );
        assert!(reason.contains("without a shell"), "{command}: {reason}");
    }
    assert!(refusal("/bin/relay 'open").contains("single quote is not closed"));
    assert!(refusal("/bin/relay \"open").contains("double quote is not closed"));
    assert!(refusal("/bin/relay \"open\\").contains("double quote is not closed"));
    assert!(refusal("/bin/relay a\\").contains("trailing backslash"));
    assert!(refusal("/bin/relay a\u{7}b").contains("control character"));
    for empty in ["", "   ", "\t"] {
        assert!(refusal(empty).contains("names no program"), "{empty:?}");
    }
}

#[test]
fn tokens_expand_once_and_everywhere_in_a_word() {
    assert_eq!(
        proxy_command::expand_tokens(
            &[
                "/bin/relay".to_owned(),
                "%r@%h:%p".to_owned(),
                "--alias=%n".to_owned(),
                "100%%".to_owned(),
                "plain".to_owned(),
            ],
            &VALUES,
        )
        .unwrap(),
        [
            "/bin/relay",
            "alice@node.lab.example:3022",
            "--alias=ws",
            "100%",
            "plain"
        ]
    );
    // A value is data. A second pass would turn this user into a hostname,
    // and this hostname's zone into a port.
    let tricky = TokenValues {
        hostname: "fe80::1%p",
        user: "%h",
        alias: "%%n",
        ..VALUES
    };
    assert_eq!(
        expand("%r %h %n %%h", &tricky).unwrap(),
        "%h fe80::1%p %%n %h"
    );
}

#[test]
fn an_unknown_or_unfinished_token_is_refused() {
    for token in ["%C", "%d", "%i", "%L", "%l", "%u", "%k", "%H", "%T"] {
        let reason = expand(&format!("x{token}y"), &VALUES).expect_err(token);
        assert!(
            reason.contains(&format!("the token {token} is not supported")),
            "{reason}"
        );
        assert!(reason.contains("%h, %p, %r, %n and %%"), "{reason}");
    }
    assert!(
        expand("50%", &VALUES)
            .expect_err("trailing")
            .contains("trailing %")
    );
}

#[test]
fn a_value_that_could_be_read_as_an_option_or_is_malformed_is_refused() {
    let with = |hostname: &'static str, user: &'static str, alias: &'static str| TokenValues {
        hostname,
        user,
        alias,
        ..VALUES
    };
    for (word, values, reason) in [
        ("%h", with("-oProxyCommand=x", "u", "a"), "begins with '-'"),
        ("%r", with("h", "-l", "a"), "begins with '-'"),
        ("%n", with("h", "u", "-v"), "begins with '-'"),
        // The check is on the value, wherever in the word it lands.
        ("--host=%h", with("-x", "u", "a"), "begins with '-'"),
        ("%h", with("", "u", "a"), "hostname (%h) is empty"),
        ("%r", with("h", "", "a"), "user (%r) is empty"),
        ("%n", with("h", "u", ""), "alias (%n) is empty"),
        (
            "%h",
            with("a b", "u", "a"),
            "characters a hostname cannot have",
        ),
        (
            "%h",
            with("a;b", "u", "a"),
            "characters a hostname cannot have",
        ),
        (
            "%h",
            with("a/b", "u", "a"),
            "characters a hostname cannot have",
        ),
        (
            "%h",
            with("[::1]", "u", "a"),
            "characters a hostname cannot have",
        ),
        (
            "%r",
            with("h", "a b", "a"),
            "whitespace or shell characters",
        ),
        (
            "%r",
            with("h", "a$(id)", "a"),
            "whitespace or shell characters",
        ),
        (
            "%r",
            with("h", "a\nb", "a"),
            "whitespace or shell characters",
        ),
        (
            "%n",
            with("h", "u", "a`b"),
            "whitespace or shell characters",
        ),
        (
            "%n",
            with("h", "u", "a|b"),
            "whitespace or shell characters",
        ),
    ] {
        let refused = expand(word, &values).expect_err(word);
        assert!(refused.contains(reason), "{word} {values:?}: {refused}");
    }
    // Only a value the command refers to is checked, and these are fine.
    assert_eq!(expand("%h", &with("::1", "-l", "-v")).unwrap(), "::1");
    assert_eq!(
        expand("%h", &with("fe80::1%eth0", "u", "a")).unwrap(),
        "fe80::1%eth0"
    );
    assert_eq!(
        expand("%r", &with("h", "a.b-c_d@e", "a")).unwrap(),
        "a.b-c_d@e"
    );
}

#[tokio::test]
async fn only_an_absolute_program_is_ever_started() {
    for argv in [
        Vec::new(),
        vec!["sh".to_owned()],
        vec!["./sh".to_owned()],
        vec!["bin/sh".to_owned()],
    ] {
        let Err(error) = proxy_command::spawn(&argv) else {
            panic!("{argv:?} must not be started");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidInput, "{argv:?}");
    }
    let Err(error) = proxy_command::spawn(&["/nonexistent/spacedeck-relay".to_owned()]) else {
        panic!("a missing program cannot start");
    };
    assert_eq!(error.kind(), ErrorKind::NotFound);
}

#[tokio::test]
async fn the_stream_is_the_commands_input_and_output_and_closing_it_ends_the_command() {
    let (mut stream, supervisor) = proxy_command::spawn(&[system_tool("cat")]).unwrap();
    stream.write_all(b"SSH-2.0-fixture\r\n").await.unwrap();
    stream.flush().await.unwrap();
    let mut echoed = [0_u8; 17];
    time::timeout(Duration::from_secs(10), stream.read_exact(&mut echoed))
        .await
        .expect("cat echoes promptly")
        .unwrap();
    assert_eq!(&echoed, b"SSH-2.0-fixture\r\n");

    drop(stream);
    let ended = time::timeout(Duration::from_secs(10), supervisor.ended())
        .await
        .expect("cat leaves when its input closes")
        .expect("the supervisor reaps the command");
    // `cat` saw its input close and left by itself.
    assert!(!ended.killed);
    assert_eq!(ended.status.and_then(|status| status.code()), Some(0));
    assert_eq!(ended.describe().as_deref(), Some("exited with status 0"));
}

#[tokio::test]
async fn a_command_that_outlives_its_stream_is_killed_and_reaped() {
    let (stream, supervisor) =
        proxy_command::spawn(&[system_tool("sleep"), "600".to_owned()]).unwrap();
    drop(stream);
    let ended = time::timeout(Duration::from_secs(10), supervisor.ended())
        .await
        .expect("the command is not waited for")
        .unwrap();
    assert!(ended.killed);
    // Reaped: there is a status, and it is a signal rather than an exit.
    let status = ended.status.expect("the killed command was waited for");
    assert_eq!(status.code(), None);
    // A stopped command that said nothing adds nothing to a message.
    assert_eq!(ended.describe(), None);
}

#[tokio::test]
async fn a_failing_commands_words_are_kept_bounded_and_on_one_line() {
    let script = "i=0; while [ $i -lt 400 ]; do echo \"ERROR: not logged in ($i)\" >&2; \
                  i=$((i+1)); done; printf 'tail\\033[0m\\n' >&2; exit 3";
    let (stream, supervisor) =
        proxy_command::spawn(&[system_tool("sh"), "-c".to_owned(), script.to_owned()]).unwrap();
    let ended = time::timeout(Duration::from_secs(10), supervisor.ended())
        .await
        .expect("the command exits by itself")
        .unwrap();
    drop(stream);
    assert!(!ended.killed);
    assert_eq!(ended.status.and_then(|status| status.code()), Some(3));
    // Far more than the bound was written, and the command still finished:
    // the rest was drained, not kept.
    assert_eq!(ended.stderr.len(), STDERR_KEEP_BYTES);

    let described = ended.describe().unwrap();
    assert!(
        described.starts_with("exited with status 3 and said: ERROR: not logged in (0); ERROR:"),
        "{described}"
    );
    assert!(described.ends_with('…'), "{described}");
    assert!(!described.contains('\n'), "{described}");
    assert!(described.chars().count() < 500, "{described}");
}

#[tokio::test]
async fn control_characters_in_a_commands_words_do_not_reach_the_message() {
    let (stream, supervisor) = proxy_command::spawn(&[
        system_tool("sh"),
        "-c".to_owned(),
        "printf 'bad\\033[31mlogin\\r\\n\\n  again  \\n' >&2; exit 1".to_owned(),
    ])
    .unwrap();
    let ended = time::timeout(Duration::from_secs(10), supervisor.ended())
        .await
        .expect("the command exits by itself")
        .unwrap();
    drop(stream);
    assert_eq!(
        ended.describe().as_deref(),
        Some("exited with status 1 and said: bad [31mlogin; again")
    );
}

/// A connection that gives up does not wait for the stream to close: russh
/// can still be holding it.
#[tokio::test]
async fn a_command_is_killed_and_reaped_while_its_stream_is_still_open() {
    let (stream, supervisor) =
        proxy_command::spawn(&[system_tool("sleep"), "600".to_owned()]).unwrap();
    let began = time::Instant::now();
    let ended = supervisor
        .finish(Duration::ZERO)
        .await
        .expect("the command is reaped promptly");
    assert!(ended.killed);
    assert_eq!(ended.status.and_then(|status| status.code()), None);
    assert!(
        began.elapsed() < Duration::from_secs(5),
        "{:?}",
        began.elapsed()
    );
    drop(stream);
}

/// A command that is already failing keeps its own status and last words.
#[tokio::test]
async fn a_command_that_fails_by_itself_is_not_reported_as_killed() {
    let (stream, supervisor) = proxy_command::spawn(&[
        system_tool("sh"),
        "-c".to_owned(),
        "echo 'ERROR: not logged in' >&2; exit 1".to_owned(),
    ])
    .unwrap();
    let ended = supervisor
        .finish(Duration::from_secs(10))
        .await
        .expect("the command exits by itself");
    drop(stream);
    assert!(!ended.killed);
    assert_eq!(
        ended.describe().as_deref(),
        Some("exited with status 1 and said: ERROR: not logged in")
    );
}

/// A granted command is started for a host that may execute and for no
/// other, and it is not started while its certificate cannot log in.
#[tokio::test]
async fn nothing_is_started_for_a_refused_proxy_command_host() {
    let dir = ScratchDir::new("ssh-proxy-refusals");
    let touch = system_tool("touch");
    let marker = |name: &str| dir.path().join(name);
    let block = |alias: &str, extra: &str| {
        format!(
            "Host {alias}\n  HostName {alias}.fixture.example\n  ProxyCommand {touch} \"{}\"\n{extra}",
            marker(alias).display()
        )
    };
    let config = SshConfigFile::parse(&format!(
        "{}{}{}",
        block("allowed", ""),
        block("tagged", ""),
        block(
            "logged-out",
            &format!(
                "  CertificateFile \"{}\"\n",
                marker("no-cert.pub").display()
            )
        ),
    ));
    let transport = SshTransport::new(config.clone(), "nobody".to_owned())
        .with_proxy_commands(vec![touch.clone()]);

    // No grant: refused, and `touch` did not run.
    let error = SshTransport::new(config, "nobody".to_owned())
        .exec(&host("allowed"), "true", None)
        .await
        .expect_err("no grant");
    assert!(
        matches!(error, TransportError::ExecFailed { .. }),
        "{error}"
    );
    assert!(!marker("allowed").exists());

    // A `no-exec` host: refused with the grant in place.
    let tagged = Host {
        tags: vec!["no-exec".to_owned()],
        ..host("tagged")
    };
    let error = transport
        .exec(&tagged, "true", None)
        .await
        .expect_err("no-exec");
    assert!(
        matches!(error, TransportError::ExecFailed { .. }),
        "{error}"
    );
    assert!(error.to_string().contains("tagged no-exec"), "{error}");
    assert!(!marker("tagged").exists());

    // A missing certificate: refused before the command.
    let error = transport
        .exec(&host("logged-out"), "true", None)
        .await
        .expect_err("no certificate");
    assert!(
        matches!(error, TransportError::AuthFailed { .. }),
        "{error}"
    );
    assert!(!marker("logged-out").exists());

    // The same command for a host that may execute does run. `touch` is no
    // relay, so the connection fails, and the failure carries how it ended.
    let error = transport
        .exec(&host("allowed"), "true", None)
        .await
        .expect_err("touch does not speak SSH");
    assert!(
        matches!(error, TransportError::Unreachable { .. }),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&format!("through ProxyCommand {touch}")),
        "{message}"
    );
    assert!(
        message.contains("The command exited with status 0"),
        "{message}"
    );
    assert!(marker("allowed").exists());
    assert_eq!(transport.connections_opened(), 0);
}

/// A command that never completes a handshake is stopped at the bound, and
/// the failure is remembered as a timeout like any other.
#[tokio::test]
async fn a_proxy_command_that_never_answers_is_stopped_at_the_timeout() {
    let sleep = system_tool("sleep");
    let config = SshConfigFile::parse(&format!("Host mute\n  ProxyCommand {sleep} 600\n"));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![sleep.clone()])
        .with_connect_timeout(Duration::from_millis(150))
        .with_handshake_timeout(Duration::from_millis(150));
    let began = time::Instant::now();
    let error = transport
        .exec(&black_hole(), "true", None)
        .await
        .expect_err("sleep does not speak SSH");
    assert!(
        matches!(error, TransportError::Unreachable { .. }),
        "{error}"
    );
    let message = error.to_string();
    assert!(
        message.contains(&format!(
            "ProxyCommand {sleep} did not complete the SSH handshake within 300 ms"
        )),
        "{message}"
    );
    assert!(message.contains("was stopped"), "{message}");
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "{:?}",
        began.elapsed()
    );
    // Remembered: the second ask is answered without starting it again.
    let again = time::Instant::now();
    assert_eq!(
        transport
            .exec(&black_hole(), "true", None)
            .await
            .expect_err("still unreachable"),
        error
    );
    assert!(
        again.elapsed() < Duration::from_millis(150),
        "{:?}",
        again.elapsed()
    );
}

#[cfg(unix)]
async fn wait_for_direct_flight_waiters(transport: &SshTransport, expected_waiters: usize) {
    let deadline = time::Instant::now() + Duration::from_secs(5);
    loop {
        let waiters = {
            let map = transport.direct_sessions.lock().unwrap();
            map.values()
                .filter_map(|entry| match &*entry.cell.lock().unwrap() {
                    super::super::DirectCellState::Connecting(flight) => {
                        Some(flight.phase.receiver_count())
                    }
                    _ => None,
                })
                .max()
                .unwrap_or(0)
        };
        if waiters >= expected_waiters {
            return;
        }
        assert!(
            time::Instant::now() < deadline,
            "timed out waiting for {expected_waiters} flight waiters (observed {waiters})"
        );
        time::sleep(Duration::from_millis(5)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_fast_failures_share_one_proxy_command_spawn_without_caching() {
    use std::fs;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-singleflight");
    let spawns = scratch.join("spawns.log");
    let release = scratch.join("release");
    let script = scratch.join("proxy.sh");
    fs::write(
        &script,
        format!(
            "echo \"$$\" >> \"{}\"\n\
             i=0\n\
             while [ ! -f \"{}\" ] && [ \"$i\" -lt 250 ]; do sleep 0.02; i=$((i + 1)); done\n\
             echo \"proxy refused\" >&2\n\
             exit 1\n",
            spawns.display(),
            release.display()
        ),
    )
    .unwrap();

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host inner-a\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n\
         Host inner-b\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n\
         Host inner-c\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(5))
            .with_handshake_timeout(Duration::from_secs(5)),
    );

    let names = ["bastion", "inner-a", "inner-b", "inner-c"];
    let mut handles = Vec::new();
    for name in names {
        let t = Arc::clone(&transport);
        handles.push(tokio::spawn(async move {
            t.exec(&host(name), "true", None).await
        }));
    }

    let deadline = time::Instant::now() + Duration::from_secs(5);
    while !spawns.exists() && time::Instant::now() < deadline {
        time::sleep(Duration::from_millis(5)).await;
    }
    assert!(spawns.exists(), "leader should have spawned proxy command");
    wait_for_direct_flight_waiters(&transport, 3).await;
    fs::write(&release, b"go").unwrap();

    for (name, handle) in names.into_iter().zip(handles) {
        let err = handle.await.unwrap().expect_err(name);
        let msg = err.to_string();
        assert!(msg.contains("proxy refused"), "{name}: {msg}");
    }
    let lines: Vec<String> = fs::read_to_string(&spawns)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "concurrent callers must share one spawn: {lines:?}"
    );

    fs::remove_file(&release).unwrap();
    let mut same_host_handles = Vec::new();
    for _ in 0..4 {
        let t = Arc::clone(&transport);
        same_host_handles.push(tokio::spawn(async move {
            t.exec(&host("bastion"), "true", None).await
        }));
    }
    wait_for_direct_flight_waiters(&transport, 3).await;
    fs::write(&release, b"go").unwrap();

    for handle in same_host_handles {
        let err = handle.await.unwrap().expect_err("bastion");
        assert!(err.to_string().contains("proxy refused"), "{err}");
    }
    let after_lines: Vec<String> = fs::read_to_string(&spawns)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        after_lines.len(),
        2,
        "concurrent calls to the same direct host must also coalesce without caching: {after_lines:?}"
    );
    assert!(transport.direct_sessions.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn cancelling_in_flight_leader_wakes_follower_and_recovers() {
    use std::fs;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-cancel-leader");
    let spawns = scratch.join("spawns.log");
    let first_started = scratch.join("first-started");
    let script = scratch.join("proxy.sh");
    fs::write(
        &script,
        format!(
            "echo \"$$\" >> \"{}\"\n\
             if [ ! -f \"{}\" ]; then\n\
               : > \"{}\"\n\
               exec sleep 60\n\
             fi\n\
             echo \"follower-took-over\" >&2\n\
             exit 1\n",
            spawns.display(),
            first_started.display(),
            first_started.display()
        ),
    )
    .unwrap();

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host inner-a\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );

    let leader = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("bastion"), "true", None).await })
    };
    let deadline = time::Instant::now() + Duration::from_secs(5);
    while !first_started.exists() && time::Instant::now() < deadline {
        time::sleep(Duration::from_millis(5)).await;
    }
    assert!(first_started.exists(), "leader did not start proxy command");

    let follower = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("inner-a"), "true", None).await })
    };
    wait_for_direct_flight_waiters(&transport, 1).await;
    leader.abort();
    let _ = leader.await;

    let err = time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("follower must not hang after leader cancellation")
        .unwrap()
        .expect_err("second spawn exits 1");
    assert!(
        err.to_string().contains("follower-took-over"),
        "expected follower takeover, got: {err}"
    );
    let lines: Vec<String> = fs::read_to_string(&spawns)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(transport.direct_sessions.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn closing_transport_during_in_flight_connect_prevents_follower_reconnect() {
    use std::fs;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-close-flight");
    let spawns = scratch.join("spawns.log");
    let first_started = scratch.join("first-started");
    let script = scratch.join("proxy.sh");
    fs::write(
        &script,
        format!(
            "echo \"$$\" >> \"{}\"\n\
             : > \"{}\"\n\
             exec sleep 60\n",
            spawns.display(),
            first_started.display()
        ),
    )
    .unwrap();

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host inner-a\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );

    let leader = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("bastion"), "true", None).await })
    };
    let deadline = time::Instant::now() + Duration::from_secs(5);
    while !first_started.exists() && time::Instant::now() < deadline {
        time::sleep(Duration::from_millis(5)).await;
    }
    assert!(first_started.exists(), "leader did not start proxy command");

    let follower = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("inner-a"), "true", None).await })
    };
    wait_for_direct_flight_waiters(&transport, 1).await;

    transport.close().await;

    let leader_err = time::timeout(Duration::from_secs(5), leader)
        .await
        .expect("leader must exit once transport closes")
        .unwrap()
        .expect_err("closed transport must stop leader");
    assert!(leader_err.to_string().contains("closed"), "{leader_err}");

    let err = time::timeout(Duration::from_secs(5), follower)
        .await
        .expect("follower must exit once transport closes")
        .unwrap()
        .expect_err("closed transport must refuse reconnect");
    assert!(err.to_string().contains("closed"), "{err}");
    let lines: Vec<String> = fs::read_to_string(&spawns)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "follower must not spawn after close: {lines:?}"
    );
    #[cfg(target_os = "linux")]
    {
        let proc_entry = Path::new("/proc").join(&lines[0]);
        assert!(
            !proc_entry.exists(),
            "proxy command {} must already be reaped when close() returns",
            lines[0]
        );
    }
    assert!(transport.direct_sessions.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn singleflight_follower_respects_shorter_connect_timeout() {
    use std::fs;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-shorter-timeout");
    let spawns = scratch.join("spawns.log");
    let first_started = scratch.join("first-started");
    let script = scratch.join("proxy.sh");
    fs::write(
        &script,
        format!(
            "echo \"$$\" >> \"{}\"\n: > \"{}\"\nexec sleep 60\n",
            spawns.display(),
            first_started.display()
        ),
    )
    .unwrap();

    let config = SshConfigFile::parse(&format!(
        "Host slow\n  HostName 127.0.0.1\n  User alice\n  ConnectTimeout 10\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host fast\n  HostName 127.0.0.1\n  User alice\n  ConnectTimeout 1\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script.display(),
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_millis(150)),
    );

    let leader = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("slow"), "true", None).await })
    };
    let deadline = time::Instant::now() + Duration::from_secs(5);
    while !first_started.exists() && time::Instant::now() < deadline {
        time::sleep(Duration::from_millis(5)).await;
    }
    assert!(first_started.exists(), "leader did not start proxy command");

    let began = time::Instant::now();
    let follower_err = time::timeout(
        Duration::from_secs(3),
        transport.exec(&host("fast"), "true", None),
    )
    .await
    .expect("follower must respect its own shorter ConnectTimeout")
    .expect_err("follower must time out while slow leader is still connecting");
    assert_eq!(follower_err.host(), "fast");
    assert!(
        follower_err
            .to_string()
            .contains("1150 ms while waiting for shared connection"),
        "expected phase-scoped shared-flight follower timeout, got: {follower_err}"
    );
    assert!(
        began.elapsed() >= Duration::from_millis(900) && began.elapsed() < Duration::from_secs(3),
        "follower waited {:?}",
        began.elapsed()
    );
    let lines: Vec<String> = fs::read_to_string(&spawns)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "follower must share leader's flight without spawning a second proxy: {lines:?}"
    );

    transport.close().await;
    let _ = time::timeout(Duration::from_secs(5), leader).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn close_kills_in_flight_proxy_command_without_polling_leader() {
    use std::fs;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-close-unpolled");
    let pid_file = scratch.join("pid");
    let pid_tmp = scratch.join("pid.tmp");
    let script = scratch.join("proxy.sh");
    fs::write(
        &script,
        format!(
            "echo \"$$\" > \"{}\" && mv \"{}\" \"{}\"\nexec sleep 60\n",
            pid_tmp.display(),
            pid_tmp.display(),
            pid_file.display()
        ),
    )
    .unwrap();

    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host inner\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );

    let inner = host("inner");
    let mut leader = Box::pin(transport.exec(&inner, "true", None));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let poll_deadline = time::Instant::now() + Duration::from_secs(5);
    while !pid_file.exists() && time::Instant::now() < poll_deadline {
        if let Poll::Ready(res) = leader.as_mut().poll(&mut cx) {
            panic!("leader finished early: {res:?}");
        }
        time::sleep(Duration::from_millis(10)).await;
    }
    let pid = fs::read_to_string(&pid_file)
        .expect("proxy command wrote pid")
        .trim()
        .to_owned();
    assert!(!pid.is_empty());

    let second_waiter = {
        let t = Arc::clone(&transport);
        tokio::spawn(async move { t.exec(&host("inner"), "true", None).await })
    };
    wait_for_direct_flight_waiters(&transport, 1).await;

    time::timeout(Duration::from_secs(3), transport.close())
        .await
        .expect("close must not block on an unpolled ProxyJump request");

    let proc_entry = Path::new("/proc").join(&pid);
    assert!(
        !proc_entry.exists(),
        "proxy command {pid} must already be reaped when close() returns even before leader is polled or dropped"
    );

    let second_err = time::timeout(Duration::from_secs(3), second_waiter)
        .await
        .expect("second ProxyJump waiter must wake on close")
        .unwrap()
        .expect_err("second ProxyJump waiter must fail with closed error");
    assert!(second_err.to_string().contains("closed"), "{second_err}");
    drop(leader);
}

#[cfg(unix)]
#[tokio::test]
async fn idle_close_allows_subsequent_proxy_jump_connect_attempt() {
    let sh = system_tool("sh");
    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" -c \"echo post-close-ok >&2; exit 1\"\n\
         Host inner\n  HostName 127.0.0.1\n  User alice\n  ProxyJump bastion\n"
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::from_secs(5))
        .with_handshake_timeout(Duration::from_secs(5));

    transport.close().await;
    let err = transport
        .exec(&host("inner"), "true", None)
        .await
        .expect_err("proxy command exits 1");
    assert!(
        err.to_string().contains("post-close-ok"),
        "idle close must not fail subsequent ProxyJump as closed: {err}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn max_connect_timeout_does_not_panic_in_direct_session() {
    let sh = system_tool("sh");
    let config = SshConfigFile::parse(&format!(
        "Host immediate-fail\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" -c \"exit 1\"\n"
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::MAX)
        .with_handshake_timeout(Duration::from_secs(5));
    let err = transport
        .exec(&host("immediate-fail"), "true", None)
        .await
        .expect_err("failing ProxyCommand must return error without panicking on Duration::MAX");
    assert_eq!(err.host(), "immediate-fail");
}

#[test]
fn relabel_direct_error_rewrites_host_and_recovery_commands() {
    let original = TransportError::Unreachable {
        host: "alpha".to_owned(),
        message: "no host key on file for shared.internal. Record it with \
                  `spacedeck ping --on alpha --accept-new`, or `ssh alpha` and answer the prompt."
            .to_owned(),
    };
    let relabeled = super::super::relabel_direct_error(original, "alpha", "beta");
    let rendered = relabeled.to_string();
    assert!(
        rendered.contains("`spacedeck ping --on beta --accept-new`"),
        "{rendered}"
    );
    assert!(rendered.contains("`ssh beta`"), "{rendered}");
    assert!(!rendered.contains("alpha"), "{rendered}");
}

#[tokio::test]
async fn direct_handshake_timeout_and_close_promptly_drop_socket() {
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    async fn spawn_stalling_kex_server() -> (u16, oneshot::Receiver<()>, oneshot::Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (kex_entered_tx, kex_entered_rx) = oneshot::channel();
        let (eof_tx, eof_rx) = oneshot::channel();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            sock.write_all(b"SSH-2.0-OpenSSH_9.0\r\n").await.unwrap();
            let mut received = Vec::new();
            let mut buf = [0_u8; 512];
            loop {
                let n = sock.read(&mut buf).await.unwrap();
                assert!(n > 0, "expected client SSH banner and KEXINIT packet");
                received.extend_from_slice(&buf[..n]);
                if let Some(end) = received.windows(2).position(|pair| pair == b"\r\n")
                    && received.len() > end + 2
                {
                    break;
                }
            }
            let _ = kex_entered_tx.send(());
            loop {
                match sock.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        let _ = eof_tx.send(());
                        break;
                    }
                    Ok(_) => {}
                }
            }
        });
        (port, kex_entered_rx, eof_rx)
    }

    let (timeout_port, _entered, timeout_eof) = spawn_stalling_kex_server().await;
    let timeout_config = SshConfigFile::parse(&format!(
        "Host stall\n  HostName 127.0.0.1\n  Port {timeout_port}\n  User alice\n"
    ));
    let timeout_transport = SshTransport::new(timeout_config, "nobody".to_owned())
        .with_connect_timeout(Duration::from_secs(5))
        .with_handshake_timeout(Duration::from_millis(150));
    let err = timeout_transport
        .exec(&host("stall"), "true", None)
        .await
        .expect_err("stalling KEX must time out");
    assert!(err.to_string().contains("handshake"), "{err}");
    time::timeout(Duration::from_secs(2), timeout_eof)
        .await
        .expect("timed-out handshake must close the TCP socket promptly")
        .unwrap();

    let (close_port, close_entered, close_eof) = spawn_stalling_kex_server().await;
    let close_config = SshConfigFile::parse(&format!(
        "Host stall\n  HostName 127.0.0.1\n  Port {close_port}\n  User alice\n"
    ));
    let close_transport = Arc::new(
        SshTransport::new(close_config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );
    let target = host("stall");
    let mut leader = Box::pin(close_transport.exec(&target, "true", None));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut entered = close_entered;
    let deadline = time::Instant::now() + Duration::from_secs(5);
    while time::Instant::now() < deadline {
        if let Poll::Ready(res) = leader.as_mut().poll(&mut cx) {
            panic!("leader finished early: {res:?}");
        }
        if entered.try_recv().is_ok() {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }

    time::timeout(Duration::from_secs(2), close_transport.close())
        .await
        .expect("close must not block on an unpolled direct handshake");
    time::timeout(Duration::from_secs(2), close_eof)
        .await
        .expect("close must abort the russh handshake task and drop its TCP socket promptly")
        .unwrap();
    drop(leader);
}

#[tokio::test]
async fn direct_pre_banner_close_promptly_drops_socket() {
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pre_banner_port = listener.local_addr().unwrap().port();
    let (entered_tx, mut pre_entered) = oneshot::channel();
    let (eof_tx, pre_banner_eof) = oneshot::channel();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0_u8; 512];
        let n = sock.read(&mut buf).await.unwrap();
        assert!(n > 0, "expected client SSH banner");
        let _ = entered_tx.send(());
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    let _ = eof_tx.send(());
                    break;
                }
                Ok(_) => {}
            }
        }
    });
    let pre_banner_config = SshConfigFile::parse(&format!(
        "Host silent\n  HostName 127.0.0.1\n  Port {pre_banner_port}\n  User alice\n"
    ));
    let pre_banner_transport = Arc::new(
        SshTransport::new(pre_banner_config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );
    let silent = host("silent");
    let mut pre_leader = Box::pin(pre_banner_transport.exec(&silent, "true", None));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let pre_deadline = time::Instant::now() + Duration::from_secs(5);
    while time::Instant::now() < pre_deadline {
        if let Poll::Ready(res) = pre_leader.as_mut().poll(&mut cx) {
            panic!("pre-banner leader finished early: {res:?}");
        }
        if pre_entered.try_recv().is_ok() {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
    time::timeout(Duration::from_secs(2), pre_banner_transport.close())
        .await
        .expect("close must not block on an unpolled pre-banner handshake");
    time::timeout(Duration::from_secs(2), pre_banner_eof)
        .await
        .expect("close must drop the TCP socket even before russh receives a server banner")
        .unwrap();
    drop(pre_leader);
}

#[tokio::test]
async fn direct_flight_dial_phase_bounds_follower_to_connect_timeout() {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, Mutex as StdMutex};
    use tokio::sync::watch;

    let transport = SshTransport::new(SshConfigFile::parse(""), "nobody".to_owned())
        .with_connect_timeout(Duration::from_secs(10))
        .with_handshake_timeout(Duration::from_secs(10));
    let (tx, outcome) = watch::channel(None);
    let (phase, _) = watch::channel(super::super::PhaseTimeline::new(
        super::super::DirectFlightPhase::Dialing,
        time::Instant::now(),
    ));
    let flight = Arc::new(super::super::DirectFlight {
        outcome,
        tx,
        phase,
        stop: StdMutex::new(None),
        closed: AtomicBool::new(false),
    });
    let owner = super::super::DirectOwner::Host("fast".to_owned());
    let connect_timeout = Duration::from_millis(120);
    let mut budget =
        super::super::DirectAttemptBudget::new(connect_timeout, Duration::from_secs(10));
    let wait = super::super::DirectFlightWait {
        owner: &owner,
        label: "fast",
        close_epoch: 0,
    };

    let began = time::Instant::now();
    let Err(err) = time::timeout(
        Duration::from_secs(2),
        transport.wait_direct_flight_outcome(&flight, &wait, &mut budget),
    )
    .await
    .expect("dialing follower must time out at connect_timeout, not connect + 2*handshake") else {
        panic!("stalled dial must time out");
    };
    assert!(
        err.error
            .to_string()
            .contains("120 ms while waiting for shared connection"),
        "{}",
        err.error
    );
    assert!(
        began.elapsed() >= Duration::from_millis(80) && began.elapsed() < Duration::from_secs(1),
        "waited {:?}",
        began.elapsed()
    );
}

#[tokio::test]
async fn queued_wire_command_for_does_not_respawn_proxy_command_after_close() {
    use crate::render::WireCommand;
    use std::fs;
    use std::sync::Arc;
    use std::task::{Context, Waker};

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-wire-close");
    let count_file = scratch.join("spawns");
    let script = scratch.join("count-stall-relay.sh");
    fs::write(
        &script,
        format!("echo x >> \"{}\"\nexec sleep 30\n", count_file.display()),
    )
    .unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host box\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );
    let target = host("box");
    let wire = WireCommand::default();

    let key = transport
        .full_session_endpoint(&transport.resolve(&target))
        .unwrap();
    let probe_cell = {
        let mut map = transport.capabilities.lock().await;
        Arc::clone(&map.entry(key).or_default().1)
    };
    let held_probe_lock = CapabilitySlot::begin_probe(
        &probe_cell,
        CapabilityProbeBudget {
            connect: Duration::from_secs(10),
            handshake: Duration::from_secs(10),
            jump_connect: None,
        },
    );
    let mut blocked = transport.wire_command_for(&target, &wire);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        blocked.as_mut().poll(&mut cx).is_pending(),
        "second caller must queue on probe_lock before close"
    );

    transport.close().await;

    let blocked_err = time::timeout(Duration::from_secs(2), blocked)
        .await
        .expect("queued wire_command_for must unblock on close even while probe_lock is held")
        .expect_err("closed transport must fail queued caller");
    assert!(blocked_err.to_string().contains("closed"), "{blocked_err}");
    drop(held_probe_lock);

    let t1 = Arc::clone(&transport);
    let h1 = target.clone();
    let w1 = wire.clone();
    let task1 = tokio::spawn(async move { t1.wire_command_for(&h1, &w1).await });

    let deadline = time::Instant::now() + Duration::from_secs(3);
    while time::Instant::now() < deadline {
        if fs::read_to_string(&count_file)
            .map(|s| !s.is_empty())
            .unwrap_or(false)
        {
            break;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        fs::read_to_string(&count_file).unwrap().lines().count(),
        1,
        "first probe must have spawned the relay"
    );

    let t2 = Arc::clone(&transport);
    let h2 = target.clone();
    let task2 = tokio::spawn(async move { t2.wire_command_for(&h2, &wire).await });
    time::sleep(Duration::from_millis(30)).await;

    transport.close().await;

    let err1 = time::timeout(Duration::from_secs(2), task1)
        .await
        .expect("first wire_command_for must return promptly on close")
        .unwrap()
        .expect_err("closed transport must fail first caller");
    let err2 = time::timeout(Duration::from_secs(2), task2)
        .await
        .expect("queued wire_command_for must return promptly on close")
        .unwrap()
        .expect_err("closed transport must fail queued caller");
    assert!(err1.to_string().contains("closed"), "{err1}");
    assert!(err2.to_string().contains("closed"), "{err2}");
    time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        fs::read_to_string(&count_file).unwrap().lines().count(),
        1,
        "queued wire_command_for must not spawn a new ProxyCommand after close"
    );
}

#[tokio::test]
async fn unpolled_dial_leader_close_drops_accepted_tcp_socket() {
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (accepted_tx, accepted_rx) = oneshot::channel();
    let (eof_tx, eof_rx) = oneshot::channel();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let _ = accepted_tx.send(());
        let mut buf = [0_u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    let _ = eof_tx.send(());
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host dialer\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n"
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_secs(10)),
    );
    let target = host("dialer");
    let mut leader = Box::pin(transport.exec(&target, "true", None));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(
        matches!(leader.as_mut().poll(&mut cx), Poll::Pending),
        "initial poll must stay pending during dial"
    );
    time::timeout(Duration::from_secs(2), accepted_rx)
        .await
        .expect("spawned dial task must connect even without polling leader again")
        .unwrap();

    time::timeout(Duration::from_secs(2), transport.close())
        .await
        .expect("close must not block on an unpolled dial leader");
    time::timeout(Duration::from_secs(2), eof_rx)
        .await
        .expect("close must drop the dialled TCP socket even when leader is never polled again")
        .unwrap();
    drop(leader);
}

#[tokio::test]
async fn waiter_with_longer_connect_timeout_does_not_repeat_handshake_timeout() {
    use crate::ssh::DirectCellState;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, PoisonError};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let (first_accepted_tx, first_accepted_rx) = oneshot::channel();
    let mut first_tx = Some(first_accepted_tx);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepts_server.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = first_tx.take() {
                let _ = tx.send(());
            }
            tokio::spawn(async move {
                let mut buf = [0_u8; 256];
                while matches!(sock.read(&mut buf).await, Ok(1..)) {}
            });
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host short\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n  ConnectTimeout 2\n\
         Host long\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n  ConnectTimeout 5\n"
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(10))
            .with_handshake_timeout(Duration::from_millis(450)),
    );
    let endpoint = transport
        .full_session_endpoint(&transport.resolve(&host("short")))
        .unwrap()
        .target;

    let t1 = Arc::clone(&transport);
    let task_short = tokio::spawn(async move { t1.exec(&host("short"), "true", None).await });
    time::timeout(Duration::from_secs(2), first_accepted_rx)
        .await
        .expect("short must connect to stalling server")
        .unwrap();

    let t2 = Arc::clone(&transport);
    let task_long = tokio::spawn(async move { t2.exec(&host("long"), "true", None).await });

    let joined_deadline = time::Instant::now() + Duration::from_millis(350);
    let mut joined_flight = false;
    while time::Instant::now() < joined_deadline {
        if let Some(prune) = transport.get_direct_cell(&endpoint)
            && let DirectCellState::Connecting(flight) =
                &*prune.cell.lock().unwrap_or_else(PoisonError::into_inner)
            && flight.phase.receiver_count() >= 1
        {
            joined_flight = true;
            break;
        }
        time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        joined_flight,
        "long waiter must join the active flight before short times out"
    );

    let (res_short, res_long) = tokio::join!(task_short, task_long);
    let err_short = res_short.unwrap().expect_err("short must fail handshake");
    let err_long = res_long.unwrap().expect_err("long must fail handshake");
    assert!(err_short.to_string().contains("handshake"), "{err_short}");
    assert!(err_long.to_string().contains("handshake"), "{err_long}");
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "waiter with longer ConnectTimeout must reuse handshake timeout without redialling"
    );
    server.abort();
}

#[tokio::test]
async fn promoted_waiter_respects_original_deadline_after_cancellation() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let (first_tx, first_rx) = oneshot::channel();
    let mut first_tx = Some(first_tx);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepts_server.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = first_tx.take() {
                let _ = tx.send(());
            }
            tokio::spawn(async move {
                let mut buf = [0_u8; 256];
                while matches!(sock.read(&mut buf).await, Ok(1..)) {}
            });
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host stall\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n"
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(5))
            .with_handshake_timeout(Duration::from_millis(300)),
    );

    let t1 = Arc::clone(&transport);
    let leader = tokio::spawn(async move { t1.exec(&host("stall"), "true", None).await });
    time::timeout(Duration::from_secs(2), first_rx)
        .await
        .expect("leader must connect to stalling server")
        .unwrap();

    let waiter_started = time::Instant::now();
    let t2 = Arc::clone(&transport);
    let waiter = tokio::spawn(async move { t2.exec(&host("stall"), "true", None).await });
    time::sleep(Duration::from_millis(180)).await;
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "waiter must join leader's in-flight connection instead of opening a parallel one"
    );
    leader.abort();

    let err = time::timeout(Duration::from_secs(2), waiter)
        .await
        .expect("promoted waiter must finish within its original handshake budget")
        .unwrap()
        .expect_err("promoted waiter must fail against stalling server");
    let elapsed = waiter_started.elapsed();
    assert!(err.to_string().contains("handshake"), "{err}");
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        2,
        "promoted waiter must open a replacement connection after leader cancellation"
    );
    assert!(
        elapsed < Duration::from_millis(420),
        "promoted waiter exceeded its 300ms handshake budget (took {elapsed:?})"
    );
    server.abort();
}

#[tokio::test]
async fn unpolled_waiter_charges_handshake_phase_and_does_not_redial_when_exhausted() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let (first_tx, first_rx) = oneshot::channel();
    let mut first_tx = Some(first_tx);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            accepts_server.fetch_add(1, Ordering::SeqCst);
            if let Some(tx) = first_tx.take() {
                let _ = tx.send(());
            }
            tokio::spawn(async move {
                let mut buf = [0_u8; 256];
                while matches!(sock.read(&mut buf).await, Ok(1..)) {}
            });
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host stall\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n"
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_connect_timeout(Duration::from_secs(5))
            .with_handshake_timeout(Duration::from_millis(220)),
    );

    let t1 = Arc::clone(&transport);
    let leader = tokio::spawn(async move { t1.exec(&host("stall"), "true", None).await });
    time::timeout(Duration::from_secs(2), first_rx)
        .await
        .expect("leader must connect")
        .unwrap();
    let target = host("stall");
    let mut waiter = Box::pin(transport.exec(&target, "true", None));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(waiter.as_mut().poll(&mut cx), Poll::Pending));
    wait_for_direct_flight_waiters(&transport, 1).await;

    time::sleep(Duration::from_millis(90)).await;
    leader.abort();
    let _ = leader.await;
    time::sleep(Duration::from_millis(160)).await;

    let err = time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("exhausted promoted waiter must fail immediately")
        .expect_err("must report timeout");
    assert!(
        err.to_string()
            .contains("while waiting for shared connection"),
        "{err}"
    );
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "waiter whose handshake budget was spent while unpolled must not redial"
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_prevents_in_flight_proxy_command_spawn_after_return() {
    use std::fs;
    use std::sync::{Arc, PoisonError};
    use tokio::sync::Barrier;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-close-spawn-race");
    let mut observed_racing_spawn = false;
    let mut post_markers = Vec::new();

    for iter in 0..40_u64 {
        let started_marker = scratch.join(format!("started-{iter}"));
        let closed_marker = scratch.join(format!("closed-{iter}"));
        let post_close_spawn = scratch.join(format!("post-{iter}"));
        let script = scratch.join(format!("race-relay-{iter}.sh"));
        fs::write(
            &script,
            format!(
                ": > '{}'\ni=0\nwhile [ \"$i\" -lt 25 ]; do\n  if [ -f '{}' ]; then : > '{}'; exit 0; fi\n  sleep 0.02\n  i=$((i + 1))\ndone\nexec sleep 5\n",
                started_marker.display(),
                closed_marker.display(),
                post_close_spawn.display(),
            ),
        )
        .unwrap();
        let config = SshConfigFile::parse(&format!(
            "Host race\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
            script.display()
        ));
        let transport = Arc::new(
            SshTransport::new(config, "nobody".to_owned())
                .with_proxy_commands(vec![sh.clone()])
                .with_connect_timeout(Duration::from_secs(5))
                .with_handshake_timeout(Duration::from_secs(5)),
        );
        let barrier = Arc::new(Barrier::new(2));
        let t1 = Arc::clone(&transport);
        let b1 = Arc::clone(&barrier);
        let req = tokio::spawn(async move {
            b1.wait().await;
            t1.exec_in_epoch(&host("race"), "true", None, None, 1024, 0)
                .await
        });
        barrier.wait().await;
        match iter % 4 {
            0 => {}
            1 => task::yield_now().await,
            2 => time::sleep(Duration::from_micros(100 + (iter * 75) % 900)).await,
            _ => time::sleep(Duration::from_millis(1 + (iter / 2).min(25))).await,
        }
        transport.close().await;
        fs::write(&closed_marker, b"1").unwrap();
        let err = time::timeout(Duration::from_secs(2), req)
            .await
            .expect("request must exit promptly after close()")
            .unwrap()
            .expect_err("closed transport must reject request");
        assert!(err.error.to_string().contains("closed"), "{}", err.error);
        assert!(
            transport
                .pending_cleanup
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty(),
            "close() must reap and prune pending cleanup (iter {iter})"
        );
        post_markers.push((iter, post_close_spawn));
        if started_marker.exists() {
            observed_racing_spawn = true;
            if iter >= 16 {
                break;
            }
        }
    }
    time::sleep(Duration::from_millis(80)).await;
    for (iter, post_close_spawn) in post_markers {
        assert!(
            !post_close_spawn.exists(),
            "ProxyCommand must not start or stay alive after close() returns (iter {iter})"
        );
    }
    assert!(
        observed_racing_spawn,
        "racing iterations must exercise the pre-close spawn path without an artificial wait"
    );
}

#[tokio::test]
async fn proxy_timeout_memo_respects_longer_connect_timeout_and_covers_shorter() {
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-proxy-timeout-budget-memo");
    let count_one = scratch.join("spawns-one");
    let script_one = scratch.join("silent-one.sh");
    fs::write(
        &script_one,
        format!("echo x >> '{}'\nexec sleep 5\n", count_one.display()),
    )
    .unwrap();
    let config_one = SshConfigFile::parse(&format!(
        "Host fast\n  HostName 127.0.0.1\n  User alice\n  ConnectTimeout 1\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host slow\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script_one.display(),
        script_one.display()
    ));
    let transport_one = SshTransport::new(config_one, "nobody".to_owned())
        .with_proxy_commands(vec![sh.clone()])
        .with_connect_timeout(Duration::from_millis(1200))
        .with_handshake_timeout(Duration::from_millis(100));

    let err_fast = transport_one
        .exec(&host("fast"), "true", None)
        .await
        .expect_err("fast ProxyCommand must time out");
    assert_eq!(err_fast.host(), "fast");
    assert_eq!(fs::read_to_string(&count_one).unwrap().lines().count(), 1);

    let err_slow = transport_one
        .exec(&host("slow"), "true", None)
        .await
        .expect_err("slow ProxyCommand must retry because its budget is larger");
    assert_eq!(err_slow.host(), "slow");
    assert_eq!(
        fs::read_to_string(&count_one).unwrap().lines().count(),
        2,
        "longer ConnectTimeout must not reuse shorter ProxyCommand timeout memo"
    );

    let count_two = scratch.join("spawns-two");
    let script_two = scratch.join("silent-two.sh");
    fs::write(
        &script_two,
        format!("echo x >> '{}'\nexec sleep 5\n", count_two.display()),
    )
    .unwrap();
    let config_two = SshConfigFile::parse(&format!(
        "Host fast\n  HostName 127.0.0.1\n  User alice\n  ConnectTimeout 1\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host slow\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script_two.display(),
        script_two.display()
    ));
    let transport_two = SshTransport::new(config_two, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::from_millis(1200))
        .with_handshake_timeout(Duration::from_millis(100));

    let err_slow_first = transport_two
        .exec(&host("slow"), "true", None)
        .await
        .expect_err("slow ProxyCommand must time out");
    assert_eq!(err_slow_first.host(), "slow");
    assert_eq!(fs::read_to_string(&count_two).unwrap().lines().count(), 1);

    let err_fast_reused = transport_two
        .exec(&host("fast"), "true", None)
        .await
        .expect_err("fast ProxyCommand must reuse broader slow timeout memo");
    assert_eq!(err_fast_reused.host(), "fast");
    assert_eq!(
        fs::read_to_string(&count_two).unwrap().lines().count(),
        1,
        "fresh shorter ConnectTimeout must reuse broader ProxyCommand timeout memo without spawning"
    );
}

#[tokio::test]
async fn unpolled_wire_command_for_leader_does_not_block_next_epoch_after_close() {
    use crate::render::WireCommand;
    use std::fs;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-wire-unpolled-close");
    let mode_file = scratch.join("mode");
    let script = scratch.join("probe-relay.sh");
    fs::write(
        &script,
        format!(
            "if [ -f '{}' ]; then exit 7; fi\nexec sleep 5\n",
            mode_file.display()
        ),
    )
    .unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host box\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(5))
            .with_handshake_timeout(Duration::from_secs(5)),
    );
    let target = host("box");
    let wire = WireCommand::default();
    let mut unpolled = Box::pin(transport.wire_command_for(&target, &wire));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(matches!(unpolled.as_mut().poll(&mut cx), Poll::Pending));

    transport.close().await;
    fs::write(&mode_file, b"fail-fast").unwrap();

    let err = time::timeout(
        Duration::from_secs(2),
        transport.wire_command_for(&target, &wire),
    )
    .await
    .expect("new-epoch wire_command_for must not hang on unpolled previous-epoch probe")
    .expect_err("failing ProxyCommand must return error promptly");
    assert!(err.to_string().contains("status 7"), "{err}");
    drop(unpolled);
}

#[tokio::test]
async fn concurrent_proxy_jump_requests_share_single_bastion_proxy_command_on_fast_failure() {
    use std::fs;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-jump-shared-fast-fail");
    let count_file = scratch.join("spawns");
    let script = scratch.join("fail-bastion.sh");
    fs::write(
        &script,
        format!(
            "echo x >> '{}'\nsleep 0.15\necho bastion-denied >&2\nexit 1\n",
            count_file.display()
        ),
    )
    .unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host bastion\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host behind\n  HostName 127.0.0.1\n  Port 1\n  User alice\n  ProxyJump bastion\n",
        script.display()
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(5))
            .with_handshake_timeout(Duration::from_secs(5)),
    );

    let t1 = Arc::clone(&transport);
    let t2 = Arc::clone(&transport);
    let (r1, r2) = tokio::join!(
        tokio::spawn(async move { t1.exec(&host("behind"), "true", None).await }),
        tokio::spawn(async move { t2.exec(&host("behind"), "true", None).await }),
    );
    let e1 = r1.unwrap().expect_err("first request must fail");
    let e2 = r2.unwrap().expect_err("second request must fail");
    assert!(e1.to_string().contains("bastion-denied"), "{e1}");
    assert!(e2.to_string().contains("bastion-denied"), "{e2}");
    assert_eq!(
        fs::read_to_string(&count_file).unwrap().lines().count(),
        1,
        "concurrent requests to the same ProxyJump target must share one bastion ProxyCommand"
    );
}

#[tokio::test]
async fn passing_timed_out_dial_phase_clears_stale_timeout_memo() {
    use crate::ssh::{DirectEndpoint, DirectFlightPhase, DirectTimeout, TimeoutDetail};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let server = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            accepts_server.fetch_add(1, Ordering::SeqCst);
            drop(sock);
        }
    });

    let config = SshConfigFile::parse(&format!(
        "Host fast\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n  ConnectTimeout 1\n\
         Host slow\n  HostName 127.0.0.1\n  Port {port}\n  User alice\n  ConnectTimeout 2\n"
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_connect_timeout(Duration::from_secs(5))
        .with_handshake_timeout(Duration::from_secs(2));
    let endpoint = DirectEndpoint::from_target(&transport.resolve(&host("fast")));
    transport.unreachable_direct.lock().unwrap().insert(
        (endpoint, DirectFlightPhase::Dialing),
        DirectTimeout {
            epoch: 0,
            at: Instant::now(),
            cost: Duration::from_secs(10),
            error: TransportError::Unreachable {
                host: "fast".to_owned(),
                message: "no answer within 1000 ms".to_owned(),
            },
            detail: TimeoutDetail {
                phase: DirectFlightPhase::Dialing,
                budget: Duration::from_secs(1),
                full_budget: true,
            },
        },
    );

    let err_fast_cached = transport
        .exec(&host("fast"), "true", None)
        .await
        .expect_err("fast must hit seeded Dialing timeout memo before slow retries");
    assert!(
        err_fast_cached.to_string().contains("1000 ms"),
        "{err_fast_cached}"
    );
    assert_eq!(accepts.load(Ordering::SeqCst), 0);

    let err_slow = transport
        .exec(&host("slow"), "true", None)
        .await
        .expect_err("closed server must fail handshake");
    assert!(!err_slow.to_string().contains("1000 ms"), "{err_slow}");
    assert_eq!(accepts.load(Ordering::SeqCst), 1);

    let err_fast = transport
        .exec(&host("fast"), "true", None)
        .await
        .expect_err("fast must dial again after dial phase memo was cleared");
    assert!(
        !err_fast.to_string().contains("1000 ms"),
        "stale Dialing memo must be cleared once a retry passes Dialing: {err_fast}"
    );
    assert_eq!(accepts.load(Ordering::SeqCst), 2);
    server.abort();
}

#[tokio::test]
async fn concurrent_wire_command_for_after_close_preserves_cached_capabilities() {
    use crate::capability::Capabilities;
    use crate::render::WireCommand;
    use std::sync::Arc;

    let sh = system_tool("sh");
    let config = SshConfigFile::parse(&format!(
        "Host box\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" -c \"exit 9\"\n"
    ));
    let transport = Arc::new(
        SshTransport::new(config, "nobody".to_owned())
            .with_proxy_commands(vec![sh])
            .with_connect_timeout(Duration::from_secs(2))
            .with_handshake_timeout(Duration::from_secs(2)),
    );
    let target = host("box");
    let key = transport
        .full_session_endpoint(&transport.resolve(&target))
        .unwrap();
    let cell = {
        let mut map = transport.capabilities.lock().await;
        Arc::clone(&map.entry(key).or_default().1)
    };
    let stale_permit = CapabilitySlot::begin_probe(
        &cell,
        CapabilityProbeBudget {
            connect: Duration::from_secs(2),
            handshake: Duration::from_secs(2),
            jump_connect: None,
        },
    );
    cell.value
        .set(Capabilities::parse("base64=-d\n"))
        .ok()
        .unwrap();

    transport.close().await;

    let wire = time::timeout(
        Duration::from_secs(1),
        transport.wire_command_for(&host("box"), &WireCommand::default()),
    )
    .await
    .expect("populated cache read must not block behind a stale probe_lock permit")
    .expect("populated cache must not be replaced by a failing probe");
    assert_eq!(wire.decoder, vec!["base64", "-d"]);
    drop(stale_permit);
}

#[tokio::test]
async fn second_close_waits_for_unfinished_cleanup_after_cancelled_first_close() {
    use std::sync::{Arc, PoisonError};
    use tokio::sync::watch;

    let transport = Arc::new(SshTransport::new(
        SshConfigFile::default(),
        "nobody".to_owned(),
    ));
    let (done_tx, done_rx) = watch::channel(false);
    transport.record_cleanup(0, done_rx);

    let t1 = Arc::clone(&transport);
    let first_close = tokio::spawn(async move {
        t1.close().await;
    });
    time::sleep(Duration::from_millis(30)).await;
    assert!(
        !first_close.is_finished(),
        "first close must wait for cleanup"
    );
    first_close.abort();
    let _ = first_close.await;

    let t2 = Arc::clone(&transport);
    let second_close = tokio::spawn(async move {
        t2.close().await;
    });
    time::sleep(Duration::from_millis(30)).await;
    assert!(
        !second_close.is_finished(),
        "second close must still wait for unfinished cleanup after cancelled first close"
    );

    let _ = done_tx.send(true);
    time::timeout(Duration::from_secs(1), second_close)
        .await
        .expect("second close must finish once cleanup completes")
        .unwrap();
    assert!(
        transport
            .pending_cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
}

#[tokio::test]
async fn aborted_unpolled_direct_dial_still_marks_cleanup_finished() {
    use crate::ssh::HandshakeCancel;
    use std::sync::PoisonError;
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
    let (cancel, _abort_rx) = HandshakeCancel::new();
    let dial = transport
        .spawn_direct_dial(
            Some(addr),
            "127.0.0.1".to_owned(),
            addr.port(),
            "box",
            &cancel,
            0,
        )
        .unwrap();
    cancel.cancel();
    drop(dial);

    let deadline = time::Instant::now() + Duration::from_secs(1);
    loop {
        transport.prune_finished_cleanup();
        if transport
            .pending_cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
        {
            break;
        }
        assert!(
            time::Instant::now() < deadline,
            "aborted direct dial must not leave an unprunable pending_cleanup entry"
        );
        time::sleep(Duration::from_millis(5)).await;
    }
    drop(listener);
}

#[tokio::test]
async fn shared_capability_probe_preserves_bastion_error_host() {
    use crate::render::WireCommand;
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-wire-bastion-error-host");
    let count_file = scratch.join("spawns");
    let script = scratch.join("fail-bastion.sh");
    fs::write(
        &script,
        format!(
            "printf x >> '{}'\nsleep 0.08\necho bastion-denied >&2\nexit 1\n",
            count_file.display()
        ),
    )
    .unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host gw_a\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host gw_b\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host alpha\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_a\n\
         Host beta\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_b\n",
        script.display(),
        script.display(),
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::from_secs(2))
        .with_handshake_timeout(Duration::from_secs(2));
    let alpha = host("alpha");
    let beta = host("beta");
    let wire = WireCommand::default();

    let (r1, r2) = tokio::join!(
        transport.wire_command_for(&alpha, &wire),
        transport.wire_command_for(&beta, &wire),
    );
    let e1 = r1.expect_err("alpha must fail when bastion fails");
    let e2 = r2.expect_err("beta must fail when bastion fails");
    assert_eq!(
        e1.host(),
        "gw_a",
        "leader bastion error must name gw_a: {e1}"
    );
    assert_eq!(
        e2.host(),
        "gw_b",
        "follower bastion error must translate to gw_b rather than target alias beta: {e2}"
    );
    assert!(
        !e2.to_string().contains("gw_a"),
        "follower bastion error must not leak leader bastion alias gw_a: {e2}"
    );
    assert_eq!(
        fs::read_to_string(&count_file).unwrap_or_default().len(),
        1,
        "concurrent aliased probes behind the same bastion must share one bastion spawn"
    );
}

#[test]
fn capability_probe_ready_is_not_overwritten_by_late_failure_or_drop() {
    use super::super::{
        CapabilityCell, CapabilityProbeAction, CapabilityProbeBudget, CapabilityProbeOutcome,
        CapabilitySlot, ErrorHop,
    };
    use crate::capability::Capabilities;

    let cell = CapabilityCell::default();
    let fast = CapabilityProbeBudget {
        connect: Duration::from_secs(1),
        handshake: Duration::from_secs(2),
        jump_connect: None,
    };
    let slow = CapabilityProbeBudget {
        connect: Duration::from_secs(5),
        handshake: Duration::from_secs(2),
        jump_connect: None,
    };
    let mid = CapabilityProbeBudget {
        connect: Duration::from_secs(3),
        handshake: Duration::from_secs(2),
        jump_connect: None,
    };

    let CapabilityProbeAction::Lead(fast_guard) = CapabilitySlot::begin_probe(&cell, fast) else {
        panic!("fast budget must become leader");
    };
    let CapabilityProbeAction::Wait(fast_rx) = CapabilitySlot::begin_probe(&cell, fast) else {
        panic!("second fast caller must wait on fast flight");
    };
    let CapabilityProbeAction::Lead(mid_guard) = CapabilitySlot::begin_probe(&cell, mid) else {
        panic!("mid budget must become leader");
    };
    let CapabilityProbeAction::Wait(mid_rx) = CapabilitySlot::begin_probe(&cell, mid) else {
        panic!("second mid caller must wait on mid flight");
    };
    let CapabilityProbeAction::Lead(slow_guard) = CapabilitySlot::begin_probe(&cell, slow) else {
        panic!("slow budget must become leader");
    };

    let _ = cell
        .value
        .set(Capabilities::parse("uname=Linux x86_64\nbase64=-d\n"));
    slow_guard.finish(CapabilityProbeOutcome::Ready);

    fast_guard.finish(CapabilityProbeOutcome::Failed {
        leader_host: "fast".to_owned(),
        leader_jump_host: None,
        hop: ErrorHop::Target,
        error: TransportError::Unreachable {
            host: "fast".to_owned(),
            message: "timed out".to_owned(),
        },
    });
    drop(mid_guard);

    assert!(matches!(
        &*fast_rx.borrow(),
        Some(CapabilityProbeOutcome::Ready)
    ));
    assert!(matches!(
        &*mid_rx.borrow(),
        Some(CapabilityProbeOutcome::Ready)
    ));
}

#[tokio::test]
async fn capability_probe_bastion_cert_attribution() {
    use super::super::ErrorHop;
    use crate::render::WireCommand;
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-wire-bastion-cert-and-collision");
    let missing_cert = scratch.join("missing-bastion-cert.pub");
    let count_file = scratch.join("spawns");
    let script = scratch.join("fail-bastion.sh");
    fs::write(
        &script,
        format!(
            "printf x >> '{}'\nsleep 0.08\necho bastion-denied >&2\nexit 1\n",
            count_file.display()
        ),
    )
    .unwrap();

    let cert_config = SshConfigFile::parse(&format!(
        "Host gw_a\n  HostName 127.0.0.1\n  User alice\n  CertificateFile \"{}\"\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host gw_b\n  HostName 127.0.0.1\n  User alice\n  CertificateFile \"{}\"\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host alpha\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_a\n\
         Host beta\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_b\n",
        missing_cert.display(),
        script.display(),
        missing_cert.display(),
        script.display(),
    ));
    let cert_transport =
        SshTransport::new(cert_config, "nobody".to_owned()).with_proxy_commands(vec![sh.clone()]);
    let wire = WireCommand::default();
    let alpha = host("alpha");
    let beta = host("beta");
    let e1 = cert_transport
        .wire_command_for(&alpha, &wire)
        .await
        .expect_err("missing bastion cert must fail alpha");
    assert!(matches!(e1, TransportError::AuthFailed { .. }));
    assert_eq!(e1.host(), "gw_a", "bastion cert error must name gw_a: {e1}");
    assert!(
        !count_file.exists(),
        "missing bastion certificate must fail before starting ProxyCommand"
    );

    let shared_cell = super::super::CapabilityCell::default();
    let beta_target = cert_transport.resolve(&beta);
    let shared_budget = super::super::CapabilityProbeBudget {
        connect: Duration::from_secs(2),
        handshake: Duration::from_secs(2),
        jump_connect: Some(Duration::from_secs(2)),
    };
    let super::super::CapabilityProbeAction::Lead(cert_leader) =
        super::super::CapabilitySlot::begin_probe(&shared_cell, shared_budget)
    else {
        panic!("pre-claimed certificate probe must lead");
    };
    let follower_fut =
        cert_transport.probe_capabilities(&beta, &beta_target, &shared_cell, shared_budget, 0);
    let finish_fut = async move {
        time::sleep(Duration::from_millis(15)).await;
        cert_leader.finish(super::super::CapabilityProbeOutcome::Failed {
            leader_host: "alpha".to_owned(),
            leader_jump_host: Some("gw_a".to_owned()),
            hop: ErrorHop::Bastion,
            error: e1,
        });
    };
    let (e2, ()) = tokio::join!(follower_fut, finish_fut);
    let e2 = e2.expect_err("follower waiting on bastion cert failure must fail");
    assert!(matches!(e2, TransportError::AuthFailed { .. }));
    assert_eq!(
        e2.host(),
        "gw_b",
        "follower cert error must name gw_b: {e2}"
    );
    assert!(!e2.to_string().contains("gw_a"), "{e2}");
}

#[tokio::test]
async fn capability_probe_colliding_name_and_colon_relabel() {
    use super::super::{ErrorHop, relabel_capability_error};
    use crate::render::WireCommand;
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-wire-bastion-collision-relabel");
    let script = scratch.join("fail-bastion.sh");
    fs::write(&script, "sleep 0.08\necho bastion-denied >&2\nexit 1\n").unwrap();
    let wire = WireCommand::default();

    let collision_config = SshConfigFile::parse(&format!(
        "Host gw_a\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host gw_b\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host target_a\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_a\n\
         Host target_b\n  HostName 10.0.0.9\n  User alice\n  ProxyJump gw_b\n",
        script.display(),
        script.display(),
    ));
    let collision_transport = SshTransport::new(collision_config, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::from_secs(2))
        .with_handshake_timeout(Duration::from_secs(2));
    let mut colliding_leader = host("gw_a");
    colliding_leader.addr = "target_a".to_owned();
    let mut follower = host("beta");
    follower.addr = "target_b".to_owned();
    let (c1, c2) = tokio::join!(
        collision_transport.wire_command_for(&colliding_leader, &wire),
        collision_transport.wire_command_for(&follower, &wire),
    );
    assert_eq!(c1.unwrap_err().host(), "gw_a");
    let c2_err = c2.unwrap_err();
    assert_eq!(
        c2_err.host(),
        "gw_b",
        "bastion failure when leader inventory name collides with bastion alias must relabel to gw_b, not beta: {c2_err}"
    );

    let handshake_err = TransportError::Unreachable {
        host: "alpha".to_owned(),
        message: "through bastion gw_a: host key mismatch; as bastion gw_a resolves it. Try `spacedeck ping --on alpha --accept-new`".to_owned(),
    };
    let relabelled = relabel_capability_error(
        handshake_err,
        ErrorHop::Target,
        "alpha",
        Some("gw_a"),
        "beta",
        Some("gw_b"),
    );
    assert_eq!(relabelled.host(), "beta");
    let msg = relabelled.to_string();
    assert!(msg.contains("through bastion gw_b:"), "{msg}");
    assert!(msg.contains("as bastion gw_b resolves it."), "{msg}");
    assert!(
        msg.contains("`spacedeck ping --on beta --accept-new`"),
        "{msg}"
    );
    assert!(!msg.contains("gw_a"), "{msg}");
}

#[tokio::test]
async fn dead_bastion_reconnect_refuses_missing_target_cert_before_proxy_spawn() {
    use super::super::DirectAttemptBudget;
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-dead-bastion-target-cert");
    let missing_target_cert = scratch.join("missing-target-cert.pub");
    let count_file = scratch.join("spawns");
    let script = scratch.join("bastion.sh");
    fs::write(
        &script,
        format!("printf x >> '{}'\nexit 1\n", count_file.display()),
    )
    .unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host gw\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n\
         Host alpha\n  HostName 10.0.0.9\n  User alice\n  CertificateFile \"{}\"\n  ProxyJump gw\n",
        script.display(),
        missing_target_cert.display(),
    ));
    let transport = SshTransport::new(config, "nobody".to_owned()).with_proxy_commands(vec![sh]);
    let target = transport.resolve(&host("alpha"));
    let jump = target.proxy_jump.clone().unwrap();
    let budget = DirectAttemptBudget::new(Duration::from_secs(2), Duration::from_secs(2));
    let Err(err) = transport
        .reconnect_dead_bastion(&target, &jump, "alpha", &budget, 0)
        .await
    else {
        panic!("dead-bastion reconnect must refuse unusable target certificate");
    };
    assert!(matches!(err.error, TransportError::AuthFailed { .. }));
    assert_eq!(err.error.host(), "alpha");
    assert!(
        !count_file.exists(),
        "dead-bastion reconnect must not start ProxyCommand when target certificate is unusable"
    );
}

#[tokio::test]
async fn capability_probe_late_leader_failure_returns_canonical_cached_value() {
    use super::super::{
        CapabilityCell, CapabilityProbeAction, CapabilityProbeBudget, CapabilitySlot,
    };
    use crate::capability::Capabilities;
    use std::fs;

    let sh = system_tool("sh");
    let scratch = ScratchDir::new("ssh-cap-late-leader-cache");
    let script = scratch.join("slow-fail.sh");
    fs::write(&script, "sleep 0.08\nexit 1\n").unwrap();
    let config = SshConfigFile::parse(&format!(
        "Host alpha\n  HostName 127.0.0.1\n  User alice\n  ProxyCommand \"{sh}\" \"{}\"\n",
        script.display(),
    ));
    let transport = SshTransport::new(config, "nobody".to_owned())
        .with_proxy_commands(vec![sh])
        .with_connect_timeout(Duration::from_secs(2))
        .with_handshake_timeout(Duration::from_secs(2));
    let alpha = host("alpha");
    let cell = CapabilityCell::default();
    let budget = CapabilityProbeBudget {
        connect: Duration::from_secs(2),
        handshake: Duration::from_secs(2),
        jump_connect: None,
    };
    let CapabilityProbeAction::Lead(guard) = CapabilitySlot::begin_probe(&cell, budget) else {
        panic!("expected probe leader");
    };
    let populate = async {
        time::sleep(Duration::from_millis(20)).await;
        let _ = cell
            .value
            .set(Capabilities::parse("uname=Darwin arm64\nbase64=-D\n"));
    };
    let (res, ()) = tokio::join!(
        transport.run_capability_probe_leader(&alpha, None, &cell, guard, 0),
        populate,
    );
    let wire = res.expect("leader failing after cache population must return cached WireCommand");
    assert_eq!(wire.decoder, vec!["base64", "-D"]);
}

#[test]
fn cleanup_prunes_closed_watch_waiters_still_false() {
    use std::sync::PoisonError;
    use tokio::sync::watch;

    let transport = SshTransport::new(SshConfigFile::parse(""), "nobody".to_owned());
    let (tx, rx) = watch::channel(false);
    transport.record_cleanup(0, rx);
    drop(tx);
    transport.prune_finished_cleanup();
    assert!(
        transport
            .pending_cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty(),
        "closed watch receiver whose sender dropped at false must be pruned"
    );
}

#[test]
fn drop_in_runtime_after_runtime_shutdown_does_not_panic() {
    use super::super::{AbortableStream, HandshakeCancel};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::runtime::Builder;

    struct SpawnsOnDrop(Arc<AtomicBool>);

    impl Drop for SpawnsOnDrop {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
            drop(tokio::spawn(async {}));
        }
    }

    let dropped_direct = Arc::new(AtomicBool::new(false));
    let dropped_cancel = Arc::new(AtomicBool::new(false));
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let (stream1, cancel2, stream2) = rt.block_on(async {
        let (cancel1, abort1) = HandshakeCancel::new();
        let stream1 =
            AbortableStream::new(SpawnsOnDrop(Arc::clone(&dropped_direct)), &cancel1, abort1);
        let (cancel2, abort2) = HandshakeCancel::new();
        let stream2 =
            AbortableStream::new(SpawnsOnDrop(Arc::clone(&dropped_cancel)), &cancel2, abort2);
        (stream1, cancel2, stream2)
    });
    drop(rt);

    drop(stream1);
    cancel2.cancel();
    drop(stream2);
    assert!(dropped_direct.load(Ordering::SeqCst));
    assert!(dropped_cancel.load(Ordering::SeqCst));
}

#[tokio::test]
async fn close_stops_retired_proxy_cleanup_waiter() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::{Notify, watch};

    let transport = SshTransport::new(SshConfigFile::parse(""), "nobody".to_owned());
    let (tx, rx) = watch::channel(false);
    let stop = Arc::new(Notify::new());
    let stop_for_task = Arc::clone(&stop);
    let stopped = Arc::new(AtomicBool::new(false));
    let stopped_for_task = Arc::clone(&stopped);
    transport.record_proxy_cleanup(0, rx, stop);

    let reaper = tokio::spawn(async move {
        stop_for_task.notified().await;
        stopped_for_task.store(true, Ordering::SeqCst);
        let _ = tx.send(true);
    });

    time::timeout(Duration::from_millis(500), transport.close())
        .await
        .expect("close() must notify and reap retired proxy cleanup waiters promptly");
    reaper.await.unwrap();
    assert!(stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn capability_probe_waiter_returns_cached_value_on_failed_outcome() {
    use super::super::{
        CapabilityCell, CapabilityProbeAction, CapabilityProbeBudget, CapabilityProbeOutcome,
        CapabilitySlot, ErrorHop,
    };
    use crate::capability::Capabilities;
    use tokio::task;

    let transport = SshTransport::new(SshConfigFile::parse(""), "nobody".to_owned());
    let alpha = host("alpha");
    let target = transport.resolve(&alpha);
    let cell = CapabilityCell::default();
    let budget = CapabilityProbeBudget {
        connect: Duration::from_secs(2),
        handshake: Duration::from_secs(2),
        jump_connect: None,
    };
    let CapabilityProbeAction::Lead(guard) = CapabilitySlot::begin_probe(&cell, budget) else {
        panic!("expected probe leader");
    };

    let waiter = transport.probe_capabilities(&alpha, &target, &cell, budget, 0);
    let finish_then_populate = async {
        task::yield_now().await;
        guard.finish(CapabilityProbeOutcome::Failed {
            leader_host: "alpha".to_owned(),
            leader_jump_host: None,
            hop: ErrorHop::Target,
            error: TransportError::Unreachable {
                host: "alpha".to_owned(),
                message: "late leader failed".to_owned(),
            },
        });
        let _ = cell
            .value
            .set(Capabilities::parse("uname=Darwin arm64\nbase64=-D\n"));
    };
    let (res, ()) = tokio::join!(waiter, finish_then_populate);
    let wire = res.expect("waiter must return cached WireCommand when cache is populated");
    assert_eq!(wire.decoder, vec!["base64", "-D"]);
}

#[cfg(unix)]
fn process_is_terminated(pid_raw: i32) -> bool {
    use rustix::process::{Pid, test_kill_process};
    let Some(pid) = Pid::from_raw(pid_raw) else {
        return true;
    };
    if test_kill_process(pid).is_err() {
        return true;
    }
    #[cfg(target_os = "linux")]
    {
        use std::fs;
        if let Ok(status) = fs::read_to_string(format!("/proc/{pid_raw}/status")) {
            return status
                .lines()
                .any(|line| line.starts_with("State:") && line.contains("\tZ"));
        }
    }
    false
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_proxy_command_kills_spawned_descendant_process_group() {
    use rustix::process::{Pid, test_kill_process};
    use std::str;

    let sh = system_tool("sh");
    let sleep = system_tool("sleep");
    let script = format!("{sleep} 30 & child=$!; echo $child; wait");
    let (mut stream, supervisor) = proxy_command::spawn(&[sh, "-c".to_owned(), script]).unwrap();

    let mut buf = [0u8; 64];
    let n = time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("shell should print descendant pid")
        .unwrap();
    let child_pid: i32 = str::from_utf8(&buf[..n])
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let pid = Pid::from_raw(child_pid).unwrap();
    assert!(
        test_kill_process(pid).is_ok(),
        "descendant sleep process {child_pid} should be alive before stop"
    );

    drop(stream);
    let _ = supervisor.finish(Duration::ZERO).await;

    let mut gone = false;
    for _ in 0..40 {
        if process_is_terminated(child_pid) {
            gone = true;
            break;
        }
        time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        gone,
        "stopping ProxyCommand supervisor must terminate descendant process {child_pid}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_command_natural_exit_kills_descendant_process_group() {
    use std::str;

    let sh = system_tool("sh");
    let sleep = system_tool("sleep");
    let script = format!("{sleep} 30 </dev/null >/dev/null 2>&1 & echo $!; exit 0");
    let (mut stream, supervisor) = proxy_command::spawn(&[sh, "-c".to_owned(), script]).unwrap();

    let mut buf = [0u8; 64];
    let n = time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("shell should print descendant pid")
        .unwrap();
    let child_pid: i32 = str::from_utf8(&buf[..n])
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    drop(stream);
    let ended = supervisor
        .finish(Duration::from_secs(5))
        .await
        .expect("leader should exit cleanly");
    assert!(ended.status.is_some_and(|s| s.success()));

    let mut gone = false;
    for _ in 0..40 {
        if process_is_terminated(child_pid) {
            gone = true;
            break;
        }
        time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        gone,
        "natural exit of ProxyCommand leader must kill descendant process {child_pid} before reap"
    );
}

#[test]
fn drop_in_runtime_enters_captured_runtime_when_dropped_on_another_runtime() {
    use super::super::drop_in_runtime;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use tokio::runtime;

    struct SpawnOnDrop(Arc<AtomicBool>);
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            let flag = Arc::clone(&self.0);
            tokio::spawn(async move {
                flag.store(true, Ordering::Release);
            });
        }
    }

    let captured = runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let other = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let ran_on_captured = Arc::new(AtomicBool::new(false));
    let handle = captured.handle().clone();
    let flag = Arc::clone(&ran_on_captured);

    other.block_on(async move {
        drop_in_runtime(SpawnOnDrop(flag), &handle);
    });
    drop(other);

    let mut ran = false;
    for _ in 0..40 {
        if ran_on_captured.load(Ordering::Acquire) {
            ran = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        ran,
        "drop_in_runtime must spawn onto the captured runtime even when dropped from another runtime"
    );
    drop(captured);
}
