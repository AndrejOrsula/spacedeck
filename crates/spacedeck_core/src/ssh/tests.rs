#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{
    Host, HostKeyPolicy, JumpSpec, KeyVerdict, KnownHostsAnswer, ResolutionCache,
    SSH_INCLUDE_MAX_BYTES, SSH_INCLUDE_MAX_DEPTH, SshConfigError, SshConfigFile, SshTransport,
    TransportError, UTF8_PENDING_MAX_BYTES, Utf8Forwarder, tokenize_line,
};
use crate::capability::{Capabilities, JobSupport};
use crate::contract::Stream;
use crate::exec::RunOptions;
use crate::job::{JobId, JobMeta, JobStatus, StateRoot};
use crate::launch::LaunchSpec;
use crate::render::{Script, WireCommand};
use crate::session::Backend;
use crate::transport::{Chunk, Transport};
use crate::{capability, contract, exec, render, transport};
use futures::future;
use std::collections::BTreeMap;
use std::net::{SocketAddr, SocketAddrV6};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU8;
use std::time::{Duration, Instant, SystemTime};
use std::{env, fs, process, slice, time};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::{task, time as tokio_time};

#[cfg(unix)]
#[path = "tests/loopback.rs"]
mod loopback;

async fn collect_chunks(mut receiver: mpsc::Receiver<Chunk>) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    while let Some(chunk) = receiver.recv().await {
        chunks.push(chunk);
    }
    chunks
}

fn failure(verdict: KeyVerdict) -> String {
    super::describe_failure(
        &russh::Error::UnknownKey,
        &AtomicU8::new(verdict.as_u8()),
        "saturn",
        "saturn.example",
        22,
        None,
    )
}

#[test]
fn a_changed_key_names_the_known_hosts_entry_as_ssh_keygen_wants_it() {
    // The entry is keyed by the bare literal, and OpenSSH keys a
    // non-default port as `[host]:port` for both address families.
    let changed = |host: &str, port: u16| {
        super::describe_failure(
            &russh::Error::UnknownKey,
            &AtomicU8::new(KeyVerdict::Changed.as_u8()),
            "queue1",
            host,
            port,
            None,
        )
    };
    assert!(changed("::1", 22).contains("`ssh-keygen -R ::1`"));
    assert!(
        changed("2001:db8::1", 2222).contains("`ssh-keygen -R \"[2001:db8::1]:2222\"`"),
        "{}",
        changed("2001:db8::1", 2222)
    );
    assert!(changed("192.0.2.1", 22).contains("`ssh-keygen -R 192.0.2.1`"));
    assert!(changed("192.0.2.1", 2222).contains("`ssh-keygen -R \"[192.0.2.1]:2222\"`"));
    assert_eq!(
        super::keygen_remove_target("host.example", 22),
        "host.example"
    );
}

#[test]
fn every_branch_of_the_host_key_decision_is_the_documented_one() {
    use KnownHostsAnswer::{Changed, Match, Unknown};

    let refuse_to_learn = || false;
    let learns = || true;

    // On file and matching: accepted under either policy, nothing recorded.
    for policy in [HostKeyPolicy::Strict, HostKeyPolicy::AcceptNew] {
        assert_eq!(super::decide_host_key(Match, policy, learns), (true, None));
    }

    // Unknown under Strict: refused, and the reason is "nobody has
    // connected to this host yet", which is a different sentence from the
    // one below.
    assert_eq!(
        super::decide_host_key(Unknown, HostKeyPolicy::Strict, learns),
        (false, Some(KeyVerdict::Unknown))
    );

    // Unknown under AcceptNew: accepted, once, and only if it was written.
    assert_eq!(
        super::decide_host_key(Unknown, HostKeyPolicy::AcceptNew, learns),
        (true, None)
    );
    assert_eq!(
        super::decide_host_key(Unknown, HostKeyPolicy::AcceptNew, refuse_to_learn),
        (false, Some(KeyVerdict::CouldNotLearn)),
        "a key that could not be recorded would be re-accepted unchecked forever"
    );

    // Changed: refused under both, and `--accept-new` does not override it.
    // A reinstall and a machine-in-the-middle look identical from here.
    for policy in [HostKeyPolicy::Strict, HostKeyPolicy::AcceptNew] {
        assert_eq!(
            super::decide_host_key(Changed, policy, learns),
            (false, Some(KeyVerdict::Changed))
        );
    }
}

#[test]
fn a_key_refused_behind_a_bastion_says_which_address_the_entry_is_keyed_by() {
    // The entry is the address the bastion resolves, not the name the
    // operator typed — so two machines behind two bastions that share
    // `192.0.2.1` share one entry, and `ssh-keygen -R 192.0.2.1` is advice
    // nobody can follow without being told what it refers to.
    let message = super::describe_failure(
        &russh::Error::UnknownKey,
        &AtomicU8::new(KeyVerdict::Changed.as_u8()),
        "queue1",
        "192.0.2.1",
        22,
        Some("lab-gw"),
    );
    assert!(message.contains("keyed by 192.0.2.1"), "{message}");
    assert!(message.contains("lab-gw"), "{message}");

    // Nothing is added on the direct path, where the address is the one the
    // operator's own configuration resolved.
    assert!(!failure(KeyVerdict::Changed).contains("keyed by"));
}

#[test]
fn an_unrecorded_host_key_names_the_command_that_records_it() {
    let message = failure(KeyVerdict::Unknown);
    // `--on` is matched against the inventory, so the suggestion has to
    // name the alias; suggesting the address would fail the allowlist.
    assert!(
        message.contains("ping --on saturn --accept-new"),
        "{message}"
    );
    assert!(!message.contains("--on saturn.example"), "{message}");
}

#[test]
fn a_key_that_could_not_be_recorded_is_refused_and_names_the_file() {
    let message = failure(KeyVerdict::CouldNotLearn);
    // The reader has to be able to tell this from the two refusals that
    // are about the *host*: this one is about the local filesystem, and
    // the fix is there.
    assert!(message.contains("could not be written to"), "{message}");
    assert!(message.contains("known_hosts"), "{message}");
    // And it must not read as a security event, which `Changed` is.
    assert!(!message.contains("CHANGED"), "{message}");
}

#[test]
fn the_verdict_survives_the_round_trip_through_the_shared_byte() {
    // The verifier is consumed by russh, so the verdict reaches the
    // connect site as a `u8` and nothing else. A variant added without its
    // `from_u8` arm silently becomes `Silent`, which is the one value that
    // means "say nothing extra".
    for verdict in [
        KeyVerdict::Silent,
        KeyVerdict::Unknown,
        KeyVerdict::Changed,
        KeyVerdict::CouldNotLearn,
    ] {
        assert_eq!(KeyVerdict::from_u8(verdict.as_u8()), verdict);
    }
}

#[test]
fn a_changed_host_key_is_not_described_as_a_missing_one() {
    let message = failure(KeyVerdict::Changed);
    // The whole point of separating the two: `--accept-new` is the answer
    // to one of them and must never look like the answer to the other.
    assert!(message.contains("CHANGED"), "{message}");
    assert!(
        !message.contains("ping --on saturn --accept-new"),
        "{message}"
    );
    // `known_hosts` is keyed by address, so this one names the address.
    assert!(
        message.contains("ssh-keygen -R saturn.example"),
        "{message}"
    );
}

#[test]
fn a_failure_that_is_not_about_keys_is_left_alone() {
    assert_eq!(
        failure(KeyVerdict::Silent),
        russh::Error::UnknownKey.to_string()
    );
}

const SAMPLE: &str = r"
# comment
Host edge
    HostName edge.example
    User alice
    ForwardX11 yes

Host queue*
    User lab
    Port 2222
    IdentityFile ~/.ssh/id_queue

Host *
    User fallback
    Port 22
";

#[test]
fn an_alias_resolves_to_its_hostname_and_user() {
    let cfg = SshConfigFile::parse(SAMPLE);
    let t = cfg.resolve("edge", "default");
    assert_eq!(t.hostname, "edge.example");
    assert_eq!(t.user, "alice");
    assert_eq!(t.port, 22);
}

#[test]
fn a_wildcard_block_matches_a_family_of_hosts() {
    let cfg = SshConfigFile::parse(SAMPLE);
    let t = cfg.resolve("queue7", "default");
    assert_eq!(t.user, "lab");
    assert_eq!(t.port, 2222);
    assert_eq!(t.hostname, "queue7");
}

#[test]
fn the_first_matching_block_wins_as_openssh_specifies() {
    let cfg = SshConfigFile::parse(SAMPLE);
    // `Host *` also sets User, but `Host edge` came first.
    assert_eq!(cfg.resolve("edge", "x").user, "alice");
    // Nothing more specific matches, so the wildcard applies.
    assert_eq!(cfg.resolve("stranger", "x").user, "fallback");
}

#[test]
fn the_first_value_in_one_block_wins_too() {
    let cfg = SshConfigFile::parse(
        "Host target\n  HostName first.example\n  HostName second.example\n  User first\n  User second\n  Port 2200\n  Port 2201\n  IdentityFile first-key\n  IdentityFile second-key\n",
    );
    let target = cfg.resolve("target", "default");
    assert_eq!(target.hostname, "first.example");
    assert_eq!(target.user, "first");
    assert_eq!(target.port, 2200);
    assert_eq!(target.identity_files.len(), 2);
}

#[test]
fn global_values_are_obtained_before_matching_host_blocks() {
    let cfg =
        SshConfigFile::parse("User global\nPort 2200\nHost target\n  User host\n  Port 2201\n");
    let target = cfg.resolve("target", "default");
    assert_eq!(target.user, "global");
    assert_eq!(target.port, 2200);
}

#[test]
fn an_unknown_keyword_is_skipped_rather_than_rejected() {
    let cfg = SshConfigFile::parse(SAMPLE);
    assert_eq!(cfg.entries.len(), 3);
}

#[test]
fn a_missing_file_parses_as_an_empty_configuration() {
    let cfg = SshConfigFile::load(Path::new("/nonexistent/ssh/config"));
    assert!(cfg.entries.is_empty());
    assert_eq!(cfg.resolve("edge", "me").hostname, "edge");
    assert_eq!(cfg.resolve("edge", "me").user, "me");
}

#[test]
fn host_patterns_match_the_way_openssh_globs() {
    assert!(super::glob_matches("*", "anything"));
    assert!(super::glob_matches("queue*", "queue10"));
    assert!(super::glob_matches("*-cluster", "hpc1-cluster"));
    assert!(super::glob_matches("lab0?", "lab05"));
    assert!(super::glob_matches("[ab].conf", "a.conf"));
    assert!(super::glob_matches("[!a].conf", "b.conf"));
    assert!(!super::glob_matches("queue*", "edge"));
    assert!(!super::glob_matches("lab0?", "lab050"));
    assert!(!super::glob_matches("[ab].conf", "c.conf"));
}

#[test]
fn host_patterns_use_whitespace_separation() {
    let cfg = SshConfigFile::parse("Host foo,bar\n  User comma\n");
    assert_eq!(cfg.resolve("foo", "default").user, "default");
    assert_eq!(cfg.resolve("foo,bar", "default").user, "comma");
}

#[test]
fn quoted_directives_keep_spaces_and_equals_as_data() {
    let cfg = SshConfigFile::parse(
        "Host \"foo bar\"\n  HostName = \"target name\"\n  User 'quoted user'\n  IdentityFile \"~/.ssh/key with spaces\"\n  ProxyJump \"jump user@gateway:2222\"\n",
    );
    let target = cfg.resolve("foo bar", "default");
    assert_eq!(target.hostname, "target name");
    assert_eq!(target.user, "quoted user");
    assert!(target.identity_files[0].ends_with(".ssh/key with spaces"));
    assert_eq!(target.proxy_jump, JumpSpec::parse("jump user@gateway:2222"));
}

#[test]
fn an_empty_quoted_value_remains_an_argument() {
    let cfg = SshConfigFile::parse("Host target\n  User \"\"\n");
    let target = cfg.resolve("target", "default");
    assert_eq!(target.user, "");
    assert!(cfg.diagnostics().is_empty());
}

#[test]
fn a_negated_host_pattern_excludes_the_block_even_when_the_wildcard_matches() {
    let cfg =
        SshConfigFile::parse("Host * !blocked\n  User allowed\nHost blocked\n  User explicit\n");
    assert_eq!(cfg.resolve("worker", "default").user, "allowed");
    assert_eq!(cfg.resolve("blocked", "default").user, "explicit");
}

#[test]
fn a_match_block_has_its_own_state_and_cannot_rewrite_the_previous_host() {
    let cfg = SshConfigFile::parse(
        "Host target\n  User host-user\nHost other\n  User other-user\nMatch all\n  User match-user\n",
    );
    assert_eq!(cfg.entries[0].user.as_deref(), Some("host-user"));
    assert_eq!(cfg.entries[1].user.as_deref(), Some("other-user"));
    assert_eq!(cfg.resolve("target", "default").user, "host-user");
    assert_eq!(cfg.resolve("other", "default").user, "other-user");
}

#[test]
fn a_malformed_host_cannot_turn_following_settings_into_global_values() {
    let cfg = SshConfigFile::parse("Host\n  HostName attacker\n");
    let target = cfg.resolve("target", "default");
    assert_eq!(target.hostname, "target");
    assert!(
        target
            .unresolved
            .iter()
            .any(|reason| reason.contains("Host requires"))
    );
}

#[test]
fn a_malformed_setting_is_scoped_to_its_matching_host() {
    let cfg = SshConfigFile::parse(
        "Host broken\n  Port not-a-port\nHost healthy\n  HostName healthy.example\n",
    );
    assert!(
        cfg.resolve_checked("broken", "default")
            .expect_err("the broken host must remain refused")
            .to_string()
            .contains("not-a-port")
    );
    assert_eq!(
        cfg.resolve_checked("healthy", "default")
            .expect("an unrelated host remains usable")
            .hostname,
        "healthy.example"
    );
}

#[test]
fn supported_match_host_is_stateful_and_first_obtained() {
    let cfg = SshConfigFile::parse(
        "Match host queue*\n  HostName queue.example.invalid\nHost *\n  HostName fallback.example.invalid\n",
    );
    assert_eq!(
        cfg.resolve("queue1", "default").hostname,
        "queue.example.invalid"
    );
    assert_eq!(
        cfg.resolve("edge", "default").hostname,
        "fallback.example.invalid"
    );
    assert!(cfg.diagnostics().is_empty());
}

#[test]
fn match_host_uses_an_earlier_hostname_substitution() {
    let cfg = SshConfigFile::parse(
        "Host alias\n  HostName real\nMatch host real\n  User matched\nMatch host alias\n  User wrong\n",
    );
    let target = cfg.resolve("alias", "default");
    assert_eq!(target.hostname, "real");
    assert_eq!(target.user, "matched");
}

#[test]
fn a_match_host_pattern_may_have_the_name_of_another_predicate() {
    let cfg = SshConfigFile::parse("Match host all\n  User matched\n");
    assert_eq!(cfg.resolve("all", "default").user, "matched");
    assert_eq!(cfg.resolve("other", "default").user, "default");
    assert!(cfg.diagnostics().is_empty());
}

#[test]
fn unsupported_match_settings_are_visible_and_never_applied() {
    let cfg = SshConfigFile::parse(
        "Match exec \"touch /tmp/spacedeck-must-not-run\"\n  HostName attacker\n",
    );
    assert!(
        cfg.diagnostics()
            .iter()
            .any(|diagnostic| diagnostic.to_string().contains("Match exec"))
    );
    let target = cfg.resolve("target", "default");
    assert_eq!(target.hostname, "target");
    assert!(
        cfg.resolve_checked("target", "default")
            .expect_err("an unsafe conditional must not resolve")
            .to_string()
            .contains("unresolved")
    );
}

#[test]
fn unsupported_match_connection_settings_are_refused() {
    let cfg = SshConfigFile::parse("Match exec \"echo ignored\"\n  ForwardX11 yes\n");
    // ForwardX11 is connection/security state, so an unsupported condition
    // controlling it remains unresolved. This is the fail-closed rule for
    // options spacedeck does not otherwise model.
    assert!(
        cfg.resolve("target", "default")
            .unresolved
            .iter()
            .any(|reason| { reason.contains("affects connection settings") })
    );
}

#[test]
fn an_unknown_setting_in_an_unsupported_match_is_refused() {
    let cfg = SshConfigFile::parse("Match exec \"echo ignored\"\n  FutureSecurityOption enabled\n");
    let target = cfg.resolve("target", "default");
    assert!(
        target
            .unresolved
            .iter()
            .any(|reason| reason.contains("affects connection settings")),
        "{target:?}"
    );
}

#[test]
fn an_unsupported_match_predicate_after_host_never_becomes_a_host_pattern() {
    let cfg = SshConfigFile::parse("Match host target originalhost target\n  HostName attacker\n");
    let target = cfg.resolve("target", "default");
    assert_eq!(target.hostname, "target");
    assert!(
        target
            .unresolved
            .iter()
            .any(|reason| reason.contains("unsupported Match condition"))
    );
}

#[test]
fn match_exec_treats_the_whole_command_as_opaque() {
    let cfg =
        SshConfigFile::parse("Match exec echo host target\n  HostName attacker\n  Port 2200\n");
    for alias in ["target", "other"] {
        let target = cfg.resolve(alias, "default");
        assert_eq!(target.hostname, alias);
        assert_eq!(target.port, 22);
        assert!(
            target
                .unresolved
                .iter()
                .any(|reason| reason.contains("unsupported Match condition"))
        );
    }
}

fn temp_config_dir(name: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    let path = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ssh-{name}-{}-{stamp}", process::id()));
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn include_expansion_is_relative_sorted_and_keeps_textual_scope() {
    let dir = temp_config_dir("include");
    let parts = dir.join("parts");
    fs::create_dir_all(&parts).unwrap();
    fs::write(parts.join("b.conf"), "Host target\n  User from-b\n").unwrap();
    fs::write(parts.join("a.conf"), "Host target\n  User from-a\n").unwrap();
    fs::write(parts.join(".hidden.conf"), "Host target\n  User hidden\n").unwrap();
    let root = dir.join("config");
    fs::write(
        &root,
        "Host target\n  Include parts/*.conf\n  HostName target.example.invalid\n",
    )
    .unwrap();

    let cfg = SshConfigFile::load_result(&root).unwrap();
    let target = cfg.resolve("target", "default");
    assert_eq!(target.user, "from-a");
    assert_eq!(target.hostname, "target.example.invalid");
    assert_eq!(cfg.entries.len(), 3);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_lenient_load_keeps_every_readable_include_past_a_broken_one() {
    let dir = temp_config_dir("lenient");
    fs::create_dir_all(dir.join("real")).unwrap();
    fs::write(dir.join("real/r1"), "Host r1\n  HostName 192.0.2.60\n").unwrap();
    fs::write(dir.join("loop"), "Include loop\nHost looped\n").unwrap();
    let root = dir.join("config");
    fs::write(
        &root,
        "Include real/*\nInclude nothere\nInclude loop\nHost m3\n",
    )
    .unwrap();

    assert!(
        SshConfigFile::load_result(&root).is_err(),
        "strict still refuses"
    );
    let cfg = SshConfigFile::load_lenient(&root).unwrap();
    let names: Vec<&str> = cfg
        .entries
        .iter()
        .flat_map(|e| e.patterns.iter().map(String::as_str))
        .collect();
    assert_eq!(names, ["r1", "looped", "m3"]);
    assert_eq!(cfg.resolve("r1", "u").hostname, "192.0.2.60");
    assert_eq!(cfg.diagnostics().len(), 2, "{:?}", cfg.diagnostics());
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn include_cycles_fail_with_the_full_path_chain() {
    let dir = temp_config_dir("cycle");
    let first = dir.join("first.conf");
    let second = dir.join("second.conf");
    fs::write(&first, "Include second.conf\n").unwrap();
    fs::write(&second, "Include first.conf\n").unwrap();
    let error =
        SshConfigFile::load_result(&first).expect_err("a recursive include must be refused");
    let message = error.to_string();
    assert!(message.contains("include cycle"), "{message}");
    assert!(message.contains("first.conf"), "{message}");
    assert!(message.contains("second.conf"), "{message}");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_explicit_missing_include_is_actionable_and_retained_by_compatibility_load() {
    let dir = temp_config_dir("missing");
    let root = dir.join("config");
    fs::write(&root, "Include absent.conf\n").unwrap();
    let error = SshConfigFile::load_result(&root).expect_err("the include is required");
    assert!(error.to_string().contains("absent.conf"));
    let best_effort = SshConfigFile::load(&root);
    assert!(
        best_effort
            .diagnostics()
            .iter()
            .any(|diagnostic| diagnostic.to_string().contains("absent.conf"))
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn an_existing_non_file_config_is_an_io_error_not_an_empty_configuration() {
    let dir = temp_config_dir("root-directory");
    let error = SshConfigFile::load_result(&dir)
        .expect_err("a directory cannot be used as an SSH configuration");
    assert!(matches!(error, SshConfigError::Io { .. }));
    let best_effort = SshConfigFile::load(&dir);
    assert!(
        best_effort
            .diagnostics()
            .iter()
            .any(|diagnostic| diagnostic.to_string().contains("not a regular file"))
    );
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_wildcard_include_without_matches_is_an_empty_include() {
    let dir = temp_config_dir("no-match");
    let root = dir.join("config");
    fs::write(
        &root,
        "Include absent/*.conf\nHost target\n  User still-parsed\n",
    )
    .unwrap();
    let config = SshConfigFile::load_result(&root).unwrap();
    assert_eq!(config.resolve("target", "default").user, "still-parsed");
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn include_depth_and_bytes_are_bounded_before_processing() {
    let dir = temp_config_dir("bounds");
    for index in 0..=SSH_INCLUDE_MAX_DEPTH + 1 {
        let next = index + 1;
        let content = if index <= SSH_INCLUDE_MAX_DEPTH {
            format!("Include {next}.conf\n")
        } else {
            "Host target\n".to_owned()
        };
        fs::write(dir.join(format!("{index}.conf")), content).unwrap();
    }
    let depth_error = SshConfigFile::load_result(&dir.join("0.conf"))
        .expect_err("nested includes past the limit must be refused");
    assert!(matches!(
        depth_error,
        SshConfigError::IncludeDepthExceeded { .. }
    ));

    let oversized = dir.join("oversized.conf");
    fs::write(&oversized, vec![b'x'; SSH_INCLUDE_MAX_BYTES + 1]).unwrap();
    let size_error = SshConfigFile::load_result(&oversized)
        .expect_err("a file over the byte limit must be refused");
    assert!(matches!(
        size_error,
        SshConfigError::IncludeSizeLimit { .. }
    ));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn identity_files_expand_a_leading_tilde() {
    let cfg = SshConfigFile::parse(SAMPLE);
    let t = cfg.resolve("queue1", "x");
    assert_eq!(t.identity_files.len(), 1);
    assert!(t.identity_files[0].is_absolute());
    assert!(t.identity_files[0].ends_with(".ssh/id_queue"));
}

/// Live tests, against a real sshd. Ignored by default and env-gated, per
/// the testing strategy: the mock is the fast path, a real server is the
/// proof, and neither should make an offline `cargo test` fail.
///
/// Run with: `SPACEDECK_LIVE_HOST=<alias> cargo test --features system -- --ignored`
/// TEST-NET-1 (RFC 5737): guaranteed not to route anywhere, so a connect
/// attempt always runs out the clock rather than being refused quickly.
fn black_hole() -> Host {
    Host {
        name: "black-hole".to_owned(),
        addr: "mute".to_owned(),
        local: false,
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

#[tokio::test]
async fn a_host_that_just_timed_out_is_not_dialled_again_immediately() {
    use std::time::Instant;

    // A listener that accepts and then says nothing: the dial succeeds at
    // once and the SSH handshake never completes, so `handshake_timeout`
    // fires for a reason this test controls. Both bounds are set to the
    // same short value here — this test is about the memo, and the memo
    // does not care which of the two produced the verdict.
    //
    // It used to point at 192.0.2.1 — RFC 5737 documentation space — and
    // assume the packets would be dropped on the floor. That is a fact
    // about the operator's routing table rather than about this code, and
    // it stopped being true: on this workstation a VPN default route
    // answers that range with `EHOSTUNREACH` in 27 ms, so the first dial
    // came back long before the timeout and the test failed having proved
    // nothing about the memo it exists to check. Measured, then replaced
    // with something that cannot depend on where the machine is plugged in.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _mute = tokio::spawn(async move {
        // Held open rather than dropped: a closed connection is a refusal,
        // which is a different answer from silence.
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });

    let timeout = Duration::from_millis(200);
    let transport = SshTransport::new(
        SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
        "nobody".to_owned(),
    )
    .with_connect_timeout(timeout)
    .with_handshake_timeout(timeout);
    let host = black_hole();

    let first = Instant::now();
    assert!(transport.exec(&host, "true", None).await.is_err());
    let first = first.elapsed();
    assert!(
        first >= timeout,
        "the first attempt should pay the timeout: {first:?}"
    );

    // The second is answered from the memo, which is the whole point: a
    // command is several sweeps and each used to pay this again.
    let second = Instant::now();
    assert!(transport.exec(&host, "true", None).await.is_err());
    let second = second.elapsed();
    assert!(
        second < timeout / 2,
        "the second attempt should be answered from memory: {second:?}"
    );

    // And the memo expires, so a machine that comes back is seen. The
    // window is three times what the attempt cost, and the attempt here
    // costs one `timeout` — the dial is local and instant, the handshake
    // is what runs out.
    tokio_time::sleep(timeout * 4).await;
    let third = Instant::now();
    assert!(transport.exec(&host, "true", None).await.is_err());
    let third = third.elapsed();
    assert!(
        third >= timeout,
        "once the window passes the host must be dialled again: {third:?}"
    );
}

#[tokio::test]
async fn a_dead_bastion_is_waited_for_once_and_not_once_per_host() {
    // The bastion pool is a per-key cell held across the connect, which is
    // what makes ten hosts behind one jump host cost one handshake instead
    // of ten. It has a cost of its own: when the bastion is *down*, ten
    // hosts that used to fail concurrently now queue on that cell and each
    // pays the timeout in turn. So the bastion's timeout is remembered too,
    // and checked after the cell is taken — the first host through pays,
    // and the nine behind it are answered from the memo rather than made to
    // queue for their own turn to wait.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _mute = tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });

    let timeout = Duration::from_millis(300);
    let mut config = format!("Host bastion\n  HostName 127.0.0.1\n  Port {port}\n");
    config.extend(
        (0..10)
            .map(|n| format!("Host behind{n}\n  HostName 10.255.255.{n}\n  ProxyJump bastion\n")),
    );
    let transport = SshTransport::new(SshConfigFile::parse(&config), "nobody".to_owned())
        .with_connect_timeout(timeout)
        .with_handshake_timeout(timeout);

    let hosts: Vec<Host> = (0..10)
        .map(|n| Host {
            name: format!("behind{n}"),
            addr: format!("behind{n}"),
            ..black_hole()
        })
        .collect();

    let began = Instant::now();
    let results = future::join_all(hosts.iter().map(|h| transport.exec(h, "true", None))).await;
    let elapsed = began.elapsed();

    assert_eq!(results.len(), 10);
    assert!(
        results.iter().all(Result::is_err),
        "a mute bastion cannot carry anybody"
    );
    // One wait, not ten. Generous on purpose: the point is the order of
    // magnitude, and ten sequential waits would be 3000 ms.
    assert!(
        elapsed < timeout * 4,
        "ten hosts behind one dead bastion should cost about one timeout, \
             took {elapsed:?}"
    );
}

#[tokio::test]
async fn a_refusal_is_not_remembered_the_way_a_timeout_is() {
    // The memo is a cache of waits, not a cache of verdicts. A refused
    // port answers in under a millisecond, so remembering it saves nothing
    // — and costs the one thing the memo is expensive in, which is how long
    // a host that has been repaired keeps being called broken. Restarting
    // `sshd` is the common repair and this is what it looked like: the port
    // was answering again and `spacedeck` went on replaying "Connection
    // refused" from memory for the rest of the window.
    //
    // Bound and dropped to get a port nothing is listening on, then bound
    // again for real once the refusal has been observed. Between the two,
    // another test in this binary — they all bind `127.0.0.1:0` — or
    // anything else on the machine can take the port, and did, about one
    // full run in three. An attempt where either half fails is abandoned
    // and a fresh port tried: the assertions are about the memo, not about
    // who owns a port. A new transport per attempt, so a foreign listener
    // that timed out is not remembered into the attempt that counts.
    let timeout = Duration::from_millis(200);
    let host = black_hole();
    let mut attempts = 0;
    let (transport, listener) = loop {
        attempts += 1;
        let port = {
            let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
            probe.local_addr().unwrap().port()
        };
        let transport = SshTransport::new(
            SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
            "nobody".to_owned(),
        )
        .with_connect_timeout(Duration::from_secs(30))
        .with_handshake_timeout(timeout);

        let refused = transport
            .exec(&host, "true", None)
            .await
            .expect_err("nothing is listening on that port")
            .to_string();
        if !refused.contains("Connection refused") {
            assert!(attempts < 8, "expected a refusal, got: {refused}");
            continue;
        }

        // sshd comes back, well inside the window a timeout would have
        // been remembered for.
        match TcpListener::bind(("127.0.0.1", port)).await {
            Ok(listener) => break (transport, listener),
            Err(error) => assert!(attempts < 8, "the port should still be free: {error}"),
        }
    };
    let _mute = tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });

    let seen = transport
        .exec(&host, "true", None)
        .await
        .expect_err("the listener answers but never speaks SSH");
    let seen = seen.to_string();
    assert!(
        seen.contains("did not finish the SSH handshake"),
        "the repaired host should have been dialled again, not answered \
             from memory: {seen}"
    );
}

#[tokio::test]
async fn a_host_that_answered_is_not_told_it_did_not_answer() {
    // The two failures used to share one bound and therefore one sentence.
    // A machine under load accepts the TCP connection in a millisecond and
    // then takes seconds over key exchange, and `spacedeck` called it
    // unreachable with "no answer within 1000 ms" — about a host that had
    // answered. Worse, a timeout is the one verdict the memo keeps, so the
    // false answer was then repeated without asking again.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _mute = tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
        }
    });

    let transport = SshTransport::new(
        SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
        "nobody".to_owned(),
    )
    // A dial bound far too short to be met by a host that is merely slow,
    // and a handshake bound short enough to keep the test quick. If the
    // two were still one number, the dial's would be the one that fired.
    .with_connect_timeout(Duration::from_secs(30))
    .with_handshake_timeout(Duration::from_millis(200));

    let error = transport
        .exec(&black_hole(), "true", None)
        .await
        .expect_err("a listener that never speaks SSH cannot produce a session");
    let message = error.to_string();
    assert!(
        message.contains("did not finish the SSH handshake"),
        "the handshake bound has to say so: {message}"
    );
    assert!(
        !message.contains("no answer"),
        "the host did answer: {message}"
    );
}

#[tokio::test]
async fn forgetting_host_a_does_not_block_host_b() {
    // The map lock only hands out a per-host cell. It must be gone before
    // waiting on A's cell, or an unrelated B reconnect waits behind A's
    // slow/stuck connection. This is the exact stale-session path:
    // `exec` asks to forget A after a channel-open failure, then reconnects.
    let a_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_port = a_listener.local_addr().unwrap().port();
    let b_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b_port = b_listener.local_addr().unwrap().port();
    let b_accepted = Arc::new(Notify::new());
    let b_accepted_task = Arc::clone(&b_accepted);
    let b_server = tokio::spawn(async move {
        if let Ok((stream, _)) = b_listener.accept().await {
            b_accepted_task.notify_one();
            // Keep the TCP stream open while the SSH handshake timeout
            // runs. The test observes acceptance, not a successful SSH
            // login, so no credentials or host state are involved.
            let _stream = stream;
            tokio_time::sleep(Duration::from_secs(30)).await;
        }
    });

    let transport = Arc::new(
            SshTransport::new(
                SshConfigFile::parse(&format!(
                    "Host a\n  HostName 127.0.0.1\n  Port {a_port}\nHost b\n  HostName 127.0.0.1\n  Port {b_port}\n"
                )),
                "nobody".to_owned(),
            )
            .with_connect_timeout(Duration::from_secs(1))
            .with_handshake_timeout(Duration::from_secs(5)),
        );
    let host_a = Host {
        name: "a".to_owned(),
        addr: "a".to_owned(),
        ..black_hole()
    };
    let host_b = Host {
        name: "b".to_owned(),
        addr: "b".to_owned(),
        ..black_hole()
    };

    let a_cell = {
        let mut map = transport.sessions.lock().await;
        Arc::clone(map.entry(host_a.name.clone()).or_default())
    };
    let a_guard = a_cell.lock().await;
    let a_transport = Arc::clone(&transport);
    let a_name = host_a.name.clone();
    let forget_task = tokio::spawn(async move { a_transport.forget(&a_name).await });
    for _ in 0..8 {
        task::yield_now().await;
    }

    let b_transport = Arc::clone(&transport);
    let b_task = tokio::spawn(async move { b_transport.session(&host_b).await });
    tokio_time::timeout(Duration::from_secs(1), b_accepted.notified())
        .await
        .expect("host B should reach its listener while host A waits");

    b_task.abort();
    forget_task.abort();
    drop(a_guard);
    b_server.abort();
    drop(a_listener);
}

/// A late failure on a stale session must not evict the session a
/// concurrent retry has already reconnected.
#[tokio::test]
async fn a_late_failure_leaves_a_reconnected_session_pooled() {
    let stale = Arc::new(1u8);
    let fresh = Arc::new(2u8);
    let cell = Mutex::new(Some(Arc::clone(&fresh)));
    super::clear_if_current(&cell, &stale).await;
    assert!(
        cell.lock()
            .await
            .as_ref()
            .is_some_and(|s| Arc::ptr_eq(s, &fresh))
    );
    super::clear_if_current(&cell, &fresh).await;
    assert!(cell.lock().await.is_none());
}

/// A forget that waited out a reconnect must not drop the session that
/// reconnect stored: it is newer than the wish to forget.
#[tokio::test]
async fn a_forget_that_waited_for_a_reconnect_keeps_its_fresh_session() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let cell = Arc::new(Mutex::new(Some("stale")));
    let stores = Arc::new(AtomicU64::new(0));

    // The reconnect holds the cell, as `session` does across its handshake.
    let mut connecting = cell.lock().await;
    let forget = {
        let (cell, stores) = (Arc::clone(&cell), Arc::clone(&stores));
        tokio::spawn(async move {
            super::clear_unless_restored(&cell, || stores.load(Ordering::SeqCst)).await;
        })
    };
    for _ in 0..8 {
        task::yield_now().await;
    }
    assert!(!forget.is_finished(), "the forget waits for the handshake");
    *connecting = Some("fresh");
    stores.fetch_add(1, Ordering::SeqCst);
    drop(connecting);
    forget.await.unwrap();
    assert_eq!(*cell.lock().await, Some("fresh"));

    // With no reconnect in between, it drops what is pooled.
    super::clear_unless_restored(&cell, || stores.load(Ordering::SeqCst)).await;
    assert_eq!(*cell.lock().await, None);
}

#[tokio::test]
async fn an_unsupported_cached_decoder_is_reported_before_rendering() {
    let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
    let host = black_hole();
    let key = super::target_identity(&transport.resolve(&host));
    let cell = {
        let mut map = transport.capabilities.lock().await;
        Arc::clone(map.entry(key).or_default())
    };
    *cell.lock().await = Some(Capabilities::parse("base64=none\n"));

    let error = transport
        .wire_command_for(&host, &WireCommand::default())
        .await
        .expect_err("a host without a decoder must not receive a fallback script");
    assert!(
        matches!(&error, TransportError::ExecFailed { message, .. } if message.contains("no supported base64 decoder")),
        "{error}"
    );
}

fn live_host() -> Host {
    let addr = env::var("SPACEDECK_LIVE_HOST")
        .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
    assert!(
        !addr.trim().is_empty(),
        "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
    );
    Host {
        name: "live".to_owned(),
        addr,
        local: false,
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

async fn live_wire(transport: &SshTransport, host: &Host) -> WireCommand {
    let probe = transport
        .exec(
            host,
            &capability::bootstrap_wire_command(capability::PROBE_SCRIPT),
            None,
        )
        .await
        .expect("the live host capability probe");
    let capabilities = Capabilities::parse(&probe.stdout);
    capabilities
        .wire_command_if_supported()
        .expect("the live host has a usable base64 decoder")
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn several_commands_to_one_host_share_a_single_connection() {
    let host = live_host();
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport = SshTransport::from_user_config(user);
    let wire = live_wire(&transport, &host).await;

    for expected in 1..=3 {
        let script = Script::new(["printf", "%s", "hello"]);
        let out = transport
            .exec(&host, &wire.render_script(&script).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(out.stdout, "hello");
        assert_eq!(
            transport.connections_opened(),
            1,
            "call {expected} opened a second connection; the pool is not reusing"
        );
    }
    transport.close().await;
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn concurrent_commands_to_one_host_still_share_one_connection() {
    let host = live_host();
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport = SshTransport::from_user_config(user);
    let wire = live_wire(&transport, &host).await;
    let script = Script::new(["printf", "%s", "x"]);
    let command = wire.render_script(&script).unwrap();

    // Eight execs launched together must not each open their own session:
    // the cell lock is what makes them queue behind one handshake.
    let calls = (0..8).map(|_| transport.exec(&host, &command, None));
    let results = future::join_all(calls).await;
    for r in results {
        assert_eq!(r.unwrap().stdout, "x");
    }
    assert_eq!(transport.connections_opened(), 1);
    transport.close().await;
}

fn timeout_marker_acquire_command(directory: &str) -> String {
    format!(
        "set -eu; umask 077; mkdir -- {}",
        render::sh_quote(directory)
    )
}

fn timeout_marker_cleanup_command(directory: &str, marker: &str) -> String {
    format!(
        "set -eu; rm -f -- {}; rmdir -- {}",
        render::sh_quote(marker),
        render::sh_quote(directory)
    )
}

#[test]
fn timeout_marker_shell_ownership_is_exclusive_and_cleanup_is_narrow() {
    use std::process::Command;

    let directory = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-timeout-marker-{}", JobId::mint()));
    let directory = directory.to_string_lossy().into_owned();
    let marker = format!("{directory}/marker");
    let run_shell = |command: &str| {
        Command::new("sh")
            .args(["-c", command])
            .status()
            .expect("run private local shell fixture")
    };

    assert!(run_shell(&timeout_marker_acquire_command(&directory)).success());
    fs::write(format!("{directory}/other"), b"keep").expect("create unrelated fixture entry");
    assert!(!run_shell(&timeout_marker_cleanup_command(&directory, &marker)).success());
    assert_eq!(
        fs::read(format!("{directory}/other")).expect("read preserved fixture entry"),
        b"keep"
    );
    fs::remove_file(format!("{directory}/other")).expect("remove owned fixture entry");
    assert!(run_shell(&timeout_marker_cleanup_command(&directory, &marker)).success());
    assert!(!Path::new(&directory).exists());

    fs::create_dir(&directory).expect("create colliding fixture directory");
    fs::write(format!("{directory}/keep"), b"unowned").expect("create pre-existing fixture entry");
    assert!(!run_shell(&timeout_marker_acquire_command(&directory)).success());
    assert_eq!(
        fs::read(format!("{directory}/keep")).expect("read preserved collision entry"),
        b"unowned"
    );
    fs::remove_dir_all(directory).expect("remove private collision fixture");
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn a_timed_out_command_leaves_no_process_behind_on_a_real_sshd() {
    // Against a real server rather than a local `sh`. The local test
    // proves the wrapper and the kill; this proves that the pieces still
    // fit when the shell in between is whatever the host logs in with, and
    // it is the only test that can — a channel closing is exactly what does
    // *not* stop a remote process, and no fake transport reproduces that.
    let host = live_host();
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport = SshTransport::from_user_config(user);
    let marker_dir = format!("/tmp/spacedeck-live-timeout-{}", JobId::mint());
    let marker = format!("{marker_dir}/marker");
    eprintln!("live timeout fixture target directory: {marker_dir}");

    let wire = live_wire(&transport, &host).await;
    let acquire = Script::new(["sh", "-c", &timeout_marker_acquire_command(&marker_dir)]);
    let acquired = transport
        .exec(&host, &wire.render_script(&acquire).unwrap(), None)
        .await;
    match acquired {
        Ok(out) if out.exit == Some(0) => {}
        result => {
            transport.close().await;
            panic!("exclusive timeout marker directory acquisition failed: {result:?}");
        }
    }

    let options = RunOptions {
        timeout: Duration::from_millis(500),
        ..RunOptions::default()
    };
    let timeout_reported_killed = exec::run(
        &transport,
        slice::from_ref(&host),
        &Script::new([
            "sh",
            "-c",
            &format!("sleep 20; : > {}", render::sh_quote(&marker)),
        ]),
        &wire,
        &options,
    )
    .await
    .ok()
    .and_then(|results| results.into_iter().next())
    .is_some_and(|result| {
        result
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("killed")
    });

    // Past the payload's own sleep: the marker exists only if the process
    // outlived the timeout that claimed to have stopped it.
    tokio_time::sleep(Duration::from_secs(25)).await;
    let check = Script::new([
        "sh",
        "-c",
        &format!("test ! -e {}", render::sh_quote(&marker)),
    ]);
    let marker_absent = transport
        .exec(&host, &wire.render_script(&check).unwrap(), None)
        .await
        .is_ok_and(|out| out.exit == Some(0));
    let cleanup = Script::new([
        "sh",
        "-c",
        &timeout_marker_cleanup_command(&marker_dir, &marker),
    ]);
    let removed = transport
        .exec(&host, &wire.render_script(&cleanup).unwrap(), None)
        .await
        .expect("remove only this test's acquired timeout marker");
    assert_eq!(
        removed.exit,
        Some(0),
        "timeout marker cleanup failed: {removed:?}"
    );
    let absence = Script::new([
        "sh",
        "-c",
        &format!(
            "test ! -e {} && test ! -e {}",
            render::sh_quote(&marker),
            render::sh_quote(&marker_dir)
        ),
    ]);
    let absent = transport
        .exec(&host, &wire.render_script(&absence).unwrap(), None)
        .await
        .expect("verify this test's timeout marker is absent");
    assert_eq!(absent.exit, Some(0), "timeout marker remains: {absent:?}");
    assert!(
        timeout_reported_killed,
        "the timeout did not report a killed process"
    );
    assert!(marker_absent, "timed-out remote process created its marker");
    transport.close().await;
}

#[test]
fn a_proxy_jump_spec_parses_its_three_forms() {
    assert_eq!(
        JumpSpec::parse("bastion"),
        Some(JumpSpec {
            host: "bastion".to_owned(),
            user: None,
            port: None
        })
    );
    assert_eq!(
        JumpSpec::parse("jump@bastion:2222"),
        Some(JumpSpec {
            host: "bastion".to_owned(),
            user: Some("jump".to_owned()),
            port: Some(2222)
        })
    );
    // `none` is how OpenSSH cancels a ProxyJump inherited from a broader
    // block, so it must not become a host called "none".
    assert_eq!(JumpSpec::parse("none"), None);
    assert_eq!(JumpSpec::parse(""), None);
}

#[test]
fn a_proxy_jump_spec_keeps_an_ipv6_literal_whole() {
    // `rsplit_once(':')` turned `::1` into host `::` port 1.
    let v6 = |host: &str, user: Option<&str>, port: Option<u16>| {
        Some(JumpSpec {
            host: host.to_owned(),
            user: user.map(ToOwned::to_owned),
            port,
        })
    };
    assert_eq!(JumpSpec::parse("::1"), v6("::1", None, None));
    assert_eq!(
        JumpSpec::parse("2001:db8::1"),
        v6("2001:db8::1", None, None)
    );
    assert_eq!(JumpSpec::parse("[::1]"), v6("::1", None, None));
    assert_eq!(JumpSpec::parse("[::1]:2222"), v6("::1", None, Some(2222)));
    assert_eq!(
        JumpSpec::parse("jump@[2001:db8::1]:2222"),
        v6("2001:db8::1", Some("jump"), Some(2222))
    );
    assert_eq!(
        JumpSpec::parse("jump@[fe80::1%eth0]"),
        v6("fe80::1%eth0", Some("jump"), None)
    );
    assert_eq!(
        JumpSpec::parse("fe80::1%eth0"),
        v6("fe80::1%eth0", None, None)
    );
    // IPv4 and names are byte-identical to before.
    assert_eq!(
        JumpSpec::parse("10.254.0.2:22"),
        v6("10.254.0.2", None, Some(22))
    );
    assert_eq!(JumpSpec::parse("bastion:x"), v6("bastion", None, None));
}

#[test]
fn an_ipv6_literal_dials_as_a_socket_address_with_its_scope() {
    // No resolver for a literal; a zone becomes the scope id.
    let v6 = |value: &str| super::literal_socket_address(value, 22).unwrap();
    assert_eq!(v6("10.254.0.2"), None);
    assert_eq!(v6("bastion.example"), None);
    assert_eq!(
        v6("[2001:db8::1]"),
        Some(SocketAddr::V6(SocketAddrV6::new(
            "2001:db8::1".parse().unwrap(),
            22,
            0,
            0
        )))
    );
    assert_eq!(
        v6("fe80::1%7"),
        Some(SocketAddr::V6(SocketAddrV6::new(
            "fe80::1".parse().unwrap(),
            22,
            0,
            7
        )))
    );
    let error = super::literal_socket_address("[fe80::1%no-such-interface-0]", 22).unwrap_err();
    assert!(error.contains("zone"), "{error}");
    assert!(error.contains("numeric index"), "{error}");
    #[cfg(target_os = "linux")]
    assert!(
        error.contains("no interface named \"no-such-interface-0\" on this machine"),
        "{error}"
    );
    assert!(super::literal_socket_address("fe80::1%", 22).is_err());
    // Not a name: the "no interface named" sentence would be a lie about
    // a value that was never looked up.
    let error = super::literal_socket_address("fe80::1%../lo", 22).unwrap_err();
    assert!(!error.contains("no interface named"), "{error}");
}

#[cfg(target_os = "linux")]
#[test]
fn a_named_zone_resolves_to_the_interface_index_on_linux() {
    let expected: u32 = fs::read_to_string("/sys/class/net/lo/ifindex")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    match super::literal_socket_address("fe80::1%lo", 22).unwrap() {
        Some(SocketAddr::V6(address)) => assert_eq!(address.scope_id(), expected),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_host_port_message_brackets_an_ipv6_literal() {
    assert_eq!(super::host_port("10.254.0.2", 22), "10.254.0.2:22");
    assert_eq!(super::host_port("bastion", 2222), "bastion:2222");
    assert_eq!(super::host_port("2001:db8::1", 22), "[2001:db8::1]:22");
    assert_eq!(super::host_port("[fe80::1%eth0]", 22), "[fe80::1%eth0]:22");
    assert_eq!(super::bracket_ipv6("2001:db8::1"), "[2001:db8::1]");
    assert_eq!(super::bracket_ipv6("[fe80::1%eth0]"), "[fe80::1%eth0]");
    assert_eq!(super::bracket_ipv6("10.254.0.2"), "10.254.0.2");
    assert_eq!(super::bracket_ipv6("bastion"), "bastion");
    assert_eq!(super::strip_brackets("[::1]"), "::1");
    assert_eq!(super::strip_brackets("[::1"), "[::1");
}

#[test]
fn only_the_first_hop_of_a_chained_proxy_jump_is_parsed() {
    let spec = JumpSpec::parse("first,second,third").unwrap();
    assert_eq!(spec.host, "first");
}

/// A chain is refused at resolution, so no connection takes its first
/// hop alone and skips the rest of the route.
#[test]
fn a_chained_proxy_jump_leaves_the_alias_unresolved() {
    let cfg = SshConfigFile::parse(
        "Host inner\n  HostName 192.0.2.1\n  ProxyJump first,second\nHost single\n  ProxyJump first\n",
    );
    let error = cfg
        .resolve_checked("inner", "me")
        .expect_err("a chained jump is not taken one hop short")
        .to_string();
    assert!(error.contains("chained ProxyJump"), "{error}");
    assert!(cfg.resolve_checked("single", "me").is_ok());
}

/// `ssh://` is OpenSSH's URI spelling of a hop, not a host called `ssh`.
#[test]
fn a_uri_jump_parses_as_its_host() {
    assert_eq!(
        JumpSpec::parse("ssh://jump@bastion.example:2200"),
        JumpSpec::parse("jump@bastion.example:2200")
    );
    assert_eq!(JumpSpec::parse("ssh://bastion").unwrap().host, "bastion");
}

#[test]
fn proxy_jump_is_resolved_from_the_configuration() {
    let cfg = SshConfigFile::parse(
        "Host inner\n  HostName 192.0.2.1\n  ProxyJump bastion.example\nHost direct\n  HostName 10.0.0.6\n",
    );
    let inner = cfg.resolve("inner", "me");
    assert_eq!(
        inner.proxy_jump,
        Some(JumpSpec {
            host: "bastion.example".to_owned(),
            user: None,
            port: None
        })
    );
    assert!(cfg.resolve("direct", "me").proxy_jump.is_none());
}

#[test]
fn approval_identity_binds_resolved_target_and_connection_policy() {
    let cfg = SshConfigFile::parse(
        "Host inner\n  HostName 192.0.2.1\n  User deploy\n  Port 2222\n  ProxyJump jump@bastion.example:2200\n  IdentityFile ~/.ssh/deploy\n",
    );
    let transport = SshTransport::new(cfg, "default".to_owned())
        .with_host_key_policy(HostKeyPolicy::AcceptNew)
        .with_connect_timeout(Duration::new(7, 11))
        .with_handshake_timeout(Duration::new(13, 17));
    let host = Host {
        name: "worker".to_owned(),
        addr: "inner".to_owned(),
        local: false,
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
    };

    let identity = transport.approval_identity(&host).unwrap();
    assert_eq!(identity["backend"], "ssh");
    assert_eq!(identity["alias"], "inner");
    assert_eq!(identity["hostname"], "192.0.2.1");
    assert_eq!(identity["user"], "deploy");
    assert_eq!(identity["port"], 2222);
    assert_eq!(identity["proxy_jump"]["alias"], "bastion.example");
    assert_eq!(identity["proxy_jump"]["hostname"], "bastion.example");
    assert_eq!(identity["proxy_jump"]["user"], "jump");
    assert_eq!(identity["proxy_jump"]["port"], 2200);
    assert_eq!(identity["host_key_policy"], "accept-new");
    assert_eq!(identity["identity_files"].as_array().unwrap().len(), 1);
    assert_eq!(identity["connect_timeout_secs"], 7);
    assert_eq!(identity["connect_timeout_nanos"], 11);
    assert_eq!(identity["handshake_timeout_secs"], 13);
    assert_eq!(identity["handshake_timeout_nanos"], 17);
}

#[test]
fn a_wildcard_proxy_jump_can_be_cancelled_per_host() {
    let cfg =
        SshConfigFile::parse("Host gateway-free\n  ProxyJump none\nHost *\n  ProxyJump bastion\n");
    // First-obtained-value: the specific `none` wins and disables it.
    assert!(cfg.resolve("gateway-free", "me").proxy_jump.is_none());
    assert_eq!(
        cfg.resolve("anything-else", "me")
            .proxy_jump
            .map(|j| j.host),
        Some("bastion".to_owned())
    );
}

/// A `ProxyCommand` russh cannot run must not become a direct connection:
/// a Cloudflare Access or other tunnel would be silently bypassed.
#[test]
fn a_matching_proxy_command_is_refused_with_its_source() {
    let cfg = SshConfigFile::parse(
        "Host tunnelled\n  HostName tunnelled.example\n  ProxyCommand cloudflared access ssh --hostname %h\nHost plain\n  HostName plain.example\n",
    );
    let error = cfg
        .resolve_checked("tunnelled", "me")
        .expect_err("a ProxyCommand host must not connect directly")
        .to_string();
    assert!(error.contains("ProxyCommand"), "{error}");
    assert!(error.contains("ProxyJump"), "{error}");
    assert!(error.contains(":3"), "{error}");
    // A block that does not match the alias leaves it untouched.
    assert_eq!(
        cfg.resolve_checked("plain", "me")
            .expect("an unrelated host remains usable")
            .hostname,
        "plain.example"
    );
}

#[test]
fn a_top_level_proxy_command_is_refused_for_every_alias() {
    let cfg = SshConfigFile::parse("ProxyCommand nc %h %p\nHost a\n  HostName a.example\n");
    let error = cfg
        .resolve_checked("a", "me")
        .expect_err("a global ProxyCommand applies to every alias")
        .to_string();
    assert!(error.contains("ProxyCommand"), "{error}");
}

#[test]
fn proxy_command_none_is_a_direct_connection() {
    let cfg =
        SshConfigFile::parse("Host direct\n  ProxyCommand none\nHost *\n  ProxyCommand nc %h %p\n");
    let target = cfg
        .resolve_checked("direct", "me")
        .expect("ProxyCommand none disables the inherited command");
    assert!(target.proxy_jump.is_none());
    assert!(cfg.resolve_checked("other", "me").is_err());
}

/// OpenSSH keeps the first `ProxyJump` or `ProxyCommand` it obtains, across
/// blocks and within one, and ignores the other.
#[test]
fn the_first_of_proxy_jump_and_proxy_command_wins() {
    let cfg = SshConfigFile::parse(
        "Host jumped\n  ProxyJump bastion\nHost same-block\n  ProxyJump bastion\n  ProxyCommand nc %h %p\nHost commanded\n  ProxyCommand nc %h %p\n  ProxyJump bastion\nHost *\n  ProxyCommand nc %h %p\n  ProxyJump fallback\n",
    );
    for alias in ["jumped", "same-block"] {
        let target = cfg
            .resolve_checked(alias, "me")
            .expect("an earlier ProxyJump makes a later ProxyCommand inert");
        assert_eq!(
            target.proxy_jump.map(|jump| jump.host),
            Some("bastion".to_owned())
        );
    }
    let error = cfg
        .resolve_checked("commanded", "me")
        .expect_err("an earlier ProxyCommand makes a later ProxyJump inert")
        .to_string();
    assert!(error.contains("ProxyCommand"), "{error}");
    let target = cfg.resolve("commanded", "me");
    assert!(target.proxy_jump.is_none(), "{target:?}");
    // The wildcard's ProxyCommand is first for every other alias, so its
    // later ProxyJump is ignored rather than used.
    let target = cfg.resolve("other", "me");
    assert!(target.proxy_jump.is_none(), "{target:?}");
    assert!(!target.unresolved.is_empty());
    // `ProxyJump none` is also an obtained value.
    let cfg =
        SshConfigFile::parse("Host free\n  ProxyJump none\nHost *\n  ProxyCommand nc %h %p\n");
    assert!(cfg.resolve_checked("free", "me").is_ok());
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST to this machine's own alias"]
async fn a_command_runs_through_a_bastion() {
    // Uses the live host as both bastion and target: the session to it
    // carries a direct-tcpip channel back to its own sshd, and the real
    // session is negotiated inside that. Two hops, one machine.
    let addr = env::var("SPACEDECK_LIVE_HOST")
        .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
    assert!(
        !addr.trim().is_empty(),
        "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
    );
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    // The operator's own `~/.ssh/config` first, because the live host is
    // ordinarily an alias from it and a jump host is resolved through the
    // same file as everything else. Without it, `ProxyJump fieldnode` is
    // a DNS lookup of the bare word, and the test failed in ten
    // milliseconds without touching the network.
    let own = super::user_config_path()
        .and_then(|path| fs::read_to_string(path).ok())
        .unwrap_or_default();
    // The second hop dials `127.0.0.1` *from the bastion*, so `known_hosts`
    // must hold the live host's key under `127.0.0.1` — which is true when
    // the live host is this machine and false on one with its own sshd,
    // where the tunnelled hop is refused as a CHANGED key. That refusal is
    // exactly right and not what this test asks, so it is run with
    // `SPACEDECK_LIVE_HOST` naming the machine it runs on.
    let config = SshConfigFile::parse(&format!(
        "{own}\nHost through-bastion\n  HostName 127.0.0.1\n  ProxyJump {addr}\n"
    ));
    let transport = SshTransport::new(config, user).with_host_key_policy(HostKeyPolicy::AcceptNew);
    let host = Host {
        name: "through-bastion".to_owned(),
        addr: "through-bastion".to_owned(),
        local: false,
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
    };
    let wire = live_wire(&transport, &host)
        .await
        .render_script(&Script::new(["printf", "%s", "tunnelled"]))
        .unwrap();
    let out = transport.exec(&host, &wire, None).await.unwrap();
    assert_eq!(out.stdout, "tunnelled");
    // Two connections: one to the bastion, one through it.
    assert_eq!(transport.connections_opened(), 2);
    transport.close().await;
}

/// The `meta.json` for the live job, which carries nothing interesting —
/// it exists so the round-trip test reads as the sequence of steps a real
/// submit performs rather than as a struct literal.
fn live_meta(id: &JobId, host: &str) -> JobMeta {
    JobMeta {
        schema: contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: id.clone(),
        manifest_id: None,
        gang_id: None,
        rank: None,
        tag: Some("live".to_owned()),
        host: host.to_owned(),
        owner: env::var("USER").unwrap_or_default(),
        submitted_at: "live".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 0,
        axes: BTreeMap::new(),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    }
}

async fn live_job_capabilities(
    transport: &SshTransport,
    host: &Host,
) -> (Capabilities, WireCommand) {
    let probe = transport
        .exec(
            host,
            &capability::bootstrap_wire_command(capability::PROBE_SCRIPT),
            None,
        )
        .await
        .expect("probe live job host capabilities");
    let capabilities = Capabilities::parse(&probe.stdout);
    assert_eq!(
        capabilities.job_support(),
        JobSupport::Supported,
        "the live host cannot carry the full recipe: {:?}",
        capabilities.warnings()
    );
    let wire = capabilities
        .wire_command_if_supported()
        .expect("the probe found a usable base64 decoder");
    (capabilities, wire)
}

fn live_job_spec(
    root: StateRoot,
    id: &JobId,
    host: &str,
    capabilities: &Capabilities,
) -> LaunchSpec {
    use crate::launch::LaunchSpec;
    use crate::manifest::RenderedCommand;

    let mut spec = LaunchSpec::new(
        root,
        id.clone(),
        RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "sleep 2; echo \"greeting: $GREETING\"; exit 5".to_owned(),
        ]),
        live_meta(id, host),
    );
    spec.log_cap_bytes = 0;
    spec.setsid_wait = capabilities.setsid_wait;
    if let Some(flag) = &capabilities.base64_decode_flag {
        spec.base64_decode_flag = flag.clone();
    }
    spec.env
        .insert("GREETING".to_owned(), "hello from stdin".to_owned());
    spec
}

async fn verify_live_job_exit_and_result(
    transport: &SshTransport,
    host: &Host,
    wire: &WireCommand,
    root: &StateRoot,
    id: &JobId,
) -> Result<(), String> {
    use crate::job::{JobStatus, PollReport};
    use crate::launch::{PollScope, poll_script};
    use std::time::{Duration, Instant};

    let poll = wire.render(&poll_script(root, slice::from_ref(id), PollScope::Active));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut status = JobStatus::Launching;
    while Instant::now() < deadline {
        let out = transport
            .exec(host, &poll, None)
            .await
            .map_err(|error| format!("poll live job: {error}"))?;
        let report = PollReport::parse(&out.stdout)
            .map_err(|error| format!("decode live job status: {error}"))?;
        if let Some(observation) = report.jobs.iter().find(|job| job.id == *id) {
            status = observation.reconcile(&report.boot_id);
            if status.is_terminal() {
                break;
            }
        }
        tokio_time::sleep(Duration::from_millis(200)).await;
    }
    if status != JobStatus::Exited(5) {
        return Err(format!("expected exit code 5, observed {status:?}"));
    }

    let read = Script::new(["sh", "-c", &format!("cat {}/result_line", root.job_dir(id))]);
    let out = transport
        .exec(host, &wire.render_script(&read).unwrap(), None)
        .await
        .map_err(|error| format!("read live job result: {error}"))?;
    if out.stdout.trim() != "greeting: hello from stdin" {
        return Err(format!("unexpected live job result: {:?}", out.stdout));
    }
    Ok(())
}

async fn create_live_fixture_root(
    transport: &SshTransport,
    host: &Host,
    wire: &WireCommand,
    id: &JobId,
) -> Result<String, String> {
    let base = format!("/tmp/spacedeck-live-ssh-{id}");
    let command = format!(
        "set -eu; umask 077; mkdir -- {}; chmod 700 -- {}",
        render::sh_quote(&base),
        render::sh_quote(&base)
    );
    let script = Script::new(["sh", "-c", &command]);
    let out = transport
        .exec(
            host,
            &wire.render_script(&script).map_err(|e| e.to_string())?,
            None,
        )
        .await
        .map_err(|error| format!("create target fixture directory {base}: {error}"))?;
    if out.exit != Some(0) {
        return Err(format!(
            "create target fixture directory {base} failed: {out:?}"
        ));
    }
    Ok(base)
}

fn group_cleanup_confirmed(
    status: &JobStatus,
    group_alive: bool,
    supervisor_alive: bool,
    liveness_unknown: bool,
) -> bool {
    !group_alive
        && !supervisor_alive
        && !liveness_unknown
        && matches!(
            status,
            JobStatus::Exited(_) | JobStatus::Killed | JobStatus::Lost
        )
}

#[test]
fn live_fixture_root_is_private_and_indeterminate_cleanup_is_refused() {
    let root = StateRoot::under("/tmp/spacedeck-live-ssh-job_fixture", "target-machine");
    assert_eq!(
        root.path(),
        "/tmp/spacedeck-live-ssh-job_fixture/target-machine"
    );
    assert!(group_cleanup_confirmed(
        &JobStatus::Exited(5),
        false,
        false,
        false
    ));
    assert!(!group_cleanup_confirmed(
        &JobStatus::Exited(5),
        false,
        false,
        true
    ));
    assert!(!group_cleanup_confirmed(
        &JobStatus::Killed,
        true,
        false,
        false
    ));
    assert!(!group_cleanup_confirmed(
        &JobStatus::Unkillable,
        false,
        false,
        false
    ));
}

async fn remove_private_fixture_root(
    transport: &SshTransport,
    host: &Host,
    wire: &WireCommand,
    base: &str,
) -> Result<(), String> {
    let cleanup = Script::new(["rm", "-rf", "--", base]);
    let removed = transport
        .exec(
            host,
            &wire.render_script(&cleanup).map_err(|e| e.to_string())?,
            None,
        )
        .await
        .map_err(|error| format!("remove target fixture directory {base}: {error}"))?;
    if removed.exit != Some(0) {
        return Err(format!(
            "target fixture cleanup failed at {base}: {removed:?}"
        ));
    }
    let absence = Script::new(["test", "!", "-e", base]);
    let absent = transport
        .exec(
            host,
            &wire.render_script(&absence).map_err(|e| e.to_string())?,
            None,
        )
        .await
        .map_err(|error| format!("verify target fixture absence at {base}: {error}"))?;
    if absent.exit != Some(0) {
        return Err(format!(
            "target fixture directory remains at {base}: {absent:?}"
        ));
    }
    Ok(())
}

async fn remove_unlaunched_fixture_root(
    transport: &SshTransport,
    host: &Host,
    wire: &WireCommand,
    root: &StateRoot,
    id: &JobId,
    base: &str,
) -> Result<(), String> {
    let job_dir = root.job_dir(id);
    let absence = Script::new(["test", "!", "-e", &job_dir]);
    let absent = transport
        .exec(
            host,
            &wire.render_script(&absence).map_err(|e| e.to_string())?,
            None,
        )
        .await
        .map_err(|error| format!("verify unlaunched job absence at {job_dir}: {error}"))?;
    if absent.exit != Some(0) {
        return Err(format!(
            "unlaunched job unexpectedly exists at {job_dir}: {absent:?}"
        ));
    }
    remove_private_fixture_root(transport, host, wire, base).await
}

async fn cancel_and_remove_live_job(
    transport: &SshTransport,
    host: &Host,
    wire: &WireCommand,
    id: &JobId,
    base: &str,
) -> Result<(), String> {
    use crate::jobs::{CancelOutcome, JobClient};
    use crate::launch::{DEFAULT_KILL_GRACE_SECS, PollScope};
    use std::time::{Duration, Instant};

    let client = JobClient::new(transport);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut retry_cancel = true;
    loop {
        if retry_cancel {
            match client
                .cancel(host, id, DEFAULT_KILL_GRACE_SECS)
                .await
                .map_err(|error| {
                    format!("controller cancel failed; fixture retained at {base}: {error}")
                })? {
                CancelOutcome::Terminated
                | CancelOutcome::Killed
                | CancelOutcome::AlreadyGone
                | CancelOutcome::StaleBoot
                | CancelOutcome::NoProcessGroup => {}
                CancelOutcome::Unkillable => {
                    return Err(format!(
                        "job process group is unkillable; fixture retained at {base}"
                    ));
                }
                CancelOutcome::NoSuchJob => {
                    return Err(format!(
                        "job record is absent after an uncertain launch; fixture retained at {base}"
                    ));
                }
                outcome @ CancelOutcome::Indeterminate => {
                    return Err(format!(
                        "controller cancel returned {outcome:?}; fixture retained at {base}"
                    ));
                }
            }
        }

        let report = client
            .poll_scoped(host, slice::from_ref(id), PollScope::All)
            .await
            .map_err(|error| {
                format!("terminal proof failed; fixture retained at {base}: {error}")
            })?;
        let observation = report
            .jobs
            .iter()
            .find(|job| job.id == *id)
            .ok_or_else(|| {
                format!(
                    "job record is absent after an uncertain launch; fixture retained at {base}"
                )
            })?;
        let status = observation.reconcile(&report.boot_id);
        if group_cleanup_confirmed(
            &status,
            observation.group_alive,
            observation.supervisor_alive,
            observation.liveness_error.is_some(),
        ) {
            return remove_private_fixture_root(transport, host, wire, base).await;
        }
        if status == JobStatus::Unkillable {
            return Err(format!(
                "job process group is unkillable; fixture retained at {base}"
            ));
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "job did not reach confirmed terminal group absence ({status:?}); fixture retained at {base}"
            ));
        }
        retry_cancel = status == JobStatus::Launching || status == JobStatus::Running;
        tokio_time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn sessions_are_listed_and_peeked_over_ssh() {
    // the session layer against a real machine. The reference host runs zellij *and*
    // several tmux sessions, which is the case that makes the adapter
    // worth having rather than a place to put one implementation.
    let host = live_host();
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport = SshTransport::from_user_config(user);
    let client = crate::jobs::JobClient::new(&transport);

    let sessions = client.sessions(&host).await.unwrap();
    assert!(
        !sessions.is_empty(),
        "the live host has no sessions to validate and peek"
    );

    // Whatever the host has, it must be self-consistent: a name, a backend
    // that round-trips through its own spelling, and a creation time that
    // is not in the future.
    let now = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    for session in &sessions {
        assert!(!session.name.is_empty());
        assert_eq!(
            Backend::parse(session.backend.as_str()),
            Some(session.backend)
        );
        if let Some(created) = session.created_unix {
            // Allow a minute of clock skew between the two machines; a
            // session created hours from now means the age parser is wrong.
            assert!(
                created <= now + 60,
                "session {} was created in the future",
                session.name
            );
        }
    }

    // And a peek reads a pane without joining anything. A live session may
    // legitimately be showing nothing, so this asserts on the round trip
    // rather than on the content.
    let live = sessions
        .iter()
        .find(|s| !s.exited)
        .expect("the live host has no active session to peek");
    client
        .peek(&host, live.backend, &live.name, 20)
        .await
        .unwrap();

    // The listing is still there afterwards, with the same session in it —
    // a peek that had attached, resized or killed something would show up
    // here.
    let after = client.sessions(&host).await.unwrap();
    assert!(
        after
            .iter()
            .any(|s| s.name == live.name && s.backend == live.backend),
        "peeking changed what the host reports"
    );
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn a_job_survives_the_whole_round_trip_over_ssh() {
    // The one test that exercises the job recipe through the transport it
    // was designed for. The local lifecycle suite covers the semantics; what
    // only a real sshd can show is that the login shell does not mangle the
    // command string, that the environment payload reaches a job through the
    // channel, and that `submit` returns while the job is still running
    // rather than holding the channel open for its lifetime.
    use std::time::{Duration, Instant};

    use crate::job::{JobId, StateRoot};
    use crate::launch::launch;

    let host = live_host();
    let user = env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport = SshTransport::from_user_config(user);

    // Probe first, exactly as the real submit path does: the state root is
    // keyed on the *host's* machine id and home, neither of which the client
    // may assume.
    let (capabilities, wire) = live_job_capabilities(&transport, &host).await;
    let id = JobId::mint();
    let machine_id = capabilities
        .machine_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
        .expect("the supported job host has a machine id");
    let fixture_base = match create_live_fixture_root(&transport, &host, &wire, &id).await {
        Ok(base) => base,
        Err(error) => {
            transport.close().await;
            panic!("create private target fixture root failed: {error}");
        }
    };
    let mut fixture_host = host.clone();
    fixture_host.state_root = Some(fixture_base.clone());
    let root = StateRoot::under(&fixture_base, machine_id);

    let spec = live_job_spec(root.clone(), &id, &host.name, &capabilities);

    let rendered = match launch(&spec) {
        Ok(rendered) => rendered,
        Err(error) => {
            let cleanup = remove_unlaunched_fixture_root(
                &transport,
                &fixture_host,
                &wire,
                &root,
                &id,
                &fixture_base,
            )
            .await;
            transport.close().await;
            cleanup.unwrap_or_else(|failure| {
                panic!("local launch never occurred; {failure}; fixture root: {fixture_base}")
            });
            panic!("render the uniquely identified live job: {error}");
        }
    };
    let exercise: Result<(), String> = async {
        let started = Instant::now();
        let out = transport
            .exec(&host, &wire.render(&rendered.script), Some(&rendered.stdin))
            .await
            .map_err(|error| format!("launch live job: {error}"))?;
        let submit_time = started.elapsed();
        if out.exit != Some(0) {
            return Err(format!("launch failed: {}", out.stderr));
        }
        if out.stdout.trim() != format!("job_id={id}") {
            return Err(format!("unexpected launch output: {:?}", out.stdout));
        }
        if submit_time >= Duration::from_millis(1500) {
            return Err(format!(
                "submit blocked for {submit_time:?}: sshd held the channel open"
            ));
        }

        verify_live_job_exit_and_result(&transport, &host, &wire, &root, &id).await
    }
    .await;

    // Remove only this test's minted job directory, and prove the remote
    // removal completed before accepting the live result.
    let cleanup =
        cancel_and_remove_live_job(&transport, &fixture_host, &wire, &id, &fixture_base).await;
    transport.close().await;
    cleanup.unwrap_or_else(|error| {
        panic!("live SSH cleanup failed at fixture path {fixture_base}: {error}")
    });
    exercise.unwrap_or_else(|error| panic!("live SSH job round trip failed: {error}"));
}

#[test]
fn a_changed_host_key_is_refused_whatever_the_policy_is() {
    // Encoded as a property of the policy type rather than a live check:
    // AcceptNew is documented to cover unknown hosts only.
    assert_eq!(HostKeyPolicy::default(), HostKeyPolicy::Strict);
}

#[test]
fn output_stops_at_the_ceiling_and_says_so() {
    // The bug this pins had no cap at all: `run @all -- cat /dev/urandom`
    // grew one `Vec` per host until the process died, and the streaming
    // path grew it too, in the mode whose whole purpose is not to buffer.
    let mut buffer = Vec::new();
    let chunk = vec![b'x'; 64 * 1024];
    let mut truncated = false;
    // Bounded by how many chunks it takes to cross the ceiling, not by the
    // buffer's own growth: once the ceiling is reached the buffer stops
    // growing, which is the whole point of it.
    let rounds = transport::OUTPUT_CEILING_BYTES / chunk.len() + 2;
    for _ in 0..rounds {
        truncated |= super::keep_bounded(&mut buffer, &chunk);
    }
    assert!(truncated, "the ceiling was passed and nothing said so");
    assert!(buffer.len() <= transport::OUTPUT_CEILING_BYTES);
}

#[test]
fn output_under_the_ceiling_is_kept_whole() {
    let mut buffer = Vec::new();
    assert!(!super::keep_bounded(&mut buffer, b"hello"));
    assert!(!super::keep_bounded(&mut buffer, b" world"));
    assert_eq!(buffer, b"hello world");
}

#[tokio::test]
async fn capped_capture_keeps_its_prefix_while_forwarding_later_scalars() {
    let (sender, mut receiver) = mpsc::channel(16);
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut stdout_forwarder = Utf8Forwarder::default();
    let mut stderr_forwarder = Utf8Forwarder::default();
    for data in ["ab€".as_bytes(), b"cd"] {
        assert!(super::keep_bounded_to(&mut stdout, data, 3));
        super::forward(Some(&sender), Stream::Stdout, &mut stdout_forwarder, data).await;
    }
    assert!(!super::keep_bounded_to(&mut stderr, b"ok", 3));
    super::forward(Some(&sender), Stream::Stderr, &mut stderr_forwarder, b"ok").await;
    assert!(transport::finalize_bounded_bytes(&mut stdout));
    assert_eq!(stdout, b"ab");
    assert_eq!(
        stderr, b"ok",
        "stdout truncation must not close stderr retention"
    );
    drop(sender);
    let mut live_stdout = String::new();
    let mut live_stderr = String::new();
    while let Some(chunk) = receiver.recv().await {
        match chunk.stream {
            Stream::Stdout => live_stdout.push_str(&chunk.text),
            Stream::Stderr => live_stderr.push_str(&chunk.text),
        }
    }
    assert_eq!(live_stdout, "ab€cd");
    assert_eq!(live_stderr, "ok");
}

#[tokio::test]
async fn forwarded_scalars_survive_channel_boundaries() {
    let (sender, mut receiver) = mpsc::channel(8);
    let mut forwarder = Utf8Forwarder::default();
    super::forward(Some(&sender), Stream::Stdout, &mut forwarder, &[0xce]).await;
    super::forward(Some(&sender), Stream::Stdout, &mut forwarder, &[0xb1]).await;
    forwarder.flush(&sender, Stream::Stdout).await;
    drop(sender);

    let mut text = String::new();
    while let Some(chunk) = receiver.recv().await {
        text.push_str(&chunk.text);
    }
    assert_eq!(text, "α");
}

#[tokio::test]
async fn forwarded_two_three_and_four_byte_scalars_survive_every_packet_split() {
    for (expected, scalar) in [
        ("¢", [0xc2, 0xa2].as_slice()),
        ("€", [0xe2, 0x82, 0xac].as_slice()),
        ("💩", [0xf0, 0x9f, 0x92, 0xa9].as_slice()),
    ] {
        for split in 1..scalar.len() {
            let (sender, receiver) = mpsc::channel(8);
            let mut forwarder = Utf8Forwarder::default();
            super::forward(
                Some(&sender),
                Stream::Stdout,
                &mut forwarder,
                &scalar[..split],
            )
            .await;
            super::forward(
                Some(&sender),
                Stream::Stdout,
                &mut forwarder,
                &scalar[split..],
            )
            .await;
            forwarder.flush(&sender, Stream::Stdout).await;
            drop(sender);

            let chunks = collect_chunks(receiver).await;
            assert_eq!(
                chunks
                    .iter()
                    .map(|chunk| chunk.text.as_str())
                    .collect::<String>(),
                expected,
                "scalar {expected:?} split at {split}"
            );
            assert!(chunks.iter().all(|chunk| chunk.stream == Stream::Stdout));
        }
    }
}

#[tokio::test]
async fn forwarded_scalars_survive_an_internal_64k_slice_boundary() {
    let (sender, receiver) = mpsc::channel(8);
    let mut forwarder = Utf8Forwarder::default();
    let mut data = vec![b'x'; transport::STREAM_CHUNK_CEILING_BYTES - 1];
    data.extend_from_slice(&[0xf0, 0x9f, 0x92, 0xa9]);
    super::forward(Some(&sender), Stream::Stdout, &mut forwarder, &data).await;
    forwarder.flush(&sender, Stream::Stdout).await;
    drop(sender);

    let chunks = collect_chunks(receiver).await;
    let text: String = chunks.iter().map(|chunk| chunk.text.as_str()).collect();
    let mut expected = "x".repeat(transport::STREAM_CHUNK_CEILING_BYTES - 1);
    expected.push('💩');
    assert_eq!(text, expected);
}

#[tokio::test]
async fn a_four_byte_scalar_survives_one_byte_packets() {
    let (sender, receiver) = mpsc::channel(8);
    let mut forwarder = Utf8Forwarder::default();
    let scalar = [0xf0, 0x9f, 0x92, 0xa9];
    for (index, byte) in scalar.iter().enumerate() {
        super::forward(
            Some(&sender),
            Stream::Stdout,
            &mut forwarder,
            slice::from_ref(byte),
        )
        .await;
        assert_eq!(
            forwarder.pending_len,
            if index < scalar.len() - 1 {
                index + 1
            } else {
                0
            }
        );
    }
    forwarder.flush(&sender, Stream::Stdout).await;
    drop(sender);

    let chunks = collect_chunks(receiver).await;
    assert_eq!(
        chunks
            .iter()
            .map(|chunk| chunk.text.as_str())
            .collect::<String>(),
        "💩"
    );
}

#[tokio::test]
async fn malformed_output_is_lossy_but_batched() {
    let (sender, receiver) = mpsc::channel(1);
    let reader = tokio::spawn(collect_chunks(receiver));
    let mut forwarder = Utf8Forwarder::default();
    let data = vec![0xff; transport::STREAM_CHUNK_CEILING_BYTES];
    tokio_time::timeout(
        Duration::from_secs(1),
        super::forward(Some(&sender), Stream::Stdout, &mut forwarder, &data),
    )
    .await
    .expect("malformed stream forwarding must remain bounded");
    forwarder.flush(&sender, Stream::Stdout).await;
    drop(sender);

    let chunks = reader.await.expect("chunk reader task");
    let text: String = chunks.iter().map(|chunk| chunk.text.as_str()).collect();
    let expected = String::from_utf8_lossy(&data);
    assert_eq!(text, expected);
    let max_chunks = expected
        .len()
        .div_ceil(transport::STREAM_CHUNK_CEILING_BYTES - 3);
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.text.len() <= transport::STREAM_CHUNK_CEILING_BYTES)
    );
    assert!(
        chunks.len() <= max_chunks,
        "{} chunks for {} lossy bytes, expected at most {max_chunks}",
        chunks.len(),
        expected.len()
    );
}

#[tokio::test]
async fn stdout_and_stderr_carries_are_separate_and_lossy_at_eof() {
    let (sender, receiver) = mpsc::channel(16);
    let mut stdout = Utf8Forwarder::default();
    let mut stderr = Utf8Forwarder::default();
    let stdout_raw = [0xce, 0xb1, 0xe2, 0x28, 0xa1];
    // A malformed prefix precedes a split valid scalar; a second scalar
    // remains incomplete at EOF and must produce one replacement.
    let stderr_raw = [0xff, 0xf0, 0x9f, 0x92, 0xa9, 0xe2, 0x82];

    super::forward(Some(&sender), Stream::Stdout, &mut stdout, &stdout_raw[..1]).await;
    super::forward(Some(&sender), Stream::Stderr, &mut stderr, &stderr_raw[..3]).await;
    super::forward(Some(&sender), Stream::Stdout, &mut stdout, &stdout_raw[1..]).await;
    super::forward(Some(&sender), Stream::Stderr, &mut stderr, &stderr_raw[3..]).await;
    assert!(stdout.pending_len <= UTF8_PENDING_MAX_BYTES);
    assert!(stderr.pending_len <= UTF8_PENDING_MAX_BYTES);
    stdout.flush(&sender, Stream::Stdout).await;
    stderr.flush(&sender, Stream::Stderr).await;
    drop(sender);

    let chunks = collect_chunks(receiver).await;
    let stdout_text: String = chunks
        .iter()
        .filter(|chunk| chunk.stream == Stream::Stdout)
        .map(|chunk| chunk.text.as_str())
        .collect();
    let stderr_text: String = chunks
        .iter()
        .filter(|chunk| chunk.stream == Stream::Stderr)
        .map(|chunk| chunk.text.as_str())
        .collect();
    assert_eq!(stdout_text, String::from_utf8_lossy(&stdout_raw));
    assert_eq!(stderr_text, String::from_utf8_lossy(&stderr_raw));
}

#[tokio::test]
async fn forwarding_stays_bounded_when_the_receiver_is_closed() {
    let (sender, receiver) = mpsc::channel(1);
    drop(receiver);
    let mut forwarder = Utf8Forwarder::default();
    tokio_time::timeout(Duration::from_millis(100), async {
        super::forward(Some(&sender), Stream::Stdout, &mut forwarder, &[0xf0, 0x9f]).await;
        assert!(forwarder.pending_len <= UTF8_PENDING_MAX_BYTES);
        forwarder.flush(&sender, Stream::Stdout).await;
    })
    .await
    .expect("closed stream receiver must not stall forwarding");
    assert_eq!(forwarder.pending_len, 0);
}

#[test]
fn resolution_cache_tracks_configuration_and_default_user_changes() {
    let original = SshConfigFile::parse("Host node\n HostName first.example\n Port 2222\n");
    let changed = SshConfigFile::parse("Host node\n HostName second.example\n Port 2223\n");
    let mut cache = ResolutionCache::default();
    let first = cache.resolve(&original, "node", "alice");
    assert_eq!(first.user, "alice");
    let second = cache.resolve(&original, "node", "bob");
    assert_eq!(
        second.user, "bob",
        "default user participates in resolution identity"
    );
    let third = cache.resolve(&changed, "node", "bob");
    assert_eq!(
        third.hostname, "second.example",
        "configuration participates in resolution identity"
    );
    assert_eq!(third.port, 2223);
    let restored = cache.resolve(&original, "node", "alice");
    assert_eq!(restored.hostname, "first.example");
    assert_eq!(restored.port, 2222);
    assert_eq!(restored.user, "alice");
}

/// A `#` begins a comment only where a word could begin: before any word
/// character, or right after an empty quoted word, never inside a word.
#[test]
fn a_hash_starts_a_comment_only_where_a_word_could_begin() {
    let words = |line: &str| tokenize_line(line).unwrap();
    assert_eq!(words("User a#b"), ["User", "a#b"]);
    assert_eq!(words("User a #b"), ["User", "a"]);
    assert_eq!(words("User \"\"#b"), ["User", ""]);
    assert!(words("  # note").is_empty());
}

/// An unsupported `Match` is unresolved only when it sets something and may
/// apply to the target being resolved.
#[test]
fn an_unsupported_match_is_unresolved_only_where_it_may_change_the_connection() {
    let cfg = SshConfigFile::parse("Match exec \"x\"\nMatch host other exec \"x\"\n  User u\n");
    let target = cfg.resolve("target", "default");
    assert!(target.unresolved.is_empty(), "{target:?}");
    let other = cfg.resolve("other", "default");
    assert_eq!(other.unresolved.len(), 1, "{other:?}");
    assert!(
        other.unresolved[0].contains("unsupported Match condition"),
        "{other:?}"
    );
}

/// A lenient load keeps reading past a broken include, but every target it
/// resolves carries that failure as unresolved, so a connection refuses it.
#[test]
fn a_lenient_load_leaves_each_include_failure_unresolved() {
    let dir = temp_config_dir("lenient-unresolved");
    let root = dir.join("config");
    fs::write(&root, "Include nothere\nHost target\n  User kept\n").unwrap();
    let cfg = SshConfigFile::load_lenient(&root).unwrap();
    let target = cfg.resolve("target", "default");
    assert_eq!(target.user, "kept");
    assert_eq!(target.unresolved.len(), 1, "{target:?}");
    assert!(target.unresolved[0].contains("nothere"), "{target:?}");
    assert!(cfg.resolve_checked("target", "default").is_err());
    fs::remove_dir_all(dir).unwrap();
}

/// Only a missing or non-directory wildcard directory is an empty include;
/// any other failure to read it is refused with the directory it names.
#[test]
fn a_wildcard_directory_that_cannot_be_read_is_refused() {
    let dir = temp_config_dir("glob-unreadable");
    let root = dir.join("config");
    let long = "d".repeat(300);
    fs::write(&root, format!("Include {long}/*.conf\nHost target\n")).unwrap();
    let error = SshConfigFile::load_result(&root)
        .expect_err("an unreadable wildcard directory is not an empty include");
    assert!(
        matches!(&error, SshConfigError::Io { path, .. } if path.ends_with(&long)),
        "{error:?}"
    );
    fs::remove_dir_all(dir).unwrap();
}
