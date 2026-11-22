//! Tests for `copy`, `fetch` and transfer plans.

use clap::Parser as _;
use spacedeck::contract;
use spacedeck::ssh::SshConfigFile;
use spacedeck::sync::{Direction, SyncProfile, TransferOutcome};
use std::path::{Path, PathBuf};

#[test]
fn copy_mkpath_is_a_one_off_flag_and_fetch_keeps_default() {
    let cli = crate::Cli::try_parse_from([
        "spacedeck",
        "copy",
        "--mkpath",
        "edge",
        "source",
        "destination",
    ])
    .expect("copy arguments");
    let Some(crate::Command::Copy(args)) = cli.command else {
        panic!("expected copy command");
    };
    assert!(args.mkpath);

    let cli = crate::Cli::try_parse_from(["spacedeck", "fetch", "edge", "remote", "local"])
        .expect("fetch arguments");
    let Some(crate::Command::Fetch(args)) = cli.command else {
        panic!("expected fetch command");
    };
    assert!(!args.plan);
}

#[test]
fn transfer_plan_redacts_private_options_and_mkpath_wrapper() {
    let mut profile = SyncProfile::copy(
        "edge",
        vec!["/private/source".to_owned()],
        "~/nested/destination",
    );
    profile.mkpath = true;
    profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
    let transfer = profile
        .transfer("copy", "edge", "edge.example", false)
        .expect("transfer");

    let (argv, redacted) = super::safe_transfer_argv(&profile, &transfer, false);
    assert!(redacted);
    assert!(
        argv.iter()
            .any(|argument| argument == "<redacted-rsync-arg>")
    );
    assert!(
        argv.iter()
            .any(|argument| argument == "<redacted-rsync-path>")
    );
    let rendered = argv.join(" ");
    assert!(!rendered.contains("PRIVATE_OPTION_VALUE"));
    assert!(!rendered.contains("--rsync-path"));

    let summary = profile.plan_summary("copy", &[transfer]);
    assert!(summary.contains("configured mkpath=on"));
    assert!(!summary.contains("PRIVATE_OPTION_VALUE"));
    assert!(!summary.contains("--rsync-path"));
}

#[test]
fn transfer_plan_redacts_private_options_when_source_is_separator_token() {
    let mut profile = SyncProfile::copy("edge", vec!["--".to_owned()], "~/nested/destination");
    profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
    let transfer = profile
        .transfer("copy", "edge", "edge.example", true)
        .expect("transfer");

    let (argv, redacted) = super::safe_transfer_argv(&profile, &transfer, true);
    assert!(redacted);
    assert!(!argv.join(" ").contains("PRIVATE_OPTION_VALUE"));
    assert!(
        argv.iter()
            .any(|argument| argument == "<redacted-rsync-arg>")
    );
    assert_eq!(argv[argv.len() - 3], "--");
    assert_eq!(argv[argv.len() - 2], "--");
}

#[test]
fn transfer_plan_fails_closed_for_malformed_argv() {
    let profile = SyncProfile::copy("edge", vec!["source".to_owned()], "~/destination");
    let mut transfer = profile
        .transfer("copy", "edge", "edge.example", true)
        .expect("transfer");
    transfer.argv.pop();

    let (argv, redacted) = super::safe_transfer_argv(&profile, &transfer, true);
    assert!(redacted);
    assert_eq!(argv, vec!["<redacted-transfer-argv>"]);
}

/// An unreachable transfer whose failure was an alias the system ssh could
/// not resolve names spacedeck's own answer for it; a refused connection to a
/// resolved name gets no such hint.
#[test]
fn an_unresolved_alias_row_names_the_address_spacedeck_knows() {
    let path = PathBuf::from("/fixture/.ssh/config");
    let known = SshConfigFile::parse_without_includes(
        "Host bare-box\n  HostName 192.0.2.8\n",
        Path::new("/fixture/.ssh"),
    );
    let mut ssh_config = Some((path, known));
    let unresolved = previewed(
        255,
        "",
        "ssh: Could not resolve hostname bare-box: Name or service not known\n\
         rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n",
        false,
    );
    let lines = super::transfer_lines(&unresolved, false, &mut ssh_config);
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(
        lines[1].starts_with("relay01: sync hands the alias to rsync"),
        "{lines:?}"
    );
    assert!(
        lines[1].contains("from /fixture/.ssh/config, where bare-box is 192.0.2.8"),
        "{lines:?}"
    );

    let refused = previewed(
        255,
        "",
        "ssh: connect to host bare-box port 22: Connection refused\n",
        false,
    );
    let lines = super::transfer_lines(&refused, false, &mut ssh_config);
    assert_eq!(lines.len(), 1, "{lines:?}");
}

#[test]
fn transfer_plan_expands_home_before_checking_source_exists() {
    let absent = "~/spacedeck-source-that-does-not-exist";
    let mut profile = SyncProfile::copy(
        "edge",
        vec!["~/.".to_owned(), absent.to_owned()],
        "edge:~/destination",
    );
    assert_eq!(super::missing_sources(&profile), [absent]);

    // A pull's sources are on the remote host, so nothing local can judge them.
    profile.direction = Direction::Pull;
    assert!(super::missing_sources(&profile).is_empty());
}

fn previewed(exit: i32, stdout: &str, stderr: &str, truncated: bool) -> TransferOutcome {
    TransferOutcome {
        host: "relay01".to_owned(),
        exit,
        stdout: stdout.to_owned(),
        stderr: stderr.to_owned(),
        verify_exit: None,
        truncated,
    }
}

/// One host's part of a human preview: its paths when the list is exact, and
/// otherwise the reason there is no list, never a short one.
#[test]
fn a_preview_host_prints_its_paths_or_why_it_has_no_list() {
    let lines =
        |outcome: &TransferOutcome| super::preview_lines(outcome, &outcome.deletion_preview());
    let listed = "*deleting   old/\n*deleting   stale.txt\nNumber of deleted files: 2\n";

    assert_eq!(
        lines(&previewed(0, listed, "", false)),
        ["relay01: would delete 2 path(s)", "  old/", "  stale.txt"]
    );
    assert_eq!(
        lines(&previewed(0, "Number of deleted files: 0\n", "", false)),
        ["relay01: would delete 0 path(s)"]
    );

    let failed = lines(&previewed(23, listed, "rsync: boom\n", false));
    assert_eq!(
        failed.len(),
        1,
        "no path of a list that may be short: {failed:?}"
    );
    assert!(
        failed[0].starts_with("relay01: no exact deletion list"),
        "{failed:?}"
    );
    assert!(
        failed[0].ends_with("rsync exited 23 rsync: boom"),
        "{failed:?}"
    );

    let cut = lines(&previewed(0, listed, "", true));
    assert_eq!(cut.len(), 1, "{cut:?}");
    assert!(cut[0].ends_with("its output was truncated"), "{cut:?}");

    let hidden = lines(&previewed(0, "Number of deleted files: 2\n", "", false));
    assert_eq!(hidden.len(), 1, "{hidden:?}");
    assert!(
        hidden[0].ends_with("rsync's deleted-file count does not match the list"),
        "{hidden:?}"
    );

    let off = lines(&previewed(
        255,
        "",
        "ssh: connect to host relay01 port 22: Connection refused\n",
        false,
    ));
    assert_eq!(off.len(), 1, "{off:?}");
    assert!(!off[0].contains("no exact deletion list"), "{off:?}");
    assert!(off[0].starts_with("relay01: "), "{off:?}");
}

/// The JSON preview counts only exact lists and scores each host by
/// exactness.
#[test]
fn a_preview_body_counts_exact_lists_only() {
    let outcomes = [
        previewed(0, "*deleting   a\nNumber of deleted files: 1\n", "", false),
        previewed(23, "*deleting   b\n", "rsync: boom\n", false),
    ];
    let previews: Vec<_> = outcomes
        .iter()
        .map(TransferOutcome::deletion_preview)
        .collect();
    let body = super::preview_body("p", "push", &outcomes, &previews);
    assert_eq!(body["ok"], false);
    assert_eq!(body["preview"], true);
    assert_eq!(body["command"], "sync");
    assert_eq!(body["profile"], "p");
    assert_eq!(body["direction"], "push");
    assert_eq!(
        body["summary"],
        serde_json::json!({"total": 2, "ok": 1, "failed": 1, "deletions": 1})
    );
    assert_eq!(body["results"][0]["exact"], true);
    assert_eq!(body["results"][0]["deletions"], serde_json::json!(["a"]));
    assert_eq!(body["results"][1]["exact"], false);
    assert_eq!(body["results"][1]["exit"], 23);
    assert_eq!(body["results"][1]["stderr"], "rsync: boom");
    assert_eq!(
        super::fan_out_code(1, 2),
        contract::ExitCode::PartialFailure
    );
    assert_eq!(super::fan_out_code(2, 2), contract::ExitCode::TotalFailure);
    assert_eq!(super::fan_out_code(0, 2), contract::ExitCode::Success);
}

/// A watch that ends reports how: finished, cancelled by Ctrl-C (with or
/// without a transfer in the air), or failed, which is never a usage error.
#[test]
fn a_finished_watch_maps_its_end_to_an_exit_code() {
    use spacedeck::contract::ExitCode;
    use spacedeck::sync::SyncError;

    let cli = crate::Cli::try_parse_from(["spacedeck", "sync", "p", "--watch"]).expect("sync");
    let failed = || {
        Err(SyncError::NotRunnable {
            message: "boom".to_owned(),
        })
    };
    assert_eq!(
        super::close_watch(&cli, 2, false, Ok(())),
        ExitCode::Success
    );
    assert_eq!(
        super::close_watch(&cli, 2, true, Ok(())),
        ExitCode::Cancelled
    );
    assert_eq!(
        super::close_watch(
            &cli,
            2,
            true,
            Err(SyncError::Cancelled {
                remote_state_unknown: true
            })
        ),
        ExitCode::Cancelled
    );
    for interrupted in [true, false] {
        assert_eq!(
            super::close_watch(&cli, 2, interrupted, failed()),
            ExitCode::TotalFailure,
            "interrupted={interrupted}"
        );
    }
}

/// One host's human transfer row names what moved or, in one line, why
/// nothing did; a missing source reads as idle only beside hosts that had one.
#[test]
fn a_transfer_row_says_what_moved_or_why_nothing_did() {
    let lines = |outcome: &TransferOutcome, all_absent: bool| {
        super::transfer_lines(outcome, all_absent, &mut None)
    };
    let stats = "Number of regular files transferred: 1,234\n";
    assert_eq!(
        lines(&previewed(0, stats, "", false), false),
        ["relay01: 1234 file(s)"]
    );
    assert_eq!(
        lines(&previewed(0, "", "", true), false),
        ["relay01: ? file(s) [output truncated]"]
    );

    let absent = previewed(
        23,
        "",
        "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)\n\
         rsync error: some files/attrs were not transferred (see previous errors) (code 23)\n",
        false,
    );
    assert_eq!(lines(&absent, false), ["relay01: nothing there yet"]);
    let everywhere = lines(&absent, true);
    assert_eq!(everywhere.len(), 1, "{everywhere:?}");
    assert!(
        everywhere[0].starts_with("relay01: rsync exited 23 rsync: [sender] link_stat"),
        "{everywhere:?}"
    );

    let off = previewed(
        255,
        "",
        "ssh: connect to host relay01 port 22: Connection refused\n\
         rsync: connection unexpectedly closed (0 bytes received so far) [Receiver]\n",
        false,
    );
    assert_eq!(
        lines(&off, false),
        ["relay01: connect to host relay01 port 22: Connection refused"]
    );

    let failed = previewed(12, "", "rsync: protocol error\n", true);
    assert_eq!(
        lines(&failed, false),
        ["relay01: rsync exited 12 rsync: protocol error [output truncated]"]
    );
}
