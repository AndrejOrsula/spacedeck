//! Tests for `copy`, `fetch` and transfer plans.

use super::safe_transfer_argv;
use clap::Parser as _;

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
    let mut profile = spacedeck::sync::SyncProfile::copy(
        "edge",
        vec!["/private/source".to_owned()],
        "~/nested/destination",
    );
    profile.mkpath = true;
    profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
    let transfer = profile
        .transfer("copy", "edge", "edge.example", false)
        .expect("transfer");

    let (argv, redacted) = safe_transfer_argv(&profile, &transfer, false);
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
    let mut profile =
        spacedeck::sync::SyncProfile::copy("edge", vec!["--".to_owned()], "~/nested/destination");
    profile.rsync_args = vec!["--rsh".to_owned(), "PRIVATE_OPTION_VALUE".to_owned()];
    let transfer = profile
        .transfer("copy", "edge", "edge.example", true)
        .expect("transfer");

    let (argv, redacted) = safe_transfer_argv(&profile, &transfer, true);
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
    let profile =
        spacedeck::sync::SyncProfile::copy("edge", vec!["source".to_owned()], "~/destination");
    let mut transfer = profile
        .transfer("copy", "edge", "edge.example", true)
        .expect("transfer");
    transfer.argv.pop();

    let (argv, redacted) = safe_transfer_argv(&profile, &transfer, true);
    assert!(redacted);
    assert_eq!(argv, vec!["<redacted-transfer-argv>"]);
}

#[test]
fn transfer_plan_expands_home_before_checking_source_exists() {
    let absent = "~/spacedeck-source-that-does-not-exist";
    let mut profile = spacedeck::sync::SyncProfile::copy(
        "edge",
        vec!["~/.".to_owned(), absent.to_owned()],
        "edge:~/destination",
    );
    assert_eq!(super::missing_sources(&profile), [absent]);

    // A pull's sources are on the remote host, so nothing local can judge them.
    profile.direction = spacedeck::sync::Direction::Pull;
    assert!(super::missing_sources(&profile).is_empty());
}

fn previewed(
    exit: i32,
    stdout: &str,
    stderr: &str,
    truncated: bool,
) -> spacedeck::sync::TransferOutcome {
    spacedeck::sync::TransferOutcome {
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
    let lines = |outcome: &spacedeck::sync::TransferOutcome| {
        super::preview_lines(outcome, &outcome.deletion_preview())
    };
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
        .map(spacedeck::sync::TransferOutcome::deletion_preview)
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
        spacedeck::contract::ExitCode::PartialFailure
    );
    assert_eq!(
        super::fan_out_code(2, 2),
        spacedeck::contract::ExitCode::TotalFailure
    );
    assert_eq!(
        super::fan_out_code(0, 2),
        spacedeck::contract::ExitCode::Success
    );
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
