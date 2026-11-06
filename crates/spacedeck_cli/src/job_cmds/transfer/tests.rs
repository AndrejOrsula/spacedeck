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
