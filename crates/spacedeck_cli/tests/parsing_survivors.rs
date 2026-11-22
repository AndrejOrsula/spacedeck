//! Public command-line parsing regressions for run flags after the host set.

#![allow(clippy::expect_used, clippy::panic)]

use spacedeck_cli::{parse_from, run_payload};

#[test]
fn a_value_flag_cannot_consume_the_only_command() {
    let cli = parse_from(["spacedeck", "run", "nas", "--timeout", "uptime"]).expect("line parses");
    let refusal = run_payload(&cli)
        .expect("run command")
        .expect_err("timeout value is not a command");

    assert!(refusal.contains("--timeout took \"uptime\""), "{refusal}");
}

#[test]
fn a_switch_at_the_end_does_not_count_as_a_value_consuming_the_command() {
    let cli = parse_from(["spacedeck", "run", "nas", "--json"]).expect("line parses");
    let refusal = run_payload(&cli)
        .expect("run command")
        .expect_err("there is no command");

    assert!(refusal.contains("nothing to run"), "{refusal}");
    assert!(!refusal.contains("took"), "{refusal}");
}

/// Earlier value flags do not shift how a final value flag is diagnosed.
#[test]
fn a_prior_run_value_flag_keeps_value_flag_accounting_aligned() {
    let cli = parse_from([
        "spacedeck",
        "run",
        "nas",
        "--max-concurrent",
        "2",
        "--timeout",
        "uptime",
    ])
    .expect("line parses");
    let refusal = run_payload(&cli)
        .expect("run command")
        .expect_err("timeout value is not a command");

    assert!(refusal.contains("--timeout took \"uptime\""), "{refusal}");
}
