//! A positional colon verb must not silently ignore words beyond its arity.
//!
//! `:cancel <id> typo` used to open a cancellation confirmation for `<id>`
//! and drop `typo`; a command line that accepts a word and does nothing with
//! it is worse than one that refuses it.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck_tui::{App, Effect};

const JOB: &str = "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0";

fn parse(line: &str) -> Result<Effect, String> {
    App::parse_command(
        &line
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
    )
}

fn assert_refused(line: &str, verb: &str, extra: &str) {
    let error = parse(line).expect_err(line);
    assert!(error.contains(verb), "{line}: {error}");
    assert!(error.contains(extra), "{line}: {error}");
    assert!(error.contains(":help"), "{line}: {error}");
}

/// Each verb at its documented arity, with every option it documents.
fn valid_lines() -> Vec<String> {
    vec![
        "ping".to_owned(),
        "ping nova".to_owned(),
        format!("job {JOB}"),
        format!("cancel {JOB}"),
        "sync push-code".to_owned(),
        "sync push-code --on @lab".to_owned(),
        "sync --on @lab push-code".to_owned(),
        "resume sweep".to_owned(),
        "resume sweep --on @work --run-id first".to_owned(),
        "resume --run-id first sweep --on @work".to_owned(),
        "shell fieldnode".to_owned(),
        "submit sweep.toml".to_owned(),
        "submit sweep.toml --on @work".to_owned(),
    ]
}

#[test]
fn positional_verbs_accept_their_documented_arity() {
    for line in valid_lines() {
        assert!(parse(&line).is_ok(), "{line}: {:?}", parse(&line));
    }
    assert_eq!(
        parse(&format!("cancel {JOB}")).unwrap(),
        Effect::Confirm {
            plan: format!("cancel {JOB}"),
            then: Box::new(Effect::Cancel {
                job: JOB.to_owned()
            }),
        }
    );
    assert_eq!(
        parse("resume --run-id first sweep --on @work").unwrap(),
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some("first".to_owned()),
            on: Some("@work".to_owned()),
        }
    );
}

#[test]
fn ping_refuses_a_second_host() {
    assert_refused("ping nova typo", "ping", "typo");
    assert_refused("ping nova -- typo", "ping", "--");
    assert_refused("ping -- nova", "ping", "--");
}

#[test]
fn job_refuses_extra_words() {
    assert_refused(&format!("job {JOB} typo"), "job", "typo");
    assert_refused(&format!("job {JOB} -- typo"), "job", "--");
}

#[test]
fn cancel_refuses_extra_words_before_confirming() {
    assert_refused(&format!("cancel {JOB} typo"), "cancel", "typo");
    assert_refused(&format!("cancel {JOB} {JOB}"), "cancel", JOB);
    assert_refused(&format!("cancel {JOB} -- typo"), "cancel", "--");
}

#[test]
fn sync_refuses_extra_words() {
    assert_refused("sync push-code typo", "sync", "typo");
    assert_refused("sync push-code --on @lab typo", "sync", "typo");
    assert_refused("sync push-code -- typo", "sync", "--");
}

#[test]
fn resume_refuses_extra_words() {
    assert_refused("resume sweep typo", "resume", "typo");
    assert_refused("resume sweep --run-id first typo", "resume", "typo");
    assert_refused("resume sweep -- typo", "resume", "--");
}

#[test]
fn shell_refuses_extra_words() {
    assert_refused("shell fieldnode typo", "shell", "typo");
    assert_refused("shell fieldnode -- uptime", "shell", "--");
}

#[test]
fn submit_refuses_extra_words() {
    assert_refused("submit sweep.toml typo", "submit", "typo");
    assert_refused("submit sweep.toml --on @work typo", "submit", "typo");
    assert_refused("submit sweep.toml -- typo", "submit", "--");
}
