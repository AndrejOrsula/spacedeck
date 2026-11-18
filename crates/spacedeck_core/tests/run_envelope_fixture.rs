//! The `spacedeck/v1` run envelope: the checked-in fixtures are the
//! bytes the public wire types serialize to, so a consumer that pins them by
//! commit and SHA-256 (program rules 2 and 3) parses what spacedeck emits.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::fs;
use std::path::Path;

use spacedeck_core::contract::{Envelope, HostResult};
use std::env;

/// Rewrites both fixtures from the wire types instead of comparing them; the
/// environment generator reads the literal at the `var_os` call.
const UPDATE: &str = "SPACEDECK_UPDATE_RUN_ENVELOPE_V1";

/// Every per-host shape a consumer meets in an ordinary answer: success with
/// both streams, a non-zero exit with neither, and an unreachable host with
/// its error and retry hint.
fn lossless() -> Envelope {
    let mut success = HostResult::ok("queue1", 0, "ready\n".to_owned(), 17);
    "notice\n".clone_into(&mut success.stderr);

    let failure = HostResult::ok("queue2", 7, String::new(), 23);

    let mut unreachable = HostResult::unreachable("queue3", "connection timed out", 5_000);
    unreachable.retryable = Some(true);

    Envelope::new("run", vec![success, failure, unreachable])
}

/// A host whose output passed its share of the transport ceiling: the
/// executor appends the truncation marker to stderr, and the envelope
/// recognises it and sets the additive `output_truncated` flag.
fn truncated() -> Envelope {
    let mut host = HostResult::ok("queue1", 0, "partial\n".to_owned(), 41);
    "spacedeck: output passed 33554432 bytes and was truncated\n".clone_into(&mut host.stderr);
    Envelope::new("run", vec![host])
}

fn check(name: &str, envelope: &Envelope) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let actual = format!(
        "{}\n",
        serde_json::to_string_pretty(envelope).expect("serialize run envelope")
    );
    if env::var_os("SPACEDECK_UPDATE_RUN_ENVELOPE_V1").is_some_and(|value| value == "1") {
        fs::write(&path, &actual).expect("rewrite run envelope fixture");
        return;
    }
    let expected = fs::read_to_string(&path).expect("read run envelope fixture");
    assert_eq!(
        actual, expected,
        "{name} changed; within v1 a change must be additive (program rule 2). \
         Set {UPDATE}=1 to rewrite it, then hand the consumers the new commit and SHA-256"
    );
    let parsed: Envelope = serde_json::from_str(&expected).expect("fixture parses as an envelope");
    assert_eq!(
        &parsed, envelope,
        "{name} round-trips through the wire types"
    );
}

#[test]
fn xc14_lossless_run_envelope_matches_its_fixture() {
    let envelope = lossless();
    assert!(!envelope.ok);
    assert!(!envelope.output_truncated);
    check("run_envelope_v1.json", &envelope);
}

#[test]
fn xc14_truncated_run_envelope_matches_its_fixture() {
    let envelope = truncated();
    assert!(envelope.ok);
    assert!(
        envelope.output_truncated,
        "the stderr marker sets the envelope flag"
    );
    check("run_envelope_v1_truncated.json", &envelope);
}
