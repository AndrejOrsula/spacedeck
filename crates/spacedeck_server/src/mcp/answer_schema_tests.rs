//! R3-S1: answers the tools really build — executed, partial, failed —
//! are instances of the `outputSchema` their tool publishes. A client that
//! validates discards a result that is not, so a field the schema calls
//! required and the answer omits is an answer an agent never sees.

use std::sync::Arc;

use rmcp::handler::server::wrapper::Parameters;
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::transport::LocalTransport;

use super::schema_check::mismatch;

/// Fails with the path of the first mismatch.
fn assert_matches(tool: &str, answer: &serde_json::Value) {
    let schema = super::tool_manifest()
        .into_iter()
        .find(|candidate| candidate.name == tool)
        .and_then(|candidate| candidate.output_schema)
        .unwrap_or_else(|| panic!("{tool} publishes no outputSchema"));
    let schema = serde_json::Value::Object((*schema).clone());
    if let Some(reason) = mismatch(&schema, &schema, answer, "$") {
        panic!("{tool}: {reason}\n{answer}");
    }
}

fn args<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Parameters<T> {
    Parameters(serde_json::from_value(value).unwrap())
}

/// One host that runs commands on this machine and one that never
/// answers, with an audit log so a run can be replayed.
fn deck(name: &str) -> (super::Spacedeck, std::path::PathBuf) {
    let base = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-answer-schema-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let text = format!(
        "[hosts.h1]\naddr = \"h1\"\nstate_root = {:?}\n\n[hosts.down]\naddr = \"down\"\n",
        base.join("h1").to_string_lossy()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let deck = super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new().with_unreachable("down")),
        PlanStore::at(base.join("plans")),
        Some(AuditLog::at(base.join("audit.jsonl"))),
        None,
        None,
    );
    (deck, base)
}

#[tokio::test]
async fn executed_answers_match_the_schema_their_tool_publishes() {
    let (deck, base) = deck("executed");

    // Executed runs: one that succeeded with nothing on stderr, one that
    // failed and said why, and one whose host never answered.
    for (hosts, command) in [
        ("h1", serde_json::json!(["true"])),
        (
            "h1",
            serde_json::json!(["sh", "-c", "echo oops >&2; exit 3"]),
        ),
        ("down", serde_json::json!(["true"])),
    ] {
        let answer = deck
            .run(args(
                serde_json::json!({"hosts": hosts, "command": command}),
            ))
            .await
            .unwrap()
            .0;
        let json = serde_json::to_value(&answer).unwrap();
        assert!(json.get("folded").is_some(), "the run executed: {json}");
        assert_matches("run", &json);
    }

    // The first run, replayed and executed.
    let history = deck
        .history(args(serde_json::json!({"all_actors": true})))
        .await
        .unwrap()
        .0;
    let history = serde_json::to_value(&history).unwrap();
    assert_matches("history", &history);
    let record = history["records"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|record| record["action"] == "run")
        .and_then(|record| record["id"].as_str())
        .expect("a run record")
        .to_owned();
    let replay = deck
        .replay(args(
            serde_json::json!({"record_id": record, "hosts": "h1"}),
        ))
        .await
        .unwrap()
        .0;
    let replay = serde_json::to_value(&replay).unwrap();
    assert!(
        replay.get("folded").is_some(),
        "the replay executed: {replay}"
    );
    assert_matches("replay", &replay);

    // Listings: answered, and answered by no host (the `isError` shape).
    for hosts in ["h1,down", "down"] {
        let listing = deck
            .job_status(args(serde_json::json!({"hosts": hosts})))
            .await
            .unwrap()
            .0;
        assert_matches("job_status", &serde_json::to_value(&listing).unwrap());
        let sessions = deck
            .list_sessions(args(serde_json::json!({"hosts": hosts})))
            .await
            .unwrap()
            .0;
        assert_matches("list_sessions", &serde_json::to_value(&sessions).unwrap());
    }
    let ping = deck
        .ping(args(serde_json::json!({"hosts": "h1,down"})))
        .await
        .unwrap()
        .0;
    assert_matches("ping", &serde_json::to_value(&ping).unwrap());
    let plans = deck
        .plans_list(Parameters(super::NoArgs {}))
        .await
        .unwrap()
        .0;
    assert_matches("plans_list", &serde_json::to_value(&plans).unwrap());
    let plan = deck
        .run(args(
            serde_json::json!({"hosts": "h1", "command": ["true"], "plan": true}),
        ))
        .await
        .unwrap()
        .0;
    assert_matches("run", &serde_json::to_value(&plan).unwrap());

    let _ = std::fs::remove_dir_all(base);
}

/// A partial cancel, as the tool's own answer builder makes it: rows
/// collected and a host that could not be asked.
#[tokio::test]
async fn a_partial_cancel_matches_its_schema() {
    let (_deck, base) = deck("cancel");
    let partial = super::cancel_answer(
        Vec::new(),
        vec![crate::answers::CancelUnreachable {
            host: "down".to_owned(),
            error: "could not reach down".to_owned(),
            retryable: true,
        }],
    );
    assert_matches("job_cancel", &serde_json::to_value(&partial).unwrap());
    let _ = std::fs::remove_dir_all(base);
}

/// The static half of R3-S1: a field that is omitted when empty must also
/// have a `default`, or `schemars` publishes it as required. `Option`
/// fields are never required, so only the others are checked.
#[test]
fn no_answer_field_is_skipped_without_a_default() {
    for (file, source) in [
        ("answers.rs", include_str!("../answers.rs")),
        ("watch.rs", include_str!("../watch.rs")),
        ("workflow.rs", include_str!("../workflow.rs")),
    ] {
        let lines: Vec<&str> = source.lines().collect();
        for (index, line) in lines.iter().enumerate() {
            let attribute = line.trim_start().starts_with("#[serde(");
            if !attribute || !line.contains("skip_serializing_if") || line.contains("default") {
                continue;
            }
            let field = lines[index + 1..]
                .iter()
                .map(|line| line.trim())
                .find(|line| !line.starts_with('#') && !line.starts_with("//"))
                .unwrap_or_default();
            assert!(
                field.contains(": Option<"),
                "{file}:{}: `{field}` is skipped when empty but has no default",
                index + 1
            );
        }
    }
}

/// Sync and transfer rows for each outcome. The transfers themselves run
/// the system `rsync` over `ssh`, which these tests may not reach a host
/// with, so the rows are built by the same helpers the tools use.
#[test]
fn sync_and_transfer_answers_match_their_schemas() {
    let outcome = |exit: i32, stderr: &str| spacedeck::sync::TransferOutcome {
        host: "a".to_owned(),
        exit,
        stdout: String::new(),
        stderr: stderr.to_owned(),
        verify_exit: None,
        truncated: false,
    };
    let outcomes = [
        outcome(0, ""),
        outcome(23, "rsync: some files vanished"),
        outcome(255, "ssh: connect to host a port 22: Connection refused\n"),
    ];
    let results: Vec<crate::answers::SyncResult> = outcomes
        .iter()
        .map(|outcome| {
            let (status, error, retryable) = super::transfer_verdict(outcome);
            crate::answers::SyncResult {
                host: outcome.host.clone(),
                ok: outcome.ok(),
                status,
                error,
                retryable,
                exit: outcome.exit,
                files: outcome.files_transferred(),
                truncated: outcome.truncated,
            }
        })
        .collect();
    let summary = super::sync_counts(&outcomes);
    let sync = crate::answers::Gated::Done(crate::answers::Sync {
        schema: crate::answers::schema(),
        ok: summary.failed == 0,
        profile: "dots".to_owned(),
        direction: "push".to_owned(),
        hosts: vec!["a".to_owned()],
        results,
        summary,
    });
    assert_matches("sync", &serde_json::to_value(&sync).unwrap());
    let transfers = crate::answers::Gated::Done(crate::answers::Transfers {
        schema: crate::answers::schema(),
        ok: false,
        direction: "push".to_owned(),
        transfers: outcomes
            .iter()
            .map(|outcome| {
                let (status, error, retryable) = super::transfer_verdict(outcome);
                crate::answers::TransferResult {
                    host: outcome.host.clone(),
                    ok: outcome.ok(),
                    status,
                    error,
                    retryable,
                    exit: outcome.exit,
                    files: outcome.files_transferred(),
                    truncated: outcome.truncated,
                    destination: "/tmp/x".to_owned(),
                }
            })
            .collect(),
    });
    assert_matches("copy", &serde_json::to_value(&transfers).unwrap());
}
