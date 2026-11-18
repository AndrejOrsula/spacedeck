//! Regression coverage for read-only legacy token authority scans.

#![cfg(feature = "system")]
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::type_complexity,
    clippy::unwrap_used
)]
#![allow(missing_docs)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Mutex;

use spacedeck_core::inventory::Host;
use spacedeck_core::jobs::JobClient;
use spacedeck_core::token::{LegacyScan, TokenAuthority};
use spacedeck_core::token_migration::{
    LEGACY_SCAN_PROTOCOL, LegacyScanError, MAX_LEGACY_SCAN_ITEMS,
};
use spacedeck_core::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_core::{token, token_migration};

#[derive(Clone)]
enum ScanReply {
    Output(ExecOutcome),
    Error(TransportError),
}

struct ScriptedTransport {
    responses: BTreeMap<String, ScanReply>,
    calls: Mutex<BTreeMap<String, usize>>,
}

impl ScriptedTransport {
    fn new(responses: impl IntoIterator<Item = (String, ScanReply)>) -> Self {
        Self {
            responses: responses.into_iter().collect(),
            calls: Mutex::new(BTreeMap::new()),
        }
    }

    fn one(reply: ScanReply) -> Self {
        Self::new([("authority".to_owned(), reply)])
    }

    fn calls_for(&self, name: &str) -> usize {
        self.calls
            .lock()
            .expect("calls lock")
            .get(name)
            .copied()
            .unwrap_or_default()
    }
}

impl Transport for ScriptedTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let call = {
            let mut calls = self.calls.lock().expect("calls lock");
            let call = calls.entry(host_name.clone()).or_default();
            let index = *call;
            *call += 1;
            index
        };
        let reply = self.responses.get(&host_name).cloned().unwrap_or_else(|| {
            ScanReply::Error(TransportError::Unreachable {
                host: host_name.clone(),
                message: "no scripted reply".to_owned(),
            })
        });
        Box::pin(async move {
            if call == 0 {
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: capability_answer(&host_name),
                    stderr: String::new(),
                    truncated: false,
                });
            }
            match reply {
                ScanReply::Output(outcome) => Ok(outcome),
                ScanReply::Error(error) => Err(error),
            }
        })
    }
}

fn host(name: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: format!("{name}.example.test"),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some("/tmp/spacedeck-token-migration".to_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn capability_answer(name: &str) -> String {
    format!(
        "uname=Linux x86_64\n\
         host={name}\n\
         sh=yes\n\
         setsid=yes\n\
         setsid_wait=yes\n\
         base64=-d\n\
         sha256=sha256sum\n\
         proc=yes\n\
         has_python3=yes\n\
         machine_id=machine-{name}\n\
         boot_id=boot-{name}\n\
         path=/usr/bin:/bin\n\
         home=/tmp\n"
    )
}

fn output(stdout: &str) -> ScanReply {
    ScanReply::Output(ExecOutcome {
        exit: Some(0),
        stdout: stdout.to_owned(),
        stderr: String::new(),
        truncated: false,
    })
}

fn scan_output(records: &[&str]) -> String {
    let mut output = format!("protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\n");
    for record in records {
        output.push_str(record);
        output.push('\n');
    }
    let claims = records
        .iter()
        .filter(|record| record.starts_with("claim\t"))
        .count();
    writeln!(output, "complete\tcount={claims}").expect("completion footer");
    output
}

async fn scan_one(reply: ScanReply) -> Result<LegacyScan, LegacyScanError> {
    let transport = ScriptedTransport::one(reply);
    let client = JobClient::new(&transport);
    token_migration::scan_legacy_authorities(&client, &[host("authority")], "fleet-v1").await
}

#[tokio::test]
async fn scans_every_declared_authority_and_preserves_conflicting_claims() {
    let transport = ScriptedTransport::new([
        (
            "authority-a".to_owned(),
            output(&scan_output(&["claim\tdigest=shared\towner=owner-a"])),
        ),
        (
            "authority-b".to_owned(),
            output(&scan_output(&["claim\tdigest=shared\towner=owner-b"])),
        ),
    ]);
    let client = JobClient::new(&transport);
    let scan = token_migration::scan_legacy_authorities(
        &client,
        &[host("authority-a"), host("authority-b")],
        "fleet-v1",
    )
    .await
    .expect("complete scan");

    assert_eq!(scan.scanned_authorities.len(), 2);
    assert_eq!(scan.claims.len(), 2);
    assert_eq!(transport.calls_for("authority-a"), 2);
    assert_eq!(transport.calls_for("authority-b"), 2);

    let plan = token::plan_legacy_migration_from_scan(
        TokenAuthority {
            locator: "authority-a".to_owned(),
            machine_id: "machine-authority-a".to_owned(),
            namespace: "fleet-v1".to_owned(),
        },
        &["authority-a".to_owned(), "authority-b".to_owned()],
        &scan,
        true,
    )
    .expect("plan from complete scan");
    assert!(plan.claims.is_empty());
    assert_eq!(plan.conflicts.len(), 1);
    assert!(!plan.ready_to_cutover);
}

#[tokio::test]
async fn an_existing_empty_root_is_valid_evidence() {
    let transport = ScriptedTransport::one(output(&format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\ncomplete\tcount=0\n"
    )));
    let client = JobClient::new(&transport);
    let scan = token_migration::scan_legacy_authorities(&client, &[host("authority")], "fleet-v1")
        .await
        .expect("empty root scan");

    assert!(scan.claims.is_empty());
    assert!(scan.scanned_authorities.contains("authority"));
}

#[tokio::test]
async fn missing_root_is_refused_as_incomplete_evidence() {
    let error = scan_one(output(&format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=missing\n"
    )))
    .await
    .expect_err("missing root accepted");
    assert!(matches!(error, LegacyScanError::MissingTokenRoot { .. }));
}

#[tokio::test]
async fn incomplete_inventory_is_refused_before_any_probe() {
    let transport = ScriptedTransport::one(output(&scan_output(&[])));
    let client = JobClient::new(&transport);
    let error = token_migration::scan_legacy_authorities(&client, &[], "fleet-v1")
        .await
        .expect_err("empty authority inventory accepted");
    assert!(matches!(error, LegacyScanError::NoAuthorities));
    assert_eq!(transport.calls_for("authority"), 0);

    let error = token_migration::scan_legacy_authorities(
        &client,
        &[host("authority"), host("authority")],
        "fleet-v1",
    )
    .await
    .expect_err("duplicate authority inventory accepted");
    assert!(matches!(error, LegacyScanError::DuplicateAuthority { .. }));
    assert_eq!(transport.calls_for("authority"), 0);
}

#[tokio::test]
async fn ambiguous_mixed_and_path_anomalous_records_fail_closed() {
    let cases: &[(&str, fn(&LegacyScanError) -> bool)] = &[
        (
            "ambiguous\tdigest=shared\towners=owner-a,owner-b",
            |error| matches!(error, LegacyScanError::AmbiguousClaim { .. }),
        ),
        ("mixed\tdigest=shared\tmarker=owner", |error| {
            matches!(error, LegacyScanError::MixedVersion { .. })
        }),
        (
            "anomaly\tkind=owner_directory_unreadable\tname=hex:7368617265642f6f776e6572",
            |error| matches!(error, LegacyScanError::PathAnomaly { .. }),
        ),
        ("anomaly\tkind=opaque_digest\tname=../../token", |error| {
            matches!(error, LegacyScanError::PathAnomaly { .. })
        }),
    ];
    for (record, expected) in cases {
        let error = scan_one(output(&scan_output(&[record])))
            .await
            .expect_err("unsafe legacy record accepted");
        assert!(expected(&error), "unexpected error: {error:?}");
    }
}

#[tokio::test]
async fn unavailable_failed_truncated_and_malformed_responses_are_explicit() {
    let error = scan_one(ScanReply::Error(TransportError::Unreachable {
        host: "authority".to_owned(),
        message: "offline".to_owned(),
    }))
    .await
    .expect_err("unavailable authority accepted");
    assert!(matches!(
        error,
        LegacyScanError::AuthorityUnavailable { .. }
    ));

    let error = scan_one(ScanReply::Output(ExecOutcome {
        exit: Some(17),
        stdout: String::new(),
        stderr: "permission denied".to_owned(),
        truncated: false,
    }))
    .await
    .expect_err("failed scan accepted");
    assert!(matches!(error, LegacyScanError::ReadFailed { .. }));

    let error = scan_one(ScanReply::Output(ExecOutcome {
        exit: Some(0),
        stdout: String::new(),
        stderr: String::new(),
        truncated: true,
    }))
    .await
    .expect_err("truncated scan accepted");
    assert!(matches!(error, LegacyScanError::OutputTruncated { .. }));

    let error = scan_one(output("protocol=wrong\nresult=ok\n"))
        .await
        .expect_err("malformed scan accepted");
    assert!(matches!(error, LegacyScanError::MalformedResponse { .. }));

    let error = scan_one(output(&format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\noverflow\tkind=entry_limit\n"
    )))
    .await
    .expect_err("unbounded scan accepted");
    assert!(matches!(error, LegacyScanError::EntryLimit { .. }));
}

#[tokio::test]
async fn a_scan_without_completion_or_with_trailing_records_is_refused() {
    let prefix =
        format!("protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\nclaim\tdigest=one\towner=owner\n");
    let error = scan_one(output(&prefix))
        .await
        .expect_err("prefix-only scan accepted");
    assert!(matches!(error, LegacyScanError::MalformedResponse { .. }));

    let duplicate = format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\ncomplete\tcount=0\ncomplete\tcount=0\n"
    );
    let error = scan_one(output(&duplicate))
        .await
        .expect_err("duplicate completion accepted");
    assert!(matches!(error, LegacyScanError::MalformedResponse { .. }));

    let trailing = format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\ncomplete\tcount=0\nclaim\tdigest=one\towner=owner\n"
    );
    let error = scan_one(output(&trailing))
        .await
        .expect_err("trailing record accepted");
    assert!(matches!(error, LegacyScanError::MalformedResponse { .. }));

    let mismatch = format!(
        "protocol={LEGACY_SCAN_PROTOCOL}\nresult=ok\nclaim\tdigest=one\towner=owner\ncomplete\tcount=0\n"
    );
    let error = scan_one(output(&mismatch))
        .await
        .expect_err("completion count mismatch accepted");
    assert!(matches!(error, LegacyScanError::MalformedResponse { .. }));
}

#[tokio::test]
async fn authority_and_claim_evidence_have_an_aggregate_bound() {
    let transport = ScriptedTransport::one(output(&scan_output(&[])));
    let client = JobClient::new(&transport);
    let authorities: Vec<_> = (0..=MAX_LEGACY_SCAN_ITEMS)
        .map(|index| host(&format!("authority-{index}")))
        .collect();
    let error = token_migration::scan_legacy_authorities(&client, &authorities, "fleet-v1")
        .await
        .expect_err("oversized authority inventory accepted");
    assert!(matches!(error, LegacyScanError::AuthorityLimit { .. }));
    assert_eq!(transport.calls_for("authority"), 0);

    let mut records = String::with_capacity(MAX_LEGACY_SCAN_ITEMS * 48);
    writeln!(records, "protocol={LEGACY_SCAN_PROTOCOL}").expect("protocol header");
    writeln!(records, "result=ok").expect("result header");
    for index in 0..MAX_LEGACY_SCAN_ITEMS {
        writeln!(records, "claim\tdigest=digest-{index}\towner=owner-{index}")
            .expect("claim record");
    }
    writeln!(records, "complete\tcount={MAX_LEGACY_SCAN_ITEMS}").expect("completion footer");
    let error = scan_one(output(&records))
        .await
        .expect_err("oversized retained claim evidence accepted");
    assert!(matches!(error, LegacyScanError::EvidenceLimit { .. }));
}
