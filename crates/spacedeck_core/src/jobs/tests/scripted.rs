//! Fleet-wide token and manifest searches over a per-host scripted transport.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

use base64::Engine as _;
use base64::engine::general_purpose;

use crate::inventory::Host;
use crate::job::JobId;
use crate::manifest::ManifestKind;
use crate::token::{
    AuthorityClaim, SubmissionMember, SubmissionOptions, SubmissionRecord, TokenAuthority,
    TokenClaim, TokenOwner,
};
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

use super::super::{JobClient, JobClientError};
use super::{follow_host, follow_probe, legacy_meta_json};
use crate::token;
use std::time::Duration;

/// Answers each host's requests in order from its own queue. A host whose
/// queue is empty, or that has none, is unreachable.
#[derive(Default)]
struct ScriptedFleet {
    replies: Mutex<BTreeMap<String, VecDeque<String>>>,
    calls: Mutex<Vec<String>>,
}

impl ScriptedFleet {
    /// Queues a probe answer followed by `replies` for `host`.
    fn host(self, host: &str, replies: &[&str]) -> Self {
        let mut queue: VecDeque<String> = VecDeque::from([follow_probe().stdout]);
        queue.extend(replies.iter().map(|reply| (*reply).to_owned()));
        self.replies.lock().unwrap().insert(host.to_owned(), queue);
        self
    }

    /// The hosts asked, in order, including failed requests.
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

impl Transport for ScriptedFleet {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.lock().unwrap().push(host.name.clone());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .get_mut(&host.name)
            .and_then(VecDeque::pop_front);
        let name = host.name.clone();
        Box::pin(async move {
            let stdout = reply.ok_or(TransportError::Unreachable {
                host: name,
                message: "scripted host is down".to_owned(),
            })?;
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

fn named(name: &str) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        ..follow_host()
    }
}

/// The fleet `alpha`, `beta`, `gamma`, with the home of `key` first.
fn fleet_with_home(key: &str) -> (Vec<Host>, String, Vec<String>) {
    let hosts = vec![named("alpha"), named("beta"), named("gamma")];
    let home = token::home(key, &hosts).unwrap().name.clone();
    let others = hosts
        .iter()
        .map(|host| host.name.clone())
        .filter(|name| *name != home)
        .collect();
    (hosts, home, others)
}

#[tokio::test]
async fn a_fleetwide_claim_with_no_hosts_wins_without_asking_anyone() {
    let transport = ScriptedFleet::default();
    let client = JobClient::new(&transport);
    let claim = client
        .claim_token_fleetwide(&[], "token", "owner")
        .await
        .unwrap();
    assert_eq!(claim, TokenClaim::Won);
    assert!(transport.calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_pending_home_claim_is_reread_until_the_winner_is_known() {
    let (hosts, home, _) = fleet_with_home("token");
    let transport = ScriptedFleet::default().host(
        &home,
        &[
            "result=pending\n",
            "result=pending\n",
            "result=lost\nowner=winner\n",
        ],
    );
    let client = JobClient::new(&transport);
    let claim = client
        .claim_token_fleetwide(&hosts, "token", "me")
        .await
        .unwrap();
    assert_eq!(
        claim,
        TokenClaim::Lost {
            owner: "winner".to_owned()
        }
    );
    assert_eq!(transport.calls(), vec![home; 4]);
}

#[tokio::test(start_paused = true)]
async fn a_home_claim_that_stays_pending_reports_pending_after_five_rereads() {
    let (hosts, home, _) = fleet_with_home("token");
    let transport = ScriptedFleet::default().host(&home, &["result=pending\n"; 6]);
    let client = JobClient::new(&transport);
    let claim = client
        .claim_token_fleetwide(&hosts, "token", "me")
        .await
        .unwrap();
    assert_eq!(claim, TokenClaim::Pending);
    assert_eq!(transport.calls().len(), 7);
}

#[tokio::test]
async fn an_unreachable_home_sweeps_the_fleet_for_an_earlier_holder() {
    let (hosts, home, others) = fleet_with_home("token");
    let transport = ScriptedFleet::default()
        .host(&others[0], &["result=absent\n"])
        .host(&others[1], &["result=lost\nowner=earlier\n"]);
    let client = JobClient::new(&transport);
    let claim = client
        .claim_token_fleetwide(&hosts, "token", "me")
        .await
        .unwrap();
    assert_eq!(
        claim,
        TokenClaim::Lost {
            owner: "earlier".to_owned()
        }
    );
    assert!(
        transport
            .calls()
            .iter()
            .filter(|name| **name == home)
            .count()
            == 1,
        "the unreachable home is not asked again: {:?}",
        transport.calls()
    );
}

#[tokio::test]
async fn an_unreachable_home_with_no_holder_elsewhere_is_an_error() {
    let (hosts, home, others) = fleet_with_home("token");
    let transport = ScriptedFleet::default()
        .host(&others[0], &["result=absent\n"])
        .host(&others[1], &["result=pending\n"]);
    let client = JobClient::new(&transport);
    let error = client
        .claim_token_fleetwide(&hosts, "token", "me")
        .await
        .unwrap_err();
    assert_eq!(error.host(), Some(home.as_str()), "{error}");
}

/// Every compatibility answer a target can give maps to exactly one claim
/// or one typed protocol refusal.
#[tokio::test]
async fn a_legacy_token_answer_is_parsed_strictly() {
    let pending = Ok(TokenClaim::Pending);
    let cases: [(&str, Result<TokenClaim, &str>); 11] = [
        ("", pending.clone()),
        ("result=absent\n", pending.clone()),
        ("result=pending\n", pending),
        ("result=won\n", Ok(TokenClaim::Won)),
        (
            "owner=someone\nresult=lost\n",
            Ok(TokenClaim::Lost {
                owner: "someone".to_owned(),
            }),
        ),
        ("garbage\n", Err("malformed line")),
        ("result=won\nresult=won\n", Err("duplicate or unknown")),
        ("color=blue\n", Err("duplicate or unknown")),
        ("result=lost\n", Err("has no owner")),
        (
            "result=won\nowner=someone\n",
            Err("invalid result or owner"),
        ),
        (
            "result=lost\nowner=../escape\n",
            Err("single ASCII path component"),
        ),
    ];
    for (reply, expected) in cases {
        let transport = ScriptedFleet::default().host("edge", &[reply]);
        let client = JobClient::new(&transport);
        let answer = client.lookup_token(&follow_host(), "digest").await;
        match (answer, expected) {
            (Ok(claim), Ok(expected)) => assert_eq!(claim, expected, "{reply:?}"),
            (Err(error), Err(fragment)) => {
                assert!(error.to_string().contains(fragment), "{reply:?}: {error}");
            }
            (answer, expected) => panic!("{reply:?}: got {answer:?}, expected {expected:?}"),
        }
    }
}

#[tokio::test]
async fn a_token_lookup_refuses_a_digest_that_is_not_one_path_component() {
    let transport = ScriptedFleet::default();
    let client = JobClient::new(&transport);
    let error = client
        .lookup_token(&follow_host(), "../digest")
        .await
        .unwrap_err();
    assert!(matches!(error, JobClientError::Authority(_)), "{error:?}");
    assert!(transport.calls().is_empty());
}

fn found(text: &str) -> String {
    format!(
        "result=found\ndata={}\n",
        general_purpose::STANDARD.encode(text)
    )
}

#[tokio::test]
async fn a_manifest_is_found_on_its_home_first() {
    let (hosts, home, _) = fleet_with_home("sweep");
    let reply = found("on home");
    let transport = ScriptedFleet::default().host(&home, &[&reply]);
    let client = JobClient::new(&transport);
    let manifest = client
        .find_manifest(&hosts, "sweep")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (manifest.host, manifest.text),
        (home.clone(), "on home".to_owned())
    );
    assert_eq!(transport.calls(), vec![home; 2]);
}

/// A manifest stored under an older inventory lives off its current home,
/// and an unreachable or empty host is simply not where it was found.
#[tokio::test]
async fn a_manifest_off_its_home_is_found_by_the_sweep() {
    let (hosts, home, others) = fleet_with_home("sweep");
    let reply = found("elsewhere");
    let transport = ScriptedFleet::default()
        .host(&home, &["result=absent\n"])
        .host(&others[1], &[&reply]);
    let client = JobClient::new(&transport);
    let manifest = client
        .find_manifest(&hosts, "sweep")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (manifest.host, manifest.text),
        (others[1].clone(), "elsewhere".to_owned())
    );

    let transport = ScriptedFleet::default().host(&home, &["result=absent\n"]);
    let client = JobClient::new(&transport);
    assert!(
        client
            .find_manifest(&hosts, "sweep")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(transport.calls().len(), 4, "{:?}", transport.calls());
}

#[tokio::test]
async fn a_strict_manifest_search_accepts_identical_copies_and_refuses_divergent_ones() {
    let (hosts, home, others) = fleet_with_home("sweep");
    let same = found("one text");
    let transport = ScriptedFleet::default()
        .host(&home, &[&same])
        .host(&others[0], &["result=absent\n"])
        .host(&others[1], &[&same]);
    let client = JobClient::new(&transport);
    let manifest = client
        .find_manifest_strict(&hosts, "sweep", Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (manifest.host, manifest.text),
        (home.clone(), "one text".to_owned())
    );

    let other = found("another text");
    let transport = ScriptedFleet::default()
        .host(&home, &["result=absent\n"])
        .host(&others[0], &[&same])
        .host(&others[1], &[&other]);
    let client = JobClient::new(&transport);
    let error = client
        .find_manifest_strict(&hosts, "sweep", Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(error.host(), Some(others[1].as_str()), "{error}");
    assert!(
        error
            .to_string()
            .contains(&format!("copy on host {:?}", others[0])),
        "{error}"
    );
}

#[tokio::test]
async fn a_strict_manifest_search_fails_on_any_unreadable_host() {
    let (hosts, home, others) = fleet_with_home("sweep");
    let transport = ScriptedFleet::default()
        .host(&home, &["result=absent\n"])
        .host(&others[0], &["result=absent\n"]);
    let client = JobClient::new(&transport);
    let error = client
        .find_manifest_strict(&hosts, "sweep", Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(error.host(), Some(others[1].as_str()), "{error}");
}

fn manifest_meta(id: &str, manifest: &str) -> String {
    let mut meta: serde_json::Value = serde_json::from_str(&legacy_meta_json(id)).unwrap();
    meta["manifest_id"] = serde_json::json!(manifest);
    meta.to_string()
}

/// The lenient listing keeps this manifest's jobs, skips another
/// manifest's, an unreadable record, and an unreachable host.
#[tokio::test]
async fn a_manifest_listing_keeps_only_its_own_readable_jobs() {
    let ours = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
    let theirs = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
    let broken = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEC").unwrap();
    let poll = format!(
        "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\n\
         job\t{ours}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
         job\t{theirs}\texited:0\t\tno,no\t\tother\t\tno\t\tliveness=ok\n\
         job\t{broken}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
         poll_complete\t3\n"
    );
    let ours_meta = manifest_meta(ours.as_str(), "sweep");
    let theirs_meta = manifest_meta(theirs.as_str(), "other");
    let transport =
        ScriptedFleet::default().host("alpha", &[&poll, &ours_meta, &theirs_meta, "not json"]);
    let client = JobClient::new(&transport);
    let hosts = [named("alpha"), named("beta")];
    let jobs = client.jobs_of_manifest(&hosts, "sweep").await.unwrap();
    let found: Vec<_> = jobs
        .iter()
        .map(|job| (job.host.as_str(), &job.meta.job_id))
        .collect();
    assert_eq!(found, [("alpha", &ours)], "{jobs:?}");
    assert_eq!(
        transport.calls(),
        ["alpha", "alpha", "alpha", "alpha", "alpha", "beta"]
    );
}

const MACHINE_ID: &str = "0ba87995b8474f18aa3247f3398085f8";

/// Queues, for each reply, the fresh authority probe that precedes it.
fn authority_fleet(python3: bool, replies: &[&str]) -> ScriptedFleet {
    let probe = format!(
        "{}has_python3={}\n",
        follow_probe().stdout,
        if python3 { "yes" } else { "no" }
    );
    let queue = replies
        .iter()
        .flat_map(|reply| [probe.clone(), (*reply).to_owned()])
        .collect();
    let fleet = ScriptedFleet::default();
    fleet
        .replies
        .lock()
        .unwrap()
        .insert("edge".to_owned(), queue);
    fleet
}

fn submission_record() -> SubmissionRecord {
    SubmissionRecord::try_new(
        "a".repeat(64),
        "manifest",
        ManifestKind::Matrix,
        "b".repeat(64),
        1,
        SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: false,
            max_parallel: 1,
            max_tenants: None,
            retention_days: 1,
            log_cap_bytes: 1,
            env_passthrough: Vec::new(),
        },
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap()
}

/// Stores `record` over itself on a scripted authority answering `reply`.
async fn store_against(python3: bool, reply: &str) -> Result<(), JobClientError> {
    let transport = authority_fleet(python3, &[reply]);
    let client = JobClient::new(&transport);
    let authority = TokenAuthority::try_new("edge", MACHINE_ID, "records").unwrap();
    let owner = TokenOwner::try_new("owner", Some(&"c".repeat(64))).unwrap();
    let record = submission_record();
    client
        .store_submission_record_cas(
            &authority,
            &[follow_host()],
            "token",
            &owner,
            &record,
            &record,
        )
        .await
}

/// Every record-store answer maps to success, a typed conflict, a typed
/// outage, or a protocol refusal naming what was wrong.
#[tokio::test]
async fn a_submission_record_store_answer_is_parsed_strictly() {
    let digest = token::submission_record_digest(&submission_record().encode().unwrap());
    let actual = "d".repeat(64);
    let cases = [
        ("result=stored\n".to_owned(), "ok"),
        (
            "result=unavailable\nreason=disk full\n".to_owned(),
            "unavailable: disk full",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\nactual={actual}\n"),
            "conflict",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\nactual=absent\n"),
            "conflict",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\nactual=xyz\n"),
            "invalid digest",
        ),
        (
            "result=cas_mismatch\nexpected=other\nactual=absent\n".to_owned(),
            "invalid digest",
        ),
        (
            "result=cas_mismatch\nreason=x\nactual=absent\n".to_owned(),
            "no expected digest",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\nreason=x\n"),
            "no actual digest",
        ),
        ("nonsense\n".to_owned(), "malformed line"),
        (
            "result=stored\nresult=stored\n".to_owned(),
            "duplicate or unknown",
        ),
        ("color=blue\n".to_owned(), "duplicate or unknown"),
        ("reason=x\n".to_owned(), "no result"),
        (
            "result=stored\nreason=x\n".to_owned(),
            "malformed or incomplete",
        ),
        (
            "result=unavailable\nreason=\n".to_owned(),
            "malformed or incomplete",
        ),
    ];
    for (reply, expected) in cases {
        let answer = store_against(true, &reply).await;
        let described = match &answer {
            Ok(()) => "ok".to_owned(),
            Err(JobClientError::SubmissionRecordConflict { actual: found, .. }) => {
                assert!(*found == actual || found == "absent", "{reply:?}");
                "conflict".to_owned()
            }
            Err(JobClientError::SubmissionRecordUnavailable { message, .. }) => {
                format!("unavailable: {message}")
            }
            Err(JobClientError::SubmissionRecordProtocol { message, .. }) => message.clone(),
            Err(other) => panic!("{reply:?}: unexpected {other:?}"),
        };
        assert!(described.contains(expected), "{reply:?}: {described}");
    }
}

#[tokio::test]
async fn a_submission_record_store_needs_a_durable_target_and_a_reachable_one() {
    let error = store_against(false, "result=stored\n").await.unwrap_err();
    assert!(
        matches!(&error, JobClientError::SubmissionRecordUnavailable { message, .. }
            if message.contains("has_python3=yes")),
        "{error:?}"
    );

    // The probe answers, the store itself never does.
    let transport = authority_fleet(true, &[]);
    transport
        .replies
        .lock()
        .unwrap()
        .get_mut("edge")
        .unwrap()
        .push_back(format!("{}has_python3=yes\n", follow_probe().stdout));
    let client = JobClient::new(&transport);
    let authority = TokenAuthority::try_new("edge", MACHINE_ID, "records").unwrap();
    let owner = TokenOwner::try_new("owner", Some(&"c".repeat(64))).unwrap();
    let error = client
        .store_submission_record(
            &authority,
            &[follow_host()],
            "token",
            &owner,
            &submission_record(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, JobClientError::SubmissionRecordUnavailable { message, .. }
            if message.contains("scripted host is down")),
        "{error:?}"
    );
}

/// A `cas_mismatch` answer is a conflict only with exactly its two digests,
/// and only when the actual digest is `absent` or 64 hex characters.
#[tokio::test]
async fn a_submission_record_cas_mismatch_needs_exactly_two_well_formed_digests() {
    let digest = token::submission_record_digest(&submission_record().encode().unwrap());
    let cases = [
        (
            format!("result=cas_mismatch\nexpected={digest}\nactual=absent\nreason=x\n"),
            "malformed or incomplete",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\n"),
            "malformed or incomplete",
        ),
        (
            format!(
                "result=cas_mismatch\nexpected={digest}\nactual={}\n",
                "z".repeat(64)
            ),
            "invalid digest",
        ),
        (
            format!("result=cas_mismatch\nexpected={digest}\nactual=abc\n"),
            "invalid digest",
        ),
    ];
    for (reply, expected) in cases {
        let answer = store_against(true, &reply).await;
        assert!(
            matches!(&answer, Err(JobClientError::SubmissionRecordProtocol { message, .. })
                if message.contains(expected)),
            "{reply:?}: {answer:?}"
        );
    }
}

/// Looks a token up on a scripted authority answering `reply`, given the
/// echoed identity lines of the token `token`.
async fn lookup_against(reply: &dyn Fn(&str) -> String) -> Result<AuthorityClaim, JobClientError> {
    let authority = TokenAuthority::try_new("edge", MACHINE_ID, "records").unwrap();
    let identity = authority.token("token").unwrap();
    let echoed = format!(
        "protocol={}\ndigest_version={}\nnamespace={}\n",
        identity.protocol, identity.digest_version, identity.namespace
    );
    let transport = authority_fleet(
        true,
        &[&reply(&format!("{echoed}digest={}\n", identity.digest))],
    );
    JobClient::new(&transport)
        .lookup_token_with_authority(&authority, &[follow_host()], "token", &"c".repeat(64))
        .await
}

#[track_caller]
fn assert_token_refusal(answer: &Result<AuthorityClaim, JobClientError>, expected: &str) {
    assert!(
        matches!(answer, Err(JobClientError::TokenProtocol { message, .. }) if message == expected),
        "{answer:?}"
    );
}

/// An authority answer must echo the requested token identity and carry
/// exactly the fields its result allows.
#[tokio::test]
async fn an_authority_claim_answer_echoes_the_identity_with_exact_fields() {
    let absent = lookup_against(&|identity| format!("{identity}result=absent\n")).await;
    assert!(matches!(absent, Ok(AuthorityClaim::Absent)), "{absent:?}");
    let changed_digest = lookup_against(&|identity| {
        format!("{}result=absent\n", identity.replace("digest=", "digest=0"))
    })
    .await;
    assert_token_refusal(
        &changed_digest,
        "response identity does not match the requested authority token",
    );
    let extra_field =
        lookup_against(&|identity| format!("{identity}result=absent\nreason=extra\n")).await;
    assert_token_refusal(&extra_field, "absent response has an unexpected field");
}
