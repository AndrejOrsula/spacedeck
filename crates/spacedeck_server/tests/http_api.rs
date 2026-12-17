//! The HTTP face, driven through its own router.
//!
//! Everything here stops short of the network on purpose: authorisation, the
//! error shapes, and the confirmation requirement are decided before a single SSH
//! connection is opened, and those are the parts a mistake in would be
//! dangerous rather than merely broken.

#![cfg(feature = "http")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "support/job_diagnostics.rs"]
mod job_diagnostics_fixture;
#[path = "support/log_bounds.rs"]
mod log_bounds_fixture;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use log_bounds_fixture::StoredLogJob;
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::contract::ErrorCode;
use spacedeck::exec::RunOptions;
use spacedeck::job::{JobId, JobStatus, StateRoot};
use spacedeck::listing::JobRecord;
use spacedeck::plan::{Gated, PlanStore, RunApproval};
use spacedeck::render::WireCommand;
use spacedeck::run::RunId;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::token::TokenAuthority;
use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
use spacedeck::usage::UsageCounter;
use spacedeck::{HostTransport, Inventory, contract, jobs, plan, token, transport};
#[cfg(feature = "mcp-http")]
use spacedeck_server::http::McpOrigin;
use spacedeck_server::state::Gate;
use spacedeck_server::{Spacedeck, http};
use std::fs::{DirBuilder, Permissions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};
use std::{env, fs, future, process, time as std_time};
use tokio::net::TcpListener;
use tokio::time;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt as _;

const TOKEN: &str = "correct-horse-battery-staple";
static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

fn private_fixture_dir(name: &str) -> PathBuf {
    let mut temp_root = spacedeck_test_support::scratch_root();
    if !temp_root.is_absolute() {
        temp_root = env::current_dir().unwrap().join(temp_root);
    }
    loop {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let path = temp_root.join(format!(
            "spacedeck-http-fixture-{}-{name}-{serial}",
            process::id()
        ));
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt as _;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => return path,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => panic!(
                "create private fixture directory {}: {error}",
                path.display()
            ),
        }
    }
}

fn private_fixture_subdir(parent: &Path, name: &str) -> PathBuf {
    let path = parent.join(name);
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(&path).unwrap_or_else(|error| {
        panic!(
            "create private fixture directory {}: {error}",
            path.display()
        )
    });
    path
}

#[derive(Clone)]
struct CountingTransport {
    calls: Arc<AtomicUsize>,
}

impl Transport for CountingTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

fn deck(name: &str) -> Spacedeck {
    deck_with_dir(name).0
}

/// A six-host preview fleet plus a private local authority target.
fn deck_with_authority(name: &str) -> Spacedeck {
    let dir = private_fixture_dir(&format!("authority-{name}"));
    let state_root = private_fixture_subdir(&dir, "authority-state");
    let text = format!(
        "[hosts.\"h[1-6]\"]\naddr = \"h[1-6].example\"\ntags = [\"gpu\"]\n\n[hosts.authority]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\n\n[groups]\nwork = [\"h[1-6]\"]\n",
        state_root.display().to_string()
    );
    let (mut config, inventory) = Inventory::from_toml(&text).unwrap();
    config.token_authority = Some(
        TokenAuthority::try_new("authority", local_machine_id(), format!("http-{name}")).unwrap(),
    );
    let transport = HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "spacedeck-fixture".to_owned(),
    ));
    Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
}

/// The identity the capability probe reports for this machine, mirrored so a
/// test can write a job directory where the real state root will look.
fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    let output = Command::new("uname")
        .arg("-n")
        .output()
        .expect("uname target identity");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// A finished job on a local target, with a lifecycle journal of three of its
/// own events, one line nothing can parse, and one line another job wrote.
/// Returns the deck and the job id.
fn stored_job_with_journal(name: &str) -> (Spacedeck, String) {
    const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    const OTHER: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3G";
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-journal-{}-{name}-{}",
        process::id(),
        FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    let target = dir.join("target");
    fs::create_dir_all(&target).unwrap();
    restrict_tree(&dir, &target);
    let text = format!(
        "[hosts.target]\naddr = \"target\"\nstate_root = {:?}\n",
        target.display().to_string()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let id = JobId::parse(JOB).unwrap();
    let root = StateRoot::under(target.to_str().unwrap(), &local_machine_id());
    let job_dir = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&job_dir).unwrap();
    restrict_tree(&dir, &job_dir);
    fs::write(
        job_dir.join("meta.json"),
        serde_json::json!({
            "schema": contract::SCHEMA,
            "job_id": JOB,
            "host": "target",
            "owner": "me",
            "submitted_at": "2026-09-15T00:00:00Z",
            "log_cap_bytes": 0,
        })
        .to_string(),
    )
    .unwrap();
    fs::write(job_dir.join("status"), "exited:3\n").unwrap();
    fs::write(job_dir.join("result_line"), "result: 0.5\n").unwrap();
    let line = |event: &str, job: &str| {
        format!(r#"{{"schema":"spacedeck/lifecycle-v1","event":"{event}","job_id":"{job}"}}"#)
    };
    fs::write(
        job_dir.join("events.jsonl"),
        [
            line("supervisor_started", JOB),
            "this is not json".to_owned(),
            line("payload_started", JOB),
            line("payload_started", OTHER),
            line("status_written", JOB),
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let ring = job_diagnostics_fixture::record(&dir, &job_dir, inventory.get("target").unwrap());
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new()),
        PlanStore::at(dir.join("plans")),
        None,
        None,
        Some(ring),
    );
    (deck, JOB.to_owned())
}

fn counting_deck(name: &str) -> (Spacedeck, Arc<AtomicUsize>) {
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"

[groups]
work = ["h[1-6]"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-expired-{}-{name}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = CountingTransport {
        calls: Arc::clone(&calls),
    };
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir),
        None,
        None,
        None,
    );
    (deck, calls)
}

fn tagged_counting_deck(name: &str) -> (Spacedeck, Arc<AtomicUsize>) {
    let text = r#"
[hosts.h1]
addr = "h1.example"
tags = ["gpu"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-free-{}-{name}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = CountingTransport {
        calls: Arc::clone(&calls),
    };
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir),
        None,
        None,
        None,
    );
    (deck, calls)
}

fn expire_plan(deck: &Spacedeck, token: &str) {
    let path = deck.plans().path().join(format!("{token}.json"));
    let mut stored: serde_json::Value =
        serde_json::from_slice(&fs::read(&path).expect("the preview stored a plan")).unwrap();
    stored["expires_at"] = serde_json::json!(0);
    fs::write(path, serde_json::to_vec(&stored).unwrap()).unwrap();
}

fn deck_with_dir(name: &str) -> (Spacedeck, PathBuf) {
    // Six hosts, so the default autoconfirm limit of two is exceeded and the
    // plan and confirmation check is exercised.
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-http-{}-{name}-{serial}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    // An audit log inside the fixture's own directory, never the operator's.
    // These tests used to reach `AuditLog::discover()` through the constructor
    // and append four records per run to `~/.local/state/spacedeck/audit.jsonl`
    // — a security trail interleaved with six fabricated hosts named `h1`..`h6`.
    (
        Spacedeck::new(
            config,
            inventory,
            SshTransport::from_user_config("nobody".to_owned()),
            PlanStore::at(dir.clone()),
            Some(AuditLog::at(dir.join("audit.jsonl"))),
            None,
        ),
        dir,
    )
}

async fn call(deck: Spacedeck, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = http::router(deck, TOKEN.to_owned())
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, body)
}

/// The read-only token this fixture hands to the phone.
const READONLY: &str = "read-only-and-nothing-else";

/// Drives the router with both tokens configured.
async fn call_two_token(
    deck: Spacedeck,
    request: Request<Body>,
) -> (StatusCode, serde_json::Value) {
    let response =
        http::router_with_tokens(deck, TOKEN.to_owned(), Some(READONLY.to_owned()), None)
            .oneshot(request)
            .await
            .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, body)
}

fn get(path: &str, token: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().uri(path);
    if let Some(token) = token {
        builder = builder.header("Authorization", format!("Bearer {token}"));
    }
    builder.body(Body::empty()).unwrap()
}

/// A JSON POST carrying the token.
fn post(path: &str, body: &serde_json::Value) -> Request<Body> {
    Request::builder()
        .uri(path)
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// Every route the design added, each asked the question it exists to answer.
///
/// One test rather than fourteen: what is being checked is that each route is
/// mounted, takes the shape it advertises, and answers through the same rails
/// the MCP face answers through — and none of them reaches a host, because
/// each is refused or planned before anything is dialled.
#[tokio::test]
async fn every_route_the_cockpit_asks_for_answers_through_the_same_rails() {
    // Read-only, and refused for the same reason the MCP tools refuse: an
    // expression that names nothing is not an empty fleet.
    for path in [
        "/api/v1/free?hosts=%25nosuchtag",
        "/api/v1/ping/nosuchhost",
        "/api/v1/hosts/nosuchhost",
        "/api/v1/config/check?hosts=%25nosuchtag",
        "/api/v1/sessions?hosts=%25nosuchtag",
    ] {
        let (status, body) = call(deck("f2-read"), get(path, Some(TOKEN))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert!(
            body["error"].as_str().is_some_and(|e| e.contains("nosuch")),
            "{path}: {body}"
        );
        // The classification survives the trip through the tool.
        assert!(body["code"].as_str().is_some(), "{path}: {body}");
    }

    // Read-only, and answering from this machine rather than from the fleet.
    for (path, key) in [
        ("/api/v1/history", "records"),
        ("/api/v1/plans", "plans"),
        ("/api/v1/ledger?days=1", "totals"),
        ("/api/v1/doctor?probe=false", "checks"),
    ] {
        let (status, body) = call(deck("f2-local"), get(path, Some(TOKEN))).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert!(!body[key].is_null(), "{path}: {body}");
    }

    // Mutating, and each answering with a plan rather than acting: six hosts
    // against an autoconfirm limit of two.
    for (path, body) in [(
        "/api/v1/submit",
        serde_json::json!({
            "hosts": "@work",
            "idempotency_token": "t1",
            "manifest": "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n",
        }),
    )] {
        let (status, answer) = call(deck("f2-gate"), post(path, &body)).await;
        // Coordinated submissions require an explicit authority even when
        // they would otherwise stop at the approval-plan boundary.
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {answer}");
        assert_eq!(
            answer["run_error"]["kind"], "authority_required",
            "{path}: {answer}"
        );
    }

    // A wake needs a `mac` on every host in the set, and this fixture has
    // none — so the refusal comes before permission checking, by name, and no packet is
    // built for the hosts that do have one.
    let (status, body) = call(
        deck("f2-wake-refusal"),
        post("/api/v1/wake", &serde_json::json!({"hosts": "@work"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("no mac for"))
    );

    // A cancel names a job before it can say which hosts a plan would name, so
    // on a fleet that answers nothing it refuses for want of a job rather than
    // minting a token for an empty set — the same answer the MCP face gives.
    // This id is not one (no `sd-` prefix), so the refusal comes before any
    // host is asked; a valid id on an unanswering fleet is `unreachable`, as
    // `tests/job_lookup.rs` pins.
    let (status, body) = call(
        deck("f2-cancel"),
        post(
            "/api/v1/jobs/01JQZ0000000000000000000/cancel",
            &serde_json::json!({"hosts": "@work"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Placement-capable resume refuses before fleet contact when no run
    // authority is configured.
    let (status, body) = call(
        deck("f2-resume"),
        post(
            "/api/v1/resume",
            &serde_json::json!({"manifest_id": "nosuch", "hosts": "@work"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["run_error"]["kind"], "authority_required", "{body}");

    // Revoking a token that was never minted is not an error: the caller has
    // the outcome it wanted.
    let (status, body) = call(
        deck("f2-revoke"),
        post("/api/v1/plans/nosuchtoken/revoke", &serde_json::json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A sync plan names the profile it cannot find rather than moving files,
    // and a profile that is not there is `not_found`, 404, as the catalog
    // documents.
    let (status, body) = call(
        deck("f2-sync"),
        post(
            "/api/v1/sync",
            &serde_json::json!({"profile": "nosuch", "plan": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "not_found", "{body}");
    assert!(body["error"].as_str().is_some_and(|e| e.contains("nosuch")));
}

#[tokio::test]
async fn http_capabilities_advertise_coordinated_runs() {
    let (status, body) = call(
        deck("coordinated-runs-capability"),
        get("/api/v1/capabilities", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["features"]["coordinated_runs"], true, "{body}");
}

/// The trail says which door was used.
#[tokio::test]
async fn a_route_records_itself_under_the_server_face() {
    // The routes call the MCP face's tools, and a tool that named its own face
    // would file every cockpit action under `mcp`: the trail would say an
    // agent did what a person on a phone did. The face is scoped by whichever
    // one entered, so this is what pins it.
    let deck = deck_with_authority("f2-face");
    let dir = deck.audit_log().unwrap().path().to_path_buf();
    let (status, _) = call(
        deck,
        post(
            "/api/v1/submit",
            &serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "t1",
                "manifest": "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let records: Vec<serde_json::Value> = fs::read_to_string(&dir)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["face"], "server", "{}", records[0]);
    assert_eq!(records[0]["plan_only"], true, "{}", records[0]);
}

/// A six-host counting fleet with an audit trail of its own, so a record
/// made through one route can be replayed through another.
fn recording_counting_deck(name: &str) -> (Spacedeck, PathBuf, Arc<AtomicUsize>) {
    let (config, inventory) = Inventory::from_toml(
        "[hosts.\"h[1-6]\"]\naddr = \"h[1-6].example\"\n\n[groups]\nwork = [\"h[1-6]\"]\n",
    )
    .unwrap();
    let dir = private_fixture_dir(name);
    let audit = dir.join("audit.jsonl");
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
        PlanStore::at(dir),
        Some(AuditLog::at(audit.clone())),
        None,
        None,
    );
    (deck, audit, calls)
}

/// `POST /api/v1/replay` is the MCP `replay` tool over this face: a run made
/// here is replayed from its record, on the record's hosts or a narrowed set,
/// behind the same plan and confirmation check, and the new record names the one it repeats.
/// The read-only token may not replay, and an unknown record is `not_found`.
#[tokio::test]
async fn a_recorded_run_replays_over_http_behind_the_plan_gate() {
    let (deck, audit, calls) = recording_counting_deck("replay");
    let records = || -> Vec<serde_json::Value> {
        fs::read_to_string(&audit)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };

    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/run",
            &serde_json::json!({"hosts": "h1", "command": ["echo", "hi"]}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let original = records()[0]["id"].as_str().unwrap().to_owned();
    let asked = calls.load(Ordering::SeqCst);

    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/replay",
            &serde_json::json!({"record_id": original}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["replay_of"], original.as_str(), "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert!(
        calls.load(Ordering::SeqCst) > asked,
        "the replay ran nothing"
    );
    let replayed = records();
    assert_eq!(replayed.len(), 2, "{replayed:?}");
    assert_eq!(
        replayed[1]["replay_of"],
        original.as_str(),
        "{}",
        replayed[1]
    );
    assert_eq!(replayed[1]["face"], "server", "{}", replayed[1]);
    assert_eq!(replayed[1]["argv"], replayed[0]["argv"], "{}", replayed[1]);

    // Six hosts against an autoconfirm limit of two: a plan, and nothing run.
    let asked = calls.load(Ordering::SeqCst);
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/replay",
            &serde_json::json!({"record_id": original, "hosts": "@work"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["confirmation_required"], true, "{body}");
    assert!(body["plan_token"].as_str().is_some(), "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), asked, "a plan asked a host");

    let request = Request::builder()
        .uri("/api/v1/replay")
        .method("POST")
        .header("Authorization", format!("Bearer {READONLY}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"record_id": original}).to_string(),
        ))
        .unwrap();
    let (status, body) = call_two_token(deck.clone(), request).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        asked,
        "the read-only token ran"
    );

    let (status, body) = call(
        deck,
        post(
            "/api/v1/replay",
            &serde_json::json!({"record_id": "0000nosuch"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "not_found", "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("0000nosuch")),
        "{body}"
    );
}

/// `GET /api/v1/config/check` is the MCP `config_check` tool over this face:
/// one capability report per host of the set, and for a single host exactly
/// what `/api/v1/hosts/{host}` answers. It is a read, so the read-only token
/// reaches the operation rather than a 403.
#[tokio::test]
async fn config_check_reports_every_host_of_a_set_and_matches_host_detail() {
    let (whole, calls) = counting_deck("config-check-set");
    let (status, set) = call(whole, get("/api/v1/config/check?on=%40work", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{set}");
    let names: Vec<&str> = set["hosts"]
        .as_array()
        .expect("a hosts array")
        .iter()
        .filter_map(|row| row["host"].as_str())
        .collect();
    assert_eq!(names, ["h1", "h2", "h3", "h4", "h5", "h6"], "{set}");
    assert!(calls.load(Ordering::SeqCst) > 0, "no host was probed");

    let (one, _) = counting_deck("config-check-one");
    let (status, one) = call(one, get("/api/v1/config/check?hosts=h1", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{one}");
    let (detail, _) = counting_deck("config-check-detail");
    let (status, detail) = call(detail, get("/api/v1/hosts/h1", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(one, detail);

    let (status, body) = call_two_token(
        deck("config-check-readonly"),
        get("/api/v1/config/check?hosts=%25nosuchtag", Some(READONLY)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "matched_nothing", "{body}");
}

#[tokio::test]
async fn doctor_honors_hosts_filter_and_rejects_probe_false_with_hosts() {
    let (status, body) = call(
        deck("doctor-hosts"),
        get("/api/v1/doctor?hosts=h1", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let host_lines: Vec<&str> = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(host_lines, ["host h1"], "{body}");

    let (status, body) = call(
        deck("doctor-on-alias"),
        get("/api/v1/doctor?on=h2", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let host_lines: Vec<&str> = body["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(host_lines, ["host h2"], "{body}");

    let (status, body) = call(
        deck("doctor-conflict"),
        get("/api/v1/doctor?probe=false&hosts=h1", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");

    let no_exec_dir = private_fixture_dir("doctor-no-exec");
    let (config, inventory) = Inventory::from_toml(
        "[hosts.h1]\naddr = \"h1.example\"\n\n[hosts.login]\naddr = \"login.example\"\ntags = [\"no-exec\"]\n",
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let no_exec_deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
        PlanStore::at(no_exec_dir.clone()),
        Some(AuditLog::at(no_exec_dir.join("audit.jsonl"))),
        None,
        None,
    );
    let (status, body) = call(no_exec_deck, get("/api/v1/doctor?hosts=login", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "no_exec", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn health_is_the_one_endpoint_that_needs_no_token() {
    // It reveals nothing but the fact that something is listening, which
    // whoever reached the port already knows.
    let (status, body) = call(deck("health"), get("/health", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["service"], "spacedeck");
}

#[tokio::test]
async fn every_other_endpoint_refuses_without_a_token() {
    for path in [
        "/api/v1/fleet",
        "/api/v1/jobs",
        "/api/v1/jobs/sd-01JTESTTESTTESTTESTTESTTES/logs",
        "/api/v1/sync",
        // Routes that read fleet data and this machine's state alike.
        "/api/v1/free",
        "/api/v1/ping/h1",
        "/api/v1/hosts/h1",
        "/api/v1/config/check",
        "/api/v1/sessions",
        "/api/v1/sessions/h1/main",
        "/api/v1/sessions/peek?host=h1&session=main",
        "/api/v1/history",
        "/api/v1/ledger",
        "/api/v1/doctor",
        "/api/v1/plans",
    ] {
        let (status, body) = call(deck("noauth"), get(path, None)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert_eq!(body["ok"], false, "{path}");
    }
}

#[tokio::test]
async fn a_router_built_with_no_token_answers_nothing() {
    // `serve` refuses to start without a token, but `router` is public and
    // takes one by value: a consumer that passed `String::new()` got an API
    // where an empty `Bearer` header — or, after the header was stripped to
    // `""`, no header at all — carried a full grant over every mutating route.
    for (path, request) in [
        ("/api/v1/fleet", get("/api/v1/fleet", None)),
        (
            "/api/v1/fleet with an empty bearer",
            get("/api/v1/fleet", Some("")),
        ),
        ("/api/v1/plans", get("/api/v1/plans", Some(""))),
    ] {
        let response = http::router(deck("empty-token"), String::new())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
    }
}

fn gate_of<'a>(
    action: &'a str,
    token: Option<&'a str>,
    summary: &'a str,
    hosts: &'a [String],
    payload: serde_json::Value,
) -> Gate<'a> {
    Gate {
        face: Face::Mcp,
        action,
        token,
        summary,
        on: "@work",
        argv: vec!["echo".to_owned(), "hi".to_owned()],
        hosts,
        payload,
        plan_only: false,
    }
}

#[tokio::test]
async fn a_plan_token_authorises_the_plan_and_not_the_verb() {
    // The rail exists so a person reads what will happen before it happens. The
    // consume path checked the action and the one-shot rule and nothing else,
    // so a token minted for `run ["echo","hi"]` on forty hosts executed
    // `run ["rm","-rf","/data"]` on forty hosts. A token that authorises
    // anything makes the reading pointless.
    //
    // Demonstrated over a real MCP handshake before the fix: the confirm
    // printed `SUBSTITUTED`.
    let deck = deck("gate");
    // Three, because the default autoconfirm limit is two — at or below it
    // there is no plan to mint and nothing to confirm.
    let hosts = vec!["h1".to_owned(), "h2".to_owned(), "h3".to_owned()];
    let approved = serde_json::json!({"command": ["echo", "hi"]});

    let plan = deck
        .gate(&gate_of(
            "run",
            None,
            "run echo hi",
            &hosts,
            approved.clone(),
        ))
        .unwrap()
        .expect("three hosts is past the autoconfirm limit, so this mints a plan");
    let token = plan.plan_token;

    // The same token, a different command.
    let substituted = serde_json::json!({"command": ["echo", "SUBSTITUTED"]});
    let refused = deck.gate(&gate_of("run", Some(&token), "run", &hosts, substituted));
    let refused = refused.expect_err("a token minted for one call executed another");
    assert_eq!(refused.kind, spacedeck_server::FaceErrorKind::Refused);
    // Coded, so an agent can tell "your token was wrong" from "the fleet is
    // wrong" without reading the sentence.
    assert_eq!(refused.code, ErrorCode::PlanRefused);

    // And it is spent: offering it for the *right* call afterwards fails too.
    // Keeping it would let a caller try variations until one is accepted,
    // which is the opposite of what one-shot is for.
    assert!(
        deck.gate(&gate_of("run", Some(&token), "run", &hosts, approved))
            .is_err()
    );
}

#[tokio::test]
async fn a_plan_token_confirms_the_call_it_was_minted_for() {
    let deck = deck("gate-ok");
    // Three, because the default autoconfirm limit is two — at or below it
    // there is no plan to mint and nothing to confirm.
    let hosts = vec!["h1".to_owned(), "h2".to_owned(), "h3".to_owned()];
    let payload = serde_json::json!({"command": ["echo", "hi"]});

    let plan = deck
        .gate(&gate_of(
            "run",
            None,
            "run echo hi",
            &hosts,
            payload.clone(),
        ))
        .unwrap()
        .expect("mints a plan");
    let token = plan.plan_token;

    // `None` means "proceed": the plan matched, so the call executes.
    assert!(
        deck.gate(&gate_of("run", Some(&token), "run", &hosts, payload))
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn the_jobs_endpoint_sends_the_fields_its_own_client_reads() {
    // `HttpOps::jobs` has always read `tag` and `manifest_id` out of this
    // response, and this response never sent either — so the Jobs view showed
    // both columns in the terminal build and left them empty in the browser.
    // The same views, the same API, two different tables.
    //
    // No host answers here, so the rows are empty; what this pins is the
    // *shape*, which is the half that drifted. A listing no host answered is
    // 503 and `ok: false`, and keeps the listing's own fields.
    let (status, body) = call(deck("jobsfields"), get("/api/v1/jobs", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["command"], "jobs");
    assert!(body["results"].is_array());

    // The rows, asserted against the builder the handler uses rather than
    // against a live fleet: every key `HttpOps` reads is in a populated row.
    let source = include_str!("../src/http.rs");
    assert!(source.contains(".map(JobRecord::to_json)"));
    let row = JobRecord {
        host: "edge".to_owned(),
        job_id: JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").expect("fixture id"),
        run_id: Some(RunId::parse("c".repeat(64)).expect("fixture run id")),
        run_id_error: Some("run_id_mismatch".to_owned()),
        tag: Some("train".to_owned()),
        manifest_id: Some("sweep".to_owned()),
        gang_id: Some("g1".to_owned()),
        status: JobStatus::Running,
        liveness_error: Some("process_group_liveness_unknown".to_owned()),
    }
    .to_json();
    assert_eq!(row["host"], "edge", "{row}");
    assert_eq!(row["job_id"], "sd-01M0Q9KG24AKFRJAP7M14T8P3F", "{row}");
    assert_eq!(row["status"], "running", "{row}");
    assert_eq!(row["tag"], "train", "{row}");
    assert_eq!(row["manifest_id"], "sweep", "{row}");
    assert_eq!(row["gang_id"], "g1", "{row}");
    assert_eq!(row["run_id"], "c".repeat(64), "{row}");
    assert_eq!(row["run_id_error"], "run_id_mismatch", "{row}");
    assert_eq!(
        row["liveness_error"], "process_group_liveness_unknown",
        "{row}"
    );
}

/// A sessions listing no host answered names the hosts it could not ask, as
/// the jobs listing does: a count alone cannot say which machine to
/// look at.
#[tokio::test]
async fn a_sessions_listing_no_host_answered_names_its_hosts() {
    let (status, body) = call(deck("sessionnames"), get("/api/v1/sessions", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    let rows = body["unreachable"]
        .as_array()
        .unwrap_or_else(|| panic!("no `unreachable` rows: {body}"));
    assert!(!rows.is_empty(), "{body}");
    assert_eq!(
        Some(rows.len() as u64),
        body["summary"]["unreachable"].as_u64(),
        "{body}"
    );
    let names: Vec<&str> = rows
        .iter()
        .map(|row| row["host"].as_str().expect("host name"))
        .collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "sorted by host: {body}");
    for row in rows {
        assert!(
            row["error"].as_str().is_some_and(|error| !error.is_empty()),
            "{row}"
        );
        assert!(row["retryable"].is_boolean(), "{row}");
    }
}

/// The local shell for every host but `down`, which never connects, and
/// `locked`, which refuses the credentials: a fleet that answers in part, with
/// each failure's sentence known in advance.
struct PartlyReachable {
    local: LocalTransport,
}

impl Transport for PartlyReachable {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let refused = match host.name.as_str() {
            "down" => TransportError::Unreachable {
                host: host.name.clone(),
                message: "connection refused".to_owned(),
            },
            "locked" => TransportError::AuthFailed {
                host: host.name.clone(),
                message: "publickey".to_owned(),
            },
            _ => return self.local.exec(host, command, stdin),
        };
        Box::pin(future::ready(Err(refused)))
    }
}

/// A deck over `answering`, the local shell under a private state root, and
/// the two hosts [`PartlyReachable`] fails.
fn partly_reachable_deck(name: &str) -> Spacedeck {
    let dir = private_fixture_dir(&format!("partly-{name}"));
    let state_root = private_fixture_subdir(&dir, "answering-state");
    // A wide read deadline: the local read is the one that must answer, and a
    // loaded machine must not turn it into a third gap.
    let text = format!(
        "[defaults]\ntelemetry_timeout = \"60s\"\n\n[hosts.answering]\naddr = \"answering\"\nstate_root = {:?}\n\n[hosts.down]\naddr = \"down\"\n\n[hosts.locked]\naddr = \"locked\"\n",
        state_root.display().to_string()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(PartlyReachable {
            local: LocalTransport::new(),
        }),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
}

#[tokio::test]
async fn the_jobs_endpoint_names_each_host_it_could_not_poll() {
    // A listing names its incomplete reads. `jobs --json` named them;
    // this route sent only `summary.unreachable`, so an agent over HTTP
    // learned that two hosts were missing and not which two, why, or whether
    // asking again could help. The rows are the CLI's.
    let deck = partly_reachable_deck("jobs");
    let down = serde_json::json!({
        "host": "down",
        "error": "could not reach down: connection refused",
        "retryable": true,
    });
    let locked = serde_json::json!({
        "host": "locked",
        "error": "authentication failed for locked: publickey",
        "retryable": false,
    });

    // One host answered with nothing running: a listing, with its gaps named.
    let (status, body) = call(deck.clone(), get("/api/v1/jobs", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"], serde_json::json!([]), "{body}");
    assert_eq!(body["summary"]["hosts"], 3, "{body}");
    assert_eq!(body["summary"]["unreachable"], 2, "{body}");
    assert_eq!(
        body["unreachable"],
        serde_json::json!([&down, &locked]),
        "{body}"
    );

    // Every host answered: the array is still sent, and empty.
    let (status, body) = call(
        deck.clone(),
        get("/api/v1/jobs?hosts=answering", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["summary"]["unreachable"], 0, "{body}");
    assert_eq!(body["unreachable"], serde_json::json!([]), "{body}");

    // No host answered: the 503 keeps the listing's fields, the
    // names included, which is where a reader looks next.
    let (status, body) = call(deck, get("/api/v1/jobs?hosts=down,locked", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["summary"]["unreachable"], 2, "{body}");
    assert_eq!(
        body["unreachable"],
        serde_json::json!([down, locked]),
        "{body}"
    );
}

#[tokio::test]
async fn the_sync_profiles_come_from_the_server_that_owns_the_fleet() {
    // The cockpit's Sync tab used to be filled from whatever configuration the
    // *client* had. On a laptop that meant its own profiles beside somebody
    // else's hosts, and in a browser — which has no local configuration at all
    // — it meant an empty tab. Same views, same API, two different answers.
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"

[sync.push-code]
direction = "push"
mkpath = true
sources = ["~/ws/"]
to = "@work:~/ws"

[sync.pull-logs]
direction = "pull"
from = "%gpu:~/logs"
into = "~/fleet/{host}"

[groups]
work = ["h[1-6]"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-http-sync-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
    );

    let (status, body) = call(deck, get("/api/v1/sync", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["summary"]["total"], 2);

    // Sorted by name, because the configuration is a map and two reads of an
    // unchanged server should render the same tab.
    assert_eq!(body["results"][0]["name"], "pull-logs");
    assert_eq!(body["results"][0]["direction"], "pull");
    // The host set as written, not as expanded: it is what the operator typed
    // and what they will type again to run it.
    assert_eq!(body["results"][0]["host_set"], "%gpu");
    assert_eq!(body["results"][1]["name"], "push-code");
    assert_eq!(body["results"][1]["direction"], "push");
    assert_eq!(body["results"][1]["mkpath"], true, "{body}");
    assert_eq!(body["results"][0]["mkpath"], false, "{body}");
    assert_eq!(body["results"][1]["host_set"], "@work");

    // Listing declarations moves nothing, which is why this is a GET and why
    // it sits outside the plan-then-confirm rail.
    assert_eq!(body["command"], "sync_profiles");
}

#[tokio::test]
async fn a_watch_plan_uses_accepted_status_and_started_watch_uses_ok() {
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"

[groups]
work = ["h[1-6]"]

[sync.private]
direction = "push"
sources = ["/path/that/does/not/exist"]
to = "@work:/tmp/spacedeck-watch-route"
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-watch-route-{}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    );
    let mut request = serde_json::json!({
        "control_id": "http-watch-route-control",
        "kind": "sync",
        "profile": "private",
        "hosts": "@work",
        "plan": true,
    });

    let (status, plan) = call(deck.clone(), post("/api/v1/watch", &request)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    let token = plan["plan_token"]
        .as_str()
        .expect("watch plan has a token")
        .to_owned();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "planning reached the fake host"
    );

    request["plan"] = serde_json::json!(false);
    request["plan_token"] = serde_json::json!(token);
    let (status, started) = call(deck.clone(), post("/api/v1/watch", &request)).await;
    assert_eq!(status, StatusCode::OK, "{started}");
    assert_eq!(started["ok"], true, "{started}");
    assert_eq!(started["kind"], "sync", "{started}");
    assert_eq!(started["state"], "running", "{started}");
    assert_eq!(started["idempotent"], false, "{started}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "watch admission reached the fake host"
    );

    let operation_id = started["operation_id"]
        .as_str()
        .expect("started watch has an operation id");
    let (status, stopped) = call(
        deck,
        post(
            &format!("/api/v1/watch/{operation_id}/stop"),
            &serde_json::json!({"control_id": "http-watch-route-control"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
}

/// `POST /api/v1/watch/{id}/heartbeat` is the lease renewal of an owned
/// watch: inside the renewal floor it is refused with when to retry, an
/// operation nobody started is `not_found`, and a stopped watch answers its
/// final status rather than an error.
#[tokio::test]
async fn a_watch_heartbeat_keeps_the_floor_and_answers_a_stopped_watch_its_status() {
    let text = r#"
[limits]
autoconfirm_max_hosts = 0

[hosts.h1]
addr = "h1.example"

[sync.private]
direction = "push"
sources = ["/path/that/does/not/exist"]
to = "@all:/tmp/spacedeck-watch-heartbeat"
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-watch-heartbeat-{}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        PlanStore::at(dir),
        None,
        None,
        None,
    );
    let control = serde_json::json!({"control_id": "http-watch-heartbeat-control"});
    let mut request = serde_json::json!({
        "control_id": "http-watch-heartbeat-control",
        "kind": "sync",
        "profile": "private",
    });
    let (status, plan) = call(deck.clone(), post("/api/v1/watch", &request)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    request["plan_token"] = plan["plan_token"].clone();
    let (status, started) = call(deck.clone(), post("/api/v1/watch", &request)).await;
    assert_eq!(status, StatusCode::OK, "{started}");
    let operation_id = started["operation_id"].as_str().unwrap().to_owned();
    let heartbeat = format!("/api/v1/watch/{operation_id}/heartbeat");

    let (status, early) = call(deck.clone(), post(&heartbeat, &control)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{early}");
    assert!(
        early["error"]
            .as_str()
            .is_some_and(|error| error.starts_with("heartbeat arrived too soon; retry in ")),
        "{early}"
    );

    let (status, unknown) = call(
        deck.clone(),
        post("/api/v1/watch/no-such-operation/heartbeat", &control),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    assert_eq!(unknown["code"], "not_found", "{unknown}");

    let (status, stopped) = call(
        deck.clone(),
        post(&format!("/api/v1/watch/{operation_id}/stop"), &control),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    // The stop takes effect when the runner ends; from then on the watch is
    // no longer attached and a heartbeat answers its status, floor or not.
    let (status, after) = time::timeout(Duration::from_secs(4), async {
        loop {
            let answer = call(deck.clone(), post(&heartbeat, &control)).await;
            if answer.0 != StatusCode::BAD_REQUEST {
                return answer;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the stopped watch kept refusing heartbeats inside the floor");
    assert_eq!(status, StatusCode::OK, "{after}");
    assert_eq!(after["operation_id"], operation_id.as_str(), "{after}");
    assert_eq!(after["kind"], "sync", "{after}");
    assert_eq!(after["attached"], false, "{after}");
}

#[tokio::test]
async fn a_wrong_token_is_refused_and_a_prefix_of_the_right_one_is_too() {
    for offered in ["wrong", &TOKEN[..TOKEN.len() - 1], &format!("{TOKEN}x")] {
        let (status, _) = call(deck("badauth"), get("/api/v1/fleet", Some(offered))).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{offered}");
    }
}

#[tokio::test]
async fn a_host_set_outside_the_inventory_is_refused_before_any_connection() {
    // The inventory is the allowlist, and there is no HTTP equivalent of
    // `--unsafe-any-host`.
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "not-a-host", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("allowlist"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["ok"], false);
    assert!(
        body["error"].as_str().unwrap().contains("not-a-host"),
        "{body}"
    );
}

#[tokio::test]
async fn a_wide_run_answers_with_a_plan_rather_than_acting() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["rm", "-rf", "/tmp/x"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("gate"), request).await;

    // Accepted, not OK: nothing has happened yet, and the status code should
    // say so to a client that only reads status codes.
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body["confirmation_required"], true);
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));
    // The summary has to name what will actually happen, or the confirmation
    // step is theatre.
    let summary = body["summary"].as_str().unwrap();
    assert!(summary.contains("6 host(s)"), "{summary}");
    assert!(summary.contains("rm -rf /tmp/x"), "{summary}");
}

#[tokio::test]
async fn a_submit_plan_exposes_safe_matrix_and_shell_command_previews() {
    let name = "submit-command-previews";
    let dir = private_fixture_dir(name);
    let state_root = private_fixture_subdir(&dir, "authority-state");
    let text = format!(
        "[hosts.h1]\nlocal = true\npeer_addr = \"127.0.0.1\"\ntags = [\"gpu\"]\nstate_root = {:?}\n\n[hosts.\"h[2-6]\"]\naddr = \"h[2-6].example\"\ntags = [\"gpu\"]\nstate_root = {:?}\n\n[groups]\nwork = [\"h1\", \"h[2-6]\"]\n",
        state_root.display().to_string(),
        state_root.display().to_string()
    );
    let (mut config, inventory) = Inventory::from_toml(&text).unwrap();
    config.token_authority =
        Some(TokenAuthority::try_new("h1", local_machine_id(), "http-submit-previews").unwrap());
    let transport = HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "spacedeck-fixture".to_owned(),
    ));
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    );
    let matrix = r#"
[manifest]
name = "preview-matrix"
on = "@work"

[matrix]
seed = ["one", "two"]

[job]
cwd = "/private/worktree"
command = ["train", "{seed}", "{job_id}", "{host}", "{{.ID}}", "{{{{"]
env = { SECRET = "private-value" }
"#;
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/submit",
            &serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "preview-matrix",
                "manifest": matrix,
                "plan": true,
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let jobs = body["jobs"].as_array().expect("matrix preview jobs");
    assert_eq!(jobs.len(), 2, "{body}");
    assert_eq!(jobs[0]["axes"]["seed"], "one", "{body}");
    assert_eq!(jobs[0]["command"][0], "train", "{body}");
    assert_eq!(jobs[0]["command"][1], "one", "{body}");
    assert_eq!(jobs[0]["command"][2], "{job_id}", "{body}");
    assert_eq!(jobs[0]["command"][3], "{host}", "{body}");
    assert_eq!(jobs[0]["command"][4], "{.ID}", "{body}");
    assert_eq!(jobs[0]["command"][5], "{{", "{body}");
    assert_eq!(jobs[0]["brace_escapes"], true, "{body}");
    assert!(jobs[0].get("rank").is_none(), "{body}");
    let rendered = body.to_string();
    assert!(!rendered.contains("private-value"), "{body}");
    assert!(!rendered.contains("private/worktree"), "{body}");
    assert!(body["summary"].as_str().unwrap().contains("command:"));
    let (status, listed) = call(deck.clone(), get("/api/v1/plans", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert!(
        listed["plans"][0]["summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("command:")),
        "{listed}"
    );
    let listed_text = listed.to_string();
    assert!(!listed_text.contains("private-value"), "{listed}");
    assert!(!listed_text.contains("private/worktree"), "{listed}");

    assert_shell_submit_plan_exposes_safe_command(deck).await;
}

async fn assert_shell_submit_plan_exposes_safe_command(deck: Spacedeck) {
    let shell = r#"
[manifest]
name = "preview-shell"
on = "@work"

[job]
cwd = "/private/shell"
command = "printf '%s' '{job_id}' | sed 's/{host}/x/'"
env = { SECRET = "private-shell-value" }
"#;
    let (status, body) = call(
        deck,
        post(
            "/api/v1/submit",
            &serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "preview-shell",
                "manifest": shell,
                "plan": true,
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(
        body["jobs"][0]["command"], "printf '%s' '{job_id}' | sed 's/{host}/x/'",
        "{body}"
    );
    let rendered = body.to_string();
    assert!(!rendered.contains("private-shell-value"), "{body}");
    assert!(!rendered.contains("private/shell"), "{body}");
}

#[tokio::test]
async fn an_http_copy_plan_exposes_and_binds_mkpath() {
    let deck = deck("copy-mkpath");
    let (status, body) = call(
        deck,
        post(
            "/api/v1/copy",
            &serde_json::json!({
                "hosts": "@work",
                "sources": ["/etc/hostname"],
                "destination": "~/tmp",
                "mkpath": true,
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert!(
        body["summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("Creation mode")),
        "{body}"
    );
}

#[tokio::test]
async fn an_http_local_sync_and_copy_plans_use_bare_paths_without_ssh() {
    let source = "/tmp/spacedeck-http-local-source";
    let destination = "/tmp/spacedeck-http-local-destination";
    let text = format!(
        "[hosts.local]\nlocal = true\n\n[groups]\nwork = [\"local\"]\n\n[sync.local-push]\ndirection = \"push\"\nsources = [\"{source}\"]\nto = \"@work:{destination}\"\n"
    );
    let make_deck = || {
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-http-local-sync-{}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        Spacedeck::new(
            config,
            inventory,
            SshTransport::from_user_config("nobody".to_owned()),
            PlanStore::at(dir.clone()),
            Some(AuditLog::at(dir.join("audit.jsonl"))),
            None,
        )
    };

    let (status, body) = call(
        make_deck(),
        post(
            "/api/v1/sync",
            &serde_json::json!({"profile": "local-push", "plan": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let summary = body["summary"].as_str().expect("sync plan summary");
    assert!(summary.contains(source), "{summary}");
    assert!(summary.contains(destination), "{summary}");
    assert!(!summary.contains("local:/tmp"), "{summary}");

    let (status, body) = call(
        make_deck(),
        post(
            "/api/v1/copy",
            &serde_json::json!({
                "hosts": "@work",
                "sources": [source],
                "destination": destination,
                "plan": true,
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let summary = body["summary"].as_str().expect("copy plan summary");
    assert!(summary.contains(source), "{summary}");
    assert!(summary.contains(destination), "{summary}");
    assert!(!summary.contains("local:/tmp"), "{summary}");
}

#[tokio::test]
async fn an_expired_http_plan_is_refused_before_transport() {
    let (deck, calls) = counting_deck("http");
    let (status, preview) = call(
        deck.clone(),
        post(
            "/api/v1/run",
            &serde_json::json!({"hosts": "@work", "command": ["true"]}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{preview}");
    let token = preview["plan_token"].as_str().expect("a plan token");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "planning reached a host");

    // Expiry is private plan metadata, independent of the HMAC binding. This
    // simulates time passing without sleeping through the fifteen-minute TTL.
    expire_plan(&deck, token);
    let (status, refused) = call(
        deck,
        post(
            "/api/v1/run",
            &serde_json::json!({
                "hosts": "@work",
                "command": ["true"],
                "plan_token": token
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .is_some_and(|message| message.contains("expired")),
        "{refused}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "an expired approval reached the target transport"
    );
}

#[tokio::test]
async fn a_run_preview_discloses_effective_settings_without_environment_values() {
    let (status, body) = call(
        deck("run-public-context"),
        post(
            "/api/v1/run",
            &serde_json::json!({
                "hosts": "@work",
                "command": ["true"],
                "cwd": "/tmp/reviewed directory",
                "env": {"EXAMPLE_CREDENTIAL": "private-test-value"},
                "timeout_secs": 17,
                "max_concurrent": 1
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let summary = body["summary"].as_str().unwrap();
    for expected in [
        "6 host(s)",
        "directory: \"/tmp/reviewed directory\"",
        "environment names: [\"EXAMPLE_CREDENTIAL\"]",
        "timeout: 17s",
        "concurrency: 1",
        "retries:",
    ] {
        assert!(
            summary.contains(expected),
            "missing {expected:?}: {summary}"
        );
    }
    assert!(!body.to_string().contains("private-test-value"), "{body}");
}

/// A plan minted by the HTTP route is consumable by the CLI permission check.
///
/// The two faces share the on-disk plan store, but that is not enough: the
/// private binding must also be built from the same script, effective options,
/// limits and resolved transport identities. This uses the exact core request
/// the CLI's `spend_plan_token` builds, while keeping the test before SSH
/// execution so no fixture host is contacted.
#[tokio::test]
async fn an_http_run_plan_confirms_through_the_cli_approval_shape() {
    let deck = deck("http-to-cli");
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/run",
            &serde_json::json!({"hosts": "@work", "command": ["true"]}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let token = body["plan_token"].as_str().expect("HTTP minted a token");

    let hosts = deck.hosts("@work").expect("the fixture host set resolves");
    let names: Vec<String> = hosts.iter().map(|host| host.name.clone()).collect();
    let script = spacedeck::Script::new(["true"]);
    let options = RunOptions::for_commands(&deck.config().defaults);
    let identities = hosts
        .iter()
        .map(|host| transport::Transport::approval_identity(deck.transport(), host))
        .collect::<Result<Vec<_>, _>>()
        .expect("the fixture transport resolves identities");
    let request = spacedeck::plan::Gate {
        face: Face::Cli,
        action: "run",
        token: Some(token),
        summary: "",
        on: "@work",
        argv: script.argv.clone(),
        hosts: &names,
        payload: RunApproval::new(&script, &options, &deck.config().limits, &identities).payload(),
        plan_only: false,
    };
    assert!(matches!(
        plan::check(
            deck.plans(),
            &request,
            deck.config().limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .expect("the CLI-shaped request matches the HTTP plan"),
        Gated::Proceed { .. }
    ));

    // The shared token remains one-shot across faces.
    assert!(
        plan::check(
            deck.plans(),
            &request,
            deck.config().limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .is_err()
    );
}

/// Every record a face writes lands in this fixture's directory, and nowhere
/// near the operator's.
///
/// The regression: `Spacedeck::new` used to call `AuditLog::discover()`, which
/// resolves `XDG_STATE_HOME` or `$HOME`, so `cargo test` appended to
/// `~/.local/state/spacedeck/audit.jsonl` — four records per run, 620 of them
/// in the end, naming six hosts that do not exist. Two revisions of the
///  reasoned from that file before anyone noticed it was 31% fixture.
///
/// The log is a constructor parameter now, so this is checkable rather than a
/// convention: the path is the fixture's, and the record actually written is
/// the one the plan check produced.
#[tokio::test]
async fn the_audit_trail_a_test_writes_is_the_fixture_s_and_not_the_operator_s() {
    let deck = deck("audit");
    let path = deck
        .audit_path()
        .expect("the fixture injects a log")
        .to_path_buf();
    assert!(
        path.starts_with(spacedeck_test_support::scratch_root()),
        "a test must never be able to write to {}",
        path.display()
    );
    let before = fs::read_to_string(&path).unwrap_or_default();

    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, _) = call(deck, request).await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let after = fs::read_to_string(&path).unwrap_or_default();
    assert!(
        after.len() > before.len(),
        "the plan record went somewhere, and it should be here"
    );
    // `server`, not `mcp`. The permission check hardcoded the MCP face, so every plan a
    // browser or the cockpit produced over HTTP was filed under a face that had
    // not been used — which is how 620 fixture records all looked like MCP
    // traffic in the first place.
    assert!(
        after.contains("\"face\":\"server\""),
        "the record names the face that wrote it: {after}"
    );
    // The identifying fields a completed record carries, on the plan record
    // too: `on` and `argv` used to be absent, so the trail could say somebody
    // looked but not what at.
    assert!(after.contains("\"on\":\"@work\""), "{after}");
    assert!(after.contains("\"argv\":[\"true\"]"), "{after}");
    assert!(after.contains("\"plan_only\":true"), "{after}");
}

/// A plan record and a completed record carry the same identifying fields.
///
/// The plan-audit regression. Without it, "the plan record is
/// missing `on` and `argv`" is a thing someone has to notice again.
#[tokio::test]
async fn a_plan_record_and_a_completed_record_identify_the_same_call() {
    fn identifying(line: &str) -> (String, String, String, String) {
        let value: serde_json::Value = serde_json::from_str(line).expect("a record is JSON");
        (
            value["face"].to_string(),
            value["action"].to_string(),
            value["on"].to_string(),
            value["argv"].to_string(),
        )
    }

    let deck = deck("gate-fields");
    let path = deck.audit_path().expect("injected").to_path_buf();
    let hosts = vec!["h1".to_owned(), "h2".to_owned(), "h3".to_owned()];
    let payload = serde_json::json!({"command": ["echo", "hi"]});

    let plan = deck
        .gate(&gate_of(
            "run",
            None,
            "run echo hi",
            &hosts,
            payload.clone(),
        ))
        .unwrap()
        .expect("three hosts is past the autoconfirm limit");
    let token = plan.plan_token;
    assert!(
        deck.gate(&gate_of("run", Some(&token), "run", &hosts, payload))
            .unwrap()
            .is_none(),
        "the token confirms the call it was minted for"
    );

    let text = fs::read_to_string(&path).expect("two records were written");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "one plan, one confirmation: {text}");
    assert_eq!(
        identifying(lines[0]),
        identifying(lines[1]),
        "a reader should not have to know which half of the trail they are in"
    );
    assert!(lines[0].contains("\"plan_only\":true"), "{}", lines[0]);
    assert!(!lines[1].contains("plan_only"), "{}", lines[1]);
}

#[tokio::test]
async fn a_script_body_is_a_payload_and_a_wide_one_is_planned_like_a_command() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "script": "set -x\nuptime\nfalse\n"}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("script"), request).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));
    // The summary names the payload without quoting it: a body is not a line.
    let summary = body["summary"].as_str().unwrap();
    assert!(summary.contains("--script inline"), "{summary}");
    assert!(summary.contains("6 host(s)"), "{summary}");
}

#[tokio::test]
async fn a_script_and_a_command_together_are_refused_as_two_things_to_run() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "h1", "command": ["true"], "script": "uptime\n"})
                .to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("script-and-command"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("two things to run"),
        "{body}"
    );

    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "h1", "script": "   \n"}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("script-empty"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("nothing to run"),
        "{body}"
    );
}

#[tokio::test]
async fn an_empty_command_is_refused() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": []}).to_string(),
        ))
        .unwrap();
    let (status, _) = call(deck("empty"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_malformed_job_id_is_refused_rather_than_becoming_a_path() {
    // The id would otherwise reach a target as a path component.
    let (status, body) = call(
        deck("traversal"),
        get("/api/v1/jobs/..%2F..%2Fetc/logs", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("job id"), "{body}");
}

/// An `initialize` for `/mcp` as a client behind `host` would send it, with a
/// valid token unless `token` is false, and each `Origin` given.
#[cfg(feature = "mcp-http")]
fn mcp_initialize(host: &str, token: bool, origins: &[&str]) -> Request<Body> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "probe", "version": "1"}
        }
    });
    let mut request = Request::builder()
        .uri("/mcp")
        .method("POST")
        .header("Host", host)
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream");
    if token {
        request = request.header("Authorization", format!("Bearer {TOKEN}"));
    }
    for origin in origins {
        request = request.header("Origin", *origin);
    }
    request.body(Body::from(body.to_string())).unwrap()
}

#[cfg(feature = "mcp-http")]
async fn mcp_status(router: axum::Router, request: Request<Body>) -> (StatusCode, String) {
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[cfg(feature = "mcp-http")]
#[tokio::test]
async fn the_mcp_mount_admits_its_own_origin_and_a_client_that_sends_none() {
    // A browser page served by this listener names the listener as its
    // origin; an SDK client names nothing.
    for (n, (case, host, origins)) in [
        ("none", "localhost", &[][..]),
        ("same", "localhost:7878", &["http://localhost:7878"][..]),
        (
            "same, other case",
            "Edge.Example",
            &["https://edge.example"][..],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let (status, body) = mcp_status(
            http::router(deck(&format!("mcp-origin-ok-{n}")), TOKEN.to_owned()),
            mcp_initialize(host, true, origins),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{case}: {body}");
    }
}

#[cfg(feature = "mcp-http")]
#[tokio::test]
async fn the_mcp_mount_refuses_another_sites_origin_whatever_the_token() {
    // 403 `refused`, decided before the token is looked at, so a page
    // elsewhere learns nothing about whether its token was right.
    for (n, (case, token, origins)) in [
        ("another site", true, &["https://evil.example"][..]),
        ("another port", true, &["http://localhost:9999"][..]),
        ("opaque", true, &["null"][..]),
        (
            "two headers",
            true,
            &["http://localhost:7878", "https://evil.example"][..],
        ),
        ("no token", false, &["https://evil.example"][..]),
    ]
    .into_iter()
    .enumerate()
    {
        let (status, body) = mcp_status(
            http::router(deck(&format!("mcp-origin-no-{n}")), TOKEN.to_owned()),
            mcp_initialize("localhost:7878", token, origins),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{case}: {body}");
        let body: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["code"], "refused", "{case}: {body}");
        assert_eq!(body["ok"], false, "{case}: {body}");
        let error = body["error"].as_str().unwrap();
        assert!(error.contains("--mcp-origin"), "{case}: {error}");
    }
}

#[cfg(feature = "mcp-http")]
#[tokio::test]
async fn a_declared_origin_is_admitted_behind_a_proxy_that_rewrites_host() {
    // The proxy hands this listener `Host: 127.0.0.1:7878`, and the
    // browser's origin is the proxy's public name.
    let declared = || vec!["https://edge.example".parse::<McpOrigin>().unwrap()];
    let served =
        |name: &str| http::router_with_mcp_origins(deck(name), TOKEN.to_owned(), declared());
    let (status, body) = mcp_status(
        served("mcp-origin-declared"),
        mcp_initialize("127.0.0.1:7878", true, &["https://Edge.Example"]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Declaring one origin admits that one, not its neighbours, and does not
    // stand in for the token.
    let (status, body) = mcp_status(
        served("mcp-origin-neighbour"),
        mcp_initialize("127.0.0.1:7878", true, &["http://edge.example"]),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = mcp_status(
        served("mcp-origin-declared-no-token"),
        mcp_initialize("127.0.0.1:7878", false, &["https://edge.example"]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
}

#[cfg(feature = "mcp-http")]
#[tokio::test]
async fn the_mcp_mount_needs_the_token_too() {
    // A nested service does not inherit the handlers' own authorisation. The
    // first draft of that mount put the whole tool catalog — `run` and `submit`
    // included — behind no check at all, reachable by anything that could open
    // the port.
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "probe", "version": "1"}
        }
    })
    .to_string();

    let unauthenticated = Request::builder()
        .uri("/mcp")
        .method("POST")
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .body(Body::from(body.clone()))
        .unwrap();
    let (status, _) = call(deck("mcp-noauth"), unauthenticated).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let authenticated = Request::builder()
        .uri("/mcp")
        .method("POST")
        // `oneshot` synthesises a request rather than parsing one off a socket,
        // so the Host header a real client always sends has to be added by hand
        // — and the MCP transport checks for it.
        .header("Host", "localhost")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .body(Body::from(body))
        .unwrap();
    let response = http::router(deck("mcp-auth"), TOKEN.to_owned())
        .oneshot(authenticated)
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
}

#[tokio::test]
async fn the_cockpit_shell_is_public_and_the_api_is_not() {
    // A login screen that needs a token to render is a login screen nobody can
    // use. The shell carries no fleet data; everything that does stays behind
    // the token.
    for (path, expected_type) in [
        ("/", "text/html"),
        ("/manifest.webmanifest", "application/manifest+json"),
        ("/icon.svg", "image/svg+xml"),
        ("/sw.js", "text/javascript"),
    ] {
        let response = http::router(deck("shell"), TOKEN.to_owned())
            .oneshot(get(path, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        assert!(
            content_type.starts_with(expected_type),
            "{path}: {content_type}"
        );
    }

    let (status, _) = call(deck("shell-api"), get("/api/v1/fleet", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// The shell ships the touch input the phone tier needs.
///
/// The frontend spec records the web cockpit as view-only on a touch device — no touch
/// handling, no soft keyboard — which makes a phone a monitor rather than a
/// cockpit, and the acceptance is a run submitted from one without a
/// physical keyboard. Both pieces are in the page rather than in the WASM
/// bundle, on purpose: they dispatch the same `keydown` events a keyboard
/// would, so there is one input path and the shared view layer never learns
/// which device it is on.
#[tokio::test]
async fn the_shell_gives_a_phone_a_keyboard_and_a_keypad() {
    let response = http::router(deck("touch"), TOKEN.to_owned())
        .oneshot(get("/", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8_lossy(&bytes).into_owned();
    assert!(
        body.contains("id=\"softkey\""),
        "an input to focus, or no keyboard opens"
    );
    assert!(body.contains("id=\"keypad\""), "{body}");
    assert!(
        body.contains("new KeyboardEvent('keydown'"),
        "the keypad must produce the events the cockpit already reads"
    );
    assert!(
        body.contains("document.getElementById('grid')\n            || document.getElementById('cockpit_ratzilla_grid')\n            || document"),
        "input events must target the Ratzilla terminal grid"
    );
    assert!(
        body.contains("if (named) {\n              send(event.key);"),
        "soft keyboard named keys must reach the terminal grid"
    );
    // The digits reach all seven tabs, and the three global affordances are
    // there: without them a phone can look at the fleet and do nothing to it.
    for key in ['1', '7'] {
        assert!(body.contains(&format!("['{key}',")), "tab {key} has no key");
    }
    for key in ["'?'", "'/'", "':'"] {
        assert!(body.contains(&format!("[{key},")), "{key} has no key");
    }
}

#[tokio::test]
async fn the_shell_carries_the_eink_theme_the_design_promises() {
    // `?theme=eink` is promised as a low-refresh, high-contrast mode
    // for e-readers, and it did not exist. The bundle does the low-refresh
    // half; this is the half a browser can be asked for without JavaScript
    // having run, and the half that silently disappears if somebody tidies the
    // stylesheet.
    let (status, _) = call(deck("eink"), get("/health", None)).await;
    assert_eq!(status, StatusCode::OK);

    let response = http::router(deck("eink-page"), TOKEN.to_owned())
        .oneshot(get("/", None))
        .await
        .unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let page = String::from_utf8_lossy(&bytes);

    assert!(
        page.contains("data-theme=\"eink\""),
        "the shell has no e-ink rules"
    );
    // Pure black on pure white, with no accent colour: a panel that renders
    // greys by dithering turns a subtle mid-tone into a noisy stipple.
    assert!(page.contains("background: #fff"), "{page}");
    assert!(page.contains("color: #000"), "{page}");
}

#[tokio::test]
async fn the_service_worker_never_caches_fleet_state() {
    // A cockpit showing yesterday's host list from disk is worse than one that
    // says it is offline: the whole point of the screen is that it is current.
    let response = http::router(deck("sw"), TOKEN.to_owned())
        .oneshot(get("/sw.js", None))
        .await
        .unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let source = String::from_utf8(bytes.to_vec()).unwrap();
    // The API and MCP paths are recognised below the worker's scope, so a
    // cockpit mounted under a proxy path is excluded exactly as one at the
    // root, and the handler returns before `respondWith` for them.
    assert!(source.contains("path.startsWith('api/')"), "{source}");
    assert!(source.contains("path === 'mcp'"), "{source}");
    assert!(source.contains("headers.has('authorization')"), "{source}");
    let guard = source.find("path.startsWith('api/')").unwrap();
    let bail = guard
        + source[guard..]
            .find("return;")
            .expect("the API path is not excluded");
    assert!(bail < source.find("event.respondWith").unwrap(), "{source}");
    // What it does keep is the shell and the bundle, by name, and nothing
    // answered from the network under any other path is put in the cache.
    assert!(
        source.contains("KEPT_FILES.some((file) =>"),
        "only named shell and bundle files may be cached: {source}"
    );
    // Network first and a versioned cache: the two halves of an upgrade
    // reaching an installed page; `cockpit_shell.rs` pins the name.
    assert!(
        source.find("fetch(event.request)").unwrap()
            < source.find(".catch(() => cached()").unwrap(),
        "{source}"
    );
    assert!(!source.contains("spacedeck-shell-v1"), "{source}");
    // One cache per registration scope: two cockpits under different paths
    // of one origin share Cache Storage and must not evict each other.
    assert!(
        source.contains("const SHELL = SHELL_PREFIX + '"),
        "the shell cache is not scoped: {source}"
    );
}

#[tokio::test]
async fn the_bundle_is_served_only_when_one_was_built() {
    use spacedeck_server::http;

    // Without a bundle directory the routes are simply absent, and the shell's
    // own text is what tells a visitor why.
    let response = http::router(deck("no-bundle"), TOKEN.to_owned())
        .oneshot(get("/cockpit.js", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // With one, they are there and public — a bundle is code, not fleet data,
    // and a page that cannot load its own script has nothing to ask a token for.
    let dir =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-bundle-{}", process::id()));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("cockpit.js"), "export default async () => {};").unwrap();
    fs::write(dir.join("cockpit_bg.wasm"), b"\0asm\x01\0\0\0").unwrap();

    let response = http::router_with_cockpit(deck("bundle"), TOKEN.to_owned(), Some(dir.clone()))
        .oneshot(get("/cockpit.js", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_schema_endpoint_serves_what_the_cli_attached_and_needs_the_token() {
    // The document is the CLI's to build — it is a walk of the CLI's own
    // command tree — so the server holds a value and serves it as given.
    let server = deck("schema").with_schema(serde_json::json!({
        "schema": "spacedeck/v1",
        "verbs": [{"name": "run"}],
    }));
    let (status, body) = call(server.clone(), get("/api/v1/schema", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["verbs"][0]["name"], "run");

    // A map of the surface is for the holder of the key.
    let (status, _) = call(server, get("/api/v1/schema", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // A server nothing attached the document to says so rather than serving
    // an empty one.
    let (status, body) = call(deck("schema-absent"), get("/api/v1/schema", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        body["error"].as_str().unwrap().contains("not attached"),
        "{body}"
    );
}

#[tokio::test]
async fn the_served_page_still_carries_the_touch_input_a_phone_needs() {
    // The keypad and the off-screen focus input are the whole of what makes the
    // browser cockpit usable on a phone, and they live in this page rather than
    // in the wasm bundle — which is why the crate that holds the bundle's tests
    // spent months saying they did not exist. Nothing covered them: the only
    // thing that would have caught their deletion is a person holding a phone.
    // This is the cheapest test that fails instead.
    let response = http::router(deck("shell-page"), TOKEN.to_owned())
        .oneshot(get("/", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let page = String::from_utf8_lossy(&body);

    // The page itself is public — a login screen that needs a token to render
    // is a login screen nobody can use — and carries no fleet data.
    assert!(
        page.contains("id=\"softkey\""),
        "the soft-keyboard input is gone"
    );
    assert!(page.contains("id=\"keypad\""), "the touch keypad is gone");
    // The keys it dispatches are the cockpit's own vocabulary; losing the view
    // digits would leave a phone able to scroll one view forever.
    for key in ["'1'", "'Enter'", "'Escape'", "'/'"] {
        assert!(page.contains(key), "the keypad no longer sends {key}");
    }
    // `pointerdown` rather than `click`, or every key waits out the browser's
    // double-tap delay and feels broken.
    assert!(
        page.contains("pointerdown"),
        "the keypad went back to click"
    );
    for marker in [
        "id=\"forget-token\"",
        "id=\"manifest-text\"",
        "id=\"manifest-file\"",
        "spacedeck-clear-private",
        "crypto.getRandomValues",
    ] {
        assert!(
            page.contains(marker),
            "browser private-input contract lost: {marker}"
        );
    }
}

#[tokio::test]
async fn the_authorization_scheme_is_matched_without_regard_to_case() {
    // RFC 7235 makes the scheme case-insensitive. `strip_prefix("Bearer ")` did
    // not, so a conformant client sending `bearer …` was refused with a 401
    // that said nothing about why.
    let request = Request::builder()
        .uri("/api/v1/fleet")
        .header("Authorization", format!("bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let (status, body) = call(deck("bearer-case"), request).await;
    assert_ne!(status, StatusCode::UNAUTHORIZED, "{body}");

    // A scheme that is not bearer at all is still refused.
    let request = Request::builder()
        .uri("/api/v1/fleet")
        .header("Authorization", format!("Basic {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let (status, _) = call(deck("bearer-case-other"), request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_read_only_reader_sees_a_pending_plan_without_its_token() {
    // A pending plan is an authorisation waiting to be spent. Spending it needs
    // the full grant, so the token is not a key this reader can turn — but it
    // is the name of one, and the read-only token is the one that goes to a
    // phone from a QR code. What stays is what the same reader can already get
    // from `history`: the verb, the hosts and the words.
    let deck = deck("plans-redaction");

    // Six hosts is past the autoconfirm limit, so this mints a plan instead of
    // running.
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call_two_token(deck.clone(), request).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let minted = body["plan_token"].as_str().expect("a token was minted");

    let (status, body) = call_two_token(deck.clone(), get("/api/v1/plans", Some(READONLY))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let listed = &body["plans"][0];
    assert_ne!(listed["token"], serde_json::json!(minted));
    assert!(
        listed["token"].as_str().unwrap().contains("redacted"),
        "{body}"
    );
    // Everything a reader is entitled to is still there.
    assert_eq!(listed["action"], "run");
    assert!(!listed["hosts"].as_array().unwrap().is_empty(), "{body}");

    // The holder of the full token gets the token it will have to present.
    let (status, body) = call_two_token(deck, get("/api/v1/plans", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["plans"][0]["token"], serde_json::json!(minted));
}

#[tokio::test]
async fn the_read_only_token_reads_the_fleet_and_cannot_run_on_it() {
    // The listener reaches every host in the inventory, and the phone that
    // installed the cockpit from a QR code carries whichever token it was
    // given. This is what makes it safe to give it one.
    let deck = deck("readonly");

    let (status, body) = call_two_token(deck.clone(), get("/api/v1/plans", Some(READONLY))).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {READONLY}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call_two_token(deck.clone(), request).await;
    // 403 rather than 401: the caller is authenticated, and this is not what
    // its token is for. Answering "unauthorised" would invite it to retry with
    // a token it does not have.
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("read-only token"),
        "{body}"
    );

    // The full token still runs the same route: this narrowed nothing for the
    // operator.
    request = Request::builder()
        .uri("/api/v1/wake")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work"}).to_string(),
        ))
        .unwrap();
    let (status, _) = call_two_token(deck.clone(), request).await;
    assert_ne!(status, StatusCode::FORBIDDEN);

    // A token this listener does not know is still 401, and neither token's
    // absence changes that.
    let (status, _) = call_two_token(deck, get("/api/v1/plans", Some("guessed"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_trail_says_which_token_acted() {
    // Two devices, one fleet: a record that cannot say whether the phone or
    // the operator ran something is a record that cannot answer the question
    // the second token was added for.
    let (deck, dir) = deck_with_dir("which-token");
    let request = Request::builder()
        .uri("/api/v1/plans")
        .method("GET")
        .header("Authorization", format!("Bearer {READONLY}"))
        .body(Body::empty())
        .unwrap();
    let (status, _) = call_two_token(deck.clone(), request).await;
    assert_eq!(status, StatusCode::OK);

    // A read leaves no record — only actions do — so the recorded call is a
    // confirmed one, which the read-only token cannot make. The operator's does.
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call_two_token(deck, request).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let text = fs::read_to_string(dir.join("audit.jsonl")).unwrap();
    let record: serde_json::Value =
        serde_json::from_str(text.lines().next_back().unwrap()).unwrap();
    assert_eq!(record["token"], "full", "{record}");
}

/// A transport that answers every call the way an unreachable host does.
#[derive(Clone)]
struct UnreachableTransport {
    calls: Arc<AtomicUsize>,
}

impl Transport for UnreachableTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "connection refused".to_owned(),
            })
        })
    }
}

/// A deck over the six-host fleet with the given transport and its own
/// scratch directory, with a usage counter and an audit log inside it.
fn deck_counting_usage(name: &str, transport: Arc<dyn Transport>) -> (Spacedeck, PathBuf) {
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-usage-{}-{name}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        transport,
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        Some(UsageCounter::at(dir.join("usage.tsv"))),
        None,
    );
    (deck, dir)
}

struct LocalAuthorityCountingTransport {
    local: Arc<HostTransport>,
    counting: CountingTransport,
}

impl Transport for LocalAuthorityCountingTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            self.local.exec(host, command, stdin)
        } else {
            self.counting.exec(host, command, stdin)
        }
    }

    fn approval_identity(
        &self,
        host: &spacedeck::Host,
    ) -> Result<serde_json::Value, TransportError> {
        if host.local {
            self.local.approval_identity(host)
        } else {
            self.counting.approval_identity(host)
        }
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
        if host.local {
            self.local.wire_command_for(host, wire)
        } else {
            self.counting.wire_command_for(host, wire)
        }
    }
}

/// The six fake operational hosts keep their counting behavior; the separate
/// authority host is genuinely local and has a private state root.
fn deck_counting_usage_with_authority(name: &str, calls: Arc<AtomicUsize>) -> (Spacedeck, PathBuf) {
    let dir = private_fixture_dir(&format!("usage-authority-{name}"));
    let state_root = private_fixture_subdir(&dir, "authority-state");
    let text = format!(
        "[hosts.\"h[1-6]\"]\naddr = \"h[1-6].example\"\ntags = [\"gpu\"]\n\n[hosts.authority]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\n\n[groups]\nwork = [\"h[1-6]\"]\n",
        state_root.display().to_string()
    );
    let (mut config, inventory) = Inventory::from_toml(&text).unwrap();
    config.token_authority = Some(
        TokenAuthority::try_new(
            "authority",
            local_machine_id(),
            format!("http-usage-{name}"),
        )
        .unwrap(),
    );
    let local = Arc::new(HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "spacedeck-fixture".to_owned(),
    )));
    let transport = LocalAuthorityCountingTransport {
        local,
        counting: CountingTransport { calls },
    };
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        Some(UsageCounter::at(dir.join("usage.tsv"))),
        None,
    );
    (deck, dir)
}

/// The usage file's lines as `(face, verb)` pairs, in file order.
fn usage_lines(dir: &Path) -> Vec<(String, String)> {
    fs::read_to_string(dir.join("usage.tsv"))
        .unwrap_or_default()
        .lines()
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            assert_eq!(
                fields.len(),
                3,
                "a usage line is date, face, verb: {line:?}"
            );
            assert_eq!(fields[0].len(), 10, "{line:?}");
            (fields[1].to_owned(), fields[2].to_owned())
        })
        .collect()
}

/// A10: every route stamps the counter once, under `server`, and a refused
/// request stamps nothing.
#[tokio::test]
async fn each_http_call_counts_exactly_once_under_the_server_face() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (deck, dir) = deck_counting_usage_with_authority("a10", Arc::clone(&calls));

    // Refused before the counter: a stranger's request is not a use.
    let (status, _) = call(deck.clone(), get("/api/v1/fleet", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        !dir.join("usage.tsv").exists(),
        "an unauthenticated request was counted: {:?}",
        usage_lines(&dir)
    );

    let (status, body) = call(deck.clone(), get("/api/v1/fleet", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Jobs defaults to @all, which includes the local authority host that
    // answers. Select only the six mocked unreachable hosts to exercise
    let (status, body) = call(deck.clone(), get("/api/v1/jobs?hosts=%40work", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["summary"]["hosts"], 6, "{body}");
    assert_eq!(body["summary"]["unreachable"], 6, "{body}");
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/submit",
            &serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "a10",
                "plan": true,
                "manifest": "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n",
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(
        usage_lines(&dir),
        vec![
            ("server".to_owned(), "fleet".to_owned()),
            ("server".to_owned(), "jobs".to_owned()),
            ("server".to_owned(), "submit".to_owned()),
        ]
    );

    // The event stream is an upgrade, so it is driven over a real socket: the
    // token as the first frame, one frame read, then dropped.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, http::router(deck, TOKEN.to_owned())).await;
    });
    {
        use futures::{SinkExt as _, StreamExt as _};
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{bound}/api/v1/events"))
                .await
                .unwrap();
        socket.send(Message::Text(TOKEN.into())).await.unwrap();
        let first = time::timeout(Duration::from_secs(10), socket.next())
            .await
            .expect("a frame within ten seconds")
            .expect("a frame")
            .expect("a readable frame");
        assert!(first.is_text(), "{first:?}");
        drop(socket);
    }
    server.abort();

    let lines = usage_lines(&dir);
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert_eq!(lines[3], ("server".to_owned(), "events".to_owned()));
    assert!(
        lines.iter().all(|(face, _)| face == "server"),
        "a route counted under another face: {lines:?}"
    );
    assert!(
        !lines.iter().any(|(face, _)| face == "mcp"),
        "a route counted as an agent's tool call: {lines:?}"
    );
}

/// B26: a ping is one fresh round trip, and its failure says whether to retry.
#[tokio::test]
async fn a_ping_is_a_fresh_round_trip_that_says_whether_to_retry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (deck, _dir) = deck_counting_usage(
        "b26-ok",
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
    );
    for expected_calls in [1, 2] {
        let (status, body) = call(deck.clone(), get("/api/v1/ping/h1", Some(TOKEN))).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["ok"], true, "{body}");
        assert_eq!(body["host"], "h1", "{body}");
        assert_eq!(body["ran"], true, "{body}");
        assert!(body["elapsed_ms"].is_number(), "{body}");
        // `kind`, `retryable` and `error` are additive and omitted,
        // not null, when there is nothing to retry.
        assert!(body.get("kind").is_none(), "{body}");
        assert!(body.get("retryable").is_none(), "{body}");
        assert!(body.get("error").is_none(), "{body}");
        // Not cached: each call is its own connection.
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{body}");
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let (deck, _dir) = deck_counting_usage(
        "b26-down",
        Arc::new(UnreachableTransport {
            calls: Arc::clone(&calls),
        }),
    );
    for expected_calls in [1, 2] {
        let (status, body) = call(deck.clone(), get("/api/v1/ping/h1", Some(TOKEN))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["ok"], false, "{body}");
        assert_eq!(body["host"], "h1", "{body}");
        assert_eq!(body["retryable"], true, "{body}");
        assert_eq!(body["kind"], "transport", "{body}");
        // Never reached, so the probe never ran: the fact the CLI sorts on.
        assert_eq!(body["ran"], false, "{body}");
        assert!(body["error"].is_string(), "{body}");
        // The failure body is the same `Ping` answer as the success body,
        // schema and all, rather than a hand-built object that could drift.
        assert_eq!(body["schema"], contract::SCHEMA, "{body}");
        // A failure is timed too, so a slow refusal reads as one.
        assert!(body["elapsed_ms"].is_number(), "{body}");
        assert_eq!(calls.load(Ordering::SeqCst), expected_calls, "{body}");
    }
}

/// B10: `on` narrows a sync to part of its profile and can never widen it.
#[tokio::test]
async fn a_sync_narrowed_to_part_of_its_profile_plans_that_part_and_cannot_widen() {
    let text = r#"
[hosts."h[1-3]"]
addr = "h[1-3].example"
tags = ["gpu"]

[hosts."h[4-6]"]
addr = "h[4-6].example"

[sync.push-code]
direction = "push"
sources = ["/path/that/does/not/exist/"]
to = "%gpu:/tmp/spacedeck-b10"

[groups]
work = ["h[1-6]"]
pair = ["h1", "h2"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-sync-narrow-{}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    );

    // A subset of the profile's `%gpu` (h1..h3): the plan names that subset.
    let (status, plan) = call(
        deck.clone(),
        post(
            "/api/v1/sync",
            &serde_json::json!({"profile": "push-code", "on": "@pair", "plan": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["h1", "h2"]), "{plan}");
    assert!(plan["plan_token"].as_str().is_some_and(|t| !t.is_empty()));

    // `@work` reaches h4..h6, which the profile never named: refused whole.
    let (status, refused) = call(
        deck.clone(),
        post(
            "/api/v1/sync",
            &serde_json::json!({"profile": "push-code", "on": "@work", "plan": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .is_some_and(|e| e.contains("widens")),
        "{refused}"
    );

    // One host outside the profile is enough to widen it.
    let (status, refused) = call(
        deck,
        post(
            "/api/v1/sync",
            &serde_json::json!({"profile": "push-code", "on": "h4", "plan": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .is_some_and(|e| e.contains("widens")),
        "{refused}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "planning reached a host");
}

/// The lifecycle journal is readable on this face, and never the
/// truth about the job.
#[tokio::test]
async fn a_job_detail_carries_its_lifecycle_journal_and_counts_what_it_could_not_read() {
    let (deck, job) = stored_job_with_journal("http");
    let (status, body) = call(deck, get(&format!("/api/v1/jobs/{job}"), Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["job_id"], job, "{body}");
    // The status file and the result line stay what they were: an event
    // never overrides them.
    assert_eq!(body["status"], "exited:3", "{body}");
    assert_eq!(body["result_line"], "result: 0.5", "{body}");
    let events = body["events"].as_array().expect("an events list");
    assert_eq!(
        events
            .iter()
            .map(|e| e["event"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["supervisor_started", "payload_started", "status_written"],
        "{body}"
    );
    assert!(
        events
            .iter()
            .all(|e| e["schema"] == "spacedeck/lifecycle-v1"),
        "{body}"
    );
    // One garbage line and one line another job wrote: counted, not shown.
    assert_eq!(body["events_skipped"], 2, "{body}");
    job_diagnostics_fixture::assert_tail(&body);
}

async fn assert_http_log_sizes(fixture: &StoredLogJob, ceiling: u64) {
    let expected_ceiling = usize::try_from(ceiling).expect("core log ceiling fits usize");
    let cases = [
        ("default", None, 64 * 1024),
        ("zero", Some(0), 0),
        ("one", Some(1), 0),
        ("ceiling", Some(ceiling), expected_ceiling),
        ("above-ceiling", Some(ceiling + 1), expected_ceiling),
        ("one-mib", Some(1024 * 1024), expected_ceiling),
        ("u64-max", Some(u64::MAX), expected_ceiling),
    ];

    for (label, requested, expected_len) in cases {
        let query = requested.map_or_else(String::new, |value| format!("?max_bytes={value}"));
        let (status, body) = call(
            fixture.deck.clone(),
            get(
                &format!("/api/v1/jobs/{}/logs{query}", fixture.job),
                Some(TOKEN),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{label}: log read failed");
        assert_eq!(body["ok"], true, "{label}: {body:?}");
        let text = body["text"].as_str().expect("HTTP log text");
        assert_eq!(text.len(), expected_len, "{label}: text length");
        assert_eq!(
            body["next_offset"],
            serde_json::json!(u64::try_from(expected_len).expect("log length fits u64")),
            "{label}"
        );
        assert_eq!(body["generation"], 7, "{label}");
    }

    for (label, requested, expected_len) in [
        ("stderr-default", None, 64 * 1024),
        ("stderr-above-ceiling", Some(ceiling + 1), expected_ceiling),
        ("stderr-u64-max", Some(u64::MAX), expected_ceiling),
    ] {
        let query = requested.map_or_else(
            || "?stderr=true".to_owned(),
            |value| format!("?max_bytes={value}&stderr=true"),
        );
        let (status, body) = call(
            fixture.deck.clone(),
            get(
                &format!("/api/v1/jobs/{}/logs{query}", fixture.job),
                Some(TOKEN),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{label}: log read failed");
        let text = body["text"].as_str().expect("HTTP stderr text");
        assert_eq!(text.len(), expected_len, "{label}: text length");
        assert!(text.starts_with("stderr\n"), "{label}: wrong stream");
        assert_eq!(
            body["next_offset"],
            serde_json::json!(u64::try_from(expected_len).expect("log length fits u64")),
            "{label}"
        );
    }
}

async fn assert_http_log_continuations(fixture: &StoredLogJob, ceiling: u64) {
    let (status, first) = call(
        fixture.deck.clone(),
        get(
            &format!("/api/v1/jobs/{}/logs?max_bytes=1", fixture.job),
            Some(TOKEN),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["text"], "");
    assert_eq!(first["next_offset"], 0);
    let (status, second) = call(
        fixture.deck.clone(),
        get(
            &format!(
                "/api/v1/jobs/{}/logs?offset={}&max_bytes=2",
                fixture.job, first["next_offset"]
            ),
            Some(TOKEN),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["text"], "é");
    assert_eq!(second["next_offset"], 2);
    let (status, third) = call(
        fixture.deck.clone(),
        get(
            &format!(
                "/api/v1/jobs/{}/logs?offset={}&max_bytes=10",
                fixture.job, second["next_offset"]
            ),
            Some(TOKEN),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(third["text"], "utf8-next:");
    assert_eq!(third["next_offset"], 12);

    let (status, boundary) = call(
        fixture.deck.clone(),
        get(
            &format!("/api/v1/jobs/{}/logs?max_bytes={ceiling}", fixture.job),
            Some(TOKEN),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(boundary["text"].as_str().unwrap().ends_with("CAP-"));
    assert_eq!(boundary["next_offset"], serde_json::json!(ceiling));
    let (status, continuation) = call(
        fixture.deck.clone(),
        get(
            &format!(
                "/api/v1/jobs/{}/logs?offset={ceiling}&max_bytes=32",
                fixture.job
            ),
            Some(TOKEN),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        continuation["text"]
            .as_str()
            .unwrap()
            .starts_with("BOUNDARY-NEXT")
    );
    assert_eq!(continuation["next_offset"], serde_json::json!(ceiling + 32));
}

#[tokio::test]
async fn job_logs_clamps_requested_bytes() {
    let fixture = log_bounds_fixture::stored_log_job("http");
    assert!(fixture.stdout_bytes > 1024 * 1024);
    assert!(fixture.stderr_bytes > 1024 * 1024);
    let ceiling = jobs::LOG_FOLLOW_CHUNK_BYTES;
    assert_http_log_sizes(&fixture, ceiling).await;
    assert_http_log_continuations(&fixture, ceiling).await;
    fixture.cleanup();
}

/// Every client error under `/api/v1` is the JSON envelope with a
/// `code`, including the ones the router and the extractors raise before a
/// handler runs — which answered an empty body or `text/plain` before.
#[tokio::test]
async fn every_refusal_under_the_api_is_json_with_a_code() {
    let raw = |method: &str, path: &str, content_type: Option<&str>, body: &str| {
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {TOKEN}"));
        if let Some(content_type) = content_type {
            builder = builder.header("Content-Type", content_type);
        }
        builder.body(Body::from(body.to_owned())).unwrap()
    };
    let cases = [
        (
            "unknown route",
            get("/api/v1/nope", Some(TOKEN)),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            "wrong method",
            raw("DELETE", "/api/v1/jobs", None, ""),
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_arguments",
        ),
        (
            "wrong body type",
            raw(
                "POST",
                "/api/v1/run",
                Some("application/json"),
                r#"{"hosts": 7, "command": ["true"]}"#,
            ),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_arguments",
        ),
        (
            "not JSON",
            raw("POST", "/api/v1/run", Some("application/json"), "{nope"),
            StatusCode::BAD_REQUEST,
            "invalid_arguments",
        ),
        (
            "no content type",
            raw("POST", "/api/v1/run", None, r#"{"hosts": "h1"}"#),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid_arguments",
        ),
        (
            "unparseable query value",
            get("/api/v1/history?limit=abc", Some(TOKEN)),
            StatusCode::BAD_REQUEST,
            "invalid_arguments",
        ),
        (
            "unknown query key",
            get("/api/v1/history?limt=3", Some(TOKEN)),
            StatusCode::BAD_REQUEST,
            "invalid_arguments",
        ),
        (
            "no token",
            get("/api/v1/plans", None),
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        ),
    ];
    for (what, request, status, code) in cases {
        let response = http::router(deck("refusal-json"), TOKEN.to_owned())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{what}");
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        assert!(
            content_type.starts_with("application/json"),
            "{what}: {content_type}"
        );
        if status == StatusCode::METHOD_NOT_ALLOWED {
            assert!(response.headers().contains_key("allow"), "{what}");
        }
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["ok"], false, "{what}: {body}");
        assert_eq!(body["code"], code, "{what}: {body}");
        assert!(
            body["error"].as_str().is_some_and(|e| !e.is_empty()),
            "{what}: {body}"
        );
    }
}

/// The listener's own refusals carry codes too, and a path outside `/api/v1`
/// keeps the answer it had.
#[tokio::test]
async fn the_listener_refusals_carry_codes_and_the_shell_is_untouched() {
    // The read-only token on a mutation: 403 `refused`, the MCP face's word.
    let (readonly_deck, dir) = deck_with_dir("refusal-readonly");
    let (status, body) = call_two_token(
        readonly_deck,
        Request::builder()
            .method("POST")
            .uri("/api/v1/run")
            .header("Authorization", format!("Bearer {READONLY}"))
            .header("Content-Type", "application/json")
            .body(Body::from(r#"{"hosts": "h1", "command": ["true"]}"#))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["code"], "refused", "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("read-only token")),
        "{body}"
    );
    assert!(
        !dir.join("audit.jsonl").exists(),
        "refusal wrote an audit record"
    );
    assert!(!dir.exists(), "refusal created plan-store state");

    // Outside `/api/v1` nothing changes: the shell's 404 is not the API's.
    let response = http::router(deck("refusal-shell"), TOKEN.to_owned())
        .oneshot(get("/nope", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(response.headers().get("content-type").is_none());
}

/// A cancel's fields are all optional, so it takes no body; a body
/// that is present is still read as JSON and refused when it is not.
#[tokio::test]
async fn a_cancel_needs_no_body_and_a_present_one_is_still_json() {
    let bodiless = Request::builder()
        .method("POST")
        .uri("/api/v1/jobs/not-a-job-id/cancel")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let (status, body) = call(deck("cancel-bodiless"), bodiless).await;
    // Past the body: the job id is what is refused now, not the media type.
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(
        !body["error"].as_str().unwrap().contains("Content-Type"),
        "{body}"
    );

    let form = Request::builder()
        .method("POST")
        .uri("/api/v1/jobs/not-a-job-id/cancel")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(Body::from("plan=true"))
        .unwrap();
    let (status, body) = call(deck("cancel-form"), form).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");

    let unknown = post(
        "/api/v1/jobs/not-a-job-id/cancel",
        &serde_json::json!({"grace": 3}),
    );
    let (status, body) = call(deck("cancel-unknown"), unknown).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
}

/// REV1-S1: a mutation's arguments are its body. A query string
/// on a non-GET route was ignored, so `POST /api/v1/run?plan=true` ran what
/// the caller meant as a preview; it is refused before any work.
#[tokio::test]
async fn a_mutation_with_a_query_string_is_refused_before_it_runs() {
    let (deck, calls) = counting_deck("post-query");
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/run?plan=true",
            &serde_json::json!({"hosts": "h1", "command": ["true"]}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(body["error"].as_str().unwrap().contains("plan"), "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the run went ahead");

    let bodiless = Request::builder()
        .method("POST")
        .uri("/api/v1/jobs/sd-01M0Q9KG24AKFRJAP7M14T8P3F/cancel?hosts=h1")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let (status, body) = call(deck.clone(), bodiless).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the cancel asked a host");

    // A GET keeps its declared query keys.
    let (status, body) = call(deck, get("/api/v1/history?limit=1", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// `require` accepts comma-separated values and merges repeated keys in order.
#[tokio::test]
async fn free_takes_its_required_tags_as_a_comma_separated_list() {
    for path in ["/api/v1/free?require=gpu", "/api/v1/free?require=gpu,fast"] {
        let (deck, calls) = counting_deck("free-require");
        let (status, body) = call(deck, get(path, Some(TOKEN))).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        // No fixture host carries `gpu`, so nothing qualified and nothing was
        // dialled: the filter was read, not ignored.
        assert_eq!(calls.load(Ordering::SeqCst), 0, "{path}: {body}");
    }
    // The fixture host has only `gpu`; both spellings ask for `gpu` and
    // `fast`, so either must filter it out before the transport is called.
    for path in [
        "/api/v1/free?require=gpu,fast",
        "/api/v1/free?require=gpu&require=fast",
    ] {
        let (deck, calls) = tagged_counting_deck("free-require-merged");
        let (status, body) = call(deck, get(path, Some(TOKEN))).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(calls.load(Ordering::SeqCst), 0, "{path}: {body}");
    }

    // The CLI spelling remains an alias, while naming both spellings is still
    // a duplicate rather than an order-dependent choice.
    for path in ["/api/v1/free?hosts=h1", "/api/v1/free?on=h1"] {
        let (deck, calls) = counting_deck("free-require-alias");
        let (status, body) = call(deck, get(path, Some(TOKEN))).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{path}: {body}");
    }
    let (deck, calls) = counting_deck("free-require-alias-duplicate");
    let (status, body) = call(deck, get("/api/v1/free?hosts=h1&on=h1", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "{body}");
}

/// REV1-S6: a ping that did not answer carries the refusal `code` beside its
/// row, as every other 503 under `/api/v1` does.
#[tokio::test]
async fn an_unanswered_ping_carries_a_code() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (deck, _dir) = deck_counting_usage(
        "ping-code",
        Arc::new(UnreachableTransport {
            calls: Arc::clone(&calls),
        }),
    );
    let (status, body) = call(deck, get("/api/v1/ping/h1", Some(TOKEN))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["ran"], false, "{body}");
}

/// REV2-S2: every `GET` route under `/api/v1` refuses a query key it does not
/// declare — including the routes that declare none — and says so as the
/// envelope. The event stream and the shell are not API reads and are not
/// touched.
#[tokio::test]
async fn every_get_route_refuses_an_unknown_query_key() {
    for path in [
        "/api/v1/fleet",
        "/api/v1/jobs",
        "/api/v1/jobs/sd-01M0Q9KG24AKFRJAP7M14T8P3F",
        "/api/v1/jobs/sd-01M0Q9KG24AKFRJAP7M14T8P3F/logs",
        "/api/v1/sync",
        "/api/v1/capabilities",
        "/api/v1/schema",
        "/api/v1/watch/op",
        "/api/v1/free",
        "/api/v1/ping/h1",
        "/api/v1/hosts/h1",
        "/api/v1/config/check",
        "/api/v1/sessions",
        "/api/v1/sessions/h1/main",
        "/api/v1/sessions/peek",
        "/api/v1/history",
        "/api/v1/ledger",
        "/api/v1/doctor",
        "/api/v1/gpus/idle",
        "/api/v1/plans",
    ] {
        let (deck, calls) = counting_deck("get-bogus");
        let (status, body) = call(deck, get(&format!("{path}?bogus=1"), Some(TOKEN))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert_eq!(body["code"], "invalid_arguments", "{path}: {body}");
        assert_eq!(calls.load(Ordering::SeqCst), 0, "{path} asked a host");
    }
    let response = http::router(deck("get-bogus-shell"), TOKEN.to_owned())
        .oneshot(get("/?bogus=1", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

/// REV2-S5: a mutation with a query string is still asked for its token
/// first; the query refusal is for a caller who may send one.
#[tokio::test]
async fn a_mutation_query_is_refused_after_the_token_is_checked() {
    let request = |token: Option<&str>| {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/api/v1/run?plan=true")
            .header("Content-Type", "application/json");
        if let Some(token) = token {
            builder = builder.header("Authorization", format!("Bearer {token}"));
        }
        builder
            .body(Body::from(r#"{"hosts": "h1", "command": ["true"]}"#))
            .unwrap()
    };
    let (status, body) = call_two_token(deck("query-no-token"), request(None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let (status, body) = call_two_token(deck("query-readonly"), request(Some(READONLY))).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = call_two_token(deck("query-full"), request(Some(TOKEN))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

/// R3-S2: a method the route does not accept is 405 whatever its query says,
/// and a query that names no key is told to go rather than to move nothing.
#[tokio::test]
async fn a_wrong_method_is_405_before_its_query_is_read() {
    for (method, path) in [
        ("DELETE", "/api/v1/jobs?x=1"),
        ("PUT", "/api/v1/run?x=1"),
        ("POST", "/api/v1/plans?x=1"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {TOKEN}"))
            .body(Body::empty())
            .unwrap();
        let (status, body) = call(deck("wrong-method-query"), request).await;
        assert_eq!(
            status,
            StatusCode::METHOD_NOT_ALLOWED,
            "{method} {path}: {body}"
        );
    }
    for query in ["?&", "?=1"] {
        let (deck, calls) = counting_deck("empty-query-keys");
        let (status, body) = call(
            deck,
            post(
                &format!("/api/v1/run{query}"),
                &serde_json::json!({"hosts": "h1", "command": ["true"]}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        let error = body["error"].as_str().unwrap();
        assert!(
            error.contains("remove the query string"),
            "{query}: {error}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

/// Restricts every directory from `leaf` up to `root` to 0700, so the fixture
/// does not depend on the process umask: target state refuses group-writable
/// path components.
fn restrict_tree(root: &Path, leaf: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for dir in leaf.ancestors().take_while(|dir| dir.starts_with(root)) {
        fs::set_permissions(dir, Permissions::from_mode(0o700)).unwrap();
    }
}

/// Seconds into the current UTC day, and today's weekday with Monday zero.
fn utc_now() -> (u64, usize) {
    let secs = SystemTime::now()
        .duration_since(std_time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // 1970-01-01 was a Thursday.
    (
        secs % 86_400,
        usize::try_from((secs / 86_400 + 3) % 7).unwrap(),
    )
}

/// A UTC `{tz, open, close}` window that opens `from` hours from now and
/// closes `to` hours from now: `(-1, 1)` is open, `(2, 3)` is closed.
fn utc_window(from: i64, to: i64) -> serde_json::Value {
    let minute = i64::try_from(utc_now().0 / 60).unwrap();
    let at = |hours: i64| {
        let minute = (minute + hours * 60).rem_euclid(24 * 60);
        format!("{:02}:{:02}", minute / 60, minute % 60)
    };
    serde_json::json!({"tz": "UTC", "open": at(from), "close": at(to)})
}

/// Three hosts that run here, each with a scratch state root, so a pick's
/// placement read never looks at the operator's: `p1` and `p2` are equally
/// free, so the name decides, and `p3` is reserved today. With
/// `reserve_p1`, `p1` is reserved as well and the same pick chooses `p2`.
/// Two decks over one directory share its plan store and audit log.
fn pick_deck(dir: &Path, reserve_p1: bool) -> Spacedeck {
    use std::fmt::Write as _;

    // A reservation names the days the host is open to a broad set, so two
    // days that are not today keep it out now, as the command line's test does.
    let days = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
    let today = utc_now().1;
    let reserve = format!(
        "reserve = {{ tz = \"UTC\", days = [{:?}, {:?}] }}\n",
        days[(today + 2) % 7],
        days[(today + 3) % 7]
    );
    let mut text = String::new();
    for name in ["p1", "p2", "p3"] {
        let root = dir.join(format!("{name}-state"));
        fs::create_dir_all(&root).unwrap();
        write!(
            text,
            "[hosts.{name}]\naddr = \"{name}.example\"\nslots = 1\nstate_root = {:?}\n",
            root.display().to_string()
        )
        .unwrap();
        if name == "p3" || (reserve_p1 && name == "p1") {
            text.push_str(&reserve);
        }
        text.push('\n');
    }
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new()),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
}

/// The audit records under `dir`, oldest first.
fn audit_records(dir: &Path) -> Vec<serde_json::Value> {
    fs::read_to_string(dir.join("audit.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// `POST /api/v1/run` with `pick`: the envelope carries `placement`
/// as the command line's does, the plan carries the same choice, and its
/// token confirms only the same policy and the same chosen host.
#[tokio::test]
async fn an_http_picked_run_names_its_choice_and_binds_policy_and_host_to_its_plan() {
    let dir = private_fixture_dir("pick-run");
    let deck = pick_deck(&dir, false);

    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/run",
            &serde_json::json!({"hosts": "@all", "command": ["printf", "picked"], "pick": true}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    let ran: Vec<&str> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["host"].as_str().unwrap())
        .collect();
    assert_eq!(ran, ["p1"], "{body}");
    assert_eq!(body["results"][0]["stdout"], "picked", "{body}");
    assert_eq!(body["placement"]["chosen"], "p1", "{body}");
    let excluded = body["placement"]["excluded"].as_array().unwrap();
    assert_eq!(excluded.len(), 1, "{body}");
    assert_eq!(excluded[0]["host"], "p3", "{body}");
    assert!(
        excluded[0]["reason"]
            .as_str()
            .unwrap()
            .contains("name the host to use it"),
        "{body}"
    );
    assert!(body.get("reserved").is_none(), "{body}");
    let records = audit_records(&dir);
    let last = records.last().unwrap();
    assert_eq!(last["action"], "run", "{last}");
    assert_eq!(last["picked"], true, "{last}");
    assert_eq!(last["hosts"], serde_json::json!(["p1"]), "{last}");

    let plan_body = serde_json::json!({
        "hosts": "@all", "command": ["true"], "pick": true, "plan": true,
    });
    let confirm = |token: &str| {
        serde_json::json!({
            "hosts": "@all", "command": ["true"], "pick": true, "plan_token": token,
        })
    };

    // A changed policy does not match the token.
    let (status, plan) = call(deck.clone(), post("/api/v1/run", &plan_body)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["p1"]), "{plan}");
    assert_eq!(plan["placement"]["chosen"], "p1", "{plan}");
    assert_eq!(plan["placement"]["excluded"][0]["host"], "p3", "{plan}");
    assert_eq!(audit_records(&dir).last().unwrap()["picked"], true);
    let mut changed = confirm(plan["plan_token"].as_str().unwrap());
    changed["window"] = utc_window(-1, 1);
    let (status, refused) = call(deck.clone(), post("/api/v1/run", &changed)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert_eq!(refused["code"], "plan_refused", "{refused}");

    // A fresh pick that chose another host does not match it either: the
    // same request, after the operator reserved `p1` for today.
    let (_, plan) = call(deck.clone(), post("/api/v1/run", &plan_body)).await;
    let token = plan["plan_token"].as_str().unwrap().to_owned();
    let reserved = pick_deck(&dir, true);
    let (_, elsewhere) = call(reserved.clone(), post("/api/v1/run", &plan_body)).await;
    assert_eq!(elsewhere["placement"]["chosen"], "p2", "{elsewhere}");
    let (status, refused) = call(reserved, post("/api/v1/run", &confirm(&token))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert_eq!(refused["code"], "plan_refused", "{refused}");

    // The same policy and the same choice confirm.
    let (_, plan) = call(deck.clone(), post("/api/v1/run", &plan_body)).await;
    let token = plan["plan_token"].as_str().unwrap().to_owned();
    let (status, done) = call(deck, post("/api/v1/run", &confirm(&token))).await;
    assert_eq!(status, StatusCode::OK, "{done}");
    assert_eq!(done["placement"]["chosen"], "p1", "{done}");
    // Every record of these picked requests says so: plans, confirmations
    // and executions alike.
    let trail = audit_records(&dir);
    assert!(
        trail
            .iter()
            .filter(|record| record["action"] == "run")
            .count()
            >= 5,
        "{trail:?}"
    );
    assert!(
        trail
            .iter()
            .filter(|record| record["action"] == "run")
            .all(|record| record["picked"] == true),
        "{trail:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// A pick's malformed keys, and a policy key without `pick`, are refused as
/// `invalid_arguments`; a closed window excludes every host and the refusal
/// carries them as `excluded`; neither contacts a host, plans or runs
/// anything.
#[tokio::test]
async fn an_http_pick_refuses_bad_keys_and_a_closed_window_without_contacting_a_host() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (deck, dir) = deck_counting_usage(
        "pick-refusals",
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
    );
    let run = |keys: serde_json::Value| {
        let mut body = serde_json::json!({"hosts": "@work", "command": ["true"]});
        for (key, value) in keys.as_object().unwrap() {
            body[key] = value.clone();
        }
        post("/api/v1/run", &body)
    };

    for (keys, status, sentence) in [
        (
            serde_json::json!({"window": utc_window(-1, 1)}),
            StatusCode::BAD_REQUEST,
            "window applies only with `pick: true`",
        ),
        (
            serde_json::json!({"pick": false, "unattended": {"idle_hours": 2}}),
            StatusCode::BAD_REQUEST,
            "unattended applies only with `pick: true`",
        ),
        (
            serde_json::json!({"pick": true, "min_disk_avail": "lots"}),
            StatusCode::BAD_REQUEST,
            "min_disk_avail \"lots\" is not a size such as 200G or 512M",
        ),
        (
            serde_json::json!({"pick": true, "window": {
                "tz": "Mars/Olympus_Mons", "open": "22:00", "close": "06:00",
            }}),
            StatusCode::BAD_REQUEST,
            "window:",
        ),
        (
            serde_json::json!({"pick": true, "prefer": "fastest"}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown variant `fastest`",
        ),
        (
            serde_json::json!({"pick": true, "window": {
                "tz": "UTC", "open": "22:00", "close": "06:00", "days": ["sat"],
            }}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown field `days`",
        ),
    ] {
        let (got, body) = call(deck.clone(), run(keys.clone())).await;
        assert_eq!(got, status, "{keys}: {body}");
        assert_eq!(body["code"], "invalid_arguments", "{keys}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains(sentence),
            "{keys}: {body}"
        );
    }

    let (status, body) = call(
        deck.clone(),
        run(serde_json::json!({"pick": true, "window": utc_window(2, 3)})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "no_eligible_host", "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("nothing ran"),
        "{body}"
    );
    let excluded = body["excluded"].as_array().unwrap();
    let hosts: Vec<&str> = excluded
        .iter()
        .map(|row| row["host"].as_str().unwrap())
        .collect();
    assert_eq!(hosts, ["h1", "h2", "h3", "h4", "h5", "h6"], "{body}");
    assert!(
        excluded.iter().all(|row| row["reason"]
            .as_str()
            .unwrap()
            .starts_with("outside the placement window")),
        "{body}"
    );

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        audit_records(&dir)
            .iter()
            .all(|record| record["action"] != "run"),
        "{:?}",
        audit_records(&dir)
    );
    assert!(
        fs::read_dir(dir.join("plans")).map_or(true, |mut entries| entries.next().is_none()),
        "a refused pick left a plan"
    );
    let _ = fs::remove_dir_all(&dir);
}

async fn replay(deck: &Spacedeck, body: serde_json::Value) -> (StatusCode, serde_json::Value) {
    call(deck.clone(), post("/api/v1/replay", &body)).await
}

/// A run recorded with a script file, a working directory and environment
/// names replays as that script: the file is read again, a name this server
/// does not have set refuses the replay by name, and nothing runs meanwhile.
#[tokio::test]
async fn a_recorded_script_run_replays_from_its_file_and_needs_its_environment() {
    let (deck, audit, calls) = recording_counting_deck("replay-script");
    let script = audit.with_file_name("job.sh").display().to_string();
    let recorded = |names: &[&str]| {
        let entry = AuditEntry::new(Face::Cli, "run")
            .on("h1")
            .hosts(["h1"])
            .script(Some(script.clone()))
            .cwd(Some("/srv/work".to_owned()))
            .env(names.iter().copied());
        deck.record(&entry);
        entry.id
    };
    let with_path = recorded(&["PATH"]);
    let unset = recorded(&["SPACEDECK_Q2_UNSET_ONE", "SPACEDECK_Q2_UNSET_TWO"]);

    let (status, body) = replay(&deck, serde_json::json!({"record_id": with_path})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let error = body["error"].as_str().expect("refusal text");
    assert!(
        error.starts_with(&format!("could not read {script}: ")),
        "{body}"
    );

    fs::write(&script, "echo replayed\n").unwrap();
    let (status, body) = replay(&deck, serde_json::json!({"record_id": unset})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"],
        format!(
            "record {unset} carried SPACEDECK_Q2_UNSET_ONE, SPACEDECK_Q2_UNSET_TWO, which are \
             not set for this server, so a replay would run without them"
        ),
        "{body}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0, "a refused replay ran");

    let (status, body) = replay(&deck, serde_json::json!({"record_id": with_path})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["replay_of"], with_path.as_str(), "{body}");
    assert!(calls.load(Ordering::SeqCst) > 0, "the replay ran nothing");
    let records = audit_records(audit.parent().expect("audit directory"));
    let replayed = records.last().expect("the replay's own record");
    assert_eq!(replayed["replay_of"], with_path.as_str(), "{replayed}");
    assert_eq!(
        replayed["argv"],
        serde_json::json!(["--script", script]),
        "{replayed}"
    );
    assert_eq!(replayed["script"], script.as_str(), "{replayed}");
    assert_eq!(replayed["cwd"], "/srv/work", "{replayed}");
    assert_eq!(replayed["env"], serde_json::json!(["PATH"]), "{replayed}");
}

const REPLAYED_MANIFEST: &str =
    "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n";

/// A submit record replays the manifest file it names, and only while that
/// file is still the one it submitted, under a fresh idempotency token.
#[tokio::test]
async fn a_recorded_submit_replays_only_its_unchanged_manifest_under_a_token() {
    let (deck, audit, calls) = recording_counting_deck("replay-submit");
    let manifest = audit.with_file_name("sweep.toml");
    let path = manifest.display().to_string();
    let entry = AuditEntry::new(Face::Server, "submit")
        .on("@work")
        .argv([path.clone()])
        .digest(Some(token::digest(REPLAYED_MANIFEST)));
    deck.record(&entry);
    let id = entry.id;
    let refusal = |body: serde_json::Value| body["error"].as_str().unwrap_or_default().to_owned();

    let (status, body) = replay(&deck, serde_json::json!({"record_id": id})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        refusal(body).starts_with(&format!(
            "record {id} is a submit, and replaying it needs an `idempotency_token`"
        )),
        "the token refusal changed"
    );

    let tokened = serde_json::json!({"record_id": id, "idempotency_token": "again-1"});
    let (status, body) = replay(&deck, tokened.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(refusal(body).starts_with(&format!("could not read {path}: ")));

    fs::write(&manifest, format!("{REPLAYED_MANIFEST}# edited\n")).unwrap();
    let (status, body) = replay(&deck, tokened.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        refusal(body).starts_with(&format!(
            "{path} has changed since record {id} submitted it"
        )),
        "the changed-manifest refusal changed"
    );

    // The unchanged file reaches the submit itself, which this fixture
    // refuses for want of a run authority: the replay adds no path around it.
    fs::write(&manifest, REPLAYED_MANIFEST).unwrap();
    let (status, body) = replay(&deck, tokened).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["run_error"]["kind"], "authority_required", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "a refused replay ran");
}

/// With a run authority the replayed submit is the ordinary coordinated
/// submit: it answers the submit's own plan, for the record's hosts.
#[tokio::test]
async fn a_replayed_submit_answers_the_submit_plan() {
    let deck = deck_with_authority("replay-submit-plan");
    let dir = private_fixture_dir("replay-submit-manifest");
    let manifest = dir.join("sweep.toml");
    fs::write(&manifest, REPLAYED_MANIFEST).unwrap();
    let entry = AuditEntry::new(Face::Server, "submit")
        .on("@work")
        .argv([manifest.display().to_string()])
        .digest(Some(token::digest(REPLAYED_MANIFEST)));
    deck.record(&entry);

    let (status, body) = replay(
        &deck,
        serde_json::json!({"record_id": entry.id, "idempotency_token": "again-2", "plan": true}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert!(body["plan_token"].as_str().is_some(), "{body}");
    assert!(body["run_id"].as_str().is_some(), "{body}");
    assert_eq!(body["hosts"].as_array().map(Vec::len), Some(6), "{body}");
}

/// A submit's run selector, plan token and idempotency token belong
/// together; a call that separates them is refused before any authority or
/// manifest is read.
#[tokio::test]
async fn a_submit_with_an_unbound_run_selector_or_token_is_refused() {
    let submit = |extra: serde_json::Value| {
        let mut body = serde_json::json!({"hosts": "@work", "manifest": REPLAYED_MANIFEST});
        for (key, value) in extra.as_object().expect("extra fields") {
            body[key] = value.clone();
        }
        call(
            deck_with_authority("unbound-submit"),
            post("/api/v1/submit", &body),
        )
    };
    let run_id = "e".repeat(64);

    let (status, body) =
        submit(serde_json::json!({"idempotency_token": "t", "run_id": run_id})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["run_error"]["kind"], "run_id_not_selectable", "{body}");

    let (status, body) =
        submit(serde_json::json!({"idempotency_token": "t", "plan_token": "abc"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["run_error"]["kind"], "planned_run_id_required",
        "{body}"
    );

    let (status, body) = submit(serde_json::json!({"idempotency_token": ""})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["error"], "idempotency_token is required and may not be empty",
        "{body}"
    );
}

/// One local host with an audit trail: a one-off transfer here is a real
/// local rsync, in this process.
fn local_recording_deck(name: &str) -> (Spacedeck, PathBuf) {
    let dir = private_fixture_dir(name);
    let (config, inventory) = Inventory::from_toml("[hosts.local]\nlocal = true\n").unwrap();
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::new(SshConfigFile::default(), "spacedeck-fixture".to_owned()),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
    );
    (deck, dir)
}

/// `copy` and `fetch` move the named path after confirmation,
/// answer one row per host, and leave a record each.
#[tokio::test]
async fn an_http_copy_and_fetch_move_the_named_path_and_record_it() {
    let (deck, dir) = local_recording_deck("one-off-transfer");
    let source = dir.join("payload.txt");
    fs::write(&source, "one-off payload\n").unwrap();
    let copied = private_fixture_subdir(&dir, "copied");
    let fetched = private_fixture_subdir(&dir, "fetched");

    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/copy",
            &serde_json::json!({
                "hosts": "local",
                "sources": [source.display().to_string()],
                "destination": format!("{}/", copied.display()),
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["direction"], "push", "{body}");
    assert_eq!(
        body["transfers"].as_array().map(Vec::len),
        Some(1),
        "{body}"
    );
    assert_eq!(body["transfers"][0]["host"], "local", "{body}");
    assert_eq!(body["transfers"][0]["ok"], true, "{body}");
    assert_eq!(body["transfers"][0]["exit"], 0, "{body}");
    assert_eq!(
        fs::read_to_string(copied.join("payload.txt")).expect("copied payload"),
        "one-off payload\n"
    );

    let (status, body) = call(
        deck,
        post(
            "/api/v1/fetch",
            &serde_json::json!({
                "hosts": "local",
                "remote": copied.join("payload.txt").display().to_string(),
                "into": format!("{}/", fetched.display()),
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["direction"], "pull", "{body}");
    assert_eq!(body["transfers"][0]["host"], "local", "{body}");
    assert_eq!(
        fs::read_to_string(fetched.join("payload.txt")).expect("fetched payload"),
        "one-off payload\n"
    );

    let actions: Vec<serde_json::Value> = audit_records(&dir)
        .into_iter()
        .map(|record| record["action"].clone())
        .collect();
    assert_eq!(actions, ["copy", "fetch"]);
}

/// A confirmed wake broadcasts from this machine and records itself; a relay
/// that cannot send refuses the whole wake with nothing sent or recorded.
///
/// The address is locally administered and belongs to no machine: the packet
/// is a UDP broadcast that nothing answers.
#[tokio::test]
async fn an_http_wake_broadcasts_from_here_and_refuses_an_unusable_relay() {
    let dir = private_fixture_dir("wake-send");
    let audit = dir.join("audit.jsonl");
    let (config, inventory) = Inventory::from_toml(
        "[hosts.sleeper]\naddr = \"sleeper.example\"\nmac = \"02:00:00:00:00:01\"\n\n\
         [hosts.relay]\naddr = \"relay.example\"\n",
    )
    .unwrap();
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(audit.clone())),
        None,
        None,
    );

    // The relay answers its capability probe with nothing it can send with.
    let (status, body) = call(
        deck.clone(),
        post(
            "/api/v1/wake",
            &serde_json::json!({"hosts": "sleeper", "via": "relay"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body["error"].as_str().is_some_and(|e| e.contains("relay")),
        "{body}"
    );
    assert!(
        audit_records(&dir).is_empty(),
        "a refused wake was recorded"
    );

    let (status, body) = call(
        deck,
        post("/api/v1/wake", &serde_json::json!({"hosts": "sleeper"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["sent"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(body["sent"][0]["host"], "sleeper", "{body}");
    assert_eq!(body["relayed"], serde_json::json!([]), "{body}");
    // Without a relay the wake went out exactly when the local packet did.
    assert_eq!(body["ok"], body["sent"][0]["sent"], "{body}");
    assert_eq!(
        body["sent"][0]["sent"],
        body["sent"][0]["error"].is_null(),
        "{body}"
    );
    let records = audit_records(&dir);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["action"], "wake", "{}", records[0]);
    assert_eq!(records[0]["hosts"], serde_json::json!(["sleeper"]));
}
