//! Client-side workflow refusal and private-channel contracts.

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::sync::Mutex;

use base64::Engine as _;
use base64::engine::general_purpose;
use serde_json::json;
use spacedeck_core::inventory::Host;
use spacedeck_core::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_core::workflow::{Acquire, Context};
use spacedeck_core::{render, workflow};

struct Recording {
    outcome: ExecOutcome,
    calls: Mutex<Vec<(String, Vec<u8>)>>,
}

impl Recording {
    fn answer(body: &serde_json::Value) -> Self {
        Self {
            outcome: ExecOutcome {
                exit: Some(0),
                stdout: body.to_string(),
                ..ExecOutcome::default()
            },
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl Transport for Recording {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls
            .lock()
            .unwrap()
            .push((command.into(), stdin.unwrap_or_default().to_vec()));
        Box::pin(async { Ok(self.outcome.clone()) })
    }
}

fn host() -> Host {
    Host {
        name: "target".into(),
        addr: "target.example".into(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some("/tmp/workflow-protocol-state".into()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn context() -> Context {
    Context {
        host: "target".into(),
        state_base: host().state_root,
        machine_id: "machine-a".into(),
        boot_id: "boot-a".into(),
        lease_id: "lease-a".into(),
        owner: "owner-a".into(),
        operation_id: "operation-a".into(),
        attempt_id: "attempt-a".into(),
        source_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        generation: 1,
    }
}

fn acquisition() -> Acquire {
    Acquire {
        machine_id: "machine-a".into(),
        boot_id: "boot-a".into(),
        owner: "owner-a".into(),
        operation_id: "operation-a".into(),
        attempt_id: "attempt-a".into(),
        source_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        token_digest: "0123456789abcdef".repeat(4),
        ttl_seconds: 300,
    }
}

fn response() -> serde_json::Value {
    json!({
        "schema": workflow::SCHEMA,
        "ok": true,
        "host": "target",
        "machine_id": "machine-a",
        "boot_id": "boot-a",
        "lease": null,
    })
}

fn lease_response() -> serde_json::Value {
    let mut body = response();
    let mut lease = serde_json::to_value(context()).unwrap();
    lease["state"] = json!("active");
    lease["expires_at"] = json!(2_000_000_000);
    lease["stages"] = json!([]);
    body["lease"] = lease;
    body
}

#[tokio::test]
async fn query_only_requests_read_only_action() {
    let transport = Recording::answer(&response());
    assert!(
        workflow::query(&transport, &host())
            .await
            .unwrap()
            .lease
            .is_none()
    );
    let calls = transport.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let request: serde_json::Value = serde_json::from_slice(&calls[0].1).unwrap();
    assert_eq!(
        request,
        json!({
            "action": "query", "host": "target", "state_base": "/tmp/workflow-protocol-state",
        })
    );
}

#[tokio::test]
async fn private_acquisition_fingerprint_only_travels_on_stdin() {
    let transport = Recording::answer(&lease_response());
    let input = acquisition();
    workflow::acquire(&transport, &host(), &input)
        .await
        .unwrap();
    let calls = transport.calls.lock().unwrap();
    assert!(!calls[0].0.contains(&input.token_digest));
    let request: serde_json::Value = serde_json::from_slice(&calls[0].1).unwrap();
    assert_eq!(request["token_digest"], input.token_digest);
    assert!(!format!("{input:?}").contains(&input.token_digest));
    assert!(
        !serde_json::to_string(&context())
            .unwrap()
            .contains("token_digest")
    );
}

#[tokio::test]
async fn acquisition_requires_exact_returned_authority() {
    for key in [
        "owner",
        "operation_id",
        "attempt_id",
        "source_digest",
        "boot_id",
    ] {
        let mut body = lease_response();
        body["lease"][key] = json!("wrong");
        let transport = Recording::answer(&body);
        assert!(
            workflow::acquire(&transport, &host(), &acquisition())
                .await
                .is_err()
        );
    }
    let transport = Recording::answer(&response());
    assert!(
        workflow::acquire(&transport, &host(), &acquisition())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn malformed_or_incompatible_evidence_never_proves_absence() {
    for malformed in [
        "{",
        r#"{"schema":"spacedeck/workflow-v1","schema":"spacedeck/workflow-v1","ok":true,"host":"target","machine_id":"machine-a","boot_id":"boot-a","lease":null}"#,
        r#"{"schema":"old","ok":true,"host":"target","machine_id":"machine-a","boot_id":"boot-a","lease":null}"#,
        r#"{"schema":"spacedeck/workflow-v1","ok":false,"host":"target","machine_id":"machine-a","boot_id":"boot-a","lease":null}"#,
        r#"{"schema":"spacedeck/workflow-v1","ok":true,"host":"target","machine_id":"machine-a","boot_id":"boot-a"}"#,
        r#"{"schema":"spacedeck/workflow-v1","ok":true,"host":"another","machine_id":"machine-a","boot_id":"boot-a","lease":null}"#,
    ] {
        let mut transport = Recording::answer(&response());
        transport.outcome.stdout = malformed.into();
        assert!(workflow::query(&transport, &host()).await.is_err());
    }
    for exit in [None, Some(1), Some(2)] {
        let mut transport = Recording::answer(&response());
        transport.outcome.exit = exit;
        assert!(workflow::query(&transport, &host()).await.is_err());
    }
    let mut transport = Recording::answer(&response());
    transport.outcome.truncated = true;
    assert!(workflow::query(&transport, &host()).await.is_err());
}

#[tokio::test]
async fn invalid_binding_and_ttl_refuse_before_transport() {
    let transport = Recording::answer(&response());
    let mut wrong = context();
    wrong.host = "another".into();
    assert!(
        workflow::release(&transport, &host(), &wrong)
            .await
            .is_err()
    );
    wrong = context();
    wrong.state_base = None;
    assert!(workflow::fence(&transport, &host(), &wrong).await.is_err());
    for seconds in [0, 29, 3601, u32::MAX] {
        assert!(
            workflow::renew(&transport, &host(), &context(), seconds)
                .await
                .is_err()
        );
    }
    let mut acquire = acquisition();
    acquire.source_digest = "not-a-digest".into();
    assert!(
        workflow::acquire(&transport, &host(), &acquire)
            .await
            .is_err()
    );
    assert!(transport.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unknown_or_ambiguous_stage_evidence_is_refused() {
    for stages in [
        json!([{"stage_id": "copy", "state": "unknown"}]),
        json!([{"stage_id": "copy", "state": "completed", "exit": -1}]),
        json!([{"stage_id": "copy", "state": "running", "pgid": 0}]),
        json!([
            {"stage_id": "copy", "state": "completed", "exit": 0},
            {"stage_id": "copy", "state": "running"},
        ]),
    ] {
        let mut body = lease_response();
        body["lease"]["stages"] = stages;
        assert!(
            workflow::query(&Recording::answer(&body), &host())
                .await
                .is_err()
        );
    }
    let mut body = lease_response();
    body["lease"]["state"] = json!("unknown");
    assert!(
        workflow::query(&Recording::answer(&body), &host())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn target_refusal_stays_a_refusal() {
    let mut transport = Recording::answer(&json!({
        "schema": workflow::SCHEMA,
        "ok": false,
        "error": {"code": "uncertain", "message": "query the existing lease"},
    }));
    transport.outcome.exit = Some(2);
    let error = workflow::acquire(&transport, &host(), &acquisition())
        .await
        .unwrap_err();
    assert!(matches!(error, workflow::WorkflowError::Refused { code, .. } if code == "uncertain"));
    assert_eq!(transport.calls.lock().unwrap().len(), 1);
}

#[test]
fn guard_preserves_argv_without_shell_interpretation() {
    let argv = vec![
        "printf".into(),
        "%s".into(),
        "a '$HOME' $(false) \\ b".into(),
    ];
    let wrapped = workflow::guarded_argv(&context(), "delivery", &argv).unwrap();
    assert_eq!(&wrapped[wrapped.len() - argv.len()..], &argv);
    assert_eq!(wrapped[5], "--");
    assert!(workflow::guarded_argv(&context(), "../escape", &argv).is_err());
    assert!(workflow::guarded_argv(&context(), "stage", &[]).is_err());
    assert!(workflow::guarded_argv(&context(), "stage", &["bad\0arg".into()]).is_err());
    let path = workflow::rsync_path(&context(), "delivery").unwrap();
    assert!(path.ends_with(" spacedeck-workflow"));
    assert!(path.len() <= render::WIRE_ARG_CEILING);
}

#[test]
fn guarded_argv_binds_external_work_policy_in_context() {
    let argv = vec!["true".to_owned()];
    let process_only = workflow::guarded_argv(&context(), "stage", &argv).unwrap();
    let external =
        workflow::guarded_argv_with_external_work(&context(), "stage", &argv, true).unwrap();

    let decode = |wrapped: &[String]| {
        let bytes = general_purpose::STANDARD.decode(&wrapped[4]).unwrap();
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    assert_eq!(decode(&process_only)["stage_id"], "stage");
    assert_eq!(decode(&process_only)["external_work"], false);
    assert_eq!(decode(&external)["external_work"], true);
    assert_ne!(wrapped_context(&process_only), wrapped_context(&external));
}

fn wrapped_context(wrapped: &[String]) -> &str {
    &wrapped[4]
}

#[test]
fn workflow_response_capabilities_are_optional_for_legacy_targets() {
    let parsed: workflow::Response = serde_json::from_value(response()).unwrap();
    assert!(parsed.capabilities.is_empty());
    let encoded = serde_json::to_string(&parsed).unwrap();
    assert!(!encoded.contains("capabilities"));

    let mut modern = response();
    modern["capabilities"] = json!(["subreaper-v1", "external-work-v1"]);
    let parsed: workflow::Response = serde_json::from_value(modern).unwrap();
    assert_eq!(
        parsed.capabilities,
        ["subreaper-v1".to_owned(), "external-work-v1".to_owned()]
    );

    let mut staged = lease_response();
    staged["lease"]["stages"] = json!([{
        "stage_id": "build",
        "external_work": true,
        "state": "completed",
    }]);
    let parsed: workflow::Response = serde_json::from_value(staged).unwrap();
    assert_eq!(parsed.lease.unwrap().stages[0].external_work, Some(true));
}
