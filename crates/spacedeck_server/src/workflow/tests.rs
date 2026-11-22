use super::{Action, ControlArgs, CopyArgs, DEFAULT_COPY_TIMEOUT, QueryArgs, SubmitArgs};
use crate::mcp::tests::CountingTransport;
use crate::state::Spacedeck;
use crate::{answers, state};
use rmcp::handler::server::wrapper::Json;
use rmcp::model::ErrorCode;
use spacedeck::env::SecretEnvironment;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck::workflow::{Acquire, Context, Lease, Response, WorkflowError};
use spacedeck::{Inventory, workflow};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, SystemTime};
use std::{fs, future, process, time};
use tokio::sync::mpsc;

struct RecordingTransport {
    calls: Arc<AtomicUsize>,
    output: String,
}

static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

#[test]
fn a_target_fault_refusal_is_an_internal_error_and_keeps_its_code() {
    let refused = |code: &str| {
        super::workflow_error(WorkflowError::Refused {
            code: code.to_owned(),
            message: "m".to_owned(),
        })
    };
    let busy = refused("busy");
    assert_eq!(busy.code, ErrorCode::INVALID_PARAMS);
    let fault = refused("corrupt_state");
    assert_eq!(fault.code, ErrorCode::INTERNAL_ERROR);
    assert_eq!(
        fault.data.as_ref().and_then(|data| data.get("code")),
        Some(&serde_json::json!("corrupt_state"))
    );
}

impl Transport for RecordingTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let output = self.output.clone();
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: output,
                ..ExecOutcome::default()
            })
        })
    }
}

fn deck(output: &str) -> (Spacedeck, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(RecordingTransport {
        calls: Arc::clone(&calls),
        output: output.to_owned(),
    });
    (deck_over(transport), calls)
}

fn deck_over(transport: Arc<dyn Transport>) -> Spacedeck {
    let (config, inventory) = Inventory::from_toml(
        r#"
[hosts.h1]
addr = "h1.example"
"#,
    )
    .expect("workflow fixture inventory");
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-mcp-{}-{}",
        process::id(),
        serial
    ));
    let _ = fs::remove_dir_all(&dir);
    Spacedeck::new_with_transport(
        config,
        inventory,
        transport,
        PlanStore::at(dir),
        None,
        None,
        None,
    )
}

fn acquire() -> Acquire {
    Acquire {
        machine_id: "machine".to_owned(),
        boot_id: "boot".to_owned(),
        owner: "owner".to_owned(),
        operation_id: "operation".to_owned(),
        attempt_id: "attempt".to_owned(),
        source_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        token_digest: "c".repeat(64),
        ttl_seconds: 300,
    }
}

fn context(host: &str) -> Context {
    Context {
        host: host.to_owned(),
        state_base: None,
        machine_id: "machine".to_owned(),
        boot_id: "boot".to_owned(),
        lease_id: "lease".to_owned(),
        owner: "owner".to_owned(),
        operation_id: "operation".to_owned(),
        attempt_id: "attempt".to_owned(),
        source_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        generation: 1,
    }
}

fn control_args(acquire: Acquire, plan: Option<bool>, token: Option<String>) -> ControlArgs {
    ControlArgs {
        action: Action::Acquire,
        host: "h1".to_owned(),
        acquire: Some(acquire),
        context: None,
        ttl_seconds: None,
        plan,
        plan_token: token,
    }
}

#[test]
fn submit_audit_argv_keeps_the_command_private() {
    assert_eq!(
        super::submit_safe_argv("bootstrap", false),
        [
            "workflow_submit",
            "--stage",
            "bootstrap",
            "--argv",
            "<private>"
        ]
    );
    assert_eq!(
        super::submit_safe_argv("bootstrap", true),
        [
            "workflow_submit",
            "--stage",
            "bootstrap",
            "--external-work",
            "--argv",
            "<private>"
        ]
    );
}

#[test]
fn external_work_defaults_to_process_only_when_mcp_field_is_omitted() {
    let mut value = serde_json::to_value(SubmitArgs {
        context: context("h1"),
        stage: "bootstrap".to_owned(),
        job_id: None,
        argv: vec!["true".to_owned()],
        external_work: false,
        env: SecretEnvironment::default(),
        plan: None,
        plan_token: None,
    })
    .expect("workflow submit JSON");
    value
        .as_object_mut()
        .expect("workflow submit object")
        .remove("external_work");
    let parsed: SubmitArgs = serde_json::from_value(value).expect("workflow submit defaults");
    assert!(!parsed.external_work);
}

#[test]
fn workflow_copy_default_timeout_is_bounded() {
    assert_eq!(DEFAULT_COPY_TIMEOUT, Duration::from_secs(45 * 60));
}

#[test]
fn workflow_copy_guard_binds_parent_and_rejects_named_user_paths() {
    let guarded = workflow::rsync_path_for_directory(&context("h1"), "snapshot", "/srv/workflow")
        .expect("workflow copy guard");
    let other = workflow::rsync_path_for_directory(&context("h1"), "snapshot", "/other/target")
        .expect("second workflow copy guard");
    assert_ne!(guarded, other);
    assert!(guarded.contains("SPACEDECK_SCRIPT_B64="), "{guarded}");
    assert!(guarded.contains("spacedeck-workflow"), "{guarded}");
    assert!(
        workflow::rsync_path_for_directory(&context("h1"), "snapshot", "~otheruser/workflow",)
            .is_err()
    );
}

#[test]
fn local_workflow_copy_wraps_rsync_and_binds_parent_creation() {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-local-copy-{}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let source = root.join("snapshots/source");
    let destination = root.join("destination/nested");
    fs::create_dir_all(&source).unwrap();
    let text = format!(
        "[hosts.local]\nlocal = true\n\n[groups]\nwork = [\"local\"]\n\n[sync.workflow]\ndirection = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:{}\"\n",
        source.display().to_string(),
        destination.display()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(RecordingTransport {
            calls: Arc::new(AtomicUsize::new(0)),
            output: String::new(),
        }),
        PlanStore::at(root.join("plans")),
        None,
        None,
        None,
    );
    let args = CopyArgs {
        profile: "workflow".to_owned(),
        source: source.display().to_string(),
        destination: destination.display().to_string(),
        context: Context {
            host: "local".to_owned(),
            state_base: None,
            machine_id: "machine".to_owned(),
            boot_id: "boot".to_owned(),
            lease_id: "lease".to_owned(),
            owner: "owner".to_owned(),
            operation_id: "operation".to_owned(),
            attempt_id: "attempt".to_owned(),
            source_digest: "a".repeat(64),
            parameters_digest: "b".repeat(64),
            generation: 1,
        },
        stage: "nested-copy".to_owned(),
        plan: Some(true),
        plan_token: None,
    };
    let prepared = super::prepare_copy(&deck, &args).unwrap();
    assert!(!prepared.transfer.destination_is_remote);
    assert!(prepared.transfer.mkpath);
    assert!(
        prepared
            .transfer
            .argv
            .first()
            .is_some_and(|argument| argument == "python3")
    );
    assert!(
        prepared
            .transfer
            .local
            .as_ref()
            .is_some_and(|local| local.parent_guarded)
    );
    assert!(
        prepared
            .transfer
            .argv
            .iter()
            .any(|argument| argument == "rsync")
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn remote_workflow_copy_replaces_profile_mkpath_wrapper_with_guard() {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-remote-copy-{}-{serial}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let source = root.join("snapshots/source");
    fs::create_dir_all(&source).unwrap();
    let text = format!(
        "[hosts.remote]\naddr = \"remote.example\"\n\n[groups]\nwork = [\"remote\"]\n\n[sync.workflow]\ndirection = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:/remote/target\"\n",
        source.display().to_string()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(RecordingTransport {
            calls: Arc::new(AtomicUsize::new(0)),
            output: String::new(),
        }),
        PlanStore::at(root.join("plans")),
        None,
        None,
        None,
    );
    let args = CopyArgs {
        profile: "workflow".to_owned(),
        source: source.display().to_string(),
        destination: "/remote/target".to_owned(),
        context: context("remote"),
        stage: "nested-copy".to_owned(),
        plan: Some(true),
        plan_token: None,
    };
    let prepared = super::prepare_copy(&deck, &args).unwrap();
    assert!(prepared.transfer.destination_is_remote);
    assert!(prepared.transfer.mkpath);
    let wrappers: Vec<_> = prepared
        .transfer
        .argv
        .iter()
        .filter(|argument| argument.starts_with("--rsync-path="))
        .collect();
    assert_eq!(wrappers.len(), 1, "{:?}", prepared.transfer.argv);
    assert!(wrappers[0].contains("SPACEDECK_SCRIPT_B64="));
    let _ = fs::remove_dir_all(root);
}

#[test]
fn workflow_copy_rejects_rsync_escape_arguments() {
    for argument in [
        "--rsync-path=unsafe",
        "--daemon",
        "--rsh=unsafe",
        "-e",
        "-essh",
        "--remote-option=--rsync-path=unsafe",
        "-M--rsync-path=unsafe",
        "--delete-after",
        "--dry-run",
        "--files-from=list",
        "--remove-source-files",
    ] {
        assert!(
            super::reject_unsafe_rsync_args(&[argument.to_owned()]).is_err(),
            "{argument}"
        );
    }
    assert!(super::reject_unsafe_rsync_args(&["--stats".to_owned()]).is_ok());
    assert!(super::is_rsync_daemon_destination("@targets::module"));
    assert!(!super::is_rsync_daemon_destination(
        "@targets:/srv/workflow"
    ));
}

#[tokio::test]
async fn query_uses_the_read_only_workflow_transport_once() {
    let output = serde_json::json!({
        "schema": "spacedeck/workflow-v1",
        "ok": true,
        "host": "h1",
        "machine_id": "machine",
        "boot_id": "boot",
        "capabilities": ["subreaper-v1", "external-work-v1"],
        "lease": null,
    })
    .to_string();
    let (deck, calls) = deck(&output);
    let Json(answer) = super::query(
        &deck,
        QueryArgs {
            host: "h1".to_owned(),
        },
    )
    .await
    .expect("workflow query");
    assert_eq!(answer.host, "h1");
    assert_eq!(answer.machine_id, "machine");
    assert_eq!(answer.capabilities, ["subreaper-v1", "external-work-v1"]);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn plan_only_control_makes_no_remote_call() {
    let (deck, calls) = deck("");
    let Json(answer) = super::control(&deck, control_args(acquire(), Some(true), None))
        .await
        .expect("workflow control plan");
    assert!(matches!(answer, answers::Gated::Plan(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// A transport on which every host refuses the connection.
fn unreachable() -> Arc<CountingTransport> {
    Arc::new(CountingTransport {
        calls: Arc::default(),
    })
}

/// A submit whose host could not be reached says which host and that a
/// retry may help, as the CLI does, rather than a bare internal error.
#[tokio::test]
async fn an_unreachable_submit_keeps_its_host_and_retryability() {
    let deck = deck_over(unreachable());
    let args = |plan: Option<bool>, plan_token: Option<String>| SubmitArgs {
        context: context("h1"),
        stage: "bootstrap".to_owned(),
        job_id: None,
        argv: vec!["true".to_owned()],
        external_work: false,
        env: SecretEnvironment::default(),
        plan,
        plan_token,
    };
    let Json(answer) = super::submit(&deck, args(Some(true), None))
        .await
        .expect("workflow submit plan");
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only submit returned an execution answer");
    };
    let Err(error) = super::submit(&deck, args(None, Some(plan.plan_token))).await else {
        panic!("a submit to an unreachable host succeeded");
    };
    let data = error.data.expect("structured submit failure");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "h1", "{data}");
    assert_eq!(data["retryable"], true, "{data}");
}

/// A stage is new work: outside the host's own window a submit neither
/// plans nor runs and contacts nothing, while lease bookkeeping still
/// answers.
#[tokio::test]
async fn a_submit_outside_the_host_window_is_refused_before_transport() {
    // A UTC window opening two hours from now and closing an hour later.
    let now = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs();
    let edge = |hours: u64| {
        let minute = ((now / 60) + hours * 60) % (24 * 60);
        format!("{:02}:{:02}", minute / 60, minute % 60)
    };
    let (config, inventory) = Inventory::from_toml(&format!(
        "[hosts.h1]\naddr = \"h1.example\"\nwindow = {{ tz = \"UTC\", open = {:?}, close = {:?} }}\n",
        edge(2),
        edge(3),
    ))
    .expect("windowed workflow fixture inventory");
    let calls = Arc::new(AtomicUsize::new(0));
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-window-{}-{}",
        process::id(),
        serial
    ));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(RecordingTransport {
            calls: Arc::clone(&calls),
            output: String::new(),
        }),
        PlanStore::at(dir),
        None,
        None,
        None,
    );
    for plan in [Some(true), None] {
        let Err(error) = super::submit(
            &deck,
            SubmitArgs {
                context: context("h1"),
                stage: "bootstrap".to_owned(),
                job_id: None,
                argv: vec!["true".to_owned()],
                external_work: false,
                env: SecretEnvironment::default(),
                plan,
                plan_token: None,
            },
        )
        .await
        else {
            panic!("a stage outside the host window was accepted ({plan:?})");
        };
        let data = error.data.expect("structured window refusal");
        assert_eq!(data["code"], "no_eligible_host", "{data}");
        assert!(
            error.message.contains("h1: host window closed — UTC "),
            "{}",
            error.message
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let Json(answer) = super::control(&deck, control_args(acquire(), Some(true), None))
        .await
        .expect("lease bookkeeping ignores the window");
    assert!(matches!(answer, answers::Gated::Plan(_)));
}

#[tokio::test]
async fn invalid_context_is_refused_before_transport() {
    let (deck, calls) = deck("");
    let Err(error) = super::submit(
        &deck,
        SubmitArgs {
            context: context("other"),
            stage: "bootstrap".to_owned(),
            job_id: None,
            argv: vec!["echo".to_owned(), "private".to_owned()],
            external_work: false,
            env: SecretEnvironment::default(),
            plan: None,
            plan_token: None,
        },
    )
    .await
    else {
        panic!("a context for another host was accepted");
    };
    assert!(!error.message.is_empty(), "{error:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn changing_private_inputs_rejects_a_plan_token() {
    let (deck, calls) = deck("");
    let Json(answer) = super::control(&deck, control_args(acquire(), Some(true), None))
        .await
        .expect("workflow control plan");
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only control returned an execution answer");
    };
    let mut changed = acquire();
    changed.token_digest = "d".repeat(64);
    let Err(error) =
        super::control(&deck, control_args(changed, None, Some(plan.plan_token))).await
    else {
        panic!("changed private inputs spent this plan");
    };
    assert!(error.message.to_string().contains("plan"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn workflow_copy_refuses_when_blocking_admission_is_full() {
    let root = spacedeck_test_support::scratch("workflow-copy-admission");
    let source = root.join("snapshots/source");
    let destination = root.join("destination/nested");
    fs::create_dir_all(&source).expect("private workflow snapshot source");
    let config_text = format!(
        "[hosts.local]\nlocal = true\n\n[groups]\nwork = [\"local\"]\n\n[sync.workflow]\ndirection = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:{}\"\n",
        source.display().to_string(),
        destination.display()
    );
    let (config, inventory) = Inventory::from_toml(&config_text).expect("copy fixture config");
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(RecordingTransport {
            calls: Arc::new(AtomicUsize::new(0)),
            output: String::new(),
        }),
        PlanStore::at(root.join("plans")),
        None,
        None,
        None,
    );
    let copy_args = |plan, plan_token| CopyArgs {
        profile: "workflow".to_owned(),
        source: source.display().to_string(),
        destination: destination.display().to_string(),
        context: context("local"),
        stage: "nested-copy".to_owned(),
        plan,
        plan_token,
    };
    let Json(answer) = super::copy(&deck, copy_args(Some(true), None))
        .await
        .expect("workflow copy plan");
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only copy returned an execution answer");
    };

    let release = Arc::new((Mutex::new(false), Condvar::new()));
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let blockers: Vec<_> = (0..state::DEFAULT_BLOCKING_READS)
        .map(|_| {
            let deck = deck.clone();
            let release = Arc::clone(&release);
            let started_tx = started_tx.clone();
            tokio::spawn(async move {
                deck.run_blocking(move || {
                    started_tx
                        .send(())
                        .expect("signal admitted blocking operation");
                    let (lock, wake) = &*release;
                    let mut released = lock.lock().expect("blocking release lock");
                    while !*released {
                        released = wake.wait(released).expect("blocking release wake");
                    }
                })
                .await
                .expect("blocking operation completed");
            })
        })
        .collect();
    drop(started_tx);
    for _ in 0..state::DEFAULT_BLOCKING_READS {
        started_rx.recv().await.expect("all blocking permits held");
    }
    assert_eq!(deck.blocking_reads_available(), 0);

    let result = super::copy(&deck, copy_args(None, Some(plan.plan_token))).await;

    let (lock, wake) = &*release;
    *lock.lock().expect("blocking release lock") = true;
    wake.notify_all();
    for blocker in blockers {
        blocker.await.expect("blocking admission task");
    }
    let destination_was_created = destination.parent().is_some_and(Path::exists);
    let _ = fs::remove_dir_all(&root);

    let Err(error) = result else {
        panic!("workflow copy proceeded while blocking admission was full");
    };
    let data = error.data.expect("structured blocking admission refusal");
    assert_eq!(data["code"], "busy", "{data}");
    assert!(
        !destination_was_created,
        "copy created its destination parent"
    );
}

/// What a target answers a lifecycle control with: the lease, in `state`.
fn lease_response(context: &Context, state: &str) -> String {
    serde_json::to_string(&Response {
        schema: "spacedeck/workflow-v1".to_owned(),
        ok: true,
        host: context.host.clone(),
        machine_id: context.machine_id.clone(),
        boot_id: context.boot_id.clone(),
        capabilities: Vec::new(),
        lease: Some(Lease {
            context: context.clone(),
            state: state.to_owned(),
            expires_at: 4_000_000_000.0,
            stages: Vec::new(),
        }),
    })
    .expect("workflow response JSON")
}

fn lifecycle_args(action: Action, ttl_seconds: Option<u32>) -> ControlArgs {
    ControlArgs {
        action,
        host: "h1".to_owned(),
        acquire: (action == Action::Acquire).then(acquire),
        context: (action != Action::Acquire).then(|| context("h1")),
        ttl_seconds,
        plan: None,
        plan_token: None,
    }
}

/// Plans a control, then confirms it with the plan's token.
async fn confirmed_control(
    deck: &Spacedeck,
    args: impl Fn() -> ControlArgs,
) -> Result<super::ControlAnswer, rmcp::ErrorData> {
    let mut plan = args();
    plan.plan = Some(true);
    let Json(answer) = super::control(deck, plan).await?;
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only control returned an execution answer");
    };
    let mut confirm = args();
    confirm.plan_token = Some(plan.plan_token);
    let Json(answer) = super::control(deck, confirm).await?;
    let answers::Gated::Done(done) = answer else {
        panic!("a confirmed control returned another plan");
    };
    Ok(done)
}

/// Each lifecycle action reaches the target once, as that action, and
/// answers the lease the target moved to.
#[tokio::test]
async fn a_confirmed_control_applies_its_own_action_once() {
    let mut fenced = context("h1");
    fenced.generation += 1;
    for (action, ttl_seconds, answered, state) in [
        (Action::Acquire, None, context("h1"), "active"),
        (Action::Renew, Some(300), context("h1"), "active"),
        (Action::Fence, None, fenced, "fenced"),
        (Action::Release, None, context("h1"), "released"),
    ] {
        let (deck, calls) = deck(&lease_response(&answered, state));
        let done = confirmed_control(&deck, || lifecycle_args(action, ttl_seconds))
            .await
            .unwrap_or_else(|error| panic!("{}: {error:?}", action.as_str()));
        assert_eq!(done.action, action.as_str());
        assert_eq!(done.response.host, "h1");
        let lease = done.response.lease.expect("the control answered a lease");
        assert_eq!(lease.state, state, "{}", action.as_str());
        assert_eq!(lease.context, answered, "{}", action.as_str());
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{}", action.as_str());
    }
}

/// A lease the target answers in the wrong state is a protocol fault of that
/// action: a release answered as a fence is not a release.
#[tokio::test]
async fn a_control_answered_as_another_transition_is_an_internal_error() {
    let (deck, calls) = deck(&lease_response(&context("h1"), "fenced"));
    let error = confirmed_control(&deck, || lifecycle_args(Action::Release, None))
        .await
        .expect_err("a release answered as fenced was accepted");
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    assert_eq!(error.message, "transition binding or state mismatch");
    assert_eq!(error.data, None);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Lifecycle inputs the target would reject are refused here, before the
/// plan and before any contact.
#[tokio::test]
async fn invalid_lifecycle_inputs_are_refused_before_transport() {
    let (deck, calls) = deck("");
    let mut bad_digest = acquire();
    bad_digest.token_digest = "short".to_owned();
    let Err(error) = super::control(&deck, control_args(bad_digest, Some(true), None)).await else {
        panic!("an acquire with a malformed digest was planned");
    };
    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert_eq!(error.data, None);

    let mut fence_with_ttl = lifecycle_args(Action::Fence, Some(60));
    fence_with_ttl.plan = Some(true);
    let Err(error) = super::control(&deck, fence_with_ttl).await else {
        panic!("a fence with a ttl was planned");
    };
    assert_eq!(
        error.message,
        "ttl_seconds is only valid for workflow renew"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// Confirms an acquire over `transport`, which must fail with `expect` as
/// an internal error, and returns that error.
async fn failed_acquire(transport: Arc<dyn Transport>, expect: &str) -> rmcp::ErrorData {
    let deck = deck_over(transport);
    let error = confirmed_control(&deck, || lifecycle_args(Action::Acquire, None))
        .await
        .expect_err(expect);
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    error
}

/// An unreachable host fails a control as `unreachable` with the host, and
/// never as retryable: a lost answer may be a control that was delivered.
#[tokio::test]
async fn an_unreachable_control_is_not_retryable() {
    let error = failed_acquire(unreachable(), "a control to an unreachable host succeeded").await;
    let data = error.data.expect("structured control failure");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "h1", "{data}");
    assert_eq!(data["retryable"], false, "{data}");
}

struct Silent;

impl Transport for Silent {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(future::pending())
    }
}

/// A target that never answers a control times out with advice to query
/// ownership first, because the control may have been applied.
#[tokio::test(start_paused = true)]
async fn a_control_that_never_answers_times_out_without_inviting_a_retry() {
    let error = failed_acquire(Arc::new(Silent), "a control nobody answered succeeded").await;
    assert_eq!(
        error.message,
        "workflow control timed out; query ownership before retrying"
    );
    let data = error.data.expect("structured timeout");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["retryable"], false, "{data}");
}

/// A local-host copy fixture: the profile text under `[sync.workflow]`, a
/// private state root, and the prepared source and destination paths.
struct CopyFixture {
    root: PathBuf,
    deck: Spacedeck,
}

impl CopyFixture {
    fn new(name: &str, profile: impl FnOnce(&Path) -> String) -> Self {
        let root = spacedeck_test_support::scratch(name);
        fs::create_dir_all(root.join("snapshots/source")).expect("workflow snapshot source");
        fs::write(root.join("snapshots/source/payload.txt"), "payload\n").expect("payload");
        fs::write(root.join("snapshots/file"), "not a directory\n").expect("plain file");
        fs::create_dir_all(root.join("elsewhere")).expect("unrelated directory");
        let text = format!(
            "[hosts.local]\nlocal = true\nstate_root = {:?}\n\n[hosts.remote]\naddr = \"remote.example\"\n\n\
             [groups]\nwork = [\"local\"]\nother = [\"remote\"]\n\n[sync.workflow]\n{}",
            root.join("state").display().to_string(),
            profile(&root)
        );
        let (config, inventory) = Inventory::from_toml(&text).expect("copy fixture config");
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(RecordingTransport {
                calls: Arc::new(AtomicUsize::new(0)),
                output: String::new(),
            }),
            PlanStore::at(root.join("plans")),
            None,
            None,
            None,
        );
        Self { root, deck }
    }

    fn push_profile(root: &Path) -> String {
        format!(
            "direction = \"push\"\nmkpath = true\nsources = [{:?}]\nto = \"@work:{}\"\n",
            root.join("snapshots").display().to_string(),
            root.join("destination/nested").display()
        )
    }

    fn args(&self, source: &str) -> CopyArgs {
        let mut context = context("local");
        context.state_base = Some(self.root.join("state").display().to_string());
        CopyArgs {
            profile: "workflow".to_owned(),
            source: source.to_owned(),
            destination: self.root.join("destination/nested").display().to_string(),
            context,
            stage: "nested-copy".to_owned(),
            plan: Some(true),
            plan_token: None,
        }
    }

    async fn refusal(&self, args: CopyArgs) -> String {
        let Err(error) = super::copy(&self.deck, args).await else {
            panic!("the copy was planned");
        };
        assert_eq!(error.code, ErrorCode::INVALID_PARAMS, "{error:?}");
        error.message.into_owned()
    }
}

impl Drop for CopyFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Only a directory snapshot under one of the profile's source roots may be
/// copied; everything else is refused by name before a plan exists.
#[tokio::test]
async fn workflow_copy_refuses_a_source_that_is_not_a_prepared_snapshot() {
    let fixture = CopyFixture::new("workflow-copy-source", CopyFixture::push_profile);
    let at = |relative: &str| fixture.root.join(relative).display().to_string();
    for (source, refusal) in [
        (
            String::new(),
            "workflow_copy source is empty or contains NUL",
        ),
        (
            at("snapshots/../snapshots/source"),
            "workflow_copy source may not contain '..'",
        ),
        (
            at("snapshots/file"),
            "workflow_copy source must be a regular directory snapshot",
        ),
        (
            at("elsewhere"),
            "workflow_copy source must be under a configured sync profile source root",
        ),
    ] {
        assert_eq!(fixture.refusal(fixture.args(&source)).await, refusal);
    }
    let missing = fixture.refusal(fixture.args(&at("snapshots/absent"))).await;
    assert!(
        missing.starts_with("workflow_copy source is unavailable: "),
        "{missing}"
    );
    let Json(answer) = super::copy(&fixture.deck, fixture.args(&at("snapshots/source")))
        .await
        .expect("a prepared snapshot under the source root is planned");
    assert!(matches!(answer, answers::Gated::Plan(_)));
}

/// The profile decides what a workflow copy may be: a plain push to the
/// context host and to exactly the configured destination.
#[tokio::test]
async fn workflow_copy_refuses_a_profile_or_destination_it_cannot_guard() {
    let source =
        |fixture: &CopyFixture| fixture.root.join("snapshots/source").display().to_string();

    let pull = CopyFixture::new("workflow-copy-pull", |root| {
        format!(
            "direction = \"pull\"\nfrom = \"@work:/srv/data\"\ninto = {:?}\n",
            root.join("pulled").display().to_string()
        )
    });
    assert_eq!(
        pull.refusal(pull.args(&source(&pull))).await,
        "workflow_copy requires a configured push profile"
    );

    let deleting = CopyFixture::new("workflow-copy-delete", |root| {
        format!("{}delete = true\n", CopyFixture::push_profile(root))
    });
    assert_eq!(
        deleting.refusal(deleting.args(&source(&deleting))).await,
        "workflow_copy requires a non-deleting push profile without verify hooks"
    );

    let elsewhere = CopyFixture::new("workflow-copy-other-host", |root| {
        CopyFixture::push_profile(root).replace("@work:", "@other:")
    });
    assert_eq!(
        elsewhere.refusal(elsewhere.args(&source(&elsewhere))).await,
        "workflow_copy profile must include the exact context host"
    );

    let fixture = CopyFixture::new("workflow-copy-destination", CopyFixture::push_profile);
    let mut moved = fixture.args(&source(&fixture));
    moved.destination = fixture.root.join("destination/other").display().to_string();
    assert_eq!(
        fixture.refusal(moved).await,
        "workflow_copy destination must equal the configured profile destination"
    );
}

/// A confirmed copy runs the guarded transfer. The guard is the target's
/// own check of the lease the context names, so with no such lease the copy
/// is answered as failed and nothing reaches the destination.
#[tokio::test]
async fn a_confirmed_workflow_copy_without_a_target_lease_moves_nothing() {
    let fixture = CopyFixture::new("workflow-copy-unleased", CopyFixture::push_profile);
    let source = fixture.root.join("snapshots/source").display().to_string();
    let Json(answer) = super::copy(&fixture.deck, fixture.args(&source))
        .await
        .expect("workflow copy plan");
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only copy returned an execution answer");
    };
    let mut confirm = fixture.args(&source);
    confirm.plan = None;
    confirm.plan_token = Some(plan.plan_token);

    let Json(answer) = super::copy(&fixture.deck, confirm)
        .await
        .expect("a transfer the guard refused is still an answer");
    let answers::Gated::Done(done) = answer else {
        panic!("a confirmed copy returned another plan");
    };
    assert!(!done.ok, "{done:?}");
    assert_ne!(done.exit, 0, "{done:?}");
    assert_eq!(done.host, "local");
    assert_eq!(done.stage, "nested-copy");
    assert_eq!(
        done.destination,
        fixture
            .root
            .join("destination/nested")
            .display()
            .to_string()
    );
    assert!(
        !fixture.root.join("destination/nested/payload.txt").exists(),
        "an unleased copy reached its destination"
    );
}
