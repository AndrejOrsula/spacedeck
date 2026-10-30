use super::{
    Action, ControlArgs, CopyArgs, DEFAULT_COPY_TIMEOUT, QueryArgs, SubmitArgs, control,
    is_rsync_daemon_destination, prepare_copy, query, reject_unsafe_rsync_args, submit_safe_argv,
    workflow_error,
};
use crate::answers;
use crate::state::Spacedeck;
use rmcp::handler::server::wrapper::Json;
use spacedeck::Inventory;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck::workflow::{Acquire, Context};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

struct RecordingTransport {
    calls: Arc<AtomicUsize>,
    output: String,
}

static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

#[test]
fn a_target_fault_refusal_is_an_internal_error_and_keeps_its_code() {
    let refused = |code: &str| {
        workflow_error(spacedeck::workflow::WorkflowError::Refused {
            code: code.to_owned(),
            message: "m".to_owned(),
        })
    };
    let busy = refused("busy");
    assert_eq!(busy.code, rmcp::model::ErrorCode::INVALID_PARAMS);
    let fault = refused("corrupt_state");
    assert_eq!(fault.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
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
        std::process::id(),
        serial
    ));
    let _ = std::fs::remove_dir_all(&dir);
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
        submit_safe_argv("bootstrap", false),
        [
            "workflow_submit",
            "--stage",
            "bootstrap",
            "--argv",
            "<private>"
        ]
    );
    assert_eq!(
        submit_safe_argv("bootstrap", true),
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
        env: spacedeck::env::SecretEnvironment::default(),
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
    let guarded =
        spacedeck::workflow::rsync_path_for_directory(&context("h1"), "snapshot", "/srv/workflow")
            .expect("workflow copy guard");
    let other =
        spacedeck::workflow::rsync_path_for_directory(&context("h1"), "snapshot", "/other/target")
            .expect("second workflow copy guard");
    assert_ne!(guarded, other);
    assert!(guarded.contains("SPACEDECK_SCRIPT_B64="), "{guarded}");
    assert!(guarded.contains("spacedeck-workflow"), "{guarded}");
    assert!(
        spacedeck::workflow::rsync_path_for_directory(
            &context("h1"),
            "snapshot",
            "~otheruser/workflow",
        )
        .is_err()
    );
}

#[test]
fn local_workflow_copy_wraps_rsync_and_binds_parent_creation() {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-local-copy-{}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let source = root.join("snapshots/source");
    let destination = root.join("destination/nested");
    std::fs::create_dir_all(&source).unwrap();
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
    let prepared = prepare_copy(&deck, &args).unwrap();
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
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn remote_workflow_copy_replaces_profile_mkpath_wrapper_with_guard() {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-remote-copy-{}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let source = root.join("snapshots/source");
    std::fs::create_dir_all(&source).unwrap();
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
    let prepared = prepare_copy(&deck, &args).unwrap();
    assert!(prepared.transfer.destination_is_remote);
    assert!(prepared.transfer.mkpath);
    let wrappers = prepared
        .transfer
        .argv
        .iter()
        .filter(|argument| argument.starts_with("--rsync-path="))
        .collect::<Vec<_>>();
    assert_eq!(wrappers.len(), 1, "{:?}", prepared.transfer.argv);
    assert!(wrappers[0].contains("SPACEDECK_SCRIPT_B64="));
    let _ = std::fs::remove_dir_all(root);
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
            reject_unsafe_rsync_args(&[argument.to_owned()]).is_err(),
            "{argument}"
        );
    }
    assert!(reject_unsafe_rsync_args(&["--stats".to_owned()]).is_ok());
    assert!(is_rsync_daemon_destination("@targets::module"));
    assert!(!is_rsync_daemon_destination("@targets:/srv/workflow"));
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
    let Json(answer) = query(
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
    let Json(answer) = control(&deck, control_args(acquire(), Some(true), None))
        .await
        .expect("workflow control plan");
    assert!(matches!(answer, answers::Gated::Plan(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

struct Unreachable;

impl Transport for Unreachable {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "fixture offline".to_owned(),
            })
        })
    }
}

/// A submit whose host could not be reached says which host and that a
/// retry may help, as the CLI does, rather than a bare internal error.
#[tokio::test]
async fn an_unreachable_submit_keeps_its_host_and_retryability() {
    let deck = deck_over(Arc::new(Unreachable));
    let args = |plan: Option<bool>, plan_token: Option<String>| SubmitArgs {
        context: context("h1"),
        stage: "bootstrap".to_owned(),
        job_id: None,
        argv: vec!["true".to_owned()],
        external_work: false,
        env: spacedeck::env::SecretEnvironment::default(),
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
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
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
        std::process::id(),
        serial
    ));
    let _ = std::fs::remove_dir_all(&dir);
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
                env: spacedeck::env::SecretEnvironment::default(),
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
    let Json(answer) = control(&deck, control_args(acquire(), Some(true), None))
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
            env: spacedeck::env::SecretEnvironment::default(),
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
    let Json(answer) = control(&deck, control_args(acquire(), Some(true), None))
        .await
        .expect("workflow control plan");
    let answers::Gated::Plan(plan) = answer else {
        panic!("plan-only control returned an execution answer");
    };
    let mut changed = acquire();
    changed.token_digest = "d".repeat(64);
    let Err(error) = control(&deck, control_args(changed, None, Some(plan.plan_token))).await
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
    std::fs::create_dir_all(&source).expect("private workflow snapshot source");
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
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let blockers = (0..crate::state::DEFAULT_BLOCKING_READS)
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
        .collect::<Vec<_>>();
    drop(started_tx);
    for _ in 0..crate::state::DEFAULT_BLOCKING_READS {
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
    let destination_was_created = destination.parent().is_some_and(std::path::Path::exists);
    let _ = std::fs::remove_dir_all(&root);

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
