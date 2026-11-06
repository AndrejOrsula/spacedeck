use super::args::WorkflowCommand;
use super::copy::{DEFAULT_COPY_TIMEOUT, workflow_copy_timeout};
use super::guard::{
    CONTROL_FILE_BYTES, after_gate, ensure_context_host, ensure_stage_id, ensure_ttl_seconds,
    read_json_file,
};
use super::output::submit_safe_argv;
use clap::Parser;
use std::fs;

#[test]
fn a_failure_after_the_gate_never_claims_nothing_ran() {
    use spacedeck::contract::{ErrorCode, ExitCode};
    use spacedeck::workflow::WorkflowError;
    // The plan token is spent by then, so an `Invalid` that would be exit
    // 2 before the gate is an internal total failure after it.
    let e = after_gate(WorkflowError::Invalid("late".to_owned()));
    assert_eq!(e.exit, ExitCode::TotalFailure);
    assert_eq!(e.code, Some(ErrorCode::Internal));
    // A failure that was already exit 3 keeps its own class.
    let e = after_gate(WorkflowError::Timeout);
    assert_eq!(e.exit, ExitCode::TotalFailure);
    assert_eq!(e.code, Some(ErrorCode::Unreachable));
}

fn host(name: &str) -> spacedeck::inventory::Host {
    spacedeck::inventory::Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn context(host: &str) -> spacedeck::workflow::Context {
    spacedeck::workflow::Context {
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

#[test]
fn parser_requires_exact_workflow_host_and_exposes_read_query() {
    let cli =
        crate::Cli::try_parse_from(["spacedeck", "--json", "workflow", "query", "--on", "edge"])
            .unwrap();
    assert!(matches!(
        cli.command,
        Some(crate::Command::Workflow(WorkflowCommand::Query(_)))
    ));
}

#[test]
fn parser_keeps_submit_argv_after_separator() {
    let cli = crate::Cli::try_parse_from([
        "spacedeck",
        "workflow",
        "submit",
        "--on",
        "edge",
        "--lease",
        "lease.json",
        "--stage",
        "bootstrap",
        "--",
        "python3",
        "-c",
        "print(1)",
    ])
    .unwrap();
    let Some(crate::Command::Workflow(WorkflowCommand::Submit(args))) = cli.command else {
        panic!("expected workflow submit");
    };
    assert!(!args.external_work);
    assert_eq!(args.command, ["python3", "-c", "print(1)"]);
}

#[test]
fn parser_accepts_external_work_policy_before_submit_argv() {
    let cli = crate::Cli::try_parse_from([
        "spacedeck",
        "workflow",
        "submit",
        "--on",
        "edge",
        "--lease",
        "lease.json",
        "--stage",
        "build",
        "--external-work",
        "--",
        "docker",
        "build",
        ".",
    ])
    .unwrap();
    let Some(crate::Command::Workflow(WorkflowCommand::Submit(args))) = cli.command else {
        panic!("expected workflow submit");
    };
    assert!(args.external_work);
    assert_eq!(args.command, ["docker", "build", "."]);
}

#[test]
fn external_work_is_bound_in_safe_audit_argv() {
    assert_eq!(
        submit_safe_argv("build", false),
        [
            "--lease",
            "<public-context>",
            "--stage",
            "build",
            "--argv",
            "<private>"
        ]
    );
    assert_eq!(
        submit_safe_argv("build", true),
        [
            "--lease",
            "<public-context>",
            "--stage",
            "build",
            "--external-work",
            "--argv",
            "<private>"
        ]
    );
}

#[test]
fn stage_ids_are_bounded_and_shell_safe() {
    assert!(ensure_stage_id("bootstrap.python").is_ok());
    assert!(ensure_stage_id("../escape").is_err());
    assert!(ensure_stage_id(&"x".repeat(129)).is_err());
}

#[test]
fn invalid_ttl_is_refused_before_the_gate() {
    assert!(ensure_ttl_seconds(29).is_err());
    assert!(ensure_ttl_seconds(30).is_ok());
    assert!(ensure_ttl_seconds(3600).is_ok());
    assert!(ensure_ttl_seconds(3601).is_err());
}

#[test]
fn workflow_copy_has_a_bounded_default_timeout() {
    assert_eq!(
        workflow_copy_timeout(&spacedeck::Config::default()),
        DEFAULT_COPY_TIMEOUT
    );
}

#[test]
fn mismatched_context_is_refused_before_transport() {
    let error = ensure_context_host(&host("edge"), &context("other")).unwrap_err();
    assert!(error.contains("differs from the selected inventory host"));
}

#[test]
fn plan_only_gate_mints_without_a_transport() {
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-workflow-plan-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let store = spacedeck::plan::PlanStore::at(&dir);
    let selected = host("edge");
    let names = vec![selected.name.clone()];
    let gate = spacedeck::plan::Gate {
        face: spacedeck::audit::Face::Cli,
        action: "workflow renew",
        token: None,
        summary: "renew workflow ownership",
        on: &selected.name,
        argv: vec!["--lease".to_owned(), "<public-context>".to_owned()],
        hosts: &names,
        payload: serde_json::json!({"ttl_seconds": 300}),
        plan_only: true,
    };
    let result = spacedeck::plan::check(&store, &gate, 2, spacedeck::plan::now_secs()).unwrap();
    assert!(matches!(result, spacedeck::plan::Gated::Confirm { .. }));
    assert!(dir.exists());
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn request_files_are_bounded_before_json_parse() {
    let path = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-workflow-test-{}", std::process::id()));
    fs::write(&path, vec![b' '; CONTROL_FILE_BYTES + 1]).unwrap();
    let result = read_json_file::<serde_json::Value>(&path, "request");
    let _ = fs::remove_file(&path);
    let error = result.unwrap_err();
    assert!(error.contains("65536-byte input limit"));
}
