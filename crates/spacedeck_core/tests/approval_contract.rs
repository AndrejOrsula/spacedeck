//! Cross-process and wire-surface checks for the approval contract.

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::process::{Command, Stdio};
use std::time::Duration;

use spacedeck_core::audit::Face;
use spacedeck_core::exec::RunOptions;
use spacedeck_core::inventory::{Defaults, Limits};
use spacedeck_core::plan::{self, Gate, GateError, Gated, PlanError, PlanStore, RunApproval};
use spacedeck_core::render::Script;

fn store(name: &str) -> PlanStore {
    let path = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-approval-contract-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    PlanStore::at(path)
}

fn gate<'a>(
    hosts: &'a [String],
    token: Option<&'a str>,
    on: &'a str,
    argv: Vec<String>,
    payload: serde_json::Value,
) -> Gate<'a> {
    Gate {
        face: Face::Cli,
        action: "run",
        token,
        summary: "run the approved operation",
        on,
        argv,
        hosts,
        payload,
        plan_only: false,
    }
}

fn hold(
    store: &PlanStore,
    hosts: &[String],
    on: &str,
    argv: Vec<String>,
    payload: serde_json::Value,
    cap: usize,
) -> plan::Plan {
    let Gated::Confirm { plan, .. } =
        plan::check(store, &gate(hosts, None, on, argv, payload), cap, 1_000).unwrap()
    else {
        panic!("the request must require confirmation");
    };
    *plan
}

fn run_payload(
    script: &Script,
    options: &RunOptions,
    identities: &[serde_json::Value],
) -> serde_json::Value {
    RunApproval::new(script, options, &Limits::default(), identities).payload()
}

#[test]
fn run_summary_excludes_values_and_private_transport_identity() {
    let script = Script::new(["true"])
        .with_cwd("/srv/reviewed\npath")
        .with_env("MODE", "private-mode-value")
        .with_secret_env("API_KEY", "private-credential-value");
    let options = RunOptions {
        max_concurrent: 0,
        timeout: Duration::from_millis(1500),
        ..RunOptions::default()
    };
    let limits = Limits::default();
    let identities = [serde_json::json!({"identity_file": "private-identity-path"})];
    let approval = RunApproval::new(&script, &options, &limits, &identities);
    let summary = approval.summary(&script.argv, &["node".to_owned()]);
    assert!(
        summary.contains("directory: \"/srv/reviewed\\npath\""),
        "{summary}"
    );
    assert!(summary.contains("[\"API_KEY\", \"MODE\"]"), "{summary}");
    assert!(summary.contains("timeout: 1.5s"), "{summary}");
    assert!(summary.contains("concurrency: 1"), "{summary}");
    for private in [
        "private-mode-value",
        "private-credential-value",
        "private-identity-path",
    ] {
        assert!(!summary.contains(private), "{summary}");
    }
}

#[test]
fn run_approval_binds_script_options_and_target_identity() {
    let script = Script::new(["printf", "%s", "hello"])
        .with_cwd("/srv/work")
        .with_env("MODE", "production")
        .with_secret_env("API_KEY", "synthetic-secret")
        .supervised("supervision-fixed");
    let options = RunOptions {
        max_concurrent: 3,
        timeout: Duration::from_secs(15),
        retries: 1,
        retry_backoff: Duration::from_millis(400),
        supervision: Some("supervision-fixed".to_owned()),
        aggregate_output_bytes: 4096,
    };
    let identities = vec![serde_json::json!({
        "name": "queue1",
        "endpoint": "10.0.0.7:22",
        "policy": "strict",
    })];
    let baseline = run_payload(&script, &options, &identities);

    let cwd = script.clone().with_cwd("/srv/other");
    assert_ne!(baseline, run_payload(&cwd, &options, &identities));

    let env = Script::new(["printf", "%s", "hello"])
        .with_cwd("/srv/work")
        .with_env("MODE", "staging")
        .with_secret_env("API_KEY", "synthetic-secret")
        .supervised("supervision-fixed");
    assert_ne!(baseline, run_payload(&env, &options, &identities));

    let timeout = RunOptions {
        timeout: Duration::from_secs(16),
        ..options.clone()
    };
    assert_ne!(baseline, run_payload(&script, &timeout, &identities));

    let retry = RunOptions {
        retries: 2,
        ..options.clone()
    };
    assert_ne!(baseline, run_payload(&script, &retry, &identities));

    let changed_target = vec![serde_json::json!({
        "name": "queue1",
        "endpoint": "10.0.0.8:22",
        "policy": "strict",
    })];
    assert_ne!(baseline, run_payload(&script, &options, &changed_target));
}

/// A picked run binds its effective policy: each key changes the
/// payload, the keys arrive in their manifest spelling, and a run without a
/// pick keeps its payload byte for byte.
#[test]
fn a_picked_run_binds_its_policy_and_an_unpicked_run_is_unchanged() {
    use spacedeck_core::manifest::{Prefer, Unattended, Window};
    use spacedeck_core::schedule::PickOptions;

    let script = Script::new(["nproc"]);
    let options = RunOptions::for_commands(&Defaults::default());
    let identities = vec![serde_json::json!({"name": "queue1", "endpoint": "queue1:22"})];
    let limits = Limits::default();
    let unpicked = run_payload(&script, &options, &identities);
    let none = RunApproval::new(&script, &options, &limits, &identities)
        .with_pick(None)
        .payload();
    assert_eq!(
        serde_json::to_vec(&unpicked).unwrap(),
        serde_json::to_vec(&none).unwrap()
    );
    assert!(unpicked.get("pick").is_none(), "{unpicked}");

    let picked = |pick: &PickOptions| {
        RunApproval::new(&script, &options, &limits, &identities)
            .with_pick(Some(pick))
            .payload()
    };
    let night = Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    };
    let policy = PickOptions::from_keys(
        Some(night.clone()),
        Some("200G"),
        Some(Unattended { idle_hours: 2 }),
        Some(Prefer::MostDisk),
        None,
    )
    .unwrap();
    let baseline = picked(&policy);
    assert_eq!(
        baseline["pick"],
        serde_json::json!({
            "window": {"tz": "Europe/Paris", "open": "22:00", "close": "06:00"},
            "min_disk_kib": 200 * 1024 * 1024,
            "unattended_idle_hours": 2,
            "prefer": "most-disk",
        })
    );
    assert_ne!(baseline, unpicked);
    assert_ne!(picked(&PickOptions::default()), unpicked);

    let mut weekend = night.clone();
    weekend.all_day = vec![
        spacedeck_core::manifest::Weekday::Sat,
        spacedeck_core::manifest::Weekday::Sun,
    ];
    let extended = PickOptions {
        window: Some(weekend),
        ..policy.clone()
    };
    assert_eq!(
        picked(&extended)["pick"]["window"]["all_day"],
        serde_json::json!(["sat", "sun"])
    );
    assert_ne!(baseline, picked(&extended));

    let mut later = night;
    later.open = "23:00".to_owned();
    let changes = [
        PickOptions {
            window: Some(later),
            ..policy.clone()
        },
        PickOptions {
            window: None,
            ..policy.clone()
        },
        PickOptions::from_keys(
            policy.window.clone(),
            Some("201G"),
            Some(Unattended { idle_hours: 2 }),
            Some(Prefer::MostDisk),
            None,
        )
        .unwrap(),
        PickOptions::from_keys(
            policy.window.clone(),
            Some("200G"),
            Some(Unattended { idle_hours: 0 }),
            Some(Prefer::MostDisk),
            None,
        )
        .unwrap(),
        PickOptions {
            prefer: Some(Prefer::Coolest),
            ..policy.clone()
        },
        PickOptions {
            prefer: None,
            ..policy.clone()
        },
    ];
    for changed in &changes {
        assert_ne!(baseline, picked(changed), "{changed:?}");
    }
}

/// The face-spelled pick keys are checked as a manifest's are: a window
/// whose timezone does not load or whose times are not distinct, and a size
/// that does not parse, are refused before any host is contacted.
#[test]
fn malformed_pick_keys_are_refused_with_the_key_named() {
    use spacedeck_core::manifest::Window;
    use spacedeck_core::schedule::PickOptions;

    for (window, size, refusal) in [
        (
            Some(Window {
                tz: "Mars/Olympus_Mons".to_owned(),
                open: "22:00".to_owned(),
                close: "06:00".to_owned(),
                all_day: Vec::new(),
            }),
            None,
            "window:",
        ),
        (
            Some(Window {
                tz: "UTC".to_owned(),
                open: "22:00".to_owned(),
                close: "22:00".to_owned(),
                all_day: Vec::new(),
            }),
            None,
            "window:",
        ),
        (
            None,
            Some("200 GB"),
            "min_disk_avail \"200 GB\" is not a size",
        ),
    ] {
        let error = PickOptions::from_keys(window, size, None, None, None).unwrap_err();
        assert!(error.starts_with(refusal), "{error}");
    }
}

#[test]
fn structurally_equivalent_run_defaults_have_one_payload() {
    let defaults = Defaults::default();
    let generated = RunOptions::for_commands(&defaults);
    let explicit = RunOptions {
        max_concurrent: defaults.max_concurrent,
        timeout: defaults.command_timeout,
        retries: 0,
        retry_backoff: Duration::from_millis(250),
        supervision: generated.supervision.clone(),
        aggregate_output_bytes: spacedeck_core::exec::DEFAULT_AGGREGATE_OUTPUT_BYTES,
    };
    let constructed = Script::new(["echo"]);
    let literal = Script {
        cwd: None,
        env: Vec::new(),
        secret_env: Vec::new(),
        argv: vec!["echo".to_owned()],
        body: None,
        supervise: None,
    };
    let identities = vec![serde_json::json!({"name": "queue1", "endpoint": "queue1:22"})];

    assert_eq!(
        run_payload(&constructed, &generated, &identities),
        run_payload(&literal, &explicit, &identities)
    );
}

#[test]
fn supervision_binds_protocol_mode_but_not_per_call_nonces() {
    let script = Script::new(["echo"]);
    let first = RunOptions::default();
    let second = RunOptions::default();
    assert_ne!(first.supervision, second.supervision);
    let identities = vec![serde_json::json!({"name": "queue1", "endpoint": "queue1:22"})];

    assert_eq!(
        run_payload(&script, &first, &identities),
        run_payload(&script, &second, &identities)
    );

    let disabled = RunOptions {
        supervision: None,
        ..first.clone()
    };
    assert_ne!(
        run_payload(&script, &first, &identities),
        run_payload(&script, &disabled, &identities)
    );

    let script_first = script.clone().supervised("nonce-one");
    let script_second = script.supervised("nonce-two");
    let no_supervision = RunOptions {
        supervision: None,
        ..first
    };
    assert_eq!(
        run_payload(&script_first, &no_supervision, &identities),
        run_payload(&script_second, &no_supervision, &identities)
    );
}

#[test]
fn public_plans_omit_payload_and_private_records_keep_only_a_binding() {
    let store = store("public");
    let secret = "synthetic-secret-value";
    let plan = store
        .mint(
            "submit",
            "submit the approved manifest",
            &["queue1".to_owned()],
            serde_json::json!({
                "manifest": "private-manifest-bytes",
                "env": {"API_KEY": secret},
            }),
            900,
            1_000,
        )
        .unwrap();

    let public = serde_json::to_value(&plan).unwrap();
    assert!(!public.as_object().unwrap().contains_key("payload"));
    assert!(!public.to_string().contains(secret));
    assert_eq!(plan.payload, serde_json::Value::Null);

    let path = store.path().join(format!("{}.json", plan.token));
    let private = std::fs::read_to_string(path).unwrap();
    assert!(private.contains("binding_key"));
    assert!(private.contains("binding_fingerprint"));
    assert!(!private.contains(secret));
    assert!(!private.contains("private-manifest-bytes"));

    let reopened = PlanStore::at(store.path());
    let peeked = reopened.peek(&plan.token, 1_001).unwrap();
    assert_eq!(peeked, plan);
    assert_eq!(peeked.payload, serde_json::Value::Null);
}

#[test]
fn private_records_with_unknown_secret_fields_are_unsupported() {
    let store = store("unknown-private-field");
    let plan = store
        .mint(
            "run",
            "run the approved command",
            &["queue1".to_owned()],
            serde_json::json!({"command": ["true"]}),
            900,
            1_000,
        )
        .unwrap();
    let path = store.path().join(format!("{}.json", plan.token));
    let mut record: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    record["payload"] = serde_json::json!({"API_KEY": "synthetic-secret"});
    std::fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();

    assert!(matches!(
        store.peek(&plan.token, 1_001),
        Err(PlanError::Unsupported { .. })
    ));
    assert!(path.is_file());
}

#[test]
fn every_effective_gate_field_is_bound_and_a_mismatch_spends_the_token() {
    let hosts = vec![
        "queue1".to_owned(),
        "queue2".to_owned(),
        "queue3".to_owned(),
    ];
    let on = "@work";
    let argv = vec!["uname".to_owned(), "-m".to_owned()];
    let payload = serde_json::json!({"command": ["uname"], "cwd": "/srv/work"});

    let cases = [
        (
            "host",
            vec!["queue1".to_owned(), "queue2".to_owned()],
            on,
            argv.clone(),
            payload.clone(),
            2,
        ),
        (
            "on",
            hosts.clone(),
            "@other",
            argv.clone(),
            payload.clone(),
            2,
        ),
        (
            "argv",
            hosts.clone(),
            on,
            vec!["uname".to_owned(), "-a".to_owned()],
            payload.clone(),
            2,
        ),
        (
            "payload",
            hosts.clone(),
            on,
            argv.clone(),
            serde_json::json!({"command": ["id"], "cwd": "/srv/work"}),
            2,
        ),
        ("cap", hosts.clone(), on, argv.clone(), payload.clone(), 3),
    ];

    for (label, asked_hosts, asked_on, asked_argv, asked_payload, asked_cap) in cases {
        let store = store(label);
        let approved = hold(&store, &hosts, on, argv.clone(), payload.clone(), 2);
        let token = approved.token.clone();
        let refused = plan::check(
            &store,
            &gate(
                &asked_hosts,
                Some(&token),
                asked_on,
                asked_argv,
                asked_payload,
            ),
            asked_cap,
            1_001,
        )
        .unwrap_err();
        assert!(
            matches!(refused, GateError::WrongCall { .. }),
            "{label}: {refused}"
        );

        let spent = plan::check(
            &store,
            &gate(&hosts, Some(&token), on, argv.clone(), payload.clone()),
            2,
            1_002,
        )
        .unwrap_err();
        assert!(
            matches!(spent, GateError::Token(PlanError::Unknown { .. })),
            "{label}: {spent}"
        );
    }
}

#[test]
fn force_plan_holds_a_narrow_request_and_does_not_consume_its_token() {
    let store = store("forced");
    let hosts = vec!["queue1".to_owned()];
    let payload = serde_json::json!({"command": ["true"]});
    let request = gate(
        &hosts,
        None,
        "queue1",
        vec!["true".to_owned()],
        payload.clone(),
    )
    .force_plan();
    let Gated::Confirm { entry, plan } = plan::check(&store, &request, 10, 1_000).unwrap() else {
        panic!("explicit plan-only mode must override the host cap");
    };
    assert!(entry.plan_only);
    let token = plan.token.clone();
    assert_eq!(store.pending(1_001).unwrap().len(), 1);

    let preview_again = gate(
        &hosts,
        Some(&token),
        "queue1",
        vec!["true".to_owned()],
        payload.clone(),
    )
    .force_plan();
    assert!(matches!(
        plan::check(&store, &preview_again, 10, 1_001),
        Err(GateError::PlanOnlyToken { .. })
    ));
    assert_eq!(store.pending(1_001).unwrap().len(), 1);

    let confirmed = gate(
        &hosts,
        Some(&token),
        "queue1",
        vec!["true".to_owned()],
        payload,
    );
    assert!(matches!(
        plan::check(&store, &confirmed, 10, 1_001),
        Ok(Gated::Proceed { entry: Some(_) })
    ));
}

#[test]
fn legacy_public_plan_records_are_unsupported_and_remain_for_replanning() {
    let store = store("legacy");
    std::fs::create_dir_all(store.path()).unwrap();
    let token = "plan-legacy";
    let old = serde_json::json!({
        "schema": "spacedeck/v1",
        "token": token,
        "action": "run",
        "summary": "old plan",
        "hosts": ["queue1"],
        "payload": {"env": {"API_KEY": "old-secret"}},
        "minted_at": 1_000,
        "expires_at": 2_000,
    });
    let path = store.path().join(format!("{token}.json"));
    std::fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();

    assert!(matches!(
        store.peek(token, 1_001),
        Err(PlanError::Unsupported { .. })
    ));
    assert!(matches!(
        store.consume(token, "run", 1_001),
        Err(PlanError::Unsupported { .. })
    ));
    assert!(
        path.is_file(),
        "unsafe history stays available for operator migration"
    );
    assert!(store.pending(1_001).unwrap().is_empty());

    let hosts = vec!["queue1".to_owned()];
    let request = gate(
        &hosts,
        Some(token),
        "queue1",
        vec!["true".to_owned()],
        serde_json::json!({}),
    );
    assert!(matches!(
        plan::check(&store, &request, 1, 1_001),
        Err(GateError::Token(PlanError::Unsupported { .. }))
    ));
}

#[test]
fn pending_reports_record_io_failures_instead_of_treating_them_as_empty() {
    let store = store("io");
    std::fs::create_dir_all(store.path().join("bad.json")).unwrap();
    assert!(matches!(store.pending(1_001), Err(PlanError::Io { .. })));
}

#[test]
fn plan_consume_worker() {
    let (Ok(path), Ok(token)) = (
        std::env::var("SPACEDECK_APPROVAL_STORE"),
        std::env::var("SPACEDECK_APPROVAL_TOKEN"),
    ) else {
        return;
    };
    let hosts = vec!["queue1".to_owned()];
    let request = gate(
        &hosts,
        Some(&token),
        "queue1",
        vec!["true".to_owned()],
        serde_json::json!({"command": ["true"]}),
    );
    let won = matches!(
        plan::check(&PlanStore::at(path), &request, 0, 1_001),
        Ok(Gated::Proceed { entry: Some(_) })
    );
    println!(
        "{} APPROVAL_PLAN_WORKER_ASSERTIONS_PASSED",
        if won {
            "APPROVAL_PLAN_WIN"
        } else {
            "APPROVAL_PLAN_LOSS"
        }
    );
}

#[test]
fn separate_process_confirmations_have_one_winner() {
    let store = store("process-race");
    let hosts = vec!["queue1".to_owned()];
    let plan = hold(
        &store,
        &hosts,
        "queue1",
        vec!["true".to_owned()],
        serde_json::json!({"command": ["true"]}),
        0,
    );
    let mut children = Vec::new();
    for _ in 0..4 {
        children.push(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "plan_consume_worker", "--nocapture"])
                .env("SPACEDECK_APPROVAL_STORE", store.path())
                .env("SPACEDECK_APPROVAL_TOKEN", &plan.token)
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }

    let mut winners = 0;
    let mut completed = 0;
    for child in children {
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            stdout
                .matches("APPROVAL_PLAN_WORKER_ASSERTIONS_PASSED")
                .count(),
            1,
            "approval child did not execute its check: {stdout:?}"
        );
        completed += 1;
        winners += stdout.matches("APPROVAL_PLAN_WIN").count();
    }
    assert_eq!(completed, 4, "not all approval workers executed");
    assert_eq!(winners, 1);
}

#[test]
fn gate_debug_does_not_expose_private_material_or_bearer_token() {
    let gate = spacedeck_core::plan::Gate {
        face: spacedeck_core::audit::Face::Cli,
        action: "run",
        token: Some("fixture-private-token"),
        summary: "fixture-private-summary",
        on: "node",
        argv: vec!["fixture-private-argv".to_owned()],
        hosts: &[],
        payload: serde_json::json!({"secret_env": {"TOKEN": "fixture-private-value"}}),
        plan_only: true,
    };
    let debug = format!("{gate:?}");
    assert!(debug.contains("run"));
    assert!(!debug.contains("fixture-private"));
}

#[test]
fn approval_error_display_never_echoes_bearer_tokens() {
    let sentinel = "plan-display-sentinel-token";
    let plan_errors = [
        PlanError::Unknown {
            token: sentinel.to_owned(),
        },
        PlanError::Expired {
            token: sentinel.to_owned(),
        },
        PlanError::WrongAction {
            token: sentinel.to_owned(),
            minted_for: "run".to_owned(),
            offered_for: "submit".to_owned(),
        },
        PlanError::Unsupported {
            token: sentinel.to_owned(),
            format: "legacy".to_owned(),
        },
        PlanError::BindingMismatch {
            token: sentinel.to_owned(),
            approved: 3,
            asked: 2,
            difference: "the public request differs".to_owned(),
        },
    ];
    for error in plan_errors {
        let display = error.to_string();
        assert!(!display.contains(sentinel), "{display}");
    }

    let gate_errors = [
        GateError::WrongCall {
            token: sentinel.to_owned(),
            action: "run".to_owned(),
            approved: 3,
            asked: 2,
            difference: "the public request differs".to_owned(),
        },
        GateError::PlanOnlyToken {
            token: sentinel.to_owned(),
        },
    ];
    for error in gate_errors {
        let display = error.to_string();
        assert!(!display.contains(sentinel), "{display}");
    }

    let store = store("display-plan-only-live");
    let hosts = vec!["queue1".to_owned()];
    let payload = serde_json::json!({"command": ["true"]});
    let planned = gate(
        &hosts,
        None,
        "queue1",
        vec!["true".to_owned()],
        payload.clone(),
    )
    .force_plan();
    let Gated::Confirm { plan, .. } = plan::check(&store, &planned, 10, 1_000).unwrap() else {
        panic!("explicit plan-only mode must mint a plan");
    };
    let token = plan.token.clone();
    let preview_again = gate(
        &hosts,
        Some(&token),
        "queue1",
        vec!["true".to_owned()],
        payload.clone(),
    )
    .force_plan();
    let error = plan::check(&store, &preview_again, 10, 1_001).unwrap_err();
    let display = error.to_string();
    assert!(!display.contains(&token), "{display}");
    assert!(store.peek(&token, 1_001).is_ok());

    let confirmed = gate(
        &hosts,
        Some(&token),
        "queue1",
        vec!["true".to_owned()],
        payload,
    );
    assert!(matches!(
        plan::check(&store, &confirmed, 10, 1_001),
        Ok(Gated::Proceed { entry: Some(_) })
    ));
}

#[cfg(unix)]
#[test]
fn a_fifo_plan_record_cannot_pin_a_state_reader() {
    let store = store("fifo");
    std::fs::create_dir_all(store.path()).unwrap();
    let token = "plan-fifo";
    let path = store.path().join(format!("{token}.json"));
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "plan_consume_worker", "--nocapture"])
        .env("SPACEDECK_APPROVAL_STORE", store.path())
        .env("SPACEDECK_APPROVAL_TOKEN", token)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let completed = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.success();
        }
        if std::time::Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            break false;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let output = child.wait_with_output().unwrap();
    std::fs::remove_file(path).unwrap();
    assert!(completed, "a plan reader blocked opening a FIFO record");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("APPROVAL_PLAN_WORKER_ASSERTIONS_PASSED"),
        "FIFO child did not execute its plan read: {:?}",
        output.stdout
    );
}

#[test]
fn oversized_plan_records_are_refused_on_write_and_read() {
    let store = store("record-budget");
    let summary = "x".repeat(8 * 1024 * 1024);
    assert!(matches!(
        store.mint("run", &summary, &[], serde_json::Value::Null, 100, 1_000),
        Err(PlanError::Io { .. })
    ));
    std::fs::create_dir_all(store.path()).unwrap();
    let path = store.path().join("plan-large.json");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(8 * 1024 * 1024 + 1)
        .unwrap();
    assert!(matches!(
        store.peek("plan-large", 1_001),
        Err(PlanError::Io { .. })
    ));
    assert!(matches!(store.pending(1_001), Err(PlanError::Io { .. })));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn pending_plan_byte_budget_counts_malformed_records_too() {
    let store = store("scan-byte-budget");
    std::fs::create_dir_all(store.path()).unwrap();
    for index in 0..5 {
        std::fs::File::create(store.path().join(format!("plan-bad-{index}.json")))
            .unwrap()
            .set_len(plan::MAX_STORED_PLAN_BYTES)
            .unwrap();
    }
    assert!(matches!(store.pending(1_001), Err(PlanError::Io { .. })));
    std::fs::remove_dir_all(store.path()).unwrap();
}

#[test]
fn pending_plan_entry_budget_counts_unrelated_names_too() {
    let store = store("scan-entry-budget");
    std::fs::create_dir_all(store.path()).unwrap();
    for index in 0..=plan::MAX_PENDING_PLAN_ENTRIES {
        std::fs::File::create(store.path().join(format!("unrelated-{index}"))).unwrap();
    }
    assert!(matches!(store.pending(1_001), Err(PlanError::Io { .. })));
    std::fs::remove_dir_all(store.path()).unwrap();
}
