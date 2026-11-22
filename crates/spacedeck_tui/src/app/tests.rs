#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{
    App, BROWSER_ENV_INVALID, BROWSER_QUIT, BROWSER_QUIT_IN_FLIGHT, ConfigHostRow, Effect,
    ExecTarget, Face, HistoryRow, HostSample, Input, InputKind, JobDetail, JobListing, JobRow, Key,
    LIFECYCLE_ROWS, LOG_RETAINED_BYTES, Listing, LogBuffer, LogChunk, Overlay, PendingPlan,
    Placement, PlanRow, REVOKE_RETRY_DELAYS, RequestAccess, RequestCompletion, RequestKind,
    RevokeRetries, RunField, RunFormIdentity, RunRow, SelectionIdentity, SessionRow, SetRow,
    SubmitRequest, SyncRow, View, WakeRequest, WatchKind, WatchLifecycle,
};
use crate::ops::{CancelUnreachable, CheckRow, LedgerRow, SyncSummary, Synced};
use crate::view;
use spacedeck::job::JobStatus;
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::{diff, env, job};
use std::sync::mpsc;
use std::thread;

#[test]
fn a_retryable_revocation_failure_is_retried_three_times_then_left_to_its_ttl() {
    let mut retries = RevokeRetries::default();
    let waits: Vec<_> = (0..4).map(|_| retries.failed("plan", true)).collect();
    assert_eq!(
        waits,
        [
            Some(REVOKE_RETRY_DELAYS[0]),
            Some(REVOKE_RETRY_DELAYS[1]),
            Some(REVOKE_RETRY_DELAYS[2]),
            None
        ]
    );
    assert!(!retries.waiting("plan"));
    // A refusal (an expired credential, say) is not retried at all.
    assert_eq!(retries.failed("refused", false), None);
    assert!(!retries.waiting("refused"));
    // Success forgets the count, so a later failure starts afresh.
    assert_eq!(retries.failed("ok", true), Some(REVOKE_RETRY_DELAYS[0]));
    retries.settled("ok");
    assert!(!retries.waiting("ok"));
    assert_eq!(retries.failed("ok", true), Some(REVOKE_RETRY_DELAYS[0]));
    assert_eq!(retries.take_all(), ["ok"]);
    assert!(!retries.waiting("ok"));
}

fn job(id: &str) -> JobRow {
    JobRow {
        id: id.to_owned(),
        run_id: None,
        host: "edge".to_owned(),
        tag: None,
        manifest: None,
        gang: None,
        status: JobStatus::Running,
        liveness_error: None,
    }
}

fn host(name: &str, reachable: bool) -> HostSample {
    HostSample {
        host: name.to_owned(),
        reachable,
        ..HostSample::default()
    }
}

fn app() -> App {
    let mut app = App::new(Vec::new());
    app.jobs = vec![job("sd-a"), job("sd-b"), job("sd-c")];
    app
}

#[test]
fn jobs_diagnostics_keep_rows_unreachable_and_liveness_distinct() {
    let mut app = App::new(Vec::new());
    let mut row = job("sd-a");
    row.liveness_error = Some("status probe timed out".to_owned());

    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing {
            rows: vec![row],
            unreachable: 2,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["edge".to_owned()],
    });

    assert_eq!(app.jobs.len(), 1);
    assert_eq!(
        app.jobs[0].liveness_error.as_deref(),
        Some("status probe timed out")
    );
    assert_eq!(app.jobs_unreachable, 2);
    assert_eq!(app.jobs_retention_warnings, ["edge"]);
    assert!(!app.load_errors.contains_key(&View::Jobs));
}

#[test]
fn successful_jobs_refresh_replaces_rows_counts_and_warnings() {
    let mut app = App::new(Vec::new());
    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing {
            rows: vec![job("old")],
            unreachable: 3,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["edge".to_owned()],
    });
    app.load_failed(View::Jobs, "temporary read failure");

    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing {
            rows: vec![job("new")],
            unreachable: 1,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: Vec::new(),
    });

    assert_eq!(
        app.jobs
            .iter()
            .map(|row| row.id.as_str())
            .collect::<Vec<_>>(),
        ["new"]
    );
    assert_eq!(app.jobs_unreachable, 1);
    assert!(app.jobs_retention_warnings.is_empty());
    assert!(!app.load_errors.contains_key(&View::Jobs));
}

#[test]
fn legacy_jobs_absorption_clears_retention_warnings() {
    let mut app = App::new(Vec::new());
    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing::complete(vec![job("old")]),
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["edge".to_owned()],
    });

    app.absorb_jobs(vec![job("plain")]);
    assert!(app.jobs_retention_warnings.is_empty());

    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing::complete(vec![job("old")]),
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["edge".to_owned()],
    });
    app.absorb_jobs_listing(Listing {
        rows: vec![job("listed")],
        unreachable: 4,
    });
    assert!(app.jobs_retention_warnings.is_empty());
    assert_eq!(app.jobs_unreachable, 4);
}

#[test]
fn unpolled_hosts_travel_with_the_listing_that_counted_them() {
    // The names belong to the listing that counted them. A refresh
    // replaces them, a failed one keeps them, and a listing from a source
    // that cannot name hosts clears them rather than showing stale names.
    let named = |host: &str| CancelUnreachable {
        host: host.to_owned(),
        error: format!("could not reach {host}: connection refused"),
        retryable: true,
    };
    let listing = |hosts: Vec<CancelUnreachable>| JobListing {
        listing: Listing {
            rows: vec![job("sd-a")],
            unreachable: hosts.len(),
        },
        unreachable_hosts: hosts,
        retention_warnings: Vec::new(),
    };
    let mut app = App::new(Vec::new());
    app.absorb_jobs_with_diagnostics(listing(vec![named("nova")]));
    assert_eq!(app.jobs_unreachable_hosts, [named("nova")]);
    app.load_failed(View::Jobs, "jobs service unavailable");
    assert_eq!(app.jobs_unreachable_hosts, [named("nova")]);
    app.absorb_jobs_with_diagnostics(listing(vec![named("zeus")]));
    assert_eq!(app.jobs_unreachable_hosts, [named("zeus")]);

    app.absorb_jobs_listing(Listing {
        rows: vec![job("sd-b")],
        unreachable: 1,
    });
    assert!(app.jobs_unreachable_hosts.is_empty());
    assert_eq!(app.jobs_unreachable, 1);
    app.absorb_jobs_with_diagnostics(listing(vec![named("nova")]));
    app.absorb_jobs(vec![job("plain")]);
    assert!(app.jobs_unreachable_hosts.is_empty());
}

#[test]
fn failed_jobs_refresh_keeps_last_result_and_marks_it_stale_by_load_error() {
    let mut app = App::new(Vec::new());
    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing {
            rows: vec![job("retained")],
            unreachable: 2,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["edge".to_owned()],
    });

    app.load_failed(View::Jobs, "jobs service unavailable");

    assert_eq!(
        app.jobs
            .iter()
            .map(|row| row.id.as_str())
            .collect::<Vec<_>>(),
        ["retained"]
    );
    assert_eq!(app.jobs_unreachable, 2);
    assert_eq!(app.jobs_retention_warnings, ["edge"]);
    assert_eq!(
        app.load_errors.get(&View::Jobs).map(String::as_str),
        Some("jobs service unavailable")
    );
}

#[test]
fn jobs_diagnostic_absorption_preserves_input_and_in_range_cursor() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.job_cursor = 1;
    app.input = Some(Input {
        kind: InputKind::Filter,
        buffer: "sd-".to_owned(),
    });
    let input = app.input.clone();

    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing::complete(vec![job("sd-a"), job("sd-b"), job("sd-c")]),
        unreachable_hosts: Vec::new(),
        retention_warnings: Vec::new(),
    });

    assert_eq!(app.input, input);
    assert_eq!(app.job_cursor, 1);
}

#[test]
fn browser_environment_parser_removes_quotes_without_evaluating_values() {
    let parsed = super::parse_browser_environment(
        "TOKEN='secret value' MODE=\"fast $HOME\" LITERAL='$(printf nope)' EMPTY=\"\"",
    );
    assert_eq!(
        parsed.unwrap(),
        vec![
            "TOKEN=secret value",
            "MODE=fast $HOME",
            "LITERAL=$(printf nope)",
            "EMPTY=",
        ]
    );
}

#[test]
fn browser_environment_parser_preserves_literal_backslashes() {
    assert_eq!(
            super::parse_browser_environment(
                r#"WINDOWS="C:\tmp\dir" REGEX="a\.b" ESCAPED="a\\b\"c\$d\`e" SINGLE='C:\tmp\dir' BARE=a\\b\ c"#,
            )
            .unwrap(),
            vec![
                r"WINDOWS=C:\tmp\dir",
                r"REGEX=a\.b",
                "ESCAPED=a\\b\"c$d`e",
                r"SINGLE=C:\tmp\dir",
                r"BARE=a\b c",
            ]
        );
    assert_eq!(
        super::parse_browser_environment("CONTINUED=\"one\\\ntwo\" OUTSIDE=one\\\ntwo").unwrap(),
        vec!["CONTINUED=onetwo", "OUTSIDE=onetwo"]
    );
}

#[test]
fn browser_environment_parser_rejects_malformed_input_without_echoing_it() {
    let invalid = "TOKEN='do-not-echo";
    let error = super::parse_browser_environment(invalid).unwrap_err();
    assert_eq!(error, BROWSER_ENV_INVALID);
    assert!(!error.contains("do-not-echo"));
    assert_eq!(
        super::parse_browser_environment("TOKEN=one TOKEN=two").unwrap_err(),
        BROWSER_ENV_INVALID
    );
}

#[test]
fn browser_environment_parser_enforces_duplicate_and_private_input_limits() {
    let too_many = (0..=env::MAX_SECRET_ENV_ENTRIES)
        .map(|index| format!("V{index}="))
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(
        super::parse_browser_environment(&too_many),
        Err(BROWSER_ENV_INVALID)
    );

    let too_large = format!("TOKEN={}", "x".repeat(env::MAX_SECRET_ENV_BYTES));
    assert_eq!(
        super::parse_browser_environment(&too_large),
        Err(BROWSER_ENV_INVALID)
    );
    assert_eq!(
        super::parse_browser_environment("EMPTY='' EMPTY=second"),
        Err(BROWSER_ENV_INVALID)
    );
    assert_eq!(
        super::parse_browser_environment("EMPTY= QUOTED=\"\""),
        Ok(vec!["EMPTY=".to_owned(), "QUOTED=".to_owned()])
    );
}

#[test]
fn browser_run_keeps_explicit_values_and_native_run_keeps_names() {
    let mut browser = App::new(Vec::new());
    browser.face = Face::Browser;
    browser.view = View::Run;
    browser.run_command = "printf".to_owned();
    browser.run_env = r"TOKEN='secret value'".to_owned();
    assert_eq!(
        browser.on_key(Key::Enter),
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["printf".to_owned()],
            cwd: None,
            env: vec!["TOKEN=secret value".to_owned()],
        }
    );

    let mut native = App::new(Vec::new());
    native.view = View::Run;
    native.run_command = "printf".to_owned();
    native.run_env = "TOKEN".to_owned();
    assert_eq!(
        native.on_key(Key::Enter),
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["printf".to_owned()],
            cwd: None,
            env: vec!["TOKEN".to_owned()],
        }
    );
}

#[test]
fn browser_environment_display_redacts_values_and_invalid_input() {
    let visible = super::display_run_environment(Face::Browser, "TOKEN='secret value' MODE=fast");
    assert_eq!(visible, "TOKEN=[redacted] MODE=[redacted]");
    assert!(!visible.contains("secret"));
    assert_eq!(
        super::display_run_environment(Face::Browser, "TOKEN='secret"),
        "[invalid private environment]"
    );
    assert_eq!(
        super::display_run_environment(Face::Terminal, "TOKEN MODE"),
        "TOKEN MODE"
    );
}

#[test]
fn selection_identity_tracks_only_the_active_rows_cursor() {
    let mut app = App::new(Vec::new());

    let fleet_identity = app.selection_identity();
    app.job_cursor = 1;
    assert_eq!(
        app.selection_identity(),
        fleet_identity,
        "a hidden jobs cursor must not stale a fleet request"
    );

    app.view = View::Jobs;
    let jobs_identity = app.selection_identity();
    app.job_cursor = 2;
    assert_ne!(
        app.selection_identity(),
        jobs_identity,
        "the active jobs cursor must stale a jobs request"
    );
}

#[test]
fn selection_identity_captures_each_active_view_and_shared_state() {
    let mut app = App::new(Vec::new());
    app.filter = "needle".to_owned();
    app.input = Some(Input {
        kind: InputKind::Run(RunField::Command),
        buffer: "hostname".to_owned(),
    });
    app.overlay = Overlay::Help;
    let identity = app.selection_identity();
    assert_eq!(identity.view, View::Fleet);
    assert_eq!(identity.filter, "needle");
    assert_eq!(identity.input, app.input);
    assert_eq!(identity.overlay, super::OverlayKind::Help);

    for (view, set_active_cursor) in [
        (
            View::Fleet,
            Box::new(|app: &mut App| app.host_cursor = 3) as Box<dyn Fn(&mut App)>,
        ),
        (View::Jobs, Box::new(|app: &mut App| app.job_cursor = 3)),
        (View::Logs, Box::new(|app: &mut App| app.log_stderr = true)),
        (View::Run, Box::new(|app: &mut App| app.result_cursor = 3)),
        (View::Sync, Box::new(|app: &mut App| app.profile_cursor = 3)),
        (
            View::Sessions,
            Box::new(|app: &mut App| app.session_cursor = 3),
        ),
        (View::Config, Box::new(|app: &mut App| app.config_pane = 3)),
    ] {
        app.view = view;
        let before = app.selection_identity();
        set_active_cursor(&mut app);
        assert_ne!(app.selection_identity(), before, "{view:?}");
    }
}

#[test]
fn browser_environment_debug_redacts_form_and_effect_values() {
    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    app.run_env = "TOKEN='secret value'".to_owned();
    app.input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN=secret value".to_owned(),
    });
    let debug = format!("{app:?}");
    assert!(!debug.contains("secret"), "{debug}");
    assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

    app.run_env = "raw-sentinel-secret".to_owned();
    let debug = format!("{app:?}");
    assert!(!debug.contains("raw-sentinel-secret"), "{debug}");
    assert!(debug.contains("[redacted]"), "{debug}");

    let input = Input {
        kind: InputKind::SubmitText,
        buffer: "submit-sentinel".to_owned(),
    };
    let debug = format!("{input:?}");
    assert!(!debug.contains("submit-sentinel"), "{debug}");

    let effect = Effect::Run {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: None,
        env: vec!["TOKEN=secret value".to_owned()],
    };
    let debug = format!("{effect:?}");
    assert!(!debug.contains("secret"), "{debug}");
    assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

    let effect = Effect::ConfirmRun {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: None,
        env: Vec::new(),
        plan_token: "plan-sentinel".to_owned(),
    };
    let debug = format!("{effect:?}");
    assert!(!debug.contains("plan-sentinel"), "{debug}");
    assert!(debug.contains("[redacted]"), "{debug}");

    let effect = Effect::RevokePlan {
        token: "plan-sentinel".to_owned(),
    };
    let debug = format!("{effect:?}");
    assert!(!debug.contains("plan-sentinel"), "{debug}");
    assert!(debug.contains("[redacted]"), "{debug}");

    let identity = SelectionIdentity {
        run_form: Some(RunFormIdentity {
            hosts: "@all".to_owned(),
            command: "true".to_owned(),
            cwd: String::new(),
            env: "TOKEN='secret value'".to_owned(),
            field: RunField::Env,
        }),
        plan: Some("plan-sentinel".to_owned()),
        ..SelectionIdentity::default()
    };
    let debug = format!("{identity:?}");
    assert!(!debug.contains("secret"), "{debug}");
    assert!(!debug.contains("plan-sentinel"), "{debug}");
    assert!(debug.contains("TOKEN=[redacted]"), "{debug}");

    let identity = SelectionIdentity {
        run_form: Some(RunFormIdentity {
            hosts: "@all".to_owned(),
            command: "true".to_owned(),
            cwd: String::new(),
            env: "raw-sentinel-secret".to_owned(),
            field: RunField::Env,
        }),
        ..SelectionIdentity::default()
    };
    let debug = format!("{identity:?}");
    assert!(!debug.contains("raw-sentinel-secret"), "{debug}");
    assert!(debug.contains("[redacted]"), "{debug}");
}

#[test]
fn browser_environment_debug_redacts_cwd_and_inline_submit() {
    let cwd = "cwd-private-sentinel";
    let run = Effect::Run {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: Some(cwd.to_owned()),
        env: Vec::new(),
    };
    let confirm_run = Effect::ConfirmRun {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: Some(cwd.to_owned()),
        env: Vec::new(),
        plan_token: "plan-private-sentinel".to_owned(),
    };
    let confirm_submit = Effect::Confirm {
        plan: "submit 3 jobs".to_owned(),
        then: Box::new(Effect::Submit {
            manifest: "[env]\nTOKEN='submit-private-sentinel'".to_owned(),
            token: "submission-token-sentinel".to_owned(),
            on: None,
            plan: false,
        }),
    };
    let input = Input {
        kind: InputKind::Run(RunField::Cwd),
        buffer: cwd.to_owned(),
    };
    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    app.view = View::Run;
    app.run_cwd = cwd.to_owned();
    app.input = Some(input.clone());
    let ticket = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
    for debug in [
        format!("{run:?}"),
        format!("{confirm_run:?}"),
        format!("{confirm_submit:?}"),
        format!("{input:?}"),
        format!("{ticket:?}"),
        format!("{app:?}"),
    ] {
        for private in [
            cwd,
            "plan-private-sentinel",
            "submit-private-sentinel",
            "submission-token-sentinel",
        ] {
            assert!(!debug.contains(private), "{debug}");
        }
    }
}

/// A field-less effect prints as its bare name, which is what a failed
/// assertion or a debug line shows for the request the cockpit asked for.
#[test]
fn effect_debug_names_every_field_less_effect() {
    for (effect, name) in [
        (Effect::None, "None"),
        (Effect::Quit, "Quit"),
        (Effect::RefreshFleet, "RefreshFleet"),
        (Effect::RefreshJobs, "RefreshJobs"),
        (Effect::RefreshSessions, "RefreshSessions"),
        (Effect::FetchLogs, "FetchLogs"),
        (Effect::FreeSlots, "FreeSlots"),
        (Effect::IdleGpus, "IdleGpus"),
        (Effect::Ledger, "Ledger"),
        (Effect::Checks, "Checks"),
        (Effect::History, "History"),
        (Effect::WatchHeartbeat, "WatchHeartbeat"),
        (Effect::WatchStatus, "WatchStatus"),
        (Effect::WatchStop, "WatchStop"),
        (Effect::Plans, "Plans"),
    ] {
        assert_eq!(format!("{effect:?}"), name);
    }
}

/// An effect that names one job, host or alias prints that name: none of
/// them is private, and it is the only thing that tells two apart.
#[test]
fn effect_debug_prints_the_job_host_or_alias_an_effect_names() {
    let name = || "queue3".to_owned();
    for (effect, text) in [
        (Effect::Cancel { job: name() }, "Cancel { job: \"queue3\" }"),
        (Effect::Ping { host: name() }, "Ping { host: \"queue3\" }"),
        (Effect::Wake { host: name() }, "Wake { host: \"queue3\" }"),
        (
            Effect::HostDetail { host: name() },
            "HostDetail { host: \"queue3\" }",
        ),
        (
            Effect::JobDetail { job: name() },
            "JobDetail { job: \"queue3\" }",
        ),
        (
            Effect::ProposeHost { alias: name() },
            "ProposeHost { alias: \"queue3\" }",
        ),
        (
            Effect::WriteHost { alias: name() },
            "WriteHost { alias: \"queue3\" }",
        ),
    ] {
        assert_eq!(format!("{effect:?}"), text);
    }
}

/// The effects with nothing private print every field as it is, a nested
/// confirmation included.
#[test]
fn effect_debug_prints_plain_fields_as_they_are() {
    for (effect, text) in [
        (
            Effect::Exec {
                what: ExecTarget::Shell {
                    host: "edge".to_owned(),
                },
                how: Placement::Tab,
            },
            "Exec { what: Shell { host: \"edge\" }, how: Tab }",
        ),
        (
            Effect::Confirm {
                plan: "wake edge".to_owned(),
                then: Box::new(Effect::Wake {
                    host: "edge".to_owned(),
                }),
            },
            "Confirm { plan: \"wake edge\", then: Wake { host: \"edge\" } }",
        ),
        (Effect::Yank("job-7".to_owned()), "Yank(\"job-7\")"),
        (
            Effect::Sync {
                profile: "code".to_owned(),
                on: Some("%queue".to_owned()),
                plan: true,
            },
            "Sync { profile: \"code\", on: Some(\"%queue\"), plan: true }",
        ),
        (
            Effect::WatchStart {
                profile: "code".to_owned(),
                on: None,
                plan: false,
            },
            "WatchStart { profile: \"code\", on: None, plan: false }",
        ),
        (
            Effect::WatchGangStart {
                gang_id: "gang-1".to_owned(),
                run_id: Some("run-2".to_owned()),
                on: "@all".to_owned(),
                plan: true,
            },
            "WatchGangStart { gang_id: \"gang-1\", run_id: Some(\"run-2\"), on: \"@all\", plan: true }",
        ),
    ] {
        assert_eq!(format!("{effect:?}"), text);
    }
}

/// The effects that launch work show where and what, and never the manifest,
/// the tokens, the working directory or an environment value.
#[test]
fn effect_debug_keeps_the_public_fields_of_a_launch_beside_the_redactions() {
    let run = Effect::Run {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: Some("/private".to_owned()),
        env: vec!["TOKEN=secret".to_owned(), "NAME".to_owned()],
    };
    assert_eq!(
        format!("{run:?}"),
        "Run { host_set: \"@all\", command: [\"true\"], cwd: Some(\"[redacted]\"), \
         env: [\"TOKEN=[redacted]\", \"NAME\"] }"
    );
    let confirm_run = Effect::ConfirmRun {
        host_set: "@all".to_owned(),
        command: vec!["true".to_owned()],
        cwd: None,
        env: Vec::new(),
        plan_token: "plan-token".to_owned(),
    };
    assert_eq!(
        format!("{confirm_run:?}"),
        "ConfirmRun { host_set: \"@all\", command: [\"true\"], cwd: None, env: [], \
         plan_token: \"[redacted]\" }"
    );
    let submit = Effect::Submit {
        manifest: "[env]".to_owned(),
        token: "submission-token".to_owned(),
        on: Some("%queue".to_owned()),
        plan: true,
    };
    assert_eq!(
        format!("{submit:?}"),
        "Submit { manifest: \"[redacted]\", token: \"[redacted]\", on: Some(\"%queue\"), \
         plan: true }"
    );
    let resume = Effect::Resume {
        manifest: "sweep.toml".to_owned(),
        run_id: Some("run-2".to_owned()),
        on: None,
    };
    assert_eq!(
        format!("{resume:?}"),
        "Resume { manifest: \"sweep.toml\", run_id: Some(\"run-2\"), on: None }"
    );
    let revoke = Effect::RevokePlan {
        token: "plan-token".to_owned(),
    };
    assert_eq!(
        format!("{revoke:?}"),
        "RevokePlan { token: \"[redacted]\" }"
    );
}

#[test]
fn clearing_private_run_state_drops_replay_and_input_copies() {
    let mut app = App::new(Vec::new());
    app.run_cwd = "/private".to_owned();
    app.run_env = "TOKEN=secret".to_owned();
    app.last_run_cwd = Some("/private".to_owned());
    app.last_run_env = vec!["TOKEN=secret".to_owned()];
    app.input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN=secret".to_owned(),
    });
    app.clear_private_run_state();
    assert!(app.run_cwd.is_empty());
    assert!(app.run_env.is_empty());
    assert!(app.last_run_cwd.is_none());
    assert!(app.last_run_env.is_empty());
    assert!(app.input.is_none());
}

#[test]
fn clearing_stale_run_form_preserves_submit_input_and_fences() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.overlay = Overlay::Submit;
    app.run_env = "TOKEN=old".to_owned();
    app.submit_text = "new draft".to_owned();
    app.submit_token = "new token".to_owned();
    let input = Input {
        kind: InputKind::SubmitText,
        buffer: "new editor text".to_owned(),
    };
    app.input = Some(input.clone());
    let ticket = app.begin_request(RequestKind::Action, RequestAccess::ReadOnly);

    assert!(app.clear_private_run_form_if_matches("", "TOKEN=old", Some(&input)));

    assert!(app.run_env.is_empty());
    assert_eq!(app.input, Some(input.clone()));
    for selection in [
        &app.request_state.active[&RequestKind::Action].selection,
        app.request_state.last_selection.as_ref().unwrap(),
    ] {
        assert_eq!(selection.submit_text, "new draft");
        assert_eq!(selection.input, Some(input.clone()));
        assert_eq!(selection.submit_form.as_ref().unwrap().token, "new token");
    }
    assert_eq!(app.request_state.active[&RequestKind::Action].id, ticket.id);
}

#[test]
fn clearing_private_run_state_scrubs_request_fences_without_resetting_identity() {
    let mut app = App::new(Vec::new());
    app.view = View::Run;
    app.run_cwd = "/private".to_owned();
    app.run_env = "TOKEN=secret".to_owned();
    app.input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN=secret".to_owned(),
    });
    let ticket = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
    let selection_generation = app.request_state.selection_generation();
    let mutation_generation = app.request_state.mutation_generation();

    app.clear_private_run_state();

    let active = app
        .request_state
        .active
        .get(&RequestKind::Action)
        .expect("the request identity remains active");
    for selection in [
        &active.selection,
        app.request_state
            .last_selection
            .as_ref()
            .expect("the last selection remains fenced"),
    ] {
        assert!(
            selection
                .run_form
                .as_ref()
                .is_some_and(|form| { form.cwd.is_empty() && form.env.is_empty() })
        );
        assert!(selection.input.is_none());
    }
    assert_eq!(active.id, ticket.id);
    assert_eq!(active.selection_generation, ticket.selection_generation);
    assert_eq!(
        app.request_state.selection_generation(),
        selection_generation
    );
    assert_eq!(app.request_state.mutation_generation(), mutation_generation);
}

/// Any declined plan is revoked, not only a wake: the token shown with the
/// overlay is the one revoked, and a confirmation without a token sends
/// nothing.
#[test]
fn declining_any_tokened_confirmation_revokes_exactly_its_plan() {
    let mut app = App::new(Vec::new());
    app.show_confirmation(
        "cancel job sd-1".to_owned(),
        Effect::Cancel {
            job: "sd-1".to_owned(),
        },
        Some("plan-cancel".to_owned()),
        None,
        Some("cancel".to_owned()),
    );
    assert_eq!(
        app.on_key(Key::Esc),
        Effect::RevokePlan {
            token: "plan-cancel".to_owned()
        }
    );
    assert!(matches!(app.overlay, Overlay::None));
    assert!(app.confirmation.is_none());

    app.show_confirmation(
        "cancel job sd-2".to_owned(),
        Effect::Cancel {
            job: "sd-2".to_owned(),
        },
        None,
        None,
        None,
    );
    assert_eq!(app.on_key(Key::Char('n')), Effect::None);
    assert!(matches!(app.overlay, Overlay::None));
}

#[test]
fn expiring_any_tokened_confirmation_revokes_its_plan() {
    let mut app = App::new(Vec::new());
    app.show_confirmation(
        "resume manifest.toml".to_owned(),
        Effect::Resume {
            manifest: "manifest.toml".to_owned(),
            run_id: None,
            on: None,
        },
        Some("plan-resume".to_owned()),
        Some(10),
        Some("resume".to_owned()),
    );
    app.now_ms = Some(10_000);

    assert_eq!(
        app.on_key(Key::Char('y')),
        Effect::RevokePlan {
            token: "plan-resume".to_owned()
        }
    );
    assert!(matches!(app.overlay, Overlay::None));
    assert!(app.confirmation.is_none());
    assert!(app.pending_plan.is_none());
}

/// `W` asks before it sends, whatever the host count.
///
/// The key asks the backend for a plan (the executors send an unapproved
/// wake as a plan request); the confirmation is that plan, and only `y`
/// on it raises the wake that sends.
#[test]
fn waking_a_host_is_confirmed_first_and_the_key_alone_sends_nothing() {
    let mut app = App::new(Vec::new());
    app.hosts = vec![host("edge", true)];
    app.view = View::Fleet;
    assert_eq!(
        app.on_key(Key::Char('W')),
        Effect::Wake {
            host: "edge".to_owned()
        }
    );
    assert!(app.pending_plan.is_none(), "the key carries no approval");
    // The backend's plan arrives and is shown.
    app.set_pending_plan(PendingPlan::Wake(WakeRequest::new("edge")));
    app.show_confirmation(
        "wake host edge".to_owned(),
        Effect::Wake {
            host: "edge".to_owned(),
        },
        Some("plan-1".to_owned()),
        None,
        Some("wake".to_owned()),
    );
    // Declining sends no wake; it revokes the declined plan, and only it.
    assert_eq!(
        app.on_key(Key::Char('n')),
        Effect::RevokePlan {
            token: "plan-1".to_owned()
        }
    );
    assert!(matches!(app.overlay, Overlay::None));
    assert!(app.pending_plan.is_none());
    assert!(app.confirmation.is_none());
    // Accepting is what raises it, with the plan retained for the executor.
    app.set_pending_plan(PendingPlan::Wake(WakeRequest::new("edge")));
    app.show_confirmation(
        "wake host edge".to_owned(),
        Effect::Wake {
            host: "edge".to_owned(),
        },
        Some("plan-1".to_owned()),
        None,
        Some("wake".to_owned()),
    );
    assert_eq!(
        app.on_key(Key::Char('y')),
        Effect::Wake {
            host: "edge".to_owned()
        }
    );
    assert!(app.pending_plan.is_some());
}

/// The two panels are toggles: a second press puts the table back.
#[test]
fn the_ledger_and_the_self_check_close_the_way_they_opened() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    assert_eq!(app.on_key(Key::Char('L')), Effect::Ledger);
    app.ledger = vec![LedgerRow {
        key: "sweep".to_owned(),
        jobs: 1,
        slot_hours: 0.5,
    }];
    assert_eq!(app.on_key(Key::Char('L')), Effect::None);
    assert!(app.ledger.is_empty());

    app.view = View::Config;
    assert_eq!(app.on_key(Key::Char('d')), Effect::Checks);
    app.checks = vec![CheckRow {
        name: "state".to_owned(),
        verdict: "ok".to_owned(),
        detail: "somewhere".to_owned(),
    }];
    assert_eq!(app.on_key(Key::Char('d')), Effect::None);
    assert!(app.checks.is_empty());
}

#[test]
fn tab_cycles_through_every_view_and_comes_back() {
    let mut app = app();
    let mut seen = vec![app.view];
    for _ in 0..View::ALL.len() {
        app.on_key(Key::Tab);
        seen.push(app.view);
    }
    assert_eq!(seen.first(), seen.last());
    assert_eq!(seen.len() - 1, View::ALL.len());
}

#[test]
fn number_keys_jump_straight_to_a_view_including_the_two_new_ones() {
    let mut app = app();
    app.on_key(Key::Char('3'));
    assert_eq!(app.view, View::Logs);
    app.on_key(Key::Char('6'));
    assert_eq!(app.view, View::Sessions);
    app.on_key(Key::Char('7'));
    assert_eq!(app.view, View::Config);
    app.on_key(Key::Char('1'));
    assert_eq!(app.view, View::Fleet);
}

#[test]
fn the_cursor_stops_at_the_ends_rather_than_wrapping() {
    // A list that jumps from the bottom to the top on one keypress is how
    // an operator cancels the wrong job.
    let mut app = app();
    app.view = View::Jobs;
    for _ in 0..10 {
        app.on_key(Key::Down);
    }
    assert_eq!(app.job_cursor, 2);
    for _ in 0..10 {
        app.on_key(Key::Up);
    }
    assert_eq!(app.job_cursor, 0);
}

/// The global keys are global — including in the Run view, which is the one
/// place they were not.
///
/// The first cockpit routed every printable character into whichever Run
/// field had focus, so `?`, `/`, `j` and `k` silently did nothing on one
/// screen out of five and the status line never said why. Focus is explicit
/// now: a field is entered with `i`, and until then `q` quits everywhere.
#[test]
fn the_global_keys_reach_every_view_when_no_field_has_focus() {
    for view in View::ALL {
        let mut quitter = app();
        quitter.view = view;
        assert_eq!(quitter.on_key(Key::Char('q')), Effect::Quit, "{view:?}");

        let mut helper = app();
        helper.view = view;
        helper.on_key(Key::Char('?'));
        assert_eq!(helper.overlay, Overlay::Help, "{view:?}");
    }
}

#[test]
fn typing_into_a_field_does_not_quit_and_esc_gives_the_keys_back() {
    // The bug this exists for: a cockpit where typing `q` into a command
    // field exits and eats what you were writing.
    let mut app = app();
    app.view = View::Run;
    app.run_field = RunField::Command;
    app.on_key(Key::Char('i'));
    for c in "uname -sq".chars() {
        app.on_key(Key::Char(c));
    }
    assert!(!app.quit);
    assert_eq!(app.input.as_ref().unwrap().buffer, "uname -sq");

    app.on_key(Key::Esc);
    assert!(app.input.is_none());
    // And now `q` means quit again, which is the half that was missing.
    assert_eq!(app.on_key(Key::Char('q')), Effect::Quit);
}

#[test]
fn a_committed_field_lands_in_the_state_it_was_typed_for() {
    let mut app = app();
    app.view = View::Run;
    app.run_field = RunField::Command;
    app.on_key(Key::Char('i'));
    for c in "hostname".chars() {
        app.on_key(Key::Char(c));
    }
    app.on_key(Key::Enter);
    assert_eq!(app.run_command, "hostname");
    assert!(app.input.is_none());
}

#[test]
fn rerun_keeps_the_working_directory_and_environment_from_the_last_run() {
    let mut app = app();
    app.view = View::Run;
    app.run_hosts = "@work".to_owned();
    app.run_command = "python train.py".to_owned();
    app.run_cwd = "/srv/project".to_owned();
    app.run_env = "WANDB_MODE CUDA_VISIBLE_DEVICES".to_owned();
    let first = app.on_key(Key::Enter);
    assert_eq!(
        first,
        Effect::Run {
            host_set: "@work".to_owned(),
            command: vec!["python".to_owned(), "train.py".to_owned()],
            cwd: Some("/srv/project".to_owned()),
            env: vec!["WANDB_MODE".to_owned(), "CUDA_VISIBLE_DEVICES".to_owned()],
        }
    );

    app.run_cwd = "/tmp".to_owned();
    app.run_env = "OTHER".to_owned();
    assert_eq!(app.on_key(Key::Char('!')), first);
}

#[test]
fn submit_picker_edits_invalidate_an_old_preview() {
    let mut app = app();
    app.overlay = Overlay::Submit;
    app.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
    app.submit_plan_lines = vec!["old preview".to_owned()];
    app.submit_plan_token = Some("plan-1".to_owned());
    app.submit_plan_expires_at = Some(42);
    app.set_pending_plan(PendingPlan::Submit(SubmitRequest::file(
        "a.toml", "submit-1",
    )));

    app.on_key(Key::Down);
    assert_eq!(app.manifest_cursor, 1);
    assert!(app.submit_plan_lines.is_empty());
    assert!(app.submit_plan_token.is_none());
    assert!(app.submit_plan_expires_at.is_none());
    assert!(app.pending_plan.is_none());

    app.submit_plan_lines = vec!["another preview".to_owned()];
    app.submit_plan_token = Some("plan-2".to_owned());
    app.set_pending_plan(PendingPlan::Submit(SubmitRequest::file(
        "b.toml", "submit-2",
    )));
    app.submit_drain = false;
    app.on_key(Key::Char('d'));
    assert!(app.submit_plan_lines.is_empty());
    assert!(app.submit_plan_token.is_none());
    assert!(app.pending_plan.is_none());
}

#[test]
fn submit_picker_supports_up_token_and_guarded_inline_edit_keys() {
    let mut app = app();
    app.overlay = Overlay::Submit;
    app.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
    app.manifest_cursor = 1;
    assert_eq!(app.on_key(Key::Up), Effect::None);
    assert_eq!(app.manifest_cursor, 0);

    app.on_key(Key::Char('t'));
    assert_eq!(
        app.input.as_ref().map(|input| input.kind.clone()),
        Some(InputKind::SubmitToken)
    );
    app.input = None;

    app.submit_text_mode = false;
    assert_eq!(app.on_key(Key::Char('i')), Effect::None);
    assert!(app.input.is_none(), "inline editor opened in file mode");
    app.submit_text_mode = true;
    app.on_key(Key::Char('i'));
    assert_eq!(
        app.input.as_ref().map(|input| input.kind.clone()),
        Some(InputKind::SubmitText)
    );
}

#[test]
fn submit_preview_revokes_once_when_dismissed_or_edited() {
    fn preview() -> App {
        let mut app = app();
        app.overlay = Overlay::Submit;
        app.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
        app.show_submit_plan(
            vec!["preview".to_owned()],
            Some("old-token".to_owned()),
            Some(42),
        );
        app
    }
    let revoke = Effect::RevokePlan {
        token: "old-token".to_owned(),
    };

    for key in [Key::Esc, Key::Char('q'), Key::Char('d'), Key::Down] {
        let mut app = preview();
        assert_eq!(app.on_key(key), revoke);
        assert_eq!(app.on_key(Key::Char('d')), Effect::None);
    }

    let mut app = preview();
    app.on_key(Key::Char('t'));
    assert_eq!(app.on_key(Key::Char('x')), revoke);
    assert_eq!(app.on_key(Key::Backspace), Effect::None);

    let mut app = preview();
    app.on_key(Key::Char('t'));
    assert_eq!(app.on_key(Key::Esc), Effect::None);
    assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
}

#[test]
fn submit_preview_is_not_revoked_by_focus_or_consumed_submit() {
    let mut app = app();
    app.overlay = Overlay::Submit;
    app.manifests = vec!["a.toml".to_owned()];
    app.show_submit_plan(
        vec!["preview".to_owned()],
        Some("old-token".to_owned()),
        Some(42),
    );
    app.on_key(Key::Char('t'));
    assert_eq!(app.on_key(Key::Esc), Effect::None);
    assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));

    // Enter from the plan picker consumes the approval path without
    // revoking the token while it moves into confirmation.
    assert!(matches!(app.on_key(Key::Enter), Effect::None));
    assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
    assert!(matches!(
        app.on_key(Key::Char('y')),
        Effect::Submit { plan: false, .. }
    ));
    assert_eq!(app.submit_plan_token.as_deref(), Some("old-token"));
}

/// The exact keys a help row names, as the state machine spells them.
///
/// Tokens rather than a substring over the joined key column: the old
/// check passed `e`, `n`, `t` and `r` because the word "enter" contains
/// them.
fn documented_keys(bindings: &[(&str, &str)]) -> Vec<Key> {
    let mut keys = Vec::new();
    for (column, _) in bindings {
        if *column == "/" {
            keys.push(Key::Char('/'));
            continue;
        }
        for token in column
            .split(' ')
            .filter(|token| !token.is_empty() && *token != "/")
        {
            match token {
                "1-7" => keys.extend(('1'..='7').map(Key::Char)),
                "tab" => keys.push(Key::Tab),
                "shift-tab" => keys.push(Key::BackTab),
                "enter" => keys.push(Key::Enter),
                "esc" => keys.push(Key::Esc),
                "up" => keys.push(Key::Up),
                "down" => keys.push(Key::Down),
                // Chords the native loop reads before the state machine,
                // and the words of "other keys".
                "ctrl-c" | "^t" | "other" | "keys" => {}
                single if single.chars().count() == 1 => {
                    keys.push(Key::Char(single.chars().next().unwrap()));
                }
                other => panic!("help key {other:?} is not a key this test knows"),
            }
        }
    }
    keys
}

/// Every key the cockpit can receive: printable ASCII and the named keys.
fn every_key() -> Vec<Key> {
    (' '..='~')
        .map(Key::Char)
        .chain([
            Key::Enter,
            Key::Esc,
            Key::Tab,
            Key::BackTab,
            Key::Backspace,
            Key::Up,
            Key::Down,
        ])
        .collect()
}

/// A cockpit with a row in every table, so a key has something to act on.
fn populated(view: View) -> App {
    let mut probe = app();
    probe.view = view;
    probe.absorb_fleet(vec![host("edge", true), host("nova", true)]);
    let mut gang = job("sd-g");
    gang.gang = Some("study".to_owned());
    gang.manifest = Some("sweep".to_owned());
    probe.absorb_jobs(vec![gang, job("sd-b")]);
    probe.profiles = vec![SyncRow {
        name: "push-code".to_owned(),
        direction: "push".to_owned(),
        host_set: "@work".to_owned(),
    }];
    probe.absorb_sessions(vec![SessionRow {
        host: "edge".to_owned(),
        name: "main".to_owned(),
        backend: "zellij".to_owned(),
        exited: false,
    }]);
    probe.run_results = vec![
        RunRow {
            hosts: "edge".to_owned(),
            exit: Some(0),
            output: "a".to_owned(),
        },
        RunRow {
            hosts: "nova".to_owned(),
            exit: Some(1),
            output: "b".to_owned(),
        },
    ];
    probe.run_command = "uptime".to_owned();
    probe.last_run = Some(("edge".to_owned(), vec!["uptime".to_owned()]));
    probe.log_job = Some("sd-g".to_owned());
    probe.log_text = "one\ntwo\nthree\n".into();
    probe.log_search = "t".to_owned();
    probe.log_remote_path = Some("/remote/log".to_owned());
    probe.config_plans = vec![PlanRow {
        token: "plan-1".to_owned(),
        action: "sync".to_owned(),
        expires_in: 60,
        summary: "sync".to_owned(),
    }];
    probe.config_pane = if view == View::Config { 2 } else { 0 };
    probe.candidates = vec!["newbox".to_owned()];
    probe.manifests = vec!["a.toml".to_owned(), "b.toml".to_owned()];
    probe.sync_results.insert(
        "push-code".to_owned(),
        Synced {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            profile: "push-code".to_owned(),
            direction: "push".to_owned(),
            hosts: vec!["edge".to_owned()],
            results: Vec::new(),
            summary: SyncSummary {
                total: 1,
                ok: 1,
                failed: 0,
            },
        },
    );
    probe.status.clear();
    probe.observe_selection();
    probe
}

/// Presses `key` and says whether anything at all changed.
///
/// "Anything" is the whole state, compared through its `Debug` form, plus
/// the effect: a key that only rewrites the status line is still a key
/// that does something, and has to be in the overlay.
fn does_something(probe: &mut App, key: Key) -> bool {
    let before = format!("{probe:?}");
    let effect = probe.on_key(key);
    effect != Effect::None || format!("{probe:?}") != before
}

/// `?` is the contract: a key that is not in the overlay does nothing.
///
/// Driven rather than eyeballed — every key the cockpit can receive is
/// pressed in every view, over a table with rows in it, and anything that
/// changes any state or asks for any effect has to be named in that view's
/// overlay by its exact key. The same holds inside the submit modal, a
/// confirmation and the overlay itself. This is the test that stops the
/// overlay drifting behind `on_key`, which is the only way a help screen
/// becomes a lie.
#[test]
fn every_key_that_does_something_is_in_the_help_overlay() {
    for view in View::ALL {
        let documented = documented_keys(&populated(view).bindings());
        for key in every_key() {
            let mut probe = populated(view);
            if does_something(&mut probe, key) {
                assert!(
                    documented.contains(&key),
                    "{view:?}: {key:?} does something and is not in the help overlay"
                );
            }
        }

        // Inside the help overlay: every key either scrolls or closes it,
        // and none of them reaches the view underneath.
        for key in every_key() {
            let mut probe = populated(view);
            probe.on_key(Key::Char('?'));
            let effect = probe.on_key(key);
            assert_eq!(effect, Effect::None, "{view:?}: {key:?} fell through help");
            assert_eq!(probe.view, view, "{view:?}: {key:?} fell through help");
            assert!(!probe.quit, "{view:?}: {key:?} quit from inside help");
        }
    }

    // The submit modal's keys are listed on the Jobs overlay.
    let documented = documented_keys(&populated(View::Jobs).bindings());
    for text_mode in [false, true] {
        for key in every_key() {
            let mut probe = populated(View::Jobs);
            probe.on_key(Key::Char('n'));
            probe.submit_text_mode = text_mode;
            probe.submit_text = "a = 1".to_owned();
            probe.status.clear();
            probe.observe_selection();
            if does_something(&mut probe, key) {
                assert!(
                    documented.contains(&key),
                    "submit modal (inline {text_mode}): {key:?} is not in the overlay"
                );
            }
        }
    }

    // A confirmation's keys are listed on every overlay.
    for key in every_key() {
        let mut probe = populated(View::Jobs);
        probe.on_key(Key::Char('c'));
        assert!(matches!(probe.overlay, Overlay::Confirm { .. }));
        probe.status.clear();
        if does_something(&mut probe, key) {
            assert!(
                documented.contains(&key) || !matches!(probe.overlay, Overlay::Confirm { .. }),
                "confirmation: {key:?} does something other than cancel, undocumented"
            );
        }
    }
}

/// `q` during a mutation warns first, and Esc never quits — in particular
/// not the second Esc after one that closed an overlay.
#[test]
fn quitting_mid_action_asks_again_and_escape_never_quits() {
    let mut app = app();
    app.view = View::Run;
    let _ticket = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
    assert_eq!(app.on_key(Key::Char('q')), Effect::None);
    assert!(!app.quit);
    assert!(app.status.contains("still running"), "{}", app.status);
    assert!(app.alarm);
    // Anything in between takes the warning back.
    app.on_key(Key::Char('j'));
    assert_eq!(app.on_key(Key::Char('q')), Effect::None);
    assert_eq!(app.on_key(Key::Char('q')), Effect::Quit);
    assert!(app.quit_abandoned);

    // A read in flight is not worth a second keystroke.
    let mut reading = App::new(Vec::new());
    let _ticket = reading.begin_request(RequestKind::Fleet, RequestAccess::ReadOnly);
    assert_eq!(reading.on_key(Key::Char('q')), Effect::Quit);
    assert!(!reading.quit_abandoned);

    for opener in [Key::Char('?'), Key::Char('n')] {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.on_key(opener);
        assert_ne!(app.overlay, Overlay::None);
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert_eq!(app.overlay, Overlay::None);
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert_eq!(app.on_key(Key::Esc), Effect::None);
        assert!(!app.quit, "{opener:?} then Esc Esc quit the cockpit");
    }
}

/// In a browser there is nothing to quit: `q` says so, and the help has
/// no Ctrl-C row and no "q again quits" (the design amended).
#[test]
fn a_browser_face_has_no_quit_and_no_ctrl_c() {
    for view in View::ALL {
        let mut app = populated(view);
        app.face = Face::Browser;
        let bindings = app.bindings();
        assert!(bindings.iter().all(|(key, _)| *key != "ctrl-c"), "{view:?}");
        assert!(
            bindings
                .iter()
                .all(|(_, what)| !what.contains("quit;") && !what.contains("ctrl-c")),
            "{view:?}: {bindings:?}"
        );
        assert_eq!(app.on_key(Key::Char('q')), Effect::None);
        assert!(!app.quit);
        assert_eq!(app.status, BROWSER_QUIT);
    }
    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    let _ticket = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
    app.on_key(Key::Char('q'));
    app.on_key(Key::Char('q'));
    assert!(!app.quit);
    assert_eq!(app.status, BROWSER_QUIT_IN_FLIGHT);
    assert!(!app.status.contains("ctrl-c"));

    // The terminal keeps both.
    let terminal = populated(View::Fleet).bindings();
    assert!(terminal.iter().any(|(key, _)| *key == "ctrl-c"));
}

/// A browser has nothing to quit, so neither Esc's sentence nor the
/// footer may advertise `q` quitting there.
#[test]
fn a_browser_never_advertises_q_quitting() {
    for view in View::ALL {
        let mut app = populated(view);
        app.face = Face::Browser;
        app.on_key(Key::Esc);
        assert!(!app.status.contains("q quits"), "{view:?}: {}", app.status);
        for width in [40, 80, 120] {
            let footer = view::status_line_text(&app, width);
            assert!(!footer.contains("q: quit"), "{view:?} at {width}: {footer}");
            assert!(!footer.contains("q quits"), "{view:?} at {width}: {footer}");
        }
    }
    let mut terminal = populated(View::Fleet);
    terminal.on_key(Key::Esc);
    assert!(terminal.status.contains("q quits"));
    assert!(view::status_line_text(&terminal, 120).contains("q: quit"));
}

/// One closing line for a run, whether it streamed or came back whole:
/// the whole-run path counts the same classes the live
/// summary does.
#[test]
fn a_whole_run_closes_with_the_same_line_as_a_live_run() {
    use spacedeck::contract::{HostResult, HostStatus, StreamEvent, Summary};
    let mut live = App::new(Vec::new());
    live.absorb_stream_event(&StreamEvent::HostDone {
        schema: "spacedeck/v1".to_owned(),
        host: "a".to_owned(),
        exit: Some(0),
        status: HostStatus::Ok,
        duration_ms: 1,
        error: None,
        retryable: None,
    });
    live.absorb_stream_event(&StreamEvent::HostDone {
        schema: "spacedeck/v1".to_owned(),
        host: "b".to_owned(),
        exit: None,
        status: HostStatus::Unreachable,
        duration_ms: 1,
        error: Some("down".to_owned()),
        retryable: None,
    });
    live.absorb_stream_event(&StreamEvent::summary(Summary {
        total: 2,
        ok: 1,
        unreachable: 1,
        ..Summary::default()
    }));

    let mut down = HostResult::ok("b", 0, String::new(), 1);
    down.status = HostStatus::Unreachable;
    down.exit = None;
    down.error = Some("down".to_owned());
    let mut whole = App::new(Vec::new());
    whole.absorb_run_rows(
        vec![
            RunRow {
                hosts: "a".to_owned(),
                exit: Some(0),
                output: String::new(),
            },
            RunRow {
                hosts: "b".to_owned(),
                exit: None,
                output: String::new(),
            },
        ],
        &[down],
    );
    assert_eq!(whole.status, live.status);
    assert_eq!(
        whole.status,
        "2 host(s): 1 ok, 0 failed, 1 unreachable — 2 distinct answer(s)"
    );
    assert!(whole.alarm && live.alarm);
}

/// A confirmation a person reads carries no agent instruction:
/// `next_step` says "call wake again with `plan_token`".
#[test]
fn a_plan_shown_to_a_person_has_no_agent_instruction() {
    let text = super::plan_text("wake host testnet1", &["testnet1".to_owned()]);
    assert!(text.contains("wake host testnet1"), "{text}");
    assert!(text.contains("testnet1"), "{text}");
    assert!(!text.contains("plan_token"), "{text}");
    assert!(super::plan_text("x", &[]).contains("(none)"));
}

/// Inside any overlay `q` never reaches the quit handler: it cancels a
/// confirmation, and closes help, a detail or the submit modal as Esc
/// does — on either face.
#[test]
fn q_inside_an_overlay_never_quits() {
    for face in [Face::Terminal, Face::Browser] {
        let openers: [(View, &[Key]); 5] = [
            (View::Jobs, &[Key::Char('?')]),
            (View::Jobs, &[Key::Char('c')]),
            (View::Jobs, &[Key::Char('n')]),
            (View::Jobs, &[Key::Char('n'), Key::Char('?')]),
            (View::Sessions, &[Key::Char('d')]),
        ];
        for (view, keys) in openers {
            let mut probe = populated(view);
            probe.face = face;
            for key in keys {
                probe.on_key(*key);
            }
            assert_ne!(probe.overlay, Overlay::None, "{keys:?}");
            let before = probe.overlay.clone();
            let mut esc = populated(view);
            esc.face = face;
            for key in keys {
                esc.on_key(*key);
            }
            assert_eq!(
                probe.on_key(Key::Char('q')),
                Effect::None,
                "{face:?} {keys:?}"
            );
            esc.on_key(Key::Esc);
            assert!(!probe.quit, "{face:?} {keys:?} quit from {before:?}");
            assert_eq!(
                probe.overlay, esc.overlay,
                "{face:?} {keys:?}: q is not Esc"
            );
            assert_ne!(probe.status, BROWSER_QUIT, "{face:?} {keys:?}");
        }
    }
}

/// A failure survives the refresh that lands after it, until a key.
#[test]
fn a_failure_stays_on_the_status_line_until_the_next_key() {
    let mut app = App::new(Vec::new());
    app.fail("no mac for localbad");
    // What a refresh does a second later, on both faces.
    app.alarm = false;
    app.status = "5 host(s), 5 unreachable".to_owned();
    app.absorb_fleet(vec![host("localbad", false)]);
    assert_eq!(app.failure.as_deref(), Some("no mac for localbad"));
    app.on_key(Key::Char('j'));
    assert_eq!(app.failure, None);
}

/// A failing background refresh does not replace an action's kept
/// failure; it shows beside it and against its view.
#[test]
fn a_failing_refresh_does_not_replace_a_kept_action_failure() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.fail("submit refused: manifest is not valid");
    app.load_failed(View::Jobs, "no host answered the jobs listing");
    assert_eq!(
        app.failure.as_deref(),
        Some("submit refused: manifest is not valid")
    );
    assert_eq!(app.status, "no host answered the jobs listing");
    assert_eq!(
        app.load_errors.get(&View::Jobs).map(String::as_str),
        Some("no host answered the jobs listing")
    );
    // With nothing kept, a refresh failure is itself the failure.
    let mut quiet = App::new(Vec::new());
    quiet.load_failed(View::Fleet, "server gone");
    assert_eq!(quiet.failure.as_deref(), Some("server gone"));
}

/// The live count is hosts without a `host_done`, not rows without an
/// exit.
#[test]
fn the_live_count_is_the_hosts_not_yet_done() {
    use spacedeck::contract::{HostStatus, Stream, StreamEvent};
    let mut app = App::new(Vec::new());
    app.live_hosts = Some(4);
    for host in ["a", "b"] {
        app.absorb_stream_event(&StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: host.to_owned(),
            exit: None,
            status: HostStatus::Unreachable,
            duration_ms: 1,
            error: Some("down".to_owned()),
            retryable: None,
        });
    }
    app.absorb_stream_event(&StreamEvent::line("c", Stream::Stdout, "hi"));
    assert!(
        app.status
            .starts_with("running: 2 of 4 host(s) still answering"),
        "{}",
        app.status
    );
    // Without a known total, only hosts seen and not done count.
    app.live_hosts = None;
    app.absorb_stream_event(&StreamEvent::line("c", Stream::Stdout, "again"));
    assert!(
        app.status.starts_with("running: 1 host(s)"),
        "{}",
        app.status
    );
}

/// `?` inside the submit modal shows the bindings and returns to the
/// modal, with what was typed intact.
#[test]
fn help_from_the_submit_modal_returns_to_it() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.on_key(Key::Char('n'));
    app.on_key(Key::Char('m'));
    app.submit_text = "a = 1".to_owned();
    app.on_key(Key::Char('?'));
    assert_eq!(app.overlay, Overlay::Help);
    app.on_key(Key::Char('j'));
    assert_eq!(app.overlay, Overlay::Help);
    app.on_key(Key::Esc);
    assert_eq!(app.overlay, Overlay::Submit);
    assert_eq!(app.submit_text, "a = 1");
    assert!(app.submit_text_mode);
    // And help opened from the view still closes to the view.
    app.on_key(Key::Esc);
    app.on_key(Key::Char('?'));
    app.on_key(Key::Esc);
    assert_eq!(app.overlay, Overlay::None);
}

/// Inline TOML takes a newline, and Esc keeps what was typed.
#[test]
fn inline_manifest_text_takes_newlines() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.on_key(Key::Char('n'));
    app.on_key(Key::Char('m'));
    app.on_key(Key::Char('i'));
    for key in "a=1".chars().map(Key::Char) {
        app.on_key(key);
    }
    assert_eq!(app.on_key(Key::Enter), Effect::None);
    assert!(app.input.is_some(), "enter left the field");
    for key in "[[job]]".chars().map(Key::Char) {
        app.on_key(key);
    }
    app.on_key(Key::Esc);
    assert!(app.input.is_none());
    assert_eq!(app.submit_text, "a=1\n[[job]]");
    assert_eq!(app.overlay, Overlay::Submit);
}

/// A host that never ran reads as unreachable, with its reason, and the
/// status line says how the run went rather than how many answers folded.
#[test]
fn a_failed_host_in_a_live_run_shows_its_status_and_reason() {
    use spacedeck::contract::{HostStatus, StreamEvent, Summary};
    let mut app = App::new(Vec::new());
    app.view = View::Run;
    let done = StreamEvent::HostDone {
        schema: "spacedeck/v1".to_owned(),
        host: "hang".to_owned(),
        exit: None,
        status: HostStatus::Unreachable,
        duration_ms: 30_000,
        error: Some("could not reach hang: no SSH banner".to_owned()),
        retryable: None,
    };
    assert!(!app.absorb_stream_event(&done));
    let summary = StreamEvent::summary(Summary {
        total: 1,
        unreachable: 1,
        ..Summary::default()
    });
    assert!(app.absorb_stream_event(&summary));
    assert_eq!(app.run_results.len(), 1);
    let outcome = app.row_outcome(&app.run_results[0]).unwrap();
    assert_eq!(outcome.status, HostStatus::Unreachable);
    assert!(app.status.contains("1 unreachable"), "{}", app.status);
    assert!(!app.status.starts_with("1 distinct"), "{}", app.status);
    assert!(app.alarm);

    app.on_key(Key::Char('d'));
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("no detail: {:?}", app.overlay);
    };
    assert!(
        body.iter().any(|line| line.contains("unreachable")),
        "{body:?}"
    );
    assert!(
        body.iter().any(|line| line.contains("no SSH banner")),
        "{body:?}"
    );
}

/// Unreachable hosts with different reasons do not fold into one row.
#[test]
fn different_failures_do_not_fold_together() {
    use spacedeck::contract::{HostStatus, StreamEvent};
    let mut app = App::new(Vec::new());
    for (host, error) in [("a", "refused"), ("b", "timed out"), ("c", "refused")] {
        app.absorb_stream_event(&StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: host.to_owned(),
            exit: None,
            status: HostStatus::Unreachable,
            duration_ms: 1,
            error: Some(error.to_owned()),
            retryable: None,
        });
    }
    assert_eq!(app.run_results.len(), 2, "{:?}", app.run_results);
    for row in &app.run_results {
        let outcome = app.row_outcome(row).unwrap_or_else(|| panic!("{row:?}"));
        assert_eq!(outcome.status, HostStatus::Unreachable);
    }
}

/// The `:` line names the verbs it accepts, refuses flags it would ignore,
/// and refuses a job id that cannot be one before a confirmation.
#[test]
fn the_command_line_says_what_it_accepts() {
    let parse = |line: &str| {
        App::parse_command(
            &line
                .split_whitespace()
                .map(ToOwned::to_owned)
                .collect::<Vec<_>>(),
        )
    };
    let unknown = parse("drain foo").unwrap_err();
    assert!(
        unknown.contains("run") && unknown.contains("jobs"),
        "{unknown}"
    );
    assert!(parse("jobs --all").unwrap_err().contains("--all"));
    assert!(parse("status --json").unwrap_err().contains("--json"));
    assert!(parse("cancel nosuchjob").is_err());
    assert!(parse("job nosuchjob").is_err());
    assert!(parse("sync dots --on @lab").is_ok());

    let mut app = App::new(Vec::new());
    app.on_key(Key::Char(':'));
    for key in "help".chars().map(Key::Char) {
        app.on_key(key);
    }
    app.on_key(Key::Enter);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("no verb list: {:?}", app.overlay);
    };
    assert!(
        body.iter().any(|line| line.starts_with("submit")),
        "{body:?}"
    );

    let mut app = App::new(Vec::new());
    app.on_key(Key::Char(':'));
    for key in "help submit".chars().map(Key::Char) {
        app.on_key(key);
    }
    app.on_key(Key::Enter);
    assert_eq!(app.overlay, Overlay::None, "a topic opened the list");
    assert!(app.status.contains("unexpected submit"), "{}", app.status);

    let mut app = App::new(Vec::new());
    app.on_key(Key::Char(':'));
    app.on_key(Key::Char('s'));
    app.on_key(Key::Char('u'));
    app.on_key(Key::Tab);
    assert_eq!(app.input.as_ref().unwrap().buffer, "submit ");

    let mut app = App::new(Vec::new());
    app.on_key(Key::Char(':'));
    for key in "hel".chars().map(Key::Char) {
        app.on_key(key);
    }
    app.on_key(Key::Tab);
    assert_eq!(app.input.as_ref().unwrap().buffer, "help ");
}

/// `W` asks the backend for a plan; it does not invent the confirmation.
#[test]
fn wake_asks_the_backend_for_its_plan() {
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![host("node1", false), host("node2", false)]);
    app.on_key(Key::Char('j'));
    assert_eq!(
        app.on_key(Key::Char('W')),
        Effect::Wake {
            host: "node2".to_owned()
        }
    );
    assert_eq!(app.overlay, Overlay::None);
}

/// `cancel` asks first, on any count.
///
/// MCP autoconfirms a single-host cancel and is right to: a tool call is a
/// deliberate act. A `c` pressed in the wrong view is not, and a table row
/// is a far cheaper thing to hit by accident than a tool invocation — so
/// this is a cockpit-specific guard rather than face parity.
#[test]
fn cancel_asks_before_it_kills_and_names_the_job_and_host() {
    let mut app = app();
    app.view = View::Jobs;
    app.job_cursor = 2;
    // The confirmation is state, not an effect handed out: `on_key` keeps
    // it, and `y` is what turns it back into something to do.
    assert_eq!(app.on_key(Key::Char('c')), Effect::None);
    let Overlay::Confirm { plan, then } = app.overlay.clone() else {
        panic!("cancel should ask first, overlay was {:?}", app.overlay);
    };
    assert!(plan.contains("sd-c"), "{plan}");
    assert!(plan.contains("edge"), "{plan}");
    assert_eq!(
        *then,
        Effect::Cancel {
            job: "sd-c".to_owned()
        }
    );
}

#[test]
fn a_confirmation_runs_only_on_y_and_anything_else_cancels() {
    let mut app = app();
    app.view = View::Jobs;
    app.on_key(Key::Char('c'));
    assert_eq!(app.on_key(Key::Char('n')), Effect::None);
    assert_eq!(app.overlay, Overlay::None);
    assert!(app.status.contains("cancelled"), "{}", app.status);

    app.on_key(Key::Char('c'));
    let effect = app.on_key(Key::Char('y'));
    assert!(matches!(effect, Effect::Cancel { .. }), "{effect:?}");
    assert_eq!(app.overlay, Overlay::None);
}

#[test]
fn confirmation_scroll_keys_keep_the_plan_pending_until_y() {
    let mut app = app();
    app.show_confirmation(
        "run with a long public preview".to_owned(),
        Effect::RefreshFleet,
        Some("plan-1".to_owned()),
        Some(9_999),
        Some("run".to_owned()),
    );

    assert_eq!(app.on_key(Key::Down), Effect::None);
    assert_eq!(app.confirmation_scroll, 1);
    assert_eq!(app.on_key(Key::Char('u')), Effect::None);
    assert_eq!(app.confirmation_scroll, 0);
    assert!(matches!(app.overlay, Overlay::Confirm { .. }));
    assert_eq!(app.on_key(Key::Char('d')), Effect::None);
    assert_eq!(app.confirmation_scroll, 8);
    assert_eq!(app.on_key(Key::Char('y')), Effect::RefreshFleet);
    assert_eq!(app.overlay, Overlay::None);
    assert_eq!(app.confirmation_scroll, 0);
}

#[test]
fn a_typed_plan_keeps_its_canonical_request_until_y_is_executed() {
    let mut app = app();
    let mut request = SubmitRequest::text("name = 'sweep'", "submit-1");
    request.run_id = Some("d".repeat(64));
    app.set_pending_plan(PendingPlan::Submit(request.clone()));
    app.show_confirmation(
        "submit sweep\nhosts: edge\nconfirm".to_owned(),
        Effect::Submit {
            manifest: "name = 'sweep'".to_owned(),
            token: "submit-1".to_owned(),
            on: None,
            plan: false,
        },
        Some("plan-1".to_owned()),
        Some(9_999),
        Some("submit".to_owned()),
    );

    assert!(matches!(
        app.on_key(Key::Char('y')),
        Effect::Submit { plan: false, .. }
    ));
    assert_eq!(app.pending_plan, Some(PendingPlan::Submit(request.clone())));
    assert_eq!(app.take_pending_submit(), Some(request));
    assert!(app.pending_plan.is_none());
}

#[test]
fn request_fences_reject_a_response_after_selection_or_mutation_changes() {
    let mut app = app();
    app.view = View::Jobs;
    let read = app.begin_request(RequestKind::Jobs, RequestAccess::ReadOnly);
    app.job_cursor = 1;
    assert!(
        !app.accepts_request(&read),
        "a moved cursor is a new selection"
    );
    assert!(app.finish_request(&read, RequestCompletion::Unchanged));

    let old_read = app.begin_request(RequestKind::Jobs, RequestAccess::ReadOnly);
    let write = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
    assert!(app.finish_request(&write, RequestCompletion::MutationCompleted));
    assert!(
        !app.accepts_request(&old_read),
        "a completed write invalidates reads"
    );
    assert!(app.finish_request(&old_read, RequestCompletion::Unchanged));
    assert!(!app.requests_busy());
}

#[test]
fn request_fences_remember_a_selection_that_moved_away_and_back() {
    let mut app = app();
    app.view = View::Jobs;
    let read = app.begin_request(RequestKind::Jobs, RequestAccess::ReadOnly);

    app.view = View::Fleet;
    app.observe_selection();
    app.view = View::Jobs;
    app.observe_selection();

    assert_eq!(app.job_cursor, read.selection.job_cursor);
    assert!(!app.accepts_request(&read));
    assert!(app.finish_request(&read, RequestCompletion::Unchanged));
}

#[test]
fn request_identity_ignores_hidden_tables() {
    let mut app = app();
    app.view = View::Fleet;
    let read = app.begin_request(RequestKind::Fleet, RequestAccess::ReadOnly);

    // A jobs refresh can populate this hidden table while the fleet sweep
    // is waiting. That data must not make the fleet answer stale.
    app.absorb_jobs(vec![job("sd-hidden")]);
    assert!(app.accepts_request(&read));
    assert!(app.finish_request(&read, RequestCompletion::Unchanged));
}

#[test]
fn submit_picker_escape_discards_the_retained_plan() {
    let mut app = app();
    app.overlay = Overlay::Submit;
    app.submit_plan_lines = vec!["preview".to_owned()];
    app.submit_plan_token = Some("token".to_owned());
    app.submit_plan_expires_at = Some(42);
    app.set_pending_plan(PendingPlan::Submit(SubmitRequest::text(
        "name = 'sweep'",
        "submit",
    )));

    assert_eq!(
        app.on_key(Key::Esc),
        Effect::RevokePlan {
            token: "token".to_owned()
        }
    );
    assert_eq!(app.overlay, Overlay::None);
    assert!(app.pending_plan.is_none());
    assert!(app.submit_plan_lines.is_empty());
    assert!(app.submit_plan_token.is_none());
    assert!(app.submit_plan_expires_at.is_none());
}

#[test]
fn opening_submit_requests_history_for_recent_file_ordering() {
    let mut app = app();
    app.view = View::Jobs;
    app.manifests = vec!["old.toml".to_owned(), "recent.toml".to_owned()];

    assert_eq!(app.on_key(Key::Char('n')), Effect::History);
    assert_eq!(app.overlay, Overlay::Submit);
}

#[test]
fn a_live_run_owns_the_action_slot_until_it_is_abandoned() {
    let mut app = app();
    let (_sender, receiver) = mpsc::channel();
    app.begin_live_run(receiver);
    assert!(app.requests_busy());
    app.abandon_live_run();
    assert!(!app.requests_busy());
}

#[test]
fn a_filter_narrows_the_table_and_esc_clears_it_before_it_quits() {
    let mut app = app();
    app.view = View::Jobs;
    app.on_key(Key::Char('/'));
    for c in "sd-b".chars() {
        app.on_key(Key::Char(c));
    }
    app.on_key(Key::Enter);
    assert_eq!(app.visible_jobs().len(), 1);
    assert_eq!(app.visible_jobs()[0].id, "sd-b");

    // Esc clears the filter rather than quitting: a table that is still
    // filtered after Escape hides rows nobody asked it to hide. And with
    // nothing left to clear it still does not quit.
    assert_eq!(app.on_key(Key::Esc), Effect::None);
    assert!(!app.quit);
    assert_eq!(app.visible_jobs().len(), 3);
    assert_eq!(app.on_key(Key::Esc), Effect::None);
    assert!(!app.quit);
}

#[test]
fn the_command_line_refuses_a_process_mode_and_the_unsafe_flag() {
    let mut app = app();
    for line in ["tui", "serve --addr :1", "mcp --stdio"] {
        app.on_key(Key::Char(':'));
        for c in line.chars() {
            app.on_key(Key::Char(c));
        }
        let effect = app.on_key(Key::Enter);
        assert_eq!(effect, Effect::None, "{line}");
        assert!(app.status.contains("process mode"), "{}", app.status);
    }
    // `:` is one of the global keys, so it must still be reachable after a
    // refusal rather than leaving the cockpit in a stuck field.
    assert!(app.input.is_none());

    app.on_key(Key::Char(':'));
    for c in "run --on @all --unsafe-any-host -- true".chars() {
        app.on_key(Key::Char(c));
    }
    assert_eq!(app.on_key(Key::Enter), Effect::None);
    assert!(app.status.contains("allowlist"), "{}", app.status);
}

fn parse_command_line(line: &str) -> Result<Effect, String> {
    App::parse_command(
        &line
            .split_whitespace()
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>(),
    )
}

#[test]
fn run_command_line_preserves_cli_argv_fields() {
    let parse = parse_command_line;

    assert_eq!(
        parse("run --on @work -- uptime").unwrap(),
        Effect::Run {
            host_set: "@work".to_owned(),
            command: vec!["uptime".to_owned()],
            cwd: None,
            env: Vec::new(),
        }
    );
    assert_eq!(
        parse("run --on @work --cwd /srv/train --env TOKEN --env DEBUG -- python train.py")
            .unwrap(),
        Effect::Run {
            host_set: "@work".to_owned(),
            command: vec!["python".to_owned(), "train.py".to_owned()],
            cwd: Some("/srv/train".to_owned()),
            env: vec!["TOKEN".to_owned(), "DEBUG".to_owned()],
        }
    );
    assert_eq!(
        parse("run @work --cwd /srv/train -- hostname").unwrap(),
        Effect::Run {
            host_set: "@work".to_owned(),
            command: vec!["hostname".to_owned()],
            cwd: Some("/srv/train".to_owned()),
            env: Vec::new(),
        }
    );
    assert!(
        parse("run @one @two -- true").is_err(),
        "multiple shorthand hosts"
    );
    assert!(
        parse("run --on @one @two -- true").is_err(),
        "explicit host plus positional"
    );
    assert_eq!(
        parse("run --unsupported -- true").unwrap_err(),
        "run option --unsupported is unavailable in the cockpit"
    );
    // `--on` defaults the way the CLI's does.
    assert_eq!(
        parse("run -- df -h").unwrap(),
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["df".to_owned(), "-h".to_owned()],
            cwd: None,
            env: Vec::new(),
        }
    );
}

/// A `:` line and its CLI twin reach the same seam method.
///
/// On the parsed argv rather than on a fleet, which is what makes it a test
/// at all. The point of `:` is that the cockpit supports every use case
/// without a screen per verb — which is only true if the verbs mean the
/// same thing here as they do at a shell prompt.
#[test]
fn the_command_line_reaches_the_same_seam_the_cli_verb_does() {
    let parse = parse_command_line;
    assert_eq!(parse("status").unwrap(), Effect::RefreshFleet);
    assert_eq!(parse("jobs").unwrap(), Effect::RefreshJobs);
    assert_eq!(parse("gpus").unwrap(), Effect::RefreshFleet);
    assert_eq!(parse("sessions").unwrap(), Effect::RefreshSessions);
    assert_eq!(parse("history").unwrap(), Effect::History);
    assert_eq!(parse("config").unwrap(), Effect::Plans);
    assert_eq!(parse("plans").unwrap(), Effect::Plans);
    assert_eq!(parse("ping").unwrap(), Effect::RefreshFleet);
    assert_eq!(
        parse("ping nova").unwrap(),
        Effect::Ping {
            host: "nova".to_owned()
        }
    );
    assert_eq!(
        parse("shell fieldnode").unwrap(),
        Effect::Exec {
            what: ExecTarget::Shell {
                host: "fieldnode".to_owned()
            },
            how: Placement::Suspend,
        }
    );
    assert_eq!(
        parse("resume sweep").unwrap(),
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: None,
        }
    );
    assert_eq!(
        parse("resume sweep --on @work").unwrap(),
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        }
    );
    let run_id = "0123456789abcdef".repeat(4);
    assert_eq!(
        parse(&format!("resume sweep --run-id {run_id} --on @work")).unwrap(),
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            on: Some("@work".to_owned()),
        }
    );
    assert_eq!(
        parse(&format!("resume --run-id {run_id} sweep")).unwrap(),
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some(run_id),
            on: None,
        }
    );

    // A rail is not something `:` gets around: sync and submit plan first,
    // and cancel asks, exactly as the bindings do.
    assert!(matches!(
        parse("sync push-code").unwrap(),
        Effect::Sync { plan: true, .. }
    ));
    assert!(matches!(
        parse("submit sweep.toml").unwrap(),
        Effect::Submit { plan: true, .. }
    ));
    assert!(matches!(
        parse("cancel sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap(),
        Effect::Confirm { .. }
    ));
    assert_eq!(
        parse("job sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap(),
        Effect::JobDetail {
            job: "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0".to_owned()
        }
    );
    assert!(parse("job").unwrap_err().contains("job needs an id"));
    assert!(
        parse("cancel")
            .unwrap_err()
            .contains("cancel needs a job id")
    );

    // Refused by name rather than accepted and ignored.
    assert!(parse("frobnicate").is_err());
    assert!(parse("run --on @work").is_err(), "no command after --");
    assert!(parse("shell").is_err(), "no host");
    assert!(
        parse("resume sweep --on").is_err(),
        "missing narrowing value"
    );
    assert!(parse("resume sweep --run-id").is_err(), "missing run id");
    assert!(
        parse("resume sweep --run-id first --run-id second").is_err(),
        "duplicate run id"
    );
    assert!(parse("jobs --run-id x").is_err(), "unsupported selector");
    assert!(parse("resume sweep --on @work --unknown").is_err());
}

/// An approved confirmation authorises exactly one effect.
///
/// The shortcut this rules out: raising `autoconfirm_max_hosts` to the
/// count that was just approved is one line, and it removes the rail for
/// the rest of the session — the second wide run of the evening would go
/// without asking.
#[test]
fn approving_a_plan_authorises_one_effect_and_not_a_wider_threshold() {
    let mut approved = app();
    let before = approved.autoconfirm_max_hosts;

    // A wide run, as the event loop would gate it.
    approved.overlay = Overlay::Confirm {
        plan: "run true on 5 host(s)".to_owned(),
        then: Box::new(Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        }),
    };
    assert!(matches!(
        approved.on_key(Key::Char('y')),
        Effect::Run { .. }
    ));

    assert!(
        approved.confirmed,
        "the one-shot is set for the effect it approved"
    );
    assert_eq!(
        approved.autoconfirm_max_hosts, before,
        "and the threshold is untouched"
    );

    // Refusing sets nothing.
    let mut refused = app();
    refused.view = View::Jobs;
    refused.on_key(Key::Char('c'));
    refused.on_key(Key::Char('n'));
    assert!(!refused.confirmed);
}

#[test]
fn s_on_a_reachable_host_asks_for_a_shell_on_that_host() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("alpha", true), host("edge", true)]);
    app.host_cursor = 1;

    assert_eq!(
        app.on_key(Key::Char('s')),
        Effect::Exec {
            what: ExecTarget::Shell {
                host: "edge".to_owned()
            },
            how: Placement::Suspend,
        }
    );
}

/// `:shell <host>` opens where `s` would: the configured placement, not a
/// suspend the parser had to guess at.
#[test]
fn the_command_line_shell_opens_where_the_cockpit_is_configured_to() {
    let mut app = app();
    app.placement = Placement::Pane;
    assert_eq!(app.on_key(Key::Char(':')), Effect::None);
    for ch in "shell edge".chars() {
        assert_eq!(app.on_key(Key::Char(ch)), Effect::None);
    }
    assert_eq!(
        app.on_key(Key::Enter),
        Effect::Exec {
            what: ExecTarget::Shell {
                host: "edge".to_owned()
            },
            how: Placement::Pane,
        }
    );
}

/// Approving a cancel does not pre-approve the next wide run.
///
/// `y` used to arm the one-shot for every confirmation, so a confirmed
/// cancel on the Jobs view left it set, and the next run past the
/// autoconfirm limit went without asking. The rail, removed by a keystroke
/// on a different view.
#[test]
fn approving_a_cancel_leaves_the_run_rail_armed() {
    let mut app = app();
    app.view = View::Jobs;
    app.absorb_jobs(vec![job("j1")]);
    assert_eq!(app.on_key(Key::Char('c')), Effect::None, "asks first");
    assert!(matches!(app.overlay, Overlay::Confirm { .. }));
    assert!(matches!(app.on_key(Key::Char('y')), Effect::Cancel { .. }));
    assert!(
        !app.confirmed,
        "a confirmed cancel must not pre-approve a run"
    );

    // A confirmed run does take it, once.
    app.overlay = Overlay::Confirm {
        plan: "run".to_owned(),
        then: Box::new(Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
        }),
    };
    assert!(matches!(app.on_key(Key::Char('y')), Effect::Run { .. }));
    assert!(app.confirmed);
}

#[test]
fn s_on_an_unreachable_host_says_so_instead_of_opening_a_shell() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("nova", false)]);

    assert_eq!(app.on_key(Key::Char('s')), Effect::None);
    assert!(
        app.status.contains("nova") && app.status.contains("unreachable"),
        "status was {:?}",
        app.status
    );
}

#[test]
fn s_outside_the_fleet_view_opens_no_shell() {
    let mut app = app();
    app.view = View::Jobs;
    app.absorb_fleet(vec![host("edge", true)]);
    assert_eq!(app.on_key(Key::Char('s')), Effect::None);
}

#[test]
fn s_with_an_empty_fleet_does_nothing_rather_than_panicking() {
    let mut app = app();
    app.view = View::Fleet;
    assert_eq!(app.on_key(Key::Char('s')), Effect::None);
}

#[test]
fn x_carries_the_host_under_the_cursor_into_the_run_view() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("worker01", true)]);
    app.on_key(Key::Char('x'));
    assert_eq!(app.view, View::Run);
    assert_eq!(app.run_hosts, "worker01");
}

#[test]
fn capital_s_shows_the_sessions_on_that_host_and_nothing_else() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("fieldnode", true)]);
    assert_eq!(app.on_key(Key::Char('S')), Effect::RefreshSessions);
    assert_eq!(app.view, View::Sessions);
    assert_eq!(app.filter, "fieldnode");
}

#[test]
fn g_on_a_gpu_less_fleet_shows_an_empty_table_and_says_why() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("edge", true)]);
    app.on_key(Key::Char('g'));
    assert!(app.visible_hosts().is_empty());
    assert!(app.status.contains("GPU"), "{}", app.status);
    app.on_key(Key::Char('g'));
    assert_eq!(app.visible_hosts().len(), 1);
}

#[test]
fn folding_keeps_the_concrete_host_selection() {
    let mut app = app();
    app.view = View::Fleet;
    app.absorb_fleet(vec![host("queue1", true), host("queue2", true)]);
    app.host_cursor = 1;
    assert!(!app.fleet_unfolded);
    assert_eq!(app.on_key(Key::Char('u')), Effect::None);
    assert!(app.fleet_unfolded);
    assert_eq!(
        app.on_key(Key::Enter),
        Effect::HostDetail {
            host: "queue2".to_owned()
        }
    );
    assert_eq!(app.on_key(Key::Char('u')), Effect::None);
    assert!(!app.fleet_unfolded);
    assert_eq!(
        app.selected_host().map(|host| host.host.as_str()),
        Some("queue2")
    );
}

#[test]
fn attaching_to_an_exited_session_is_refused_with_the_reason() {
    let mut app = app();
    app.view = View::Sessions;
    app.absorb_sessions(vec![SessionRow {
        host: "edge".to_owned(),
        name: "gone".to_owned(),
        backend: "zellij".to_owned(),
        exited: true,
    }]);
    assert_eq!(app.on_key(Key::Char('a')), Effect::None);
    assert!(app.status.contains("exited"), "{}", app.status);
}

#[test]
fn attaching_carries_the_backend_the_session_was_listed_under() {
    let mut app = app();
    app.view = View::Sessions;
    app.absorb_sessions(vec![SessionRow {
        host: "edge".to_owned(),
        name: "run".to_owned(),
        backend: "tmux".to_owned(),
        exited: false,
    }]);
    match app.on_key(Key::Char('a')) {
        Effect::Exec {
            what:
                ExecTarget::Attach {
                    host,
                    session,
                    backend,
                },
            ..
        } => {
            assert_eq!((host.as_str(), session.as_str()), ("edge", "run"));
            assert_eq!(backend, "tmux");
        }
        other => panic!("expected an attach, got {other:?}"),
    }
}

#[test]
fn peeking_carries_the_backend_the_session_was_listed_under() {
    let mut app = app();
    app.view = View::Sessions;
    app.absorb_sessions(vec![SessionRow {
        host: "edge".to_owned(),
        name: "run".to_owned(),
        backend: "tmux".to_owned(),
        exited: false,
    }]);

    let effect = app.on_enter();
    assert_eq!(
        format!("{effect:?}"),
        "Peek { host: \"edge\", session: \"run\", backend: Tmux }"
    );
}

#[test]
fn enter_on_a_sync_profile_plans_before_it_transfers() {
    // A push profile with a typo in `exclude` is how a `.git/` lands on
    // five hosts, and the dry run is the only thing between the two.
    let mut app = app();
    app.view = View::Sync;
    app.profiles = vec![SyncRow {
        name: "push-dotfiles".to_owned(),
        direction: "push".to_owned(),
        host_set: "@dotfile-hosts".to_owned(),
    }];
    assert_eq!(
        app.on_key(Key::Enter),
        Effect::Sync {
            profile: "push-dotfiles".to_owned(),
            on: None,
            plan: true
        }
    );
}

#[test]
fn sync_watch_key_starts_and_stops_a_real_backend_operation() {
    let mut app = app();
    app.view = View::Sync;
    app.profiles = vec![SyncRow {
        name: "push-dotfiles".to_owned(),
        direction: "push".to_owned(),
        host_set: "@dotfile-hosts".to_owned(),
    }];
    assert_eq!(
        app.on_key(Key::Char('w')),
        Effect::WatchStart {
            profile: "push-dotfiles".to_owned(),
            on: None,
            plan: true,
        }
    );

    app.watch_operation = Some("watch-1".to_owned());
    app.watch_lifecycle = Some(WatchLifecycle::Running);
    assert_eq!(app.on_key(Key::Char('w')), Effect::WatchStop);
}

#[test]
fn jobs_watch_key_plans_the_selected_gang_and_keeps_its_target() {
    let mut app = app();
    app.view = View::Jobs;
    let run_id = "5".repeat(64);
    let mut selected = job("gang-rank-0");
    selected.gang = Some("study-42".to_owned());
    selected.run_id = Some(run_id.clone());
    let other = job("other-rank-0");
    app.absorb_jobs(vec![selected, other]);

    let effect = app.on_key(Key::Char('w'));
    assert_eq!(
        effect,
        Effect::WatchGangStart {
            gang_id: "study-42".to_owned(),
            run_id: Some(run_id.clone()),
            on: "@all".to_owned(),
            plan: true,
        }
    );

    // The confirmation owns the exact target. A cursor move while the
    // plan is on screen cannot retarget it to another gang.
    app.show_confirmation(
        format!("watch gang study-42 run {run_id}"),
        effect.clone(),
        Some("watch-plan".to_owned()),
        Some(42),
        Some("watch".to_owned()),
    );
    app.job_cursor = 1;
    let Overlay::Confirm { then, .. } = app.overlay.clone() else {
        panic!("gang watch should remain a confirmation")
    };
    assert_eq!(*then, effect);
}

#[test]
fn jobs_watch_key_stops_only_the_matching_active_gang() {
    let mut app = app();
    app.view = View::Jobs;
    let mut first = job("gang-a");
    first.gang = Some("study-a".to_owned());
    let mut second = job("gang-b");
    second.gang = Some("study-b".to_owned());
    app.absorb_jobs(vec![first, second]);
    app.watch_operation = Some("watch-1".to_owned());
    app.watch_kind = Some(WatchKind::Gang);
    app.watch_gang_id = Some("study-a".to_owned());
    app.watch_run_id = None;
    app.watch_lifecycle = Some(WatchLifecycle::Running);

    assert_eq!(app.on_key(Key::Char('w')), Effect::WatchStop);
    app.job_cursor = 1;
    assert_eq!(app.on_key(Key::Char('w')), Effect::None);
    assert!(app.status.contains("another watch"), "{}", app.status);

    app.watch_lifecycle = Some(WatchLifecycle::Unsupervised);
    assert!(matches!(
        app.on_key(Key::Char('w')),
        Effect::WatchGangStart { .. }
    ));
}

#[test]
fn jobs_watch_key_does_not_stop_a_different_run_of_the_same_gang() {
    let mut app = app();
    app.view = View::Jobs;
    let mut selected = job("gang-rank-0");
    selected.gang = Some("study-a".to_owned());
    selected.run_id = Some("a".repeat(64));
    app.absorb_jobs(vec![selected]);
    app.watch_operation = Some("watch-1".to_owned());
    app.watch_kind = Some(WatchKind::Gang);
    app.watch_gang_id = Some("study-a".to_owned());
    app.watch_run_id = Some("b".repeat(64));
    app.watch_lifecycle = Some(WatchLifecycle::Running);

    assert_eq!(app.on_key(Key::Char('w')), Effect::None);
    assert!(app.status.contains("another watch"), "{}", app.status);
}

#[test]
fn jobs_watch_key_keeps_name_only_selection_for_legacy_rows() {
    let mut app = app();
    app.view = View::Jobs;
    let mut selected = job("legacy-rank-0");
    selected.gang = Some("study-legacy".to_owned());
    app.absorb_jobs(vec![selected]);

    assert_eq!(
        app.on_key(Key::Char('w')),
        Effect::WatchGangStart {
            gang_id: "study-legacy".to_owned(),
            run_id: None,
            on: "@all".to_owned(),
            plan: true,
        }
    );
}

#[test]
fn jobs_watch_key_explains_a_non_gang_job() {
    let mut app = app();
    app.view = View::Jobs;
    app.absorb_jobs(vec![job("ordinary")]);
    assert_eq!(app.on_key(Key::Char('w')), Effect::None);
    assert!(app.status.contains("no gang"), "{}", app.status);
}

#[test]
fn resume_is_offered_only_when_the_job_names_a_manifest() {
    let mut app = app();
    app.view = View::Jobs;
    assert_eq!(app.on_key(Key::Char('R')), Effect::None);
    assert!(app.status.contains("manifest"), "{}", app.status);

    let run_id = "a".repeat(64);
    let mut with = job("sd-d");
    with.manifest = Some("sweep".to_owned());
    with.run_id = Some(run_id.clone());
    app.absorb_jobs(vec![with]);
    assert_eq!(app.on_key(Key::Char('R')), Effect::None);
    let Overlay::Confirm { plan, then } = app.overlay.clone() else {
        panic!("resume should ask first, overlay was {:?}", app.overlay);
    };
    assert!(plan.contains(&run_id), "{plan}");
    assert_eq!(
        *then,
        Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some(run_id),
            on: None,
        }
    );
}

#[test]
fn jobs_resume_key_refuses_legacy_selection_with_same_name_coordinated_run() {
    let mut app = app();
    app.view = View::Jobs;
    let mut legacy = job("legacy-job");
    legacy.manifest = Some("sweep".to_owned());
    let mut coordinated = job("coordinated-job");
    coordinated.manifest = Some("sweep".to_owned());
    coordinated.run_id = Some("b".repeat(64));
    app.absorb_jobs(vec![legacy, coordinated]);

    assert_eq!(
        app.selected_job().map(|row| row.id.as_str()),
        Some("legacy-job")
    );
    assert_eq!(app.on_key(Key::Char('R')), Effect::None);
    assert!(!matches!(app.overlay, Overlay::Confirm { .. }));
    assert!(app.status.contains("coordinated run ID"), "{}", app.status);
    assert!(app.status.contains("explicitly"), "{}", app.status);
}

/// The default submit token changes between cockpits and not within one.
///
/// A content hash alone would be wrong the other way: the same sweep re-run
/// tomorrow would be refused as a duplicate. A retry after a dropped
/// connection *within* one session is the case the design is for.
#[test]
fn a_submit_token_is_stable_within_a_cockpit_and_new_between_them() {
    let mut first = app();
    first.session_nonce = "aaaa".to_owned();
    first.manifests = vec!["/tmp/sweep.toml".to_owned()];
    first.view = View::Jobs;
    first.on_key(Key::Char('n'));
    first.on_key(Key::Char('p'));
    let one = first.submit_token.clone();
    first.on_key(Key::Char('p'));
    assert_eq!(first.submit_token, one, "same cockpit, same token");
    assert!(one.contains("sweep.toml"), "{one}");

    let mut second = app();
    second.session_nonce = "bbbb".to_owned();
    second.manifests = vec!["/tmp/sweep.toml".to_owned()];
    second.view = View::Jobs;
    second.on_key(Key::Char('n'));
    second.on_key(Key::Char('p'));
    assert_ne!(
        second.submit_token, one,
        "a new cockpit is a new submission"
    );
}

#[test]
fn yank_copies_the_natural_identifier_of_the_selected_row() {
    let mut app = app();
    app.view = View::Jobs;
    app.job_cursor = 1;
    assert_eq!(app.on_key(Key::Char('y')), Effect::Yank("sd-b".to_owned()));

    app.view = View::Fleet;
    app.absorb_fleet(vec![host("nova", false)]);
    assert_eq!(app.on_key(Key::Char('y')), Effect::Yank("nova".to_owned()));
}

#[test]
fn config_yank_copies_the_selected_pane_identifier() {
    let mut app = app();
    app.view = View::Config;
    app.config_hosts = vec![ConfigHostRow {
        name: "host-a".to_owned(),
        addr: "127.0.0.1".to_owned(),
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        no_exec: false,
        probe: None,
    }];
    app.config_sets = vec![SetRow {
        name: "@work".to_owned(),
        kind: "group".to_owned(),
        members: vec!["host-a".to_owned()],
    }];
    app.config_plans = vec![PlanRow {
        token: "plan-token".to_owned(),
        action: "run".to_owned(),
        summary: "run uptime".to_owned(),
        expires_in: 60,
    }];
    app.candidates = vec!["new-host".to_owned()];

    for (pane, expected) in [
        (0, "host-a"),
        (1, "@work"),
        (2, "plan-token"),
        (3, "new-host"),
    ] {
        app.config_pane = pane;
        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::Yank(expected.to_owned()),
            "pane {pane}"
        );
    }
}

#[test]
fn history_recall_walks_previous_commands_in_the_command_field_only() {
    let mut app = app();
    app.history = vec![
        HistoryRow {
            at: "t2".to_owned(),
            action: "run".to_owned(),
            on: "@work".to_owned(),
            argv: vec!["uptime".to_owned()],
            plan_only: false,
        },
        HistoryRow {
            at: "t1".to_owned(),
            action: "run".to_owned(),
            on: "@work".to_owned(),
            argv: vec!["df".to_owned(), "-h".to_owned()],
            plan_only: false,
        },
    ];
    app.view = View::Run;
    app.run_field = RunField::Command;
    app.on_key(Key::Char('i'));
    app.on_key(Key::Up);
    assert_eq!(app.input.as_ref().unwrap().buffer, "uptime");
    app.on_key(Key::Up);
    assert_eq!(app.input.as_ref().unwrap().buffer, "df -h");
    // And it stops at the oldest rather than wrapping to the newest.
    app.on_key(Key::Up);
    assert_eq!(app.input.as_ref().unwrap().buffer, "df -h");
}

#[test]
fn enter_on_a_job_opens_its_log_and_resets_the_offset() {
    let mut app = app();
    app.view = View::Jobs;
    app.job_cursor = 1;
    app.log_job = Some("sd-a".to_owned());
    app.log_text = "old output".into();
    app.log_offset = 400;

    assert_eq!(app.on_key(Key::Enter), Effect::FetchLogs);
    assert_eq!(app.view, View::Logs);
    assert_eq!(app.log_job.as_deref(), Some("sd-b"));
    assert!(app.log_text.is_empty());
    assert_eq!(app.log_offset, 0);
}

#[test]
fn reopening_the_same_job_keeps_what_was_already_read() {
    let mut app = app();
    app.view = View::Jobs;
    app.log_job = Some("sd-a".to_owned());
    app.log_text = "already here".into();
    app.log_offset = 12;
    app.on_key(Key::Enter);
    assert_eq!(app.log_text, "already here");
    assert_eq!(app.log_offset, 12);
}

#[test]
fn switching_the_log_stream_starts_the_text_over_rather_than_mixing_them() {
    // Two files, captured separately. There is no ordering between
    // them, so appending one to the other would render a log that never
    // existed.
    let mut app = app();
    app.view = View::Logs;
    app.log_job = Some("sd-a".to_owned());
    app.log_text = "stdout line\n".into();
    app.log_offset = 12;
    assert_eq!(app.on_key(Key::Char('e')), Effect::FetchLogs);
    assert!(app.log_stderr);
    assert!(app.log_text.is_empty());
    assert_eq!(app.log_offset, 0);
}

#[test]
fn a_log_slice_appends_and_advances_the_offset() {
    let mut app = app();
    app.absorb_logs(&LogChunk {
        text: "first\n".to_owned(),
        next_offset: 6,
        generation: 0,
    });
    app.absorb_logs(&LogChunk {
        text: "second\n".to_owned(),
        next_offset: 13,
        generation: 0,
    });
    assert_eq!(app.log_text, "first\nsecond\n");
    assert_eq!(app.log_offset, 13);
}

#[test]
fn a_followed_log_keeps_a_bounded_tail_and_its_cursor_line() {
    const MIB: usize = 1024 * 1024;
    // 1 KiB lines, numbered so a cursor's line can be told apart.
    let lines = |from: usize, count: usize| {
        use std::fmt::Write as _;
        let mut text = String::new();
        for n in from..from + count {
            let _ = writeln!(text, "{n:07}{}", "x".repeat(1016));
        }
        text
    };
    let mut app = app();
    app.follow = false;
    let mut offset = 0;
    let mut absorb = |app: &mut App, text: String| {
        offset += u64::try_from(text.len()).unwrap();
        app.absorb_logs(&LogChunk {
            text,
            next_offset: offset,
            generation: 0,
        });
    };
    let below = LOG_RETAINED_BYTES / 1024 - 1024;
    absorb(&mut app, lines(0, below));
    assert_eq!(app.log_text.line_count(), below, "nothing dropped yet");
    // A line near the end survives the trim; line 0 does not.
    app.log_cursor = below - 100;
    let pointed = app.log_text.line(app.log_cursor).unwrap().to_owned();
    absorb(&mut app, lines(below, 2 * 1024));
    assert!(
        app.log_text.len() <= LOG_RETAINED_BYTES,
        "{}",
        app.log_text.len()
    );
    assert!(
        app.log_text.len() >= LOG_RETAINED_BYTES / 2,
        "{}",
        app.log_text.len()
    );
    assert!(
        app.log_text
            .starts_with("── earlier output is no longer kept here ──\n")
    );
    assert!(app.log_text.ends_with(&lines(below + 2 * 1024 - 1, 1)));
    assert!(app.status.contains("dropped"), "{}", app.status);
    assert_eq!(app.log_text.line(app.log_cursor).unwrap(), pointed);
    // Retention never touches the remote offset.
    assert_eq!(
        app.log_offset,
        u64::try_from((below + 2 * 1024) * 1024).unwrap()
    );

    // A cursor on a dropped line lands on the marker.
    app.log_cursor = 1;
    absorb(&mut app, lines(0, LOG_RETAINED_BYTES / 1024));
    assert_eq!(app.log_cursor, 0);
    assert!(
        app.log_text.len() <= LOG_RETAINED_BYTES + MIB,
        "{}",
        app.log_text.len()
    );
}

#[test]
fn a_cursor_on_one_unterminated_line_follows_it_past_the_marker() {
    let mut app = app();
    app.follow = false;
    app.log_cursor = 0;
    let text = "y".repeat(LOG_RETAINED_BYTES + 1);
    app.absorb_logs(&LogChunk {
        next_offset: u64::try_from(text.len()).unwrap(),
        text,
        generation: 0,
    });
    assert!(
        app.log_text
            .starts_with("── earlier output is no longer kept here ──\n")
    );
    assert_eq!(app.log_text.line_count(), 2);
    assert_eq!(app.log_cursor, 1, "the cursor's line is the kept suffix");
}

#[test]
fn trimming_a_log_buffer_cuts_whole_lines_or_whole_characters() {
    let mut buffer = LogBuffer::from("aa\nbb\ncc\ndd\n");
    assert_eq!(buffer.trim_front(64, "M\n"), None);
    assert_eq!(buffer, "aa\nbb\ncc\ndd\n");
    // Twelve bytes over a limit of eight: keep at least four, at a line.
    assert_eq!(buffer.trim_front(8, "M\n"), Some(3));
    assert_eq!(buffer, "M\ndd\n");
    assert_eq!(buffer.line_count(), 2);
    assert_eq!(buffer.line(1), Some("dd"));
    // One long line with no newline to cut at: cut at a character.
    let mut long = LogBuffer::from("ééééééééééé");
    assert_eq!(long.trim_front(20, "M\n"), Some(0));
    assert_eq!(long, "M\nééééé");
    assert_eq!(long.line_count(), 2);
}

#[test]
fn a_rotated_log_draws_a_divider_rather_than_splicing() {
    // Splicing new bytes onto stale ones renders a log that never existed;
    // a silent reset hides that anything happened.
    let mut app = app();
    app.absorb_logs(&LogChunk {
        text: "old\n".to_owned(),
        next_offset: 4,
        generation: 0,
    });
    app.absorb_logs(&LogChunk {
        text: "new\n".to_owned(),
        next_offset: 4,
        generation: 1,
    });
    assert!(app.log_text.contains("trimmed or the job relaunched"));
    assert!(app.log_text.ends_with("new\n"));
    assert!(app.status.contains("trimmed"), "{}", app.status);
}

fn chunk(text: &str, next_offset: u64, generation: u64) -> LogChunk {
    LogChunk {
        text: text.to_owned(),
        next_offset,
        generation,
    }
}

const RESET_DIVIDER: &str = "the log was trimmed or the job relaunched";

#[test]
fn a_log_whose_offset_goes_back_starts_over_behind_a_divider() {
    let mut app = app();
    app.absorb_logs(&chunk("abc\n", 4, 0));
    app.absorb_logs(&chunk("xy\n", 3, 0));
    assert!(
        app.log_text.contains(RESET_DIVIDER),
        "{}",
        app.log_text.as_str()
    );
    assert!(app.log_text.ends_with("xy\n"));
    assert!(!app.log_text.contains("abc"));
    assert_eq!(app.log_offset, 3);
}

#[test]
fn a_replayed_log_chunk_is_ignored_rather_than_shown_twice() {
    let mut app = app();
    app.absorb_logs(&chunk("a\n", 2, 0));
    app.absorb_logs(&chunk("a\n", 2, 0));
    assert_eq!(app.log_text, "a\n");
    assert_eq!(app.log_offset, 2);
    assert!(app.status.contains("duplicate log chunk"), "{}", app.status);
}

#[test]
fn the_first_log_of_a_later_generation_has_no_divider() {
    let mut app = app();
    app.absorb_logs(&chunk("start\n", 6, 3));
    assert_eq!(app.log_text, "start\n");
}

#[test]
fn an_empty_earlier_generation_still_counts_as_previous_state() {
    let mut app = app();
    app.absorb_logs(&chunk("", 0, 1));
    assert_eq!(app.log_text, "");
    app.absorb_logs(&chunk("next\n", 5, 2));
    assert!(
        app.log_text.contains(RESET_DIVIDER),
        "{}",
        app.log_text.as_str()
    );
}

#[test]
fn an_advanced_offset_without_text_still_counts_as_previous_state() {
    let mut app = app();
    app.absorb_logs(&chunk("", 4, 0));
    assert_eq!(app.log_text, "");
    app.absorb_logs(&chunk("new\n", 4, 1));
    assert!(
        app.log_text.contains(RESET_DIVIDER),
        "{}",
        app.log_text.as_str()
    );
}

#[test]
fn shown_text_alone_counts_as_previous_state() {
    let mut app = app();
    app.absorb_logs(&chunk("a\n", 2, 0));
    // Back to offset zero: the text restarts as the divider alone.
    app.absorb_logs(&chunk("", 0, 0));
    assert_eq!(app.log_offset, 0);
    app.absorb_logs(&chunk("b\n", 2, 1));
    assert!(
        app.log_text.contains(RESET_DIVIDER),
        "{}",
        app.log_text.as_str()
    );
    assert!(app.log_text.ends_with("b\n"));
}

/// An idle redraw of a searched log costs nothing, also after the text
/// started over: the cache must remember the restarted buffer it scanned.
#[test]
fn an_unchanged_search_after_a_restart_scans_nothing() {
    let mut buffer = LogBuffer::from("old error\n");
    buffer.clear();
    buffer.push_str("error one\nfine\nerror two\n");
    assert_eq!(buffer.with_matches("error", <[usize]>::to_vec), [0, 2]);
    let before = buffer.touched();
    assert_eq!(buffer.with_matches("error", <[usize]>::to_vec), [0, 2]);
    assert_eq!(buffer.touched(), before, "an unchanged search rescanned");
}

/// The line index and the cached search agree with recomputing from
/// scratch, however the text arrived.
///
/// The index is built from appended chunks and the search hits are
/// extended from where the last scan stopped, so the cases that matter
/// are chunk boundaries: inside a `\r\n`, inside a multibyte character,
/// and an unterminated last line that a later chunk finishes (and that
/// may stop or start matching when it does).
#[test]
fn the_log_line_index_and_search_cache_match_a_full_rescan() {
    let samples = [
        "",
        "\n",
        "\n\n",
        "a",
        "a\r",
        "a\r\n",
        "\r\n\r\nb",
        "one\ntwo\nthree\n",
        "Match\r\nno\nmaTCH tail",
        "épée ✓ match\n日本語\nmatch🚀",
        "mat\nch\nmatch\r\n\rmatch\r",
    ];
    for text in samples {
        for chunk in 1..=text.len().max(1) {
            let mut buffer = LogBuffer::default();
            let mut piece = String::new();
            for character in text.chars() {
                piece.push(character);
                if piece.len() >= chunk {
                    buffer.push_str(&piece);
                    piece.clear();
                    // Searching between appends is what exercises the
                    // incremental path, including the withdrawn tail hit.
                    let _ = buffer.with_matches("match", <[usize]>::len);
                }
            }
            buffer.push_str(&piece);

            let expected: Vec<&str> = text.lines().collect();
            let indexed: Vec<&str> = (0..buffer.line_count())
                .map(|index| buffer.line(index).unwrap())
                .collect();
            assert_eq!(indexed, expected, "{text:?} in chunks of {chunk}");
            assert_eq!(buffer.line(buffer.line_count()), None);
            assert_eq!(buffer, text);

            let hits: Vec<usize> = expected
                .iter()
                .enumerate()
                .filter(|(_, line)| line.to_lowercase().contains("match"))
                .map(|(index, _)| index)
                .collect();
            assert_eq!(
                buffer.with_matches("MATCH", <[usize]>::to_vec),
                hits,
                "{text:?} in chunks of {chunk}"
            );
        }
    }

    // A clear invalidates cached hits even when the same term returns.
    let mut buffer = LogBuffer::from("match\nmatch\n");
    assert_eq!(buffer.with_matches("match", <[usize]>::to_vec), [0, 1]);
    buffer.clear();
    buffer.push_str("no\nmatch\n");
    assert_eq!(buffer.with_matches("match", <[usize]>::to_vec), [1]);
    assert_eq!(LogBuffer::from("a\nb".to_owned()).line(1), Some("b"));
}

#[test]
fn log_search_navigation_wraps_and_follow_positions_new_chunks() {
    let mut app = app();
    app.view = View::Logs;
    app.log_job = Some("sd-a".to_owned());
    app.log_text = "zero\nmatch one\ntwo\nmatch two\n".into();
    app.log_search = "match".to_owned();

    assert_eq!(app.on_key(Key::Char('n')), Effect::None);
    assert_eq!(app.log_cursor, 1);
    assert!(!app.follow);
    app.on_key(Key::Char('n'));
    assert_eq!(app.log_cursor, 3);
    app.on_key(Key::Char('n'));
    assert_eq!(app.log_cursor, 1, "next wraps to the first hit");
    app.on_key(Key::Char('N'));
    assert_eq!(app.log_cursor, 3, "previous wraps to the last hit");

    app.on_key(Key::Char('f'));
    assert!(app.follow);
    app.absorb_logs(&LogChunk {
        text: "newest\n".to_owned(),
        next_offset: 42,
        generation: 0,
    });
    assert_eq!(app.log_cursor, 4, "follow anchors the newest line");
}

#[test]
fn an_empty_command_is_refused_rather_than_run() {
    let mut app = app();
    app.view = View::Run;
    app.run_command = "   ".to_owned();
    assert_eq!(app.on_key(Key::Enter), Effect::None);
    assert!(app.status.contains("command"), "{}", app.status);
}

#[test]
fn a_run_carries_the_cwd_and_env_fields_when_they_are_filled_in() {
    let mut app = app();
    app.view = View::Run;
    app.run_hosts = "@work".to_owned();
    app.run_command = "cargo test".to_owned();
    app.run_cwd = "/home/me/ws".to_owned();
    app.run_env = "TOKEN CARGO_HOME".to_owned();
    assert_eq!(
        app.on_key(Key::Enter),
        Effect::Run {
            host_set: "@work".to_owned(),
            command: vec!["cargo".to_owned(), "test".to_owned()],
            cwd: Some("/home/me/ws".to_owned()),
            env: vec!["TOKEN".to_owned(), "CARGO_HOME".to_owned()],
        }
    );
}

#[test]
fn host_set_completion_after_unicode_whitespace_does_not_panic() {
    let mut app = app();
    app.view = View::Run;
    app.config_sets = vec![SetRow {
        name: "@work".to_owned(),
        kind: "group".to_owned(),
        members: vec!["edge".to_owned()],
    }];
    app.run_field = RunField::Hosts;
    app.on_key(Key::Char('i'));
    for character in "edge\u{2003}@w".chars() {
        app.on_key(Key::Char(character));
    }
    app.on_key(Key::Tab);
    assert_eq!(
        app.input.as_ref().map(|input| input.buffer.as_str()),
        Some("edge\u{2003}@work")
    );
}

#[test]
fn a_refresh_that_reorders_rows_keeps_the_selected_row() {
    let mut app = App::new(Vec::new());
    // Sorted by load: edge is second while idle, first once busy.
    app.sort_by = 2;
    app.absorb_fleet(vec![host("ares", true), host("edge", true)]);
    app.host_cursor = 1;
    assert_eq!(app.visible_hosts()[app.host_cursor].host, "edge");
    let mut busy = host("edge", true);
    busy.load = Some([9.0, 0.0, 0.0]);
    app.absorb_fleet(vec![host("ares", true), busy]);
    assert_eq!(app.visible_hosts()[app.host_cursor].host, "edge");

    app.absorb_jobs(vec![job("sd-a"), job("sd-b")]);
    app.job_cursor = 1;
    app.absorb_jobs(vec![job("sd-new"), job("sd-a"), job("sd-b")]);
    assert_eq!(app.visible_jobs()[app.job_cursor].id, "sd-b");

    // A row that has gone leaves the cursor in place, inside the list.
    app.absorb_jobs(vec![job("sd-new")]);
    assert_eq!(app.job_cursor, 0);
}

#[test]
fn run_host_set_tab_completes_the_shared_inventory_vocabulary() {
    let mut app = app();
    app.view = View::Run;
    app.config_sets = vec![
        SetRow {
            name: "@work".to_owned(),
            kind: "group".to_owned(),
            members: vec!["edge".to_owned()],
        },
        SetRow {
            name: "%gpu".to_owned(),
            kind: "tag".to_owned(),
            members: vec!["queue1".to_owned()],
        },
    ];
    app.run_field = RunField::Hosts;
    app.on_key(Key::Char('i'));
    app.on_key(Key::Char('@'));
    app.on_key(Key::Tab);
    assert_eq!(
        app.input.as_ref().map(|input| input.buffer.as_str()),
        Some("@work")
    );
    assert_eq!(app.run_field, RunField::Hosts);
    app.on_key(Key::Tab);
    assert_eq!(app.run_field, RunField::Command);
}

#[test]
fn submit_modal_accepts_inline_manifest_text_and_drain() {
    let mut app = app();
    app.view = View::Jobs;
    app.on_key(Key::Char('n'));
    app.on_key(Key::Char('m'));
    app.on_key(Key::Char('d'));
    app.on_key(Key::Char('i'));
    for character in "name = 'inline'".chars() {
        app.on_key(Key::Char(character));
    }
    // Enter is a newline in inline TOML; Esc leaves the field.
    app.on_key(Key::Esc);
    let effect = app.on_key(Key::Char('p'));
    let Effect::Submit {
        manifest,
        token,
        on,
        plan,
    } = effect
    else {
        panic!("inline submit should produce a typed request");
    };
    assert_eq!(manifest, "name = 'inline'");
    assert!(token.starts_with("inline-"), "{token}");
    assert_eq!(on, None);
    assert!(plan);
    assert!(app.submit_drain);
}

#[test]
fn an_expired_confirmation_cannot_execute_its_effect() {
    let mut app = app();
    app.show_confirmation(
        "cancel sd-a".to_owned(),
        Effect::Cancel {
            job: "sd-a".to_owned(),
        },
        Some("plan-1".to_owned()),
        Some(10),
        Some("cancel".to_owned()),
    );
    app.now_ms = Some(10_000);
    assert_eq!(
        app.on_key(Key::Char('y')),
        Effect::RevokePlan {
            token: "plan-1".to_owned()
        }
    );
    assert_eq!(app.overlay, Overlay::None);
    assert!(app.status.contains("expired"), "{}", app.status);
}

#[test]
fn a_shrinking_job_table_does_not_leave_the_cursor_past_the_end() {
    let mut app = app();
    app.job_cursor = 2;
    app.absorb_jobs(vec![job("sd-a")]);
    assert_eq!(app.job_cursor, 0);
    app.absorb_jobs(Vec::new());
    assert_eq!(app.job_cursor, 0);
    assert!(app.selected_job().is_none());
}

#[test]
fn opening_logs_with_no_job_selected_says_so_rather_than_showing_nothing() {
    let mut app = App::new(Vec::new());
    app.on_key(Key::Char('3'));
    assert_eq!(app.view, View::Logs);
    assert!(app.status.contains("no job selected"), "{}", app.status);
}

#[test]
fn a_gate_asks_only_when_the_host_count_warrants_it() {
    let app = app();
    let effect = Effect::RefreshFleet;
    let two = vec!["a".to_owned(), "b".to_owned()];
    assert_eq!(app.gate(&two, "run", effect.clone()), effect);

    let three = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let gated = app.gate(&three, "run true", effect.clone());
    let Effect::Confirm { plan, then } = gated else {
        panic!("three hosts is past the limit");
    };
    assert!(plan.contains("3 host(s)"), "{plan}");
    assert!(plan.contains("a, b, c"), "{plan}");
    assert_eq!(*then, effect);
}

#[test]
fn adding_a_host_needs_a_keystroke_that_names_it() {
    // Propose, never grant. Nothing enters `@all` from a cursor movement.
    let mut app = app();
    app.view = View::Config;
    app.config_pane = 3;
    app.candidates = vec!["newbox".to_owned()];
    assert_eq!(
        app.on_key(Key::Enter),
        Effect::ProposeHost {
            alias: "newbox".to_owned()
        }
    );
}

#[test]
fn a_live_run_folds_partial_answers_as_they_arrive() {
    use spacedeck::contract::{HostResult, Stream, StreamEvent, Summary};
    let mut app = App::new(Vec::new());
    // Interleaved: queue1 says "a", queue2 says "a", queue1 says "b".
    assert!(!app.absorb_stream_event(&StreamEvent::line("queue1", Stream::Stdout, "a")));
    assert!(!app.absorb_stream_event(&StreamEvent::line("queue2", Stream::Stdout, "a")));
    let rows: Vec<&str> = app.run_results.iter().map(|r| r.hosts.as_str()).collect();
    assert_eq!(rows, vec!["queue[1-2]"], "agreeing so far, one row");
    assert!(!app.absorb_stream_event(&StreamEvent::line("queue1", Stream::Stdout, "b")));
    let rows: Vec<(&str, &str)> = app
        .run_results
        .iter()
        .map(|r| (r.hosts.as_str(), r.output.as_str()))
        .collect();
    assert_eq!(rows, vec![("queue1", "a\nb\n"), ("queue2", "a\n")]);
    assert!(
        app.status.contains("2 host(s) still answering"),
        "{}",
        app.status
    );
    // queue2 catches up and both finish: one row again, exit 0.
    assert!(!app.absorb_stream_event(&StreamEvent::line("queue2", Stream::Stdout, "b")));
    let done = HostResult::ok("queue1", 0, String::new(), 5);
    assert!(!app.absorb_stream_event(&StreamEvent::host_done(&done)));
    let done = HostResult::ok("queue2", 0, String::new(), 6);
    assert!(!app.absorb_stream_event(&StreamEvent::host_done(&done)));
    assert!(app.absorb_stream_event(&StreamEvent::summary(Summary {
        total: 2,
        ok: 2,
        ..Summary::default()
    })));
    assert_eq!(app.run_results.len(), 1);
    assert_eq!(app.run_results[0].hosts, "queue[1-2]");
    assert_eq!(app.run_results[0].exit, Some(0));
    assert_eq!(
        app.status,
        "2 host(s): 2 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
    );
}

#[test]
fn a_job_detail_shows_the_lifecycle_journal_tail_after_the_facts() {
    use spacedeck::job::LifecycleEvent;

    let event = |name: &str, schema: &str| LifecycleEvent {
        event: name.to_owned(),
        schema: schema.to_owned(),
    };
    let mut app = App::new(Vec::new());
    let detail = JobDetail {
        id: "sd-01JTESTTESTTESTTESTTESTTJA".to_owned(),
        run_id: Some("c".repeat(64)),
        host: "h1".to_owned(),
        status: "killed".to_owned(),
        events: vec![
            event("supervisor_started", job::LIFECYCLE_EVENT_SCHEMA),
            event("cancel_requested", job::LIFECYCLE_EVENT_SCHEMA),
            event("killed", "spacedeck/lifecycle-v9"),
        ],
        events_skipped: 2,
        ..JobDetail::default()
    };
    app.show_job_detail(&detail);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("a job detail is a detail overlay: {:?}", app.overlay);
    };
    // The facts first, then the journal as a labelled section: the status
    // row is untouched by anything the journal says.
    assert_eq!(body[1], "status      killed");
    assert_eq!(body[4], format!("run ID      {}", "c".repeat(64)));
    let start = body
        .iter()
        .position(|row| row.starts_with("events"))
        .expect("an events section");
    assert_eq!(
        &body[start..],
        [
            "events      3 recorded, 2 unreadable",
            "  supervisor_started",
            "  cancel_requested",
            "  killed (spacedeck/lifecycle-v9)",
        ]
    );

    // A long journal shows its tail, and says so.
    let detail = JobDetail {
        events: (0..LIFECYCLE_ROWS + 3)
            .map(|n| event(&format!("e{n}"), job::LIFECYCLE_EVENT_SCHEMA))
            .collect(),
        ..detail
    };
    app.show_job_detail(&detail);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("a job detail is a detail overlay: {:?}", app.overlay);
    };
    let start = body
        .iter()
        .position(|row| row.starts_with("events"))
        .unwrap();
    assert_eq!(
        body[start],
        format!(
            "events      {} recorded, 2 unreadable, last {LIFECYCLE_ROWS} shown",
            LIFECYCLE_ROWS + 3
        )
    );
    assert_eq!(body[start + 1], "  e3");
    assert_eq!(body.len() - start - 1, LIFECYCLE_ROWS);

    // And a job from before the journal existed looks as it always did.
    app.show_job_detail(&JobDetail::default());
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("a job detail is a detail overlay: {:?}", app.overlay);
    };
    assert!(
        !body.iter().any(|row| row.starts_with("events")),
        "{body:?}"
    );
}

#[test]
fn a_job_detail_keeps_diagnostics_additive_and_scrollable() {
    let context = TelemetryContext::unavailable("native", "ring unavailable");
    let mut app = App::new(Vec::new());
    let detail = JobDetail {
        id: "sd-01JDIAGNOSTICDETAIL000000000".to_owned(),
        host: "h1".to_owned(),
        status: "exited:17".to_owned(),
        telemetry_context: Some(context),
        stderr_tail: Some("first\nsecond\n".to_owned()),
        stderr_tail_truncated: true,
        ..JobDetail::default()
    };
    app.show_job_detail(&detail);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!(
            "diagnostic job detail is a detail overlay: {:?}",
            app.overlay
        );
    };
    assert_eq!(body[1], "status      exited:17");
    assert!(body.iter().any(|line| line.contains("ring unavailable")));
    assert!(body.iter().any(|line| line == "stderr tail"));
    assert!(body.iter().any(|line| line == "  first"));
    assert!(body.iter().any(|line| line == "stderr tail truncated"));
    assert_eq!(detail.status, "exited:17");
}

#[test]
fn a_job_detail_distinguishes_unavailable_and_empty_stderr_tail() {
    let mut app = App::new(Vec::new());
    let unavailable = JobDetail {
        id: "sd-01JDIAGNOSTICEMPTY0000000000".to_owned(),
        host: "h1".to_owned(),
        status: "exited:0".to_owned(),
        ..JobDetail::default()
    };
    app.show_job_detail(&unavailable);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!(
            "unavailable stderr detail is a detail overlay: {:?}",
            app.overlay
        );
    };
    assert!(!body.iter().any(|line| line == "stderr tail"));

    let mut empty = unavailable;
    empty.stderr_tail = Some(String::new());
    app.show_job_detail(&empty);
    let Overlay::Detail { body, .. } = &app.overlay else {
        panic!("empty stderr detail is a detail overlay: {:?}", app.overlay);
    };
    assert!(body.iter().any(|line| line == "stderr tail"));
    assert!(body.iter().any(|line| line == "  (empty)"));
}

/// Draining a live run in batches folds results once per drain pass and
/// preserves observable state identically to absorbing each event individually.
#[test]
fn batched_live_drain_matches_sequential_event_absorption() {
    use spacedeck::contract::{HostStatus, Stream, StreamEvent, Summary};
    let events = vec![
        StreamEvent::line("queue1", Stream::Stdout, "alpha"),
        StreamEvent::line("queue2", Stream::Stdout, "alpha"),
        StreamEvent::line("queue1", Stream::Stdout, "beta"),
        StreamEvent::line("queue2", Stream::Stderr, "warning"),
        StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "queue1".to_owned(),
            exit: Some(0),
            status: HostStatus::Ok,
            duration_ms: 12,
            error: None,
            retryable: None,
        },
        StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "queue3".to_owned(),
            exit: None,
            status: HostStatus::Unreachable,
            duration_ms: 5,
            error: Some("connection refused".to_owned()),
            retryable: None,
        },
        StreamEvent::summary(Summary {
            total: 3,
            ok: 1,
            unreachable: 1,
            ..Summary::default()
        }),
    ];

    let mut seq_app = App::new(Vec::new());
    for ev in &events {
        seq_app.absorb_stream_event(ev);
    }

    let mut batch_app = App::new(Vec::new());
    let (tx, rx) = mpsc::channel();
    batch_app.begin_live_run(rx);
    for ev in events {
        tx.send(ev).unwrap();
    }
    batch_app.drain_live();

    assert_eq!(batch_app.run_results, seq_app.run_results);
    assert_eq!(batch_app.live_partial, seq_app.live_partial);
    assert_eq!(batch_app.live_done, seq_app.live_done);
    assert_eq!(batch_app.run_outcomes, seq_app.run_outcomes);
    assert_eq!(batch_app.status, seq_app.status);
    assert_eq!(batch_app.failure, seq_app.failure);
    assert_eq!(batch_app.alarm, seq_app.alarm);
    assert_eq!(batch_app.result_cursor, seq_app.result_cursor);
}

/// Draining an in-flight batch before a closing summary refolds partial
/// answers once and updates the running status identically to sequential absorption.
#[test]
fn in_flight_live_drain_matches_sequential_event_absorption() {
    use spacedeck::contract::{Stream, StreamEvent};
    let events = vec![
        StreamEvent::line("queue1", Stream::Stdout, "alpha"),
        StreamEvent::line("queue2", Stream::Stdout, "alpha"),
        StreamEvent::line("queue1", Stream::Stdout, "beta"),
    ];

    let mut seq_app = App::new(Vec::new());
    for ev in &events {
        seq_app.absorb_stream_event(ev);
    }

    let mut batch_app = App::new(Vec::new());
    let (tx, rx) = mpsc::channel();
    batch_app.begin_live_run(rx);
    for ev in events {
        tx.send(ev).unwrap();
    }
    batch_app.drain_live();

    assert_eq!(batch_app.run_results, seq_app.run_results);
    assert_eq!(batch_app.live_partial, seq_app.live_partial);
    assert_eq!(batch_app.status, seq_app.status);
}

#[test]
fn live_stream_summary_and_disconnect_have_distinct_completion_outcomes() {
    use spacedeck::contract::{StreamEvent, Summary};

    let mut completed = App::new(Vec::new());
    let (sender, receiver) = mpsc::channel();
    completed.begin_live_run(receiver);
    sender
        .send(StreamEvent::summary(Summary::default()))
        .unwrap();
    drop(sender);
    completed.drain_live();
    assert!(completed.live.is_none());
    assert!(
        completed.failure.is_none(),
        "a summary is successful completion"
    );

    let mut disconnected = App::new(Vec::new());
    let (sender, receiver) = mpsc::channel();
    disconnected.begin_live_run(receiver);
    drop(sender);
    disconnected.drain_live();
    assert!(disconnected.live.is_none());
    assert!(
        disconnected.failure.is_some(),
        "a closed stream without summary is unknown"
    );
    assert!(
        disconnected
            .status
            .contains("disconnected before its summary")
    );
}

#[test]
fn poisoned_log_search_cache_is_bypassed_after_joined_panic() {
    let buffer = LogBuffer::from("first\nNeedle\nlast");
    let search = &buffer.search;
    let joined = thread::scope(|scope| {
        scope
            .spawn(|| {
                let _guard = search.lock().unwrap();
                panic!("poison the search cache");
            })
            .join()
    });
    assert!(joined.is_err(), "worker panic was joined");

    let hits = buffer.with_matches("needle", <[usize]>::to_vec);
    assert_eq!(hits, [1]);
}

#[test]
fn poisoned_diff_cache_is_bypassed_after_joined_panic() {
    let app = App::new(Vec::new());
    let from = RunRow {
        hosts: "before".to_owned(),
        exit: Some(0),
        output: "old\n".to_owned(),
    };
    let to = RunRow {
        hosts: "after".to_owned(),
        exit: Some(0),
        output: "new\n".to_owned(),
    };
    let cache = &app.diff_cache;
    let joined = thread::scope(|scope| {
        scope
            .spawn(|| {
                let _guard = cache.lock().unwrap();
                panic!("poison the diff cache");
            })
            .join()
    });
    assert!(joined.is_err(), "worker panic was joined");

    let actual = app.with_diff(&from, &to, |text, hunks| (text.to_owned(), hunks));
    let expected = diff::unified(&from.output, &to.output, &from.hosts, &to.hosts);
    assert_eq!(actual, (expected.text, expected.hunks));
}

/// `k` and `Up` scroll a confirmation back rather than declining it: a
/// reviewer reading a long plan must be able to go back up without losing the
/// approval on screen.
#[test]
fn scrolling_a_confirmation_back_up_keeps_it_pending() {
    let mut app = app();
    app.show_confirmation(
        "run with a long public preview".to_owned(),
        Effect::RefreshFleet,
        Some("plan-1".to_owned()),
        Some(9_999),
        Some("run".to_owned()),
    );
    for key in [Key::Char('j'), Key::Down, Key::Down] {
        assert_eq!(app.on_key(key), Effect::None);
    }
    assert_eq!(app.confirmation_scroll, 3);
    assert_eq!(app.on_key(Key::Char('k')), Effect::None);
    assert_eq!(app.on_key(Key::Up), Effect::None);
    assert_eq!(app.confirmation_scroll, 1);
    assert!(matches!(app.overlay, Overlay::Confirm { .. }));
    assert_eq!(app.on_key(Key::Char('y')), Effect::RefreshFleet);
}

/// The help overlay scrolls up by a line and by a page without closing.
#[test]
fn scrolling_help_back_up_keeps_it_open() {
    let mut app = App::new(Vec::new());
    app.on_key(Key::Char('?'));
    assert_eq!(app.overlay, Overlay::Help);
    for key in [Key::Char('d'), Key::Char('d'), Key::Down] {
        app.on_key(key);
    }
    assert_eq!(app.help_scroll, 17);
    app.on_key(Key::Char('k'));
    app.on_key(Key::Up);
    assert_eq!(app.help_scroll, 15);
    assert_eq!(app.overlay, Overlay::Help);
    app.on_key(Key::Char('u'));
    assert_eq!(app.help_scroll, 7);
    assert_eq!(app.overlay, Overlay::Help);
    app.on_key(Key::Esc);
    assert_eq!(app.overlay, Overlay::None);
    assert_eq!(app.help_scroll, 0);
}

/// An assignment needs a name and an `=`: a bare word is not one.
#[test]
fn browser_environment_parser_rejects_a_word_without_an_assignment() {
    for invalid in ["TOKEN", "A=1 BARE", "=value", "BARE A=1"] {
        assert_eq!(
            super::parse_browser_environment(invalid),
            Err(BROWSER_ENV_INVALID),
            "{invalid:?}"
        );
    }
}

/// A host that failed without an exit status keeps its failure as the row's
/// outcome; a host that failed with an exit status is shown by that exit and
/// drops the outcome an earlier event left for it.
#[test]
fn only_a_failure_without_an_exit_is_kept_as_a_host_outcome() {
    use spacedeck::contract::{HostStatus, StreamEvent};
    let done = |host: &str, status, exit| StreamEvent::HostDone {
        schema: "spacedeck/v1".to_owned(),
        host: host.to_owned(),
        exit,
        status,
        duration_ms: 1,
        error: Some("lost".to_owned()),
        retryable: None,
    };
    let outcome_of = |app: &App, host: &str| {
        let row = app
            .run_results
            .iter()
            .find(|row| row.hosts == host)
            .unwrap_or_else(|| panic!("no row for {host}: {:?}", app.run_results));
        app.row_outcome(row).map(|outcome| outcome.status)
    };

    let mut app = App::new(Vec::new());
    app.absorb_stream_event(&done("lost", HostStatus::Failed, None));
    app.absorb_stream_event(&done("exited", HostStatus::Failed, Some(3)));
    app.absorb_stream_event(&done("fine", HostStatus::Ok, Some(0)));
    assert_eq!(outcome_of(&app, "lost"), Some(HostStatus::Failed));
    assert_eq!(outcome_of(&app, "exited"), None);
    assert_eq!(outcome_of(&app, "fine"), None);

    // A later exit for the same host replaces the outcome kept before it.
    app.absorb_stream_event(&done("lost", HostStatus::Failed, Some(1)));
    assert_eq!(outcome_of(&app, "lost"), None);
}
