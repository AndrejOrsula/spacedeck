use std::collections::BTreeMap;

use super::{
    JOB_META_V2_SCHEMA, JobError, JobId, JobMeta, JobObservation, JobStatus,
    LIFECYCLE_EVENT_CAP_LINES, LIFECYCLE_EVENT_SCHEMA, LifecycleEvent, LifecycleJournal, LogSlice,
    PollReport, StartKey, StateRoot, parse_lifecycle_line, short_span,
};

#[test]
fn an_offset_at_the_top_of_the_range_does_not_wrap_the_next_one() {
    use base64::Engine as _;

    // The offset is a caller-supplied number on every face — a query
    // string on HTTP, a tool argument on MCP, a flag on the CLI. In a
    // release build `offset + whole` wraps, and a wrapped `next_offset`
    // sends the follower back to byte zero to replay the whole log.
    let data = base64::engine::general_purpose::STANDARD.encode("abc");
    let stdout = format!("generation=1\nsize=3\ndata={data}\n");
    let slice = LogSlice::parse(&stdout, u64::MAX).unwrap();
    assert!(
        slice.next_offset >= u64::MAX - 3,
        "the offset wrapped: {}",
        slice.next_offset
    );

    // And the ordinary case still advances by exactly what arrived, and
    // never past what the host said the file holds.
    let slice = LogSlice::parse(&stdout, 0).unwrap();
    assert_eq!(slice.next_offset, 3);
}

#[test]
fn a_log_slice_requires_each_versioned_wire_field() {
    use base64::Engine as _;

    let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
    for (label, stdout) in [
        ("generation", format!("size=3\ndata={encoded}\n")),
        ("size", format!("generation=1\ndata={encoded}\n")),
        ("data", "generation=1\nsize=3\n".to_owned()),
    ] {
        let error = LogSlice::parse(&stdout, 0).unwrap_err();
        assert!(
            error.to_string().contains(&format!("missing {label}")),
            "{error}"
        );
    }
}

#[test]
fn a_log_slice_rejects_invalid_or_duplicate_wire_fields() {
    use base64::Engine as _;

    let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
    for stdout in [
        format!("generation=bad\nsize=3\ndata={encoded}\n"),
        format!("generation=1\nsize=bad\ndata={encoded}\n"),
        format!("generation=1\ngeneration=2\nsize=3\ndata={encoded}\n"),
        format!("generation=1\nsize=3\nsize=3\ndata={encoded}\n"),
        format!("generation=1\nsize=3\ndata={encoded}\ndata={encoded}\n"),
        format!("generation=1\nsize=3\nextra=yes\ndata={encoded}\n"),
    ] {
        assert!(
            LogSlice::parse(&stdout, 0).is_err(),
            "accepted malformed log slice: {stdout:?}"
        );
    }
}

#[test]
fn a_log_slice_rejects_bytes_past_the_reported_size() {
    use base64::Engine as _;

    let encoded = base64::engine::general_purpose::STANDARD.encode("abc");
    let error = LogSlice::parse(&format!("generation=1\nsize=2\ndata={encoded}\n"), 0).unwrap_err();
    assert!(error.to_string().contains("past the reported log size"));
}

#[test]
fn an_id_carries_the_moment_it_was_minted() {
    // Measured against a real job's own record: `spacedeck job` read
    // `began 2026-09-02T15:49:44Z` from the target for this id, and the
    // id alone says the same thing without asking anybody.
    let id = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap();
    let ms = id.submitted_at_ms().unwrap();
    assert_eq!(ms, 1_788_364_184_338);

    // And the ordering the type claims is the ordering of those moments,
    // which is the whole reason job ids are ULIDs rather than random.
    let later = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ1").unwrap();
    assert!(later > id);
}

#[test]
fn an_id_that_cannot_be_decoded_says_so_rather_than_guessing() {
    // `parse` admits the four letters Crockford excludes, because refusing
    // a minted id would be the worse failure. So this case is reachable,
    // and the answer is "unknown" rather than a plausible wrong number.
    let id = JobId::parse("sd-01IIIIIIIIIIIIIIIIIIIIIIII").unwrap();
    assert_eq!(id.submitted_at_ms(), None);
    assert_eq!(id.age_seconds(1_788_450_584_000), None);
}

#[test]
fn an_age_is_measured_from_a_moment_the_caller_supplies() {
    let id = JobId::parse("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0").unwrap();
    let minted = id.submitted_at_ms().unwrap();
    assert_eq!(id.age_seconds(minted), Some(0));
    assert_eq!(id.age_seconds(minted + 90_000), Some(90));

    // Clocks on a fleet disagree. An id minted by a host running a second
    // ahead of this one must render as new, not as a job from the future.
    assert_eq!(id.age_seconds(minted - 5_000), Some(0));
}

#[test]
fn a_span_steps_up_its_unit_rather_than_growing_digits() {
    assert_eq!(short_span(0), "0s");
    assert_eq!(short_span(59), "59s");
    assert_eq!(short_span(60), "1m");
    assert_eq!(short_span(3599), "59m");
    assert_eq!(short_span(3600), "1h");
    assert_eq!(short_span(86_399), "23h");
    assert_eq!(short_span(86_400), "1d");
    assert_eq!(short_span(86_400 * 400), "400d");
}

#[test]
fn a_job_id_round_trips() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    assert_eq!(id.as_str(), "sd-01JTESTTESTTESTTESTTESTTES");
    assert_eq!(id.to_string(), "sd-01JTESTTESTTESTTESTTESTTES");
    assert_eq!(id.as_str().parse::<JobId>(), JobId::parse(id.as_str()));
}

#[test]
fn job_ids_are_within_the_ulid_value_range() {
    assert!(JobId::parse("sd-80000000000000000000000000").is_err());
    assert!(JobId::parse("sd-Z0000000000000000000000000").is_err());
    assert!(JobId::parse("sd-7ZZZZZZZZZZZZZZZZZZZZZZZZZ").is_ok());
}

#[test]
fn a_traversal_attempt_is_not_a_job_id() {
    // This is the reason `parse` exists: the id becomes a path component on
    // every target, and ids arrive from agents and HTTP requests.
    for text in [
        "../../etc/passwd",
        "sd-../../etc",
        "sd-",
        "sd-01jtesttesttesttesttesttе",
        "01JTESTTESTTESTTESTTESTTE",
        "sd-01JTEST",
        "sd-01JTESTTESTTESTTESTTESTTES/../x",
    ] {
        assert!(JobId::parse(text).is_err(), "accepted {text:?}");
        assert_eq!(text.parse::<JobId>(), JobId::parse(text));
    }
}

#[cfg(feature = "system")]
#[test]
fn a_minted_id_parses() {
    let id = JobId::mint();
    assert_eq!(JobId::parse(id.as_str()).unwrap(), id);
}

#[test]
fn statuses_round_trip_through_their_file_form() {
    for status in [
        JobStatus::Launching,
        JobStatus::Running,
        JobStatus::Exited(0),
        JobStatus::Exited(42),
        JobStatus::Exited(-1),
        JobStatus::Killing,
        JobStatus::Killed,
        JobStatus::Unkillable,
        JobStatus::Lost,
    ] {
        let text = status.to_string();
        assert_eq!(JobStatus::parse(&text).unwrap(), status, "{text}");
        assert_eq!(text.parse::<JobStatus>(), JobStatus::parse(&text), "{text}");
    }
}

#[test]
fn an_unkillable_job_still_holds_its_slot() {
    // The process is in D state on a wedged GPU context. Handing the card
    // to the next job would double-book a card that is visibly busy.
    assert!(JobStatus::Unkillable.holds_slots());
    assert!(JobStatus::Unkillable.is_terminal());
    assert!(!JobStatus::Lost.holds_slots());
}

#[test]
fn the_state_root_is_scoped_by_machine_id() {
    let a = StateRoot::new("/home/user", "1111");
    let b = StateRoot::new("/home/user", "2222");
    assert_ne!(a.slot_dir(0), b.slot_dir(0));
    assert_eq!(
        a.path(),
        "/home/user/.local/state/spacedeck/1111",
        "the layout is a contract other tools read"
    );
}

#[test]
fn a_hostile_machine_id_cannot_escape_the_state_root() {
    // The property that matters is that the machine id stays *one* path
    // component: `..` as a substring is harmless, `/` is not.
    let root = StateRoot::new("/home/user", "../../../tmp/evil");
    let component = root
        .path()
        .strip_prefix("/home/user/.local/state/spacedeck/")
        .expect("the root keeps its prefix");
    assert!(!component.contains('/'), "{component}");
    assert!(
        StateRoot::new("/home/a", "..")
            .path()
            .starts_with("/home/a/.local/state/spacedeck/unknown-"),
        "{}",
        StateRoot::new("/home/a", "..").path()
    );
}

/// Sanitising is lossy, so two ids it would merge keep separate roots;
/// an id it leaves alone keeps exactly the path it always had.
#[test]
fn machine_ids_that_sanitise_alike_keep_separate_roots() {
    let slash = StateRoot::new("/home/a", "node/a");
    let query = StateRoot::new("/home/a", "node?a");
    let plain = StateRoot::new("/home/a", "node_a");
    assert_ne!(slash.path(), query.path());
    assert_ne!(slash.path(), plain.path());
    assert_eq!(plain.path(), "/home/a/.local/state/spacedeck/node_a");
    assert!(
        slash
            .path()
            .starts_with("/home/a/.local/state/spacedeck/node_a-"),
        "{}",
        slash.path()
    );
    assert_eq!(slash.path(), StateRoot::new("/home/a", "node/a").path());
}

#[test]
fn a_trailing_slash_on_home_does_not_double_up() {
    assert_eq!(
        StateRoot::new("/home/user/", "m").path(),
        "/home/user/.local/state/spacedeck/m"
    );
}

#[test]
fn a_poll_report_parses() {
    let out = "boot_id\tabc-123\n\
               job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\t4711\tyes,yes\tabc-123 9988\n\
               job\tsd-01JTESTTESTTESTTESTTESTTEF\texited:3\t4712\tno,no\tabc-123 9989\n";
    let report = PollReport::parse(out).unwrap();
    assert_eq!(report.boot_id, "abc-123");
    assert_eq!(report.jobs.len(), 2);
    assert_eq!(report.jobs[0].pgid, Some(4711));
    assert!(report.jobs[0].group_alive);
    assert_eq!(report.jobs[1].status, JobStatus::Exited(3));
    assert_eq!(report.jobs[0].start_key.as_ref().unwrap().start_time, 9988);
}

#[test]
fn a_running_job_whose_host_rebooted_reconciles_to_lost() {
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Running,
        pgid: Some(4711),
        group_alive: true,
        supervisor_alive: true,
        start_key: Some(StartKey {
            boot_id: "old-boot".to_owned(),
            start_time: 1,
        }),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    };
    // Alive *and* supervised, yet still lost: whatever holds pgid 4711
    // after a reboot, it is not this job. Signalling it would kill a
    // stranger's process group.
    assert_eq!(observation.reconcile("new-boot"), JobStatus::Lost);
}

#[test]
fn a_job_that_has_not_recorded_a_pgid_yet_is_launching_and_not_lost() {
    // The launch window: the job directory exists, the payload has not yet
    // written its pgid, and nothing is alive to find. Calling that `lost`
    // made every fresh submit report as vanished to a fast reader — found
    // by the chaos suite under parallel load, where the window widens.
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Launching,
        pgid: None,
        group_alive: false,
        supervisor_alive: false,
        start_key: None,
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    };
    assert_eq!(observation.reconcile("boot"), JobStatus::Launching);
}

#[test]
fn a_dead_group_with_a_live_supervisor_is_left_alone_for_one_tick() {
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Running,
        pgid: Some(4711),
        group_alive: false,
        supervisor_alive: true,
        start_key: Some(StartKey {
            boot_id: "boot".to_owned(),
            start_time: 1,
        }),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    };
    // The supervisor is between `wait` returning and the status write.
    // Calling this lost would replace a real exit code with a guess.
    assert_eq!(observation.reconcile("boot"), JobStatus::Running);
}

#[test]
fn a_dead_group_with_no_supervisor_is_lost() {
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Running,
        pgid: Some(4711),
        group_alive: false,
        supervisor_alive: false,
        start_key: Some(StartKey {
            boot_id: "boot".to_owned(),
            start_time: 1,
        }),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    };
    assert_eq!(observation.reconcile("boot"), JobStatus::Lost);
}

#[test]
fn a_terminal_status_is_never_second_guessed() {
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Exited(7),
        pgid: Some(4711),
        group_alive: false,
        supervisor_alive: false,
        start_key: Some(StartKey {
            boot_id: "old".to_owned(),
            start_time: 1,
        }),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    };
    // Even across a reboot: the job finished and said what it returned.
    assert_eq!(observation.reconcile("new"), JobStatus::Exited(7));
}

#[test]
fn a_poll_line_from_an_older_script_still_parses() {
    let out = "job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\t4711\tyes\t\n";
    let report = PollReport::parse(out).unwrap();
    assert!(report.jobs[0].group_alive);
    assert!(!report.jobs[0].supervisor_alive);
    assert!(report.jobs[0].start_key.is_none());
    assert!(report.jobs[0].liveness_error.is_none());
}

#[test]
fn a_truncated_poll_line_is_an_error_rather_than_a_guess() {
    let out = "job\tsd-01JTESTTESTTESTTESTTESTTES\trunning\n";
    assert!(matches!(
        PollReport::parse(out),
        Err(JobError::MalformedPoll { .. })
    ));
}

#[test]
fn an_unknown_liveness_keeps_raw_status_after_boot_validation() {
    let observation = JobObservation {
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        status: JobStatus::Running,
        pgid: None,
        group_alive: true,
        supervisor_alive: true,
        start_key: Some(StartKey {
            boot_id: "boot".to_owned(),
            start_time: 1,
        }),
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: Some("missing_process_group_id".to_owned()),
    };
    assert_eq!(observation.reconcile("boot"), JobStatus::Running);
    assert_eq!(observation.reconcile("unknown"), JobStatus::Running);
    assert_eq!(observation.reconcile("other-boot"), JobStatus::Lost);

    let terminal = JobObservation {
        status: JobStatus::Exited(0),
        liveness_error: Some("missing_process_group_id".to_owned()),
        ..observation
    };
    assert_eq!(terminal.reconcile("other-boot"), JobStatus::Exited(0));
}

#[test]
fn complete_poll_requires_counted_current_rows() {
    let id = "sd-01JTESTTESTTESTTESTTESTTES";
    let out = format!(
        "boot_id\tboot\n\
         job\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\t\
         liveness=unknown:process_group_liveness_unknown\n\
         poll_complete\t1\n"
    );
    let report = PollReport::parse_complete(&out).unwrap();
    assert_eq!(report.jobs.len(), 1);
    assert_eq!(
        report.jobs[0].liveness_error.as_deref(),
        Some("process_group_liveness_unknown")
    );
    assert_eq!(report.jobs[0].reconcile("boot"), JobStatus::Running);

    for malformed in [
        out.replace("poll_complete\t1", "poll_complete\t2"),
        out.replace("poll_complete\t1\n", ""),
        format!("{out}tail\n"),
        out.trim_end_matches('\n').to_owned(),
        out.replace("boot_id\tboot", "boot_id\t boot"),
        out.replace("boot_id\tboot\n", "boot_id\tboot\nboot_id\tother\n"),
        format!(
            "boot_id\tboot\npoll_complete\t1\n\
             job\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\t\
             liveness=ok\n"
        ),
        out.replace("poll_complete\t1", "poll_complete\t1x"),
        out.replace(
            "poll_complete\t1",
            "poll_complete\t999999999999999999999999999999",
        ),
        out.replace("\njob\t", "\n\njob\t"),
        out.replace(
            "liveness=unknown:process_group_liveness_unknown",
            "liveness=unknown:made_up",
        ),
        out.replace("yes,yes", "yes,no"),
    ] {
        assert!(
            matches!(
                PollReport::parse_complete(&malformed),
                Err(JobError::MalformedPoll { .. })
            ),
            "accepted malformed poll: {malformed:?}"
        );
    }
}

#[test]
fn complete_poll_carries_valid_run_ids_and_diagnoses_bad_v2_identity() {
    let id = "sd-01JTESTTESTTESTTESTTESTTES";
    let run = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let parse = |identity: &str| {
        PollReport::parse_complete(&format!(
            "boot_id\tboot\njob\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\tliveness=ok\t{identity}\npoll_complete\t1\n"
        ))
        .unwrap()
        .jobs
        .remove(0)
    };

    let legacy = parse("legacy");
    assert!(legacy.run_id.is_none());
    assert!(legacy.run_id_error.is_none());

    let coordinated = parse(&format!("v2:{run}"));
    assert_eq!(
        coordinated.run_id.as_ref().map(crate::run::RunId::as_str),
        Some(run)
    );
    assert!(coordinated.run_id_error.is_none());

    for identity in ["v2:", "v2:invalid", "invalid", "unexpected"] {
        let invalid = parse(identity);
        assert!(invalid.run_id.is_none(), "{identity}");
        assert!(invalid.run_id_error.is_some(), "{identity}");
    }

    // A ten-field response from an older poll script remains readable but
    // cannot silently identify a coordinated run as legacy.
    let old = PollReport::parse_complete(&format!(
        "boot_id\tboot\njob\t{id}\trunning\t123\tyes,yes\tboot 1\t\t\tno\tlabel\tliveness=ok\npoll_complete\t1\n"
    ))
    .unwrap();
    assert!(old.jobs[0].run_id.is_none());
    assert_eq!(
        old.jobs[0].run_id_error.as_deref(),
        Some("poll omitted run identity")
    );
}

#[test]
fn meta_json_round_trips() {
    let meta = JobMeta {
        schema: crate::contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        manifest_id: Some("ppo-sweep".to_owned()),
        gang_id: None,
        rank: None,
        tag: Some("ppo-s0".to_owned()),
        host: "queue1".to_owned(),
        owner: "alice".to_owned(),
        submitted_at: "2026-08-19T10:00:00Z".to_owned(),
        slots: vec!["/home/a/.local/state/spacedeck/m/slots/0".to_owned()],
        log_cap_bytes: 268_435_456,
        axes: BTreeMap::from([("seed".to_owned(), "0".to_owned())]),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    let text = serde_json::to_string(&meta).unwrap();
    assert_eq!(serde_json::from_str::<JobMeta>(&text).unwrap(), meta);
    assert!(
        !text.contains("gang_id"),
        "absent fields stay out of the file"
    );
    assert!(
        !text.contains("workflow"),
        "ordinary job metadata stays free of workflow attribution"
    );
    assert!(!text.contains("run_id"), "legacy metadata shape stays v1");
    assert!(meta.is_supported_version());
}

#[test]
fn coordinated_meta_uses_v2_and_requires_a_run_id() {
    let run_id = crate::run::RunId::parse(
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let meta = JobMeta {
        schema: crate::contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        manifest_id: Some("ppo-sweep".to_owned()),
        gang_id: None,
        rank: None,
        tag: None,
        host: "queue1".to_owned(),
        owner: "alice".to_owned(),
        submitted_at: "2026-08-19T10:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 268_435_456,
        axes: BTreeMap::new(),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    }
    .with_run_id(run_id.clone());

    assert_eq!(meta.schema, JOB_META_V2_SCHEMA);
    assert_eq!(meta.run_id.as_ref(), Some(&run_id));
    assert!(meta.is_supported_version());
    let text = serde_json::to_string(&meta).unwrap();
    assert!(text.contains("\"schema\":\"spacedeck/job-v2\""));
    assert!(text.contains(&format!("\"run_id\":\"{}\"", run_id.as_str())));
    assert_eq!(serde_json::from_str::<JobMeta>(&text).unwrap(), meta);

    let mut missing_run = meta.clone();
    missing_run.run_id = None;
    assert!(!missing_run.is_supported_version());

    let mut legacy_with_run = meta;
    legacy_with_run.schema = crate::contract::SCHEMA.to_owned();
    assert!(!legacy_with_run.is_supported_version());
}

fn journal_id() -> JobId {
    JobId::parse("sd-01JTESTTESTTESTTESTTESTTJA").unwrap()
}

fn journal_line(event: &str, job: &str) -> String {
    format!(r#"{{"schema":"{LIFECYCLE_EVENT_SCHEMA}","event":"{event}","job_id":"{job}"}}"#)
}

#[test]
fn lifecycle_journal_keeps_file_order() {
    let id = journal_id();
    let text = [
        journal_line("supervisor_started", id.as_str()),
        journal_line("payload_started", id.as_str()),
        journal_line("status_written", id.as_str()),
    ]
    .join("\n");
    let journal = LifecycleJournal::parse(&text, &id);
    assert_eq!(journal.skipped, 0);
    assert_eq!(
        journal
            .events
            .iter()
            .map(|e| e.event.as_str())
            .collect::<Vec<_>>(),
        ["supervisor_started", "payload_started", "status_written"]
    );
    assert!(
        journal
            .events
            .iter()
            .all(|e| e.schema == LIFECYCLE_EVENT_SCHEMA)
    );
}

#[test]
fn lifecycle_journal_counts_garbage_and_foreign_lines_as_skipped() {
    let id = journal_id();
    let text = format!(
        "{}\nnot json at all\n{{\"schema\":\"x\"}}\n{}\n\n{}\n",
        journal_line("supervisor_started", id.as_str()),
        journal_line("payload_started", "sd-01JTESTTESTTESTTESTTESTTZA"),
        journal_line("status_written", id.as_str()),
    );
    let journal = LifecycleJournal::parse(&text, &id);
    // One unparsable line, one object without an event, one line for
    // another job; the blank line is not a line.
    assert_eq!(journal.skipped, 3, "{journal:?}");
    assert_eq!(
        journal
            .events
            .iter()
            .map(|e| e.event.as_str())
            .collect::<Vec<_>>(),
        ["supervisor_started", "status_written"]
    );
}

#[test]
fn lifecycle_journal_keeps_an_unknown_schema_verbatim() {
    let id = journal_id();
    let text = format!(
        r#"{{"schema":"spacedeck/lifecycle-v9","event":"warp_engaged","job_id":"{}"}}"#,
        id.as_str()
    );
    let journal = LifecycleJournal::parse(&text, &id);
    assert_eq!(journal.skipped, 0);
    assert_eq!(
        journal.events,
        vec![LifecycleEvent {
            event: "warp_engaged".to_owned(),
            schema: "spacedeck/lifecycle-v9".to_owned(),
        }]
    );
}

#[test]
fn lifecycle_journal_reads_only_the_last_cap_lines() {
    let id = journal_id();
    let text = (0..LIFECYCLE_EVENT_CAP_LINES + 10)
        .map(|n| journal_line(&format!("e{n}"), id.as_str()))
        .collect::<Vec<_>>()
        .join("\n");
    let journal = LifecycleJournal::parse(&text, &id);
    assert_eq!(journal.events.len(), LIFECYCLE_EVENT_CAP_LINES);
    assert_eq!(journal.skipped, 0);
    assert_eq!(journal.events[0].event, "e10");
    assert_eq!(
        journal.events.last().unwrap().event,
        format!("e{}", LIFECYCLE_EVENT_CAP_LINES + 9)
    );
}

#[test]
fn lifecycle_journal_window_matches_a_whole_file_scan() {
    // The window is taken from the end of the text; it must keep exactly
    // what the earlier collect-everything-then-slice reading kept,
    // including blank, padded, CRLF, garbage and foreign lines.
    fn whole_file_scan(text: &str, id: &JobId) -> LifecycleJournal {
        let lines: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        let window = lines.len().saturating_sub(LIFECYCLE_EVENT_CAP_LINES);
        let mut journal = LifecycleJournal::default();
        for line in &lines[window..] {
            match parse_lifecycle_line(line, id) {
                Some(event) => journal.events.push(event),
                None => journal.skipped += 1,
            }
        }
        journal
    }
    let id = journal_id();
    for count in [
        0,
        1,
        LIFECYCLE_EVENT_CAP_LINES - 1,
        LIFECYCLE_EVENT_CAP_LINES,
        700,
    ] {
        let mut text = String::new();
        for n in 0..count {
            let own = journal_line(&format!("e{n}"), id.as_str());
            match n % 7 {
                0 => text.push_str("\n   \n"),
                1 => text.push_str("not json\n"),
                2 => {
                    let foreign = journal_line(&format!("x{n}"), "sd-01JTESTTESTTESTTESTTESTTZA");
                    text.push_str(&foreign);
                    text.push('\n');
                }
                3 => {
                    text.push_str("  ");
                    text.push_str(&own);
                    text.push_str("\r\n");
                }
                _ => {
                    text.push_str(&own);
                    text.push('\n');
                }
            }
        }
        text.push_str("  \n");
        let journal = LifecycleJournal::parse(&text, &id);
        assert_eq!(journal, whole_file_scan(&text, &id), "{count} lines");
        assert!(journal.events.len() + journal.skipped <= LIFECYCLE_EVENT_CAP_LINES);
    }
}

#[test]
fn lifecycle_journal_of_nothing_is_empty() {
    let journal = LifecycleJournal::parse("", &journal_id());
    assert_eq!(journal, LifecycleJournal::default());
    let text = serde_json::to_string(&journal).unwrap();
    assert_eq!(text, r#"{"events":[],"skipped":0}"#);
    let back: LifecycleJournal = serde_json::from_str("{}").unwrap();
    assert_eq!(back, journal);
}
