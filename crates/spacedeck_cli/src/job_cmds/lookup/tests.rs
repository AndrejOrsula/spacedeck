//! Tests for job lookup and id-prefix resolution.

use crate::job_cmds::test_support::{FOLLOW_JOB_ID, test_host};
use spacedeck::Host;
use spacedeck::job::JobId;
use spacedeck::jobs::JobClient;

/// A transport that records the largest number of concurrent host calls.
///
/// The read paths use the same client and therefore need a real client
/// seam here: testing `for_each_host` alone would still let a caller pass
/// the default bound by mistake. The first call per host is the capability
/// probe; the second is the empty poll used by `locate`.
struct CountingTransport {
    active: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    maximum: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    calls: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, usize>>>,
}

impl spacedeck::transport::Transport for CountingTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        let host_name = host.name.clone();
        let first = {
            let mut calls = self.calls.lock().expect("counting transport lock");
            let count = calls.entry(host_name.clone()).or_default();
            let first = *count == 0;
            *count += 1;
            first
        };
        let active = std::sync::Arc::clone(&self.active);
        let maximum = std::sync::Arc::clone(&self.maximum);
        Box::pin(async move {
            let current = active.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            maximum.fetch_max(current, std::sync::atomic::Ordering::Relaxed);
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            active.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            let stdout = if first {
                format!(
                    "uname=Linux x86_64\nhost={host_name}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={host_name}\nboot_id=boot-{host_name}\nhome=/tmp\n"
                )
            } else {
                format!("boot_id\tboot-{host_name}\npoll_complete\t0\n")
            };
            Ok(spacedeck::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_read_lookup_uses_the_configured_host_concurrency() {
    let active = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let maximum = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let transport = CountingTransport {
        active,
        maximum: std::sync::Arc::clone(&maximum),
        calls: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
    };
    let hosts: Vec<_> = (0..4)
        .map(|index| spacedeck::Host {
            name: format!("host-{index}"),
            addr: format!("host-{index}"),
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
        })
        .collect();
    let client = spacedeck::jobs::JobClient::new(&transport);
    let id = spacedeck::job::JobId::parse("sd-01M0Q9KG24AKFRJAP7M14T8P3F").expect("test job id");

    assert!(!matches!(
        super::locate(
            &client,
            &hosts,
            &id,
            spacedeck::ops::ReadBounds::new(1, std::time::Duration::ZERO)
        )
        .await,
        spacedeck::ops::JobLookup::Found { .. }
    ));
    assert_eq!(maximum.load(std::sync::atomic::Ordering::Relaxed), 1);
}

fn prefix_report(ids: &[&str]) -> spacedeck::job::PollReport {
    spacedeck::job::PollReport {
        boot_id: "boot".to_owned(),
        jobs: ids
            .iter()
            .map(|raw| spacedeck::job::JobObservation {
                id: spacedeck::job::JobId::parse(raw).expect("test job id"),
                status: spacedeck::job::JobStatus::Running,
                run_id: None,
                run_id_error: None,
                liveness_error: None,
                pgid: None,
                group_alive: true,
                supervisor_alive: true,
                start_key: None,
                tag: None,
                manifest: None,
                gang: None,
                tenant: false,
            })
            .collect(),
    }
}

fn prefix_cli(json: bool) -> crate::Cli {
    crate::Cli {
        config: None,
        json,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    }
}

#[test]
fn an_incomplete_prefix_scan_cannot_authorize_a_cancel_from_one_visible_match() {
    let id = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let hosts = [
        spacedeck::Host {
            name: "down".to_owned(),
            addr: "down".to_owned(),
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
        },
        spacedeck::Host {
            name: "answer".to_owned(),
            addr: "answer".to_owned(),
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
        },
    ];
    let reports = vec![
        Err(spacedeck::jobs::JobClientError::Transport(
            spacedeck::transport::TransportError::Unreachable {
                host: "down".to_owned(),
                message: "simulated unreachable host".to_owned(),
            },
        )),
        Ok(prefix_report(&[id])),
    ];

    let error =
        super::resolve_prefix_matches(&prefix_cli(false), &hosts, reports, "01M0Q9", "@all")
            .expect_err("one visible match cannot prove a prefix is unique");

    assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("down"));
    assert!(error.retryable);
    assert!(error.message.contains("1 of 2 host poll(s) failed"));
    assert!(error.message.contains("down"));
    assert!(error.message.contains("use a complete job id"));
}

#[test]
fn complete_prefix_scans_keep_unique_resolution_and_ambiguity_refusal() {
    let first = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let second = "sd-01M0Q9KG24AKFRJAP7M14T8P40";
    let hosts = [
        spacedeck::Host {
            name: "first".to_owned(),
            addr: "first".to_owned(),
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
        },
        spacedeck::Host {
            name: "second".to_owned(),
            addr: "second".to_owned(),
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
        },
    ];

    let unique = super::resolve_prefix_matches(
        &prefix_cli(true),
        &hosts[..1],
        vec![Ok(prefix_report(&[first]))],
        "01M0Q9",
        "@all",
    )
    .expect("a complete scan with one match resolves");
    assert_eq!(unique.as_str(), first);

    let ambiguous = super::resolve_prefix_matches(
        &prefix_cli(true),
        &hosts,
        vec![Ok(prefix_report(&[first])), Ok(prefix_report(&[second]))],
        "01M0Q9KG24AKFRJAP7M14T8",
        "@all",
    )
    .expect_err("a complete scan with two matches remains ambiguous");
    assert_eq!(ambiguous.kind, spacedeck::ops::FleetErrorKind::Refused);
    assert!(ambiguous.message.contains(first));
    assert!(ambiguous.message.contains(second));
    assert!(ambiguous.message.contains("give enough of an id"));
}

#[test]
fn an_unavailable_lookup_names_its_host_only_when_it_has_one() {
    let id = JobId::parse(FOLLOW_JOB_ID).expect("test job id");
    let one = spacedeck::ops::JobLookupEvidence {
        queried: 1,
        answered: 0,
        failed: 1,
        failures: vec![spacedeck::ops::JobLookupFailure {
            host: "ghost".to_owned(),
            kind: spacedeck::ops::FleetErrorKind::Transport,
            retryable: true,
            message: "connection refused".to_owned(),
            truncated: false,
        }],
        omitted_failures: 0,
    };
    let body = super::lookup_unavailable_body("job", &id, &one);
    assert_eq!(body["ok"], false);
    assert_eq!(body["code"], "unreachable");
    assert_eq!(body["kind"], "transport");
    assert_eq!(body["host"], "ghost");
    assert_eq!(body["retryable"], true);
    assert_eq!(body["lookup"]["failed"], 1);

    let none = spacedeck::ops::JobLookupEvidence {
        queried: 2,
        answered: 0,
        failed: 2,
        failures: Vec::new(),
        omitted_failures: 2,
    };
    let body = super::lookup_unavailable_body("logs", &id, &none);
    assert_eq!(body["code"], "unreachable");
    assert!(body.get("host").is_none(), "{body}");
    assert_eq!(body["retryable"], false);
}

#[test]
fn a_prefix_is_taken_however_it_was_typed() {
    // All four spellings of the same eight characters, because the text is
    // being retyped off a screen.
    for text in ["01M1EGR1", "01m1egr1", "sd-01M1EGR1", "sd-01m1egr1"] {
        assert_eq!(
            super::as_id_prefix(text).as_deref(),
            Some("01M1EGR1"),
            "{text}"
        );
    }
}

#[test]
fn text_that_could_not_start_an_id_is_not_treated_as_a_prefix() {
    // Each of these has to reach the strict parser's error rather than a
    // fleet scan that will find nothing: a traversal attempt is the case
    // `JobId::parse` exists for, and "" would otherwise match every job.
    // Neither can text outside the ULID alphabet or past its first
    // character's range, which used to cost a fleet scan and, with a host
    // down, a `retryable` answer for an id no retry could find.
    for text in [
        "",
        "sd-",
        "../etc",
        "sd-../..",
        "01M1-EGR1",
        "01m1 egr1",
        "nonsense",
        "sd-ILOU",
        "01MI",
        "8ZZZ",
    ] {
        assert_eq!(super::as_id_prefix(text), None, "{text}");
    }

    // A whole id is not a prefix either — it is handled before this, and
    // admitting it here would turn the one free lookup into a fleet scan.
    assert_eq!(super::as_id_prefix("sd-01M1EGR1YHKYJP90VW9KK3DS2K"), None);
}

#[test]
fn a_job_id_is_read_in_either_case() {
    // `logs --help` says the `sd-` is optional and case does not matter;
    // `SD-01j` and a lowercased whole id were refused as "not a job id".
    // Crockford base32 is case-insensitive, so both name what they look
    // like.
    assert_eq!(super::as_id_prefix("SD-01j").as_deref(), Some("01J"));
    let whole = "sd-01M1EGR1YHKYJP90VW9KK3DS2K";
    for text in [
        whole.to_owned(),
        whole.to_lowercase(),
        whole[3..].to_owned(),
        whole.to_uppercase(),
    ] {
        assert_eq!(
            super::whole_id(&text).map(|id| id.to_string()).as_deref(),
            Some(whole),
            "{text}"
        );
    }
    // Case folding is ASCII only: U+017F LATIN SMALL LETTER LONG S
    // uppercases to `S` under Unicode rules and scanned the fleet.
    assert_eq!(super::as_id_prefix("01\u{17f}"), None);
    for text in [
        "../etc",
        "sd-01M1EGR1YHKYJP90VW9KK3DS2",
        "sd-01M1EGR1YHKYJP90VW9KK3DS2KX",
    ] {
        assert!(super::whole_id(text).is_none(), "{text}");
    }
}

#[test]
fn an_ambiguous_prefix_names_candidates_without_filling_the_screen() {
    let matches: Vec<(
        String,
        spacedeck::job::JobId,
        spacedeck::job::JobStatus,
        Option<String>,
    )> = (0..21)
        .map(|n| {
            // Six characters of shared prefix, then twenty that differ.
            let id = spacedeck::job::JobId::parse(&format!("sd-01M1FH{:0>20}", format!("{n:X}")))
                .unwrap();
            (
                "fieldnode".to_owned(),
                id,
                spacedeck::job::JobStatus::Exited(0),
                None,
            )
        })
        .collect();

    let message = super::ambiguous("01M1FH", &matches);
    assert!(message.starts_with("sd-01M1FH names 21 jobs:"), "{message}");
    assert_eq!(
        message.lines().filter(|l| l.starts_with("  sd-")).count(),
        8,
        "a fifty-point sweep must not answer with fifty lines"
    );
    assert!(message.contains("...and 13 more"), "{message}");
    assert!(
        message.ends_with("give enough of an id to tell them apart"),
        "the sentence saying what to do is the last thing read"
    );
}

#[test]
fn an_ambiguous_prefix_names_a_candidate_liveness_diagnostic() {
    let id = spacedeck::job::JobId::parse(FOLLOW_JOB_ID).expect("fixture id");
    let matches = vec![(
        "edge".to_owned(),
        id,
        spacedeck::job::JobStatus::Running,
        Some("supervisor_liveness_unknown".to_owned()),
    )];
    let message = super::ambiguous("01M0Q9", &matches);
    assert!(
        message.contains("liveness unknown: supervisor_liveness_unknown"),
        "{message}"
    );
}

/// Answers every host's capability probe, then answers `fine`'s poll with
/// no jobs and never answers `wedged`'s.
struct WedgedPollTransport {
    calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
}

impl spacedeck::transport::Transport for WedgedPollTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        let first = {
            let mut calls = self.calls.lock().expect("wedged poll transport lock");
            let count = calls.entry(host.name.clone()).or_default();
            *count += 1;
            *count == 1
        };
        let stdout = if first {
            format!(
                "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                host.name
            )
        } else if host.name == "wedged" {
            return Box::pin(std::future::pending());
        } else {
            "boot_id\tboot-fine\npoll_complete\t0\n".to_owned()
        };
        Box::pin(async move {
            Ok(spacedeck::transport::ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_prefix_lookup_refuses_a_scan_a_wedged_host_never_finished() {
    // The prefix scan awaited every host with no deadline, so one
    // host that went quiet after its handshake hung `logs`, `job` and
    // `cancel` given a short id. It is now an unanswered host, and the
    // incomplete scan refuses the prefix as an unreachable host does.
    let transport = WedgedPollTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
    };
    let client = JobClient::new(&transport);
    let hosts = [test_host("fine"), test_host("wedged")];
    let bounds = spacedeck::ops::ReadBounds::new(2, std::time::Duration::from_millis(200));

    let error = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        super::resolve_job_id(
            &prefix_cli(false),
            &client,
            &hosts,
            "01M0Q9",
            "@all",
            bounds,
        ),
    )
    .await
    .expect("the prefix scan is bounded by the read deadline")
    .expect_err("a scan one host never finished cannot prove a prefix unique");

    assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("wedged"));
    assert!(error.retryable);
    assert!(
        error.message.contains("use a complete job id"),
        "{}",
        error.message
    );
}
