#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{JobStatusForOutput, LogEvent, inventory_drift, one_host_lines};
use spacedeck::capability::{Capabilities, HostCapabilities};
use spacedeck::contract::{HostResult, HostStatus, Stream, Summary};
use spacedeck::doctor::Verdict;
use spacedeck::telemetry::{GpuSample, HostSample};

fn result(stdout: &str, stderr: &str, error: Option<&str>) -> HostResult {
    HostResult {
        host: "h".to_owned(),
        status: if error.is_some() {
            HostStatus::Unreachable
        } else {
            HostStatus::Ok
        },
        exit: Some(0),
        stdout: stdout.to_owned(),
        stderr: stderr.to_owned(),
        error: error.map(ToOwned::to_owned),
        duration_ms: 0,
        retryable: None,
    }
}

// `ping` runs `true`, so every host it reaches has empty output. Dropping
// those rows made a successful ping name nothing at all.
#[test]
fn a_host_that_failed_silently_is_named_with_its_code() {
    let mut failed = result("same\n", "", None);
    failed.host = "worker01".to_owned();
    failed.status = HostStatus::Failed;
    failed.exit = Some(1);
    let mut fine = result("same\n", "", None);
    fine.host = "fieldnode".to_owned();
    // Identical output, so the two rows on screen are indistinguishable.
    assert_eq!(
        super::silent_failures(&[fine, failed]),
        vec!["worker01: exited 1".to_owned()]
    );
}

#[test]
fn a_host_that_explained_itself_is_not_named_twice() {
    let mut noisy = result("", "command not found\n", None);
    noisy.status = HostStatus::Failed;
    noisy.exit = Some(127);
    assert!(super::silent_failures(&[noisy]).is_empty());
}

fn capability_probe(host: &str, machine_id: Option<&str>) -> HostCapabilities {
    let mut capabilities = Capabilities::parse("uname=Linux x86_64\nhome=/home/user\n");
    capabilities.machine_id = machine_id.map(ToOwned::to_owned);
    HostCapabilities {
        host: host.to_owned(),
        capabilities: Some(capabilities),
        jobs: None,
        warnings: Vec::new(),
        error: None,
    }
}

#[test]
fn alias_root_conflict_wins_over_an_unanswered_host() {
    let (_, inventory) = spacedeck::Inventory::from_toml(
        "[hosts.a]\naddr = \"a\"\nstate_root = \"/scratch/a\"\n\
         [hosts.b]\naddr = \"b\"\nstate_root = \"/scratch/b\"\n\
         [hosts.c]\naddr = \"c\"\n",
    )
    .unwrap();
    let probes = vec![
        capability_probe("a", Some("machine-a")),
        capability_probe("b", Some("machine-a")),
    ];

    let finding = super::alias_root_finding(&inventory, &probes).unwrap();
    assert_eq!(finding.verdict, Verdict::Fail);
    assert!(finding.detail.contains("differing derived state roots"));
}

#[test]
fn missing_machine_id_stays_unknown_after_known_roots_are_checked() {
    let (_, inventory) = spacedeck::Inventory::from_toml("[hosts.a]\naddr = \"a\"\n").unwrap();
    let finding = super::alias_root_finding(&inventory, &[capability_probe("a", None)]).unwrap();

    assert_eq!(finding.verdict, Verdict::Ok);
    assert!(finding.detail.contains("no measured machine id"));
}

#[test]
fn a_fleet_that_worked_says_nothing_extra() {
    assert!(super::silent_failures(&[result("out\n", "", None)]).is_empty());
}

#[test]
fn a_host_that_ran_and_said_nothing_still_appears() {
    let (out, err) = one_host_lines("h", &result("", "", None));
    assert_eq!(out, vec!["h:".to_owned()]);
    assert!(err.is_empty(), "{err:?}");
}

#[test]
fn log_line_is_ndjson_shaped_and_keeps_offset_fields() {
    let event = LogEvent::line(
        "sd-01TEST",
        "edge",
        Stream::Stdout,
        "héllo".to_owned(),
        7,
        3,
    );
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(value["schema"], spacedeck::contract::SCHEMA);
    assert_eq!(value["type"], "line");
    assert_eq!(value["job_id"], "sd-01TEST");
    assert_eq!(value["host"], "edge");
    assert_eq!(value["stream"], "stdout");
    assert_eq!(value["text"], "héllo");
    assert_eq!(value["next_offset"], 7);
    assert_eq!(value["generation"], 3);
    let wire = serde_json::to_string(&event).unwrap();
    assert!(!wire.contains('\n'));
    let _: LogEvent = serde_json::from_str(&wire).unwrap();
}

#[test]
fn log_mode_is_part_of_the_declared_ndjson_shape() {
    let event = LogEvent::mode(
        "sd-01TEST",
        "edge",
        "polling_fallback",
        Some("stream disconnected"),
    );
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(value["type"], "log_mode");
    assert_eq!(value["mode"], "polling_fallback");
    assert_eq!(value["reason"], "stream disconnected");
    let _: LogEvent = serde_json::from_value(value).unwrap();

    let value =
        serde_json::to_value(LogEvent::mode("sd-01TEST", "edge", "streaming", None)).unwrap();
    assert!(value.get("reason").is_none());
}

#[test]
fn log_summary_makes_empty_eof_and_termination_observable() {
    let status = JobStatusForOutput {
        value: "exited:0".to_owned(),
        terminal: true,
        summary: Summary {
            total: 1,
            ok: 1,
            ..Summary::default()
        },
    };
    let event = LogEvent::summary(
        "sd-01TEST",
        "edge",
        Stream::Stdout,
        true,
        true,
        &status,
        0,
        3,
        Some("exited:0".to_owned()),
        None,
    );
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(value["type"], "summary");
    assert_eq!(value["host"], "edge");
    assert_eq!(value["eof"], true);
    assert_eq!(value["terminal"], true);
    assert_eq!(value["status"], "exited:0");
    assert_eq!(value["termination"], "exited:0");
    assert_eq!(value["next_offset"], 0);
    assert_eq!(value["summary"]["total"], 1);
    assert_eq!(value["summary"]["ok"], 1);
    assert!(value.get("error").is_none());
}

#[test]
fn log_summary_cancellation_is_not_a_terminal_job_status() {
    let status = JobStatusForOutput {
        value: "running".to_owned(),
        terminal: false,
        summary: Summary {
            total: 1,
            ..Summary::default()
        },
    };
    let event = LogEvent::summary(
        "sd-01TEST",
        "edge",
        Stream::Stderr,
        false,
        false,
        &status,
        12,
        3,
        Some("cancelled".to_owned()),
        None,
    );
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(value["ok"], false);
    assert_eq!(value["eof"], false);
    assert_eq!(value["terminal"], false);
    assert_eq!(value["status"], "running");
    assert_eq!(value["termination"], "cancelled");
    assert_eq!(value["stream"], "stderr");
    assert_eq!(value["summary"]["cancelled"], 1);
}

#[test]
fn log_summary_carries_the_class_of_its_read_error_when_it_has_one() {
    let status = JobStatusForOutput {
        value: "running".to_owned(),
        terminal: false,
        summary: Summary {
            total: 1,
            unreachable: 1,
            ..Summary::default()
        },
    };
    let clean = LogEvent::summary(
        "sd-01TEST",
        "edge",
        Stream::Stdout,
        true,
        true,
        &status,
        0,
        1,
        None,
        None,
    );
    let value = serde_json::to_value(&clean).unwrap();
    assert!(value.get("code").is_none(), "{value}");
    assert!(value.get("retryable").is_none(), "{value}");

    let error = crate::error::CliError::from(spacedeck::transport::TransportError::TimedOut {
        host: "edge".into(),
        timeout_ms: 1000,
    });
    let failed = LogEvent::summary(
        "sd-01TEST",
        "edge",
        Stream::Stdout,
        false,
        false,
        &status,
        0,
        1,
        Some("read failed".to_owned()),
        Some(error.message.clone()),
    )
    .with_class(&error);
    let value = serde_json::to_value(&failed).unwrap();
    assert_eq!(value["ok"], false);
    assert_eq!(value["host"], "edge");
    assert_eq!(value["code"], "unreachable");
    assert_eq!(value["retryable"], false);
}

#[test]
fn output_is_prefixed_and_errors_go_to_the_error_half() {
    let (out, err) = one_host_lines("h", &result("a\nb\n", "warn\n", None));
    assert_eq!(out, vec!["h: a".to_owned(), "h: b".to_owned()]);
    assert_eq!(err, vec!["h: warn".to_owned()]);
}

#[test]
fn an_unreachable_host_reports_its_reason_and_no_bare_label() {
    let (out, err) = one_host_lines("h", &result("", "", Some("no answer")));
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(err, vec!["h: no answer".to_owned()]);
}

fn gpu_fixture(row: &str) -> HostSample {
    HostSample::parse(&host(1, 1), &format!("gpu={row}\ngpu_procs=0\n"))
}

#[test]
fn gpu_memory_human_rows_keep_numeric_format_and_json_status() {
    let numeric = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
    let gpu = &numeric.gpus[0];
    assert_eq!(super::gpu_memory_cell(gpu), "7242/24564");
    assert!(super::gpu_row(&numeric, gpu).contains("7242/24564"));
    let numeric_json = serde_json::to_value(&numeric).unwrap();
    assert_eq!(numeric_json["gpus"][0]["memory"], "supported");

    // The old formatter padded each side of the slash independently.
    let short = gpu_fixture("0, NVIDIA RTX, 2, 1, 0, 30");
    assert_eq!(super::gpu_memory_cell(&short.gpus[0]), "   1/2    ");

    let gb10 = gpu_fixture("0, NVIDIA GB10, [N/A], [N/A], 0, 28");
    let gb10_row = super::gpu_row(&gb10, &gb10.gpus[0]);
    assert!(gb10_row.contains("n/a"), "{gb10_row}");
    assert!(!gb10_row.contains("[N/A]"), "{gb10_row}");
    let gb10_json = serde_json::to_value(&gb10).unwrap();
    assert_eq!(gb10_json["gpus"][0]["memory"], "unsupported");
}

#[test]
fn an_unreported_gpu_figure_prints_a_question_mark_not_zero() {
    let blind = gpu_fixture("0, NVIDIA A100, 81920, 1024, [N/A], [N/A]");
    let row = super::gpu_row(&blind, &blind.gpus[0]);
    assert!(row.contains("    ?%    ?C"), "{row}");
    let json = serde_json::to_value(&blind).unwrap();
    assert_eq!(json["gpus"][0]["temperature_unknown"], true);
    let known = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
    assert!(super::gpu_row(&known, &known.gpus[0]).contains("   38%   52C"));
}

#[test]
fn gpu_memory_garbled_and_mixed_rows_are_unknown_without_partial_numbers() {
    for row in [
        "0, NVIDIA RTX, broken, 512, 0, 30",
        "0, NVIDIA RTX, [N/A], 512, 0, 30",
    ] {
        let sample = gpu_fixture(row);
        let rendered = super::gpu_row(&sample, &sample.gpus[0]);
        assert!(rendered.contains("unknown"), "{rendered}");
        assert!(
            !rendered.contains("512"),
            "partial memory leaked: {rendered}"
        );
        let json = serde_json::to_value(&sample).unwrap();
        assert_eq!(json["gpus"][0]["memory"], "unknown");
        assert_eq!(json["gpus"][0]["memory_used_mb"], 512);
    }
}

#[test]
fn old_gpu_wire_status_is_supported_only_for_two_numeric_cells() {
    let numeric = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
    let mut old_wire = serde_json::to_value(&numeric.gpus[0]).unwrap();
    old_wire
        .as_object_mut()
        .expect("GPU JSON object")
        .remove("memory");
    let old_gpu: GpuSample = serde_json::from_value(old_wire).unwrap();
    assert_eq!(super::gpu_memory_cell(&old_gpu), "7242/24564");

    let partial = gpu_fixture("0, NVIDIA RTX, broken, 512, 0, 30");
    let mut old_partial = serde_json::to_value(&partial.gpus[0]).unwrap();
    old_partial
        .as_object_mut()
        .expect("GPU JSON object")
        .remove("memory");
    let old_partial: GpuSample = serde_json::from_value(old_partial).unwrap();
    assert_eq!(super::gpu_memory_cell(&old_partial), "unknown");
}

#[test]
fn capacity_policy_projection_keeps_effective_slots_and_explicit_warning() {
    let mut sample = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
    sample.capacity_policy = Some(Box::new(spacedeck::recovery::CapacityPolicy {
        configured: 1,
        effective: 1,
        recovery: spacedeck::recovery::GpuRecovery {
            state: spacedeck::recovery::RecoveryState::Unhealthy,
            cards: Vec::new(),
            error: None,
        },
        warning: Some("explicit slots remain configured".to_owned()),
    }));

    assert_eq!(super::capacity_slot_label(&sample), "1/1");
    assert_eq!(super::recovery_state_label(&sample), "unhealthy");
    assert_eq!(
        super::capacity_diagnostic(&sample).as_deref(),
        Some("warning: explicit slots remain configured")
    );
    let json = serde_json::to_value(&sample).unwrap();
    assert_eq!(json["capacity_policy"]["configured"], 1);
    assert_eq!(json["capacity_policy"]["effective"], 1);
    assert_eq!(json["capacity_policy"]["recovery"]["state"], "unhealthy");
}

#[test]
fn unknown_capacity_diagnostic_is_not_hidden_by_normal_capacity() {
    let mut sample = gpu_fixture("0, NVIDIA RTX, 24564, 7242, 38, 52");
    sample.capacity_policy = Some(Box::new(spacedeck::recovery::CapacityPolicy {
        configured: 1,
        effective: 1,
        recovery: spacedeck::recovery::GpuRecovery {
            state: spacedeck::recovery::RecoveryState::Unknown,
            cards: vec![spacedeck::recovery::RecoveryCard {
                id: "GPU-0".to_owned(),
                state: spacedeck::recovery::RecoveryState::Unknown,
                reasons: vec!["remapped_rows.pending was unknown".to_owned()],
            }],
            error: Some("recovery CSV output was malformed".to_owned()),
        },
        warning: None,
    }));

    assert_eq!(super::capacity_slot_label(&sample), "1/1");
    let diagnostic = super::capacity_diagnostic(&sample).unwrap();
    assert!(diagnostic.contains("recovery unknown"), "{diagnostic}");
    assert!(diagnostic.contains("malformed"), "{diagnostic}");
    assert!(
        diagnostic.contains("remapped_rows.pending was unknown"),
        "{diagnostic}"
    );
}

fn host(gpus: u32, slots: u32) -> spacedeck::Host {
    spacedeck::Host {
        name: "h".to_owned(),
        addr: "h".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus,
        slots,
        slots_explicit: slots != if gpus > 0 { gpus } else { 1 },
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

fn caps(tool: Option<&str>, count: Option<u32>) -> spacedeck::capability::Capabilities {
    let mut c = spacedeck::capability::Capabilities::parse("uname=Linux x86_64\nnproc=8\n");
    c.gpu_tool = tool.map(ToOwned::to_owned);
    c.gpu_count = count;
    c
}

const SSH: &str = "\
Host fieldnode
HostName fieldnode-1
User alice
Port 2222

Host edge
HostName edge

Host *-cluster
User bob
Port 8022
";

fn with_addr(addr: &str) -> spacedeck::Host {
    let mut h = host(0, 1);
    h.addr = addr.to_owned();
    h
}

#[test]
fn an_alias_is_what_an_addr_should_be() {
    let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
    assert!(super::addr_drift(&with_addr("fieldnode"), &ssh).is_none());
    assert!(super::addr_drift(&with_addr("edge"), &ssh).is_none());
    // A dotted name or an address is something a resolver can answer for,
    // whether or not ssh_config has heard of it.
    assert!(super::addr_drift(&with_addr("nas.example.invalid"), &ssh).is_none());
    assert!(super::addr_drift(&with_addr("192.0.2.1"), &ssh).is_none());
}

#[test]
fn only_hosts_whose_ssh_configuration_names_a_jump_are_jumped() {
    let ssh = spacedeck::ssh::SshConfigFile::parse(
        "Host gpu-*\n    ProxyJump bastion\n\nHost bastion\n    HostName 10.254.0.2\n",
    );
    let mut behind = with_addr("gpu-1");
    behind.name = "gpu1".to_owned();
    let direct = with_addr("edge");
    assert_eq!(super::jumped_hosts(&[behind, direct], &ssh), vec!["gpu1"]);
}

#[test]
fn writing_the_hostname_instead_of_the_alias_loses_the_alias() {
    // The mistake made here by hand: `fieldnode-1` connects, so nothing
    // looks broken, and the alias's User and Port go quietly missing.
    let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
    let note = super::addr_drift(&with_addr("fieldnode-1"), &ssh).unwrap();
    assert!(note.contains("fieldnode"), "{note}");
    assert!(note.contains("User, Port and ProxyJump"), "{note}");
}

#[test]
fn a_bare_name_that_matches_nothing_is_named_as_such() {
    let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
    let note = super::addr_drift(&with_addr("typo"), &ssh).unwrap();
    assert!(note.contains("reaches DNS exactly as typed"), "{note}");
}

#[test]
fn a_wildcard_block_is_settings_rather_than_a_name() {
    // `Host *-cluster` carries a User and a Port for a family of aliases.
    // It is not something to suggest connecting to.
    let ssh = spacedeck::ssh::SshConfigFile::parse(SSH);
    let note = super::addr_drift(&with_addr("hpc1-cluster"), &ssh);
    assert!(
        note.is_some_and(|n| n.contains("reaches DNS")),
        "a wildcard must not be offered as an alias to use"
    );
}

#[test]
fn an_inventory_that_matches_the_machine_says_nothing() {
    assert!(inventory_drift(&host(2, 2), &caps(Some("nvidia"), Some(2))).is_empty());
    // A GPU-less host uses slots as plain concurrency, so four slots and no
    // cards is an ordinary configuration rather than a discrepancy.
    assert!(inventory_drift(&host(0, 4), &caps(Some("none"), Some(0))).is_empty());
}

#[test]
fn a_stale_gpu_count_is_named() {
    let drift = inventory_drift(&host(4, 4), &caps(Some("nvidia"), Some(1)));
    assert!(drift.iter().any(|d| d.contains("gpus = 4")), "{drift:?}");
    assert!(drift.iter().any(|d| d.contains("reports 1")), "{drift:?}");
}

#[test]
fn more_slots_than_cards_is_the_hazard_03_names_by_example() {
    // "a client with a stale inventory claiming `slots/3` on a 1-GPU host
    // is permitted" — the mutex enforces exclusivity per index and has no
    // opinion about how many indices there are.
    let drift = inventory_drift(&host(1, 3), &caps(Some("nvidia"), Some(1)));
    assert!(drift.iter().any(|d| d.contains("slots = 3")), "{drift:?}");
    assert!(drift.iter().any(|d| d.contains("share cards")), "{drift:?}");
}

#[test]
fn a_vendor_we_cannot_count_is_not_reported_as_zero_gpus() {
    // The difference between "you claim GPUs and there are none" and "you
    // claim GPUs and I cannot count them" is the whole reason the probe
    // reports the tool separately from the number.
    let drift = inventory_drift(&host(2, 2), &caps(Some("rocm"), None));
    assert_eq!(drift.len(), 1, "{drift:?}");
    assert!(drift[0].contains("cannot be counted"), "{drift:?}");
}
