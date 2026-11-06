use crate::inventory::Host;
use crate::placement_read::Sections;
use crate::recovery::{CapacityPolicy, RecoveryState};
use crate::transport::ExecOutcome;

fn target() -> Host {
    Host {
        name: "folded".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 1,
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

fn observation(stdout: &str, exit: i32) -> ExecOutcome {
    ExecOutcome {
        stdout: stdout.to_owned(),
        exit: Some(exit),
        ..ExecOutcome::default()
    }
}

fn csv() -> Sections {
    [
        ("readiness", "ready\n"),
        ("help", "gpu_recovery_action\n"),
        ("fields", "gpu_recovery_action\n"),
        ("query", "0, GPU-folded, None\n"),
    ]
    .into_iter()
    .map(|(name, text)| (name.to_owned(), observation(text, 0)))
    .collect()
}

#[test]
fn folded_readiness_distinguishes_absent_tools_and_unsupported_timeouts() {
    for (text, expected) in [
        ("absent\n", RecoveryState::Unsupported),
        ("no_timeout\n", RecoveryState::Unknown),
        ("no_numeric_timeout\n", RecoveryState::Unknown),
        ("no_numeric_kill_timeout\n", RecoveryState::Unknown),
    ] {
        let mut sections = csv();
        sections.insert("readiness".to_owned(), observation(text, 0));
        assert_eq!(super::parse_placement(&target(), &sections).state, expected);
    }
    assert_eq!(
        super::parse_placement(&target(), &Sections::new()).state,
        RecoveryState::Unknown
    );
}

#[test]
fn folded_help_failures_only_fall_back_when_the_vendor_query_is_runnable() {
    for exit in [2, 124, 125, 126, 127] {
        let mut sections = csv();
        sections.insert("help".to_owned(), observation("", exit));
        sections.insert(
            "fallback".to_owned(),
            observation(
                "GPU 0000:01:00.0\n    UUID : GPU-fallback\n    GPU Recovery Action : Reset\n",
                0,
            ),
        );
        assert_eq!(
            super::parse_placement(&target(), &sections).state,
            if exit == 2 {
                RecoveryState::Unhealthy
            } else {
                RecoveryState::Unknown
            }
        );
    }
    let mut sections = csv();
    sections.insert("help".to_owned(), observation("name\n", 0));
    sections.insert("fields".to_owned(), observation("\n", 0));
    sections.insert(
        "fallback".to_owned(),
        observation(
            "GPU 0000:01:00.0\n    UUID : GPU-fallback\n    GPU Recovery Action : Reset\n",
            0,
        ),
    );
    assert_eq!(
        super::parse_placement(&target(), &sections).state,
        RecoveryState::Unhealthy
    );
}

#[test]
fn folded_truncation_and_field_disagreement_cannot_establish_health() {
    assert_eq!(
        super::parse_placement(&target(), &csv()).state,
        RecoveryState::Healthy
    );
    for name in ["readiness", "help", "fields", "query"] {
        let mut sections = csv();
        sections.get_mut(name).unwrap().truncated = true;
        assert_eq!(
            super::parse_placement(&target(), &sections).state,
            RecoveryState::Unknown,
            "section={name}"
        );
    }
    let mut sections = csv();
    sections.get_mut("fields").unwrap().stdout = "remapped_rows.pending\n".to_owned();
    assert_eq!(
        super::parse_placement(&target(), &sections).state,
        RecoveryState::Unknown
    );
    sections.get_mut("help").unwrap().stdout = "gpu_recovery_action".to_owned();
    assert_eq!(
        super::parse_placement(&target(), &sections).state,
        RecoveryState::Unknown
    );
}

#[test]
fn folded_partial_csv_keeps_an_unhealthy_card_actionable() {
    let mut sections = csv();
    sections.insert("query".to_owned(), observation("0, GPU-folded, Reset\n", 2));
    sections.get_mut("query").unwrap().truncated = true;
    let recovery = super::parse_placement(&target(), &sections);
    assert_eq!(recovery.state, RecoveryState::Unhealthy);
    assert!(recovery.error.is_some());
    assert_eq!(CapacityPolicy::for_host(&target(), recovery).effective, 0);
}
