//! Tests for gang admission output.

#[test]
fn gang_capacity_plan_line_keeps_explicit_warning_and_unknown_diagnostic() {
    let observation = super::CapacityObservation {
        host: "gpu".to_owned(),
        policy: spacedeck::recovery::CapacityPolicy {
            configured: 2,
            effective: 2,
            recovery: spacedeck::recovery::GpuRecovery {
                state: spacedeck::recovery::RecoveryState::Unknown,
                cards: Vec::new(),
                error: Some("recovery probe failed".to_owned()),
            },
            warning: Some("explicit slots remain configured".to_owned()),
        },
    };
    let line = super::capacity_observation_line(&observation);
    assert!(line.contains("slots=2/2"), "{line}");
    assert!(line.contains("recovery=unknown"), "{line}");
    assert!(
        line.contains("warning: explicit slots remain configured"),
        "{line}"
    );
    assert!(line.contains("diagnostic: recovery probe failed"), "{line}");
}
