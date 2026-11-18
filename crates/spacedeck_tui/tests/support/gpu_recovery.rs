//! Deterministic GPU-recovery capacity facts shared by native and browser tests.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::inventory::Theme;
use spacedeck::recovery::{CapacityPolicy, GpuRecovery, RecoveryCard, RecoveryState};
use spacedeck::telemetry::{GpuSample, HostSample};
use spacedeck_tui::ops::CapacityRow;
use spacedeck_tui::{App, View};

#[cfg(not(target_arch = "wasm32"))]
use ratatui::Terminal;
#[cfg(not(target_arch = "wasm32"))]
use ratatui::backend::TestBackend;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::Terminal;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::backend::TestBackend;
use spacedeck_tui::app::Face;
use spacedeck_tui::view;

fn card(id: &str, state: RecoveryState, reason: &str) -> RecoveryCard {
    RecoveryCard {
        id: id.to_owned(),
        state,
        reasons: vec![reason.to_owned()],
    }
}

fn policy(
    configured: u32,
    effective: u32,
    state: RecoveryState,
    cards: Vec<RecoveryCard>,
    warning: Option<&str>,
) -> CapacityPolicy {
    CapacityPolicy {
        configured,
        effective,
        recovery: GpuRecovery {
            state,
            cards,
            error: None,
        },
        warning: warning.map(ToOwned::to_owned),
    }
}

/// Equal telemetry must not collapse different recovery policies.
pub fn fixture() -> App {
    let healthy = policy(
        4,
        4,
        RecoveryState::Healthy,
        vec![
            card("gpu-0", RecoveryState::Healthy, "gpu_recovery_action=None"),
            card("gpu-1", RecoveryState::Healthy, "retired_pages.pending=No"),
        ],
        None,
    );
    let unhealthy = policy(
        4,
        0,
        RecoveryState::Unhealthy,
        vec![
            card(
                "gpu-0",
                RecoveryState::Unhealthy,
                "gpu_recovery_action=Pending",
            ),
            card("gpu-1", RecoveryState::Healthy, "retired_pages.pending=No"),
        ],
        Some("GPU recovery is unhealthy; GPU-derived slots are suppressed"),
    );
    let unsupported = policy(4, 4, RecoveryState::Unsupported, Vec::new(), None);
    let override_policy = policy(
        4,
        4,
        RecoveryState::Unhealthy,
        vec![card(
            "gpu-0",
            RecoveryState::Unhealthy,
            "remapped_rows.failure=Yes",
        )],
        Some(
            "GPU recovery is unhealthy; explicit slots remain configured and require operator review",
        ),
    );

    let mut hosts = Vec::new();
    for (name, capacity_policy) in [
        ("recovery-healthy", healthy.clone()),
        ("recovery-unhealthy", unhealthy.clone()),
        ("recovery-unsupported", unsupported.clone()),
        ("recovery-override", override_policy.clone()),
    ] {
        hosts.push(HostSample {
            host: name.to_owned(),
            reachable: true,
            slots: 4,
            capacity_policy: Some(Box::new(capacity_policy)),
            ..HostSample::default()
        });
    }

    let mut app = App::new(Vec::new());
    app.view = View::Fleet;
    app.theme = Theme::Mono;
    app.face = Face::Browser;
    app.now_ms = Some(1_700_000_000_000);
    app.show_free = true;
    app.absorb_fleet(hosts);
    app.absorb_jobs(Vec::new());
    app.free_slots.insert(
        "recovery-healthy".to_owned(),
        CapacityRow {
            free: 2,
            capacity_policy: Some(healthy),
        },
    );
    app.free_slots.insert(
        "recovery-unhealthy".to_owned(),
        CapacityRow {
            free: 0,
            capacity_policy: Some(unhealthy),
        },
    );
    app.free_slots.insert(
        "recovery-unsupported".to_owned(),
        CapacityRow {
            free: 4,
            capacity_policy: Some(unsupported),
        },
    );
    app.free_slots.insert(
        "recovery-override".to_owned(),
        CapacityRow {
            free: 3,
            capacity_policy: Some(override_policy),
        },
    );
    app
}

/// One eight-card host plus a fresh free read that deliberately disagrees with
/// the older Fleet policy. Detail must use the fresh read and remain scrollable.
pub fn host_detail() -> App {
    let mut app = fixture();
    let mut sample = app.hosts[0].clone();
    "recovery-detail".clone_into(&mut sample.host);
    sample.capacity_policy = Some(Box::new(policy(
        8,
        0,
        RecoveryState::Unhealthy,
        (0..8)
            .map(|index| {
                card(
                    &format!("gpu-{index}"),
                    if index == 6 {
                        RecoveryState::Unhealthy
                    } else {
                        RecoveryState::Healthy
                    },
                    if index == 6 {
                        "gpu_recovery_action=Pending"
                    } else {
                        "gpu_recovery_action=None"
                    },
                )
            })
            .collect(),
        Some("GPU recovery is unhealthy; GPU-derived slots are suppressed"),
    )));
    sample.gpus = (0..8)
        .map(|index| GpuSample {
            index,
            name: format!("NVIDIA recovery {index}"),
            memory_total_mb: Some(8192),
            memory_used_mb: Some(4096),
            memory: None,
            utilization_pct: 0,
            utilization_unknown: false,
            temperature_c: 40,
            temperature_unknown: false,
            uuid: None,
        })
        .collect();
    app.hosts = vec![sample];
    let fresh_cards = (0..8)
        .map(|index| {
            card(
                &format!("gpu-{index}"),
                if index == 6 {
                    RecoveryState::Unhealthy
                } else {
                    RecoveryState::Healthy
                },
                if index == 6 {
                    "fresh gpu_recovery_action=Pending"
                } else {
                    "fresh retired_pages.pending=No"
                },
            )
        })
        .collect();
    app.free_slots.insert(
        "recovery-detail".to_owned(),
        CapacityRow {
            free: 2,
            capacity_policy: Some(policy(
                8,
                2,
                RecoveryState::Unhealthy,
                fresh_cards,
                Some("fresh free-capacity policy"),
            )),
        },
    );
    app.show_host_detail(
        "recovery-detail".to_owned(),
        vec![("jobs".to_owned(), "Supported".to_owned())],
    );
    app
}

/// Exact `TestBackend` reference, including trailing spaces.
pub fn native_rows(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| view::draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer();
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Wide and narrow Fleet views preserve each recovery classification and the
/// selected host's effective capacity/warning fact.
pub fn verify(mut render: impl FnMut(&App, u16, u16) -> String) {
    let mut app = fixture();
    for width in [110, 40] {
        for (index, expected) in [
            ("recovery-healthy", "effective 4/4; recovery healthy"),
            ("recovery-unhealthy", "effective 0/4; recovery unhealthy"),
            (
                "recovery-unsupported",
                "effective 4/4; recovery unsupported",
            ),
            ("recovery-override", "effective 4/4; recovery unhealthy"),
        ] {
            app.host_cursor = app
                .visible_hosts()
                .iter()
                .position(|sample| sample.host == index)
                .unwrap();
            let rows = render(&app, width, 20);
            assert_eq!(
                rows,
                render(&app, width, 20),
                "unstable Fleet state changed"
            );
            let text = rows.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(text.contains(index), "host disappeared at {width}: {rows}");
            assert!(
                text.contains(expected),
                "selected policy disappeared at {width}: {rows}"
            );
            if index == "recovery-unhealthy" || index == "recovery-override" {
                assert!(text.contains("warning"), "warning disappeared: {rows}");
            }
        }
        assert!(
            !render(&app, width, 20).contains("recovery-["),
            "different recovery policies folded at {width}"
        );
    }
}

/// Every recovery-card reason remains reachable through the existing detail
/// scroll, including the card that was not visible in the Fleet table.
pub fn verify_host_detail(mut render: impl FnMut(&App, u16, u16) -> String) {
    for width in [110, 40] {
        let mut combined = String::new();
        let mut changed = false;
        let mut first = None;
        for offset in [0, 4, 8, 12, 16, 24] {
            let mut app = host_detail();
            app.help_scroll = offset;
            let rows = render(&app, width, 20);
            assert_eq!(rows, render(&app, width, 20), "unstable detail at {width}");
            if let Some(previous) = &first {
                changed |= previous != &rows;
            } else {
                first = Some(rows.clone());
            }
            combined.push_str(&rows);
        }
        assert!(changed, "detail did not scroll at {width}: {combined}");
        let normalized = combined
            .replace('│', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            normalized.contains("effective 2/8; recovery unhealthy"),
            "fresh free policy missing: {combined}"
        );
        assert!(
            normalized.contains("recovery warning fresh free-capacity policy"),
            "fresh policy warning missing: {combined}"
        );
        for index in 0..8 {
            assert!(
                combined.contains(&format!("gpu-{index}")),
                "card reason unreachable at {width}: gpu-{index}\n{combined}"
            );
        }
        assert!(
            normalized.contains("gpu_recovery_action=Pending"),
            "unhealthy card reason missing at {width}: {combined}"
        );
        assert!(
            normalized.contains("fresh retired_pages.pending=No"),
            "fresh card reason missing at {width}: {combined}"
        );
    }
}
