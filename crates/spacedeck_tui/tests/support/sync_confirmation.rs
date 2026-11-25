//! Deterministic transfer-plan confirmation shared by native and browser tests.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::inventory::Theme;
use spacedeck::sync::SyncProfile;
use spacedeck_tui::app::{Effect, Face, Key, PendingPlan};
use spacedeck_tui::ops::SyncRequest;
use spacedeck_tui::{App, View, app};

#[cfg(not(target_arch = "wasm32"))]
use ratatui::Terminal;
#[cfg(not(target_arch = "wasm32"))]
use ratatui::backend::TestBackend;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::Terminal;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::backend::TestBackend;
use spacedeck_tui::view;

const PRIVATE_OPTION: &str = "private-option-must-not-be-previewed";

fn fixture() -> (App, SyncRequest, Vec<String>) {
    let hosts: Vec<String> = (1..=8).map(|index| format!("worker{index:02}")).collect();
    let mut profile = SyncProfile::fetch("@all", "/remote results/", "/saved results/{host}/");
    profile.delete = true;
    profile.rsync_args = vec![format!("--rsh={PRIVATE_OPTION}")];
    let transfers: Vec<_> = hosts
        .iter()
        .map(|host| profile.transfer("results", host, host, false).unwrap())
        .collect();
    let summary = profile.plan_summary("results", &transfers);
    assert!(!summary.contains(PRIVATE_OPTION));
    let request = SyncRequest {
        profile: "results".to_owned(),
        on: Some(hosts.join(",")),
        plan_only: false,
        plan_token: Some("fixture-sync-token".to_owned()),
    };
    let mut app = App::new(Vec::new());
    app.view = View::Sync;
    app.face = Face::Browser;
    app.theme = Theme::Mono;
    app.now_ms = Some(1_700_000_000_000);
    app.set_pending_plan(PendingPlan::Sync(request.clone()));
    app.show_confirmation(
        app::plan_text(&summary, &hosts),
        Effect::Sync {
            profile: request.profile.clone(),
            on: request.on.clone(),
            plan: false,
        },
        request.plan_token.clone(),
        Some(1_700_000_600),
        Some("sync".to_owned()),
    );
    (app, request, hosts)
}

/// Native reference rows, preserving spaces and the fixed viewport.
pub fn native_rows(app: &App) -> String {
    let mut terminal = Terminal::new(TestBackend::new(110, 20)).unwrap();
    terminal.draw(|frame| view::draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer();
    (0..20)
        .map(|y| {
            (0..110)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Every transfer remains accessible without altering the canonical approval.
pub fn verify(mut render: impl FnMut(&App) -> String) {
    let (mut app, request, hosts) = fixture();
    let first = render(&app);
    assert_eq!(
        first,
        render(&app),
        "unchanged state must render identically"
    );
    assert!(first.contains("delete=on"));
    assert!(first.contains("verify=off"));
    let mut visible = first;
    for _ in 0..40 {
        let rows = render(&app);
        assert!(rows.contains("y: approve · other: cancel"), "{rows}");
        assert!(!rows.contains(PRIVATE_OPTION));
        assert_eq!(
            app.pending_plan,
            Some(PendingPlan::Sync(request.clone())),
            "scrolling must retain the exact request"
        );
        assert_eq!(
            app.confirmation.as_ref().unwrap().plan_token,
            request.plan_token
        );
        visible.push_str(&rows);
        if hosts
            .iter()
            .all(|host| visible.contains(&format!("{host}: pull")))
        {
            break;
        }
        assert_eq!(app.on_key(Key::Char('j')), Effect::None);
    }
    for host in hosts {
        assert!(
            visible.contains(&format!("{host}: pull")),
            "{host}: {visible}"
        );
        assert!(
            visible.contains(&format!("/saved results/{host}/")),
            "{host}: {visible}"
        );
    }
    assert_eq!(
        app.on_key(Key::Char('y')),
        Effect::Sync {
            profile: request.profile.clone(),
            on: request.on.clone(),
            plan: false,
        }
    );
    assert_eq!(app.take_pending_sync(), Some(request));
}
