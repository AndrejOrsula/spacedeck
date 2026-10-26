//! Deterministic command-plan confirmation shared by native and browser tests.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;

use spacedeck::manifest::{JobPreview, RenderedCommand};
use spacedeck_tui::app::{Effect, Face, Key, PendingPlan, plan_text_with_jobs};
use spacedeck_tui::ops::SubmitRequest;
use spacedeck_tui::{App, View};

#[cfg(not(target_arch = "wasm32"))]
use ratatui::Terminal;
#[cfg(not(target_arch = "wasm32"))]
use ratatui::backend::TestBackend;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::Terminal;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::backend::TestBackend;

const PRIVATE_VALUE: &str = "PRIVATE_ENV_VALUE";
const HOSTS: usize = 8;

fn fixture() -> (App, SubmitRequest, Vec<String>) {
    let hosts: Vec<String> = (1..=HOSTS)
        .map(|index| format!("worker{index:02}"))
        .collect();
    let jobs = hosts
        .iter()
        .enumerate()
        .map(|(index, _)| {
            let mut axes = BTreeMap::new();
            axes.insert("dataset".to_owned(), format!("set-{index}"));
            JobPreview {
                index,
                axes,
                slots: 1,
                require: vec!["gpu".to_owned()],
                rank: None,
                command: RenderedCommand::Argv(vec![
                    "python".to_owned(),
                    "train.py".to_owned(),
                    format!("--worker={index}"),
                    "--host".to_owned(),
                    "{host}".to_owned(),
                    "--job".to_owned(),
                    "{job_id}".to_owned(),
                    "--dataset".to_owned(),
                    format!("set-{index}"),
                ]),
                brace_escapes: false,
            }
        })
        .collect::<Vec<_>>();
    // A label containing `command:` must not suppress structured previews.
    let summary =
        "submit manifest \"command:plan-fixture\": 8 job(s), placed among 8 candidate host(s)"
            .to_owned();
    let request = SubmitRequest::text("name = \"fixture\"", "fixture-submit");
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.face = Face::Browser;
    app.set_pending_plan(PendingPlan::Submit(request.clone()));
    app.show_confirmation(
        plan_text_with_jobs(&summary, &hosts, &jobs),
        Effect::Submit {
            manifest: "name = \"fixture\"".to_owned(),
            token: request.idempotency_token.clone(),
            on: request.on.clone(),
            plan: false,
        },
        Some("fixture-plan-token".to_owned()),
        Some(1_700_000_600),
        Some("submit".to_owned()),
    );
    (app, request, hosts)
}

/// Native reference rows, preserving spaces and the fixed viewport.
pub fn native_rows(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| spacedeck_tui::view::draw(frame, app))
        .unwrap();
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

/// Every command remains accessible by scrolling without changing approval.
pub fn verify(mut render: impl FnMut(&App, u16, u16) -> String) {
    for width in [110, 40] {
        let (mut app, request, hosts) = fixture();
        let first = render(&app, width, 20);
        assert_eq!(first, render(&app, width, 20));
        assert!(first.contains("y to go ahead"), "{first}");
        assert!(!first.contains(PRIVATE_VALUE), "{first}");

        let mut visible = first;
        for _ in 0..160 {
            let rows = render(&app, width, 20);
            assert!(!rows.contains(PRIVATE_VALUE), "{rows}");
            assert_eq!(
                app.pending_plan,
                Some(PendingPlan::Submit(request.clone())),
                "scrolling must retain the exact request"
            );
            visible.push_str(&rows);
            if (0..HOSTS).all(|index| {
                visible.contains(&format!("--worker={index}"))
                    && visible.contains(&format!("--dataset set-{index}"))
            }) {
                break;
            }
            assert_eq!(app.on_key(Key::Char('j')), Effect::None);
        }
        for index in 0..HOSTS {
            assert!(
                visible.contains(&format!("--worker={index}")),
                "worker {index}: {visible}"
            );
            assert!(
                visible.contains(&format!("--dataset set-{index}")),
                "command tail {index}: {visible}"
            );
        }
        for host in hosts {
            assert!(
                !visible.contains(&format!("PRIVATE_{host}")),
                "private host payload leaked: {host}"
            );
        }
        assert_eq!(
            app.on_key(Key::Char('y')),
            Effect::Submit {
                manifest: "name = \"fixture\"".to_owned(),
                token: request.idempotency_token.clone(),
                on: request.on.clone(),
                plan: false,
            }
        );
        assert_eq!(app.take_pending_submit(), Some(request));
    }
}
