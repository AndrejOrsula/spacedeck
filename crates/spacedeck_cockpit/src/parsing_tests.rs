//! Host-runnable tests of the cockpit's pure parsing and pacing functions.

use crate::frame::{EINK_REPAINT_MS, EinkThrottle, FramePacing, FrameSchedule, IDLE_REPAINT_MS};
use crate::plans::PendingPlans;
use crate::requests::SelectionSnapshot;
use crate::{execute, frame, page};
use ratzilla::ratatui::Terminal;
use spacedeck_tui::ops::{Plan, WakeRequest};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// The e-ink loop sleeps until its next permitted paint, and asks
/// for one frame and one timer at a time.
#[test]
fn the_eink_loop_sleeps_until_its_next_paint() {
    let mut throttle = EinkThrottle::default();
    assert_eq!(throttle.wait_ms(0.0), 0, "nothing painted yet");
    assert!(throttle.admits(100.0));
    assert_eq!(throttle.wait_ms(100.0), 2_000);
    assert_eq!(throttle.wait_ms(1_099.5), 1_001, "rounded up, never early");
    assert_eq!(throttle.wait_ms(100.0 + EINK_REPAINT_MS), 0);
    assert_eq!(throttle.wait_ms(50_000.0), 0);

    let mut schedule = FrameSchedule::default();
    assert!(schedule.want_frame());
    assert!(
        !schedule.want_frame(),
        "a resize while a frame is outstanding"
    );
    schedule.frame_done();
    assert_eq!(schedule.eink_timer(600.0, &throttle), Some(1_500));
    assert_eq!(
        schedule.eink_timer(700.0, &throttle),
        None,
        "a frame woken early leaves the pending timer in charge"
    );
    schedule.timer_done();
    assert!(schedule.want_frame());
    schedule.frame_done();
    assert_eq!(schedule.eink_timer(2_100.0, &throttle), Some(0));
}

#[test]
fn a_still_cockpit_is_drawn_twice_a_second_and_a_change_at_once() {
    // The first frame after load has never been drawn.
    assert!(frame::should_draw(false, false, 0.0, None));
    // Sixty animation frames a second with nothing changed: none draw
    // until the clock labels (job ages, countdowns) are half a second old.
    for frame in 1..30 {
        let now = f64::from(frame) * 1000.0 / 60.0;
        assert!(!frame::should_draw(false, false, now, Some(0.0)), "{now}");
    }
    assert!(frame::should_draw(false, false, IDLE_REPAINT_MS, Some(0.0)));
    // A key press or an applied answer draws on the very next frame.
    assert!(frame::should_draw(true, false, 16.0, Some(0.0)));
    // As does a refit: the backend has rebuilt a blank grid.
    assert!(frame::should_draw(false, true, 16.0, Some(0.0)));
}

#[test]
fn a_frame_nothing_changed_leaves_the_terminal_undrawn() {
    use ratzilla::ratatui::backend::TestBackend;
    use ratzilla::ratatui::widgets::Paragraph;
    let mut terminal = Terminal::new(TestBackend::new(12, 1)).unwrap();
    let mut pacing = FramePacing::default();
    let rendered = Cell::new(0_u32);
    let mut frame = |now: f64, forced: bool, dirty: bool, label: &'static str| {
        frame::paint(&mut terminal, &mut pacing, now, forced, dirty, |frame| {
            rendered.set(rendered.get() + 1);
            frame.render_widget(Paragraph::new(label), frame.area());
        })
        .unwrap()
    };
    assert!(frame(0.0, false, true, "fleet"));
    // The view is not even built for a still frame.
    assert!(!frame(16.0, false, false, "other"));
    assert_eq!(rendered.get(), 1);
    assert!(frame(32.0, false, true, "keyed"));
    assert!(frame(48.0, true, false, "resized"));
    // The idle interval counts from the last draw, not the last change.
    assert!(!frame(48.0 + IDLE_REPAINT_MS - 1.0, false, false, "early"));
    assert!(frame(48.0 + IDLE_REPAINT_MS, false, false, "ticked"));
    assert_eq!(rendered.get(), 4);
    terminal.backend().assert_buffer_lines(["ticked      "]);
}

#[test]
fn a_confirmation_shows_a_person_the_plan_and_not_the_agent_instruction() {
    let plan = Plan {
        action: "wake".to_owned(),
        summary: "wake 1 host(s): refused".to_owned(),
        hosts: vec!["refused".to_owned()],
        token: "tok".to_owned(),
        expires_at: 1,
        next_step: "read the summary, then call wake again with plan_token to execute".to_owned(),
        jobs: None,
        run_id: None,
        request: (),
    };
    let text = super::plan_text(&plan);
    assert!(text.contains("wake 1 host(s): refused"), "{text}");
    assert!(text.contains("refused"), "{text}");
    assert!(!text.contains("plan_token"), "{text}");
    assert!(!text.contains("call wake again"), "{text}");
}

#[test]
fn a_first_wake_asks_the_server_for_a_plan_and_never_sends_a_packet() {
    // `W` no longer confirms locally: the shared app hands the executor
    // `Effect::Wake` at once, and the confirmation is meant to be the
    // server's plan. Without a pending plan the request must be a plan
    // request, or one key press on the wrong row is a magic packet.
    let app = spacedeck_tui::App::new(Vec::new());
    let selection = SelectionSnapshot::from_app(&app);
    let pending = Rc::new(RefCell::new(PendingPlans::default()));
    let request = execute::wake_request(&pending, "blackhole".to_owned(), &selection).unwrap();
    assert!(request.plan_only, "{request:?}");
    assert_eq!(request.plan_token, None);
    assert_eq!(request.host, "blackhole");

    // The `y` on the server's plan spends its token and is not a plan.
    let mut planned = WakeRequest::new("blackhole");
    planned.plan_token = Some("plan-token".to_owned());
    pending.borrow_mut().wake = Some(super::PendingPlan::Wake {
        request: planned,
        selection: selection.clone(),
        expires_at: u64::MAX,
    });
    let confirmed = execute::wake_request(&pending, "blackhole".to_owned(), &selection).unwrap();
    assert!(!confirmed.plan_only, "{confirmed:?}");
    assert_eq!(confirmed.plan_token.as_deref(), Some("plan-token"));
    // Spent: the next `W` asks for a fresh plan again.
    assert!(
        execute::wake_request(&pending, "blackhole".to_owned(), &selection)
            .unwrap()
            .plan_only
    );
}

#[test]
fn the_api_is_found_in_the_page_s_directory() {
    // A reverse proxy that mounts the cockpit under a path used to see
    // every API call go to the origin's root.
    assert_eq!(page::api_base("http://h", "/deck/"), "http://h/deck");
    assert_eq!(
        page::api_base("http://h", "/deck/index.html"),
        "http://h/deck"
    );
    assert_eq!(page::api_base("http://h", "/a/b/"), "http://h/a/b");
    assert_eq!(page::api_base("http://h", "/"), "http://h");
    assert_eq!(page::api_base("http://h", "/index.html"), "http://h");
    // No trailing slash: the browser resolves `./cockpit.js` against the
    // parent, so the API is looked for there too.
    assert_eq!(page::api_base("http://h", "/deck"), "http://h");
    assert_eq!(page::api_base("http://h", ""), "http://h");
}

#[test]
fn the_viewport_is_the_whole_cells_that_fit_the_grid_box() {
    let area = frame::cells_in((736.0, 612.0), (9.0, 18.0));
    assert_eq!((area.width, area.height), (81, 34));
    let empty = frame::cells_in((0.0, 0.0), (9.0, 18.0));
    assert_eq!((empty.width, empty.height), (0, 0));
}

#[test]
fn a_query_string_is_read_by_key_and_not_by_prefix() {
    assert_eq!(page::query_value("?token=abc", "token"), Some("abc"));
    assert_eq!(
        page::query_value("?theme=eink&token=abc", "theme"),
        Some("eink")
    );
    assert_eq!(page::query_value("?tokenish=abc", "token"), None);
    assert_eq!(page::query_value("?next=/?token=abc", "token"), None);
}

#[test]
fn taking_the_token_out_of_the_address_bar_leaves_the_rest_of_it() {
    // The case this was written for: a QR code onto an e-reader carries
    // both parameters, and the token convenience used to drop the whole
    // query — so the theme was read from an address bar that no longer
    // had it, and the device the mode exists for did not get it.
    assert_eq!(page::without_token("?token=abc&theme=eink"), "?theme=eink");
    assert_eq!(page::without_token("?theme=eink&token=abc"), "?theme=eink");
    assert_eq!(page::without_token("?token=abc"), "");
    assert_eq!(page::without_token(""), "");
    // Not ours: a parameter whose name merely starts with the word, and a
    // bare `token` with no value, which is not a token.
    assert_eq!(page::without_token("?tokenish=abc"), "?tokenish=abc");
    assert_eq!(page::without_token("?token"), "?token");
}

#[test]
fn token_percent_decoding_preserves_opaque_values_and_bad_escapes() {
    assert_eq!(page::decode_query_component("two%20words"), "two words");
    assert_eq!(page::decode_query_component("a%2Bb%25c"), "a+b%c");
    assert_eq!(page::decode_query_component("literal+plus"), "literal+plus");
    assert_eq!(page::decode_query_component("bad%2"), "bad%2");
    assert_eq!(page::decode_query_component("bad%GG"), "bad%GG");
    assert_eq!(page::decode_query_component("utf8%C3%A9"), "utf8é");
}
