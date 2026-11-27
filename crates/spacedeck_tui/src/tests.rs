/// Writes one `FleetOps` method of a test fake as a forward to the fake's
/// `canned` field, for the fakes that change only a few answers.
macro_rules! forward_to_canned {
    (logs) => {
        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            self.canned.logs(job, offset, stderr)
        }
    };
    (run) => {
        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.canned.run(host_set, command, cwd, env)
        }
    };
    (cancel) => {
        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            self.canned.cancel(request)
        }
    };
}

#[cfg(all(test, feature = "native"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod placement_tests {
    use super::Placement;

    fn ssh() -> Vec<String> {
        vec!["ssh".to_owned(), "user@fieldnode".to_owned()]
    }

    /// Suspending hands the terminal over unchanged.
    ///
    /// Outside zellij there is nothing to ask for a pane, and wrapping the
    /// command in something that is not installed would turn "open a shell"
    /// into "command not found".
    #[test]
    fn suspending_runs_the_command_itself_and_nothing_around_it() {
        assert_eq!(crate::placed_argv(&ssh(), Placement::Suspend, "fieldnode"), ssh());
    }

    /// A pane is named, closes when the shell exits, and opens beside the
    /// cockpit rather than over it.
    #[test]
    fn a_pane_is_named_and_closes_with_the_shell() {
        let argv = crate::placed_argv(&ssh(), Placement::Pane, "fieldnode");
        assert_eq!(argv[0], "zellij");
        assert_eq!(argv[1], "run");
        assert!(argv.contains(&"--name".to_owned()));
        assert!(argv.contains(&"fieldnode".to_owned()));
        assert!(argv.contains(&"--close-on-exit".to_owned()));
        assert!(argv.contains(&"--direction".to_owned()));
        // The command comes after `--`, so a flag in it is the shell's and not
        // zellij's.
        let separator = argv.iter().position(|a| a == "--").unwrap();
        assert_eq!(&argv[separator + 1..], ssh().as_slice());
    }

    #[test]
    fn a_floating_pane_asks_for_one() {
        let argv = crate::placed_argv(&ssh(), Placement::Floating, "fieldnode");
        assert!(argv.contains(&"--floating".to_owned()));
    }

    /// An editor replaces the cockpit's own pane and blocks until it exits.
    ///
    /// `E` and `e` need a return point: "on return, re-validate the config" is
    /// only meaningful if there is a moment that counts as the return, and a
    /// pane opened beside the cockpit never produces one.
    #[test]
    fn an_editor_replaces_the_cockpits_pane_and_blocks() {
        let argv = crate::placed_argv(
            &["vi".to_owned(), "/tmp/config.toml".to_owned()],
            Placement::InPlace,
            "config.toml",
        );
        assert!(argv.contains(&"--in-place".to_owned()));
        assert!(argv.contains(&"--blocking".to_owned()));
        assert!(argv.contains(&"--close-replaced-pane".to_owned()));
    }

    /// `auto` reads the environment, and a named zellij placement outside
    /// zellij falls back rather than failing.
    #[test]
    fn placement_resolves_against_the_environment_and_falls_back_safely() {
        use spacedeck::inventory::OpenIn;

        let outside = |configured| super::placement_for(configured, false);
        let inside = |configured| super::placement_for(configured, true);

        assert_eq!(outside(OpenIn::Auto), Placement::Suspend);
        assert_eq!(
            outside(OpenIn::Pane),
            Placement::Suspend,
            "a pane outside zellij has nothing to ask for one"
        );
        assert_eq!(outside(OpenIn::Floating), Placement::Suspend);

        assert_eq!(inside(OpenIn::Auto), Placement::Pane);
        assert_eq!(inside(OpenIn::Tab), Placement::Tab);
        assert_eq!(inside(OpenIn::Floating), Placement::Floating);
        assert_eq!(
            inside(OpenIn::Suspend),
            Placement::Suspend,
            "an explicit suspend is honoured inside zellij too"
        );
    }
}

#[cfg(all(test, feature = "native"))]
mod key_tests {
    use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use crate::app::Key;

    /// Ctrl- and Alt-letters are not the bare letter: Ctrl-P used to
    /// ping and Ctrl-G to toggle the GPU filter.
    #[test]
    fn a_modified_letter_is_not_the_bare_letter() {
        let key = |code, modifiers| super::map_key(&KeyEvent::new(code, modifiers));
        assert_eq!(
            key(KeyCode::Char('p'), KeyModifiers::NONE),
            Some(Key::Char('p'))
        );
        assert_eq!(
            key(KeyCode::Char('P'), KeyModifiers::SHIFT),
            Some(Key::Char('P'))
        );
        assert_eq!(key(KeyCode::Char('p'), KeyModifiers::CONTROL), None);
        assert_eq!(key(KeyCode::Char('g'), KeyModifiers::ALT), None);
        assert_eq!(key(KeyCode::Char('j'), KeyModifiers::CONTROL), None);
        assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), Some(Key::Enter));
        assert_eq!(
            key(KeyCode::BackTab, KeyModifiers::SHIFT),
            Some(Key::BackTab)
        );
    }
}

#[cfg(all(test, feature = "native"))]
mod ctrl_c_tests {
    use crate::app::{App, RequestAccess, RequestKind};

    /// Ctrl-C quits unless something that changes the fleet is out: a read
    /// in the action slot is dropped like a sweep, with no "may still be
    /// running" sentence.
    #[test]
    fn ctrl_c_quits_over_a_read_and_abandons_only_a_mutation() {
        let mut app = App::new(Vec::new());
        let read = app.begin_request(RequestKind::Jobs, RequestAccess::ReadOnly);
        assert!(super::ctrl_c_quits(Some(&read), false));
        assert!(super::ctrl_c_quits(None, false));
        let mutation = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
        assert!(!super::ctrl_c_quits(Some(&mutation), false));
        assert!(!super::ctrl_c_quits(None, true), "a live run is a mutation");
    }
}

#[cfg(all(test, feature = "native"))]
mod poll_tests {
    /// An active live run, sweep, or action selects the short poll timeout (10 ms)
    /// to keep animations smooth and stream draining prompt, while an idle cockpit
    /// falls back to the long poll timeout (200 ms) to keep CPU idle.
    #[test]
    fn active_live_run_triggers_short_poll_and_idle_cockpit_long_polls() {
        assert_eq!(super::event_poll_timeout_millis(false, false, false), 200);
        assert_eq!(super::event_poll_timeout_millis(false, false, true), 10);
        assert_eq!(super::event_poll_timeout_millis(true, false, false), 10);
        assert_eq!(super::event_poll_timeout_millis(false, true, false), 10);
        assert_eq!(super::event_poll_timeout_millis(true, true, true), 10);
    }
}

#[cfg(all(test, feature = "native"))]
mod theme_tests {
    use spacedeck::inventory::Theme;

    /// `NO_COLOR` overrides the configuration, and an empty value does not.
    ///
    /// The convention is explicit that the variable must be *set and
    /// non-empty*; treating `NO_COLOR=` as a request for monochrome would make
    /// an empty export from a shell profile silently drop every colour.
    #[test]
    fn no_color_wins_over_the_configured_theme_when_it_is_set() {
        assert_eq!(super::theme_for(Theme::Dark, true), Theme::Mono);
        assert_eq!(super::theme_for(Theme::Light, true), Theme::Mono);
        assert_eq!(super::theme_for(Theme::Dark, false), Theme::Dark);
        assert_eq!(super::theme_for(Theme::Light, false), Theme::Light);
    }
}

#[cfg(all(test, feature = "native"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod sweep_tests {
    use super::{Answer, Freshness, SweepMode, absorb, finish_request, start_fenced, start_sweep};
    use crate::{RequestAccess, RequestCompletion, RequestKind, View};
    use crate::app::App;
    use crate::ops::{
        CancelAnswer, CancelRequest, CannedOps, FleetOps, Gated, JobListing, JobRow, Listing,
        LogChunk, OpsError, OpsFuture, Plan, ResumeAnswer, ResumeRequest, RunAnswer, WakeRequest,
    };
    use spacedeck::telemetry::{GpuSample, HostSample};
    use std::sync::{Arc, Mutex};
use crate::adapter;
use crate::app;
use crate::app::Input;
use crate::app::InputKind;
use crate::app::Overlay;
use crate::app::PendingPlan;
use crate::ops;
use crate::ops::AlreadySubmitted;
use crate::ops::CancelSummary;
use crate::ops::Cancelled;
use crate::ops::GangWatchSnapshot;
use crate::ops::GangWatchSpec;
use crate::ops::HistoryRow;
use crate::ops::ResumeLivenessError;
use crate::ops::ResumePreview;
use crate::ops::RunRow;
use crate::ops::SubmitAnswer;
use crate::ops::SubmitRequest;
use crate::ops::Submitted;
use crate::ops::SyncRequest;
use crate::ops::SyncWatchSpec;
use crate::ops::WatchControlId;
use crate::ops::WatchKind;
use crate::ops::WatchLifecycle;
use crate::ops::WatchPolicy;
use crate::ops::WatchSpec;
use crate::ops::WatchStartAnswer;
use crate::ops::WatchStartRequest;
use crate::ops::WatchStatus;
use crate::view;
use ratatui::crossterm::event;
use ratatui::backend::TestBackend;
use ratatui::buffer::Cell;
use spacedeck::contract::HostResult;
use spacedeck::contract::HostStatus;
use spacedeck::job::JobStatus;
use spacedeck::run::RunId;
use spacedeck::session::Backend;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::future;
use std::io;
use std::process::Command;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time as std_time;
use tokio::sync::mpsc;
use tokio::time;

    /// Each canned cancel and wake answer shows the status line
    /// and alarm the fixture records. The browser cockpit reads the same file
    /// through its own absorb, so the two faces cannot drift apart.
    #[test]
    fn cancel_and_wake_answers_show_the_status_both_faces_share() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/status_parity.json")).unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let name = case["name"].as_str().unwrap();
            let answer = match (case.get("cancel"), case.get("wake")) {
                (Some(cancel), None) => Answer::Cancel {
                    result: Ok(Gated::Completed(
                        serde_json::from_value(cancel.clone()).unwrap(),
                    )),
                    jobs: None,
                },
                (None, Some(wake)) => Answer::Wake {
                    result: Ok(Gated::Completed(
                        serde_json::from_value(wake.clone()).unwrap(),
                    )),
                },
                _ => panic!("{name}: a case holds exactly one of cancel or wake"),
            };
            let mut app = App::new(Vec::new());
            absorb(
                &mut app,
                &mut Freshness::default(),
                &CannedOps::default(),
                answer,
            );
            assert_eq!(app.status, case["status"].as_str().unwrap(), "{name}");
            assert_eq!(app.alarm, case["alarm"].as_bool().unwrap(), "{name}");
        }
    }

    /// The timer sweeps only when its interval has passed,
    /// no sweep is in flight, and nothing the operator is reading or typing
    /// could move under them. A watched peek is the one overlay it re-reads.
    #[tokio::test]
    async fn the_refresh_timer_waits_for_its_interval_and_for_an_idle_cockpit() {
        use std::time::Instant;

        let ops = CannedOps::default();
        let overdue = || Instant::now().checked_sub(ops.refresh_interval()).unwrap();
        let swept = |app: &mut App, since: Instant, repeek: bool| {
            let mut sweep = None;
            let mut last_refresh = since;
            super::refresh_if_due(app, &ops, &mut sweep, &mut last_refresh, repeek);
            (sweep.is_some(), last_refresh != since)
        };
        let jobs_app = || {
            let mut app = App::new(Vec::new());
            app.view = View::Jobs;
            app.now_ms = Some(1_000);
            app
        };

        let mut app = jobs_app();
        assert_eq!(swept(&mut app, Instant::now(), false), (false, false));
        assert_eq!(app.refresh_deadline_ms, None);
        assert_eq!(swept(&mut app, overdue(), false), (true, true));
        assert_eq!(
            app.refresh_deadline_ms,
            Some(1_000 + u64::try_from(ops.refresh_interval().as_millis()).unwrap()),
            "the countdown restarts with the sweep"
        );

        let mut typing = jobs_app();
        typing.input = Some(Input {
            kind: InputKind::Filter,
            buffer: String::new(),
        });
        assert_eq!(swept(&mut typing, overdue(), false), (false, false));

        let mut reading = jobs_app();
        reading.view = View::Sessions;
        reading.last_peek = Some((
            "edge".to_owned(),
            "main".to_owned(),
            Backend::Zellij,
        ));
        reading.overlay = Overlay::Help;
        assert_eq!(swept(&mut reading, overdue(), false), (false, false));
        assert_eq!(
            swept(&mut reading, overdue(), true),
            (true, true),
            "a watched peek is re-read under its own pane"
        );

        // A sweep still in flight is neither replaced nor does it restart
        // the interval.
        let mut app = jobs_app();
        let mut sweep = start_sweep(&mut app, &ops, SweepMode::Initial);
        assert!(sweep.is_some());
        let since = overdue();
        let mut last_refresh = since;
        super::refresh_if_due(&mut app, &ops, &mut sweep, &mut last_refresh, false);
        assert_eq!(last_refresh, since);
    }

    /// Pausing for a foreground program waits for the reader
    /// to leave the terminal, and gives up after a second on one that never
    /// does (crossterm's read does not return once the terminal is gone).
    #[test]
    fn pausing_input_waits_a_bounded_time_for_the_reader() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::{Duration, Instant};

        let input = || super::TerminalInput {
            active: Arc::new(AtomicBool::new(true)),
            stopped: Arc::new(AtomicBool::new(false)),
            gate: Arc::new(Mutex::new(())),
        };

        let free = input();
        let started = Instant::now();
        free.pause();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(!free.active.load(Ordering::Acquire));
        free.resume();
        assert!(free.active.load(Ordering::Acquire));

        let stuck = input();
        let gate = Arc::clone(&stuck.gate);
        let held = gate.lock().unwrap();
        let started = Instant::now();
        stuck.pause();
        let waited = started.elapsed();
        drop(held);
        assert!(
            waited >= Duration::from_millis(900) && waited < Duration::from_secs(5),
            "waited {waited:?} for a reader that never left"
        );
        assert!(!stuck.active.load(Ordering::Acquire));

        // A reader that panicked while holding the lock has left the terminal.
        let poisoned = input();
        let gate = Arc::clone(&poisoned.gate);
        let _ = thread::spawn(move || {
            let _held = gate.lock().unwrap();
            panic!("reader died");
        })
        .join();
        let started = Instant::now();
        poisoned.pause();
        assert!(started.elapsed() < Duration::from_millis(500));

        stuck.stop();
        assert!(stuck.stopped.load(Ordering::Acquire));
    }

    /// A terminal the event loop can be driven over without a tty.
    struct TestScreen {
        terminal: ratatui::Terminal<TestBackend>,
        frames: usize,
        /// `release` and `reclaim`, in the order the loop called them.
        handed: Vec<&'static str>,
    }

    impl TestScreen {
        fn new() -> Self {
            Self {
                terminal: ratatui::Terminal::new(TestBackend::new(100, 24))
                    .unwrap(),
                frames: 0,
                handed: Vec::new(),
            }
        }

        fn text(&self) -> String {
            let buffer = self.terminal.backend().buffer();
            buffer
                .content()
                .iter()
                .map(Cell::symbol)
                .collect()
        }
    }

    impl super::Screen for TestScreen {
        fn draw(&mut self, app: &App) -> io::Result<()> {
            self.frames += 1;
            self.terminal
                .draw(|frame| view::draw(frame, app))
                .map(|_| ())
                .map_err(io::Error::other)
        }

        fn release(&mut self) -> io::Result<()> {
            self.handed.push("release");
            Ok(())
        }

        fn reclaim(&mut self) -> io::Result<()> {
            self.handed.push("reclaim");
            Ok(())
        }
    }

    /// The canned fleet, with a foreground program that needs no terminal.
    struct ForegroundOps {
        canned: CannedOps,
        program: &'static str,
        started: Arc<Mutex<Vec<Vec<String>>>>,
        revoked: Arc<Mutex<Vec<String>>>,
    }

    impl FleetOps for ForegroundOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<ops::SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        forward_to_canned!(cancel);

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn foreground_command(
            &self,
            _host: &str,
            argv: &[String],
        ) -> Result<Command, String> {
            self.started.lock().unwrap().push(argv.to_vec());
            let mut command = Command::new(self.program);
            command.stdin(Stdio::null());
            Ok(command)
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            self.revoked.lock().unwrap().push(token.to_owned());
            Box::pin(async { Ok("revoked".to_owned()) })
        }
    }

    /// A zellij pane and a suspended hand-over word the same three ends
    /// differently: the label leads, and a failure to start carries why.
    #[test]
    fn a_hand_over_status_names_the_label_and_how_it_ended() {
        use std::os::unix::process::ExitStatusExt as _;

        let pane = ["opened", "zellij exited", "could not ask zellij for a pane"];
        let ok = ExitStatus::from_raw(0);
        let failed = ExitStatus::from_raw(3 << 8);
        assert_eq!(super::exec_status("edge", Ok(ok), pane), "edge: opened");
        assert_eq!(
            super::exec_status("edge", Ok(failed), pane),
            format!("edge: zellij exited {failed}")
        );
        assert_eq!(
            super::exec_status("edge", Err("no zellij".to_owned()), pane),
            "edge: could not ask zellij for a pane: no zellij"
        );
    }

    /// Ctrl-c quits an idle cockpit, and with a mutation out
    /// it abandons that request, withdraws its approval and stays. A key
    /// release is not a key.
    #[tokio::test]
    async fn ctrl_c_abandons_a_mutation_and_revokes_its_approval_before_it_quits() {
        use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

        let ops = ForegroundOps {
            canned: CannedOps::default(),
            program: "true",
            started: Arc::default(),
            revoked: Arc::default(),
        };
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        let mut app = App::new(Vec::new());
        let mut screen = TestScreen::new();
        let input = idle_input();
        let mut action = Some(super::InFlight {
            ticket: app.begin_request(RequestKind::Action, RequestAccess::Mutating),
            approved_plan_token: Some("approved-token".to_owned()),
            future: Box::pin(future::pending()),
        });
        let mut sweep = None;
        let mut revoke_queue = VecDeque::new();
        macro_rules! press {
            ($key:expr) => {{
                let mut controls = super::TerminalControl {
                    terminal: &mut screen,
                    input: &input,
                };
                super::handle_key_event(
                    &mut controls,
                    &mut app,
                    &ops,
                    &mut action,
                    &mut sweep,
                    &mut revoke_queue,
                    $key,
                )
                .await
                .unwrap()
            }};
        }

        assert!(!press!(ctrl_c), "it stays");
        assert!(action.is_none(), "the request is dropped");
        assert!(!app.quit);
        assert!(!app.mutation_in_flight());
        assert!(
            app.status.starts_with("abandoned on ctrl-c"),
            "{}",
            app.status
        );
        assert_eq!(ops.revoked.lock().unwrap().as_slice(), ["approved-token"]);

        let mut released = KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE);
        released.kind = KeyEventKind::Release;
        assert!(!press!(released));
        assert!(!app.quit, "a key release is not a second press");

        assert!(press!(ctrl_c), "idle: it quits");
        assert!(app.quit);
        assert_eq!(ops.revoked.lock().unwrap().len(), 1);
    }

    fn scripted_key(code: event::KeyCode) -> super::InputEvent {
        super::InputEvent::Event(event::Event::Key(
            event::KeyEvent::new(code, event::KeyModifiers::NONE),
        ))
    }

    fn idle_input() -> super::TerminalInput {
        super::TerminalInput {
            active: Arc::new(AtomicBool::new(true)),
            stopped: Arc::new(AtomicBool::new(false)),
            gate: Arc::new(Mutex::new(())),
        }
    }

    /// Runs the loop proper over `screen` with `events` already queued,
    /// for at most ten seconds.
    async fn drive_scripted(
        screen: &mut TestScreen,
        app: &mut App,
        ops: &dyn FleetOps,
        events: Vec<super::InputEvent>,
    ) -> Result<(), String> {
        let (sender, mut receiver) = mpsc::unbounded_channel();
        for event in events {
            sender.send(event).map_err(|_| "queue closed").unwrap();
        }
        let mut state = super::EventLoopState {
            sweep: start_sweep(app, ops, SweepMode::Initial),
            action: None,
            revoke_queue: VecDeque::new(),
            retries: super::RevokeRetryClock::default(),
        };
        let mut signals = super::TerminalSignals::register().unwrap();
        let mut input = idle_input();
        let outcome = time::timeout(
            std_time::Duration::from_secs(10),
            super::drive(
                screen,
                app,
                ops,
                &mut state,
                &mut signals,
                &mut input,
                &mut receiver,
            ),
        )
        .await
        .expect("the scripted loop ended");
        drop(sender);
        outcome.map_err(|error| error.to_string())
    }

    /// Ctrl-T is read by the loop itself, not by the key map: it moves the
    /// run view to its next field, and the loop goes on to the next key.
    #[tokio::test]
    async fn the_event_loop_switches_the_run_field_on_ctrl_t() {
        use ratatui::crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};

        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let first = app.run_field;
        drive_scripted(
            &mut TestScreen::new(),
            &mut app,
            &ops,
            vec![
                super::InputEvent::Event(Event::Key(KeyEvent::new(
                    KeyCode::Char('t'),
                    KeyModifiers::CONTROL,
                ))),
                scripted_key(KeyCode::Char('q')),
            ],
        )
        .await
        .unwrap();
        assert!(app.quit, "the key after ctrl-t was read");
        assert_eq!(app.run_field, first.next());
        assert_ne!(app.run_field, first);
    }

    /// The loop draws, reads each scripted key in order and
    /// ends on `q`, on a hangup, and with the error of a failed read.
    #[tokio::test]
    async fn the_event_loop_reads_scripted_keys_until_it_is_told_to_stop() {
        use ratatui::crossterm::event::KeyCode;

        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut screen = TestScreen::new();
        drive_scripted(
            &mut screen,
            &mut app,
            &ops,
            vec![
                scripted_key(KeyCode::Char('2')),
                scripted_key(KeyCode::Char('?')),
                scripted_key(KeyCode::Esc),
                scripted_key(KeyCode::Char('q')),
            ],
        )
        .await
        .unwrap();
        assert!(app.quit);
        assert_eq!(app.view, View::Jobs);
        assert!(
            matches!(app.overlay, Overlay::None),
            "esc closed the help the key before it opened"
        );
        // One frame before each key was read.
        assert!(screen.frames >= 4, "{} frame(s)", screen.frames);
        assert!(screen.text().contains("Jobs"), "{}", screen.text());
        assert!(screen.handed.is_empty(), "{:?}", screen.handed);

        let mut app = App::new(Vec::new());
        drive_scripted(
            &mut TestScreen::new(),
            &mut app,
            &ops,
            vec![super::InputEvent::Hangup, scripted_key(KeyCode::Char('2'))],
        )
        .await
        .unwrap();
        assert_eq!(app.view, View::Fleet, "nothing is read after a hangup");
        assert!(!app.quit);

        let failed = drive_scripted(
            &mut TestScreen::new(),
            &mut App::new(Vec::new()),
            &ops,
            vec![super::InputEvent::Error(io::Error::other(
                "terminal gone",
            ))],
        )
        .await
        .unwrap_err();
        assert_eq!(failed, "terminal gone");
    }

    /// Lending the terminal pauses the reader, releases the
    /// screen, runs the program, and takes both back whatever it returned.
    /// A target that cannot be resolved never touches the terminal.
    #[tokio::test]
    async fn handing_the_terminal_over_takes_it_back_whatever_the_program_did() {
        use std::sync::atomic::Ordering;

        let shell = crate::ExecTarget::Shell {
            host: "edge".to_owned(),
        };
        for (program, said) in [("true", "edge: closed"), ("false", "edge: exited ")] {
            let ops = ForegroundOps {
                canned: CannedOps::default(),
                program,
                started: Arc::default(),
                revoked: Arc::default(),
            };
            let mut app = App::new(Vec::new());
            let mut screen = TestScreen::new();
            let input = idle_input();
            let mut controls = super::TerminalControl {
                terminal: &mut screen,
                input: &input,
            };
            super::hand_over(
                &mut controls,
                &mut app,
                &ops,
                &shell,
                crate::Placement::Suspend,
            )
            .await
            .unwrap();
            assert!(app.status.starts_with(said), "{program}: {}", app.status);
            assert_eq!(screen.handed, ["release", "reclaim"], "{program}");
            assert!(input.active.load(Ordering::Acquire), "{program}");
            assert_eq!(
                ops.started.lock().unwrap().as_slice(),
                [vec!["ssh".to_owned(), "edge".to_owned()]],
                "{program}"
            );
        }

        // A program that cannot be started is reported, with the terminal
        // taken back all the same.
        let ops = ForegroundOps {
            canned: CannedOps::default(),
            program: "/nonexistent/spacedeck-test-program",
            started: Arc::default(),
            revoked: Arc::default(),
        };
        let mut app = App::new(Vec::new());
        let mut screen = TestScreen::new();
        let input = idle_input();
        let mut controls = super::TerminalControl {
            terminal: &mut screen,
            input: &input,
        };
        super::hand_over(
            &mut controls,
            &mut app,
            &ops,
            &shell,
            crate::Placement::Suspend,
        )
        .await
        .unwrap();
        assert!(
            app.status.starts_with("edge: could not start it: "),
            "{}",
            app.status
        );
        assert_eq!(screen.handed, ["release", "reclaim"]);

        // The canned backend has no configuration file: nothing to edit, so
        // the terminal never changes hands.
        let mut app = App::new(Vec::new());
        let mut screen = TestScreen::new();
        let mut controls = super::TerminalControl {
            terminal: &mut screen,
            input: &input,
        };
        super::hand_over(
            &mut controls,
            &mut app,
            &ops,
            &crate::ExecTarget::EditConfig,
            crate::Placement::Suspend,
        )
        .await
        .unwrap();
        assert_eq!(app.status, "this backend has no configuration file to edit");
        assert!(screen.handed.is_empty());
    }

    #[test]
    fn failed_approved_submit_and_run_return_their_token_for_one_revocation() {
        let submit = Answer::Submit {
            result: Err(OpsError::refused("submit failed")),
        };
        let run = Answer::Run {
            result: Err("run failed".to_owned().into()),
            host_set: "edge".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            outcomes: Vec::new(),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("submit-token"), &submit).as_deref(),
            Some("submit-token")
        );
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("run-token"), &run).as_deref(),
            Some("run-token")
        );
    }

    #[test]
    fn successful_approved_submit_does_not_return_its_token_for_revocation() {
        let answer = Answer::Submit {
            result: Ok(Gated::Completed(SubmitAnswer::Already(
                AlreadySubmitted {
                    schema: "v1".to_owned(),
                    ok: true,
                    idempotent: true,
                    manifest_id: "manifest".to_owned(),
                    run_id: None,
                    note: "already accepted".to_owned(),
                },
            ))),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("submit-token"), &answer),
            None
        );
    }

    #[test]
    fn an_approved_plan_answer_retires_the_old_token_while_the_new_plan_stays_held() {
        let answer = Answer::Submit {
            result: Ok(Gated::Plan(Plan {
                token: "replacement-token".to_owned(),
                expires_at: 10,
                action: "submit".to_owned(),
                summary: "retry".to_owned(),
                hosts: Vec::new(),
                next_step: "retry".to_owned(),
                jobs: None,
                run_id: None,
                request: SubmitRequest::text("manifest", "idempotency"),
            })),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("approved-token"), &answer).as_deref(),
            Some("approved-token")
        );
    }

    #[test]
    fn approved_effects_capture_tokens_from_every_pending_plan_kind() {
        let effect_token = |plan: PendingPlan, effect: crate::Effect| {
            let mut app = App::new(Vec::new());
            app.set_pending_plan(plan);
            super::approved_plan_token(&app, &effect)
        };
        let mut submit = SubmitRequest::text("manifest", "submit-id");
        submit.plan_token = Some("submit-plan".to_owned());
        assert_eq!(
            effect_token(
                PendingPlan::Submit(submit),
                crate::Effect::Submit {
                    manifest: "manifest".to_owned(),
                    token: "submit-id".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("submit-plan")
        );
        let mut resume = ResumeRequest::new("manifest");
        resume.plan_token = Some("resume-plan".to_owned());
        assert_eq!(
            effect_token(
                PendingPlan::Resume(resume),
                crate::Effect::Resume {
                    manifest: "manifest".to_owned(),
                    run_id: None,
                    on: None,
                }
            )
            .as_deref(),
            Some("resume-plan")
        );
        let mut sync = SyncRequest::new("profile");
        sync.plan_token = Some("sync-plan".to_owned());
        assert_eq!(
            effect_token(
                PendingPlan::Sync(sync),
                crate::Effect::Sync {
                    profile: "profile".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("sync-plan")
        );
        let mut cancel = CancelRequest::new("job");
        cancel.plan_token = Some("cancel-plan".to_owned());
        assert_eq!(
            effect_token(
                PendingPlan::Cancel(cancel),
                crate::Effect::Cancel {
                    job: "job".to_owned(),
                }
            )
            .as_deref(),
            Some("cancel-plan")
        );
        let mut wake = WakeRequest::new("host");
        wake.plan_token = Some("wake-plan".to_owned());
        assert_eq!(
            effect_token(
                PendingPlan::Wake(wake),
                crate::Effect::Wake {
                    host: "host".to_owned(),
                }
            )
            .as_deref(),
            Some("wake-plan")
        );
        let watch = WatchStartRequest {
            control_id: WatchControlId::try_new("tui-watch-test-0001").unwrap(),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "profile".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: Some("watch-plan".to_owned()),
            snapshot: None,
        };
        assert_eq!(
            effect_token(
                PendingPlan::Watch(watch),
                crate::Effect::WatchStart {
                    profile: "profile".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("watch-plan")
        );
    }

    struct PeekRecordingOps {
        canned: CannedOps,
        requested: Arc<Mutex<Vec<Backend>>>,
    }

    impl FleetOps for PeekRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<ops::SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        forward_to_canned!(cancel);

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn peek_for_backend<'a>(
            &'a self,
            _host: &'a str,
            _session: &'a str,
            backend: Backend,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            self.requested.lock().unwrap().push(backend);
            Box::pin(async { Ok("pane".to_owned()) })
        }
    }

    #[tokio::test]
    async fn an_initial_sessions_sweep_lists_sessions_instead_of_repeeking() {
        let requested = Arc::new(Mutex::new(Vec::new()));
        let ops = PeekRecordingOps {
            canned: CannedOps::default(),
            requested: Arc::clone(&requested),
        };
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.last_peek = Some(("edge".to_owned(), "main".to_owned(), Backend::Zellij));

        let sweep = start_sweep(&mut app, &ops, SweepMode::Initial).expect("sessions sweep");
        let answer = sweep.future.await;
        assert!(
            !matches!(answer, Answer::Peek { .. }),
            "an initial sweep must list sessions, not re-peek the last pane"
        );
        assert!(requested.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn session_repeek_preserves_the_selected_backend() {
        let requested = Arc::new(Mutex::new(Vec::new()));
        let ops = PeekRecordingOps {
            canned: CannedOps::default(),
            requested: Arc::clone(&requested),
        };
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.last_peek = Some((
            "edge".to_owned(),
            "main".to_owned(),
            Backend::Zellij,
        ));

        let sweep = start_sweep(&mut app, &ops, SweepMode::Repeek).expect("session re-peek");
        match sweep.future.await {
            Answer::Peek {
                backend,
                refresh: true,
                result: Ok(text),
                ..
            } => {
                assert_eq!(backend, Backend::Zellij);
                assert_eq!(text, "pane");
            }
            _ => panic!("expected a successful session re-peek"),
        }
        assert_eq!(
            requested.lock().unwrap().as_slice(),
            [Backend::Zellij]
        );
    }

    #[tokio::test]
    async fn log_sweep_runs_only_while_following_a_selected_job() {
        let ops = CannedOps::default();
        for (follow, job, expected) in [
            (false, Some("sd-1"), false),
            (true, None, false),
            (true, Some("sd-1"), true),
        ] {
            let mut app = App::new(Vec::new());
            app.view = View::Logs;
            app.follow = follow;
            app.log_job = job.map(str::to_owned);

            let sweep = start_sweep(&mut app, &ops, SweepMode::Initial);
            assert_eq!(sweep.is_some(), expected, "follow={follow}, job={job:?}");
            if let Some(sweep) = sweep {
                assert!(matches!(sweep.future.await, Answer::Logs { .. }));
            }
        }
    }

    #[derive(Clone)]
    struct ResumeRecordingOps {
        canned: CannedOps,
        requests: Arc<Mutex<Vec<ResumeRequest>>>,
        diagnostic_jobs: Arc<Mutex<VecDeque<Result<JobListing, OpsError>>>>,
        cancel_completed: bool,
    }

    impl FleetOps for ResumeRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
            Box::pin(async move {
                if let Ok(mut results) = self.diagnostic_jobs.lock()
                    && let Some(result) = results.pop_front()
                {
                    return result;
                }
                self.canned.jobs(all).await.map(JobListing::from)
            })
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<ops::SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            if self.cancel_completed {
                Box::pin(async {
                    Ok(Gated::Completed(Cancelled {
                        schema: "spacedeck/v1".to_owned(),
                        ok: true,
                        cancelled: Vec::new(),
                        summary: CancelSummary {
                            total: 0,
                            not_stopped: 0,
                        },
                        unreachable: Vec::new(),
                    }))
                })
            } else {
                self.canned.cancel(request)
            }
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn resume<'a>(
            &'a self,
            request: &'a ResumeRequest,
        ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
            let request = request.clone();
            let requests = Arc::clone(&self.requests);
            Box::pin(async move {
                requests
                    .lock()
                    .expect("resume request lock")
                    .push(request.clone());
                if request.plan_only {
                    let run_id = request.run_id.clone().unwrap_or_else(|| "a".repeat(64));
                    let mut request = request;
                    request.run_id = Some(run_id.clone());
                    Ok(Gated::Plan(Plan {
                        token: "resume-plan".to_owned(),
                        expires_at: u64::MAX,
                        action: "resume".to_owned(),
                        run_id: Some(run_id),
                        summary: "resume narrowed manifest\nLiveness uncertain for retained \
                            job(s):\n  sd-01JQZ000000000000000000000 on work-1: \
                            process_group_liveness_unknown"
                            .to_owned(),
                        hosts: vec!["work-1".to_owned()],
                        next_step: "press y".to_owned(),
                        jobs: None,
                        request,
                    }))
                } else {
                    Ok(Gated::Completed(ResumeAnswer::Preview(
                        ResumePreview {
                            schema: "spacedeck/v1".to_owned(),
                            ok: true,
                            manifest_id: request.manifest_id,
                            run_id: request.run_id.clone(),
                            found_on: "work-1".to_owned(),
                            total: 1,
                            already_placed: 1,
                            remaining: 0,
                            placed_now: 0,
                            unread_excluded: Vec::new(),
                            liveness_errors: vec![ResumeLivenessError {
                                host: "work-1".to_owned(),
                                job_id: "sd-01JQZ000000000000000000000".to_owned(),
                                liveness_error: "process_group_liveness_unknown".to_owned(),
                            }],
                        },
                    )))
                }
            })
        }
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

    #[tokio::test]
    async fn native_resume_preserves_narrowing_through_plan_and_confirmation() {
        let ops = ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(VecDeque::new())),
            cancel_completed: false,
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let effect = crate::Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        };
        let first = super::start(&mut app, &ops, effect).expect("resume plan request");
        absorb(&mut app, &mut fresh, &ops, first.await);
        assert_eq!(
            app.confirmation.as_ref().and_then(|meta| meta.expires_at),
            Some(u64::MAX)
        );
        assert_eq!(
            ops.requests.lock().expect("resume request lock")[0].on,
            Some("@work".to_owned())
        );
        let Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("resume plan did not ask for confirmation")
        };
        assert!(plan.contains("process_group_liveness_unknown"), "{plan}");
        assert!(plan.contains(&"a".repeat(64)), "{plan}");
        assert_eq!(
            *then,
            crate::Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some("a".repeat(64)),
                on: Some("@work".to_owned()),
            }
        );

        let approved = app.on_key(crate::Key::Char('y'));
        let second = super::start(&mut app, &ops, approved).expect("approved resume");
        absorb(&mut app, &mut fresh, &ops, second.await);
        let requests = ops.requests.lock().expect("resume request lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].on, Some("@work".to_owned()));
        assert_eq!(requests[1].run_id, Some("a".repeat(64)));
        assert!(!requests[1].plan_only);
        assert_eq!(requests[1].plan_token.as_deref(), Some("resume-plan"));
        assert!(app.status.contains("work-1"), "{}", app.status);
        assert!(app.status.contains(&format!("run-id {}", "a".repeat(64))));
        assert!(
            app.status.contains("process_group_liveness_unknown"),
            "{}",
            app.status
        );
    }

    #[tokio::test]
    async fn explicit_resume_run_id_survives_preview_and_approval() {
        let run_id = "c".repeat(64);
        let ops = ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(VecDeque::new())),
            cancel_completed: false,
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let effect = crate::Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            on: None,
        };
        let preview = super::start(&mut app, &ops, effect).expect("resume plan request");
        absorb(&mut app, &mut fresh, &ops, preview.await);

        let Overlay::Confirm { then, .. } = app.overlay.clone() else {
            panic!("resume plan did not ask for confirmation")
        };
        assert_eq!(
            *then,
            crate::Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some(run_id.clone()),
                on: None,
            }
        );

        let approved = app.on_key(crate::Key::Char('y'));
        let placement = super::start(&mut app, &ops, approved).expect("approved resume");
        absorb(&mut app, &mut fresh, &ops, placement.await);
        let requests = ops.requests.lock().expect("resume request lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].run_id, Some(run_id.clone()));
        assert_eq!(requests[1].run_id, Some(run_id.clone()));
        assert!(app.status.contains(&format!("run-id {run_id}")));
    }

    #[test]
    fn typed_resume_refusal_is_retained_in_the_scrollable_detail_overlay() {
        let ids = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
        let message = format!(
            "ambiguous run; use resume sweep --run-id ID\ncandidate IDs:\n{}",
            ids.join("\n")
        );
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Resume {
                result: Err(ops::OpsError::refused(message.clone())),
            },
        );

        assert_eq!(app.failure.as_deref(), Some(message.as_str()));
        let Overlay::Detail { title, body } = app.overlay else {
            panic!("refusal should open its scrollable details")
        };
        assert_eq!(title, "resume refused");
        assert_eq!(body.join("\n"), message);
    }

    #[test]
    fn submit_status_exposes_full_run_identity_for_new_and_replayed_submissions() {
        let run_id = "b".repeat(64);
        let replay = SubmitAnswer::Already(AlreadySubmitted {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            idempotent: true,
            manifest_id: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            note: "same token".to_owned(),
        });
        let placed = SubmitAnswer::Placed(Submitted {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            manifest_id: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            total: 0,
            finished: Vec::new(),
            running: Vec::new(),
            unplaced: Vec::new(),
            note: String::new(),
        });

        assert!(adapter::submit_status(&replay).contains(&format!("run-id {run_id}")));
        assert!(adapter::submit_status(&placed).contains(&format!("run-id {run_id}")));
    }

    #[test]
    fn gang_watch_plan_keeps_the_selected_run_in_the_confirmation_request() {
        let run_id = "e".repeat(64);
        let typed_run_id = RunId::parse(run_id.clone()).unwrap();
        let snapshot = GangWatchSnapshot {
            manifest_id: "study-42".to_owned(),
            run_id: Some(typed_run_id.clone()),
            found_on: "edge".to_owned(),
            members: Vec::new(),
            policy: WatchPolicy::Kill,
            grace_secs: 5,
        };
        let request = WatchStartRequest {
            control_id: WatchControlId::try_new("tui-watch-test-0001")
                .expect("watch control identity"),
            spec: WatchSpec::Gang(GangWatchSpec {
                gang_id: "study-42".to_owned(),
                run_id: Some(typed_run_id),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 5,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: Some(snapshot),
        };
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::WatchStart {
                result: Ok(WatchStartAnswer::Planned {
                    plan_token: "watch-plan".to_owned(),
                    expires_at: u64::MAX,
                    summary: "watch gang study-42".to_owned(),
                    request,
                }),
            },
        );

        let Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("gang watch plan should ask for confirmation")
        };
        assert!(plan.contains(&run_id), "{plan}");
        assert_eq!(app.confirmation.as_ref().unwrap().expires_at, Some(u64::MAX));
        assert_eq!(
            *then,
            crate::Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: Some(run_id.clone()),
                on: "@all".to_owned(),
                plan: false,
            }
        );
        let Some(PendingPlan::Watch(request)) = app.pending_plan else {
            panic!("canonical watch request should remain pending")
        };
        assert_eq!(
            request
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.run_id.as_ref()),
            Some(&RunId::parse(run_id).unwrap())
        );
    }

    #[test]
    fn malformed_explicit_gang_watch_run_id_fails_closed() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let future = super::start(
            &mut app,
            &ops,
            crate::Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: Some("legacy-name".to_owned()),
                on: "@all".to_owned(),
                plan: true,
            },
        );

        assert!(future.is_none());
        assert!(app.status.contains("invalid gang watch run identity"));
    }

    /// The read-path counter hears about a view the person opened and about a
    /// peek, and about nothing else a keystroke does.
    #[test]
    fn a_view_change_and_a_peek_are_counted_and_a_keystroke_that_is_neither_is_not() {
        let ops = CannedOps::default();
        super::note_usage(&ops, View::Fleet, View::Sessions, &crate::Effect::None);
        super::note_usage(
            &ops,
            View::Sessions,
            View::Sessions,
            &crate::Effect::RefreshSessions,
        );
        super::note_usage(
            &ops,
            View::Sessions,
            View::Sessions,
            &crate::Effect::Peek {
                host: "h1".to_owned(),
                session: "main".to_owned(),
                backend: Backend::Tmux,
            },
        );
        super::note_usage(&ops, View::Sessions, View::Sessions, &crate::Effect::None);
        let noted = ops.noted.lock().unwrap().clone();
        assert_eq!(noted, vec!["view sessions".to_owned(), "peek".to_owned()]);
    }

    /// A refresh that fails keeps the rows and says how old they are.
    ///
    /// Leaving the table up is the right call; leaving it up looking current
    /// is not. The operator reads `running` off a table that stopped
    /// updating, and the status line is the only place that can say so.
    #[test]
    fn a_failed_refresh_keeps_the_rows_and_dates_them() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Ok(JobListing::from(Listing::complete(vec![job("sd-1")])))),
        );
        assert_eq!(app.jobs.len(), 1);
        assert!(!app.alarm);

        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Err("the server answered 502".into())),
        );
        assert_eq!(app.jobs.len(), 1, "a failure must not blank the table");
        assert!(app.alarm, "a failure is drawn as one");
        assert!(
            app.status.contains("502") && app.status.contains("showing data from"),
            "{}",
            app.status
        );

        // A view that never had data has nothing to date.
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Fleet(Err("down".into()), BTreeMap::new()),
        );
        assert_eq!(app.status, "down");
    }

    fn job_result(id: &str, retention_warnings: &[&str]) -> JobListing {
        JobListing {
            listing: Listing::complete(vec![job(id)]),
            unreachable_hosts: Vec::new(),
            retention_warnings: retention_warnings
                .iter()
                .map(|warning| (*warning).to_owned())
                .collect(),
        }
    }

    fn diagnostic_ops(
        results: Vec<Result<JobListing, OpsError>>,
        cancel_completed: bool,
    ) -> ResumeRecordingOps {
        ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(results.into())),
            cancel_completed,
        }
    }

    #[tokio::test]
    async fn native_jobs_refresh_keeps_diagnostics_clears_them_and_dates_failures() {
        let ops = diagnostic_ops(
            vec![
                Ok(job_result("sd-initial", &["edge"])),
                Ok(job_result("sd-refreshed", &[])),
                Err("jobs refresh failed".into()),
            ],
            false,
        );
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.view = View::Jobs;

        let mut initial =
            start_sweep(&mut app, &ops, SweepMode::Initial).expect("initial jobs sweep");
        let answer = initial.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &initial, answer);
        assert_eq!(app.jobs[0].id, "sd-initial");
        assert_eq!(app.jobs_retention_warnings, vec!["edge"]);

        let mut refresh = start_fenced(&mut app, &ops, &crate::Effect::RefreshJobs)
            .expect("explicit jobs refresh");
        let answer = refresh.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &refresh, answer);
        assert_eq!(app.jobs[0].id, "sd-refreshed");
        assert!(app.jobs_retention_warnings.is_empty());

        let mut failed =
            start_fenced(&mut app, &ops, &crate::Effect::RefreshJobs).expect("failed jobs refresh");
        let answer = failed.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &failed, answer);
        assert_eq!(app.jobs[0].id, "sd-refreshed");
        assert!(app.load_errors.contains_key(&View::Jobs));
        assert!(app.alarm);
    }

    #[tokio::test]
    async fn native_cancel_refresh_keeps_retention_diagnostics_and_cancel_status() {
        let ops = diagnostic_ops(vec![Ok(job_result("sd-after-cancel", &["edge"]))], true);
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let answer = super::start(
            &mut app,
            &ops,
            crate::Effect::Cancel {
                job: "sd-before-cancel".to_owned(),
            },
        )
        .expect("cancel operation");

        absorb(&mut app, &mut fresh, &ops, answer.await);
        assert_eq!(app.jobs[0].id, "sd-after-cancel");
        assert_eq!(app.jobs_retention_warnings, vec!["edge"]);
        assert_eq!(app.status, "cancel: 0/0 job(s) stopped");
        assert!(!app.alarm);

        let failed_ops = diagnostic_ops(vec![Err("post-cancel refresh failed".into())], true);
        let mut retained = App::new(Vec::new());
        retained.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(vec![job("sd-retained")]),
            unreachable_hosts: Vec::new(),
            retention_warnings: vec!["old-host".to_owned()],
        });
        let answer = super::start(
            &mut retained,
            &failed_ops,
            crate::Effect::Cancel {
                job: "sd-before-cancel".to_owned(),
            },
        )
        .expect("cancel operation with failed refresh");
        absorb(
            &mut retained,
            &mut Freshness::default(),
            &failed_ops,
            answer.await,
        );
        assert_eq!(retained.jobs[0].id, "sd-retained");
        assert_eq!(retained.jobs_retention_warnings, vec!["old-host"]);
        assert!(retained.load_errors.contains_key(&View::Jobs));
        assert_eq!(retained.status, "cancel: 0/0 job(s) stopped");
        assert!(retained.alarm, "refresh failure must remain signaled");
    }

    #[test]
    fn an_authoritative_expired_gang_watch_is_shown_as_unsupervised() {
        let mut app = App::new(Vec::new());
        let run_id = "f".repeat(64);
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_kind = Some(WatchKind::Gang);
        app.watch_gang_id = Some("study-42".to_owned());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchStatus(Ok(WatchStatus {
                operation_id: "watch-1".to_owned(),
                kind: WatchKind::Gang,
                lifecycle: WatchLifecycle::Unsupervised,
                lease_secs: None,
                error: None,
                snapshot: Some(GangWatchSnapshot {
                    manifest_id: "study-42".to_owned(),
                    run_id: Some(RunId::parse(run_id.clone()).unwrap()),
                    found_on: "edge".to_owned(),
                    members: Vec::new(),
                    policy: WatchPolicy::Notify,
                    grace_secs: 1,
                }),
                events: Vec::new(),
                dropped_events: 0,
            })),
        );
        assert_eq!(
            app.watch_lifecycle,
            Some(WatchLifecycle::Unsupervised)
        );
        assert_eq!(app.watch_gang_id.as_deref(), Some("study-42"));
        assert_eq!(app.watch_run_id.as_deref(), Some(run_id.as_str()));
        assert!(app.status.contains("unsupervised"), "{}", app.status);
        assert!(app.status.contains(&format!("run-id {run_id}")));
    }

    /// Hosts that could not be asked are said, not swallowed.
    #[test]
    fn an_unreachable_host_is_announced_next_to_the_count() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Ok(JobListing::from(Listing {
                rows: vec![job("sd-1")],
                unreachable: 2,
            }))),
        );
        assert_eq!(
            app.status,
            "1 job(s), 1 active — 2 host(s) unreachable, not counted"
        );
        assert!(!app.alarm);
    }

    #[test]
    fn recent_submit_history_reorders_only_available_native_files() {
        let history = vec![HistoryRow {
            at: "now".to_owned(),
            action: "submit".to_owned(),
            on: "@all".to_owned(),
            argv: vec!["/manifests/recent.toml".to_owned()],
            plan_only: false,
        }];
        let ordered = super::recent_manifests(
            &history,
            vec![
                "/manifests/old.toml".to_owned(),
                "/manifests/recent.toml".to_owned(),
            ],
        );
        assert_eq!(
            ordered,
            vec![
                "/manifests/recent.toml".to_owned(),
                "/manifests/old.toml".to_owned()
            ]
        );

        let stale = super::recent_manifests(&history, vec!["/manifests/old.toml".to_owned()]);
        assert_eq!(stale, vec!["/manifests/old.toml".to_owned()]);
    }

    /// An action the operator asked for is a future that borrows no state.
    ///
    /// This is what lets the loop draw and read keys while the fleet is being
    /// asked: `start` gives the future back, and only `absorb` touches the
    /// cockpit again.
    #[tokio::test]
    async fn an_action_is_started_then_absorbed_with_the_state_free_in_between() {
        let ops = CannedOps {
            run: vec![RunRow {
                hosts: "edge".to_owned(),
                exit: Some(0),
                output: "ok".to_owned(),
            }],
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Run {
                host_set: "edge".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        )
        .expect("a run is a wait");
        // The state is ours to draw and change while the run is out.
        assert_eq!(app.status, "running on edge");
        app.view = View::Jobs;
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        assert_eq!(app.run_results.len(), 1);
        assert_eq!(
            app.status,
            "1 host(s): 1 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
        );
        assert_eq!(app.view, View::Jobs, "moving view meanwhile is allowed");
    }

    /// `tui --remote` runs come back whole, with the hosts that did not run
    /// handed over beside the rows; those hosts must read `unreachable`, not
    /// as empty rows under "N distinct answer(s)".
    #[tokio::test]
    async fn a_whole_run_from_a_remote_source_shows_the_hosts_that_did_not_run() {
        let mut down = HostResult::ok("node1", 0, String::new(), 5);
        down.status = HostStatus::Unreachable;
        down.exit = None;
        down.error = Some("could not reach node1: No route to host".to_owned());
        let ops = CannedOps {
            run: vec![RunRow {
                hosts: "node1".to_owned(),
                exit: None,
                output: String::new(),
            }],
            run_outcomes: Arc::new(Mutex::new(vec![down])),
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Run {
                host_set: "node1".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        )
        .expect("a run is a wait");
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        let outcome = app.row_outcome(&app.run_results[0]).expect("an outcome");
        assert_eq!(outcome.status, HostStatus::Unreachable);
        assert!(app.status.contains("1 unreachable"), "{}", app.status);
        assert!(app.alarm);
        assert!(
            ops::FleetOps::take_run_outcomes(&ops).is_empty(),
            "outcomes are taken once"
        );
    }

    /// The native executor sends an unapproved wake as a plan request, so
    /// `W` alone can never put a packet on the wire.
    #[tokio::test]
    async fn the_first_wake_is_a_plan_request() {
        let ops = CannedOps {
            plans_wakes: true,
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Wake {
                host: "edge".to_owned(),
            },
        )
        .expect("a wake is a wait");
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        let wakes = ops.wakes.lock().unwrap().clone();
        assert_eq!(wakes.len(), 1);
        assert!(wakes[0].plan_only, "{wakes:?}");
        assert!(wakes[0].plan_token.is_none(), "{wakes:?}");
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));
        assert_eq!(app.confirmation.as_ref().unwrap().expires_at, None);

        // Only `y` on that plan sends the request that consumes it.
        let effect = app.on_key(crate::Key::Char('y'));
        let work = super::start(&mut app, &ops, effect).expect("the approved wake");
        let _ = work.await;
        let wakes = ops.wakes.lock().unwrap().clone();
        assert!(!wakes[1].plan_only, "{wakes:?}");
        assert_eq!(wakes[1].plan_token.as_deref(), Some("canned-wake-plan"));
    }

    #[tokio::test]
    async fn an_expired_typed_plan_dispatches_its_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.show_confirmation(
            "resume manifest.toml".to_owned(),
            crate::Effect::Resume {
                manifest: "manifest.toml".to_owned(),
                run_id: None,
                on: None,
            },
            Some("plan-resume".to_owned()),
            Some(10),
            Some("resume".to_owned()),
        );
        app.now_ms = Some(10_000);

        let effect = app.on_key(crate::Key::Char('y'));
        let crate::Effect::RevokePlan { token } = effect else {
            panic!("expired confirmation should revoke its token");
        };
        assert_eq!(token, "plan-resume");
        let Some(future) = super::start(&mut app, &ops, crate::Effect::RevokePlan { token }) else {
            panic!("revocation should dispatch as an operation");
        };
        assert!(matches!(future.await, super::Answer::RevokePlan { .. }));
    }

    /// A confirmation answered while the action slot holds another request
    /// (often only a watch heartbeat). `y` keeps it up for a second press
    /// instead of dropping the approval; `n` withdraws the plan after the
    /// action instead of refusing the withdrawal.
    #[test]
    fn a_confirmation_answered_while_the_action_slot_is_busy_keeps_its_plan() {
        let ops = CannedOps::default();
        for key in ['y', 'n'] {
            let mut app = App::new(Vec::new());
            app.show_confirmation(
                "resume manifest.toml".to_owned(),
                crate::Effect::Resume {
                    manifest: "manifest.toml".to_owned(),
                    run_id: None,
                    on: None,
                },
                Some("plan-resume".to_owned()),
                None,
                None,
            );
            let busy: super::AnswerFuture<'_> = Box::pin(future::pending());
            let mut action = Some(super::attach_ticket(
                &mut app,
                &crate::Effect::WatchHeartbeat,
                busy,
                None,
            ));
            let mut sweep = None;
            let mut revoke_queue = VecDeque::new();

            let outcome = super::apply_key(
                &mut app,
                &ops,
                &mut action,
                &mut sweep,
                &mut revoke_queue,
                crate::Key::Char(key),
            );

            assert!(matches!(outcome, super::KeyOutcome::Done));
            if key == 'y' {
                assert!(
                    matches!(app.overlay, Overlay::Confirm { .. }),
                    "{:?}",
                    app.overlay
                );
                assert_eq!(
                    app.confirmation
                        .as_ref()
                        .and_then(|confirmation| confirmation.plan_token.as_deref()),
                    Some("plan-resume")
                );
                assert!(revoke_queue.is_empty());
            } else {
                assert!(app.confirmation.is_none());
                assert_eq!(revoke_queue, ["plan-resume"]);
            }
        }
    }

    struct RevokeRecordingOps {
        canned: CannedOps,
        revoked: Arc<Mutex<Vec<String>>>,
    }

    impl FleetOps for RevokeRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<ops::SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        forward_to_canned!(cancel);

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            self.revoked.lock().unwrap().push(token.to_owned());
            Box::pin(async { Ok("revoked".to_owned()) })
        }
    }

    /// A revocation that fails retryably is sent again after its wait, until
    /// the retries run out; one that succeeds or is refused is not.
    #[test]
    fn a_failed_revocation_is_retried_after_its_wait_and_then_left_to_its_ttl() {
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(future::pending());
        let in_flight = super::attach_ticket(&mut app, &withdraw, busy, token);
        let failed = |retryable| super::Answer::RevokePlan {
            result: Err(OpsError::transport("server gone", retryable)),
            plans: None,
        };
        let succeeded = super::Answer::RevokePlan {
            result: Ok("revoked".to_owned()),
            plans: None,
        };
        assert_eq!(
            super::revocation_outcome(&in_flight, &failed(true)),
            Some(("withdrawn".to_owned(), Some(true)))
        );
        assert_eq!(
            super::revocation_outcome(&in_flight, &succeeded),
            Some(("withdrawn".to_owned(), None))
        );
        assert_eq!(
            super::revocation_outcome(&in_flight, &super::Answer::Plans(Ok(Vec::new()))),
            None
        );

        let start = std_time::Instant::now();
        let mut clock = super::RevokeRetryClock::default();
        let mut queue = VecDeque::new();
        let mut now = start;
        for delay in app::REVOKE_RETRY_DELAYS {
            clock.record(
                &mut app,
                super::revocation_outcome(&in_flight, &failed(true)),
                now,
            );
            assert!(
                app.status
                    .contains(&format!("retrying in {}s", delay.as_secs())),
                "{}",
                app.status
            );
            clock.release_due(
                now + delay.saturating_sub(std_time::Duration::from_millis(1)),
                &mut queue,
            );
            assert!(queue.is_empty(), "released before its wait: {queue:?}");
            now += delay;
            clock.release_due(now, &mut queue);
            assert_eq!(queue, ["withdrawn"]);
            queue.clear();
        }
        clock.record(
            &mut app,
            super::revocation_outcome(&in_flight, &failed(true)),
            now,
        );
        assert!(app.status.contains("expires on its own"), "{}", app.status);
        clock.release_due(now + std_time::Duration::from_secs(3_600), &mut queue);
        assert!(queue.is_empty(), "retried past its bound: {queue:?}");

        // Not retryable: left to the TTL at once. Success: forgotten.
        clock.record(&mut app, Some(("refused".to_owned(), Some(false))), now);
        clock.record(&mut app, Some(("retry".to_owned(), Some(true))), now);
        clock.record(&mut app, Some(("ok".to_owned(), Some(true))), now);
        clock.record(&mut app, Some(("ok".to_owned(), None)), now);
        let mut left = clock.take_all();
        left.sort();
        assert_eq!(left, ["retry"]);
    }

    /// Leaving the cockpit sends the revocation it was waiting on and every
    /// one still queued behind it, rather than dropping them with the loop.
    #[tokio::test]
    async fn leaving_resends_the_inflight_revocation_and_drains_the_queue() {
        let revoked = Arc::new(Mutex::new(Vec::new()));
        let ops = RevokeRecordingOps {
            canned: CannedOps::default(),
            revoked: Arc::clone(&revoked),
        };
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(future::pending());
        let mut action = Some(super::attach_ticket(&mut app, &withdraw, busy, token));
        let mut sweep = None;
        let mut revoke_queue =
            VecDeque::from(["queued-a".to_owned(), "queued-b".to_owned()]);

        super::leave(&mut app, &ops, &mut action, &mut sweep, &mut revoke_queue).await;

        assert!(action.is_none());
        assert!(revoke_queue.is_empty());
        assert_eq!(
            revoked.lock().unwrap().as_slice(),
            ["withdrawn", "queued-a", "queued-b"]
        );
    }

    /// A waiting retry that is also in flight or already queued is sent once
    /// on the way out, not once per place it waits.
    #[tokio::test]
    async fn leaving_sends_each_waiting_revocation_once() {
        let revoked = Arc::new(Mutex::new(Vec::new()));
        let ops = RevokeRecordingOps {
            canned: CannedOps::default(),
            revoked: Arc::clone(&revoked),
        };
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(future::pending());
        let mut action = Some(super::attach_ticket(&mut app, &withdraw, busy, token));
        let mut sweep = None;
        let mut revoke_queue =
            VecDeque::from(["queued", "withdrawn", "queued"].map(str::to_owned));

        super::leave(&mut app, &ops, &mut action, &mut sweep, &mut revoke_queue).await;

        assert_eq!(revoked.lock().unwrap().as_slice(), ["withdrawn", "queued"]);
    }

    #[test]
    fn a_delayed_run_plan_preserves_context_after_form_edits() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.run_cwd = "/tmp/edited".to_owned();
        app.run_env = "OTHER".to_owned();
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            super::Answer::Run {
                result: Ok(ops::RunAnswer::NeedsConfirmation {
                    token: "held-token".to_owned(),
                    expires_at: 4_000_000_000,
                    summary: "held run".to_owned(),
                }),
                host_set: "h1,h2,h3".to_owned(),
                command: vec!["true".to_owned()],
                cwd: Some("/tmp/original".to_owned()),
                env: vec!["PATH".to_owned()],
                outcomes: Vec::new(),
            },
        );
        assert_eq!(
            app.on_key(crate::Key::Char('y')),
            crate::Effect::ConfirmRun {
                host_set: "h1,h2,h3".to_owned(),
                command: vec!["true".to_owned()],
                cwd: Some("/tmp/original".to_owned()),
                env: vec!["PATH".to_owned()],
                plan_token: "held-token".to_owned(),
            }
        );
    }

    /// A completed mutation remains visible even when the operator moved the
    /// result cursor while it was running. Its target is carried by the
    /// mutation itself; only a read snapshot needs the old selection.
    #[tokio::test]
    async fn a_completed_mutation_is_not_lost_after_cursor_move() {
        let ops = CannedOps {
            run: vec![RunRow {
                hosts: "edge".to_owned(),
                exit: Some(0),
                output: "ok".to_owned(),
            }],
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        let Some(mut in_flight) = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Run {
                host_set: "edge".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        ) else {
            panic!("run should yield a future")
        };
        app.result_cursor = 1;
        let answer = in_flight.future.as_mut().await;
        super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            answer,
        );
        assert_eq!(app.run_results.len(), 1);
        assert_eq!(
            app.status,
            "1 host(s): 1 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
        );
    }

    #[tokio::test]
    async fn a_plan_arriving_after_selection_change_returns_its_token_for_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        let in_flight = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Wake {
                host: "work-1".to_owned(),
            },
        )
        .expect("wake preview starts");
        app.view = View::Config;
        let answer = super::Answer::Wake {
            result: Ok(Gated::Plan(Plan {
                token: "stale-wake-plan".to_owned(),
                expires_at: u64::MAX,
                action: "wake".to_owned(),
                run_id: None,
                summary: "wake a host".to_owned(),
                hosts: vec!["work-1".to_owned()],
                next_step: "confirm".to_owned(),
                jobs: None,
                request: WakeRequest::new("work-1"),
            })),
        };

        let token = super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            answer,
        );
        assert_eq!(token.first().map(String::as_str), Some("stale-wake-plan"));
        assert!(app.confirmation.is_none());

        let revoke = crate::Effect::RevokePlan {
            token: token.into_iter().next().expect("orphan token"),
        };
        let future = super::start(&mut app, &ops, revoke).expect("revocation starts");
        assert!(matches!(future.await, super::Answer::RevokePlan { .. }));
    }

    /// An approved wake that fails before the server spends its approval
    /// returns that approval for revocation, through the real request path.
    #[tokio::test]
    async fn a_failed_approved_wake_returns_its_approval_for_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut wake = WakeRequest::new("work-1");
        wake.plan_token = Some("wake-plan".to_owned());
        app.set_pending_plan(PendingPlan::Wake(wake));
        let in_flight = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Wake {
                host: "work-1".to_owned(),
            },
        )
        .expect("approved wake starts");
        assert_eq!(in_flight.approved_plan_token.as_deref(), Some("wake-plan"));

        let tokens = super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            super::Answer::Wake {
                result: Err(OpsError::refused("relay unreachable")),
            },
        );
        assert_eq!(tokens, ["wake-plan"]);
    }

    #[test]
    fn native_host_detail_answer_uses_latest_fleet_memory_before_capabilities() {
        let mut sample = HostSample {
            host: "dgx-queue-01".to_owned(),
            ..HostSample::default()
        };
        sample.gpus = vec![GpuSample {
            index: 0,
            name: "NVIDIA A100".to_owned(),
            memory_total_mb: Some(8192),
            memory_used_mb: Some(4096),
            memory: None,
            utilization_pct: 0,
            utilization_unknown: false,
            temperature_c: 40,
            temperature_unknown: false,
            uuid: None,
        }];
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample]);
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::HostDetail {
                host: "dgx-queue-01".to_owned(),
                result: Ok(vec![("jobs".to_owned(), "Supported".to_owned())]),
            },
        );
        let Overlay::Detail { body, .. } = app.overlay else {
            panic!("host detail answer did not open a detail overlay");
        };
        assert_eq!(body[0], "latest Fleet sample");
        assert_eq!(body[1], "gpu0 memory  4/8GiB");
        assert!(body[2].starts_with("jobs"), "{body:?}");
    }

    #[test]
    fn failed_string_mutations_do_not_advance_the_generation() {
        let mut app = App::new(Vec::new());
        let revoke = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
        assert!(!super::mutation_completed(
            &revoke,
            &super::Answer::RevokePlan {
                result: Err("revoke refused".into()),
                plans: None,
            }
        ));
        assert!(app.finish_request(&revoke, RequestCompletion::Unchanged));

        let write = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
        assert!(!super::mutation_completed(
            &write,
            &super::Answer::WriteHost(Err("write refused".into()))
        ));
        assert!(app.finish_request(&write, RequestCompletion::Unchanged));
        assert_eq!(app.request_state.mutation_generation(), 0);
    }

    /// A yank and a confirmation are over when `start` returns.
    #[test]
    fn an_effect_with_no_wait_returns_no_future() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        assert!(super::start(&mut app, &ops, crate::Effect::None).is_none());
        let confirm = crate::Effect::Confirm {
            plan: "run x on 5 host(s)".to_owned(),
            then: Box::new(crate::Effect::None),
        };
        assert!(super::start(&mut app, &ops, confirm).is_none());
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));
    }

    /// A log chunk that arrives for a job no longer being looked at is dropped.
    ///
    /// The sweep is started against one job and the operator opens another
    /// before it lands. Splicing the old job's bytes onto the new one's pane
    /// renders a log that never existed.
    #[test]
    fn a_late_log_chunk_for_another_job_is_dropped() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.log_job = Some("sd-2".to_owned());
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Logs {
                job: "sd-1".to_owned(),
                result: Ok(LogChunk {
                    text: "from the other job\n".to_owned(),
                    next_offset: 19,
                    generation: 0,
                }),
            },
        );
        assert!(app.log_text.is_empty(), "{:?}", app.log_text);
        assert_eq!(app.log_offset, 0);
        let _ = View::Logs;
    }

    #[test]
    fn a_log_answer_for_the_open_job_advances_the_displayed_log() {
        let mut app = App::new(Vec::new());
        app.view = View::Logs;
        app.log_job = Some("sd-current".to_owned());
        let text = "first line\nsecond line\n";
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::Logs {
                job: "sd-current".to_owned(),
                result: Ok(LogChunk {
                    text: text.to_owned(),
                    next_offset: text.len() as u64,
                    generation: 0,
                }),
            },
        );
        assert_eq!(app.log_text.as_str(), text);
        assert_eq!(app.log_offset, text.len() as u64);
    }

    #[test]
    fn run_confirmation_keeps_the_remote_expiry() {
        let mut app = App::new(Vec::new());
        app.now_ms = Some(40_000);
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::Run {
                result: Ok(RunAnswer::NeedsConfirmation {
                    token: "run-approval".to_owned(),
                    expires_at: 40,
                    summary: "run uptime".to_owned(),
                }),
                host_set: "@all".to_owned(),
                command: vec!["uptime".to_owned()],
                cwd: None,
                env: Vec::new(),
                outcomes: Vec::new(),
            },
        );
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));
        assert_eq!(
            app.on_key(crate::Key::Char('y')),
            crate::Effect::RevokePlan {
                token: "run-approval".to_owned(),
            }
        );
    }

    #[test]
    fn cancel_confirmation_keeps_its_token_and_expires_before_execution() {
        let mut app = App::new(Vec::new());
        let mut request = CancelRequest::new("sd-current");
        request.plan_only = true;
        app.now_ms = Some(40_000);
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::Cancel {
                result: Ok(Gated::Plan(Plan {
                    token: "cancel-approval".to_owned(),
                    expires_at: 40,
                    action: "job_cancel".to_owned(),
                    summary: "cancel sd-current".to_owned(),
                    hosts: vec!["host-a".to_owned()],
                    next_step: "press y".to_owned(),
                    jobs: None,
                    run_id: None,
                    request,
                })),
                jobs: None,
            },
        );
        let Some(PendingPlan::Cancel(request)) = &app.pending_plan else {
            panic!("expected cancel plan");
        };
        assert_eq!(request.plan_token.as_deref(), Some("cancel-approval"));
        assert!(!request.plan_only);
        assert_eq!(
            app.on_key(crate::Key::Char('y')),
            crate::Effect::RevokePlan {
                token: "cancel-approval".to_owned(),
            }
        );
    }

    #[test]
    fn submit_plan_retains_its_nonempty_token_and_expiry() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Submit {
                result: Ok(Gated::Plan(Plan {
                    token: "submit-plan".to_owned(),
                    expires_at: 40,
                    action: "submit".to_owned(),
                    summary: "submit manifest".to_owned(),
                    hosts: vec!["edge".to_owned()],
                    next_step: "press y".to_owned(),
                    jobs: None,
                    run_id: None,
                    request: SubmitRequest::text("manifest", "idempotency"),
                })),
            },
        );
        assert_eq!(app.submit_plan_token.as_deref(), Some("submit-plan"));
        assert_eq!(app.submit_plan_expires_at, Some(40));
        assert_eq!(
            app.confirmation.as_ref().and_then(|meta| meta.expires_at),
            Some(40)
        );
        assert!(matches!(app.pending_plan, Some(PendingPlan::Submit(_))));
    }

    #[test]
    fn a_stale_repeek_is_dropped_but_an_explicit_peek_is_applied() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.last_peek = Some(("edge".to_owned(), "current".to_owned(), Backend::Tmux));
        let mut fresh = Freshness::default();

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Peek {
                host: "edge".to_owned(),
                session: "old".to_owned(),
                backend: Backend::Tmux,
                refresh: true,
                result: Ok("stale pane".to_owned()),
            },
        );
        assert!(!matches!(app.overlay, Overlay::Detail { .. }));
        assert_eq!(
            app.last_peek,
            Some(("edge".to_owned(), "current".to_owned(), Backend::Tmux))
        );

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Peek {
                host: "edge".to_owned(),
                session: "old".to_owned(),
                backend: Backend::Tmux,
                refresh: false,
                result: Ok("selected pane".to_owned()),
            },
        );
        assert!(matches!(app.overlay, Overlay::Detail { .. }));
        assert_eq!(
            app.last_peek,
            Some(("edge".to_owned(), "old".to_owned(), Backend::Tmux))
        );
    }

    #[test]
    fn watch_control_answers_change_only_the_matching_operation() {
        let mut app = App::new(Vec::new());
        app.watch_operation = Some("watch-current".to_owned());
        app.watch_kind = Some(WatchKind::Gang);
        app.watch_lifecycle = Some(WatchLifecycle::Running);

        absorb_watch_heartbeat_for_test(&mut app, "watch-old");
        assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Running));
        assert_ne!(app.status, "watch heartbeat: completed (17s lease)");

        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchStatus(Ok(WatchStatus {
                operation_id: "watch-old".to_owned(),
                kind: WatchKind::Sync,
                lifecycle: WatchLifecycle::Completed,
                lease_secs: Some(17),
                error: None,
                snapshot: None,
                events: Vec::new(),
                dropped_events: 0,
            })),
        );
        assert_eq!(app.watch_kind, Some(WatchKind::Gang));
        assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Running));

        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchStop(Ok(ops::WatchStopped {
                operation_id: "watch-old".to_owned(),
                lifecycle: WatchLifecycle::Completed,
                detached: false,
                summary: "old watch stopped".to_owned(),
            })),
        );
        assert_eq!(app.watch_operation.as_deref(), Some("watch-current"));
        assert_eq!(app.watch_kind, Some(WatchKind::Gang));

        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchHeartbeat(Ok(ops::WatchHeartbeat {
                operation_id: "watch-current".to_owned(),
                lifecycle: WatchLifecycle::Completed,
                lease_secs: 17,
            })),
        );
        assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Completed));
        assert_eq!(app.status, "watch heartbeat: completed (17s lease)");

        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchStop(Ok(ops::WatchStopped {
                operation_id: "watch-current".to_owned(),
                lifecycle: WatchLifecycle::Completed,
                detached: false,
                summary: "watch finished".to_owned(),
            })),
        );
        assert_eq!(app.watch_operation, None);
        assert_eq!(app.watch_kind, None);
        assert_eq!(app.status, "watch finished");
    }

    #[test]
    fn starting_a_sync_watch_records_its_profile_lifecycle() {
        let mut app = App::new(Vec::new());
        app.profiles = vec![ops::SyncRow {
            name: "nightly".to_owned(),
            direction: "push".to_owned(),
            host_set: "@all".to_owned(),
        }];
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::WatchStart {
                result: Ok(WatchStartAnswer::Started(ops::WatchStarted {
                    operation_id: "watch-sync".to_owned(),
                    kind: WatchKind::Sync,
                    lifecycle: WatchLifecycle::Running,
                    summary: "watching nightly".to_owned(),
                    snapshot: None,
                    lease_secs: 30,
                })),
            },
        );
        assert_eq!(app.watch_operation.as_deref(), Some("watch-sync"));
        assert_eq!(app.watch_kind, Some(WatchKind::Sync));
        assert_eq!(
            app.sync_state.get("nightly").map(String::as_str),
            Some("watch running")
        );
        assert_eq!(app.status, "watch started: running");

        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::WatchStatus(Ok(WatchStatus {
                operation_id: "watch-sync".to_owned(),
                kind: WatchKind::Sync,
                lifecycle: WatchLifecycle::Completed,
                lease_secs: None,
                error: None,
                snapshot: None,
                events: Vec::new(),
                dropped_events: 0,
            })),
        );
        assert_eq!(
            app.sync_state.get("nightly").map(String::as_str),
            Some("watch completed")
        );
        assert_eq!(app.status, "watch completed");
    }

    fn absorb_watch_heartbeat_for_test(app: &mut App, operation_id: &str) {
        absorb(
            app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::WatchHeartbeat(Ok(ops::WatchHeartbeat {
                operation_id: operation_id.to_owned(),
                lifecycle: WatchLifecycle::Completed,
                lease_secs: 17,
            })),
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn simple_answers_update_their_view_state_and_status() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        let host = HostSample {
            host: "edge".to_owned(),
            reachable: true,
            ..HostSample::default()
        };
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Fleet(Ok(vec![host]), BTreeMap::new()),
        );
        assert_eq!(app.hosts.len(), 1);
        assert_eq!(app.status, "1 host(s), all reachable");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Sessions(Ok(ops::SessionListing::from(Listing::complete(vec![
                ops::SessionRow {
                    host: "edge".to_owned(),
                    name: "main".to_owned(),
                    backend: "tmux".to_owned(),
                    exited: false,
                },
            ])))),
        );
        assert_eq!(app.sessions.len(), 1);
        assert!(app.status.contains("1 session(s)"), "{}", app.status);

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Ping(Ok("pong".to_owned())),
        );
        assert_eq!(app.status, "pong");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::WriteHost(Ok("host proposal written".to_owned())),
        );
        assert_eq!(app.status, "host proposal written");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::IdleGpus(Ok(BTreeMap::from([("edge".to_owned(), 2)]))),
        );
        assert_eq!(app.idle_gpus.get("edge"), Some(&2));
        assert_eq!(app.status, "2 idle card(s) on 1 host(s)");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Ledger(Ok(ops::Counted::complete(vec![ops::LedgerRow {
                key: "study".to_owned(),
                jobs: 3,
                slot_hours: 1.5,
            }]))),
        );
        assert_eq!(app.ledger.len(), 1);
        assert!(app.status.contains("1 manifest(s) in the ledger"));

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Checks(Ok(vec![ops::CheckRow {
                name: "inventory".to_owned(),
                verdict: "warn".to_owned(),
                detail: "stale".to_owned(),
            }])),
        );
        assert_eq!(app.checks.len(), 1);
        assert_eq!(app.status, "1 check(s) want attention");
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Checks(Ok(vec![ops::CheckRow {
                name: "inventory".to_owned(),
                verdict: "ok".to_owned(),
                detail: "valid".to_owned(),
            }])),
        );
        assert_eq!(app.status, "every check passed");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::FreeSlots(Ok(BTreeMap::from([
                (
                    "edge".to_owned(),
                    ops::CapacityRow {
                        free: 2,
                        capacity_policy: None,
                    },
                ),
                (
                    "nova".to_owned(),
                    ops::CapacityRow {
                        free: 3,
                        capacity_policy: None,
                    },
                ),
            ]))),
        );
        assert_eq!(app.free_slots.len(), 2);
        assert_eq!(app.status, "5 slot(s) free across the fleet");

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::JobDetail(Box::new(Ok(ops::JobDetail {
                id: "sd-1".to_owned(),
                host: "edge".to_owned(),
                status: "completed".to_owned(),
                ..ops::JobDetail::default()
            }))),
        );
        let Overlay::Detail { title, body } = &app.overlay else {
            panic!("job detail answer did not open a detail overlay")
        };
        assert!(title.contains("sd-1"), "{title}");
        assert!(
            body.iter().any(|line| line.contains("completed")),
            "{body:?}"
        );

        let history_row = ops::HistoryRow {
            at: "now".to_owned(),
            action: "submit".to_owned(),
            on: "@all".to_owned(),
            argv: vec!["manifest.toml".to_owned()],
            plan_only: false,
        };
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::History(Ok(ops::Counted::complete(vec![history_row]))),
        );
        assert_eq!(app.history.len(), 1);
        assert!(app.status.contains("1 record(s) of history"));

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Sync {
                result: Err("sync refused".into()),
            },
        );
        assert_eq!(app.failure.as_deref(), Some("sync refused"));

        let mut sync_request = ops::SyncRequest::new("profile");
        sync_request.plan_only = true;
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Sync {
                result: Ok(ops::Gated::Plan(ops::Plan {
                    token: "sync-plan".to_owned(),
                    expires_at: 30,
                    action: "sync".to_owned(),
                    summary: "sync profile".to_owned(),
                    hosts: vec!["edge".to_owned()],
                    next_step: "press y".to_owned(),
                    jobs: None,
                    run_id: None,
                    request: sync_request,
                })),
            },
        );
        let Some(PendingPlan::Sync(request)) = app.pending_plan.as_ref() else {
            panic!("sync preview did not retain its typed request")
        };
        assert!(!request.plan_only);
        assert_eq!(request.plan_token.as_deref(), Some("sync-plan"));
        assert_eq!(
            app.confirmation.as_ref().and_then(|meta| meta.expires_at),
            Some(30)
        );
        assert!(matches!(app.overlay, Overlay::Confirm { .. }));

        let plan = ops::PlanRow {
            token: "plan-1".to_owned(),
            action: "submit".to_owned(),
            summary: "submit study".to_owned(),
            expires_in: 30,
        };
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Plans(Ok(vec![plan.clone()])),
        );
        assert_eq!(app.config_plans, vec![plan.clone()]);

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::RevokePlan {
                result: Ok("plan revoked".to_owned()),
                plans: Some(Vec::new()),
            },
        );
        assert_eq!(app.status, "plan revoked");
        assert!(app.config_plans.is_empty());

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::ProposeHost {
                alias: "new-host".to_owned(),
                result: Ok("HostName new-host".to_owned()),
            },
        );
        let Overlay::Confirm { plan, then } = &app.overlay else {
            panic!("host proposal did not open a confirmation")
        };
        assert!(plan.contains("new-host"), "{plan}");
        assert!(matches!(**then, crate::Effect::WriteHost { .. }));
    }

    #[tokio::test]
    async fn a_watch_preview_starts_under_a_fresh_control_identity() {
        use crate::ops::WatchControlId;

        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.session_nonce = "feedfacefeedface".to_owned();

        let in_flight = start_fenced(
            &mut app,
            &ops,
            &crate::Effect::WatchStart {
                profile: "profile".to_owned(),
                on: None,
                plan: true,
            },
        )
        .expect("a watch preview is a request");

        assert_eq!(
            app.watch_control_id,
            Some(WatchControlId::try_new("tui-watch-feedfacefeedface").unwrap())
        );
        assert!(matches!(in_flight.future.await, Answer::WatchStart { .. }));
    }

    #[test]
    fn e_in_the_submit_picker_opens_the_selected_manifest_in_place() {
        let mut app = App::new(Vec::new());
        app.overlay = Overlay::Submit;
        app.manifests = vec!["first.toml".to_owned(), "second.toml".to_owned()];
        app.manifest_cursor = 1;

        assert_eq!(
            app.on_key(crate::Key::Char('e')),
            crate::Effect::Exec {
                what: crate::ExecTarget::EditManifest {
                    path: "second.toml".to_owned(),
                },
                how: crate::Placement::InPlace,
            }
        );
    }
}

/// On a private pseudo-terminal.
///
/// The test binary runs itself again in a new session (`setsid`) whose
/// standard streams are a fresh PTY's slave side, so crossterm switches that
/// PTY into raw mode; the terminal running the tests is never touched. The
/// child fails a setup step after raw mode is on, or panics after hiding the
/// cursor; the parent reads everything written to the PTY and its line
/// discipline afterwards.
#[cfg(all(test, feature = "native", target_os = "linux"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::exit)]
mod terminal_lifecycle_tests {
    use super::{Screen, TerminalGuard, restore_terminal_on_panic};
    use ratatui::backend::CrosstermBackend;
    use crate::ops::{
        CancelAnswer, CancelRequest, FleetOps, JobRow, Listing, LogChunk, OpsError, OpsFuture,
        RunAnswer, SyncRow,
    };
    use rustix::termios::{LocalModes, isatty, tcgetattr};
    use std::io::Read as _;
    use std::os::fd::OwnedFd;
    use std::process::{Command, Stdio};
use crate::runtime as spacedeck_tui_runtime;
use ratatui::crossterm::cursor::Hide;
use ratatui::crossterm::event;
use ratatui::crossterm::terminal;
use ratatui::crossterm::terminal::EnterAlternateScreen;
use rustix::fs as rustix_fs;
use spacedeck::inventory;
use spacedeck::telemetry::HostSample;
use std::any::Any;
use std::env;
use std::fs;
use std::fs::File;
use std::io;
use std::io::ErrorKind;
use std::mem;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::process;
use std::sync::mpsc;
use std::sync::mpsc::RecvTimeoutError;
use std::thread;
use std::thread::JoinHandle;
use std::time;
use std::time::SystemTime;
use tokio::runtime;
use tokio::time as tokio_time;

    const ENTER_SCREEN: &[u8] = b"\x1b[?1049h";
    const LEAVE_SCREEN: &[u8] = b"\x1b[?1049l";
    const HIDE_CURSOR: &[u8] = b"\x1b[?25l";
    const SHOW_CURSOR: &[u8] = b"\x1b[?25h";
    const RAW_ON: &str = "child: raw mode on";
    const EVENT_LOOP_READY: &str = "child: event loop ready";
    const PANIC: &str = "injected panic after hiding the cursor";

    struct ReadyOps;

    impl FleetOps for ReadyOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            use std::io::Write as _;
            let modes = tcgetattr(io::stdin()).unwrap().local_modes;
            assert!(
                !modes.contains(LocalModes::ICANON) && !modes.contains(LocalModes::ECHO),
                "the event loop starts after raw mode is enabled: {modes:?}"
            );
            println!("{RAW_ON}");
            println!("{EVENT_LOOP_READY}");
            io::stdout().flush().unwrap();
            Box::pin(async { Ok(Vec::new()) })
        }

        fn jobs(&self, _all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            Box::pin(async { Ok(Listing::complete(Vec::new())) })
        }

        fn logs<'a>(
            &'a self,
            _job: &'a str,
            _offset: u64,
            _stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            Box::pin(async { Err(OpsError::unsupported("unused PTY fixture operation")) })
        }

        fn sync_profiles(&self) -> Vec<SyncRow> {
            Vec::new()
        }

        fn run<'a>(
            &'a self,
            _host_set: &'a str,
            _command: &'a [String],
            _cwd: Option<&'a str>,
            _env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            Box::pin(async { Err(OpsError::unsupported("unused PTY fixture operation")) })
        }

        fn cancel<'a>(
            &'a self,
            _request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            Box::pin(async { Err(OpsError::unsupported("unused PTY fixture operation")) })
        }

        fn ssh_target(&self, _host: &str) -> Option<String> {
            None
        }
    }

    /// The child's side. In the ordinary suite the switch is unset and this
    /// returns at once.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn pty_child() {
        let Ok(mode) = env::var("SPACEDECK_TUI_PTY_CHILD") else {
            return;
        };
        // crossterm falls back to `/dev/tty` when stdin is no terminal; the
        // child refuses to go on rather than reach for any terminal but the
        // PTY it was given.
        assert!(
            isatty(io::stdin()),
            "the child's stdin must be the PTY"
        );
        let raw_on = || {
            let modes = tcgetattr(io::stdin()).unwrap().local_modes;
            if !modes.contains(LocalModes::ICANON) && !modes.contains(LocalModes::ECHO) {
                println!("{RAW_ON}");
            }
        };
        restore_terminal_on_panic();
        if let Ok(marker) = env::var("SPACEDECK_TUI_RESTORE_MARKER")
            && !marker.is_empty()
        {
            panic::set_hook(Box::new(move |info| {
                let _ = super::restore_terminal();
                let _ = fs::write(&marker, format!("restore attempted after panic: {info}"));
                process::exit(0);
            }));
        }
        match mode.as_str() {
            "setup-error" => {
                let entered = TerminalGuard::enter_with(|| {
                    raw_on();
                    ratatui::crossterm::execute!(
                        io::stdout(),
                        EnterAlternateScreen
                    )?;
                    Err(io::Error::other("injected setup failure"))
                });
                assert!(entered.is_err(), "the injected failure is returned");
            }
            "panic" | "panic-unguarded" => {
                let guard = TerminalGuard::enter().unwrap();
                raw_on();
                ratatui::crossterm::execute!(io::stdout(), Hide).unwrap();
                if mode == "panic-unguarded" {
                    // Nothing unwinds past the guard, as under `panic =
                    // "abort"` or in a thread that never reaches it: only the
                    // hook can restore the terminal.
                    mem::forget(guard);
                }
                panic!("{PANIC}");
            }
            "burst" => {
                terminal::enable_raw_mode().unwrap();
                println!("{EVENT_LOOP_READY}");
                let (_input, mut events) = super::TerminalInput::start().unwrap();
                let runtime = runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let mut keys = Vec::new();
                while keys.len() < 2 {
                    if let Some(super::InputEvent::Event(event::Event::Key(key))) =
                        runtime.block_on(events.recv())
                    {
                        keys.push(key.code);
                    }
                }
                thread::sleep(time::Duration::from_millis(250));
                assert!(
                    events.try_recv().is_err(),
                    "an extra terminal event was queued"
                );
                assert_eq!(
                    keys,
                    [
                        event::KeyCode::Char('a'),
                        event::KeyCode::Char('b')
                    ]
                );
                terminal::disable_raw_mode().unwrap();
                println!("BURST_OK");
            }
            "pause" => {
                terminal::enable_raw_mode().unwrap();
                let (input, mut events) = super::TerminalInput::start().unwrap();
                input.pause();
                println!("{EVENT_LOOP_READY}");
                thread::sleep(time::Duration::from_millis(300));
                assert!(events.try_recv().is_err(), "a paused reader took a key");
                input.resume();
                let runtime = runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let bound = time::Duration::from_secs(5);
                let resumed = runtime
                    .block_on(async { tokio_time::timeout(bound, events.recv()).await })
                    .expect("the resumed reader delivers the waiting key");
                assert!(matches!(
                    resumed,
                    Some(super::InputEvent::Event(event::Event::Key(key)))
                        if key.code == event::KeyCode::Char('a')
                ));
                drop(input);
                let closed = runtime
                    .block_on(async { tokio_time::timeout(bound, events.recv()).await })
                    .expect("dropping the input ends its reader");
                assert!(closed.is_none());
                terminal::disable_raw_mode().unwrap();
                println!("PAUSE_OK");
            }
            "signal" | "hangup" => {
                if let Ok(marker) = env::var("SPACEDECK_TUI_RESTORE_MARKER")
                    && !marker.is_empty()
                {
                    fs::write(&marker, "started").unwrap();
                }
                let runtime = runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                #[expect(clippy::disallowed_methods, reason = "the fixture must clean up even when the checked code panics")]
                let result = panic::catch_unwind(AssertUnwindSafe(|| {
                    runtime.block_on(spacedeck_tui_runtime::run(
                        Box::new(ReadyOps),
                        crate::Placement::Suspend,
                        inventory::Theme::default(),
                    ))
                }));
                if let Ok(marker) = env::var("SPACEDECK_TUI_RESTORE_MARKER")
                    && !marker.is_empty()
                {
                    let result = match &result {
                        Ok(Ok(())) => "restore attempted and completed".to_owned(),
                        Ok(Err(error)) => format!("restore attempted; run returned: {error}"),
                        Err(payload) => format!("panic: {}", panic_text(payload.as_ref())),
                    };
                    fs::write(marker, result).unwrap();
                }
                if mode == "hangup" {
                    process::exit(0);
                }
                result.unwrap().unwrap();
            }
            "reclaim" => {
                // A foreground program (an editor, a shell) ran between
                // `release` and `reclaim`; the cockpit must take raw mode and
                // the alternate screen back, not merely return Ok.
                let mut screen = ratatui::Terminal::new(CrosstermBackend::new(io::stdout())).unwrap();
                terminal::enable_raw_mode().unwrap();
                Screen::release(&mut screen).unwrap();
                let modes = tcgetattr(io::stdin()).unwrap().local_modes;
                assert!(modes.contains(LocalModes::ICANON), "release left raw mode on");
                Screen::reclaim(&mut screen).unwrap();
                raw_on();
                super::restore_terminal().unwrap();
            }
            other => panic!("unknown child mode {other:?}"),
        }
    }

    struct Outcome {
        code: Option<i32>,
        signal: Option<i32>,
        output: Vec<u8>,
        modes: LocalModes,
        restore_result: Option<String>,
    }

    fn open_pty() -> (OwnedFd, OwnedFd) {
        use rustix::fs::{Mode, OFlags};
        use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
        let master =
            openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).unwrap();
        grantpt(&master).unwrap();
        unlockpt(&master).unwrap();
        let name = ptsname(&master, Vec::new()).unwrap();
        let slave = rustix_fs::open(
            name.as_c_str(),
            OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .unwrap();
        (master, slave)
    }

    type PtyReader = (
        JoinHandle<Vec<u8>>,
        Option<mpsc::Receiver<Vec<u8>>>,
        mpsc::Sender<()>,
    );

    fn spawn_pty_reader(master: OwnedFd, stream: bool) -> PtyReader {
        use rustix::fs::{OFlags, fcntl_setfl};
        fcntl_setfl(&master, OFlags::NONBLOCK).unwrap();
        let mut master = File::from(master);
        let (output_tx, output_rx) = mpsc::channel();
        let (close_tx, close_rx) = mpsc::channel();
        let output_tx = stream.then_some(output_tx);
        let reader = thread::spawn(move || {
            let mut output = Vec::new();
            let mut chunk = [0; 4096];
            // Ends in EIO once every slave descriptor is closed.
            loop {
                if close_rx.try_recv().is_ok() {
                    break;
                }
                match master.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(count) => {
                        output.extend_from_slice(&chunk[..count]);
                        if let Some(output_tx) = &output_tx
                            && output_tx.send(chunk[..count].to_vec()).is_err()
                        {
                            break;
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
            output
        });
        (reader, stream.then_some(output_rx), close_tx)
    }

    #[allow(clippy::too_many_lines)]
    fn run_child(mode: &str, signal: Option<&str>) -> Outcome {
        let (master, slave) = open_pty();
        // `try_clone` keeps close-on-exec: a copy inherited by the child would
        // hold the master open and the PTY could never hang up.
        let mut master_writer = File::from(master.try_clone().unwrap());
        let cooked = tcgetattr(&slave).unwrap().local_modes;
        assert!(
            cooked.contains(LocalModes::ICANON | LocalModes::ECHO),
            "a fresh PTY starts cooked: {cooked:?}"
        );
        // Drain while the child runs: a PTY buffers only a few KiB, and a
        // child blocked on a full one would never exit.
        let (reader, output_rx, close_master) = spawn_pty_reader(
            master,
            signal.is_some() || matches!(mode, "hangup" | "burst" | "pause" | "reclaim"),
        );
        let test_module = module_path!()
            .strip_prefix(concat!(env!("CARGO_CRATE_NAME"), "::"))
            .expect("module path starts with the crate name");
        let child_test = format!("{test_module}::pty_child");
        let restore_marker = (mode == "hangup").then(|| {
            env::temp_dir().join(format!(
                "spacedeck-tui-restore-{}-{}",
                process::id(),
                SystemTime::now()
                    .duration_since(time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ))
        });
        let mut child = Command::new("setsid")
            .arg("--wait")
            .arg(env::current_exe().unwrap())
            .arg("--exact")
            .arg(child_test)
            .args(["--nocapture", "--test-threads=1"])
            .env("SPACEDECK_TUI_PTY_CHILD", mode)
            .env(
                "SPACEDECK_TUI_RESTORE_MARKER",
                restore_marker
                    .as_ref()
                    .map_or_else(String::new, |path| path.display().to_string()),
            )
            .env("RUST_BACKTRACE", "0")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn()
            .expect("setsid starts the child");
        let deadline = time::Instant::now() + time::Duration::from_secs(60);
        let mut observed = Vec::new();
        if signal.is_some() || matches!(mode, "hangup" | "burst" | "pause") {
            let output_rx = output_rx.as_ref().expect("signal runs stream PTY output");
            let ready = loop {
                if time::Instant::now() > deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("the {mode} child did not reach the event loop");
                }
                match output_rx.recv_timeout(time::Duration::from_millis(20)) {
                    Ok(bytes) => {
                        observed.extend_from_slice(&bytes);
                        if find(&observed, EVENT_LOOP_READY.as_bytes(), 0).is_some() {
                            break true;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => break false,
                }
                if child.try_wait().unwrap().is_some() {
                    break false;
                }
            };
            assert!(
                ready,
                "{mode}: no event-loop readiness marker: {observed:?}"
            );
            if let Some(signal) = signal {
                let status = Command::new("kill")
                    .arg(format!("-{signal}"))
                    .arg(child.id().to_string())
                    .status()
                    .expect("kill utility is available");
                if !status.success() {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("could not send SIG{signal} to child PID");
                }
            }
            if mode == "burst" {
                use std::io::Write as _;
                master_writer.write_all(b"ab").unwrap();
                master_writer.flush().unwrap();
            }
            if mode == "pause" {
                use std::io::Write as _;
                master_writer.write_all(b"a").unwrap();
                master_writer.flush().unwrap();
            }
        }
        if mode == "reclaim" {
            // Clearing the reclaimed screen asks the terminal where its
            // cursor is; answer the way a terminal would.
            use std::io::Write as _;
            let output_rx = output_rx.as_ref().expect("reclaim streams PTY output");
            while find(&observed, b"\x1b[6n", 0).is_none() {
                if time::Instant::now() > deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("the reclaim child never asked for the cursor position");
                }
                match output_rx.recv_timeout(time::Duration::from_millis(20)) {
                    Ok(bytes) => observed.extend_from_slice(&bytes),
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => {
                        panic!("the reclaim child closed the PTY: {observed:?}")
                    }
                }
            }
            master_writer.write_all(b"\x1b[1;1R").unwrap();
            master_writer.flush().unwrap();
        }
        if mode == "hangup" {
            // Past the first frames: the idle cockpit is what must notice.
            thread::sleep(time::Duration::from_millis(500));
            // The duplicate must go too: a PTY hangs up only when its last
            // master descriptor closes.
            drop(master_writer);
            close_master.send(()).unwrap();
        }
        let exit_deadline = time::Instant::now()
            + time::Duration::from_secs(if mode == "hangup" { 2 } else { 60 });
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            let bound = if mode == "hangup" { 2 } else { 60 };
            if time::Instant::now() > exit_deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the {mode} child did not exit within {bound} s");
            }
            thread::sleep(time::Duration::from_millis(20));
        };
        let restore_result = restore_marker.as_ref().map(|path| {
            let result = fs::read_to_string(path).unwrap_or_else(|error| error.to_string());
            let _ = fs::remove_file(path);
            result
        });
        let modes = if mode == "hangup" {
            LocalModes::empty()
        } else {
            tcgetattr(&slave).unwrap().local_modes
        };
        drop(slave);
        Outcome {
            code: status.code(),
            signal: {
                use std::os::unix::process::ExitStatusExt as _;
                status.signal()
            },
            output: reader.join().unwrap(),
            modes,
            restore_result,
        }
    }

    fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
        haystack
            .get(from..)?
            .windows(needle.len())
            .position(|window| window == needle)
            .map(|at| at + from)
    }

    fn panic_text(payload: &(dyn Any + Send)) -> &str {
        payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic")
    }

    /// Raw mode was on in the child and is off again, and the screen and
    /// cursor were given back after `after`, the last thing set up.
    fn assert_restored(mode: &str, outcome: &Outcome, after: &[u8]) -> usize {
        let text = String::from_utf8_lossy(&outcome.output);
        assert!(
            text.contains(RAW_ON),
            "{mode}: raw mode never came on: {text:?}"
        );
        assert!(
            outcome
                .modes
                .contains(LocalModes::ICANON | LocalModes::ECHO),
            "{mode}: the PTY was left in raw mode: {:?}",
            outcome.modes
        );
        let entered = find(&outcome.output, ENTER_SCREEN, 0)
            .unwrap_or_else(|| panic!("{mode}: never entered the alternate screen: {text:?}"));
        let set_up = find(&outcome.output, after, entered)
            .unwrap_or_else(|| panic!("{mode}: setup did not get that far: {text:?}"));
        let left = find(&outcome.output, LEAVE_SCREEN, set_up)
            .unwrap_or_else(|| panic!("{mode}: the alternate screen was not left: {text:?}"));
        let shown = find(&outcome.output, SHOW_CURSOR, set_up)
            .unwrap_or_else(|| panic!("{mode}: the cursor was not shown: {text:?}"));
        left.max(shown)
    }

    #[test]
    fn a_setup_failure_after_raw_mode_restores_the_terminal() {
        let outcome = run_child("setup-error", None);
        assert_eq!(
            outcome.code,
            Some(0),
            "{}",
            String::from_utf8_lossy(&outcome.output)
        );
        assert_restored("setup-error", &outcome, ENTER_SCREEN);
    }

    #[test]
    fn reclaiming_after_a_foreground_program_reenters_raw_mode_and_the_alternate_screen() {
        let outcome = run_child("reclaim", None);
        let text = String::from_utf8_lossy(&outcome.output).into_owned();
        assert_eq!(outcome.code, Some(0), "{text}");
        let left = find(&outcome.output, LEAVE_SCREEN, 0)
            .unwrap_or_else(|| panic!("release never left the alternate screen: {text:?}"));
        assert!(
            find(&outcome.output, ENTER_SCREEN, left).is_some(),
            "reclaim never re-entered the alternate screen: {text:?}"
        );
        assert!(text.contains(RAW_ON), "reclaim never re-enabled raw mode: {text:?}");
    }

    #[test]
    fn a_panic_after_hiding_the_cursor_restores_the_terminal_before_reporting() {
        for mode in ["panic", "panic-unguarded"] {
            let outcome = run_child(mode, None);
            let text = String::from_utf8_lossy(&outcome.output).into_owned();
            assert_eq!(outcome.code, Some(101), "{mode}: {text}");
            let restored = assert_restored(mode, &outcome, HIDE_CURSOR);
            let reported = find(&outcome.output, PANIC.as_bytes(), 0)
                .unwrap_or_else(|| panic!("{mode}: the panic was not reported: {text:?}"));
            assert!(
                restored < reported,
                "{mode}: the panic was reported before the terminal was restored: {text:?}"
            );
        }
    }

    fn assert_external_signal_restores_terminal(signal: &str) {
        let outcome = run_child("signal", Some(signal));
        let text = String::from_utf8_lossy(&outcome.output);
        assert!(
            text.contains(RAW_ON),
            "SIG{signal}: raw mode never came on: {text:?}"
        );
        assert!(
            text.contains(EVENT_LOOP_READY),
            "SIG{signal}: event loop did not report readiness: {text:?}"
        );
        assert!(
            outcome
                .modes
                .contains(LocalModes::ICANON | LocalModes::ECHO),
            "SIG{signal}: PTY was left raw: {:?}",
            outcome.modes
        );
        let restored = assert_restored(signal, &outcome, EVENT_LOOP_READY.as_bytes());
        assert_eq!(outcome.code, Some(0), "SIG{signal}: {text:?}");
        assert_eq!(outcome.signal, None, "SIG{signal}: {text:?}");
        assert!(restored > 0, "SIG{signal}: restoration output missing");
    }

    #[test]
    fn pty_master_close_exits_without_a_signal_and_restores_raw_mode() {
        let outcome = run_child("hangup", None);
        assert_eq!(
            outcome.code,
            Some(0),
            "child result, restore marker {}: {}",
            outcome.restore_result.as_deref().unwrap_or("missing"),
            String::from_utf8_lossy(&outcome.output)
        );
        assert!(
            outcome
                .restore_result
                .as_deref()
                .is_some_and(|result| result.starts_with("restore attempted")
                    && !result.contains("after panic")),
            "terminal restore did not complete after master close: {:?}",
            outcome.restore_result
        );
    }

    #[test]
    fn pty_burst_reads_two_keys_from_one_write_without_a_third() {
        let outcome = run_child("burst", None);
        let output = String::from_utf8_lossy(&outcome.output);
        assert_eq!(outcome.code, Some(0), "{output}");
        assert!(output.contains("BURST_OK"), "{output}");
    }

    #[test]
    fn pty_pause_holds_a_key_until_resume_and_drop_ends_the_reader() {
        let outcome = run_child("pause", None);
        let output = String::from_utf8_lossy(&outcome.output);
        assert_eq!(outcome.code, Some(0), "{output}");
        assert!(output.contains("PAUSE_OK"), "{output}");
    }

    #[test]
    fn external_signal_int_restores_terminal_after_event_loop_starts() {
        assert_external_signal_restores_terminal("INT");
    }

    #[test]
    fn external_signal_hup_restores_terminal_after_event_loop_starts() {
        assert_external_signal_restores_terminal("HUP");
    }

    #[test]
    fn external_signal_term_restores_terminal_after_event_loop_starts() {
        assert_external_signal_restores_terminal("TERM");
    }
}

/// Each effect through `start` and its answer through `absorb`, as the event
/// loop performs them, against a source whose answers the test scripts.
#[cfg(all(test, feature = "native"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod effect_tests {
    use super::{Answer, Freshness, absorb};
    use crate::app::{App, Overlay, PendingPlan};
    use crate::ops::{
        CancelAnswer, CancelRequest, CannedOps, FleetOps, Gated, JobRow, Listing, LiveRun,
        LogChunk, ManifestInput, OpsError, OpsFuture, Plan, ResumeAnswer, ResumeRequest, RunAnswer,
        RunRow, SubmitAnswer, SubmitRequest, SyncAnswer, SyncRequest, SyncRow, SyncWatchSpec,
        WakeRequest, WatchControlId, WatchControlRequest, WatchHeartbeat, WatchKind,
        WatchLifecycle, WatchSpec, WatchStartAnswer, WatchStartRequest, WatchStatus, WatchStopped,
        Woken,
    };
    use crate::{
        Effect, ExecTarget, Key, Placement, RequestAccess, RequestCompletion, RequestKind, View,
    };
    use ratatui::crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use spacedeck::contract::Summary;
    use spacedeck::session::Backend;
    use spacedeck::telemetry::HostSample;
    use std::collections::VecDeque;
    use spacedeck_test_support::PrivateEnv;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::{Mutex, mpsc};
    use std::{env, fs, future, process};

    /// Writes one confirmation-required `ScriptedOps` mutation that records its request in
    /// the field `$sent` and refuses it with `$message`.
    macro_rules! record_and_refuse {
        ($method:ident, $request:ty, $answer:ty, $sent:ident, $message:literal) => {
            fn $method<'a>(
                &'a self,
                request: &'a $request,
            ) -> OpsFuture<'a, Result<Gated<$answer, $request>, OpsError>> {
                self.$sent.lock().unwrap().push(request.clone());
                Box::pin(async { Err(OpsError::refused($message)) })
            }
        };
    }

    /// `CannedOps` plus the answers a test scripts for calls it refuses, and
    /// a record of the typed requests the cockpit sent.
    #[derive(Default)]
    struct ScriptedOps {
        canned: CannedOps,
        resolved: Option<Vec<String>>,
        live: Mutex<Option<Result<Option<LiveRun>, String>>>,
        inventory: bool,
        attach: Option<Vec<String>>,
        config: Option<String>,
        watch_answers: bool,
        submits: Mutex<Vec<SubmitRequest>>,
        syncs: Mutex<Vec<SyncRequest>>,
        resumes: Mutex<Vec<ResumeRequest>>,
        confirmed: Mutex<Vec<String>>,
    }

    impl ScriptedOps {
        fn status(request: &WatchControlRequest) -> WatchStatus {
            WatchStatus {
                operation_id: request.operation_id.clone(),
                kind: WatchKind::Gang,
                lifecycle: WatchLifecycle::Running,
                lease_secs: Some(30),
                error: None,
                snapshot: None,
                events: Vec::new(),
                dropped_events: 0,
            }
        }
    }

    impl FleetOps for ScriptedOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        forward_to_canned!(logs);

        fn sync_profiles(&self) -> Vec<SyncRow> {
            self.canned.sync_profiles()
        }

        forward_to_canned!(run);

        fn confirm_run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            plan_token: &'a str,
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.confirmed.lock().unwrap().push(plan_token.to_owned());
            self.canned.run(host_set, command, None, &[])
        }

        fn run_live(
            &self,
            _host_set: &str,
            _command: &[String],
            _cwd: Option<&str>,
            _env: &[String],
        ) -> Result<Option<LiveRun>, String> {
            self.live.lock().unwrap().take().unwrap_or(Ok(None))
        }

        forward_to_canned!(cancel);

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn resolve(&self, _expression: &str) -> Option<Vec<String>> {
            self.resolved.clone()
        }

        fn reads_inventory(&self) -> bool {
            self.inventory
        }

        fn attach_argv(&self, _host: &str, _session: &str, _backend: &str) -> Option<Vec<String>> {
            self.attach.clone()
        }

        fn config_path(&self) -> Option<String> {
            self.config.clone()
        }

        record_and_refuse!(submit, SubmitRequest, SubmitAnswer, submits, "submit scripted to refuse");

        record_and_refuse!(sync, SyncRequest, SyncAnswer, syncs, "sync scripted to refuse");

        record_and_refuse!(resume, ResumeRequest, ResumeAnswer, resumes, "resume scripted to refuse");

        fn watch_heartbeat<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
            let answers = self.watch_answers;
            Box::pin(async move {
                if answers {
                    Ok(WatchHeartbeat {
                        operation_id: request.operation_id.clone(),
                        lifecycle: WatchLifecycle::Running,
                        lease_secs: 30,
                    })
                } else {
                    Err(OpsError::refused("watch lease expired; start a new watch"))
                }
            })
        }

        fn watch_status<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
            let status = Self::status(request);
            Box::pin(async move { Ok(status) })
        }

        fn watch_stop<'a>(
            &'a self,
            request: &'a WatchControlRequest,
        ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
            let operation_id = request.operation_id.clone();
            Box::pin(async move {
                Ok(WatchStopped {
                    operation_id,
                    lifecycle: WatchLifecycle::Detached,
                    detached: true,
                    summary: "watch detached".to_owned(),
                })
            })
        }
    }

    /// Starts `effect`, waits for its answer and applies it, as the event
    /// loop does. False when the effect was over without a wait.
    async fn perform(app: &mut App, ops: &dyn FleetOps, effect: Effect) -> bool {
        let Some(work) = super::start(app, ops, effect) else {
            return false;
        };
        let answer = work.await;
        absorb(app, &mut Freshness::default(), ops, answer);
        true
    }

    fn plan<R>(token: &str, request: R) -> Plan<R> {
        Plan {
            token: token.to_owned(),
            expires_at: 10,
            action: "action".to_owned(),
            summary: "summary".to_owned(),
            hosts: Vec::new(),
            next_step: "confirm".to_owned(),
            jobs: None,
            run_id: None,
            request,
        }
    }

    fn run_effect() -> Effect {
        Effect::Run {
            host_set: "@all".to_owned(),
            command: vec!["uptime".to_owned()],
            cwd: None,
            env: Vec::new(),
        }
    }

    fn watching(operation: &str) -> App {
        let mut app = App::new(Vec::new());
        app.watch_operation = Some(operation.to_owned());
        app.watch_control_id = Some(WatchControlId::try_new("tui-watch-effect-tests").unwrap());
        app
    }

    /// A read the source cannot serve is still asked, and the source's own
    /// sentence is what the status line shows.
    #[tokio::test]
    async fn a_read_the_source_cannot_serve_is_asked_and_its_refusal_shown() {
        let ops = CannedOps::default();
        let reads = [
            (Effect::FreeSlots, "free slots"),
            (Effect::IdleGpus, "idle GPUs"),
            (Effect::Ledger, "the ledger"),
            (Effect::Checks, "the self-check"),
            (Effect::History, "history"),
            (Effect::Plans, "plans"),
            (
                Effect::Ping {
                    host: "edge".to_owned(),
                },
                "ping",
            ),
            (
                Effect::HostDetail {
                    host: "edge".to_owned(),
                },
                "host detail",
            ),
            (
                Effect::JobDetail {
                    job: "sd-1".to_owned(),
                },
                "job detail",
            ),
            (
                Effect::Peek {
                    host: "edge".to_owned(),
                    session: "main".to_owned(),
                    backend: Backend::Tmux,
                },
                "peek",
            ),
            (
                Effect::ProposeHost {
                    alias: "pi".to_owned(),
                },
                "proposing a host",
            ),
            (Effect::RefreshSessions, "sessions"),
        ];
        for (effect, what) in reads {
            let mut app = App::new(Vec::new());
            assert!(perform(&mut app, &ops, effect).await, "{what}");
            assert_eq!(
                app.failure.as_deref(),
                Some(format!("{what} is not available from this backend").as_str())
            );
            assert!(app.alarm, "{what}");
        }
    }

    /// Writing a host and revoking a plan are refused by a source that has
    /// no inventory or plan store, in that source's words.
    #[tokio::test]
    async fn a_write_the_source_cannot_make_is_refused_in_its_own_words() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let write = Effect::WriteHost {
            alias: "pi".to_owned(),
        };
        assert!(perform(&mut app, &ops, write).await);
        let refusal = app.failure.clone().expect("the write is refused");
        assert!(
            refusal.starts_with("adding a host is refused from this backend"),
            "{refusal}"
        );

        let mut app = App::new(Vec::new());
        let revoke = Effect::RevokePlan {
            token: "plan-token".to_owned(),
        };
        assert!(perform(&mut app, &ops, revoke).await);
        assert_eq!(
            app.failure.as_deref(),
            Some("plans revoke is not available from this backend")
        );
    }

    /// The refresh of a view's own rows reads that view: the fleet's hosts,
    /// the jobs listing, and the open job's log from the offset already read.
    #[tokio::test]
    async fn refreshing_a_view_reads_its_own_rows() {
        let ops = CannedOps {
            hosts: vec![HostSample {
                host: "edge".to_owned(),
                reachable: true,
                ..HostSample::default()
            }],
            logs: [("sd-1".to_owned(), "first\nsecond\n".to_owned())].into(),
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());

        assert!(perform(&mut app, &ops, Effect::RefreshFleet).await);
        assert_eq!(app.hosts.len(), 1);
        assert_eq!(app.status, "1 host(s), all reachable");

        assert!(perform(&mut app, &ops, Effect::RefreshJobs).await);
        assert!(app.jobs.is_empty());
        assert_eq!(app.failure, None);

        // No log is open, so there is nothing to fetch and nothing to wait for.
        assert!(!perform(&mut app, &ops, Effect::FetchLogs).await);
        app.log_job = Some("sd-1".to_owned());
        assert!(perform(&mut app, &ops, Effect::FetchLogs).await);
        assert_eq!(app.log_text.as_str(), "first\nsecond\n");
        // The next fetch starts where the last one ended, so nothing repeats.
        assert!(perform(&mut app, &ops, Effect::FetchLogs).await);
        assert_eq!(app.log_text.as_str(), "first\nsecond\n");
        assert_eq!(app.log_offset, 13);
        assert!(!perform(&mut app, &ops, Effect::None).await);
    }

    /// An effect that needs the terminal never reaches `start` from the event
    /// loop; one that does is answered with a sentence, not a panic.
    #[tokio::test]
    async fn an_exec_that_reaches_start_is_answered_on_the_status_line() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let exec = Effect::Exec {
            what: ExecTarget::EditConfig,
            how: Placement::Suspend,
        };

        assert!(!perform(&mut app, &ops, exec).await);

        assert_eq!(
            app.status,
            "that can only be opened from the cockpit's own loop"
        );
        assert!(!perform(&mut app, &ops, Effect::Quit).await);
    }

    /// A run wider than the auto-confirm threshold shows its resolved hosts
    /// and waits for `y`; the approval is spent by the one run it allowed.
    #[tokio::test]
    async fn a_run_past_the_confirmation_threshold_waits_for_one_approval() {
        let ops = ScriptedOps {
            canned: CannedOps {
                run: vec![RunRow {
                    hosts: "edge,nova".to_owned(),
                    exit: Some(0),
                    output: "up".to_owned(),
                }],
                ..CannedOps::default()
            },
            resolved: Some(vec!["edge".to_owned(), "nova".to_owned()]),
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.autoconfirm_max_hosts = 1;

        assert!(!perform(&mut app, &ops, run_effect()).await);
        let Overlay::Confirm { plan, then } = &app.overlay else {
            panic!("a wide run did not ask: {:?}", app.overlay);
        };
        assert_eq!(plan, "run uptime on 2 host(s)\n\nedge, nova");
        assert_eq!(**then, run_effect());
        assert!(app.run_results.is_empty());

        app.confirmed = true;
        assert!(perform(&mut app, &ops, run_effect()).await);
        assert_eq!(app.run_results.len(), 1);
        assert!(!app.confirmed, "the approval covers one run");
    }

    /// A source that streams takes the run live: nothing is awaited, the view
    /// folds the channel, and the progress line knows how many hosts to
    /// expect. A source that cannot start the run says why.
    #[tokio::test]
    async fn a_run_goes_live_when_the_source_streams_and_fails_when_it_cannot_start() {
        let (_sender, events) = mpsc::channel();
        let ops = ScriptedOps {
            resolved: Some(vec!["edge".to_owned(), "nova".to_owned()]),
            live: Mutex::new(Some(Ok(Some(events)))),
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.autoconfirm_max_hosts = 8;

        assert!(!perform(&mut app, &ops, run_effect()).await);
        assert!(app.live.is_some());
        assert_eq!(app.live_hosts, Some(2));
        assert_eq!(app.status, "running on @all");

        let ops = ScriptedOps {
            live: Mutex::new(Some(Err("login is tagged no-exec".to_owned()))),
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        assert!(!perform(&mut app, &ops, run_effect()).await);
        assert!(app.live.is_none());
        assert_eq!(app.failure.as_deref(), Some("login is tagged no-exec"));
    }

    /// A run the server paused for confirmation is confirmed with its plan token,
    /// and its rows come back like any other run's.
    #[tokio::test]
    async fn a_confirmed_run_spends_its_plan_token() {
        let ops = ScriptedOps {
            canned: CannedOps {
                run: vec![RunRow {
                    hosts: "edge".to_owned(),
                    exit: Some(0),
                    output: "up".to_owned(),
                }],
                ..CannedOps::default()
            },
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        let confirm = Effect::ConfirmRun {
            host_set: "edge".to_owned(),
            command: vec!["uptime".to_owned()],
            cwd: None,
            env: Vec::new(),
            plan_token: "run-plan".to_owned(),
        };

        let work = super::start(&mut app, &ops, confirm).expect("a confirmation is a wait");
        assert_eq!(app.status, "confirming on edge");
        let answer = work.await;
        absorb(&mut app, &mut Freshness::default(), &ops, answer);

        assert_eq!(*ops.confirmed.lock().unwrap(), ["run-plan"]);
        assert_eq!(app.run_results.len(), 1);
    }

    /// A sync asked as a plan is a fresh plan request; one sent after
    /// approval is the approved request itself, token and narrowing included.
    #[tokio::test]
    async fn a_sync_is_planned_fresh_and_confirmed_with_the_approved_request() {
        let ops = ScriptedOps::default();
        let mut app = App::new(Vec::new());
        let mut stale = SyncRequest::new("old");
        stale.plan_token = Some("stale-plan".to_owned());
        app.set_pending_plan(PendingPlan::Sync(stale));
        let preview = Effect::Sync {
            profile: "nightly".to_owned(),
            on: Some("edge".to_owned()),
            plan: true,
        };
        assert!(perform(&mut app, &ops, preview).await);
        assert_eq!(app.pending_plan, None, "a new preview drops the old plan");
        assert_eq!(app.failure.as_deref(), Some("sync scripted to refuse"));

        let mut approved = SyncRequest::new("nightly");
        approved.on = Some("nova".to_owned());
        approved.plan_token = Some("sync-plan".to_owned());
        app.set_pending_plan(PendingPlan::Sync(approved.clone()));
        let confirm = Effect::Sync {
            profile: "nightly".to_owned(),
            on: None,
            plan: false,
        };
        assert!(perform(&mut app, &ops, confirm).await);

        let sent = ops.syncs.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].profile, "nightly");
        assert_eq!(sent[0].on.as_deref(), Some("edge"));
        assert!(sent[0].plan_only);
        assert_eq!(sent[0].plan_token, None);
        assert_eq!(sent[1], approved);
    }

    fn submit_effect(plan: bool) -> Effect {
        Effect::Submit {
            manifest: "sweep.toml".to_owned(),
            token: "idempotency".to_owned(),
            on: Some("edge".to_owned()),
            plan,
        }
    }

    /// Leaves an approved submit plan pending on `app` and returns its request.
    fn pend_approved_submit(app: &mut App) -> SubmitRequest {
        let mut approved = SubmitRequest::text("approved manifest", "idempotency");
        approved.plan_token = Some("submit-plan".to_owned());
        app.set_pending_plan(PendingPlan::Submit(approved.clone()));
        approved
    }

    /// A submit with no approved plan is always the preview, whatever the
    /// effect asked: the manifest goes as a file where the source reads the
    /// inventory and as text where it does not, and only an approved plan is
    /// sent as the mutation.
    #[tokio::test]
    async fn a_submit_without_an_approved_plan_is_sent_as_its_preview() {
        let ops = ScriptedOps {
            inventory: true,
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.submit_drain = true;
        assert!(perform(&mut app, &ops, submit_effect(false)).await);
        app.submit_text_mode = true;
        assert!(perform(&mut app, &ops, submit_effect(true)).await);
        let approved = pend_approved_submit(&mut app);
        assert!(perform(&mut app, &ops, submit_effect(false)).await);

        let sent = ops.submits.lock().unwrap();
        assert_eq!(sent.len(), 3);
        assert_eq!(
            sent[0].manifest,
            ManifestInput::File("sweep.toml".to_owned())
        );
        assert!(sent[0].plan_only, "an unapproved submit is its preview");
        assert!(sent[0].drain);
        assert_eq!(sent[0].on.as_deref(), Some("edge"));
        assert_eq!(sent[0].idempotency_token, "idempotency");
        assert_eq!(
            sent[1].manifest,
            ManifestInput::Text("sweep.toml".to_owned())
        );
        assert!(sent[1].plan_only);
        assert_eq!(sent[2], approved);
        assert_eq!(app.pending_plan, None, "the approval is spent");
    }

    /// A resume is the backend's preview until a plan was approved; then the
    /// approved request is what is sent.
    #[tokio::test]
    async fn a_resume_is_previewed_until_its_plan_is_approved() {
        let ops = ScriptedOps::default();
        let mut app = App::new(Vec::new());
        let resume = || Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some("run-1".to_owned()),
            on: Some("edge".to_owned()),
        };
        assert!(perform(&mut app, &ops, resume()).await);
        let mut approved = ResumeRequest::new("sweep");
        approved.plan_token = Some("resume-plan".to_owned());
        app.set_pending_plan(PendingPlan::Resume(approved.clone()));
        assert!(perform(&mut app, &ops, resume()).await);

        let sent = ops.resumes.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].manifest_id, "sweep");
        assert_eq!(sent[0].run_id.as_deref(), Some("run-1"));
        assert_eq!(sent[0].on.as_deref(), Some("edge"));
        assert!(sent[0].plan_only);
        assert_eq!(sent[1], approved);
    }

    /// Watch controls need an attached watch and its control identity; with
    /// both, a heartbeat reads the status back, and a stop detaches.
    #[tokio::test]
    async fn watch_controls_act_on_the_attached_watch_only() {
        let ops = ScriptedOps {
            watch_answers: true,
            ..ScriptedOps::default()
        };
        for effect in [Effect::WatchHeartbeat, Effect::WatchStop] {
            let mut app = App::new(Vec::new());
            assert!(!perform(&mut app, &ops, effect.clone()).await);
            assert_eq!(app.failure.as_deref(), Some("no backend watch is active"));
        }
        let mut idle = App::new(Vec::new());
        assert!(!perform(&mut idle, &ops, Effect::WatchStatus).await);
        assert_eq!(idle.failure, None, "with no watch there is nothing to ask");
        for effect in [
            Effect::WatchHeartbeat,
            Effect::WatchStatus,
            Effect::WatchStop,
        ] {
            let mut app = watching("op-1");
            app.watch_control_id = None;
            assert!(!perform(&mut app, &ops, effect).await);
            assert_eq!(
                app.failure.as_deref(),
                Some("backend watch control identity is unavailable")
            );
        }

        let mut app = watching("op-1");
        assert!(perform(&mut app, &ops, Effect::WatchHeartbeat).await);
        assert_eq!(app.watch_lifecycle, Some(WatchLifecycle::Running));
        assert_eq!(app.status, "watch running");
        assert!(perform(&mut app, &ops, Effect::WatchStatus).await);
        assert_eq!(app.watch_kind, Some(WatchKind::Gang));
        assert!(perform(&mut app, &ops, Effect::WatchStop).await);
        assert_eq!(app.watch_operation, None);
        assert_eq!(app.status, "watch detached");
    }

    /// A refused heartbeat still reads the status back, so an expired lease
    /// shows what became of the watch; with no status to read, the refusal
    /// itself is shown.
    #[tokio::test]
    async fn a_refused_heartbeat_shows_the_status_it_can_read_or_the_refusal() {
        let ops = ScriptedOps::default();
        let mut app = watching("op-1");
        assert!(perform(&mut app, &ops, Effect::WatchHeartbeat).await);
        assert_eq!(app.status, "watch running");
        assert_eq!(app.failure, None);

        let ops = CannedOps::default();
        let mut app = watching("op-1");
        assert!(perform(&mut app, &ops, Effect::WatchHeartbeat).await);
        assert_eq!(
            app.failure.as_deref(),
            Some("watch heartbeat is not available from this backend")
        );
    }

    /// A gang watch names its run exactly or not at all: a run identity that
    /// does not parse is refused before any request, and a valid preview is
    /// asked of the source.
    #[tokio::test]
    async fn a_gang_watch_preview_is_asked_and_a_malformed_run_identity_refused() {
        let ops = CannedOps::default();
        let gang = |run_id: Option<&str>| Effect::WatchGangStart {
            gang_id: "gang-1".to_owned(),
            run_id: run_id.map(str::to_owned),
            on: "@all".to_owned(),
            plan: true,
        };
        let mut app = App::new(Vec::new());
        assert!(!perform(&mut app, &ops, gang(Some("not-a-run-id"))).await);
        let refusal = app.failure.clone().expect("the identity is refused");
        assert!(
            refusal.starts_with("invalid gang watch run identity: "),
            "{refusal}"
        );

        let mut app = App::new(Vec::new());
        assert!(perform(&mut app, &ops, gang(None)).await);
        assert_eq!(
            app.failure.as_deref(),
            Some("watch start is not available from this backend")
        );
    }

    fn failed_run() -> Answer {
        Answer::Run {
            result: Err(OpsError::refused("run failed")),
            host_set: "edge".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            outcomes: Vec::new(),
        }
    }

    fn planned_watch(token: &str) -> Answer {
        Answer::WatchStart {
            result: Ok(WatchStartAnswer::Planned {
                plan_token: token.to_owned(),
                expires_at: 10,
                summary: "watch".to_owned(),
                request: WatchStartRequest {
                    control_id: WatchControlId::try_new("tui-watch-effect-tests").unwrap(),
                    spec: WatchSpec::Sync(SyncWatchSpec {
                        profile: "nightly".to_owned(),
                        on: None,
                    }),
                    plan_only: false,
                    plan_token: None,
                    snapshot: None,
                },
            }),
        }
    }

    fn woken() -> Woken {
        Woken {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            sent: Vec::new(),
            relayed: Vec::new(),
            summary: Summary {
                total: 1,
                ok: 1,
                failed: 0,
                unreachable: 0,
                cancelled: 0,
            },
        }
    }

    /// An approval that did not become the mutation is revoked: every mutation
    /// answer that failed or came back as another plan returns its token,
    /// requiring confirmation that failed or returned another plan returns its token;
    /// other answers return none.
    #[test]
    fn an_approval_that_did_not_mutate_is_returned_for_revocation() {
        let unspent = [
            Answer::Resume {
                result: Err(OpsError::refused("no")),
            },
            Answer::Resume {
                result: Ok(Gated::Plan(plan("next", ResumeRequest::new("sweep")))),
            },
            Answer::Sync {
                result: Err(OpsError::refused("no")),
            },
            Answer::Sync {
                result: Ok(Gated::Plan(plan("next", SyncRequest::new("nightly")))),
            },
            Answer::Cancel {
                result: Ok(Gated::Plan(plan("next", CancelRequest::new("sd-1")))),
                jobs: None,
            },
            Answer::Wake {
                result: Err(OpsError::refused("no")),
            },
            Answer::WatchStart {
                result: Err(OpsError::refused("no")),
            },
            planned_watch("next"),
        ];
        for answer in &unspent {
            assert_eq!(
                super::approved_plan_token_to_revoke(Some("approved"), answer).as_deref(),
                Some("approved")
            );
            assert_eq!(super::approved_plan_token_to_revoke(None, answer), None);
        }
        let spent = [
            Answer::Wake {
                result: Ok(Gated::Completed(woken())),
            },
            Answer::Ping(Ok("pong".to_owned())),
        ];
        for answer in &spent {
            assert_eq!(
                super::approved_plan_token_to_revoke(Some("approved"), answer),
                None
            );
        }
    }

    /// Every kind of plan an answer can carry yields its token, an empty
    /// token counts as none, and an answer that is no plan has none.
    #[test]
    fn a_plan_answer_yields_its_token_and_anything_else_yields_none() {
        let plans = [
            Answer::Run {
                result: Ok(RunAnswer::NeedsConfirmation {
                    token: "plan-token".to_owned(),
                    expires_at: 10,
                    summary: "run".to_owned(),
                }),
                host_set: "edge".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
                outcomes: Vec::new(),
            },
            Answer::Sync {
                result: Ok(Gated::Plan(plan("plan-token", SyncRequest::new("nightly")))),
            },
            Answer::Submit {
                result: Ok(Gated::Plan(plan(
                    "plan-token",
                    SubmitRequest::text("manifest", "id"),
                ))),
            },
            Answer::Resume {
                result: Ok(Gated::Plan(plan("plan-token", ResumeRequest::new("sweep")))),
            },
            Answer::Cancel {
                result: Ok(Gated::Plan(plan("plan-token", CancelRequest::new("sd-1")))),
                jobs: None,
            },
            Answer::Wake {
                result: Ok(Gated::Plan(plan("plan-token", WakeRequest::new("edge")))),
            },
            planned_watch("plan-token"),
        ];
        for answer in &plans {
            assert_eq!(
                super::answer_plan_token(answer).as_deref(),
                Some("plan-token")
            );
        }
        assert_eq!(super::answer_plan_token(&planned_watch("")), None);
        assert_eq!(super::answer_plan_token(&failed_run()), None);
        assert_eq!(
            super::answer_plan_token(&Answer::Ping(Ok("pong".to_owned()))),
            None
        );
    }

    /// Only an answer that performed its mutation advances the fence: a plan
    /// or a failure leaves the fleet as it was, and a read never counts.
    #[test]
    fn only_a_performed_mutation_counts_as_completed() {
        let mut app = App::new(Vec::new());
        let mutating = app.begin_request(RequestKind::Action, RequestAccess::Mutating);
        let unchanged = [
            Answer::Sync {
                result: Ok(Gated::Plan(plan("next", SyncRequest::new("nightly")))),
            },
            Answer::Submit {
                result: Err(OpsError::refused("no")),
            },
            Answer::Resume {
                result: Ok(Gated::Plan(plan("next", ResumeRequest::new("sweep")))),
            },
            Answer::Cancel {
                result: Ok(Gated::Plan(plan("next", CancelRequest::new("sd-1")))),
                jobs: None,
            },
            Answer::Wake {
                result: Ok(Gated::Plan(plan("next", WakeRequest::new("edge")))),
            },
            planned_watch("next"),
            Answer::WatchStop(Err(OpsError::refused("no"))),
            failed_run(),
        ];
        for answer in &unchanged {
            assert!(!super::mutation_completed(&mutating, answer));
        }
        let stopped = Answer::WatchStop(Ok(WatchStopped {
            operation_id: "op-1".to_owned(),
            lifecycle: WatchLifecycle::Detached,
            detached: true,
            summary: "watch detached".to_owned(),
        }));
        let performed = [
            Answer::Wake {
                result: Ok(Gated::Completed(woken())),
            },
            stopped,
            Answer::WriteHost(Ok("written".to_owned())),
            Answer::Ping(Ok("pong".to_owned())),
        ];
        for answer in &performed {
            assert!(super::mutation_completed(&mutating, answer));
        }
        assert!(app.finish_request(&mutating, RequestCompletion::Unchanged));
        let reading = app.begin_request(RequestKind::Sweep, RequestAccess::ReadOnly);
        assert!(!super::mutation_completed(&reading, &performed[0]));
    }

    /// The named keys the cockpit binds map onto its own vocabulary; a named
    /// key it does not bind is dropped rather than guessed at.
    #[test]
    fn named_keys_map_onto_the_cockpit_vocabulary() {
        let named = [
            (KeyCode::Enter, Some(Key::Enter)),
            (KeyCode::Esc, Some(Key::Esc)),
            (KeyCode::Tab, Some(Key::Tab)),
            (KeyCode::BackTab, Some(Key::BackTab)),
            (KeyCode::Backspace, Some(Key::Backspace)),
            (KeyCode::Up, Some(Key::Up)),
            (KeyCode::Down, Some(Key::Down)),
            (KeyCode::Home, None),
            (KeyCode::F(5), None),
        ];
        for (code, key) in named {
            assert_eq!(
                super::map_key(&KeyEvent::new(code, KeyModifiers::NONE)),
                key,
                "{code:?}"
            );
        }
        assert_eq!(
            super::map_key(&KeyEvent::new(KeyCode::Char('x'), KeyModifiers::SHIFT)),
            Some(Key::Char('x'))
        );
    }

    fn reachable(host: &str) -> HostSample {
        HostSample {
            host: host.to_owned(),
            reachable: true,
            ..HostSample::default()
        }
    }

    fn sync_profile() -> SyncRow {
        SyncRow {
            name: "nightly".to_owned(),
            direction: "push".to_owned(),
            host_set: "@all".to_owned(),
        }
    }

    /// A key that needs the terminal is handed back to the loop that holds
    /// it, with nothing started in either slot.
    #[tokio::test]
    async fn a_key_that_needs_the_terminal_is_returned_to_the_loop() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![reachable("edge")]);
        let (mut action, mut sweep) = (None, None);
        let mut revoke_queue = VecDeque::new();

        let outcome = super::apply_key(
            &mut app,
            &ops,
            &mut action,
            &mut sweep,
            &mut revoke_queue,
            Key::Char('s'),
        );

        let super::KeyOutcome::Exec { what, .. } = outcome else {
            panic!("the shell key did not ask for the terminal");
        };
        assert_eq!(
            what,
            ExecTarget::Shell {
                host: "edge".to_owned()
            }
        );
        assert!(action.is_none() && sweep.is_none());
    }

    /// While an action is out, the read of a view just switched to goes to
    /// the sweep slot, and a second action is refused with the way out.
    #[tokio::test]
    async fn a_busy_action_slot_sends_reads_to_the_sweep_and_refuses_actions() {
        let ops = CannedOps::default();
        for (view, key) in [(View::Fleet, Key::Char('2')), (View::Sync, Key::Enter)] {
            let mut app = App::new(vec![sync_profile()]);
            app.view = view;
            let busy: super::AnswerFuture<'_> = Box::pin(future::pending());
            let mut action = Some(super::attach_ticket(
                &mut app,
                &Effect::WatchStop,
                busy,
                None,
            ));
            let held = action.as_ref().map(|in_flight| in_flight.ticket.id);
            let mut sweep = None;
            let mut revoke_queue = VecDeque::new();

            super::apply_key(
                &mut app,
                &ops,
                &mut action,
                &mut sweep,
                &mut revoke_queue,
                key,
            );

            if view == View::Fleet {
                assert_eq!(app.view, View::Jobs);
                assert_eq!(
                    sweep.as_ref().map(|in_flight| in_flight.ticket.kind),
                    Some(RequestKind::Jobs)
                );
                assert_eq!(app.failure, None);
            } else {
                assert!(sweep.is_none(), "a refused action starts nothing");
                assert_eq!(
                    app.failure.as_deref(),
                    Some("still waiting on the last action; ctrl-c abandons it")
                );
            }
            assert_eq!(
                action.as_ref().map(|in_flight| in_flight.ticket.id),
                held,
                "{view:?}: the action that was out is still the one in the slot"
            );
        }
    }

    /// A manual refresh takes the action slot and supersedes an automatic
    /// sweep of the same rows; a sweep of other rows keeps waiting.
    #[tokio::test]
    async fn a_manual_refresh_supersedes_the_sweep_of_the_same_rows() {
        let ops = CannedOps::default();
        for (swept, superseded) in [(Effect::RefreshFleet, true), (Effect::RefreshJobs, false)] {
            let mut app = App::new(Vec::new());
            let waiting: super::AnswerFuture<'_> = Box::pin(future::pending());
            let mut sweep = Some(super::attach_ticket(&mut app, &swept, waiting, None));
            let mut action = None;
            let mut revoke_queue = VecDeque::new();

            super::apply_key(
                &mut app,
                &ops,
                &mut action,
                &mut sweep,
                &mut revoke_queue,
                Key::Char('r'),
            );

            assert_eq!(
                action.as_ref().map(|in_flight| in_flight.ticket.kind),
                Some(RequestKind::Fleet)
            );
            assert_eq!(sweep.is_none(), superseded, "{swept:?}");
        }
    }

    /// What a hand-over opens: the multiplexer session, or a sentence when
    /// this source cannot attach; the editor on the configuration file or on
    /// the manifest the operator named.
    #[tokio::test]
    async fn a_hand_over_names_the_program_and_what_it_is_opened_on() {
        let app = App::new(Vec::new());
        let attach = ExecTarget::Attach {
            host: "edge".to_owned(),
            session: "main".to_owned(),
            backend: "tmux".to_owned(),
        };
        let refused = super::resolve_exec(&app, &CannedOps::default(), &attach)
            .await
            .unwrap_err();
        assert_eq!(
            refused,
            "cannot attach to tmux session edge/main from this backend"
        );

        let ops = ScriptedOps {
            attach: Some(vec!["tmux".to_owned(), "attach".to_owned()]),
            config: Some("/etc/spacedeck/config.toml".to_owned()),
            ..ScriptedOps::default()
        };
        let (argv, label) = super::resolve_exec(&app, &ops, &attach).await.unwrap();
        assert_eq!(argv, ["tmux", "attach"]);
        assert_eq!(label, "edge/main");

        let (argv, label) = super::resolve_exec(&app, &ops, &ExecTarget::EditConfig)
            .await
            .unwrap();
        assert_eq!(argv.len(), 2);
        assert_eq!(argv[1], "/etc/spacedeck/config.toml");
        assert_eq!(label, "config.toml");

        let manifest = ExecTarget::EditManifest {
            path: "sweep.toml".to_owned(),
        };
        let (argv, label) = super::resolve_exec(&app, &ops, &manifest).await.unwrap();
        assert_eq!(argv.len(), 2);
        assert_eq!(argv[1], "sweep.toml");
        assert_eq!(label, "sweep.toml");
    }

    /// The file an editor is opened on is named from text the fleet supplied,
    /// so nothing in that text can leave the directory it is written into; it
    /// is the operator's alone, and a directory that cannot be made is said.
    #[test]
    fn an_editor_file_is_private_and_named_only_from_safe_characters() {
        assert_eq!(super::log_file_stem("sd-1/../x"), "sd_1____x");
        assert_eq!(super::log_file_stem(""), "job");
        assert_eq!(super::safe_file_stem("edge,nova"), "edge_nova");

        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-tui-editor-file-{}", process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let dir = root.join("logs");

        let path = super::write_editor_file(&dir, "sd_1.log", "first\nsecond\n").unwrap();

        assert_eq!(path, dir.join("sd_1.log"));
        assert_eq!(fs::read_to_string(&path).unwrap(), "first\nsecond\n");
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode();
        assert_eq!(mode(&dir) & 0o777, 0o700);
        assert_eq!(mode(&path) & 0o077, 0);
        // A second write replaces the text rather than appending to it.
        super::write_editor_file(&dir, "sd_1.log", "third\n").unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "third\n");

        fs::create_dir(dir.join("taken.log")).unwrap();
        let refused = super::write_editor_file(&dir, "taken.log", "").unwrap_err();
        assert!(refused.starts_with("could not write "), "{refused}");
        fs::write(root.join("file"), "not a directory").unwrap();
        let refused = super::write_editor_file(&root.join("file/logs"), "x.log", "").unwrap_err();
        assert!(refused.starts_with("could not create "), "{refused}");
        let _ = fs::remove_dir_all(root);
    }

    /// A yank is done on the spot and says what it copied.
    #[tokio::test]
    async fn a_yank_copies_at_once_and_says_what() {
        let mut app = App::new(Vec::new());
        app.status = "before".to_owned();
        assert!(!perform(&mut app, &CannedOps::default(), Effect::Yank("job-7".to_owned())).await);
        assert_eq!(app.status, "copied: job-7");
    }

    /// A run on exactly as many hosts as the auto-confirm threshold allows
    /// goes without asking.
    #[tokio::test]
    async fn a_run_at_the_confirmation_threshold_goes_without_asking() {
        let ops = ScriptedOps {
            canned: CannedOps {
                run: vec![RunRow {
                    hosts: "edge,nova".to_owned(),
                    exit: Some(0),
                    output: "up".to_owned(),
                }],
                ..CannedOps::default()
            },
            resolved: Some(vec!["edge".to_owned(), "nova".to_owned()]),
            ..ScriptedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.autoconfirm_max_hosts = 2;
        assert!(perform(&mut app, &ops, run_effect()).await);
        assert_eq!(app.overlay, Overlay::None);
        assert_eq!(app.run_results.len(), 1);
    }

    /// Asking for a preview while an approved plan is pending sends the
    /// preview, not the approved mutation, and drops the stale approval.
    #[tokio::test]
    async fn a_preview_asked_for_over_a_pending_plan_is_sent_as_the_preview() {
        let ops = ScriptedOps::default();
        let mut app = App::new(Vec::new());
        let approved = pend_approved_submit(&mut app);
        assert!(perform(&mut app, &ops, submit_effect(true)).await);

        let sent = ops.submits.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_ne!(sent[0], approved);
        assert!(sent[0].plan_only, "a preview is sent as one");
        assert_eq!(sent[0].plan_token, None);
        assert_eq!(app.pending_plan, None, "the stale approval is dropped");
    }

    /// One child per editor environment, each in a private account, running
    /// [`editor_child`] with the editor it must see.
    #[test]
    fn a_hand_over_opens_the_operators_editor_on_the_file_it_wrote() {
        let test_module = module_path!()
            .strip_prefix(concat!(env!("CARGO_CRATE_NAME"), "::"))
            .expect("module path starts with the crate name");
        for (index, (visual, editor, expected)) in [
            (Some("visual-editor"), Some("plain-editor"), "visual-editor"),
            (None, Some("plain-editor"), "plain-editor"),
            (None, None, "vi"),
        ]
        .into_iter()
        .enumerate()
        {
            let private = PrivateEnv::new(&format!("tui-editor-child-{index}"));
            let mut command = process::Command::new(env::current_exe().unwrap());
            private.apply(&mut command);
            command
                .args(["--exact", &format!("{test_module}::editor_child")])
                .args(["--nocapture", "--test-threads=1"])
                .env_remove("VISUAL")
                .env_remove("EDITOR")
                .env("SPACEDECK_TUI_EDITOR_CHILD", expected);
            for (name, value) in [("VISUAL", visual), ("EDITOR", editor)] {
                if let Some(value) = value {
                    command.env(name, value);
                }
            }
            let output = command.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let _ = fs::remove_dir_all(private.root());
            assert!(
                stdout.contains("1 passed"),
                "{expected}: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(stdout.contains("editor child checked"), "{stdout}");
        }
    }

    /// The child half of the test above; returns at once outside it.
    #[tokio::test]
    async fn editor_child() {
        let Ok(expected) = env::var("SPACEDECK_TUI_EDITOR_CHILD") else {
            return;
        };
        let state = PathBuf::from(env::var_os("XDG_STATE_HOME").unwrap()).join("spacedeck");
        let app = App::new(Vec::new());
        let ops = CannedOps::default();
        for (target, text, path, label) in [
            (
                ExecTarget::EditLog {
                    job: "sd/7".to_owned(),
                    text: "log text\n".to_owned(),
                },
                "log text\n",
                state.join("logs/sd_7.log"),
                "log sd/7",
            ),
            (
                ExecTarget::EditOutput {
                    hosts: "edge,nova".to_owned(),
                    text: "run text\n".to_owned(),
                },
                "run text\n",
                state.join("outputs/run-edge_nova.out"),
                "run output edge,nova",
            ),
        ] {
            let (argv, shown) = super::resolve_exec(&app, &ops, &target).await.unwrap();
            assert_eq!(argv, [expected.clone(), path.display().to_string()]);
            assert_eq!(shown, label);
            assert_eq!(fs::read_to_string(&path).unwrap(), text);
        }
        println!("editor child checked");
    }
}
