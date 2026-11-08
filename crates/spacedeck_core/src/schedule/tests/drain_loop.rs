//! Drain-loop tests: earlier-job capacity, placement and observation rounds,
//! windows and the transports that fail mid-drain.

use std::collections::BTreeMap;

use super::{host, job};
use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError, SubmitRequest};
use crate::manifest::Manifest;
use crate::schedule::model::{DrainOptions, DrainReport, JobOutcome, Release};
use crate::schedule::state::{DrainState, EarlierJob};
use crate::schedule::{DrainObserver, RELEASE_POLLS_BEFORE_HOLDING, Recorder, SilentObserver};

fn earlier_job(status: JobStatus, liveness_uncertain: bool) -> EarlierJob {
    EarlierJob {
        outcome: JobOutcome {
            index: 0,
            id: JobId::mint(),
            host: "prior".to_owned(),
            tag: None,
            status,
            slots: 1,
            placed_at_unix_ms: 1,
        },
        liveness_uncertain,
        release: Release::Done,
    }
}

/// A job payload that waits until `release` exists while `owner` lives.
///
/// A launched job is detached and its supervisor waits for the payload's
/// group, so a payload that waited for its release file alone outlived a test
/// killed or panicking before writing it, together with its supervisor. Tying
/// the wait to the test process ends both with it.
fn wait_for_release(release: &std::path::Path, owner: u32) -> String {
    format!(
        "while [ ! -e {} ] && kill -0 {owner} 2>/dev/null; do sleep 0.01; done",
        crate::render::sh_quote(&release.to_string_lossy())
    )
}

/// Whether `child` exits successfully within `limit`; one still running then
/// is killed and reaped.
fn exits_within(child: &mut std::process::Child, limit: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + limit;
    while std::time::Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status.success();
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    false
}

/// A payload waiting for its release keeps waiting while the test that owns
/// it runs, ends once the release exists, and ends when its owner is gone, so
/// a test that dies before writing the release leaves no job behind.
#[cfg(unix)]
#[test]
fn a_release_wait_ends_with_its_release_or_its_owner() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-release-wait-{}", JobId::mint()));
    std::fs::create_dir(&root).unwrap();
    let release = root.join("release");
    let wait = |owner| {
        std::process::Command::new("sh")
            .arg("-c")
            .arg(wait_for_release(&release, owner))
            .spawn()
            .unwrap()
    };
    let mut held = wait(std::process::id());
    std::thread::sleep(std::time::Duration::from_millis(200));
    let still_waiting = held.try_wait().unwrap().is_none();
    std::fs::write(&release, "release").unwrap();
    let released = exits_within(&mut held, std::time::Duration::from_secs(5));
    std::fs::remove_file(&release).unwrap();
    let mut gone = std::process::Command::new("true").spawn().unwrap();
    let owner = gone.id();
    gone.wait().unwrap();
    let orphaned = exits_within(&mut wait(owner), std::time::Duration::from_secs(5));
    std::fs::remove_dir_all(root).unwrap();
    assert!(still_waiting, "the wait ended before its release");
    assert!(released, "the wait outlived its release");
    assert!(orphaned, "the wait outlived the process that owns it");
}

#[test]
fn earlier_capacity_counts_slot_holders_and_terminal_liveness_uncertainty() {
    let running = earlier_job(JobStatus::Running, false);
    assert!(running.holds_capacity());
    assert!(running.needs_observation());

    let uncertain_terminal = earlier_job(JobStatus::Exited(0), true);
    assert!(uncertain_terminal.holds_capacity());
    assert!(uncertain_terminal.needs_observation());

    let unkillable = earlier_job(JobStatus::Unkillable, false);
    assert!(unkillable.outcome.status.is_terminal());
    assert!(unkillable.holds_capacity());
    assert!(!unkillable.needs_observation());

    let safely_finished = earlier_job(JobStatus::Exited(0), false);
    assert!(!safely_finished.holds_capacity());
    assert!(!safely_finished.needs_observation());
}

#[test]
fn a_terminal_job_holds_capacity_until_it_releases_what_it_held() {
    // Exit code seen while the supervisor and the run permit remain.
    let mut quiescing = earlier_job(JobStatus::Running, false);
    let exited = quiescing.update_observation(Some((JobStatus::Exited(0), false)), (true, true));
    assert!(!exited.released, "an exit code is not quiescence");
    assert!(!exited.unavailable);
    assert!(quiescing.holds_capacity());
    assert!(!quiescing.needs_observation());
    assert_eq!(quiescing.release, Release::Watching(1));

    let queued = job(1, &[]);
    let mut state = DrainState {
        queue: std::collections::VecDeque::from([&queued]),
        in_flight: BTreeMap::new(),
        earlier: BTreeMap::from([(
            ("prior".to_owned(), quiescing.outcome.id.clone()),
            quiescing.clone(),
        )]),
        terminal_holds: BTreeMap::new(),
        quiescing: BTreeMap::new(),
        observation_hosts: Vec::new(),
        coordinated_admission: true,
        report_earlier: false,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
    assert_eq!(state.capacity_used(), 1);
    assert!(state.has_earlier_observation_work());
    assert!(!state.has_static_capacity_hold());
    // Nothing queued waits on the release, so the drain does not stay.
    state.queue.clear();
    assert!(!state.has_earlier_observation_work());

    let released =
        quiescing.update_observation(Some((JobStatus::Exited(0), false)), (false, false));
    assert!(released.released);
    assert!(!quiescing.holds_capacity());

    // A permit outliving the supervisor (a killed member's group that
    // survived the kill) is a static hold: counted, not waited on.
    let mut lingering = earlier_job(JobStatus::Running, false);
    lingering.update_observation(Some((JobStatus::Killed, false)), (false, true));
    assert_eq!(lingering.release, Release::Held);
    assert!(lingering.holds_capacity());
    state.earlier = BTreeMap::from([(
        ("prior".to_owned(), lingering.outcome.id.clone()),
        lingering,
    )]);
    state.queue.push_back(&queued);
    assert!(!state.has_earlier_observation_work());
    assert!(state.has_static_capacity_hold());

    // A supervisor probe that never settles is watched for a bounded time.
    let mut watching = Release::Done;
    for _ in 0..RELEASE_POLLS_BEFORE_HOLDING {
        watching = watching.next(true, false);
        assert!(watching.is_watching());
    }
    assert_eq!(watching.next(true, false), Release::Held);
    assert_eq!(Release::Held.next(true, false), Release::Held);
    assert_eq!(Release::Held.next(false, false), Release::Done);

    // `unkillable` stays the static hold that ends a drain with a reason.
    let mut unkillable = earlier_job(JobStatus::Running, false);
    unkillable.update_observation(Some((JobStatus::Unkillable, false)), (true, true));
    assert_eq!(unkillable.release, Release::Done);
    assert!(unkillable.holds_capacity());
    assert!(!unkillable.needs_observation());
}

#[test]
fn unavailable_prior_observation_retains_capacity_and_diagnostic_terminal_does_not_release() {
    let mut running = earlier_job(JobStatus::Running, false);
    let missing = running.update_observation(None, (false, false));
    assert!(missing.unavailable);
    assert!(!missing.released);
    assert!(running.holds_capacity());
    assert!(running.needs_observation());

    let mut terminal = earlier_job(JobStatus::Running, false);
    let diagnostic_terminal =
        terminal.update_observation(Some((JobStatus::Exited(0), true)), (false, false));
    assert!(diagnostic_terminal.unavailable);
    assert!(!diagnostic_terminal.released);
    assert!(terminal.holds_capacity());
    assert!(terminal.needs_observation());
    assert_eq!(terminal.outcome.status, JobStatus::Running);
    let mut diagnostic_report = DrainReport::default();
    crate::schedule::drain_loop::append_earlier_report(&mut diagnostic_report, [terminal.clone()]);
    assert!(diagnostic_report.finished.is_empty());
    assert_eq!(diagnostic_report.running[0].status, JobStatus::Running);

    let safe_terminal =
        terminal.update_observation(Some((JobStatus::Exited(0), false)), (false, false));
    assert!(!safe_terminal.unavailable);
    assert!(safe_terminal.released);
    assert!(!terminal.holds_capacity());
    assert!(!terminal.needs_observation());

    let mut unkillable = earlier_job(JobStatus::Running, false);
    let unkillable_terminal =
        unkillable.update_observation(Some((JobStatus::Unkillable, false)), (false, false));
    assert!(!unkillable_terminal.unavailable);
    assert!(!unkillable_terminal.released);
    assert!(unkillable.holds_capacity());
    assert!(!unkillable.needs_observation());
}

#[tokio::test]
async fn zero_queue_reports_initial_terminal_uncertainty_without_replaying_work() {
    struct CountCalls(std::sync::atomic::AtomicUsize);

    impl crate::transport::Transport for CountCalls {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(crate::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "zero-queue drain must not call transport".to_owned(),
                })
            })
        }
    }

    struct Hooks(std::sync::atomic::AtomicUsize);
    impl DrainObserver for Hooks {
        fn placed(&self, _outcome: &JobOutcome) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        fn finished(&self, _outcome: &JobOutcome) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    let transport = CountCalls(std::sync::atomic::AtomicUsize::new(0));
    let client = JobClient::new(&transport);
    let target = host("initial-terminal", &[], 1);
    let earlier = EarlierJob {
        outcome: JobOutcome {
            index: 0,
            id: JobId::mint(),
            host: target.name.clone(),
            tag: None,
            status: JobStatus::Exited(0),
            slots: 1,
            placed_at_unix_ms: 0,
        },
        liveness_uncertain: true,
        release: Release::Done,
    };
    let manifest = Manifest::from_toml(
        "[manifest]\nname = \"initial-terminal\"\non = \"@all\"\n\
             [job]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    let hooks = Hooks(std::sync::atomic::AtomicUsize::new(0));
    let report = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &[],
        &DrainOptions::default(),
        &hooks,
        None,
        None,
        &crate::env::CapturedEnvironment::default(),
        None,
        vec![earlier],
        std::slice::from_ref(&target),
        true,
        &std::time::Instant::now,
    )
    .await
    .unwrap();

    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].status, JobStatus::Exited(0));
    assert!(report.running.is_empty(), "{report:?}");
    assert_eq!(transport.0.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(hooks.0.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[test]
fn drain_capacity_includes_earlier_and_terminal_owned_holds() {
    let earlier = earlier_job(JobStatus::Running, false);
    let earlier_key = (earlier.outcome.host.clone(), earlier.outcome.id.clone());
    let own_terminal = earlier_job(JobStatus::Unkillable, false).outcome;
    let mut in_flight = BTreeMap::new();
    in_flight.insert(
        JobId::mint(),
        earlier_job(JobStatus::Running, false).outcome,
    );
    let state = DrainState {
        queue: std::collections::VecDeque::new(),
        in_flight,
        earlier: BTreeMap::from([(earlier_key, earlier)]),
        terminal_holds: BTreeMap::from([(own_terminal.id.clone(), own_terminal)]),
        quiescing: BTreeMap::new(),
        observation_hosts: Vec::new(),
        coordinated_admission: false,
        report_earlier: false,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
    assert_eq!(state.capacity_used(), 3);
    assert!(
        !state.has_earlier_observation_work(),
        "a standalone drain does not poll earlier jobs after its queue empties"
    );
    let coordinated = DrainState {
        coordinated_admission: true,
        ..state
    };
    assert!(
        coordinated.has_earlier_observation_work(),
        "a coordinated empty-queue drain observes held earlier permits"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn policy_round_requires_sampler_and_reports_each_exclusion() {
    #[derive(Default)]
    struct Waiting(std::sync::Mutex<Vec<String>>);
    impl DrainObserver for Waiting {
        fn waiting(&self, _index: usize, reason: &str) {
            self.0.lock().unwrap().push(reason.to_owned());
        }
    }
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-policy-round-{}", JobId::mint()));
    std::fs::create_dir(&root).unwrap();
    let mut target = host("policy", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml("[manifest]\nname = 'policy'\non = 'policy'\nmin_disk_avail = '18446744073709551615'\n[job]\ncommand = ['true']").unwrap();
    let planned = manifest.expand(256).unwrap();
    let mut options = DrainOptions {
        wait_for_completion: false,
        ..DrainOptions::default()
    };
    let events = Waiting::default();
    let report = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &events,
    )
    .await
    .unwrap();
    assert!(report.running.is_empty());
    assert!(
        events
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|reason| reason == "policy: no sampler attached")
    );
    events.0.lock().unwrap().clear();
    options.sampler = Some(std::sync::Arc::new(crate::telemetry::Sampler::new(
        std::time::Duration::ZERO,
    )));
    let report = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &events,
    )
    .await
    .unwrap();
    assert!(report.running.is_empty());
    assert!(
        events
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|reason| reason.starts_with("policy: free disk ") && reason.contains("below")),
        "{:?}",
        events.0
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn window_holds_once_without_contact_and_open_window_places() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Held(AtomicUsize);
    impl DrainObserver for Held {
        fn held(&self, reason: &str) {
            assert!(reason.contains("Europe/Paris"));
            assert!(reason.contains("opens 22:00"));
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    fn outside() -> jiff::Timestamp {
        "2026-10-18T12:00Z".parse().unwrap()
    }
    fn inside() -> jiff::Timestamp {
        "2026-10-18T21:00Z".parse().unwrap()
    }
    let root =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-window-{}", JobId::mint()));
    std::fs::create_dir(&root).unwrap();
    let mut target = host("window", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml("[manifest]\nname = 'window'\non = 'window'\nwindow = { tz = 'Europe/Paris', open = '22:00', close = '06:00' }\n[job]\ncommand = ['true']").unwrap();
    let planned = manifest.expand(256).unwrap();
    let events = Held(AtomicUsize::new(0));
    let mut options = DrainOptions {
        wall_clock: Some(outside),
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    // Advance over three idle polls while no target work is running.
    tokio::time::pause();
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(46),
            crate::schedule::drain_loop::drain(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &events
            )
        )
        .await
        .is_err()
    );
    assert_eq!(events.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        std::fs::read_dir(&root).unwrap().count(),
        0,
        "closed window contacted target state"
    );
    tokio::time::resume();
    options.wall_clock = Some(inside);
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert!(report.unplaced.is_empty());
    assert_eq!(events.0.load(Ordering::Relaxed), 1);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn window_closing_keeps_observing_running_jobs_and_reopens_queue() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    static OPEN: AtomicBool = AtomicBool::new(true);
    struct Events {
        held: AtomicUsize,
        release: std::path::PathBuf,
    }
    impl DrainObserver for Events {
        fn placed(&self, outcome: &JobOutcome) {
            if outcome.index == 0 {
                OPEN.store(false, Ordering::Relaxed);
            }
        }
        fn held(&self, _reason: &str) {
            self.held.fetch_add(1, Ordering::Relaxed);
            std::fs::write(&self.release, "release").unwrap();
        }
        fn finished(&self, outcome: &JobOutcome) {
            if outcome.index == 0 {
                OPEN.store(true, Ordering::Relaxed);
            }
        }
    }
    fn wall_clock() -> jiff::Timestamp {
        if OPEN.load(Ordering::Relaxed) {
            "2026-10-18T21:00Z"
        } else {
            "2026-10-19T12:00Z"
        }
        .parse()
        .unwrap()
    }
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-window-observe-{}", JobId::mint()));
    std::fs::create_dir(&root).unwrap();
    let release = root.join("release");
    let mut target = host("window", &[], 1);
    target.state_root = Some(root.join("state").to_string_lossy().into_owned());
    let command = wait_for_release(&release, std::process::id());
    let manifest = Manifest::from_toml(&format!("[manifest]\nname = 'window-observe'\non = 'window'\nwindow = {{ tz = 'Europe/Paris', open = '22:00', close = '06:00' }}\n[matrix]\nseed = [1, 2]\n[job]\ncommand = ['sh', '-c', {}]", serde_json::to_string(&command).unwrap())).unwrap();
    let planned = manifest.expand(256).unwrap();
    let events = Events {
        held: AtomicUsize::new(0),
        release: release.clone(),
    };
    let options = DrainOptions {
        wall_clock: Some(wall_clock),
        max_parallel: 1,
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await;
    std::fs::write(&release, "release").unwrap();
    let report = result.unwrap().unwrap();
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert_eq!(events.held.load(Ordering::Relaxed), 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// A transport where every exec takes the same, deliberately long time.
///
/// It answers nothing useful — the point is the clock, not the content.
struct Slow {
    delay: std::time::Duration,
}

impl crate::transport::Transport for Slow {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        let delay = self.delay;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Err(crate::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "slow and then silent".to_owned(),
            })
        })
    }
}

/// A local job client whose later polls report an explicit per-job
/// liveness diagnostic. The first poll remains genuine, giving the
/// scheduler an attributable status to preserve.
struct TerminalDiagnosticPolls {
    inner: crate::transport::LocalTransport,
    diagnostic_polls: std::sync::atomic::AtomicUsize,
    diagnostic_frames: std::sync::atomic::AtomicUsize,
    cancellations: std::sync::atomic::AtomicUsize,
    reclaims: std::sync::atomic::AtomicUsize,
    first_attributable_id: std::sync::Mutex<Option<JobId>>,
    last_attributable_status: std::sync::Mutex<Option<JobStatus>>,
}

impl crate::transport::Transport for TerminalDiagnosticPolls {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        Box::pin(async move {
            use base64::Engine as _;

            let script = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .and_then(|encoded| {
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                })
                .and_then(|bytes| String::from_utf8(bytes).ok());
            if let Some(script) = &script {
                if script.contains("op=cancel") {
                    self.cancellations
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if script.contains("SD_TOMB=") {
                    self.reclaims
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            let mut outcome = self.inner.exec(host, command, stdin).await?;
            if script.is_some_and(|script| script.contains("SD_ANY_UNKNOWN=no")) {
                let mut captured_baseline = false;
                if self.first_attributable_id.lock().unwrap().is_none()
                    && let Ok(report) = crate::job::PollReport::parse_complete(&outcome.stdout)
                    && let Some(job) = report.jobs.first()
                    && job.status == JobStatus::Running
                    && job.liveness_error.is_none()
                {
                    *self.first_attributable_id.lock().unwrap() = Some(job.id.clone());
                    *self.last_attributable_status.lock().unwrap() = Some(job.status.clone());
                    captured_baseline = true;
                }
                let diagnostic_round = self
                    .diagnostic_polls
                    .fetch_update(
                        std::sync::atomic::Ordering::Relaxed,
                        std::sync::atomic::Ordering::Relaxed,
                        |round| {
                            (self.first_attributable_id.lock().unwrap().is_some()
                                && !captured_baseline
                                && round < 10)
                                .then_some(round + 1)
                        },
                    )
                    .is_ok();
                if diagnostic_round {
                    let mut changed = false;
                    let mut stdout = String::new();
                    for line in outcome.stdout.lines() {
                        if let Some(row) = line.strip_prefix("job\t") {
                            let mut fields: Vec<&str> = row.split('\t').collect();
                            if matches!(fields.len(), 10 | 11) {
                                // A complete poll cannot encode terminal
                                // status alongside unknown liveness. Keep
                                // the target's running status and inject a
                                // valid diagnostic so the scheduler must
                                // preserve its last attributable status
                                // while bounding observation attempts.
                                fields[1] = "running";
                                fields[9] = "liveness=unknown:missing_process_group_id";
                                stdout.push_str("job\t");
                                stdout.push_str(&fields.join("\t"));
                                stdout.push('\n');
                                changed = true;
                                continue;
                            }
                        }
                        stdout.push_str(line);
                        stdout.push('\n');
                    }
                    if changed {
                        outcome.stdout = stdout;
                        outcome.exit = Some(75);
                        self.diagnostic_frames
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            }
            Ok(outcome)
        })
    }
}

#[cfg(target_os = "linux")]
#[allow(
    clippy::too_many_lines,
    reason = "the diagnostic regression keeps launch, injected observations, safe cleanup, and assertions in order"
)]
#[tokio::test]
async fn repeated_diagnostic_on_owned_job_is_bounded_and_keeps_last_status() {
    use std::sync::atomic::Ordering;

    struct Events {
        placed: std::sync::atomic::AtomicUsize,
        finished: std::sync::atomic::AtomicUsize,
        placed_id: std::sync::Mutex<Option<JobId>>,
    }
    impl DrainObserver for Events {
        fn placed(&self, outcome: &JobOutcome) {
            self.placed.fetch_add(1, Ordering::Relaxed);
            *self.placed_id.lock().unwrap() = Some(outcome.id.clone());
        }
        fn finished(&self, _outcome: &JobOutcome) {
            self.finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-own-terminal-diagnostic-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    let mut target = host("terminal-diagnostic", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    let transport = TerminalDiagnosticPolls {
        inner: crate::transport::LocalTransport::new(),
        diagnostic_polls: std::sync::atomic::AtomicUsize::new(0),
        diagnostic_frames: std::sync::atomic::AtomicUsize::new(0),
        cancellations: std::sync::atomic::AtomicUsize::new(0),
        reclaims: std::sync::atomic::AtomicUsize::new(0),
        first_attributable_id: std::sync::Mutex::new(None),
        last_attributable_status: std::sync::Mutex::new(None),
    };
    let client = JobClient::new(&transport);
    let release_file = root.join("release-payload");
    let command = wait_for_release(&release_file, std::process::id());
    let manifest_text = format!(
        r#"
[manifest]
name = "terminal-diagnostic"
on = "terminal-diagnostic"

[job]
command = ["sh", "-c", "{command}"]

[matrix]
seed = ["running", "queued"]
"#
    );
    let manifest = Manifest::from_toml(&manifest_text).unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        poll_interval: std::time::Duration::from_millis(5),
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let observer = Events {
        placed: std::sync::atomic::AtomicUsize::new(0),
        finished: std::sync::atomic::AtomicUsize::new(0),
        placed_id: std::sync::Mutex::new(None),
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::schedule::drain_loop::drain_with_clock(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &observer,
            &std::time::Instant::now,
        ),
    )
    .await;
    std::fs::write(&release_file, "release\n").unwrap();
    let report = result.ok().and_then(Result::ok);
    let running_id = transport
        .first_attributable_id
        .lock()
        .unwrap()
        .clone()
        .or_else(|| observer.placed_id.lock().unwrap().clone());
    let Some(running_id) = running_id else {
        panic!("the drain did not place an owned job");
    };
    let real_client = JobClient::with_contexts(&transport.inner, client.contexts());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut last_observation = None;
    loop {
        let poll = real_client
            .poll_scoped(
                &target,
                std::slice::from_ref(&running_id),
                crate::launch::PollScope::All,
            )
            .await;
        if let Ok(poll) = poll {
            if let Some(observation) = poll.jobs.iter().find(|job| job.id == running_id) {
                last_observation = Some((
                    observation.status.to_string(),
                    observation.group_alive,
                    observation.supervisor_alive,
                    observation.liveness_error.clone(),
                ));
                if observation.status.is_terminal()
                    && observation.liveness_error.is_none()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                {
                    break;
                }
            } else {
                last_observation = Some(("missing row".to_owned(), false, false, None));
            }
        } else if let Err(error) = poll {
            last_observation = Some((error.to_string(), false, false, None));
        }
        assert!(
            std::time::Instant::now() < deadline,
            "owned payload did not settle cleanly after release: {last_observation:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(transport.diagnostic_polls.load(Ordering::Relaxed), 10);
    assert_eq!(transport.diagnostic_frames.load(Ordering::Relaxed), 10);
    let Some(report) = report else {
        panic!("diagnostic drain did not return within its observation bound");
    };
    assert_eq!(report.finished.len(), 0, "{report:?}");
    assert_eq!(report.running.len(), 1, "{report:?}");
    assert_eq!(report.running[0].status, JobStatus::Running);
    assert_eq!(
        Some(report.running[0].status.clone()),
        transport.last_attributable_status.lock().unwrap().clone()
    );
    assert_eq!(report.unplaced.len(), 1, "{report:?}");
    assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
    assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
    assert_eq!(transport.cancellations.load(Ordering::Relaxed), 0);
    assert_eq!(transport.reclaims.load(Ordering::Relaxed), 0);
}

/// A local job client whose polls report every job `lost` and whose lease
/// reclaim never reaches the target: the shape of a host that answered the
/// poll and then dropped the connection before the reclaim.
#[cfg(target_os = "linux")]
struct LostWithFailingReclaim {
    inner: crate::transport::LocalTransport,
    reclaims: std::sync::atomic::AtomicUsize,
}

#[cfg(target_os = "linux")]
impl crate::transport::Transport for LostWithFailingReclaim {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        Box::pin(async move {
            use base64::Engine as _;

            let script = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .and_then(|encoded| {
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                })
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .unwrap_or_default();
            if script.contains("SD_TOMB=") {
                self.reclaims
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(crate::transport::TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "injected reclaim failure".to_owned(),
                });
            }
            let mut outcome = self.inner.exec(host, command, stdin).await?;
            if script.contains("SD_ANY_UNKNOWN=no") {
                let mut stdout = String::new();
                for line in outcome.stdout.lines() {
                    if let Some(row) = line.strip_prefix("job\t") {
                        let mut fields: Vec<&str> = row.split('\t').collect();
                        if matches!(fields.len(), 10 | 11) {
                            // An attributable, terminal `lost`: dead group,
                            // dead supervisor, no liveness diagnostic.
                            fields[1] = "lost";
                            fields[3] = "no,no";
                            fields[9] = "liveness=ok";
                            stdout.push_str("job\t");
                            stdout.push_str(&fields.join("\t"));
                            stdout.push('\n');
                            continue;
                        }
                    }
                    stdout.push_str(line);
                    stdout.push('\n');
                }
                outcome.stdout = stdout;
            }
            Ok(outcome)
        })
    }
}

/// A reclaim that fails must reach the observer — and through the
/// recorder, the face's warning sink — rather than vanish into `let _`,
/// and must not abort the drain or change the job's reported outcome.
#[cfg(target_os = "linux")]
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the drain, real-payload settling, cleanup, and observer assertions stay in order"
)]
async fn a_failed_lost_job_reclaim_is_reported_and_the_drain_continues() {
    use std::sync::atomic::Ordering;

    #[derive(Default)]
    struct Events {
        finished: std::sync::Mutex<Vec<JobOutcome>>,
        reclaim_failures: std::sync::Mutex<Vec<(JobOutcome, String)>>,
    }
    impl DrainObserver for Events {
        fn finished(&self, outcome: &JobOutcome) {
            self.finished.lock().unwrap().push(outcome.clone());
        }
        fn reclaim_failed(&self, outcome: &JobOutcome, error: &JobClientError) {
            self.reclaim_failures
                .lock()
                .unwrap()
                .push((outcome.clone(), error.to_string()));
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-failed-reclaim-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    let mut target = host("failed-reclaim", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    let transport = LostWithFailingReclaim {
        inner: crate::transport::LocalTransport::new(),
        reclaims: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "failed-reclaim"
on = "failed-reclaim"

[job]
command = ["true"]
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        poll_interval: std::time::Duration::from_millis(5),
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let events = Events::default();
    let warnings = std::sync::Mutex::new(Vec::<String>::new());
    let warn = |message: &str| warnings.lock().unwrap().push(message.to_owned());
    let recorder = Recorder::for_manifest("failed-reclaim")
        .with_inner(&events)
        .reporting_to(&warn);
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::schedule::drain_loop::drain_with_clock(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &recorder,
            &std::time::Instant::now,
        ),
    )
    .await
    .expect("a failed reclaim must not wedge the drain")
    .expect("a failed reclaim must not abort the drain");

    // The real payload is `true`; let its supervisor finish before the
    // state root goes, observed without the lying transport.
    let id = report.finished[0].id.clone();
    let real_client = JobClient::with_contexts(&transport.inner, client.contexts());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let settled = real_client
            .poll_scoped(
                &target,
                std::slice::from_ref(&id),
                crate::launch::PollScope::All,
            )
            .await
            .is_ok_and(|poll| {
                poll.jobs.iter().any(|job| {
                    job.id == id
                        && job.status.is_terminal()
                        && !job.group_alive
                        && !job.supervisor_alive
                })
            });
        if settled {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "payload did not settle"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].status, JobStatus::Lost);
    assert!(report.running.is_empty(), "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    assert_eq!(events.finished.lock().unwrap().len(), 1);
    assert!(transport.reclaims.load(Ordering::Relaxed) >= 1);
    let failures = events.reclaim_failures.lock().unwrap();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0].0.id, id);
    assert_eq!(failures[0].0.status, JobStatus::Lost);
    assert!(
        failures[0].1.contains("injected reclaim failure"),
        "{failures:?}"
    );
    let warnings = warnings.lock().unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].contains("could not reclaim")
            && warnings[0].contains(id.as_str())
            && warnings[0].contains("injected reclaim failure"),
        "{warnings:?}"
    );
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "this regression exercises the complete recovered-origin report and cleanup path"
)]
async fn existing_origin_respects_plain_drain_report_policy() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Events {
        placed: AtomicUsize,
        finished: AtomicUsize,
    }
    impl DrainObserver for Events {
        fn placed(&self, _outcome: &JobOutcome) {
            self.placed.fetch_add(1, Ordering::Relaxed);
        }
        fn finished(&self, _outcome: &JobOutcome) {
            self.finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-existing-origin-report-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = host("existing-origin", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    let prepared = crate::schedule::prepare::prepare_submit(
        r#"
[manifest]
name = "existing-origin-report"
on = "existing-origin"

[job]
command = ["true"]

[matrix]
seed = ["only"]
"#,
        None,
        Some(1),
        &crate::inventory::Limits::default(),
        &|_| Ok(vec![target.clone()]),
    )
    .unwrap();
    let submission_id = "raced-existing-origin";
    let created_at_ms = crate::ring::now_unix_ms();
    let planned = &prepared.planned[0];
    let id = crate::token::stable_job_id(submission_id, "matrix:0", created_at_ms);
    let rendered = planned
        .render(&prepared.manifest, id.as_str(), &target.name)
        .unwrap();
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .submit(
            &target,
            &SubmitRequest {
                command: rendered.command,
                cwd: rendered.cwd,
                env: rendered.env,
                tag: rendered.tag,
                manifest_id: Some(prepared.manifest.manifest.name.clone()),
                axes: planned.axes.clone(),
                slots: planned.slots,
                log_cap_bytes: 0,
                id: Some(id.clone()),
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !client.status(&target, &id).await.unwrap().is_terminal() {
        assert!(
            std::time::Instant::now() < deadline,
            "concurrent existing job did not reach a terminal state"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let observer = Events {
        placed: AtomicUsize::new(0),
        finished: AtomicUsize::new(0),
    };
    let options = DrainOptions {
        max_parallel: 1,
        poll_interval: std::time::Duration::from_millis(5),
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let environment = crate::env::CapturedEnvironment::capture(&[]);
    let report = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &options,
        &observer,
        Some(submission_id),
        Some(created_at_ms),
        &environment,
        None,
        Vec::new(),
        &prepared.hosts,
        false,
        &std::time::Instant::now,
    )
    .await
    .unwrap();
    assert!(report.running.is_empty(), "{report:?}");
    assert!(report.finished.is_empty(), "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    assert_eq!(observer.placed.load(Ordering::Relaxed), 0);
    assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(
                &target,
                std::slice::from_ref(&id),
                crate::launch::PollScope::All,
            )
            .await
            .unwrap();
        if poll.jobs.iter().any(|observation| {
            observation.id == id
                && observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
        }) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "existing-origin job did not become attributable and quiescent"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    std::fs::remove_dir_all(&root).unwrap();
    assert!(!root.exists(), "owned target root remained after cleanup");
}

#[tokio::test]
async fn a_capacity_read_costs_one_slow_host_and_not_all_of_them() {
    // The drain's own reads used to be serial, so a round cost the sum of
    // every host's latency — and on a fleet with a machine down, that is a
    // full `connect_timeout` per host per round. Eight hosts at 200 ms is
    // 1.6 s serially and one 200 ms wait with a bound of eight.
    let transport = Slow {
        delay: std::time::Duration::from_millis(200),
    };
    let client = JobClient::new(&transport);
    let hosts: Vec<Host> = (0..8).map(|n| host(&format!("h{n}"), &[], 1)).collect();

    let started = std::time::Instant::now();
    let candidates = crate::schedule::placement::read_capacity(&client, &hosts).await;
    let elapsed = started.elapsed();

    // Nothing answered, so nothing is a candidate — an unreachable host is
    // not an error here, it is simply not somewhere to place work.
    assert!(candidates.is_empty());
    assert!(
        elapsed < std::time::Duration::from_millis(900),
        "the reads were serial: {elapsed:?} for eight hosts at 200 ms"
    );
}

/// A local target whose GPU probe answers as configured, without running
/// the machine's real `nvidia-smi`.
struct GpuProbe {
    inner: crate::transport::LocalTransport,
    fails: bool,
}

impl crate::transport::Transport for GpuProbe {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        Box::pin(async move {
            use base64::Engine as _;

            let script = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .and_then(|encoded| {
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                })
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
            let probe = script
                .as_ref()
                .is_some_and(|script| script.contains("--query-compute-apps"));
            if !probe {
                return self.inner.exec(host, command, stdin).await;
            }
            if let Some(rest) = script
                .as_deref()
                .and_then(|s| s.split("SD_PLACEMENT_").nth(1))
            {
                let token: String = rest
                    .chars()
                    .take_while(char::is_ascii_alphanumeric)
                    .collect();
                let marker = format!("SD_PLACEMENT_{token}");
                return Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: format!(
                        "{marker} occupancy 0 0 \n{marker} foreign {} 0 \n{marker} readiness 0 0 YWJzZW50Cg==\n{marker} sample_done\n{marker} done\n",
                        i32::from(self.fails)
                    ),
                    ..crate::transport::ExecOutcome::default()
                });
            }
            Ok(crate::transport::ExecOutcome {
                exit: Some(if self.fails { 3 } else { 0 }),
                stderr: if self.fails {
                    "nvidia-smi could not list GPU compute processes".to_owned()
                } else {
                    String::new()
                },
                ..crate::transport::ExecOutcome::default()
            })
        })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_strict_gpu_host_whose_probe_fails_is_not_a_candidate() {
    // An inconclusive foreign-GPU probe used to leave the lease-based free
    // count in place, so the host that opted into protection received work
    // exactly when it could not be checked.
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-strict-gpu-probe-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    let mut target = host("strict", &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    target.strict_gpu = true;
    let hosts = [target];

    for (fails, expected) in [(true, None), (false, Some(1))] {
        let transport = GpuProbe {
            inner: crate::transport::LocalTransport::new(),
            fails,
        };
        let client = JobClient::new(&transport);
        let candidates = crate::schedule::placement::read_capacity(&client, &hosts).await;
        assert_eq!(
            candidates.first().map(|candidate| candidate.free),
            expected,
            "fails={fails}"
        );
    }
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(target_os = "linux")]
#[allow(
    clippy::too_many_lines,
    reason = "the refresh regression coordinates foreign lease release and the held payload through ordered barriers"
)]
#[tokio::test]
async fn an_external_lease_release_is_seen_while_our_long_job_runs() {
    use std::sync::{Arc, Mutex};

    struct Placed {
        indices: Mutex<Vec<usize>>,
        ids: Mutex<BTreeMap<usize, JobId>>,
        changed: tokio::sync::Notify,
    }

    impl DrainObserver for Placed {
        fn placed(&self, outcome: &JobOutcome) {
            self.indices.lock().unwrap().push(outcome.index);
            self.ids
                .lock()
                .unwrap()
                .insert(outcome.index, outcome.id.clone());
            self.changed.notify_waiters();
        }
    }

    impl Placed {
        fn id(&self, index: usize) -> Option<JobId> {
            self.ids.lock().unwrap().get(&index).cloned()
        }

        async fn wait_for(&self, index: usize, timeout: std::time::Duration) -> bool {
            tokio::time::timeout(timeout, async {
                loop {
                    let notified = self.changed.notified();
                    if self.indices.lock().unwrap().contains(&index) {
                        return;
                    }
                    notified.await;
                }
            })
            .await
            .is_ok()
        }
    }

    async fn wait_for_settled(
        client: &JobClient<'_>,
        host: &Host,
        id: &JobId,
        timeout: std::time::Duration,
    ) -> Result<(), String> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let poll = client
                .poll_scoped(
                    host,
                    std::slice::from_ref(id),
                    crate::launch::PollScope::All,
                )
                .await
                .map_err(|error| error.to_string())?;
            if let Some(observation) = poll.jobs.iter().find(|job| &job.id == id)
                && observation.status.is_terminal()
                && observation.liveness_error.is_none()
                && !observation.group_alive
                && !observation.supervisor_alive
            {
                return Ok(());
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("job {id} did not settle cleanly"));
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-capacity-refresh-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    let host = Host {
        name: "refresh".to_owned(),
        addr: "refresh".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 2,
        slots_explicit: true,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(root.to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let transport = crate::transport::LocalTransport::new();
    let external = JobClient::new(&transport);
    let held = external
        .submit(
            &host,
            &crate::jobs::SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sh".to_owned(),
                    "-c".to_owned(),
                    "sleep 30".to_owned(),
                ]),
                slots: 1,
                log_cap_bytes: 0,
                ..crate::jobs::SubmitRequest::default()
            },
        )
        .await
        .unwrap();

    let release_host = host.clone();
    let release_id = held.clone();
    let release_contexts = external.contexts();
    let own_started = root.join("own-started");
    let own_release = root.join("own-release");
    let observer = Arc::new(Placed {
        indices: Mutex::new(Vec::new()),
        ids: Mutex::new(BTreeMap::new()),
        changed: tokio::sync::Notify::new(),
    });
    let release_observer = Arc::clone(&observer);
    let own_started_by_release = own_started.clone();
    let own_release_by_task = own_release.clone();
    let release = tokio::spawn(async move {
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::with_contexts(&transport, release_contexts);
        let result: Result<(), String> = async {
            let start_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !own_started_by_release.exists() {
                if std::time::Instant::now() >= start_deadline {
                    return Err("owned payload did not publish its start marker".to_owned());
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            client
                .cancel(&release_host, &release_id, 1)
                .await
                .map_err(|error| error.to_string())?;
            wait_for_settled(
                &client,
                &release_host,
                &release_id,
                std::time::Duration::from_secs(10),
            )
            .await?;

            let capacity_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let capacity = crate::schedule::placement::read_capacity(
                    &client,
                    std::slice::from_ref(&release_host),
                )
                .await;
                if capacity.iter().any(|candidate| candidate.free >= 1) {
                    break;
                }
                if std::time::Instant::now() >= capacity_deadline {
                    return Err("external lease release did not free one slot".to_owned());
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }

            let own_id = release_observer
                .id(0)
                .ok_or_else(|| "owned placement was not observed".to_owned())?;
            let own_poll = client
                .poll_scoped(
                    &release_host,
                    std::slice::from_ref(&own_id),
                    crate::launch::PollScope::All,
                )
                .await
                .map_err(|error| error.to_string())?;
            let own_observation = own_poll
                .jobs
                .iter()
                .find(|job| job.id == own_id)
                .ok_or_else(|| "owned job disappeared before its release marker".to_owned())?;
            if own_observation.status != JobStatus::Running
                || own_observation.liveness_error.is_some()
                || !own_observation.group_alive
                || !own_observation.supervisor_alive
            {
                return Err(format!(
                    "owned job was not still running after external release: {own_observation:?}"
                ));
            }

            if !release_observer
                .wait_for(1, std::time::Duration::from_secs(10))
                .await
            {
                return Err("queued point was not placed while owned job was held".to_owned());
            }
            if own_release_by_task.exists() {
                return Err("owned payload was released before queued placement".to_owned());
            }
            Ok(())
        }
        .await;

        if result.is_err() {
            let cleanup = client.cancel(&release_host, &release_id, 1).await;
            if let Err(error) = cleanup {
                let _ = std::fs::write(&own_release_by_task, "release\n");
                return Err(format!("could not clean up external job: {error}"));
            }
            if let Err(error) = wait_for_settled(
                &client,
                &release_host,
                &release_id,
                std::time::Duration::from_secs(10),
            )
            .await
            {
                let _ = std::fs::write(&own_release_by_task, "release\n");
                return Err(format!("external job cleanup uncertain: {error}"));
            }
        }
        std::fs::write(&own_release_by_task, "release\n").map_err(|error| error.to_string())?;
        result
    });

    let manifest_text = r#"
[manifest]
name = "external-refresh"
on = "refresh"

[matrix]
seed = ["own", "queued"]

[job]
command = ["sh", "-c", "if [ \"{seed}\" = own ]; then : > __OWN_STARTED__; __OWN_RELEASE__; else true; fi"]
"#
    .replace(
        "__OWN_STARTED__",
        &crate::render::sh_quote(&own_started.to_string_lossy()),
    )
    .replace(
        "__OWN_RELEASE__",
        &wait_for_release(&own_release, std::process::id()),
    );
    let manifest = Manifest::from_toml(&manifest_text).unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 2,
        poll_interval: std::time::Duration::from_millis(20),
        capacity_refresh_interval: std::time::Duration::from_millis(50),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let client = JobClient::new(&transport);
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::schedule::drain_loop::drain_with_clock(
            &client,
            std::slice::from_ref(&host),
            &manifest,
            &planned,
            &options,
            observer.as_ref(),
            &std::time::Instant::now,
        ),
    )
    .await
    .expect("capacity refresh drain timed out")
    .unwrap();
    release
        .await
        .expect("external release task panicked")
        .unwrap();

    assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert_eq!(*observer.indices.lock().unwrap(), vec![0, 1]);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn observation_batches_owned_and_earlier_jobs_once_per_host() {
    struct CountPolls(std::sync::atomic::AtomicUsize);

    impl crate::transport::Transport for CountPolls {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Err(crate::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "counting poll transport".to_owned(),
                })
            })
        }
    }

    let transport = CountPolls(std::sync::atomic::AtomicUsize::new(0));
    let client = JobClient::new(&transport);
    let target = host("batch", &[], 2);
    let owned_id = JobId::mint();
    let earlier_id = JobId::mint();
    let owned = JobOutcome {
        index: 0,
        id: owned_id.clone(),
        host: target.name.clone(),
        tag: Some("owned".to_owned()),
        status: JobStatus::Running,
        slots: 1,
        placed_at_unix_ms: 0,
    };
    let earlier = EarlierJob {
        outcome: JobOutcome {
            index: usize::MAX,
            id: earlier_id.clone(),
            host: target.name.clone(),
            tag: Some("earlier".to_owned()),
            status: JobStatus::Running,
            slots: 1,
            placed_at_unix_ms: 0,
        },
        liveness_uncertain: false,
        release: Release::Done,
    };
    let queued = job(1, &[]);
    let mut state = DrainState {
        queue: std::collections::VecDeque::from([&queued]),
        in_flight: BTreeMap::from([(owned_id, owned)]),
        earlier: BTreeMap::from([((target.name.clone(), earlier_id), earlier)]),
        terminal_holds: BTreeMap::new(),
        quiescing: BTreeMap::new(),
        observation_hosts: vec![target],
        coordinated_admission: false,
        report_earlier: false,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 1,
        report: DrainReport::default(),
    };
    let options = DrainOptions {
        poll_interval: std::time::Duration::ZERO,
        ..DrainOptions::default()
    };

    let mut admission = None;
    let (_, polled, unavailable) = crate::schedule::drain_loop::observe_round(
        &client,
        &options,
        &SilentObserver,
        &mut state,
        &mut admission,
    )
    .await;

    assert_eq!(transport.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert_eq!(polled, Some(0));
    assert!(unavailable);
}

#[test]
fn a_drain_report_counts_success_and_failure_separately() {
    let outcome = |status| JobOutcome {
        index: 0,
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        host: "a".to_owned(),
        tag: None,
        status,
        slots: 1,
        placed_at_unix_ms: 0,
    };
    let report = DrainReport {
        finished: vec![
            outcome(JobStatus::Exited(0)),
            outcome(JobStatus::Exited(1)),
            outcome(JobStatus::Killed),
            outcome(JobStatus::Lost),
        ],
        ..DrainReport::default()
    };
    assert_eq!(report.succeeded(), 1);
    assert_eq!(report.failed(), 3);
}

#[derive(Default)]
struct Reasons(std::sync::Mutex<Vec<String>>);

impl DrainObserver for Reasons {
    fn waiting(&self, _index: usize, reason: &str) {
        self.0.lock().unwrap().push(reason.to_owned());
    }
}

impl Reasons {
    fn any(&self, needle: &str) -> bool {
        self.count(needle) > 0
    }

    fn count(&self, needle: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.contains(needle))
            .count()
    }
}

/// One local host in its own scratch state root, for the drains.
fn scratch_host(name: &str, label: &str) -> (Host, std::path::PathBuf) {
    let root =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-{label}-{}", JobId::mint()));
    std::fs::create_dir(&root).unwrap();
    let mut target = host(name, &[], 1);
    target.state_root = Some(root.to_string_lossy().into_owned());
    (target, root)
}

/// A weekday reservation keeps a broad drain off the host on other days,
/// says why, and yields to the day itself and to the host's own name.
#[cfg(unix)]
#[tokio::test]
async fn a_reserved_host_takes_broad_work_only_on_its_days_or_by_name() {
    fn friday() -> jiff::Timestamp {
        // 23:30 on Friday in Paris.
        "2026-10-23T21:30Z".parse().unwrap()
    }
    fn saturday() -> jiff::Timestamp {
        // 00:30 on Saturday in Paris.
        "2026-10-23T22:30Z".parse().unwrap()
    }
    let (mut target, root) = scratch_host("w1", "reserve");
    target.reserve = Some(crate::inventory::Reservation {
        tz: "Europe/Paris".to_owned(),
        days: vec![
            crate::inventory::Weekday::Sat,
            crate::inventory::Weekday::Sun,
        ],
    });
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let broad =
        Manifest::from_toml("[manifest]\nname = 'reserve'\non = '@all'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = broad.expand(256).unwrap();
    let mut options = DrainOptions {
        wall_clock: Some(friday),
        wait_for_completion: false,
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let events = Reasons::default();
    let report = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&target),
        &broad,
        &planned,
        &options,
        &events,
    )
    .await
    .unwrap();
    assert!(
        report.running.is_empty() && report.finished.is_empty(),
        "{report:?}"
    );
    assert!(
        events.any("w1: reserved for sat, sun (Europe/Paris); name the host to use it"),
        "{:?}",
        events.0
    );

    options.wait_for_completion = true;
    for (clock, manifest) in [
        (saturday as fn() -> jiff::Timestamp, broad.clone()),
        (
            friday,
            Manifest::from_toml(
                "[manifest]\nname = 'reserve'\non = 'w1'\n[job]\ncommand = ['true']",
            )
            .unwrap(),
        ),
    ] {
        options.wall_clock = Some(clock);
        let planned = manifest.expand(256).unwrap();
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            crate::schedule::drain_loop::drain(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &Reasons::default(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(report.finished.len(), 1, "{report:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A host window holds a drain's queued work, even work naming the host
/// exactly, says why, and places it once the window opens; nothing is
/// cancelled or reported unplaced meanwhile.
#[cfg(unix)]
#[tokio::test]
async fn a_closed_host_window_holds_a_drain_until_it_opens() {
    static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn clock() -> jiff::Timestamp {
        // 16:00 in Paris for the first rounds, then 22:30.
        if CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 3 {
            "2026-10-29T15:00Z".parse().unwrap()
        } else {
            "2026-10-29T21:30Z".parse().unwrap()
        }
    }
    let (mut target, root) = scratch_host("w1", "host-window");
    target.window = Some(crate::manifest::Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    });
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'window'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wall_clock: Some(clock),
        wait_for_completion: true,
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        events.any("w1: host window closed — Europe/Paris 16:00, opens 22:00"),
        "{:?}",
        events.0
    );
    assert!(
        events.any(
            "every host in this job's own `on` set with a free slot is closed or reserved now"
        ),
        "{:?}",
        events.0
    );
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// A window that closes between a round's clock and its launch launches
/// nothing: the launch is judged again on a fresh clock, the job waits with
/// the reason and places once the window reopens, unplaced never.
#[cfg(unix)]
#[tokio::test]
async fn a_window_that_closes_during_a_round_launches_nothing_after_it() {
    static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn clock() -> jiff::Timestamp {
        // The round's read at 05:59:30 in Paris, the launch check at
        // 06:00:30, then closed until 22:30.
        match CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 => "2026-10-29T04:59:30Z".parse().unwrap(),
            1..=3 => "2026-10-29T05:00:30Z".parse().unwrap(),
            _ => "2026-10-29T21:30Z".parse().unwrap(),
        }
    }
    let (mut target, root) = scratch_host("w1", "window-mid-round");
    target.window = Some(crate::manifest::Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    });
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'late'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wall_clock: Some(clock),
        wait_for_completion: true,
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        events.any(
            "w1: host window closed — Europe/Paris 06:00, opens 22:00 (2026-10-29T22:00+01:00); \
             nothing new starts here until it opens; it closed after this round began, so nothing \
             launched there"
        ),
        "{:?}",
        events.0
    );
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// What a drain says when `w1`'s window, 22:00–06:00 in Paris, closed
/// between the round's clock and a launch there.
const CLOSED_AT_LAUNCH: &str = "w1: host window closed — Europe/Paris 06:00, opens 22:00 \
     (2026-10-29T22:00+01:00); nothing new starts here until it opens; it closed after this \
     round began, so nothing launched there";

/// A run fence shaped like `RunMatrixAdmission`: the first `admit` of a member
/// reserves it on its host and pins it there, and a repeat for the same
/// member, job and host re-enters that one reservation. Only a launch settles
/// it. It reads the client clock at each admission and acknowledged launch,
/// and runs `during_admit` inside the awaited admission, where the
/// authority's work gives a window time to close.
struct PinningFence {
    clock: fn() -> jiff::Timestamp,
    during_admit: fn(),
    permits: BTreeMap<String, (String, String)>,
    admitted_at: Vec<jiff::Timestamp>,
    launched: Vec<(String, String, jiff::Timestamp)>,
}

impl PinningFence {
    fn new(clock: fn() -> jiff::Timestamp, during_admit: fn()) -> Self {
        Self {
            clock,
            during_admit,
            permits: BTreeMap::new(),
            admitted_at: Vec::new(),
            launched: Vec::new(),
        }
    }
}

impl crate::schedule::MatrixAdmission for PinningFence {
    fn pinned_host(&self, member_id: &str) -> Option<String> {
        self.permits.get(member_id).map(|(_, host)| host.clone())
    }

    fn admit<'a>(
        &'a mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, JobClientError>> + Send + 'a>,
    > {
        let member_id = member_id.to_owned();
        let permit = (job_id.to_owned(), host.to_owned());
        Box::pin(async move {
            self.admitted_at.push((self.clock)());
            (self.during_admit)();
            let held = self
                .permits
                .entry(member_id)
                .or_insert_with(|| permit.clone());
            Ok(*held == permit)
        })
    }

    fn submitted<'a>(
        &'a mut self,
        _member_id: &str,
        job_id: &str,
        host: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JobClientError>> + Send + 'a>>
    {
        self.launched
            .push((job_id.to_owned(), host.to_owned(), (self.clock)()));
        Box::pin(async { Ok(()) })
    }
}

/// Drains one job on `w1`, open 22:00–06:00 in Paris, on `clock` and
/// through `fence`, as a coordinated run does: stable job IDs and an awaited
/// admission before each launch.
async fn drain_windowed_through(
    fence: &mut PinningFence,
    clock: fn() -> jiff::Timestamp,
    label: &str,
) -> (DrainReport, Reasons) {
    let (mut target, root) = scratch_host("w1", label);
    target.window = Some(crate::manifest::Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    });
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'fenced'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wall_clock: Some(clock),
        wait_for_completion: true,
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain_with_clock_and_submission_id(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
            Some("window-fence"),
            Some(1_790_000_000_000),
            &crate::env::CapturedEnvironment::default(),
            Some(fence),
            Vec::new(),
            std::slice::from_ref(&target),
            false,
            &std::time::Instant::now,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    (report, events)
}

/// A window that closes while the coordinated admission is awaited launches
/// nothing: the launch is judged again once the admission returns, so nothing
/// reaches the target, and the job waits with the reason, pinned by the
/// reservation it took, which its launch re-enters once the window reopens.
#[cfg(unix)]
#[tokio::test]
async fn a_window_that_closes_during_admission_launches_nothing_after_it() {
    use std::sync::atomic::Ordering::SeqCst;
    static ADMITTING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    static CLOSED_READS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn clock() -> jiff::Timestamp {
        // 05:59:30 in Paris until the first admission, which outlasts
        // the 06:00 closing; 06:00:30 for the next three reads, then 22:30.
        if !ADMITTING.load(SeqCst) {
            "2026-10-29T04:59:30Z".parse().unwrap()
        } else if CLOSED_READS.fetch_add(1, SeqCst) < 3 {
            "2026-10-29T05:00:30Z".parse().unwrap()
        } else {
            "2026-10-29T21:30Z".parse().unwrap()
        }
    }
    fn outlast_the_window() {
        ADMITTING.store(true, SeqCst);
    }
    let reopened: jiff::Timestamp = "2026-10-29T21:30Z".parse().unwrap();
    let mut fence = PinningFence::new(clock, outlast_the_window);
    let (report, events) = drain_windowed_through(&mut fence, clock, "window-admission").await;

    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    let launched = (report.finished[0].id.as_str().to_owned(), "w1".to_owned());
    assert_eq!(
        fence.launched,
        [(launched.0.clone(), launched.1.clone(), reopened)],
        "the only launch is acknowledged after the window reopened"
    );
    assert_eq!(events.count(CLOSED_AT_LAUNCH), 1, "{:?}", events.0);
    assert_eq!(
        fence.admitted_at,
        ["2026-10-29T04:59:30Z".parse().unwrap(), reopened],
        "the launch re-entered the admission taken as the window closed"
    );
    assert_eq!(
        fence.permits,
        BTreeMap::from([("matrix:0".to_owned(), launched)]),
        "one reservation, held by the launched job, never a second"
    );
}

/// A window already closed at the launch check takes no admission, so the
/// member is never pinned to a host it cannot use; it is admitted and
/// launched once the window reopens.
#[cfg(unix)]
#[tokio::test]
async fn a_window_closed_before_admission_takes_no_reservation() {
    static CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn clock() -> jiff::Timestamp {
        // The round's read at 05:59:30 in Paris, the launch check at
        // 06:00:30, then closed until 22:30.
        match CALLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 => "2026-10-29T04:59:30Z".parse().unwrap(),
            1..=3 => "2026-10-29T05:00:30Z".parse().unwrap(),
            _ => "2026-10-29T21:30Z".parse().unwrap(),
        }
    }
    let reopened: jiff::Timestamp = "2026-10-29T21:30Z".parse().unwrap();
    let mut fence = PinningFence::new(clock, || {});
    let (report, events) =
        drain_windowed_through(&mut fence, clock, "window-before-admission").await;

    assert_eq!(events.count(CLOSED_AT_LAUNCH), 1, "{:?}", events.0);
    assert_eq!(fence.admitted_at, [reopened]);
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(
        fence.launched,
        [(
            report.finished[0].id.as_str().to_owned(),
            "w1".to_owned(),
            reopened
        )]
    );
}

/// A host whose probe contradicts its pinned identity is excluded with the
/// reason, the drain places elsewhere, and a job that can only land on that
/// host refuses instead of waiting for it.
#[cfg(unix)]
#[tokio::test]
async fn a_host_that_is_not_its_pinned_machine_is_excluded_or_refused() {
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let (mut impostor, impostor_root) = scratch_host("w1", "identity-a");
    impostor.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: Some("00000000000000000000000000000000".to_owned()),
        hostname: None,
    });
    let (honest, honest_root) = scratch_host("w2", "identity-b");
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'identity'\non = '@all'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    };

    let error = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&impostor),
        &manifest,
        &planned,
        &options,
        &Reasons::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, JobClientError::IdentityMismatch { host, field: "machine_id", .. } if host == "w1"),
        "{error:?}"
    );
    assert_eq!(
        crate::contract::ErrorCode::from(&error),
        crate::contract::ErrorCode::IdentityMismatch
    );

    let events = Reasons::default();
    let both = [impostor.clone(), honest.clone()];
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(&client, &both, &manifest, &planned, &options, &events),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].host, "w2");
    assert!(
        events.any("w1: not the machine the inventory describes: machine_id expected"),
        "{:?}",
        events.0
    );

    // The probed values themselves pass.
    let probed = crate::capability::probe(&transport, &honest).await.unwrap();
    let mut pinned = honest.clone();
    pinned.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: probed.machine_id.clone().map(|id| id.to_uppercase()),
        hostname: Some(probed.hostname.clone()),
    });
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&pinned),
            &manifest,
            &planned,
            &options,
            &Reasons::default(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    for root in [impostor_root, honest_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A local target on which one named host never answers.
struct OneDown {
    inner: crate::transport::LocalTransport,
    down: &'static str,
}

impl crate::transport::Transport for OneDown {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        if host.name == self.down {
            return Box::pin(async move {
                Err(crate::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "down for this test".to_owned(),
                })
            });
        }
        self.inner.exec(host, command, stdin)
    }
}

/// Waits until every job in `ids` has finished on `target` and its supervisor
/// has exited, so the scratch root under it can be removed.
async fn settle(client: &JobClient<'_>, target: &Host, ids: &[JobId]) {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let poll = client.poll(target, ids).await.unwrap();
            if ids.iter().all(|id| {
                poll.jobs.iter().any(|job| {
                    job.id == *id
                        && !job.supervisor_alive
                        && job.reconcile(&poll.boot_id).is_terminal()
                })
            }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// A two-job sweep named `label` on `on`, each job running `command` (a TOML
/// array).
fn sweep(label: &str, on: &str, command: &str) -> Manifest {
    Manifest::from_toml(&format!(
        "[manifest]\nname = '{label}'\non = '{on}'\n[matrix]\nseed = [1, 2]\n[job]\ncommand = {command}"
    ))
    .unwrap()
}

fn quick_options() -> DrainOptions {
    DrainOptions {
        poll_interval: std::time::Duration::from_millis(5),
        log_cap_bytes: 0,
        ..DrainOptions::default()
    }
}

/// A round after one that placed nothing and saw nothing finish asks no host
/// for room, so the queued job hears that it waits once per placement or
/// finish, not once per 5 ms round while the first job runs.
#[cfg(unix)]
#[tokio::test]
async fn a_round_with_nothing_new_reads_no_capacity() {
    let (target, root) = scratch_host("w1", "unchanged-round");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("unchanged-round", "w1", "['sleep', '0.5']");
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        capacity_refresh_interval: std::time::Duration::from_secs(3600),
        ..quick_options()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 2, "{report:?}");
    // About a hundred rounds pass while the first job sleeps; asking every
    // one of them would wait the second job that many times.
    let waits = events.count("no host with a free slot and the required tags");
    assert!((1..10).contains(&waits), "{waits} waits: {:?}", events.0);
    std::fs::remove_dir_all(root).unwrap();
}

/// Under an active policy, a host that gave no reading sits the round out as
/// unsampled, and the job goes to the host that answered.
#[cfg(unix)]
#[tokio::test]
async fn a_policy_round_names_a_silent_host_as_unsampled() {
    let (target, root) = scratch_host("w1", "unsampled");
    let hosts = [target, host("w2", &[], 1)];
    let transport = OneDown {
        inner: crate::transport::LocalTransport::new(),
        down: "w2",
    };
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'unsampled'\non = '@all'\nmin_disk_avail = '1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        sampler: Some(std::sync::Arc::new(crate::telemetry::Sampler::new(
            std::time::Duration::ZERO,
        ))),
        ..quick_options()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(&client, &hosts, &manifest, &planned, &options, &events),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].host, "w1");
    assert!(events.any("w2: no telemetry sample"), "{:?}", events.0);
    std::fs::remove_dir_all(root).unwrap();
}

/// A placement cap ends the round at the cap even while the host has room,
/// and the drain places nothing after it.
#[cfg(unix)]
#[tokio::test]
async fn a_placement_cap_stops_the_round_with_room_left() {
    let (mut target, root) = scratch_host("w1", "placement-cap");
    target.slots = 2;
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("placement-cap", "w1", "['true']");
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_placements: Some(1),
        ..quick_options()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        report
            .finished
            .iter()
            .map(|job| job.index)
            .collect::<Vec<_>>(),
        [0],
        "{report:?}"
    );
    assert!(report.running.is_empty() && report.unplaced.is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

/// A job whose own `on` set names several hosts is never refused because one
/// of them fails its identity check; it goes to another.
#[cfg(unix)]
#[tokio::test]
async fn a_several_host_set_places_past_an_impostor() {
    let (mut impostor, impostor_root) = scratch_host("w1", "set-impostor-a");
    impostor.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: Some("00000000000000000000000000000000".to_owned()),
        hostname: None,
    });
    let (honest, honest_root) = scratch_host("w2", "set-impostor-b");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'set-impostor'\non = '@all'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        host_sets: BTreeMap::from([(
            "@all".to_owned(),
            std::collections::BTreeSet::from(["w1".to_owned(), "w2".to_owned()]),
        )]),
        ..quick_options()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            &[impostor, honest],
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].host, "w2");
    assert!(
        events.any("w1: not the machine the inventory describes"),
        "{:?}",
        events.0
    );
    for root in [impostor_root, honest_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A job whose own `on` set has no host that answered waits with that reason
/// while other hosts answer, and nothing is launched elsewhere.
#[cfg(unix)]
#[tokio::test]
async fn a_job_whose_own_set_is_unreachable_says_so() {
    let (target, root) = scratch_host("w1", "set-unreachable");
    let hosts = [target, host("w2", &[], 1)];
    let transport = OneDown {
        inner: crate::transport::LocalTransport::new(),
        down: "w2",
    };
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'set-unreachable'\non = 'w2'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wait_for_completion: false,
        host_sets: BTreeMap::from([(
            "w2".to_owned(),
            std::collections::BTreeSet::from(["w2".to_owned()]),
        )]),
        ..quick_options()
    };
    let events = Reasons::default();
    let report =
        crate::schedule::drain_loop::drain(&client, &hosts, &manifest, &planned, &options, &events)
            .await
            .unwrap();
    assert!(
        report.running.is_empty() && report.finished.is_empty() && report.unplaced.is_empty(),
        "{report:?}"
    );
    assert_eq!(
        events.count("no host in this job's own `on` set is reachable"),
        1,
        "{:?}",
        events.0
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A job whose template no longer renders leaves the queue unplaced with the
/// reason, and the same round goes on to launch the next job.
#[cfg(unix)]
#[tokio::test]
async fn a_job_that_fails_to_render_is_unplaced_and_the_round_goes_on() {
    let (target, root) = scratch_host("w1", "render-failure");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("render-failure", "w1", "['echo', '{seed}']");
    let mut planned = manifest.expand(256).unwrap();
    planned[0].axes.clear();
    let options = DrainOptions {
        wait_for_completion: false,
        ..quick_options()
    };
    let report = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &Reasons::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.unplaced.len(), 1, "{report:?}");
    assert_eq!(report.unplaced[0].0, 0);
    assert!(report.unplaced[0].1.contains("seed"), "{report:?}");
    assert_eq!(
        report
            .running
            .iter()
            .map(|job| job.index)
            .collect::<Vec<_>>(),
        [1],
        "{report:?}"
    );
    settle(&client, &target, &[report.running[0].id.clone()]).await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A slot another client claims between the round's read and the launch
/// leaves the job queued rather than unplaced, and that host full for the
/// rest of the round. Two inventory names for one state root make the race
/// deterministic: the second job reads a free slot the first one took.
#[cfg(unix)]
#[tokio::test]
async fn a_slot_lost_between_read_and_claim_keeps_the_job_queued() {
    let (first, root) = scratch_host("w1", "lost-slot");
    let mut second = first.clone();
    second.name = "w2".to_owned();
    second.addr = "w2".to_owned();
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("lost-slot", "@all", "['sleep', '0.3']");
    let planned = manifest.expand(256).unwrap();
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            &[first, second],
            &manifest,
            &planned,
            &quick_options(),
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert!(report.unplaced.is_empty(), "{report:?}");
    assert!(
        events.any("no host with a free slot and the required tags"),
        "{:?}",
        events.0
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A launch the target refuses leaves the queue unplaced with the target's
/// reason, and the same round goes on to the next job.
#[cfg(unix)]
#[tokio::test]
async fn a_refused_launch_is_unplaced_and_the_round_goes_on() {
    let (target, root) = scratch_host("w1", "refused-launch");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("refused-launch", "w1", "['true']");
    let mut planned = manifest.expand(256).unwrap();
    for job in &mut planned {
        job.slots = 0;
    }
    let options = DrainOptions {
        wait_for_completion: false,
        max_tenants: Some(0),
        ..quick_options()
    };
    let report = crate::schedule::drain_loop::drain(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &Reasons::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        report
            .unplaced
            .iter()
            .map(|(index, _)| *index)
            .collect::<Vec<_>>(),
        [0, 1],
        "{report:?}"
    );
    assert!(
        report
            .unplaced
            .iter()
            .all(|(_, reason)| reason.contains("limits.max_tenants = 0")),
        "{report:?}"
    );
    assert!(report.running.is_empty(), "{report:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// A coordinated run that answers each admission and launch acknowledgement
/// as scripted, pins every member to `pinned` when set, and records the job
/// IDs it was asked about.
struct Scripted {
    admit: fn() -> Result<bool, JobClientError>,
    submitted: fn() -> Result<(), JobClientError>,
    pinned: Option<&'static str>,
    admitted: Vec<String>,
    acknowledged: Vec<String>,
}

impl Scripted {
    fn new(
        admit: fn() -> Result<bool, JobClientError>,
        submitted: fn() -> Result<(), JobClientError>,
    ) -> Self {
        Self {
            admit,
            submitted,
            pinned: None,
            admitted: Vec::new(),
            acknowledged: Vec::new(),
        }
    }
}

impl crate::schedule::MatrixAdmission for Scripted {
    fn pinned_host(&self, _member_id: &str) -> Option<String> {
        self.pinned.map(str::to_owned)
    }

    fn admit<'a>(
        &'a mut self,
        _member_id: &str,
        job_id: &str,
        _host: &str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, JobClientError>> + Send + 'a>,
    > {
        self.admitted.push(job_id.to_owned());
        let answer = (self.admit)();
        Box::pin(async move { answer })
    }

    fn submitted<'a>(
        &'a mut self,
        _member_id: &str,
        job_id: &str,
        _host: &str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JobClientError>> + Send + 'a>>
    {
        self.acknowledged.push(job_id.to_owned());
        let answer = (self.submitted)();
        Box::pin(async move { answer })
    }
}

/// Drains one job on a scratch `w1` through `fence` without waiting for it,
/// then lets whatever reached the target finish before removing its root.
async fn drain_scripted(
    fence: &mut Scripted,
    label: &str,
) -> (Result<DrainReport, JobClientError>, Reasons) {
    let (target, root) = scratch_host("w1", label);
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'scripted'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wait_for_completion: false,
        ..quick_options()
    };
    let events = Reasons::default();
    let result = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &events,
        None,
        None,
        &crate::env::CapturedEnvironment::default(),
        Some(&mut *fence),
        Vec::new(),
        std::slice::from_ref(&target),
        false,
        &std::time::Instant::now,
    )
    .await;
    let launched = fence
        .acknowledged
        .iter()
        .map(|id| id.parse::<JobId>().unwrap())
        .collect::<Vec<_>>();
    settle(&client, &target, &launched).await;
    std::fs::remove_dir_all(root).unwrap();
    (result, events)
}

/// A coordinated run at its concurrency cap stops the round with the reason
/// and launches nothing.
#[cfg(unix)]
#[tokio::test]
async fn a_full_coordinated_run_stops_the_round_without_launching() {
    let mut fence = Scripted::new(|| Ok(false), || Ok(()));
    let (result, events) = drain_scripted(&mut fence, "run-full").await;
    let report = result.unwrap();
    assert!(
        report.running.is_empty() && report.unplaced.is_empty(),
        "{report:?}"
    );
    assert_eq!(fence.admitted.len(), 1);
    assert!(fence.acknowledged.is_empty());
    assert_eq!(
        events.count("the coordinated run concurrency cap is full"),
        1,
        "{:?}",
        events.0
    );
}

/// A coordinated admission that fails ends the drain with its error before
/// anything is launched.
#[cfg(unix)]
#[tokio::test]
async fn a_failed_coordinated_admission_ends_the_drain_unlaunched() {
    let mut fence = Scripted::new(|| Err(JobClientError::RunAuthorityRequired), || Ok(()));
    let (result, _) = drain_scripted(&mut fence, "admission-failure").await;
    assert!(
        matches!(result, Err(JobClientError::RunAuthorityRequired)),
        "{result:?}"
    );
    assert_eq!(fence.admitted.len(), 1);
    assert!(fence.acknowledged.is_empty());
}

/// Without a run ID, a coordinated run that cannot record an acknowledged
/// launch ends the drain with that error as it is, unwrapped.
#[cfg(unix)]
#[tokio::test]
async fn an_unrecorded_launch_without_a_run_id_returns_the_error_as_is() {
    let mut fence = Scripted::new(|| Ok(true), || Err(JobClientError::TokenAuthorityRequired));
    let (result, _) = drain_scripted(&mut fence, "unrecorded-launch").await;
    assert!(
        matches!(result, Err(JobClientError::TokenAuthorityRequired)),
        "{result:?}"
    );
    assert_eq!(fence.admitted, fence.acknowledged);
    assert_eq!(fence.acknowledged.len(), 1);
}

/// Counts the drain's own jobs between placement and finish, and keeps the
/// most that ever ran at once.
#[derive(Default)]
struct Concurrency(std::sync::Mutex<(usize, usize)>);

impl DrainObserver for Concurrency {
    fn placed(&self, _outcome: &JobOutcome) {
        let mut counts = self.0.lock().unwrap();
        counts.0 += 1;
        counts.1 = counts.1.max(counts.0);
    }

    fn finished(&self, _outcome: &JobOutcome) {
        self.0.lock().unwrap().0 -= 1;
    }
}

/// `max_parallel` caps how many of the drain's jobs run at once, even on a
/// host with room for more.
#[cfg(unix)]
#[tokio::test]
async fn max_parallel_caps_running_jobs_below_the_hosts_room() {
    let (mut target, root) = scratch_host("w1", "parallel-cap");
    target.slots = 2;
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("parallel-cap", "w1", "['true']");
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        ..quick_options()
    };
    let running = Concurrency::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &running,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert_eq!(running.0.lock().unwrap().1, 1);
}

/// A round with one free slot on each of two hosts puts one job on each,
/// without first trying the host it has just filled.
#[cfg(unix)]
#[tokio::test]
async fn a_round_fills_each_host_once_without_retrying_a_full_one() {
    let (first, first_root) = scratch_host("w1", "spread-a");
    let (second, second_root) = scratch_host("w2", "spread-b");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("spread", "@all", "['sleep', '0.3']");
    let planned = manifest.expand(256).unwrap();
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            &[first, second],
            &manifest,
            &planned,
            &quick_options(),
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    for root in [first_root, second_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
    let mut hosts = report
        .finished
        .iter()
        .map(|job| job.host.as_str())
        .collect::<Vec<_>>();
    hosts.sort_unstable();
    assert_eq!(hosts, ["w1", "w2"], "{report:?}");
    assert!(!events.any("no host with a free slot"), "{:?}", events.0);
}

/// Records why jobs wait, and creates `release` the second time the drain
/// says a job waits for a free slot.
struct ReleaseOnSecondWait {
    reasons: Reasons,
    release: std::path::PathBuf,
}

impl DrainObserver for ReleaseOnSecondWait {
    fn waiting(&self, index: usize, reason: &str) {
        self.reasons.waiting(index, reason);
        if self.reasons.count("no host with a free slot") == 2 {
            std::fs::write(&self.release, b"").unwrap();
        }
    }
}

/// The round after a placement asks the fleet for room again while the
/// placed job still runs: the placement showed the fleet had room, and it
/// may have more.
#[cfg(unix)]
#[tokio::test]
async fn a_placement_makes_the_next_round_ask_for_room_again() {
    let (target, root) = scratch_host("w1", "ask-after-placement");
    let release = root.join("release");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    // Each job waits up to five seconds for `release`, which only a second
    // capacity read before the first job finishes creates.
    let manifest = sweep(
        "ask-after-placement",
        "w1",
        &format!(
            "['sh', '-c', 'i=0; while [ ! -e {r} ] && [ $i -lt 250 ]; do sleep 0.02; i=$((i+1)); done; test -e {r}']",
            r = release.display()
        ),
    );
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        capacity_refresh_interval: std::time::Duration::from_secs(3600),
        ..quick_options()
    };
    let events = ReleaseOnSecondWait {
        reasons: Reasons::default(),
        release,
    };
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert_eq!(report.failed(), 0, "{report:?}");
}

/// A coordinated member pinned to one host of its job's several-host `on`
/// set launches on that host, not on another member of the set.
#[cfg(unix)]
#[tokio::test]
async fn a_pinned_member_launches_on_its_host_within_its_own_set() {
    let (first, first_root) = scratch_host("w1", "pinned-set-a");
    let (second, second_root) = scratch_host("w2", "pinned-set-b");
    let hosts = [first, second];
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'pinned-set'\non = '@all'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wait_for_completion: false,
        host_sets: BTreeMap::from([(
            "@all".to_owned(),
            std::collections::BTreeSet::from(["w1".to_owned(), "w2".to_owned()]),
        )]),
        ..quick_options()
    };
    let mut fence = Scripted::new(|| Ok(true), || Ok(()));
    fence.pinned = Some("w2");
    let report = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &client,
        &hosts,
        &manifest,
        &planned,
        &options,
        &Reasons::default(),
        None,
        None,
        &crate::env::CapturedEnvironment::default(),
        Some(&mut fence),
        Vec::new(),
        &hosts,
        false,
        &std::time::Instant::now,
    )
    .await
    .unwrap();
    for job in &report.running {
        let target = hosts.iter().find(|host| host.name == job.host).unwrap();
        settle(&client, target, std::slice::from_ref(&job.id)).await;
    }
    for root in [first_root, second_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
    assert_eq!(
        report
            .running
            .iter()
            .map(|job| job.host.as_str())
            .collect::<Vec<_>>(),
        ["w2"],
        "{report:?}"
    );
}

/// Under an active policy, a host refused for its identity is named for that
/// alone, never also as unsampled.
#[cfg(unix)]
#[tokio::test]
async fn a_policy_round_names_an_impostor_only_for_its_identity() {
    let (mut impostor, impostor_root) = scratch_host("w1", "policy-impostor-a");
    impostor.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: Some("00000000000000000000000000000000".to_owned()),
        hostname: None,
    });
    let (honest, honest_root) = scratch_host("w2", "policy-impostor-b");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'policy-impostor'\non = '@all'\nmin_disk_avail = '1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        sampler: Some(std::sync::Arc::new(crate::telemetry::Sampler::new(
            std::time::Duration::ZERO,
        ))),
        ..quick_options()
    };
    let events = Reasons::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            &[impostor, honest],
            &manifest,
            &planned,
            &options,
            &events,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    for root in [impostor_root, honest_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
    assert_eq!(report.finished.len(), 1, "{report:?}");
    assert_eq!(report.finished[0].host, "w2");
    assert!(
        events.any("w1: not the machine the inventory describes"),
        "{:?}",
        events.0
    );
    assert!(!events.any("w1: no telemetry sample"), "{:?}", events.0);
}

/// A job whose own `on` set names one host refuses when that host is not the
/// machine its entry pins, even while another host would answer.
#[cfg(unix)]
#[tokio::test]
async fn a_job_whose_one_host_set_is_an_impostor_refuses() {
    let (mut impostor, impostor_root) = scratch_host("w1", "sole-impostor-a");
    impostor.identity = Some(crate::inventory::ExpectedIdentity {
        machine_id: Some("00000000000000000000000000000000".to_owned()),
        hostname: None,
    });
    let (honest, honest_root) = scratch_host("w2", "sole-impostor-b");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'sole-impostor'\non = 'w1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wait_for_completion: false,
        host_sets: BTreeMap::from([(
            "w1".to_owned(),
            std::collections::BTreeSet::from(["w1".to_owned()]),
        )]),
        ..quick_options()
    };
    let result = crate::schedule::drain_loop::drain(
        &client,
        &[impostor, honest],
        &manifest,
        &planned,
        &options,
        &Reasons::default(),
    )
    .await;
    for root in [impostor_root, honest_root] {
        std::fs::remove_dir_all(root).unwrap();
    }
    assert!(
        matches!(&result, Err(JobClientError::IdentityMismatch { host, .. }) if host == "w1"),
        "{result:?}"
    );
}

/// Everything a drain told its observer, in order of kind.
#[derive(Default)]
struct Heard {
    held: std::sync::Mutex<Vec<String>>,
    waiting: Reasons,
    finished: std::sync::Mutex<Vec<JobOutcome>>,
    reclaim_failed: std::sync::Mutex<Vec<(JobOutcome, String)>>,
}

impl DrainObserver for Heard {
    fn held(&self, reason: &str) {
        self.held.lock().unwrap().push(reason.to_owned());
    }

    fn waiting(&self, index: usize, reason: &str) {
        self.waiting.waiting(index, reason);
    }

    fn finished(&self, outcome: &JobOutcome) {
        self.finished.lock().unwrap().push(outcome.clone());
    }

    fn reclaim_failed(&self, outcome: &JobOutcome, error: &JobClientError) {
        self.reclaim_failed
            .lock()
            .unwrap()
            .push((outcome.clone(), error.to_string()));
    }
}

/// A fleet that answers nothing, at once.
fn unanswering() -> Slow {
    Slow {
        delay: std::time::Duration::ZERO,
    }
}

/// A one-job manifest on `w1` that may only run inside `window`, with its
/// plan expanded before the window is set, so a window the manifest parser
/// would refuse still reaches the drain.
fn windowed(window: crate::manifest::Window) -> (Manifest, Vec<crate::manifest::PlannedJob>) {
    let mut manifest =
        Manifest::from_toml("[manifest]\nname = 'windowed'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    manifest.manifest.window = Some(window);
    (manifest, planned)
}

/// A drain that does not wait reports the work its manifest's closed or
/// unusable window holds as unplaced, with the reason the observer heard
/// once, and contacts no host.
#[tokio::test]
async fn a_held_queue_is_unplaced_with_the_window_reason_when_the_drain_does_not_wait() {
    fn noon() -> jiff::Timestamp {
        "2026-10-29T11:00Z".parse().unwrap()
    }
    let night = crate::manifest::Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    };
    let unusable = crate::manifest::Window {
        tz: "Not/A_Zone".to_owned(),
        ..night.clone()
    };
    let closed = night.verdict(noon()).unwrap();
    let options = DrainOptions {
        wall_clock: Some(noon),
        wait_for_completion: false,
        ..quick_options()
    };
    for (window, starts) in [(night, closed.as_str()), (unusable, "invalid window: ")] {
        let (manifest, planned) = windowed(window);
        let heard = Heard::default();
        let report = crate::schedule::drain_loop::drain(
            &JobClient::new(&unanswering()),
            &[host("w1", &[], 1)],
            &manifest,
            &planned,
            &options,
            &heard,
        )
        .await
        .unwrap();
        assert_eq!(report.unplaced.len(), 1, "{report:?}");
        assert_eq!(report.unplaced[0].0, 0);
        assert!(report.unplaced[0].1.starts_with(starts), "{report:?}");
        assert_eq!(*heard.held.lock().unwrap(), [report.unplaced[0].1.clone()]);
        assert!(heard.waiting.0.lock().unwrap().is_empty());
        assert!(report.running.is_empty() && report.finished.is_empty());
    }
}

/// A static hold on the whole `max_parallel` budget (an earlier `unkillable`
/// job) ends the drain with that reason instead of waiting for a release
/// that cannot come, without asking any host for room.
#[tokio::test]
async fn a_static_hold_on_the_whole_budget_ends_the_drain_with_its_reason() {
    let target = host("w1", &[], 1);
    let mut earlier = earlier_job(JobStatus::Unkillable, false);
    earlier.outcome.host = target.name.clone();
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'held'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        ..quick_options()
    };
    let heard = Heard::default();
    let report = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &JobClient::new(&unanswering()),
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &heard,
        None,
        None,
        &crate::env::CapturedEnvironment::default(),
        None,
        vec![earlier.clone()],
        std::slice::from_ref(&target),
        true,
        &std::time::Instant::now,
    )
    .await
    .unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "a terminal job still holds the manifest max_parallel budget".to_owned()
        )]
    );
    assert_eq!(report.finished, [earlier.outcome]);
    assert!(report.running.is_empty());
    assert!(heard.waiting.0.lock().unwrap().is_empty());
}

/// A fleet that stops answering ends the drain after its bound of silent
/// rounds, each of which asked for room and said why the job waits.
#[tokio::test]
async fn a_fleet_that_answers_nothing_ends_the_drain_after_its_silent_rounds() {
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'silent'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let heard = Heard::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &JobClient::new(&unanswering()),
            &[host("w1", &[], 1)],
            &manifest,
            &planned,
            &quick_options(),
            &heard,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "the fleet stopped answering before this could be placed".to_owned()
        )]
    );
    assert_eq!(
        heard
            .waiting
            .count("no host with a free slot and the required tags"),
        usize::try_from(crate::schedule::SILENT_ROUNDS_BEFORE_GIVING_UP).unwrap()
    );
}

/// An otherwise-eligible host occupied by an independent job stays in the
/// drain until that job releases its only slot, then takes the queued job.
#[cfg(unix)]
#[tokio::test]
async fn an_independent_job_releasing_the_only_slot_is_placed() {
    let (target, root) = scratch_host("w1", "occupied-release");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .submit(
            &target,
            &SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sleep".to_owned(),
                    // Outlasts the barren bound, or the test proves nothing.
                    "8".to_owned(),
                ]),
                tag: Some("independent".to_owned()),
                slots: 1,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'occupied-release'\non = 'w1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        occupied_wait: Some(crate::schedule::OCCUPIED_FLEET_WAIT),
        ..quick_options()
    };
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &Heard::default(),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);
    assert_eq!(report.finished.len(), 1);
    assert!(report.running.is_empty());
}

/// An independent occupied slot expires on the injected clock and is reported
/// unplaced without waiting two wall-clock hours.
#[cfg(unix)]
#[tokio::test]
async fn an_independent_occupied_job_expires_on_the_injected_clock() {
    let (target, root) = scratch_host("w1", "occupied-expiry");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let independent = client
        .submit(
            &target,
            &SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sleep".to_owned(),
                    "30".to_owned(),
                ]),
                tag: Some("independent".to_owned()),
                slots: 1,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'occupied-expiry'\non = 'w1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        occupied_wait: Some(crate::schedule::OCCUPIED_FLEET_WAIT),
        ..quick_options()
    };
    let origin = std::time::Instant::now();
    let ticks = std::sync::atomic::AtomicU64::new(0);
    let clock = || {
        origin
            + std::time::Duration::from_secs(
                ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) * 10 * 60,
            )
    };
    let report = crate::schedule::drain_loop::drain_with_clock(
        &client,
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &Heard::default(),
        &clock,
    )
    .await
    .unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "otherwise eligible hosts remained occupied for two hours".to_owned()
        )]
    );
    client.cancel(&target, &independent, 1).await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A manifest window, not the two-hour bound, ends a wait on an occupied fleet:
/// the queue is reported unplaced when the window closes rather than waiting
/// across windows without limit.
#[cfg(unix)]
#[tokio::test]
async fn an_occupied_fleet_ends_the_drain_when_its_window_closes() {
    use std::sync::atomic::{AtomicU32, Ordering};
    static READS: AtomicU32 = AtomicU32::new(0);
    fn wall_clock() -> jiff::Timestamp {
        if READS.fetch_add(1, Ordering::Relaxed) < 40 {
            "2026-10-18T21:00Z"
        } else {
            "2026-10-19T12:00Z"
        }
        .parse()
        .unwrap()
    }
    let (target, root) = scratch_host("w1", "occupied-window");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let independent = client
        .submit(
            &target,
            &SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec![
                    "sleep".to_owned(),
                    "30".to_owned(),
                ]),
                tag: Some("independent".to_owned()),
                slots: 1,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'occupied-window'\non = 'w1'\nwindow = { tz = 'Europe/Paris', open = '22:00', close = '06:00' }\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        wall_clock: Some(wall_clock),
        max_parallel: 1,
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        occupied_wait: Some(crate::schedule::OCCUPIED_FLEET_WAIT),
        ..quick_options()
    };
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &Heard::default(),
        ),
    )
    .await
    .expect("a closed window should end the occupied wait")
    .unwrap();
    client.cancel(&target, &independent, 1).await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "otherwise eligible hosts stayed occupied until the window closed".to_owned()
        )]
    );
}

/// A drain's own running job may fill one host while the queue waits. Even an
/// injected clock beyond the occupied bound must not unplace that queue while
/// the drain still watches its job.
#[cfg(unix)]
#[tokio::test]
async fn own_running_job_clears_occupied_clock_until_it_releases_capacity() {
    let (target, root) = scratch_host("w1", "own-occupied-clock");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = sweep("own-occupied-clock", "w1", "['sleep', '2']");
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 2,
        capacity_refresh_interval: std::time::Duration::from_millis(5),
        occupied_wait: Some(crate::schedule::OCCUPIED_FLEET_WAIT),
        ..quick_options()
    };
    let origin = std::time::Instant::now();
    let ticks = std::sync::atomic::AtomicU64::new(0);
    let clock = || {
        origin
            + std::time::Duration::from_secs(
                ticks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) * 60 * 60,
            )
    };
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        crate::schedule::drain_loop::drain_with_clock_and_submission_id(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &Heard::default(),
            None,
            None,
            &crate::env::CapturedEnvironment::default(),
            None,
            Vec::new(),
            std::slice::from_ref(&target),
            false,
            &clock,
        ),
    )
    .await
    .expect("occupied clock must not expire while the drain watches its own job")
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(report.unplaced.is_empty(), "{report:?}");
    assert_eq!(report.finished.len(), 2, "{report:?}");
    assert!(report.running.is_empty(), "{report:?}");
}

/// A reachable fleet on which no host can ever take the job ends the drain
/// after its bound of barren rounds, each of which said why the job waits.
#[cfg(unix)]
#[tokio::test]
async fn a_reachable_fleet_without_room_ends_the_drain_after_its_barren_rounds() {
    let (target, root) = scratch_host("w1", "barren");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'barren'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let mut planned = manifest.expand(256).unwrap();
    planned[0].require = vec!["absent-tag".to_owned()];
    let heard = Heard::default();
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &quick_options(),
            &heard,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(
        report.unplaced,
        [(0, "no host ever had room for it".to_owned())]
    );
    assert_eq!(
        heard
            .waiting
            .count("no host with a free slot and the required tags"),
        usize::try_from(crate::schedule::BARREN_ROUNDS_BEFORE_GIVING_UP).unwrap()
    );
}

/// A job larger than every eligible host's total slot capacity is rejected
/// immediately instead of spending the barren-round budget.
#[cfg(unix)]
#[tokio::test]
async fn a_job_exceeding_host_total_slots_ends_at_the_barren_bound() {
    let (target, root) = scratch_host("w1", "impossible-capacity");
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'impossible-capacity'\non = 'w1'\n[job]\ncommand = ['true']",
    )
    .unwrap();
    let mut planned = manifest.expand(256).unwrap();
    planned[0].slots = target.slots + 1;
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(90),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &DrainOptions {
                occupied_wait: Some(crate::schedule::OCCUPIED_FLEET_WAIT),
                ..quick_options()
            },
            &Heard::default(),
        ),
    )
    .await
    .expect("impossible capacity should end at the barren bound")
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(
        report.unplaced,
        [(0, "no host ever had room for it".to_owned())]
    );
}

/// The script inside a base64-wired command, when it carries one.
fn wire_script(command: &str) -> Option<String> {
    use base64::Engine as _;

    let encoded = command
        .split_whitespace()
        .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    String::from_utf8(bytes).ok()
}

/// A Linux target that runs nothing: it answers its capability probe, every
/// poll with `rows` (complete-poll job rows without their `job` tag), every
/// placement read with an empty host when it has `room`, and fails
/// everything else, a lost-job reclaim included.
struct PollAnswers {
    rows: Vec<String>,
    room: bool,
    polls: std::sync::atomic::AtomicUsize,
    reads: std::sync::atomic::AtomicUsize,
}

impl PollAnswers {
    fn new(rows: Vec<String>) -> Self {
        Self {
            rows,
            room: false,
            polls: std::sync::atomic::AtomicUsize::new(0),
            reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// A target that also answers placement reads, holding no slot.
    fn with_room(rows: Vec<String>) -> Self {
        Self {
            room: true,
            ..Self::new(rows)
        }
    }

    fn polls(&self) -> usize {
        self.polls.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many placement reads the target was asked for.
    fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn answer(&self, host: &Host, script: &str) -> Option<crate::transport::ExecOutcome> {
        let (exit, stdout) = if script == crate::capability::PROBE_SCRIPT {
            let name = &host.name;
            (
                0,
                format!(
                    "uname=Linux x86_64\nhost={name}\nsh=yes\nsetsid=yes\nsetsid_wait=yes\n\
                     base64=-d\nproc=yes\nmachine_id=machine-{name}\nboot_id=boot-{name}\n\
                     path=/usr/bin:/bin\nhome=/tmp\n"
                ),
            )
        } else if script.contains("SD_ANY_UNKNOWN=no") {
            self.polls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut lines = vec![format!("boot_id\tboot-{}", host.name)];
            lines.extend(self.rows.iter().map(|row| format!("job\t{row}")));
            lines.push(format!("poll_complete\t{}", self.rows.len()));
            let frame = lines.join("\n") + "\n";
            let unknown = self.rows.iter().any(|row| row.contains("liveness=unknown"));
            (if unknown { 75 } else { 0 }, frame)
        } else if let Some(at) = script.find("SD_PLACEMENT_") {
            self.reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !self.room {
                return None;
            }
            let marker: String = script[at..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            (
                0,
                format!("{marker} occupancy 0 0 \n{marker} sample_done\n{marker} done\n"),
            )
        } else {
            return None;
        };
        Some(crate::transport::ExecOutcome {
            exit: Some(exit),
            stdout,
            ..crate::transport::ExecOutcome::default()
        })
    }
}

impl crate::transport::Transport for PollAnswers {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        let answer = wire_script(command).and_then(|script| self.answer(host, &script));
        Box::pin(async move {
            answer.ok_or_else(|| crate::transport::TransportError::ExecFailed {
                host: host.name.clone(),
                message: "this target only answers probes and polls".to_owned(),
            })
        })
    }
}

/// One complete-poll row for `id`: its raw `status`, the `group,supervisor`
/// liveness pair and the liveness field.
fn poll_row(id: &JobId, status: &str, alive: &str, liveness: &str) -> String {
    format!("{id}\t{status}\t42\t{alive}\t\tmanifest\t\tno\t\t{liveness}\tlegacy")
}

/// One of this drain's jobs on `host`.
fn own_outcome(id: &JobId, host: &Host, status: JobStatus) -> JobOutcome {
    JobOutcome {
        index: 0,
        id: id.clone(),
        host: host.name.clone(),
        tag: None,
        status,
        slots: 1,
        placed_at_unix_ms: 1,
    }
}

/// A drain with `queue` waiting that observes `host` and has nothing else.
fn observing<'a>(queue: &[&'a crate::manifest::PlannedJob], host: &Host) -> DrainState<'a> {
    DrainState {
        queue: queue.iter().copied().collect(),
        in_flight: BTreeMap::new(),
        earlier: BTreeMap::new(),
        terminal_holds: BTreeMap::new(),
        quiescing: BTreeMap::new(),
        observation_hosts: vec![host.clone()],
        coordinated_admission: false,
        report_earlier: false,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    }
}

/// A coordinated run that holds the permits named in `held`, keeps the id of
/// every observation it is asked to record, in order, and fails each one
/// when `fails` is set.
struct Permits {
    held: std::collections::BTreeSet<String>,
    fails: bool,
    observed: Vec<String>,
}

impl Permits {
    fn new(held: Option<&JobId>, fails: bool) -> Self {
        Self {
            held: held.map(ToString::to_string).into_iter().collect(),
            fails,
            observed: Vec::new(),
        }
    }
}

impl crate::schedule::MatrixAdmission for Permits {
    fn pinned_host(&self, _member_id: &str) -> Option<String> {
        None
    }

    fn admit<'a>(
        &'a mut self,
        _member_id: &str,
        _job_id: &str,
        _host: &str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<bool, JobClientError>> + Send + 'a>,
    > {
        Box::pin(async { Ok(true) })
    }

    fn observed<'a>(
        &'a mut self,
        _host: &'a str,
        _boot_id: &'a str,
        observation: &'a crate::job::JobObservation,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), JobClientError>> + Send + 'a>>
    {
        self.observed.push(observation.id.to_string());
        let fails = self.fails;
        Box::pin(async move {
            if fails {
                Err(JobClientError::RunAuthorityRequired)
            } else {
                Ok(())
            }
        })
    }

    fn holds_permit(&self, job_id: &str) -> bool {
        self.held.contains(job_id)
    }
}

/// Runs one observation round against `target` with no poll interval.
async fn observe_once(
    target: &PollAnswers,
    state: &mut DrainState<'_>,
    admission: Option<&mut dyn crate::schedule::MatrixAdmission>,
    observer: &dyn DrainObserver,
) -> (usize, Option<usize>, bool) {
    let client = JobClient::new(target);
    let options = DrainOptions {
        poll_interval: std::time::Duration::ZERO,
        ..DrainOptions::default()
    };
    let mut admission = admission;
    crate::schedule::drain_loop::observe_round(&client, &options, observer, state, &mut admission)
        .await
}

/// One of this drain's jobs that finishes is reported finished and leaves
/// `in_flight`, and what it still holds stays counted until it releases it:
/// a slot-holding status for good, a live supervisor or an unrecorded
/// observation while it is watched, a permit that outlives its supervisor as
/// a static hold.
#[tokio::test]
async fn an_own_job_that_finishes_stays_counted_until_it_releases_what_it_held() {
    let target = host("w1", &[], 1);
    // (raw status, liveness pair, permit held, observation unrecorded)
    // => (round unavailable, quiescing polls, static hold)
    for ((status, alive, permit, fails), expected) in [
        (("exited:0", "no,no", false, false), (false, None, false)),
        (
            ("exited:0", "no,yes", false, false),
            (false, Some(1), false),
        ),
        (("exited:0", "no,no", true, false), (false, None, true)),
        (("exited:0", "no,no", false, true), (true, Some(1), false)),
        (("unkillable", "yes,no", false, false), (false, None, true)),
    ] {
        let id = JobId::mint();
        let key = (target.name.clone(), id.clone());
        let mut state = observing(&[], &target);
        state
            .in_flight
            .insert(id.clone(), own_outcome(&id, &target, JobStatus::Running));
        let answers = PollAnswers::new(vec![poll_row(&id, status, alive, "liveness=ok")]);
        let mut permits = Permits::new(permit.then_some(&id), fails);
        let heard = Heard::default();
        let round = observe_once(&answers, &mut state, Some(&mut permits), &heard).await;

        let (unavailable, polls, holds) = expected;
        let done = own_outcome(&id, &target, JobStatus::parse(status).unwrap());
        assert_eq!(round, (1, Some(1), unavailable), "{status} {alive}");
        assert!(state.in_flight.is_empty());
        assert_eq!(
            state.quiescing.get(&key).copied(),
            polls,
            "{status} {alive}"
        );
        assert_eq!(
            state.terminal_holds.get(&id),
            holds.then_some(&done),
            "{status} {alive}"
        );
        assert_eq!(state.report.finished, std::slice::from_ref(&done));
        assert_eq!(*heard.finished.lock().unwrap(), [done]);
    }
}

/// While queued work waits on it, a finished job releasing what it held is
/// polled until its supervisor is gone: then it is released and counts as a
/// finish, or, when its run permit outlives the supervisor, it becomes a
/// static hold.
#[tokio::test]
async fn a_releasing_job_is_watched_while_work_waits_and_settles_on_its_evidence() {
    let target = host("w1", &[], 1);
    let queued = job(1, &[]);
    // (liveness pair, permit held) => (finishes, quiescing polls, static hold)
    for ((alive, permit), expected) in [
        (("no,yes", false), (0, Some(2), false)),
        (("no,no", false), (1, None, false)),
        (("no,no", true), (0, None, true)),
    ] {
        let id = JobId::mint();
        let key = (target.name.clone(), id.clone());
        let done = own_outcome(&id, &target, JobStatus::Exited(0));
        let mut state = observing(&[&queued], &target);
        state.quiescing.insert(key.clone(), 1);
        state.report.finished.push(done.clone());
        let answers = PollAnswers::new(vec![poll_row(&id, "exited:0", alive, "liveness=ok")]);
        let mut permits = Permits::new(permit.then_some(&id), false);
        let round = observe_once(&answers, &mut state, Some(&mut permits), &SilentObserver).await;

        let (finishes, polls, holds) = expected;
        assert_eq!(round, (finishes, Some(1), false), "{alive} {permit}");
        assert_eq!(
            state.quiescing.get(&key).copied(),
            polls,
            "{alive} {permit}"
        );
        assert_eq!(
            state.terminal_holds.get(&id),
            holds.then_some(&done),
            "{alive} {permit}"
        );
    }
}

/// An earlier job's liveness diagnostic leaves its last attributable status
/// and marks its liveness uncertain; its `lost` status is taken, its slots
/// released, and a failed reclaim reported with the earlier outcome.
#[tokio::test]
async fn an_earlier_job_takes_attributable_status_and_keeps_a_diagnostic_uncertain() {
    let target = host("w1", &[], 1);
    let queued = job(1, &[]);
    for (row, expected) in [
        (
            (
                "running",
                "yes,yes",
                "liveness=unknown:process_group_liveness_unknown",
            ),
            (0, true, JobStatus::Running, true, 0),
        ),
        (
            ("lost", "no,no", "liveness=ok"),
            (1, false, JobStatus::Lost, false, 1),
        ),
    ] {
        let mut earlier = earlier_job(JobStatus::Running, false);
        earlier.outcome.host = target.name.clone();
        let id = earlier.outcome.id.clone();
        let key = (target.name.clone(), id.clone());
        let mut state = observing(&[&queued], &target);
        state.earlier.insert(key.clone(), earlier);
        let (status, alive, liveness) = row;
        let answers = PollAnswers::new(vec![poll_row(&id, status, alive, liveness)]);
        let heard = Heard::default();
        let round = observe_once(&answers, &mut state, None, &heard).await;

        let (finishes, unavailable, kept, uncertain, reclaims) = expected;
        assert_eq!(round, (finishes, Some(1), unavailable), "{status}");
        assert_eq!(state.earlier[&key].outcome.status, kept, "{status}");
        assert_eq!(
            state.earlier[&key].liveness_uncertain, uncertain,
            "{status}"
        );
        let failures = heard.reclaim_failed.lock().unwrap();
        assert_eq!(failures.len(), reclaims, "{status}");
        assert!(
            failures
                .iter()
                .all(|(outcome, error)| *outcome == state.earlier[&key].outcome
                    && error.contains("this target only answers probes and polls")),
            "{failures:?}"
        );
    }
}

/// A watched job whose host is not one the drain observes, or whose host's
/// poll has no row for it, leaves the round without its answer.
#[tokio::test]
async fn a_watched_job_without_an_answer_leaves_the_round_unavailable() {
    let target = host("w1", &[], 1);
    let elsewhere = host("w2", &[], 1);
    for (on, polls) in [(&elsewhere, 0), (&target, 1)] {
        let id = JobId::mint();
        let mut state = observing(&[], &target);
        state
            .in_flight
            .insert(id.clone(), own_outcome(&id, on, JobStatus::Running));
        let answers = PollAnswers::new(Vec::new());
        let round = observe_once(&answers, &mut state, None, &SilentObserver).await;
        assert_eq!(round, (0, Some(polls), true), "{}", on.name);
        assert_eq!(answers.polls(), polls);
        assert_eq!(state.in_flight[&id].status, JobStatus::Running);
    }
}

/// An earlier job holding the whole budget that the answering fleet stops
/// reporting ends the drain after its bound of unobserved rounds, one poll
/// each, with the queue unplaced because that budget stays reserved.
#[tokio::test]
async fn an_unobserved_capacity_holder_ends_the_drain_after_its_observation_rounds() {
    let target = host("w1", &[], 1);
    let mut earlier = earlier_job(JobStatus::Running, false);
    earlier.outcome.host = target.name.clone();
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'unseen'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let planned = manifest.expand(256).unwrap();
    let options = DrainOptions {
        max_parallel: 1,
        poll_interval: std::time::Duration::ZERO,
        ..quick_options()
    };
    let answers = PollAnswers::new(Vec::new());
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        crate::schedule::drain_loop::drain_with_clock_and_submission_id(
            &JobClient::new(&answers),
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &SilentObserver,
            None,
            None,
            &crate::env::CapturedEnvironment::default(),
            None,
            vec![earlier],
            std::slice::from_ref(&target),
            false,
            &std::time::Instant::now,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "capacity-holding jobs could not be observed; their manifest parallelism budget remains reserved"
                .to_owned()
        )]
    );
    assert_eq!(
        answers.polls(),
        usize::try_from(crate::schedule::PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP).unwrap()
    );
    // With the whole budget held, no round asks the fleet for room.
    assert_eq!(answers.reads(), 0);
}

/// A local target that answers while it is switched on and fails every exec
/// while it is off.
struct Flapping {
    inner: crate::transport::LocalTransport,
    answering: std::sync::atomic::AtomicBool,
}

impl crate::transport::Transport for Flapping {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        if self.answering.load(std::sync::atomic::Ordering::Relaxed) {
            return self.inner.exec(host, command, stdin);
        }
        Box::pin(async move {
            Err(crate::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "dropped out for this test".to_owned(),
            })
        })
    }
}

/// An observer that switches `target` on or off after each round's waiting
/// report, alternating until round `flips` and leaving it off from then on.
struct FlipEachRound<'t> {
    target: &'t Flapping,
    rounds: std::sync::atomic::AtomicUsize,
    flips: usize,
}

impl DrainObserver for FlipEachRound<'_> {
    fn waiting(&self, _index: usize, _reason: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        let round = self.rounds.fetch_add(1, Relaxed) + 1;
        let answering = round < self.flips && !self.target.answering.load(Relaxed);
        self.target.answering.store(answering, Relaxed);
    }
}

/// A round in which nobody answered resets the barren count: a fleet that
/// drops out every other round is never called barren, and ends the drain
/// only once it stays silent for its bound of rounds.
#[cfg(unix)]
#[tokio::test]
async fn a_fleet_that_drops_out_every_other_round_is_never_barren() {
    let (target, root) = scratch_host("w1", "flapping");
    let transport = Flapping {
        inner: crate::transport::LocalTransport::new(),
        answering: std::sync::atomic::AtomicBool::new(true),
    };
    let client = JobClient::new(&transport);
    let manifest =
        Manifest::from_toml("[manifest]\nname = 'flapping'\non = 'w1'\n[job]\ncommand = ['true']")
            .unwrap();
    let mut planned = manifest.expand(256).unwrap();
    planned[0].require = vec!["absent-tag".to_owned()];
    let flips = 2 * usize::try_from(crate::schedule::BARREN_ROUNDS_BEFORE_GIVING_UP).unwrap();
    let observer = FlipEachRound {
        target: &transport,
        rounds: std::sync::atomic::AtomicUsize::new(0),
        flips,
    };
    let report = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        crate::schedule::drain_loop::drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &quick_options(),
            &observer,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(
        report.unplaced,
        [(
            0,
            "the fleet stopped answering before this could be placed".to_owned()
        )]
    );
    assert_eq!(
        observer.rounds.load(std::sync::atomic::Ordering::Relaxed),
        flips - 1 + usize::try_from(crate::schedule::SILENT_ROUNDS_BEFORE_GIVING_UP).unwrap()
    );
}

/// A round the manifest's window closed never counts toward the barren
/// bound, even when its poll heard the fleet: an earlier job that turns
/// `unkillable` while the window is closed leaves nothing to watch and a
/// static hold below the budget, and the barren rounds count from the
/// window's opening.
#[tokio::test(start_paused = true)]
async fn a_closed_round_never_counts_toward_the_barren_bound() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static WALL_CLOCK_READS: AtomicUsize = AtomicUsize::new(0);
    fn closed_then_open() -> jiff::Timestamp {
        // Noon in Paris for the first round, midnight from then on.
        if WALL_CLOCK_READS.fetch_add(1, Ordering::Relaxed) == 0 {
            "2026-10-29T11:00Z"
        } else {
            "2026-10-29T23:00Z"
        }
        .parse()
        .unwrap()
    }
    let target = host("w1", &[], 1);
    let mut earlier = earlier_job(JobStatus::Running, false);
    earlier.outcome.host = target.name.clone();
    let (manifest, mut planned) = windowed(crate::manifest::Window {
        tz: "Europe/Paris".to_owned(),
        open: "22:00".to_owned(),
        close: "06:00".to_owned(),
        all_day: Vec::new(),
    });
    planned[0].require = vec!["absent-tag".to_owned()];
    let answers = PollAnswers::with_room(vec![poll_row(
        &earlier.outcome.id,
        "unkillable",
        "yes,no",
        "liveness=ok",
    )]);
    let options = DrainOptions {
        wall_clock: Some(closed_then_open),
        max_parallel: 2,
        ..quick_options()
    };
    let heard = Heard::default();
    let report = crate::schedule::drain_loop::drain_with_clock_and_submission_id(
        &JobClient::new(&answers),
        std::slice::from_ref(&target),
        &manifest,
        &planned,
        &options,
        &heard,
        None,
        None,
        &crate::env::CapturedEnvironment::default(),
        None,
        vec![earlier],
        std::slice::from_ref(&target),
        false,
        &std::time::Instant::now,
    )
    .await
    .unwrap();
    assert_eq!(
        report.unplaced,
        [(0, "no host ever had room for it".to_owned())]
    );
    assert_eq!(heard.held.lock().unwrap().len(), 1);
    assert_eq!(answers.polls(), 1);
    assert_eq!(
        heard
            .waiting
            .count("no host with a free slot and the required tags"),
        usize::try_from(crate::schedule::BARREN_ROUNDS_BEFORE_GIVING_UP).unwrap()
    );
}

/// A round asks only about the jobs it watches and applies only the rows
/// that speak for this drain: while work waits on a quiescing job, a
/// finished earlier job that holds nothing is neither asked about nor
/// updated, a stranger's job never reaches the coordinated run, and a row
/// repeated after its job left the drain is not applied again.
#[tokio::test]
async fn a_round_applies_only_rows_for_the_jobs_it_watches() {
    let target = host("w1", &[], 1);
    let queued = job(1, &[]);
    let own = JobId::mint();
    let quiescing = JobId::mint();
    let stranger = JobId::mint();
    let mut finished = earlier_job(JobStatus::parse("exited:0").unwrap(), false);
    finished.outcome.host = target.name.clone();
    let earlier_key = (target.name.clone(), finished.outcome.id.clone());
    let quiescing_key = (target.name.clone(), quiescing.clone());
    let mut state = observing(&[&queued], &target);
    state
        .in_flight
        .insert(own.clone(), own_outcome(&own, &target, JobStatus::Running));
    state.quiescing.insert(quiescing_key.clone(), 1);
    state.earlier.insert(earlier_key.clone(), finished);
    let answers = PollAnswers::new(vec![
        poll_row(&own, "exited:0", "no,no", "liveness=ok"),
        poll_row(&own, "exited:0", "no,no", "liveness=ok"),
        poll_row(&quiescing, "exited:0", "no,yes", "liveness=ok"),
        poll_row(&earlier_key.1, "exited:3", "no,no", "liveness=ok"),
        poll_row(&stranger, "running", "yes,yes", "liveness=ok"),
    ]);
    let mut permits = Permits::new(None, false);
    let round = observe_once(&answers, &mut state, Some(&mut permits), &SilentObserver).await;
    assert_eq!(round, (1, Some(1), false));
    assert_eq!(permits.observed, [own.to_string(), quiescing.to_string()]);
    assert_eq!(
        state.earlier[&earlier_key].outcome.status,
        JobStatus::parse("exited:0").unwrap()
    );
    assert_eq!(state.quiescing.get(&quiescing_key).copied(), Some(2));
    assert_eq!(state.report.finished.len(), 1);
}
