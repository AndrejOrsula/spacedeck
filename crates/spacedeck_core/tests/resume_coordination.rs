//! Concurrent matrix recovery must share one durable cap, even when each
//! client discovers the same manifest independently.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use spacedeck_core::inventory::Host;
use spacedeck_core::job::{JobId, JobObservation, JobStatus, PollReport};
use spacedeck_core::jobs::JobClient;
use spacedeck_core::local::HostTransport;
use spacedeck_core::schedule::{DrainObserver, JobOutcome};
use spacedeck_core::ssh::{SshConfigFile, SshTransport};
use spacedeck_core::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

const PHASE_TIMEOUT: Duration = Duration::from_secs(20);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(35);

struct FixtureOwner {
    root: PathBuf,
    host: Host,
    sentinels: Vec<(PathBuf, Vec<u8>)>,
    cleanup_proven: bool,
}

impl FixtureOwner {
    fn new(label: &str) -> Self {
        let nonce = JobId::mint();
        // Use system /tmp, not the runner's TMPDIR: the focused runner removes
        // its own environment after a failed test, but an uncertain fixture
        // root must remain available for process and state inspection.
        let root = Path::new("/tmp").join(format!(
            "spacedeck-resume-coordination-{}-{label}-{nonce}",
            std::process::id()
        ));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(&root)
            .unwrap_or_else(|error| panic!("exclusive fixture root {}: {error}", root.display()));

        for name in [
            "home",
            "xdg-config",
            "xdg-cache",
            "xdg-data",
            "xdg-config-dirs",
            "xdg-data-dirs",
            "xdg-state",
            "xdg-runtime",
            "tmp",
            "target",
        ] {
            create_private_dir(&root.join(name));
        }
        create_private_dir(&root.join("home/.local"));
        create_private_dir(&root.join("home/.local/state"));
        let mut sentinels = Vec::new();
        for state in [
            root.join("home/.local/state/spacedeck"),
            root.join("xdg-state/spacedeck"),
        ] {
            create_private_dir(&state);
            for name in ["audit.jsonl", "usage.tsv", "ledger.jsonl"] {
                let path = state.join(name);
                let bytes = format!("fixture-sentinel:{name}\n").into_bytes();
                std::fs::write(&path, &bytes).expect("write private sentinel");
                sentinels.push((path, bytes));
            }
        }
        let state = root.join("target");
        Self {
            root,
            sentinels,
            host: Host {
                name: "resume-local".to_owned(),
                addr: "resume-local".to_owned(),
                local: true,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 4,
                slots_explicit: true,
                strict_gpu: false,
                strict_runner: false,
                path: None,
                state_root: Some(state.to_string_lossy().into_owned()),
                mac: None,
                reserve: None,
                window: None,
                identity: None,
            },
            cleanup_proven: false,
        }
    }

    fn transport(&self) -> IsolatedLocal {
        IsolatedLocal {
            inner: Arc::new(HostTransport::from_ssh(SshTransport::new(
                SshConfigFile::default(),
                "fixture-user".to_owned(),
            ))),
            root: self.root.clone(),
        }
    }

    fn worker_host(&self, name: &str, slots: u32) -> Host {
        let state = self.root.join(format!("target-{name}"));
        if state.exists() {
            let metadata = std::fs::symlink_metadata(&state).expect("existing private target root");
            assert!(
                metadata.file_type().is_dir(),
                "target root must remain a directory"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
            }
        } else {
            create_private_dir(&state);
        }
        let mut host = self.host.clone();
        name.clone_into(&mut host.name);
        name.clone_into(&mut host.addr);
        host.slots = slots;
        host.state_root = Some(state.to_string_lossy().into_owned());
        host
    }

    fn cleanup_after_proof(&mut self) {
        std::fs::remove_dir_all(&self.root).unwrap_or_else(|error| {
            panic!(
                "remove proven fixture root {}: {error}",
                self.root.display()
            )
        });
        assert!(
            !self.root.exists(),
            "proven fixture root remained after removal: {}",
            self.root.display()
        );
        self.cleanup_proven = true;
    }
}

impl Drop for FixtureOwner {
    fn drop(&mut self) {
        if self.cleanup_proven {
            assert!(
                !self.root.exists(),
                "fixture root reappeared after proven cleanup: {}",
                self.root.display()
            );
        }
    }
}

fn create_private_dir(path: &Path) {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(path)
        .unwrap_or_else(|error| panic!("private directory {}: {error}", path.display()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(path)
                .expect("private directory metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700,
            "{} must be owner-only",
            path.display()
        );
    }
}

fn shell_quote(value: impl AsRef<OsStr>) -> String {
    format!(
        "'{}'",
        value.as_ref().to_string_lossy().replace('\'', "'\\''")
    )
}

#[derive(Clone)]
struct IsolatedLocal {
    inner: Arc<HostTransport>,
    root: PathBuf,
}

impl IsolatedLocal {
    fn scoped_command(&self, command: &str) -> String {
        let assignments = [
            ("HOME", "home"),
            ("XDG_CONFIG_HOME", "xdg-config"),
            ("XDG_CACHE_HOME", "xdg-cache"),
            ("XDG_DATA_HOME", "xdg-data"),
            ("XDG_CONFIG_DIRS", "xdg-config-dirs"),
            ("XDG_DATA_DIRS", "xdg-data-dirs"),
            ("XDG_STATE_HOME", "xdg-state"),
            ("XDG_RUNTIME_DIR", "xdg-runtime"),
            ("TMPDIR", "tmp"),
            ("TMP", "tmp"),
            ("TEMP", "tmp"),
        ];
        let mut scoped = String::new();
        for (key, dir) in assignments {
            scoped.push_str(key);
            scoped.push('=');
            scoped.push_str(&shell_quote(self.root.join(dir)));
            scoped.push_str("; export ");
            scoped.push_str(key);
            scoped.push_str("; ");
        }
        scoped.push_str(command);
        scoped
    }
}

impl Transport for IsolatedLocal {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let command = self.scoped_command(command);
        Box::pin(async move { self.inner.exec(host, &command, stdin).await })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GateKind {
    ActivePoll,
    CapacityRead,
}

#[derive(Debug, Clone)]
struct GateEvent {
    client: usize,
    kind: GateKind,
    host: String,
    observation: Option<JobObservation>,
}

struct Gates {
    enabled: AtomicBool,
    watched: Mutex<Option<JobId>>,
    events: tokio::sync::mpsc::UnboundedSender<GateEvent>,
    active: tokio::sync::Semaphore,
    capacity: tokio::sync::Semaphore,
}

impl Gates {
    fn new() -> (Arc<Self>, tokio::sync::mpsc::UnboundedReceiver<GateEvent>) {
        let (events, receiver) = tokio::sync::mpsc::unbounded_channel();
        (
            Arc::new(Self {
                enabled: AtomicBool::new(false),
                watched: Mutex::new(None),
                events,
                active: tokio::sync::Semaphore::new(0),
                capacity: tokio::sync::Semaphore::new(0),
            }),
            receiver,
        )
    }

    fn enable(&self, id: JobId) {
        *self.watched.lock().expect("watched job lock") = Some(id);
        self.enabled.store(true, Ordering::Release);
    }

    fn release(&self, kind: GateKind) {
        let semaphore = match kind {
            GateKind::ActivePoll => &self.active,
            GateKind::CapacityRead => &self.capacity,
        };
        semaphore.add_permits(8);
    }

    async fn hold(
        &self,
        kind: GateKind,
        client: usize,
        host: String,
        observation: Option<JobObservation>,
    ) {
        if self
            .events
            .send(GateEvent {
                client,
                kind,
                host,
                observation,
            })
            .is_err()
        {
            return;
        }
        let semaphore = match kind {
            GateKind::ActivePoll => &self.active,
            GateKind::CapacityRead => &self.capacity,
        };
        semaphore
            .acquire()
            .await
            .expect("test gate remains open")
            .forget();
    }
}

struct GatedLocal {
    inner: IsolatedLocal,
    gates: Arc<Gates>,
    client: usize,
}

impl Transport for GatedLocal {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let decoded = decode_script(command);
            let result = self.inner.exec(host, command, stdin).await;
            if !self.gates.enabled.load(Ordering::Acquire) {
                return result;
            }
            let Ok(outcome) = &result else {
                return result;
            };
            let Some(script) = decoded else {
                return result;
            };

            if script.contains("sd_report() {") && script.contains("SD_SUPERVISOR_RESULT") {
                let Ok(report) = PollReport::parse_complete(&outcome.stdout) else {
                    return result;
                };
                let watched = self.gates.watched.lock().expect("watched job lock").clone();
                if let Some(observation) = report
                    .jobs
                    .into_iter()
                    .find(|job| Some(&job.id) == watched.as_ref())
                    && !observation.status.is_terminal()
                {
                    self.gates
                        .hold(
                            GateKind::ActivePoll,
                            self.client,
                            host.name.clone(),
                            Some(observation),
                        )
                        .await;
                }
            } else if script.contains("SD_STATE=")
                && script.contains("if [ -d \"$SD_STATE/slots\" ]; then")
            {
                self.gates
                    .hold(GateKind::CapacityRead, self.client, host.name.clone(), None)
                    .await;
            }
            result
        })
    }
}

fn decode_script(command: &str) -> Option<String> {
    let encoded = command
        .split_whitespace()
        .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    String::from_utf8(bytes).ok()
}

#[derive(Debug)]
struct GateWaitFailure {
    expected: Vec<GateEvent>,
    other: Vec<GateEvent>,
}

impl std::fmt::Display for GateWaitFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "expected events: {:?}; other events: {:?}",
            self.expected, self.other
        )
    }
}

async fn wait_pair(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<GateEvent>,
    kind: GateKind,
) -> Result<[GateEvent; 2], GateWaitFailure> {
    let mut expected = Vec::new();
    let mut other = Vec::new();
    let result = tokio::time::timeout(PHASE_TIMEOUT, async {
        let mut found = std::collections::BTreeMap::new();
        while found.len() < 2 {
            let event = receiver.recv().await.expect("gate event channel open");
            if event.kind == kind {
                expected.push(event.clone());
                found.entry(event.client).or_insert(event);
            } else {
                other.push(event);
            }
        }
        let mut values = found.into_values();
        [
            values.next().expect("first client event"),
            values.next().expect("second client event"),
        ]
    })
    .await;
    match result {
        Ok(pair) => Ok(pair),
        Err(_) => Err(GateWaitFailure { expected, other }),
    }
}

async fn wait_capacity_matrix(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<GateEvent>,
    hosts: &[&str],
) -> Result<Vec<GateEvent>, GateWaitFailure> {
    let mut expected = Vec::new();
    let mut other = Vec::new();
    let result = tokio::time::timeout(PHASE_TIMEOUT, async {
        let mut found = BTreeSet::new();
        while found.len() < hosts.len() * 2 {
            let event = receiver.recv().await.expect("gate event channel open");
            if event.kind == GateKind::CapacityRead
                && hosts.iter().any(|host| *host == event.host)
                && (event.client == 0 || event.client == 1)
            {
                found.insert((event.client, event.host.clone()));
                expected.push(event);
            } else {
                other.push(event);
            }
        }
        expected.clone()
    })
    .await;
    match result {
        Ok(events) => Ok(events),
        Err(_) => Err(GateWaitFailure { expected, other }),
    }
}

async fn task_completion_diagnostic<T: std::fmt::Debug>(
    task: &mut tokio::task::JoinHandle<T>,
) -> String {
    if !task.is_finished() {
        return "unfinished".to_owned();
    }
    match tokio::time::timeout(Duration::from_secs(1), task).await {
        Ok(joined) => format!("finished; join={joined:?}"),
        Err(_) => "reported finished but join timed out".to_owned(),
    }
}

async fn wait_path(path: &Path) {
    tokio::time::timeout(PHASE_TIMEOUT, async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("payload did not reach barrier {}", path.display()));
}

async fn wait_path_or_task<T: std::fmt::Debug>(path: &Path, task: &mut tokio::task::JoinHandle<T>) {
    let deadline = Instant::now() + PHASE_TIMEOUT;
    while Instant::now() < deadline {
        if path.exists() {
            return;
        }
        if task.is_finished() {
            let state = task_completion_diagnostic(task).await;
            panic!(
                "payload task finished before barrier {}: {state}",
                path.display()
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let state = task_completion_diagnostic(task).await;
    panic!(
        "payload did not reach barrier {}; task {state}",
        path.display()
    );
}

struct Releases(Vec<PathBuf>);

impl Releases {
    fn release(&self, index: usize) {
        std::fs::write(&self.0[index], b"release").expect("release payload barrier");
    }
}

impl Drop for Releases {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::write(path, b"release");
        }
    }
}

fn matrix_text(root: &Path, name: &str, points: &[&str]) -> String {
    matrix_text_on(root, name, "resume-local", points)
}

fn matrix_text_on(root: &Path, name: &str, on: &str, points: &[&str]) -> String {
    let values = points
        .iter()
        .map(|point| format!("\"{point}\""))
        .collect::<Vec<_>>()
        .join(", ");
    // The trace line is appended before the `.started` marker is touched, so
    // a test that sees the marker can count the line: in the other order a
    // loaded runner read the trace between the two and counted no launch.
    format!(
        r#"
[manifest]
name = "{name}"
on = "{on}"
max_parallel = 1

[matrix]
seed = [{values}]

[job]
command = ["sh", "-c", "printf '%s\\n' \"$2\" >> \"$1/started-lines\"; touch \"$1/$2.started\"; i=0; while [ ! -e \"$1/$3\" ]; do [ \"$i\" -lt 1500 ] || exit 124; i=$((i + 1)); sleep 0.02; done", "sh", "{}", "{{seed}}", "{{seed}}.release"]
tag = "seed-{{seed}}"
"#,
        root.display()
    )
}

#[derive(Default)]
struct Observer(Mutex<Vec<JobOutcome>>);

impl DrainObserver for Observer {
    fn placed(&self, outcome: &JobOutcome) {
        self.0.lock().expect("observer lock").push(outcome.clone());
    }
}

fn sentinels_unchanged(owner: &FixtureOwner) -> bool {
    owner.sentinels.iter().all(|(path, expected)| {
        std::fs::read(path).is_ok_and(|actual| actual.as_slice() == expected.as_slice())
    })
}

async fn await_started_count(path: &Path, count: usize) {
    tokio::time::timeout(PHASE_TIMEOUT, async {
        while std::fs::read_to_string(path)
            .map(|text| text.lines().filter(|line| *line == "second").count())
            .unwrap_or_default()
            < count
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("only observed fewer than {count} second-point launches"));
}

async fn await_observer_count(observer: &Observer, count: usize) {
    tokio::time::timeout(PHASE_TIMEOUT, async {
        while observer.0.lock().expect("observer lock").len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("observer did not acknowledge {count} placements"));
}

async fn await_observer_tag(observers: &[&Observer], tag_piece: &str) -> JobOutcome {
    tokio::time::timeout(PHASE_TIMEOUT, async {
        loop {
            if let Some(outcome) = observers
                .iter()
                .flat_map(|observer| observer.0.lock().expect("observer lock").clone())
                .find(|outcome| {
                    outcome
                        .tag
                        .as_deref()
                        .is_some_and(|tag| tag.contains(tag_piece))
                })
            {
                return outcome;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("observer did not acknowledge tag containing {tag_piece:?}"))
}

fn observation_quiescent(observation: &JobObservation) -> bool {
    observation.status.is_terminal()
        && !observation.group_alive
        && !observation.supervisor_alive
        && observation.liveness_error.is_none()
}

fn observation_affirmatively_live(observation: &JobObservation) -> bool {
    observation.liveness_error.is_none()
        && match &observation.status {
            JobStatus::Running => observation.group_alive,
            JobStatus::Launching => observation.supervisor_alive,
            _ => false,
        }
}

async fn await_affirmatively_live(
    client: &JobClient<'_>,
    host: &Host,
    id: &JobId,
) -> Result<JobObservation, String> {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    let mut last = "no active poll attempted".to_owned();
    while Instant::now() < deadline {
        match client
            .poll_scoped(host, &[], spacedeck_core::launch::PollScope::Active)
            .await
        {
            Ok(report) => {
                let matches: Vec<_> = report.jobs.iter().filter(|job| &job.id == id).collect();
                if matches.len() == 1 && observation_affirmatively_live(matches[0]) {
                    return Ok(matches[0].clone());
                }
                last = format!("active poll returned {matches:?}");
            }
            Err(error) => last = format!("active poll failed: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(last)
}

async fn await_quiescent(client: &JobClient<'_>, host: &Host, ids: &[JobId]) -> Result<(), String> {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    let mut last = "no poll attempted".to_owned();
    while Instant::now() < deadline {
        match client
            .poll_scoped(host, ids, spacedeck_core::launch::PollScope::All)
            .await
        {
            Ok(report) => {
                let expected: BTreeSet<_> = ids.iter().cloned().collect();
                let mut counts = std::collections::BTreeMap::new();
                for job in &report.jobs {
                    *counts.entry(&job.id).or_insert(0usize) += 1;
                }
                let expected_rows: Vec<_> = report
                    .jobs
                    .iter()
                    .filter(|observation| expected.contains(&observation.id))
                    .collect();
                let expected_observed = expected.iter().all(|id| counts.contains_key(id));
                if expected_observed
                    && expected_rows
                        .iter()
                        .all(|observation| observation_quiescent(observation))
                {
                    let duplicates: Vec<_> = counts
                        .iter()
                        .filter(|(_, count)| **count > 1)
                        .map(|(id, count)| ((**id).clone(), *count))
                        .collect();
                    if !duplicates.is_empty() {
                        eprintln!("quiescent poll included duplicate job rows: {duplicates:?}");
                    }
                    return Ok(());
                }
                last = format!("poll returned {:?}", report.jobs);
            }
            Err(error) => last = format!("poll failed: {error}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(last)
}

async fn local_authority(
    client: &JobClient<'_>,
    host: &Host,
    namespace: &str,
) -> spacedeck_core::token::TokenAuthority {
    let capabilities = client
        .capabilities(host)
        .await
        .expect("local authority capabilities");
    spacedeck_core::token::TokenAuthority::new(
        host.name.clone(),
        capabilities.machine_id.clone().expect("local machine id"),
        namespace,
    )
    .expect("private local token authority")
}

fn prepare_matrix(text: &str, hosts: &[Host]) -> spacedeck_core::schedule::PreparedSubmission {
    let limits = spacedeck_core::inventory::Limits::default();
    let hosts = hosts.to_vec();
    spacedeck_core::schedule::prepare_submission(text, None, None, &limits, &|_: &str| {
        Ok(hosts.clone())
    })
    .expect("prepare coordinated matrix")
}

fn set_of_clients(events: &[GateEvent; 2], kind: GateKind) {
    assert_eq!(events[0].kind, kind);
    assert_eq!(events[1].kind, kind);
    assert_ne!(events[0].client, events[1].client);
}

#[allow(
    clippy::too_many_lines,
    reason = "the coordinated matrix regression synchronizes independent discoveries, permits, and owned cleanup"
)]
#[tokio::test]
async fn concurrent_coordinated_resumes_share_one_pending_member_and_manifest_cap() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption,
        resume_coordinated_manifest, select_coordinated_run, submit_prepared_with_run_authority,
    };

    let mut owner = FixtureOwner::new("coordinated-two-resumes");
    let host = owner.host.clone();
    let inventory = vec![host.clone()];
    let root = owner.root.clone();
    let first_started = root.join("first.started");
    let second_started = root.join("second.started");
    let third_started = root.join("third.started");
    let started_lines = root.join("started-lines");
    let releases = Releases(vec![
        root.join("first.release"),
        root.join("second.release"),
        root.join("third.release"),
    ]);
    let manifest_text = matrix_text(
        &root,
        "coordinated-two-resumes",
        &["first", "second", "third"],
    );
    let prepared = prepare_matrix(&manifest_text, &inventory);

    let (gates, mut events) = Gates::new();
    let transport_a = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 0,
    });
    let transport_b = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 1,
    });
    let client_a = JobClient::new(transport_a.as_ref());
    let client_b = JobClient::new(transport_b.as_ref());
    let authority = local_authority(&client_a, &host, "coord-resume-two").await;
    let submit_options = SubmitOptions::default();
    let submitted = submit_prepared_with_run_authority(
        &client_a,
        &prepared,
        &submit_options,
        &authority,
        &inventory,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .expect("coordinated first placement");
    let run_id = submitted.run_id.clone();
    let SubmittedSubmission::Matrix(initial) = submitted.outcome else {
        panic!("expected coordinated matrix submit");
    };
    let first_id = initial
        .report
        .running
        .first()
        .expect("first matrix member remains held")
        .id
        .clone();
    wait_path(&first_started).await;

    let limits = spacedeck_core::inventory::Limits::default();
    let hosts_for = |_: &str| Ok(inventory.clone());
    let (found_a, found_b) = tokio::join!(
        find_coordinated_resumption(
            &client_a,
            &authority,
            &inventory,
            "coordinated-two-resumes",
            Some(&run_id),
            None,
            &limits,
            &hosts_for,
            1,
            None,
        ),
        find_coordinated_resumption(
            &client_b,
            &authority,
            &inventory,
            "coordinated-two-resumes",
            Some(&run_id),
            None,
            &limits,
            &hosts_for,
            1,
            None,
        ),
    );
    let resumption_a = found_a.expect("independent coordinated discovery A");
    let resumption_b = found_b.expect("independent coordinated discovery B");
    for resumption in [&resumption_a, &resumption_b] {
        assert_eq!(resumption.run_id, run_id);
        assert_eq!(resumption.inner.existing.len(), 1);
        assert_eq!(resumption.inner.remaining.len(), 2);
        assert_eq!(resumption.inner.max_parallel, 1);
    }
    let selected = select_coordinated_run(
        &client_a,
        &authority,
        &inventory,
        "coordinated-two-resumes",
        Some(&run_id),
    )
    .await
    .expect("select immutable run sidecar");
    assert_eq!(selected.snapshot, manifest_text.as_bytes());
    assert_eq!(selected.record.run_id, run_id);

    gates.enable(first_id.clone());
    let observer_a = Arc::new(Observer::default());
    let observer_b = Arc::new(Observer::default());
    let task_transport_a = transport_a.clone();
    let task_transport_b = transport_b.clone();
    let task_authority_a = authority.clone();
    let task_authority_b = authority.clone();
    let inventory_a = inventory.clone();
    let inventory_b = inventory.clone();
    let options_a = SubmitOptions {
        drain_to_completion: true,
        run_id: Some(run_id.clone()),
        ..SubmitOptions::default()
    };
    let options_b = options_a.clone();
    let observer_task_a = observer_a.clone();
    let observer_task_b = observer_b.clone();
    let mut task_a = tokio::spawn(async move {
        let client = JobClient::new(task_transport_a.as_ref());
        resume_coordinated_manifest(
            &client,
            &resumption_a,
            &options_a,
            &task_authority_a,
            &inventory_a,
            observer_task_a.as_ref(),
        )
        .await
    });
    let mut task_b = tokio::spawn(async move {
        let client = JobClient::new(task_transport_b.as_ref());
        resume_coordinated_manifest(
            &client,
            &resumption_b,
            &options_b,
            &task_authority_b,
            &inventory_b,
            observer_task_b.as_ref(),
        )
        .await
    });

    let active = wait_pair(&mut events, GateKind::ActivePoll)
        .await
        .unwrap_or_else(|failure| panic!("actual active-poll gate failed: {failure}"));
    set_of_clients(&active, GateKind::ActivePoll);
    assert!(active.iter().all(|event| {
        event.observation.as_ref().is_some_and(|job| {
            job.id == first_id && !job.status.is_terminal() && job.supervisor_alive
        })
    }));
    releases.release(0);
    gates.release(GateKind::ActivePoll);

    let capacity = match wait_pair(&mut events, GateKind::CapacityRead).await {
        Ok(capacity) => capacity,
        Err(failure) => {
            let state_a = task_completion_diagnostic(&mut task_a).await;
            let state_b = task_completion_diagnostic(&mut task_b).await;
            panic!(
                "actual capacity-read gate failed: {failure}; resume A {state_a}; resume B {state_b}"
            );
        }
    };
    set_of_clients(&capacity, GateKind::CapacityRead);
    let readiness_transport = owner.transport();
    let readiness_client = JobClient::new(&readiness_transport);
    await_quiescent(&readiness_client, &host, std::slice::from_ref(&first_id))
        .await
        .unwrap_or_else(|last| {
            panic!("first permit member not quiescent before capacity release: {last}")
        });
    gates.enabled.store(false, Ordering::Release);
    gates.release(GateKind::CapacityRead);

    wait_path(&second_started).await;
    await_started_count(&started_lines, 1).await;
    assert!(
        !third_started.exists(),
        "third point crossed the held second member"
    );
    let second_outcome = await_observer_tag(&[&observer_a, &observer_b], "second").await;
    releases.release(1);
    await_quiescent(
        &readiness_client,
        &host,
        std::slice::from_ref(&second_outcome.id),
    )
    .await
    .unwrap_or_else(|last| panic!("second member not quiescent before third admission: {last}"));
    wait_path(&third_started).await;
    assert_eq!(
        std::fs::read_to_string(&started_lines)
            .expect("launch trace")
            .lines()
            .filter(|line| *line == "third")
            .count(),
        1,
        "third member launched more than once while the cap is one"
    );
    releases.release(2);

    let (report_a, report_b) =
        tokio::time::timeout(SETTLE_TIMEOUT, async { tokio::join!(task_a, task_b) })
            .await
            .expect("coordinated resumes settle");
    let report_a = report_a.expect("resume A join").expect("resume A");
    let report_b = report_b.expect("resume B join").expect("resume B");
    let outcomes_a = observer_a.0.lock().expect("observer A").clone();
    let outcomes_b = observer_b.0.lock().expect("observer B").clone();
    let mut ids = BTreeSet::from([first_id]);
    for outcome in initial
        .report
        .running
        .iter()
        .chain(initial.report.finished.iter())
        .chain(report_a.report.running.iter())
        .chain(report_a.report.finished.iter())
        .chain(report_b.report.running.iter())
        .chain(report_b.report.finished.iter())
        .chain(outcomes_a.iter())
        .chain(outcomes_b.iter())
    {
        ids.insert(outcome.id.clone());
    }
    let ids: Vec<_> = ids.into_iter().collect();
    await_quiescent(&readiness_client, &host, &ids)
        .await
        .unwrap_or_else(|last| panic!("coordinated jobs did not prove quiescent: {last}"));
    let launches = std::fs::read_to_string(&started_lines).expect("payload launch trace");
    for point in ["first", "second", "third"] {
        assert_eq!(
            launches.lines().filter(|line| *line == point).count(),
            1,
            "{point} launched more than once: {launches:?}"
        );
    }
    assert!(sentinels_unchanged(&owner), "private sentinels changed");
    let fixture_root = owner.root.clone();
    owner.cleanup_after_proof();
    drop(owner);
    assert!(!fixture_root.exists(), "proven fixture root remained");
}

#[allow(
    clippy::too_many_lines,
    reason = "the regression overlaps an original coordinated drain with a separately discovered resume"
)]
#[tokio::test]
async fn coordinated_original_drain_and_resume_share_one_member_permit() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption,
        resume_coordinated_manifest, submit_prepared_with_run_authority,
    };

    let mut owner = FixtureOwner::new("coordinated-original-resume");
    let host = owner.host.clone();
    let inventory = vec![host.clone()];
    let root = owner.root.clone();
    let first_started = root.join("first.started");
    let second_started = root.join("second.started");
    let started_lines = root.join("started-lines");
    let releases = Releases(vec![
        root.join("first.release"),
        root.join("second.release"),
    ]);
    let manifest_text = matrix_text(&root, "coordinated-original-resume", &["first", "second"]);
    let prepared = prepare_matrix(&manifest_text, &inventory);

    let (gates, mut events) = Gates::new();
    let original_transport = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 0,
    });
    let resume_transport = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 1,
    });
    let setup_client = JobClient::new(original_transport.as_ref());
    let authority = local_authority(&setup_client, &host, "coord-original-resume").await;
    let observer_original = Arc::new(Observer::default());
    let task_transport = original_transport.clone();
    let task_authority = authority.clone();
    let task_inventory = inventory.clone();
    let task_prepared = prepared.clone();
    let task_observer = observer_original.clone();
    let original_options = SubmitOptions {
        drain_to_completion: true,
        ..SubmitOptions::default()
    };
    let options_for_task = original_options.clone();
    let mut original_task = tokio::spawn(async move {
        let client = JobClient::new(task_transport.as_ref());
        submit_prepared_with_run_authority(
            &client,
            &task_prepared,
            &options_for_task,
            &task_authority,
            &task_inventory,
            task_observer.as_ref(),
        )
        .await
    });
    wait_path_or_task(&first_started, &mut original_task).await;
    await_observer_count(observer_original.as_ref(), 1).await;
    let first_id = observer_original
        .0
        .lock()
        .expect("original observer")
        .first()
        .expect("original drain placed first point")
        .id
        .clone();

    let readiness_transport = owner.transport();
    let readiness_client = JobClient::new(&readiness_transport);
    let limits = spacedeck_core::inventory::Limits::default();
    let hosts_for = |_: &str| Ok(inventory.clone());
    let resumption = find_coordinated_resumption(
        &readiness_client,
        &authority,
        &inventory,
        "coordinated-original-resume",
        None,
        None,
        &limits,
        &hosts_for,
        1,
        None,
    )
    .await
    .expect("resume finds original run and its pending member");
    assert_eq!(resumption.inner.existing.len(), 1);
    assert_eq!(resumption.inner.remaining.len(), 1);
    assert_eq!(resumption.inner.max_parallel, 1);

    gates.enable(first_id.clone());
    let observer_resume = Arc::new(Observer::default());
    let task_transport = resume_transport.clone();
    let task_authority = authority.clone();
    let task_inventory = inventory.clone();
    let task_observer = observer_resume.clone();
    let resume_options = SubmitOptions {
        drain_to_completion: true,
        ..SubmitOptions::default()
    };
    let mut resume_task = tokio::spawn(async move {
        let client = JobClient::new(task_transport.as_ref());
        resume_coordinated_manifest(
            &client,
            &resumption,
            &resume_options,
            &task_authority,
            &task_inventory,
            task_observer.as_ref(),
        )
        .await
    });
    let active = wait_pair(&mut events, GateKind::ActivePoll)
        .await
        .unwrap_or_else(|failure| panic!("original/resume active gate failed: {failure}"));
    set_of_clients(&active, GateKind::ActivePoll);
    assert!(
        active
            .iter()
            .all(|event| event.observation.as_ref().is_some_and(|job| {
                job.id == first_id && !job.status.is_terminal() && job.supervisor_alive
            }))
    );
    releases.release(0);
    gates.release(GateKind::ActivePoll);

    let capacity = match wait_pair(&mut events, GateKind::CapacityRead).await {
        Ok(capacity) => capacity,
        Err(failure) => {
            let original_state = task_completion_diagnostic(&mut original_task).await;
            let resume_state = task_completion_diagnostic(&mut resume_task).await;
            panic!(
                "original/resume capacity gate failed: {failure}; original {original_state}; resume {resume_state}"
            );
        }
    };
    set_of_clients(&capacity, GateKind::CapacityRead);
    await_quiescent(&readiness_client, &host, std::slice::from_ref(&first_id))
        .await
        .unwrap_or_else(|last| {
            panic!("original member not quiescent before capacity release: {last}")
        });
    gates.enabled.store(false, Ordering::Release);
    gates.release(GateKind::CapacityRead);
    wait_path(&second_started).await;
    await_started_count(&started_lines, 1).await;
    assert_eq!(
        std::fs::read_to_string(&started_lines)
            .expect("trace")
            .lines()
            .filter(|line| *line == "second")
            .count(),
        1
    );
    releases.release(1);

    let (original, resumed) = tokio::time::timeout(SETTLE_TIMEOUT, async {
        tokio::join!(original_task, resume_task)
    })
    .await
    .expect("original drain and resume settle");
    let original = original
        .expect("original task join")
        .expect("coordinated original submit");
    let resumed = resumed
        .expect("resume task join")
        .expect("coordinated resume");
    assert_eq!(original.run_id, resumed.run_id);
    let SubmittedSubmission::Matrix(original_report) = original.outcome else {
        panic!("expected original coordinated matrix result");
    };
    let original_outcomes = observer_original
        .0
        .lock()
        .expect("original observer")
        .clone();
    let resume_outcomes = observer_resume.0.lock().expect("resume observer").clone();
    let mut ids = BTreeSet::from([first_id]);
    for outcome in original_report
        .report
        .running
        .iter()
        .chain(original_report.report.finished.iter())
        .chain(resumed.report.running.iter())
        .chain(resumed.report.finished.iter())
        .chain(original_outcomes.iter())
        .chain(resume_outcomes.iter())
    {
        ids.insert(outcome.id.clone());
    }
    let ids: Vec<_> = ids.into_iter().collect();
    await_quiescent(&readiness_client, &host, &ids)
        .await
        .unwrap_or_else(|last| panic!("original/resume jobs not quiescent: {last}"));
    let launches = std::fs::read_to_string(&started_lines).expect("payload launch trace");
    assert_eq!(
        launches.lines().filter(|line| *line == "second").count(),
        1,
        "{launches:?}"
    );
    assert!(sentinels_unchanged(&owner), "private sentinels changed");
    let fixture_root = owner.root.clone();
    owner.cleanup_after_proof();
    drop(owner);
    assert!(!fixture_root.exists(), "proven fixture root remained");
}

#[allow(
    clippy::too_many_lines,
    reason = "the test forces different real scheduler proposals then verifies the sidecar winner's actual launch"
)]
#[tokio::test]
async fn different_host_proposals_launch_once_on_the_winning_run_permit_host() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption,
        resume_coordinated_manifest, select_coordinated_run, submit_prepared_with_run_authority,
    };

    let mut owner = FixtureOwner::new("coordinated-host-winner");
    let authority_host = owner.host.clone();
    let alpha = owner.worker_host("alpha", 4);
    let beta = owner.worker_host("beta", 4);
    let inventory = vec![authority_host.clone(), alpha.clone(), beta.clone()];
    let workers = vec![alpha.clone(), beta.clone()];
    let root = owner.root.clone();
    let first_started = root.join("first.started");
    let second_started = root.join("second.started");
    let started_lines = root.join("started-lines");
    let releases = Releases(vec![
        root.join("first.release"),
        root.join("second.release"),
    ]);
    let manifest_text = matrix_text_on(
        &root,
        "coordinated-host-winner",
        "workers",
        &["first", "second"],
    );
    let prepared = prepare_matrix(&manifest_text, &workers);

    let (gates, mut events) = Gates::new();
    let transport_a = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 0,
    });
    let transport_b = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 1,
    });
    let setup_client = JobClient::new(transport_a.as_ref());
    let authority = local_authority(&setup_client, &authority_host, "coord-host-winner").await;
    let initial = submit_prepared_with_run_authority(
        &setup_client,
        &prepared,
        &SubmitOptions::default(),
        &authority,
        &inventory,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .expect("coordinated first host placement");
    let run_id = initial.run_id.clone();
    let SubmittedSubmission::Matrix(initial_report) = initial.outcome else {
        panic!("expected coordinated matrix submit");
    };
    let first = initial_report
        .report
        .running
        .first()
        .expect("held first member");
    let first_id = first.id.clone();
    let first_host = workers
        .iter()
        .find(|host| host.name == first.host)
        .expect("first job host is an original candidate")
        .clone();
    wait_path(&first_started).await;

    // Same immutable target identities, different real inventory capacities.
    // With the first member held, client A's tightest free candidate is alpha;
    // client B's is beta. Both still retain the winner as a valid candidate.
    let alpha_a = owner.worker_host("alpha", 2);
    let beta_a = owner.worker_host("beta", 3);
    let alpha_b = owner.worker_host("alpha", 3);
    let beta_b = owner.worker_host("beta", 2);
    let inventory_a = vec![authority_host.clone(), alpha_a.clone(), beta_a.clone()];
    let inventory_b = vec![authority_host.clone(), alpha_b.clone(), beta_b.clone()];
    let workers_a = vec![alpha_a, beta_a];
    let workers_b = vec![alpha_b, beta_b];
    let limits = spacedeck_core::inventory::Limits::default();
    let resolve_a = |_: &str| Ok(workers_a.clone());
    let resolve_b = |_: &str| Ok(workers_b.clone());
    let client_a = JobClient::new(transport_a.as_ref());
    let client_b = JobClient::new(transport_b.as_ref());
    let (found_a, found_b) = tokio::join!(
        find_coordinated_resumption(
            &client_a,
            &authority,
            &inventory_a,
            "coordinated-host-winner",
            Some(&run_id),
            None,
            &limits,
            &resolve_a,
            2,
            None,
        ),
        find_coordinated_resumption(
            &client_b,
            &authority,
            &inventory_b,
            "coordinated-host-winner",
            Some(&run_id),
            None,
            &limits,
            &resolve_b,
            2,
            None,
        ),
    );
    let resumption_a = found_a.expect("host proposal A discovery");
    let resumption_b = found_b.expect("host proposal B discovery");
    assert_eq!(resumption_a.inner.remaining.len(), 1);
    assert_eq!(resumption_b.inner.remaining.len(), 1);
    assert_eq!(resumption_a.inner.existing.len(), 1);
    assert_eq!(resumption_b.inner.existing.len(), 1);
    assert_eq!(
        resumption_a
            .inner
            .hosts
            .iter()
            .find(|host| host.name == "alpha")
            .expect("proposal A alpha")
            .slots,
        2
    );
    assert_eq!(
        resumption_a
            .inner
            .hosts
            .iter()
            .find(|host| host.name == "beta")
            .expect("proposal A beta")
            .slots,
        3
    );
    assert_eq!(
        resumption_b
            .inner
            .hosts
            .iter()
            .find(|host| host.name == "alpha")
            .expect("proposal B alpha")
            .slots,
        3
    );
    assert_eq!(
        resumption_b
            .inner
            .hosts
            .iter()
            .find(|host| host.name == "beta")
            .expect("proposal B beta")
            .slots,
        2
    );
    let selected = select_coordinated_run(
        &client_a,
        &authority,
        &inventory_a,
        "coordinated-host-winner",
        Some(&run_id),
    )
    .await
    .expect("selected host-winner sidecar");
    assert_eq!(selected.snapshot, manifest_text.as_bytes());
    let planned_a = resumption_a.inner.remaining[0].clone();
    let planned_b = resumption_b.inner.remaining[0].clone();

    gates.enable(first_id.clone());
    let observer_a = Arc::new(Observer::default());
    let observer_b = Arc::new(Observer::default());
    let task_transport_a = transport_a.clone();
    let task_transport_b = transport_b.clone();
    let task_authority_a = authority.clone();
    let task_authority_b = authority.clone();
    let task_inventory_a = inventory_a.clone();
    let task_inventory_b = inventory_b.clone();
    let task_observer_a = observer_a.clone();
    let task_observer_b = observer_b.clone();
    let options_a = SubmitOptions {
        drain_to_completion: true,
        run_id: Some(run_id.clone()),
        ..SubmitOptions::default()
    };
    let options_b = options_a.clone();
    let mut task_a = tokio::spawn(async move {
        let client = JobClient::new(task_transport_a.as_ref());
        resume_coordinated_manifest(
            &client,
            &resumption_a,
            &options_a,
            &task_authority_a,
            &task_inventory_a,
            task_observer_a.as_ref(),
        )
        .await
    });
    let mut task_b = tokio::spawn(async move {
        let client = JobClient::new(task_transport_b.as_ref());
        resume_coordinated_manifest(
            &client,
            &resumption_b,
            &options_b,
            &task_authority_b,
            &task_inventory_b,
            task_observer_b.as_ref(),
        )
        .await
    });
    let active = wait_pair(&mut events, GateKind::ActivePoll)
        .await
        .unwrap_or_else(|failure| panic!("host-race active gate failed: {failure}"));
    set_of_clients(&active, GateKind::ActivePoll);
    assert!(
        active
            .iter()
            .all(|event| event.observation.as_ref().is_some_and(|job| {
                job.id == first_id && !job.status.is_terminal() && job.supervisor_alive
            }))
    );
    releases.release(0);
    gates.release(GateKind::ActivePoll);
    let capacity = match wait_capacity_matrix(&mut events, &["alpha", "beta"]).await {
        Ok(capacity) => capacity,
        Err(failure) => {
            let state_a = task_completion_diagnostic(&mut task_a).await;
            let state_b = task_completion_diagnostic(&mut task_b).await;
            panic!("host-race capacity gate failed: {failure}; A {state_a}; B {state_b}");
        }
    };
    assert_eq!(
        capacity
            .iter()
            .map(|event| (event.client, event.host.as_str()))
            .collect::<BTreeSet<_>>()
            .len(),
        4,
        "need both real capacity responses per client"
    );
    let readiness_transport = owner.transport();
    let readiness_client = JobClient::new(&readiness_transport);
    await_quiescent(
        &readiness_client,
        &first_host,
        std::slice::from_ref(&first_id),
    )
    .await
    .unwrap_or_else(|last| panic!("first host member not quiescent: {last}"));
    let candidates_a = vec![
        spacedeck_core::schedule::Candidate::new(
            &workers_a[0],
            readiness_client
                .occupancy(&workers_a[0])
                .await
                .expect("alpha capacity for proposal A")
                .free(),
        ),
        spacedeck_core::schedule::Candidate::new(
            &workers_a[1],
            readiness_client
                .occupancy(&workers_a[1])
                .await
                .expect("beta capacity for proposal A")
                .free(),
        ),
    ];
    let candidates_b = vec![
        spacedeck_core::schedule::Candidate::new(
            &workers_b[0],
            readiness_client
                .occupancy(&workers_b[0])
                .await
                .expect("alpha capacity for proposal B")
                .free(),
        ),
        spacedeck_core::schedule::Candidate::new(
            &workers_b[1],
            readiness_client
                .occupancy(&workers_b[1])
                .await
                .expect("beta capacity for proposal B")
                .free(),
        ),
    ];
    let mut cursor_a = 0;
    let mut cursor_b = 0;
    let proposal_a =
        spacedeck_core::schedule::choose(&planned_a, &candidates_a, &mut cursor_a, None)
            .expect("proposal A candidate");
    let proposal_b =
        spacedeck_core::schedule::choose(&planned_b, &candidates_b, &mut cursor_b, None)
            .expect("proposal B candidate");
    assert_eq!(proposal_a.name, "alpha");
    assert_eq!(proposal_b.name, "beta");
    assert_ne!(
        proposal_a.name, proposal_b.name,
        "test proposals must diverge"
    );
    gates.enabled.store(false, Ordering::Release);
    gates.release(GateKind::CapacityRead);
    wait_path(&second_started).await;
    await_started_count(&started_lines, 1).await;
    releases.release(1);

    let (report_a, report_b) =
        tokio::time::timeout(SETTLE_TIMEOUT, async { tokio::join!(task_a, task_b) })
            .await
            .expect("competing host proposals settle");
    let report_a = report_a
        .expect("host proposal A join")
        .expect("host proposal A");
    let report_b = report_b
        .expect("host proposal B join")
        .expect("host proposal B");
    assert_eq!(report_a.run_id, run_id);
    assert_eq!(report_b.run_id, run_id);
    let outcomes_a = observer_a.0.lock().expect("observer A").clone();
    let outcomes_b = observer_b.0.lock().expect("observer B").clone();
    let second_outcomes: Vec<_> = outcomes_a
        .iter()
        .chain(outcomes_b.iter())
        .filter(|outcome| {
            outcome
                .tag
                .as_deref()
                .is_some_and(|tag| tag.contains("second"))
        })
        .cloned()
        .collect();
    assert_eq!(
        second_outcomes.len(),
        1,
        "one actual scheduler launch must win: {second_outcomes:?}"
    );
    let launch_host = &second_outcomes[0].host;
    assert!(
        launch_host == "alpha" || launch_host == "beta",
        "unexpected winner host {launch_host}"
    );
    let selected_after = select_coordinated_run(
        &readiness_client,
        &authority,
        &inventory,
        "coordinated-host-winner",
        Some(&run_id),
    )
    .await
    .expect("read winning permit after actual launch");
    let pending = selected_after
        .record
        .permits
        .iter()
        .find(|permit| permit.member_id == "matrix:1")
        .expect("second member permit");
    assert_eq!(
        pending.host, *launch_host,
        "actual launch did not converge on winning permit host"
    );
    assert!(!pending.job_id.is_empty());
    let second_id = second_outcomes[0].id.clone();
    await_quiescent(
        &readiness_client,
        &first_host,
        std::slice::from_ref(&first_id),
    )
    .await
    .unwrap_or_else(|last| panic!("first host member not quiescent: {last}"));
    let winning_host = workers
        .iter()
        .find(|host| host.name == *launch_host)
        .expect("winning permit host is an immutable candidate");
    await_quiescent(
        &readiness_client,
        winning_host,
        std::slice::from_ref(&second_id),
    )
    .await
    .unwrap_or_else(|last| panic!("winning member not quiescent: {last}"));
    let launches = std::fs::read_to_string(&started_lines).expect("payload launch trace");
    assert_eq!(
        launches.lines().filter(|line| *line == "second").count(),
        1,
        "{launches:?}"
    );
    assert!(sentinels_unchanged(&owner), "private sentinels changed");
    let fixture_root = owner.root.clone();
    owner.cleanup_after_proof();
    drop(owner);
    assert!(!fixture_root.exists(), "proven fixture root remained");
}

#[tokio::test]
async fn reserved_pin_excluded_during_coordinated_resume_does_not_block_later_member() {
    let mut owner = FixtureOwner::new("resume-excluded-reserved-pin");
    let authority_host = owner.host.clone();
    let alpha = owner.worker_host("alpha", 4);
    let beta = owner.worker_host("beta", 4);
    let inventory = vec![authority_host.clone(), alpha.clone(), beta.clone()];
    let workers = vec![alpha.clone(), beta.clone()];
    let root = owner.root.clone();
    let started_lines = root.join("started-lines");
    let releases = Releases(vec![
        root.join("first.release"),
        root.join("second.release"),
    ]);
    let manifest_text = matrix_text_on(
        &root,
        "resume-excluded-reserved-pin",
        "workers",
        &["first", "second"],
    )
    .replace("max_parallel = 1", "max_parallel = 2");
    let prepared = prepare_matrix(&manifest_text, &workers);
    let setup_transport = owner.transport();
    let setup_client = JobClient::new(&setup_transport);
    let authority = local_authority(&setup_client, &authority_host, "resume-reserved-pin").await;
    let observer = Arc::new(Observer::default());
    let run_id = seed_reserved_resume_member(
        &owner,
        &setup_client,
        &prepared,
        &inventory,
        &authority,
        &started_lines,
        &observer,
    )
    .await;
    let later_id = resume_after_reserved_pin(
        &setup_client,
        &inventory,
        &workers,
        &beta,
        &authority,
        &run_id,
        &observer,
    )
    .await;

    wait_path(&root.join("second.started")).await;
    assert!(
        !root.join("first.started").exists(),
        "excluded Reserved member launched on its pinned host"
    );
    releases.release(1);
    await_quiescent(&setup_client, &beta, std::slice::from_ref(&later_id))
        .await
        .unwrap_or_else(|last| panic!("later beta member did not become quiescent: {last}"));
    assert_eq!(
        std::fs::read_to_string(&started_lines)
            .expect("launch trace")
            .lines()
            .filter(|line| *line == "second")
            .count(),
        1,
        "later member should launch exactly once"
    );
    assert!(sentinels_unchanged(&owner), "private sentinels changed");
    let fixture_root = owner.root.clone();
    owner.cleanup_after_proof();
    drop(owner);
    assert!(!fixture_root.exists(), "proven fixture root remained");
}

async fn seed_reserved_resume_member(
    owner: &FixtureOwner,
    setup_client: &JobClient<'_>,
    prepared: &spacedeck_core::schedule::PreparedSubmission,
    inventory: &[Host],
    authority: &spacedeck_core::token::TokenAuthority,
    started_lines: &Path,
    observer: &Arc<Observer>,
) -> spacedeck_core::run::RunId {
    use spacedeck_core::schedule::{
        SubmitOptions, select_coordinated_run, submit_prepared_with_run_authority,
    };

    let (gates, mut events) = Gates::new();
    gates.enabled.store(true, Ordering::Release);
    let gated_transport = Arc::new(GatedLocal {
        inner: owner.transport(),
        gates: gates.clone(),
        client: 0,
    });
    let prepared_for_submit = prepared.clone();
    let options = SubmitOptions::default();
    let authority_for_submit = authority.clone();
    let inventory_for_submit = inventory.to_vec();
    let observer_for_submit = observer.clone();
    let initial_submit = tokio::spawn(async move {
        let gated_client = JobClient::new(gated_transport.as_ref());
        submit_prepared_with_run_authority(
            &gated_client,
            &prepared_for_submit,
            &options,
            &authority_for_submit,
            &inventory_for_submit,
            observer_for_submit.as_ref(),
        )
        .await
    });
    let capacity_event = tokio::time::timeout(PHASE_TIMEOUT, async {
        loop {
            let event = events
                .recv()
                .await
                .expect("capacity gate event channel open");
            if event.kind == GateKind::CapacityRead {
                break event;
            }
        }
    })
    .await
    .expect("initial submit reaches target capacity admission");
    assert!(
        capacity_event.host == "alpha" || capacity_event.host == "beta",
        "unexpected initial capacity host: {}",
        capacity_event.host
    );

    let run = select_coordinated_run(
        setup_client,
        authority,
        inventory,
        "resume-excluded-reserved-pin",
        None,
    )
    .await
    .expect("select registered run before first admission");
    assert_eq!(run.record.members.len(), 2);
    let run_id = run.record.run_id.clone();
    let created_at_ms = run.record.created_at_ms;
    let first_job_id =
        spacedeck_core::token::stable_job_id(run_id.as_str(), "matrix:0", created_at_ms);
    let mut reserved = run.record.clone();
    let acquired = reserved
        .reserve_member("matrix:0", first_job_id.as_str(), "alpha", 2)
        .expect("seed legal crash-after-reservation state");
    assert!(matches!(
        acquired,
        spacedeck_core::run::RunReserveResult::Acquired { .. }
    ));
    setup_client
        .compare_exchange_run_with_authority(
            Some(authority),
            inventory,
            &reserved.manifest_id,
            &run_id,
            &run.record,
            &reserved,
        )
        .await
        .expect("persist a valid Reserved member before target admission");

    initial_submit.abort();
    let aborted = initial_submit.await;
    assert!(
        aborted.is_err(),
        "initial submit should be interrupted before launch"
    );
    gates.enabled.store(false, Ordering::Release);
    assert!(
        !started_lines.exists(),
        "interrupted initial submit launched a payload"
    );

    run_id
}

async fn resume_after_reserved_pin(
    setup_client: &JobClient<'_>,
    inventory: &[Host],
    workers: &[Host],
    beta: &Host,
    authority: &spacedeck_core::token::TokenAuthority,
    run_id: &spacedeck_core::run::RunId,
    observer: &Arc<Observer>,
) -> JobId {
    use spacedeck_core::schedule::{
        SubmitOptions, find_coordinated_resumption, resume_coordinated_manifest,
        select_coordinated_run,
    };

    let hosts_for = |expression: &str| match expression {
        "workers" => Ok(workers.to_vec()),
        "beta" => Ok(vec![beta.clone()]),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let selected = find_coordinated_resumption(
        setup_client,
        authority,
        inventory,
        "resume-excluded-reserved-pin",
        Some(run_id),
        None,
        &spacedeck_core::inventory::Limits::default(),
        &hosts_for,
        1,
        Some("beta"),
    )
    .await
    .expect("discover run narrowed to beta");
    assert_eq!(selected.inner.remaining.len(), 2);
    let report = resume_coordinated_manifest(
        setup_client,
        &selected,
        &SubmitOptions {
            run_id: Some(run_id.clone()),
            ..SubmitOptions::default()
        },
        authority,
        inventory,
        observer.as_ref(),
    )
    .await
    .expect("resume should leave excluded pin pending and place eligible work");

    assert_eq!(report.run_id, run_id.clone());
    assert!(
        report.report.unplaced.iter().any(|(index, reason)| {
            *index == 0 && reason.contains("matrix:0") && reason.contains("alpha")
        }),
        "excluded reservation needs an explicit pin diagnostic: {:?}",
        report.report.unplaced
    );
    let later = report
        .report
        .running
        .iter()
        .chain(report.report.finished.iter())
        .find(|outcome| outcome.index == 1)
        .expect("later eligible member must not be head-blocked");
    assert_eq!(later.host, "beta");
    let after = select_coordinated_run(
        setup_client,
        authority,
        inventory,
        "resume-excluded-reserved-pin",
        Some(run_id),
    )
    .await
    .expect("reread run accounting after narrowed resume");
    let first_permit = after
        .record
        .permits
        .iter()
        .find(|permit| permit.member_id == "matrix:0")
        .expect("excluded member permit remains durable");
    assert_eq!(first_permit.host, "alpha");
    assert_eq!(
        first_permit.state,
        spacedeck_core::run::RunPermitState::Reserved,
        "narrowing must retain the excluded member permit"
    );
    assert_eq!(after.record.held_permits(), 2);
    later.id.clone()
}

#[derive(Debug, Clone)]
struct GangProgressAtBetaBoundary {
    read_error: Option<String>,
    alpha_permit_submitted: bool,
    beta_permit_reserved: bool,
    submission_read_error: Option<String>,
    submission_launch: SubmissionLaunchAtBoundary,
    alpha_observer_calls: usize,
    alpha_job_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubmissionLaunchAtBoundary {
    ReadyWithAlphaOnly,
    NotReady,
    AlphaMissing,
    BetaAlreadyLaunched,
}

/// Fails beta only after reading the authority while beta's rank launch is
/// entering the transport. This observes the durable state at the ordering
/// boundary itself, before the injected failure can unwind the gang.
struct FailCoordinatedBetaGangLaunch {
    inner: IsolatedLocal,
    authority: spacedeck_core::token::TokenAuthority,
    inventory: Vec<Host>,
    run_id: spacedeck_core::run::RunId,
    observer: Arc<Observer>,
    beta_launch_attempts: std::sync::atomic::AtomicUsize,
    fail_beta_once: AtomicBool,
    fail_beta_claim_once: AtomicBool,
    retry_peer_fault: std::sync::atomic::AtomicUsize,
    retry_peer_fault_observed: std::sync::atomic::AtomicUsize,
    acknowledged_jobs: Mutex<Vec<(String, JobId)>>,
    boundary: Mutex<Option<GangProgressAtBetaBoundary>>,
}

#[derive(Clone, Copy)]
enum RetryPeerFault {
    MetadataRunMismatch,
    UnreadPoll,
}

impl RetryPeerFault {
    fn code(self) -> usize {
        match self {
            Self::MetadataRunMismatch => 1,
            Self::UnreadPoll => 2,
        }
    }
}

impl FailCoordinatedBetaGangLaunch {
    async fn read_submission_at_boundary(
        &self,
        client: &JobClient<'_>,
        coordinated: &spacedeck_core::jobs::run::CoordinatedRun,
    ) -> Result<Option<spacedeck_core::token::SubmissionRecord>, String> {
        let identity = coordinated
            .record
            .token_identity
            .as_ref()
            .ok_or_else(|| "coordinated run has no durable submission identity".to_owned())?;
        let owner = spacedeck_core::token::TokenOwner::new_at(
            coordinated.record.run_id.as_str(),
            Some(&coordinated.record.fingerprint),
            Some(coordinated.record.created_at_ms),
        )
        .map_err(|error| error.to_string())?;
        client
            .read_submission_record_with_identity(
                &self.authority,
                &self.inventory,
                identity,
                &owner,
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn capture_beta_boundary(&self) {
        let client = JobClient::new(&self.inner);
        let read = client
            .read_run_with_authority(
                Some(&self.authority),
                &self.inventory,
                "coordinated-gang-progress",
                &self.run_id,
            )
            .await
            .map_err(|error| error.to_string());
        let submission = match &read {
            Ok(coordinated) => Some(self.read_submission_at_boundary(&client, coordinated).await),
            Err(_) => None,
        };
        let (alpha_observer_calls, alpha_job_id) = self.alpha_acknowledgement_evidence();
        let boundary = Self::capture_boundary(
            read,
            submission.as_ref(),
            alpha_observer_calls,
            alpha_job_id,
        );
        *self.boundary.lock().expect("gang progress boundary") = Some(boundary);
    }

    fn alpha_acknowledgement_evidence(&self) -> (usize, Option<String>) {
        let alpha_job_id = self
            .acknowledged_jobs
            .lock()
            .expect("acknowledged gang jobs")
            .iter()
            .find(|(name, _)| name == "alpha")
            .map(|(_, id)| id.to_string());
        let calls = self
            .observer
            .0
            .lock()
            .expect("gang observer")
            .iter()
            .filter(|outcome| {
                outcome.index == 0
                    && outcome.host == "alpha"
                    && alpha_job_id
                        .as_deref()
                        .is_some_and(|id| outcome.id.as_str() == id)
            })
            .count();
        (calls, alpha_job_id)
    }

    fn capture_boundary(
        read: Result<spacedeck_core::jobs::run::CoordinatedRun, String>,
        submission: Option<&Result<Option<spacedeck_core::token::SubmissionRecord>, String>>,
        alpha_observer_calls: usize,
        alpha_job_id: Option<String>,
    ) -> GangProgressAtBetaBoundary {
        let coordinated = match read {
            Ok(coordinated) => coordinated,
            Err(error) => {
                return GangProgressAtBetaBoundary {
                    read_error: Some(error),
                    alpha_permit_submitted: false,
                    beta_permit_reserved: false,
                    submission_read_error: Some(
                        "run could not be read at the beta launch boundary".to_owned(),
                    ),
                    submission_launch: SubmissionLaunchAtBoundary::NotReady,
                    alpha_observer_calls,
                    alpha_job_id,
                };
            }
        };
        let alpha = coordinated
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "gang-rank:0");
        let beta = coordinated
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "gang-rank:1");
        let submission_read_error = match submission {
            Some(Ok(Some(_))) => None,
            Some(Ok(None)) => Some("durable submission record is missing".to_owned()),
            Some(Err(error)) => Some(error.clone()),
            None => Some("run read did not provide submission identity".to_owned()),
        };
        let submission_launch = match submission
            .and_then(|record| record.as_ref().ok())
            .and_then(Option::as_ref)
        {
            Some(record)
                if record.progress.launch
                    != spacedeck_core::token::SubmissionLaunchPhase::Ready =>
            {
                SubmissionLaunchAtBoundary::NotReady
            }
            Some(record)
                if record
                    .progress
                    .launched_members
                    .iter()
                    .any(|member| member == "gang-rank:1") =>
            {
                SubmissionLaunchAtBoundary::BetaAlreadyLaunched
            }
            Some(record)
                if record.progress.launched_members.len() == 1
                    && record
                        .progress
                        .launched_members
                        .iter()
                        .any(|member| member == "gang-rank:0") =>
            {
                SubmissionLaunchAtBoundary::ReadyWithAlphaOnly
            }
            Some(_) => SubmissionLaunchAtBoundary::AlphaMissing,
            None => SubmissionLaunchAtBoundary::NotReady,
        };
        GangProgressAtBetaBoundary {
            read_error: None,
            alpha_permit_submitted: alpha.is_some_and(|permit| {
                permit.host == "alpha"
                    && permit.job_id == alpha_job_id.as_deref().unwrap_or_default()
                    && permit.state == spacedeck_core::run::RunPermitState::Submitted
            }),
            beta_permit_reserved: beta.is_some_and(|permit| {
                permit.host == "beta"
                    && permit.state == spacedeck_core::run::RunPermitState::Reserved
            }),
            submission_read_error,
            submission_launch,
            alpha_observer_calls,
            alpha_job_id,
        }
    }
}

impl Transport for FailCoordinatedBetaGangLaunch {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let script = decode_script(command);
            let is_slot_claim = script.as_deref().is_some_and(|script| {
                script.contains("SD_CLAIM=\"$SD_STATE/claims/$SD_JOB\"")
                    && script.contains("result=insufficient")
            });
            if is_slot_claim
                && host.name == "beta"
                && self.fail_beta_claim_once.swap(false, Ordering::AcqRel)
            {
                self.capture_beta_boundary().await;
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "result=insufficient\nheld=0\n".to_owned(),
                    ..ExecOutcome::default()
                });
            }

            let is_launch = is_managed_launch(command);
            if is_launch && host.name == "beta" {
                self.beta_launch_attempts.fetch_add(1, Ordering::AcqRel);
            }
            if is_launch && host.name == "beta" && self.fail_beta_once.swap(false, Ordering::AcqRel)
            {
                self.capture_beta_boundary().await;
                return Ok(ExecOutcome {
                    exit: Some(23),
                    stderr: "simulated coordinated rank 1 launch failure".to_owned(),
                    ..ExecOutcome::default()
                });
            }

            let mut outcome = self.inner.exec(host, command, stdin).await?;
            self.apply_retry_peer_fault(host, script.as_deref(), &mut outcome);
            if is_launch
                && let Some(id) = outcome
                    .stdout
                    .lines()
                    .find_map(|line| line.strip_prefix("job_id="))
                    .and_then(|text| JobId::parse(text).ok())
            {
                self.acknowledged_jobs
                    .lock()
                    .expect("acknowledged gang jobs")
                    .push((host.name.clone(), id));
            }
            Ok(outcome)
        })
    }
}

impl FailCoordinatedBetaGangLaunch {
    fn apply_retry_peer_fault(&self, host: &Host, script: Option<&str>, outcome: &mut ExecOutcome) {
        let fault = self.retry_peer_fault.load(Ordering::Acquire);
        if host.name != "alpha" || fault == 0 {
            return;
        }
        let changed = match (fault, script) {
            (1, Some(script)) if script.contains("meta.json") => {
                // A single read answers the JSON itself; a batch read frames
                // each record as `record\t<id>\tpresent\t<base64>`.
                if outcome.stdout.starts_with("meta-batch-v1\n") {
                    let mut changed = false;
                    outcome.stdout = outcome
                        .stdout
                        .lines()
                        .map(|line| {
                            let fields: Vec<&str> = line.split('\t').collect();
                            if let ["record", id, "present", data] = fields[..]
                                && let Some(mismatched) = mismatched_run_metadata(data)
                            {
                                changed = true;
                                format!("record\t{id}\tpresent\t{mismatched}")
                            } else {
                                line.to_owned()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join("\n")
                        + "\n";
                    changed
                } else {
                    let Ok(mut metadata) =
                        serde_json::from_str::<serde_json::Value>(&outcome.stdout)
                    else {
                        return;
                    };
                    let Some(object) = metadata.as_object_mut() else {
                        return;
                    };
                    object.insert("run_id".to_owned(), serde_json::json!("b".repeat(64)));
                    outcome.stdout = metadata.to_string();
                    true
                }
            }
            (2, Some(script)) if script.contains("poll_complete") => {
                let alpha_id = self
                    .acknowledged_jobs
                    .lock()
                    .expect("acknowledged gang jobs")
                    .iter()
                    .find(|(name, _)| name == "alpha")
                    .map(|(_, id)| id.to_string());
                let Some(alpha_id) = alpha_id else {
                    return;
                };
                let prefix = format!("job\t{alpha_id}\t");
                let mut changed = false;
                outcome.stdout = outcome
                    .stdout
                    .lines()
                    .map(|line| {
                        if line.starts_with(&prefix) {
                            changed |= line.contains("\tliveness=ok\t");
                            line.replace(
                                "\tliveness=ok\t",
                                "\tliveness=unknown:process_group_liveness_unknown\t",
                            )
                        } else {
                            line.to_owned()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
                    + "\n";
                if changed {
                    outcome.exit = Some(75);
                }
                changed
            }
            _ => false,
        };
        if changed {
            self.retry_peer_fault_observed
                .fetch_add(1, Ordering::AcqRel);
        }
    }
}

/// One batch-framed `meta.json`, decoded, given a foreign run id, re-encoded.
fn mismatched_run_metadata(data: &str) -> Option<String> {
    use base64::Engine as _;
    let engine = base64::engine::general_purpose::STANDARD;
    let raw = engine.decode(data).ok()?;
    let mut metadata = serde_json::from_slice::<serde_json::Value>(&raw).ok()?;
    metadata
        .as_object_mut()?
        .insert("run_id".to_owned(), serde_json::json!("b".repeat(64)));
    Some(engine.encode(metadata.to_string()))
}

fn is_managed_launch(command: &str) -> bool {
    command
        .split_whitespace()
        .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
        .any(|encoded| {
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .is_some_and(|script| script.contains("SD_LAUNCH_RC=$?; sd_prelaunch_cleanup"))
        })
}

/// A coordinated gang must durably acknowledge rank zero before attempting
/// rank one's failing transport call.
#[tokio::test]
async fn coordinated_gang_persists_and_observes_each_ack_before_next_rank() {
    let mut owner = FixtureOwner::new("coordinated-gang-progress-order");
    let attempt = start_coordinated_gang_attempt(&owner, "ignore", false).await;
    let transport = &attempt.transport;
    let observer = &attempt.observer;
    let run_id = &attempt.run_id;
    let result = attempt.result;
    let cleanup = settle_gang_fixture(&mut owner, transport, &attempt.alpha, &attempt.beta).await;
    let boundary = cleanup.boundary;
    let acknowledged_jobs = cleanup.acknowledged_jobs;

    assert_eq!(
        transport.beta_launch_attempts.load(Ordering::Acquire),
        1,
        "the beta transport failure must occur at rank one's launch boundary; submit result: {:?}",
        result.as_ref().err()
    );
    let boundary = boundary.expect("beta launch boundary was not observed");
    assert!(
        boundary.read_error.is_none(),
        "could not read authority before beta failure: {:?}",
        boundary.read_error
    );
    assert!(
        boundary.alpha_permit_submitted,
        "rank zero was not durably Submitted before rank one's launch"
    );
    assert!(
        boundary.beta_permit_reserved,
        "rank one must still be Reserved at its launch boundary"
    );
    assert!(
        boundary.submission_read_error.is_none(),
        "could not read durable submission progress before beta failure: {:?}",
        boundary.submission_read_error
    );
    assert_eq!(
        boundary.submission_launch,
        SubmissionLaunchAtBoundary::ReadyWithAlphaOnly,
        "submission progress must be launch-ready with rank zero only before beta acknowledgement"
    );
    assert_eq!(boundary.alpha_observer_calls, 1);
    let alpha_job_id = boundary
        .alpha_job_id
        .expect("rank zero target acknowledgement missing");
    assert_eq!(acknowledged_jobs.len(), 1);
    assert_eq!(acknowledged_jobs[0].0, "alpha");
    assert_eq!(acknowledged_jobs[0].1.to_string(), alpha_job_id);

    let error = result.expect_err("beta rank launch should fail");
    assert_partial_gang_error(error, run_id, &alpha_job_id);
    assert_eq!(observer.0.lock().expect("gang observer").len(), 1);
    assert!(cleanup.sentinels_preserved, "private sentinels changed");
}

/// A same-token retry must reconcile an acknowledged rank after gang unwind
/// has already made that rank terminal and quiescent.
#[tokio::test]
async fn coordinated_gang_retry_refuses_after_unwind_makes_acknowledged_rank_terminal() {
    let mut owner = FixtureOwner::new("coordinated-gang-terminal-retry");
    let evidence = Box::pin(run_terminal_peer_retry(&mut owner)).await;
    assert_terminal_peer_retry(evidence);
}

struct TerminalPeerRetryEvidence {
    run_id: spacedeck_core::run::RunId,
    alpha_job_id: Option<JobId>,
    initial_result: CoordinatedSubmitResult,
    rank_zero_quiescence: Option<Result<(), String>>,
    retry: Option<CoordinatedSubmitResult>,
    recovered_run: Option<CoordinatedRunReadResult>,
    beta_launches: usize,
    cleanup: SettledGangFixture,
}

async fn run_terminal_peer_retry(owner: &mut FixtureOwner) -> TerminalPeerRetryEvidence {
    let attempt = start_coordinated_gang_attempt(owner, "kill", true).await;
    let alpha_job_id = attempt
        .transport
        .acknowledged_jobs
        .lock()
        .expect("acknowledged gang jobs")
        .iter()
        .find(|(host, _)| host == "alpha")
        .map(|(_, id)| id.clone());

    let client = JobClient::new(&attempt.transport);
    let rank_zero_quiescence = match &alpha_job_id {
        Some(id) => Some(await_quiescent(&client, &attempt.alpha, std::slice::from_ref(id)).await),
        None => None,
    };
    let retry = if rank_zero_quiescence.as_ref().is_some_and(Result::is_ok) {
        Some(
            spacedeck_core::schedule::submit_prepared_with_run_authority(
                &client,
                &attempt.prepared,
                &attempt.options,
                &attempt.authority,
                &attempt.inventory,
                attempt.observer.as_ref(),
            )
            .await,
        )
    } else {
        None
    };
    let recovered_run = if retry.is_some() {
        Some(
            client
                .read_run_with_authority(
                    Some(&attempt.authority),
                    &attempt.inventory,
                    "coordinated-gang-progress",
                    &attempt.run_id,
                )
                .await,
        )
    } else {
        None
    };
    let initial_result = attempt.result;
    let beta_launches = attempt
        .transport
        .beta_launch_attempts
        .load(Ordering::Acquire);
    let cleanup =
        settle_gang_fixture(owner, &attempt.transport, &attempt.alpha, &attempt.beta).await;
    TerminalPeerRetryEvidence {
        run_id: attempt.run_id,
        alpha_job_id,
        initial_result,
        rank_zero_quiescence,
        retry,
        recovered_run,
        beta_launches,
        cleanup,
    }
}

fn assert_terminal_peer_retry(evidence: TerminalPeerRetryEvidence) {
    assert!(
        evidence.cleanup.sentinels_preserved,
        "private sentinels changed"
    );
    let boundary = evidence
        .cleanup
        .boundary
        .expect("beta preclaim failure boundary was not observed");
    assert!(
        boundary.read_error.is_none(),
        "run read failed at beta claim"
    );
    assert!(
        boundary.alpha_permit_submitted,
        "rank zero was not durably Submitted before beta's slot claim"
    );
    assert!(
        boundary.beta_permit_reserved,
        "rank one must remain Reserved at the preclaim failure"
    );
    assert_eq!(
        boundary.submission_launch,
        SubmissionLaunchAtBoundary::ReadyWithAlphaOnly
    );
    let alpha_job_id = evidence
        .alpha_job_id
        .expect("first attempt acknowledged rank zero");
    let rank_zero_quiescence = evidence
        .rank_zero_quiescence
        .expect("rank zero acknowledgement was observed");
    assert!(
        rank_zero_quiescence.is_ok(),
        "gang unwind must prove rank zero terminal and quiescent before retry: {rank_zero_quiescence:?}"
    );
    assert_partial_gang_capacity_failure(
        &evidence
            .initial_result
            .expect_err("rank one launch must fail once"),
        &evidence.run_id,
        &alpha_job_id.to_string(),
    );
    let recovered_run = evidence
        .recovered_run
        .expect("rank zero must be proven quiescent before retry")
        .expect("read retained coordinated permits after retry");
    assert_eq!(
        recovered_run.record.held_permits(),
        2,
        "refused retry must retain both rank permits"
    );
    let retry = evidence
        .retry
        .expect("rank zero must be proven quiescent before retry");
    assert_eq!(evidence.beta_launches, 0);
    assert!(
        matches!(&retry, Err(spacedeck_core::schedule::SubmitError::RunProgressUnknown { run_id, .. }) if run_id == &evidence.run_id),
        "retry must refuse uncertain coordinated progress, got {retry:?}"
    );
}

/// A live acknowledged rank permits the missing rank to launch once; the
/// completed same-token retry then returns the durable result without work.
#[tokio::test]
async fn coordinated_gang_live_peer_retry_completes_and_is_idempotent() {
    let mut owner = FixtureOwner::new("coordinated-gang-live-retry");
    let attempt = start_coordinated_gang_attempt(&owner, "ignore", true).await;
    let evidence = run_live_peer_retry(&mut owner, &attempt).await;
    assert_live_peer_retry(&attempt, evidence);
}

#[tokio::test]
async fn coordinated_gang_retry_refuses_mismatched_peer_metadata() {
    Box::pin(assert_retry_peer_fault(RetryPeerFault::MetadataRunMismatch)).await;
}

#[tokio::test]
async fn coordinated_gang_retry_refuses_unread_peer_poll() {
    Box::pin(assert_retry_peer_fault(RetryPeerFault::UnreadPoll)).await;
}

struct RetryPeerFaultEvidence {
    run_id: spacedeck_core::run::RunId,
    alpha_job_id: Option<JobId>,
    initial_result: CoordinatedSubmitResult,
    rank_zero_live: Option<Result<JobObservation, String>>,
    retry: CoordinatedSubmitResult,
    held_permits: Option<usize>,
    beta_launches: usize,
    fault_observed: usize,
    cleanup: SettledGangFixture,
}

async fn run_retry_peer_fault(fault: RetryPeerFault) -> RetryPeerFaultEvidence {
    let fixture = match fault {
        RetryPeerFault::MetadataRunMismatch => "coordinated-gang-metadata-fault",
        RetryPeerFault::UnreadPoll => "coordinated-gang-poll-fault",
    };
    let mut owner = FixtureOwner::new(fixture);
    let attempt = start_coordinated_gang_attempt(&owner, "ignore", true).await;
    let alpha_job_id = attempt
        .transport
        .acknowledged_jobs
        .lock()
        .expect("acknowledged gang jobs")
        .iter()
        .find(|(host, _)| host == "alpha")
        .map(|(_, id)| id.clone());
    let client = JobClient::new(&attempt.transport);
    let rank_zero_live = match &alpha_job_id {
        Some(id) => Some(await_affirmatively_live(&client, &attempt.alpha, id).await),
        None => None,
    };
    attempt
        .transport
        .retry_peer_fault
        .store(fault.code(), Ordering::Release);
    let retry = spacedeck_core::schedule::submit_prepared_with_run_authority(
        &client,
        &attempt.prepared,
        &attempt.options,
        &attempt.authority,
        &attempt.inventory,
        attempt.observer.as_ref(),
    )
    .await;
    attempt
        .transport
        .retry_peer_fault
        .store(0, Ordering::Release);
    let fault_observed = attempt
        .transport
        .retry_peer_fault_observed
        .load(Ordering::Acquire);
    let held_permits = client
        .read_run_with_authority(
            Some(&attempt.authority),
            &attempt.inventory,
            "coordinated-gang-progress",
            &attempt.run_id,
        )
        .await
        .ok()
        .map(|run| run.record.held_permits());
    let beta_launches = attempt
        .transport
        .beta_launch_attempts
        .load(Ordering::Acquire);
    let initial_result = attempt.result;
    let cleanup = settle_gang_fixture(
        &mut owner,
        &attempt.transport,
        &attempt.alpha,
        &attempt.beta,
    )
    .await;
    RetryPeerFaultEvidence {
        run_id: attempt.run_id,
        alpha_job_id,
        initial_result,
        rank_zero_live,
        retry,
        held_permits,
        beta_launches,
        fault_observed,
        cleanup,
    }
}

async fn assert_retry_peer_fault(fault: RetryPeerFault) {
    let evidence = Box::pin(run_retry_peer_fault(fault)).await;
    assert!(
        evidence.cleanup.sentinels_preserved,
        "private sentinels changed"
    );
    let boundary = evidence
        .cleanup
        .boundary
        .expect("beta preclaim failure boundary was not observed");
    assert!(boundary.alpha_permit_submitted && boundary.beta_permit_reserved);
    let alpha_job_id = evidence.alpha_job_id.expect("alpha job acknowledgement");
    assert_partial_gang_capacity_failure(
        &evidence
            .initial_result
            .expect_err("beta preclaim must fail once"),
        &evidence.run_id,
        &alpha_job_id.to_string(),
    );
    let rank_zero_live = evidence
        .rank_zero_live
        .expect("alpha acknowledgement observed")
        .expect("alpha must be live before retry");
    assert!(observation_affirmatively_live(&rank_zero_live));
    assert_eq!(
        evidence.fault_observed, 1,
        "retry fault was not exercised once"
    );
    assert_eq!(evidence.held_permits, Some(2));
    assert_eq!(evidence.beta_launches, 0, "refused retry launched beta");
    assert!(matches!(
        evidence.retry,
        Err(spacedeck_core::schedule::SubmitError::RunProgressUnknown { run_id, .. })
            if run_id == evidence.run_id
    ));
}

type CoordinatedSubmitResult =
    Result<spacedeck_core::schedule::SubmittedCoordinated, spacedeck_core::schedule::SubmitError>;
type CoordinatedRunReadResult =
    Result<spacedeck_core::jobs::run::CoordinatedRun, spacedeck_core::jobs::JobClientError>;

struct LivePeerRetryEvidence {
    alpha_job_id: Option<JobId>,
    rank_zero_live: Option<Result<JobObservation, String>>,
    first_retry: Option<CoordinatedSubmitResult>,
    durable_after_first_retry: Option<CoordinatedRunReadResult>,
    completed_retry: Option<CoordinatedSubmitResult>,
    beta_launches_after_first_retry: usize,
    beta_launches_after_completed_retry: usize,
    observer_after_retries: Vec<JobOutcome>,
    cleanup: SettledGangFixture,
}

async fn run_live_peer_retry(
    owner: &mut FixtureOwner,
    attempt: &CoordinatedGangAttempt,
) -> LivePeerRetryEvidence {
    let alpha_job_id = attempt
        .transport
        .acknowledged_jobs
        .lock()
        .expect("acknowledged gang jobs")
        .iter()
        .find(|(host, _)| host == "alpha")
        .map(|(_, id)| id.clone());
    let client = JobClient::new(&attempt.transport);
    let rank_zero_live = match &alpha_job_id {
        Some(id) => Some(await_affirmatively_live(&client, &attempt.alpha, id).await),
        None => None,
    };
    let first_retry = if rank_zero_live.as_ref().is_some_and(Result::is_ok) {
        Some(
            spacedeck_core::schedule::submit_prepared_with_run_authority(
                &client,
                &attempt.prepared,
                &attempt.options,
                &attempt.authority,
                &attempt.inventory,
                attempt.observer.as_ref(),
            )
            .await,
        )
    } else {
        None
    };
    let durable_after_first_retry = if first_retry.as_ref().is_some_and(Result::is_ok) {
        Some(
            client
                .read_run_with_authority(
                    Some(&attempt.authority),
                    &attempt.inventory,
                    "coordinated-gang-progress",
                    &attempt.run_id,
                )
                .await,
        )
    } else {
        None
    };
    let beta_launches_after_first_retry = attempt
        .transport
        .beta_launch_attempts
        .load(Ordering::Acquire);
    let completed_retry = if first_retry.as_ref().is_some_and(Result::is_ok) {
        Some(
            spacedeck_core::schedule::submit_prepared_with_run_authority(
                &client,
                &attempt.prepared,
                &attempt.options,
                &attempt.authority,
                &attempt.inventory,
                attempt.observer.as_ref(),
            )
            .await,
        )
    } else {
        None
    };
    let beta_launches_after_completed_retry = attempt
        .transport
        .beta_launch_attempts
        .load(Ordering::Acquire);
    let observer_after_retries = attempt.observer.0.lock().expect("gang observer").clone();
    let cleanup =
        settle_gang_fixture(owner, &attempt.transport, &attempt.alpha, &attempt.beta).await;
    LivePeerRetryEvidence {
        alpha_job_id,
        rank_zero_live,
        first_retry,
        durable_after_first_retry,
        completed_retry,
        beta_launches_after_first_retry,
        beta_launches_after_completed_retry,
        observer_after_retries,
        cleanup,
    }
}

fn assert_live_peer_retry(attempt: &CoordinatedGangAttempt, evidence: LivePeerRetryEvidence) {
    assert!(
        evidence.cleanup.sentinels_preserved,
        "private sentinels changed"
    );
    let boundary = evidence
        .cleanup
        .boundary
        .expect("beta preclaim failure boundary was not observed");
    assert!(
        boundary.read_error.is_none()
            && boundary.alpha_permit_submitted
            && boundary.beta_permit_reserved
            && boundary.submission_launch == SubmissionLaunchAtBoundary::ReadyWithAlphaOnly,
        "rank zero acknowledgement was not durable before beta claim: {boundary:?}"
    );
    let alpha_job_id = evidence
        .alpha_job_id
        .expect("first attempt acknowledged rank zero");
    let initial_error = attempt
        .result
        .as_ref()
        .expect_err("rank one launch must fail once");
    assert_partial_gang_capacity_failure_ref(
        initial_error,
        &attempt.run_id,
        &alpha_job_id.to_string(),
    );
    let rank_zero_live = evidence
        .rank_zero_live
        .expect("rank zero acknowledgement was observed");
    let rank_zero_live = rank_zero_live.expect("rank zero must be affirmatively live before retry");
    assert!(observation_affirmatively_live(&rank_zero_live));

    let first_retry = evidence
        .first_retry
        .expect("rank zero must be affirmatively live before retry")
        .expect("live peer retry must submit the missing rank");
    assert_eq!(first_retry.run_id, attempt.run_id);
    let spacedeck_core::schedule::SubmittedSubmission::Gang(report) = first_retry.outcome else {
        panic!("live peer retry must return the gang submission");
    };
    assert_eq!(
        report
            .launched
            .iter()
            .map(|(rank, host, _)| (*rank, host.as_str()))
            .collect::<Vec<_>>(),
        vec![(0, "alpha"), (1, "beta")]
    );
    let durable = evidence
        .durable_after_first_retry
        .expect("successful retry must have durable run progress")
        .expect("read run progress after successful retry");
    assert_eq!(durable.record.held_permits(), 2);
    for (index, (member, host)) in [("gang-rank:0", "alpha"), ("gang-rank:1", "beta")]
        .into_iter()
        .enumerate()
    {
        let permit = durable
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == member)
            .unwrap_or_else(|| panic!("missing retained permit for {member}"));
        assert_eq!(permit.host, host);
        assert_eq!(permit.job_id, report.launched[index].2.as_str());
        assert_eq!(permit.state, spacedeck_core::run::RunPermitState::Submitted);
    }
    assert_eq!(evidence.beta_launches_after_first_retry, 1);
    assert_eq!(evidence.beta_launches_after_completed_retry, 1);
    assert!(matches!(
        evidence
            .completed_retry
            .expect("completed retry should run")
            .expect("completed retry succeeds")
            .outcome,
        spacedeck_core::schedule::SubmittedSubmission::AlreadyDone { .. }
    ));
    assert_eq!(evidence.observer_after_retries.len(), 2);
    assert_eq!(evidence.observer_after_retries[0].host, "alpha");
    assert_eq!(evidence.observer_after_retries[0].id, alpha_job_id);
    assert_eq!(report.launched[0].2, alpha_job_id);
    assert_eq!(evidence.observer_after_retries[1].host, "beta");
    assert_eq!(evidence.observer_after_retries[1].id, report.launched[1].2);
}

fn assert_partial_gang_error(
    error: spacedeck_core::schedule::SubmitError,
    run_id: &spacedeck_core::run::RunId,
    alpha_job_id: &str,
) {
    let spacedeck_core::schedule::SubmitError::Client(
        spacedeck_core::jobs::JobClientError::PartialGangLaunch {
            submission_id,
            acknowledged,
            source,
        },
    ) = error
    else {
        panic!("expected typed coordinated partial gang failure")
    };
    assert_eq!(submission_id, run_id.to_string());
    assert_eq!(acknowledged.len(), 1);
    assert_eq!(acknowledged[0].rank, 0);
    assert_eq!(acknowledged[0].host, "alpha");
    assert_eq!(acknowledged[0].job_id.to_string(), alpha_job_id);
    assert!(
        matches!(
            &*source,
            spacedeck_core::jobs::JobClientError::LaunchIndeterminate {
                host,
                id,
                reason,
            } if host == "beta"
                && !id.is_empty()
                && reason == "launch on beta failed with exit 23: simulated coordinated rank 1 launch failure"
        ),
        "unexpected typed source: {source:?}"
    );
}

fn assert_partial_gang_capacity_failure(
    error: &spacedeck_core::schedule::SubmitError,
    run_id: &spacedeck_core::run::RunId,
    alpha_job_id: &str,
) {
    assert_partial_gang_capacity_failure_ref(error, run_id, alpha_job_id);
}

fn assert_partial_gang_capacity_failure_ref(
    error: &spacedeck_core::schedule::SubmitError,
    run_id: &spacedeck_core::run::RunId,
    alpha_job_id: &str,
) {
    let spacedeck_core::schedule::SubmitError::Client(
        spacedeck_core::jobs::JobClientError::PartialGangLaunch {
            submission_id,
            acknowledged,
            source,
        },
    ) = error
    else {
        panic!("expected typed partial gang capacity failure")
    };
    assert_eq!(submission_id, &run_id.to_string());
    assert_eq!(acknowledged.len(), 1);
    assert_eq!(acknowledged[0].rank, 0);
    assert_eq!(acknowledged[0].host, "alpha");
    assert_eq!(acknowledged[0].job_id.to_string(), alpha_job_id);
    assert_eq!(
        acknowledged[0].origin,
        spacedeck_core::jobs::SubmitOrigin::Created
    );
    assert!(
        matches!(
            &**source,
            spacedeck_core::jobs::JobClientError::NoCapacity { host, wanted }
                if host == "beta" && *wanted == 1
        ),
        "expected definite preclaim beta capacity refusal, got {source:?}"
    );
}

struct SettledGangFixture {
    boundary: Option<GangProgressAtBetaBoundary>,
    acknowledged_jobs: Vec<(String, JobId)>,
    sentinels_preserved: bool,
}

async fn settle_gang_fixture(
    owner: &mut FixtureOwner,
    transport: &FailCoordinatedBetaGangLaunch,
    alpha: &Host,
    beta: &Host,
) -> SettledGangFixture {
    let boundary = transport
        .boundary
        .lock()
        .expect("gang progress boundary")
        .clone();
    let acknowledged_jobs = transport
        .acknowledged_jobs
        .lock()
        .expect("acknowledged gang jobs")
        .clone();
    let mut seen = std::collections::BTreeSet::new();
    let acknowledged_jobs: Vec<_> = acknowledged_jobs
        .into_iter()
        .filter(|job| seen.insert(job.clone()))
        .collect();
    let mut settled = !acknowledged_jobs.is_empty();
    for (name, id) in &acknowledged_jobs {
        let host = if name == "alpha" { alpha } else { beta };
        let client = JobClient::new(transport);
        let _ = client.cancel(host, id, 1).await;
        settled &= await_quiescent(&client, host, std::slice::from_ref(id))
            .await
            .is_ok();
    }
    let sentinels_preserved = sentinels_unchanged(owner);
    let fixture_root = owner.root.clone();
    if settled {
        owner.cleanup_after_proof();
    }
    if settled {
        assert!(!fixture_root.exists(), "proven gang fixture root remained");
    } else {
        assert!(
            fixture_root.exists(),
            "uncertain gang fixture root was removed"
        );
    }
    SettledGangFixture {
        boundary,
        acknowledged_jobs,
        sentinels_preserved,
    }
}

struct CoordinatedGangAttempt {
    alpha: Host,
    beta: Host,
    transport: FailCoordinatedBetaGangLaunch,
    observer: Arc<Observer>,
    run_id: spacedeck_core::run::RunId,
    prepared: spacedeck_core::schedule::PreparedSubmission,
    options: spacedeck_core::schedule::SubmitOptions,
    authority: spacedeck_core::token::TokenAuthority,
    inventory: Vec<Host>,
    result: Result<
        spacedeck_core::schedule::SubmittedCoordinated,
        spacedeck_core::schedule::SubmitError,
    >,
}

async fn start_coordinated_gang_attempt(
    owner: &FixtureOwner,
    on_worker_exit: &str,
    fail_beta_before_claim: bool,
) -> CoordinatedGangAttempt {
    use spacedeck_core::schedule::{
        SubmitOptions, prepare_submission, submit_prepared_with_run_authority,
    };

    let authority_host = owner.host.clone();
    let mut alpha = owner.worker_host("alpha", 4);
    let mut beta = owner.worker_host("beta", 4);
    alpha.peer_addr = Some("127.0.0.1".to_owned());
    beta.peer_addr = Some("127.0.0.1".to_owned());
    let inventory = vec![authority_host.clone(), alpha.clone(), beta.clone()];
    let hosts = vec![alpha.clone(), beta.clone()];
    let manifest = format!(
        r#"
[manifest]
name = "coordinated-gang-progress"
kind = "gang"
on = "alpha,beta"
workers = 2
on_worker_exit = "{on_worker_exit}"

[job]
command = ["sh", "-c", "sleep 30"]

[rank.0]
on = "alpha"

[rank.1]
on = "beta"
"#
    );
    let resolve = |expression: &str| match expression {
        "alpha,beta" => Ok(hosts.clone()),
        "alpha" => Ok(vec![alpha.clone()]),
        "beta" => Ok(vec![beta.clone()]),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let prepared = prepare_submission(
        &manifest,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &resolve,
    )
    .expect("prepare coordinated gang");

    let inner = owner.transport();
    let setup_client = JobClient::new(&inner);
    let authority = local_authority(&setup_client, &authority_host, "gang-progress-order").await;
    let run_id = spacedeck_core::run::RunId::parse("a".repeat(64)).expect("canonical run id");
    let observer = Arc::new(Observer::default());
    let transport = FailCoordinatedBetaGangLaunch {
        inner,
        authority: authority.clone(),
        inventory: inventory.clone(),
        run_id: run_id.clone(),
        observer: observer.clone(),
        beta_launch_attempts: std::sync::atomic::AtomicUsize::new(0),
        fail_beta_once: AtomicBool::new(!fail_beta_before_claim),
        fail_beta_claim_once: AtomicBool::new(fail_beta_before_claim),
        retry_peer_fault: std::sync::atomic::AtomicUsize::new(0),
        retry_peer_fault_observed: std::sync::atomic::AtomicUsize::new(0),
        acknowledged_jobs: Mutex::new(Vec::new()),
        boundary: Mutex::new(None),
    };
    let client = JobClient::new(&transport);
    let options = SubmitOptions {
        run_id: Some(run_id.clone()),
        ..SubmitOptions::default()
    };
    let result = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &options,
        &authority,
        &inventory,
        observer.as_ref(),
    )
    .await;
    CoordinatedGangAttempt {
        alpha,
        beta,
        transport,
        observer,
        run_id,
        prepared,
        options,
        authority,
        inventory,
        result,
    }
}
