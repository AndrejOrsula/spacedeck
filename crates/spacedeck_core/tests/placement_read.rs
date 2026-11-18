//! Synthetic placement samples; no live hosts or operator state.

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose;
use jiff::Timestamp;
use spacedeck_core::contract::Stream;
use spacedeck_core::jobs::JobClient;
use spacedeck_core::manifest::{Manifest, Prefer};
use spacedeck_core::recovery::RecoveryState;
use spacedeck_core::ring::Ring;
use spacedeck_core::schedule::{AdmissionResult, Candidate, DrainObserver, DrainOptions};
use spacedeck_core::telemetry::Sampler;
use spacedeck_core::transport::{BoxFuture, Chunk, ExecOutcome, Transport, TransportError};
use spacedeck_core::{Host, launch, schedule};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::{env, fs, slice};
use tokio::sync::{Notify, Semaphore, mpsc};
use tokio::time;
use ulid::Ulid;

const HELP: &str =
    "gpu_recovery_action\nremapped_rows.pending\nremapped_rows.failure\nretired_pages.pending\n";
const FIELDS: &str =
    "gpu_recovery_action,remapped_rows.pending,remapped_rows.failure,retired_pages.pending\n";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    Exec,
    MissingOccupancy,
    Occupancy,
    Foreign,
    BusyForeign,
    BusyRunner,
    RunnerProbe,
    Sample,
    Disk,
    Unhealthy,
}

#[derive(Default)]
struct Fleet {
    calls: Mutex<BTreeMap<String, usize>>,
    scripts: Mutex<Vec<String>>,
    fault: Mutex<Option<(String, Fault)>>,
}

fn outcome(text: impl Into<String>) -> ExecOutcome {
    ExecOutcome {
        exit: Some(0),
        stdout: text.into(),
        ..ExecOutcome::default()
    }
}

fn frame(marker: &str, name: &str, text: &str, exit: i32) -> String {
    format!(
        "{marker} {name} {exit} 0 {}\n",
        general_purpose::STANDARD.encode(text)
    )
}

fn queue_index(host: &Host) -> usize {
    host.name
        .strip_prefix("queue")
        .unwrap()
        .parse::<usize>()
        .unwrap()
        - 1
}

/// Synthetic free-space samples retain the policy boundary cases.
fn disk_kib(host: &Host) -> u64 {
    let index = queue_index(host);
    [250, 330, 320, 330, 176, 300, 390, 410, 320, 420][index] * 1024_u64.pow(2)
}

/// The disk section's answer for each `sd_disk_path` call in the script.
/// `/scratch` is a synthetic, nearly full filesystem on one sample host.
fn disk(host: &Host, script: &str) -> String {
    let mut out = String::new();
    for path in script
        .lines()
        .filter_map(|line| line.strip_prefix("sd_disk_path '")?.strip_suffix('\''))
    {
        let available = if path == "/scratch" && host.name == "queue10" {
            64 * 1024_u64.pow(2)
        } else {
            disk_kib(host)
        };
        writeln!(
            out,
            "disk_path={},536870912,{available}",
            general_purpose::STANDARD.encode(path)
        )
        .unwrap();
    }
    out
}

fn telemetry(host: &Host) -> String {
    // Deterministic synthetic disk, session and generic GPU samples.
    let index = queue_index(host);
    let disk_kib = disk_kib(host);
    let session = match index {
        0 | 7 => "session=sample-user,pts/1,old\n".to_owned(),
        4 => "session=sample-user,pts/1,old\nsession=sample-guest,pts/2,old\n".to_owned(),
        _ => String::new(),
    };
    let temp = [35, 36, 37, 38, 39, 40, 41, 42, 43, 44][index];
    let load = [
        "0.00", "0.09", "0.18", "0.27", "0.36", "0.45", "0.54", "0.00", "0.63", "0.72",
    ][index];
    let uptime = 7 * 86400;
    format!(
        "uptime={uptime}\nload={load} 0 0\nmem_total=8388608\nmem_avail=6291456\ndisk_total=536870912\ndisk_avail={disk_kib}\nprobe_user=runner\n{session}gpu=0, NVIDIA Example GPU, [N/A], [N/A], 0, {temp}, GPU-{}\ngpu_procs=0\n",
        host.name
    )
}

/// The framed placement answer: occupancy, foreign, disk, sample and the
/// recovery sections, shaped by the host's recorded fault.
fn placement_answer(
    host: &Host,
    script: &str,
    rest: &str,
    fault: Option<Fault>,
) -> Result<ExecOutcome, TransportError> {
    if fault == Some(Fault::Exec) {
        return Err(TransportError::ExecFailed {
            host: host.name.clone(),
            message: "synthetic host offline".to_owned(),
        });
    }
    let token: String = rest
        .chars()
        .take_while(char::is_ascii_alphanumeric)
        .collect();
    let marker = format!("SD_PLACEMENT_{token}");
    let mut text = String::new();
    if fault != Some(Fault::MissingOccupancy) {
        text += &frame(
            &marker,
            "occupancy",
            if fault == Some(Fault::BusyForeign) {
                "slot=0\n"
            } else {
                ""
            },
            i32::from(fault == Some(Fault::Occupancy)),
        );
    }
    if host.strict_gpu {
        text += &frame(
            &marker,
            "foreign",
            "",
            i32::from(matches!(fault, Some(Fault::Foreign | Fault::BusyForeign))),
        );
    }
    if host.strict_runner {
        text += &frame(
            &marker,
            "runner",
            if fault == Some(Fault::BusyRunner) {
                "12345\n"
            } else {
                ""
            },
            if fault == Some(Fault::RunnerProbe) {
                127
            } else {
                0
            },
        );
    }
    if script.contains("sd_disk()") {
        text += &frame(
            &marker,
            "disk",
            &disk(host, script),
            i32::from(fault == Some(Fault::Disk)),
        );
    }
    if script.contains("sd_sample()") && fault != Some(Fault::Sample) {
        text += &frame(&marker, "sample", &telemetry(host), 0);
    }
    writeln!(text, "{marker} sample_done").unwrap();
    for (name, value) in [("readiness", "ready\n"), ("help", HELP), ("fields", FIELDS)] {
        text += &frame(&marker, name, value, 0);
    }
    let action = if fault == Some(Fault::Unhealthy) {
        "Reset"
    } else {
        "None"
    };
    text += &frame(
        &marker,
        "query",
        &format!("0, GPU-{}, {action}, No, No, No\n", host.name),
        0,
    );
    writeln!(text, "{marker} done").unwrap();
    Ok(outcome(text))
}

impl Transport for Fleet {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            *self
                .calls
                .lock()
                .unwrap()
                .entry(host.name.clone())
                .or_default() += 1;
            let encoded = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .unwrap();
            let script =
                String::from_utf8(general_purpose::STANDARD.decode(encoded).unwrap()).unwrap();
            self.scripts.lock().unwrap().push(script.clone());
            let fault = self
                .fault
                .lock()
                .unwrap()
                .clone()
                .filter(|(name, _)| name == &host.name)
                .map(|(_, fault)| fault);
            if let Some(rest) = script.split("SD_PLACEMENT_").nth(1) {
                return placement_answer(host, &script, rest, fault);
            }
            if script.contains("echo \"uname=$(uname") {
                return Ok(outcome(format!(
                    "uname=Linux aarch64\nhost={}\nsh=yes\nbase64=-d\nproc=yes\nmachine_id={}\nboot_id=fixture-boot\npath=/usr/bin:/bin\nhome=/unused-private-fixture\ngpu=nvidia\ngpu_count=1\n",
                    host.name, host.name
                )));
            }
            if script.contains("gpu_deadline=") {
                return Ok(outcome(telemetry(host)));
            }
            if script.contains("--help-query-gpu") {
                return Ok(outcome(HELP));
            }
            if script.contains("--query-gpu=index,uuid,") {
                return Ok(outcome(format!("0, GPU-{}, None, No, No, No\n", host.name)));
            }
            if script.contains("command -v nvidia-smi") && !script.contains("SD_STATE=") {
                return Ok(outcome("ready\n"));
            }
            Ok(outcome(""))
        })
    }
}

fn hosts() -> Vec<Host> {
    (1..=10)
        .map(|n| Host {
            name: format!("queue{n}"),
            addr: format!("unused-queue{n}"),
            local: false,
            peer_addr: None,
            tags: vec!["lan".to_owned()],
            gpus: 1,
            slots: 1,
            slots_explicit: false,
            strict_gpu: n % 2 == 0,
            strict_runner: n % 2 == 1,
            path: None,
            state_root: Some("/unused-private-fixture/state".to_owned()),
            mac: None,
            reserve: None,
            window: None,
            identity: None,
        })
        .collect()
}

async fn warm(client: &JobClient<'_>, hosts: &[Host], fleet: &Fleet) {
    for host in hosts {
        client.context(host).await.unwrap();
    }
    fleet.calls.lock().unwrap().clear();
    fleet.scripts.lock().unwrap().clear();
}

fn manifest(idle: u32) -> Manifest {
    manifest_with(idle, "")
}

/// The overnight window an unattended policy run waits for.
const WINDOW: &str = "window={tz='Europe/Paris',open='22:00',close='06:00'}\n";

/// [`manifest`] with `extra` lines appended to its `[manifest]` table.
fn manifest_with(idle: u32, extra: &str) -> Manifest {
    Manifest::from_toml(&format!("[manifest]\nname='synthetic'\non='@queues'\nmin_disk_avail='200G'\nunattended={{idle_hours={idle}}}\nprefer='most-disk'\n{extra}[job]\ncommand=['true']\nslots_per_job=1\n")).unwrap()
}

#[tokio::test]
async fn synthetic_hosts_use_one_exec_per_round_and_keep_policy_placement() {
    let fleet = Fleet::default();
    let client = JobClient::new(&fleet);
    let hosts = hosts();
    warm(&client, &hosts, &fleet).await;
    let sampler = Sampler::new(Duration::ZERO);

    // Old fresh path: occupancy 1 + recovery 3 + sample 1 + recovery 3 = 8
    // execs per GPU host; strict hosts add a foreign-GPU exec, totalling 9.
    for host in &hosts {
        client.occupancy(host).await.unwrap();
        if host.strict_gpu {
            client.foreign_gpu_groups(host).await.unwrap();
        }
    }
    sampler.sample(&fleet, &hosts, 8).await;
    for host in &hosts {
        assert_eq!(
            fleet.calls.lock().unwrap()[&host.name],
            if host.strict_gpu { 9 } else { 8 }
        );
    }
    fleet.calls.lock().unwrap().clear();

    for round in 1..=2 {
        let room = schedule::read_placement(
            &client,
            &hosts,
            Some(&sampler),
            &manifest(8).placement_disk_paths(),
        )
        .await;
        assert_eq!(room.len(), 10);
        for host in &hosts {
            assert_eq!(fleet.calls.lock().unwrap()[&host.name], round);
        }
        let policy_manifest = manifest(8);
        let AdmissionResult { admitted, excluded } =
            schedule::admit(&room, &policy_manifest.manifest.policy(), |_| None);
        assert_eq!(excluded.len(), 1);
        assert_eq!(excluded[0].host, "queue5");
        let jobs = policy_manifest.expand(100).unwrap();
        assert_eq!(
            schedule::choose(&jobs[0], &admitted, &mut 0, Some(Prefer::MostDisk))
                .unwrap()
                .name,
            "queue10"
        );
        let AdmissionResult { excluded, .. } =
            schedule::admit(&room, &manifest(0).manifest.policy(), |_| None);
        let excluded: Vec<_> = excluded.iter().map(|e| e.host.as_str()).collect();
        assert_eq!(excluded, ["queue1", "queue5", "queue8"]);
    }
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Exec));
    let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    assert_eq!(room.len(), 9);
    assert!(room.iter().all(|c| c.host.name != "queue2"));
    let jobs = manifest(8).expand(100).unwrap();
    assert!(schedule::choose(&jobs[0], &room, &mut 0, Some(Prefer::MostDisk)).is_some());
}

/// Outside its window a policy drain over the ten synthetic hosts holds once
/// and contacts none of them: the gate comes before any capacity, sample or
/// placement read, so however long the window stays shut, no host sees an
/// exec and nothing is placed outside the window.
#[tokio::test]
async fn synthetic_hosts_hold_outside_the_window_without_contacting_any_host() {
    struct Held(Mutex<Vec<String>>);
    impl DrainObserver for Held {
        fn held(&self, reason: &str) {
            self.0.lock().unwrap().push(reason.to_owned());
        }
    }
    fn outside() -> Timestamp {
        "2024-01-07T12:00Z".parse().unwrap()
    }
    let fleet = Fleet::default();
    let client = JobClient::new(&fleet);
    let hosts = hosts();
    warm(&client, &hosts, &fleet).await;
    let manifest = manifest_with(8, WINDOW);
    let planned = manifest.expand(100).unwrap();
    let events = Held(Mutex::new(Vec::new()));
    let options = DrainOptions {
        wall_clock: Some(outside),
        poll_interval: Duration::from_millis(5),
        log_cap_bytes: 0,
        // The sampler a policy drain carries, so an open window would read.
        sampler: Some(Arc::new(Sampler::new(Duration::ZERO))),
        ..DrainOptions::default()
    };
    // Advance over three idle polls; a closed window never lets the drain
    // finish, so the timeout elapsing is the expected outcome.
    time::pause();
    assert!(
        time::timeout(
            Duration::from_secs(46),
            schedule::drain(&client, &hosts, &manifest, &planned, &options, &events)
        )
        .await
        .is_err(),
        "the drain returned while its window was closed"
    );
    time::resume();
    let reasons = events.0.lock().unwrap().clone();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(reasons[0].contains("Europe/Paris"), "{reasons:?}");
    assert!(reasons[0].contains("opens 22:00"), "{reasons:?}");
    assert!(
        fleet.calls.lock().unwrap().is_empty(),
        "a closed window contacted {:?}",
        fleet.calls.lock().unwrap()
    );
    assert!(fleet.scripts.lock().unwrap().is_empty());
}

/// A running Actions job leaves no slot, and a host whose probe cannot answer
/// is no candidate at all; a host that did not opt in never reads either.
#[tokio::test]
async fn strict_runner_hosts_yield_to_actions_jobs() {
    let fleet = Fleet::default();
    let client = JobClient::new(&fleet);
    let hosts = hosts();
    warm(&client, &hosts, &fleet).await;
    let free = |room: &[Candidate<'_>], name: &str| {
        room.iter().find(|c| c.host.name == name).map(|c| c.free)
    };

    *fleet.fault.lock().unwrap() = Some(("queue1".to_owned(), Fault::BusyRunner));
    let room = schedule::read_capacity(&client, &hosts).await;
    assert_eq!(free(&room, "queue1"), Some(0));
    assert_eq!(free(&room, "queue3"), Some(1));

    *fleet.fault.lock().unwrap() = Some(("queue1".to_owned(), Fault::RunnerProbe));
    let room = schedule::read_capacity(&client, &hosts).await;
    assert_eq!(free(&room, "queue1"), None);
    assert_eq!(room.len(), 9);

    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::BusyRunner));
    let room = schedule::read_capacity(&client, &hosts).await;
    assert_eq!(free(&room, "queue2"), Some(1));

    // Only a host that opted in pays for the probe.
    for (host, probed) in [(&hosts[0], true), (&hosts[1], false)] {
        fleet.scripts.lock().unwrap().clear();
        schedule::read_capacity(&client, slice::from_ref(host)).await;
        let scripts = fleet.scripts.lock().unwrap();
        assert!(!scripts.is_empty());
        assert_eq!(
            scripts.iter().any(|script| script.contains("sd_runner()")),
            probed,
            "{}",
            host.name
        );
    }
}

/// The probe through a real shell: `pgrep`'s no-match status is an answer,
/// while its errors and its absence are not.
#[test]
fn busy_runner_script_separates_no_match_from_no_answer() {
    let scratch = env::temp_dir().join(format!("sd-pgrep-{}", Ulid::generate()));
    fs::create_dir(&scratch).unwrap();
    let run = |path: &Path| {
        Command::new("/bin/sh")
            .arg("-c")
            .arg(launch::BUSY_RUNNER_SCRIPT)
            .env("PATH", path)
            .output()
            .unwrap()
    };
    for (status, stdout, ok) in [(0, "12345\n", true), (1, "", true), (2, "", false)] {
        let bin = scratch.join(format!("status-{status}"));
        fs::create_dir(&bin).unwrap();
        let script = format!(
            "#!/bin/sh\nprintf '{}'\nexit {status}\n",
            stdout.replace('\n', "\\n")
        );
        let pgrep = bin.join("pgrep");
        fs::write(&pgrep, script).unwrap();
        fs::set_permissions(&pgrep, PermissionsExt::from_mode(0o755)).unwrap();
        let output = run(&bin);
        assert_eq!(output.status.success(), ok, "pgrep status {status}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), stdout);
    }
    assert!(!run(&scratch).status.success(), "pgrep is missing");
    fs::remove_dir_all(&scratch).unwrap();
}

#[tokio::test]
async fn section_failures_and_unhealthy_recovery_preserve_admission_rules() {
    let fleet = Fleet::default();
    let client = JobClient::new(&fleet);
    let hosts = hosts();
    warm(&client, &hosts, &fleet).await;
    let sampler = Sampler::new(Duration::ZERO);
    for fault in [Fault::MissingOccupancy, Fault::Occupancy, Fault::Foreign] {
        *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), fault));
        let room = schedule::read_capacity(&client, &hosts).await;
        assert_eq!(room.len(), 9);
        assert!(room.iter().all(|c| c.host.name != "queue2"));
    }
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Sample));
    let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    assert_eq!(room.len(), 10);
    let AdmissionResult { excluded, .. } =
        schedule::admit(&room, &manifest(8).manifest.policy(), |_| None);
    assert!(
        excluded
            .iter()
            .any(|e| e.host == "queue2" && e.reason == "no telemetry sample")
    );

    // A disk section that does not complete leaves that host's job path
    // unmeasured, and a disk floor refuses it rather than falling back to
    // the HOME figure.
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Disk));
    let room = schedule::read_placement(
        &client,
        &hosts,
        Some(&sampler),
        &manifest(8).placement_disk_paths(),
    )
    .await;
    assert_eq!(room.len(), 10);
    let AdmissionResult { excluded, .. } =
        schedule::admit(&room, &manifest(8).manifest.policy(), |_| None);
    let hosts_out: Vec<_> = excluded.iter().map(|e| e.host.as_str()).collect();
    assert_eq!(hosts_out, ["queue2", "queue5"]);
    assert_eq!(
        excluded[0].reason,
        "free disk unknown: placement disk section did not complete"
    );
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Unhealthy));
    let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    let candidate = room.iter().find(|c| c.host.name == "queue2").unwrap();
    assert_eq!(candidate.free, 0);
    let policy = candidate
        .sample
        .as_ref()
        .unwrap()
        .capacity_policy
        .as_ref()
        .unwrap();
    assert_eq!(policy.effective, candidate.free);
    assert_eq!(policy.recovery.state, RecoveryState::Unhealthy);

    // Strict evidence still runs when occupied, but its failure cannot free
    // a held lease or remove an already full host's observation.
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::BusyForeign));
    let room = schedule::read_capacity(&client, &hosts).await;
    assert_eq!(room.len(), 10);
    assert_eq!(
        room.iter().find(|c| c.host.name == "queue2").unwrap().free,
        0
    );

    let mut measured = hosts[1].clone();
    measured.gpus = 0;
    measured.slots = 2;
    measured.slots_explicit = true;
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Unhealthy));
    let hosts = [measured];
    let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    assert_eq!(room[0].free, 2);
    let policy = room[0]
        .sample
        .as_ref()
        .unwrap()
        .capacity_policy
        .as_ref()
        .unwrap();
    assert_eq!(policy.recovery.state, RecoveryState::Unhealthy);
    assert!(policy.warning.is_some());
}

#[tokio::test]
async fn folded_samples_share_the_ordinary_cache_and_record_only_fresh_probes() {
    let fleet = Fleet::default();
    let client = JobClient::new(&fleet);
    let hosts = hosts();
    warm(&client, &hosts, &fleet).await;
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-placement-ring-{}", Ulid::generate()));
    let ring = Ring::at(&root, 10);
    let sampler = Sampler::new(Duration::from_secs(60)).with_ring(Some(ring.clone()));
    let (first, second) = tokio::join!(
        schedule::read_placement(&client, &hosts, Some(&sampler), &[]),
        schedule::read_placement(&client, &hosts, Some(&sampler), &[])
    );
    assert_eq!((first.len(), second.len()), (10, 10));
    assert_eq!(
        fleet
            .scripts
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.contains("sd_sample()"))
            .count(),
        10
    );
    for host in &hosts {
        assert_eq!(ring.read(&host.name).len(), 1);
    }
    assert!(ring.read_summary().is_some());
    // An ordinary caller reuses the folded cache, refreshing only recovery.
    let before = fleet.calls.lock().unwrap().clone();
    sampler.sample(&fleet, &hosts, 8).await;
    for host in &hosts {
        assert_eq!(
            fleet.calls.lock().unwrap()[&host.name] - before[&host.name],
            3
        );
    }
    *fleet.fault.lock().unwrap() = Some(("queue2".to_owned(), Fault::Unhealthy));
    let cached = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    let changed = cached.iter().find(|c| c.host.name == "queue2").unwrap();
    assert_eq!(changed.free, 0);
    assert_eq!(
        changed
            .sample
            .as_ref()
            .unwrap()
            .capacity_policy
            .as_ref()
            .unwrap()
            .recovery
            .state,
        RecoveryState::Unhealthy
    );
    for host in &hosts {
        assert_eq!(
            ring.read(&host.name).len(),
            1,
            "a cached read was recorded twice"
        );
    }
    sampler.invalidate();
    schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
    for host in &hosts {
        assert_eq!(ring.read(&host.name).len(), 2);
    }
    fs::remove_dir_all(&root).unwrap();
    assert!(!root.exists());
}

struct StreamingFleet {
    fleet: Fleet,
    sampled: Notify,
    recovery: Semaphore,
}

impl Transport for StreamingFleet {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.fleet.exec(host, command, stdin)
    }

    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let out = self.fleet.exec(host, command, stdin).await?;
            let end = out.stdout.find(" sample_done\n").unwrap() + " sample_done\n".len();
            chunks
                .send(Chunk {
                    stream: Stream::Stdout,
                    text: out.stdout[..end].to_owned(),
                })
                .await
                .unwrap();
            self.sampled.notify_one();
            let _permit = self.recovery.acquire().await.unwrap();
            chunks
                .send(Chunk {
                    stream: Stream::Stdout,
                    text: out.stdout[end..].to_owned(),
                })
                .await
                .unwrap();
            Ok(out)
        })
    }
}

#[tokio::test]
async fn ordinary_readers_can_use_folded_telemetry_before_its_recovery_finishes() {
    // The ordinary fill must still release the turnstile and respect its TTL
    // origin, rather than keeping viewers behind a slow recovery section.
    let transport = StreamingFleet {
        fleet: Fleet::default(),
        sampled: Notify::new(),
        recovery: Semaphore::new(0),
    };
    let client = JobClient::new(&transport);
    let hosts = [hosts().remove(0)];
    warm(&client, &hosts, &transport.fleet).await;
    let sampler = Sampler::new(Duration::from_secs(60));
    let observer = async {
        transport.sampled.notified().await;
        let observations = time::timeout(
            Duration::from_secs(3),
            sampler.sample(&transport, &hosts, 1),
        )
        .await
        .unwrap();
        assert!(observations[0].reachable);
        // One composed exec plus the ordinary reader's three fresh recovery
        // stages. A duplicate ordinary probe would make this five.
        assert_eq!(transport.fleet.calls.lock().unwrap()["queue1"], 4);
        transport.recovery.add_permits(1);
    };
    let (room, ()) = tokio::join!(
        schedule::read_placement(&client, &hosts, Some(&sampler), &[]),
        observer
    );
    assert_eq!(room.len(), 1);
    assert!(room[0].sample.as_ref().unwrap().reachable);
}
