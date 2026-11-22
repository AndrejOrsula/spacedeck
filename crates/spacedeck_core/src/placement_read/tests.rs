use super::{ORDINARY_SECTIONS, run, script};
use base64::Engine as _;
use std::fmt::Write as _;
use std::time::Duration;

use crate::capability::Capabilities;
use crate::contract::Stream;
use crate::inventory::Host;
use crate::job::StateRoot;
use crate::jobs::HostContext;
use crate::recovery::{CapacityPolicy, GpuRecovery};
use crate::render::WireCommand;
use crate::telemetry::{DiskPathSample, GpuSample, HostSample, Sampler};
use crate::transport::{BoxFuture, Chunk, ExecOutcome, Transport, TransportError};
use crate::{manifest, recovery, transport};
use base64::engine::general_purpose;
#[cfg(unix)]
use std::fs;
use std::future;
#[cfg(unix)]
use std::path::Path;
#[cfg(unix)]
use std::process;
#[cfg(unix)]
use std::process::Command;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, atomic};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::{Barrier, Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio::time;
use tokio::time::Instant;
use ulid::Ulid;

#[test]
fn frames_preserve_newlines_status_and_truncation_without_accepting_partial_answers() {
    let text = "SD_TEST occupancy 0 0 c2xvdD0xCg==\nSD_TEST query 2 1 UmVzZXQK\nSD_TEST done\n";
    let sections = super::parse(text, "SD_TEST").unwrap();
    assert_eq!(sections["occupancy"].stdout, "slot=1\n");
    assert_eq!(sections["query"].exit, Some(2));
    assert!(sections["query"].truncated);
    assert!(super::parse(text.trim_end(), "SD_TEST").is_none());
    assert!(super::parse(&text.replace("SD_TEST done\n", ""), "SD_TEST").is_none());
    assert!(super::parse(&format!("{text}SD_TEST done\n"), "SD_TEST").is_none());
    assert!(super::parse(&text.replace("query 2 1", "occupancy 2 1"), "SD_TEST").is_none());
    let cut_scalar = super::parse("SD_TEST help 0 1 /w==\nSD_TEST done\n", "SD_TEST").unwrap();
    assert!(cut_scalar["help"].truncated);
    assert_eq!(cut_scalar["help"].stdout, "\u{fffd}");
}

#[test]
fn the_output_allowance_counts_every_ordinary_section() {
    use crate::job::StateRoot;
    use crate::render::WireCommand;

    let host = Host {
        name: "every-section".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: true,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 1,
        slots: 1,
        slots_explicit: true,
        strict_gpu: true,
        strict_runner: true,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let context = HostContext {
        capabilities: Capabilities::default(),
        state_root: StateRoot::under("/unused/state", "machine"),
        wire: WireCommand::default(),
    };
    let composed = script(
        &host,
        &context,
        "SD_EVERY",
        Some(Duration::from_secs(1)),
        true,
        &["~".to_owned()],
    );
    let at_ceiling = format!(" {} sd_", transport::OUTPUT_CEILING_BYTES);
    let ordinary = composed
        .lines()
        .filter(|line| line.starts_with("sd_capture ") && line.contains(&at_ceiling))
        .count();
    assert_eq!(ordinary, ORDINARY_SECTIONS, "{composed}");
}

#[test]
fn a_disk_path_costs_its_quoted_line_of_the_script() {
    let paths = [
        "~".to_owned(),
        "/it's here".to_owned(),
        String::new(),
        "a b/c".to_owned(),
    ];
    let lines: usize = paths
        .iter()
        .map(|path| manifest::disk_line_bytes(path))
        .sum();
    assert_eq!(
        super::disk_script(&paths).len(),
        super::disk_script(&[]).len() + lines
    );
}

#[test]
fn a_script_carrying_the_whole_disk_budget_fits_the_wire() {
    use crate::job::StateRoot;
    use crate::manifest;
    use crate::manifest::DISK_PATHS_BUDGET;
    use crate::render::{WIRE_ARG_CEILING, WireCommand};

    let host = Host {
        name: "every-section".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: true,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 1,
        slots: 1,
        slots_explicit: true,
        strict_gpu: true,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    // A state root at PATH_MAX, the one path the manifest does not pay for.
    let context = HostContext {
        capabilities: Capabilities::default(),
        state_root: StateRoot::under(&format!("/{}", "s".repeat(4000)), "machine"),
        wire: WireCommand::default(),
    };
    let mut paths = Vec::new();
    let mut spent = 0;
    loop {
        let path = format!("/{:0>250}", paths.len());
        spent += manifest::disk_line_bytes(&path);
        if spent > DISK_PATHS_BUDGET {
            break;
        }
        paths.push(path);
    }
    let marker = format!("SD_PLACEMENT_{}", Ulid::generate());
    let measure = |disk: &[String]| {
        script(
            &host,
            &context,
            &marker,
            Some(Duration::from_secs(1)),
            true,
            &super::measured_disk_paths(disk, &context),
        )
        .len()
        .div_ceil(3)
            * 4
    };
    let (bare, full) = (measure(&[]), measure(&paths));
    assert!(
        full <= WIRE_ARG_CEILING,
        "{full} encoded bytes with {} disk paths, {bare} without; ceiling {WIRE_ARG_CEILING}",
        paths.len()
    );
}

#[test]
fn every_requested_disk_path_must_come_back_measured() {
    let encode = |path: &str| general_purpose::STANDARD.encode(path);
    let requested = ["~".to_owned(), "/state".to_owned(), "/gone".to_owned()];
    let stdout = format!(
        "disk_path={},900,700\ndisk_path_error={}\n",
        encode("~"),
        encode("/state")
    );
    let (disks, errors) = super::parse_disk(&stdout, &requested);
    assert_eq!(
        disks,
        [DiskPathSample {
            path: "~".to_owned(),
            total_kb: 900,
            available_kb: 700,
        }]
    );
    assert_eq!(
        errors,
        [
            "no filesystem figure for \"/state\"",
            "no filesystem figure for \"/gone\""
        ]
    );
    let (disks, errors) = super::parse_disk("disk_path=fn0,900\n", &[]);
    assert!(disks.is_empty());
    assert_eq!(errors.len(), 1, "{errors:?}");
}

/// An error for a child path does not answer for its parent: the match is on
/// the quoted path, so `"/data/child"` cannot stand in for `"/data"` (
/// Refuted 2026-11-09).
#[test]
fn a_child_paths_error_does_not_answer_for_its_parent() {
    let encode = |path: &str| general_purpose::STANDARD.encode(path);
    let requested = ["/data".to_owned(), "/data/child".to_owned()];
    let stdout = format!("disk_path_error={}\n", encode("/data/child"));
    let (disks, errors) = super::parse_disk(&stdout, &requested);
    assert!(disks.is_empty());
    assert_eq!(
        errors,
        [
            "no filesystem figure for \"/data/child\"",
            "no filesystem figure for \"/data\""
        ]
    );
}

/// The disk section run by dash: home-relative, missing and spaced paths
/// are each measured on the filesystem that holds them.
#[cfg(unix)]
#[test]
fn the_disk_section_measures_each_path_in_a_real_shell() {
    let home = spacedeck_test_support::scratch("placement-disk");
    fs::create_dir_all(home.join("a b")).unwrap();
    let spaced = home.join("a b").to_str().unwrap().to_owned();
    let requested = [
        "~".to_owned(),
        "~/not/made/yet".to_owned(),
        spaced,
        "relative/missing".to_owned(),
    ];
    let output = Command::new("/bin/dash")
        .arg("-c")
        .arg(super::disk_script(&requested))
        .env("HOME", &home)
        .current_dir(&home)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let (disks, errors) = super::parse_disk(&String::from_utf8(output.stdout).unwrap(), &requested);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        disks
            .iter()
            .map(|disk| disk.path.as_str())
            .collect::<Vec<_>>(),
        requested.iter().map(String::as_str).collect::<Vec<_>>()
    );
    assert!(
        disks
            .iter()
            .all(|disk| disk.total_kb >= disk.available_kb && disk.total_kb > 0)
    );
    fs::remove_dir_all(&home).unwrap();
}

/// The composed exchange run by a real POSIX shell, through the same wire
/// encoding the transport uses: the occupancy section reports the held
/// slots, a failing section keeps its status, an over-long one is marked
/// truncated, and the private frame directory is gone afterwards.
#[cfg(unix)]
#[test]
fn the_composed_script_frames_real_shell_output() {
    use crate::job::StateRoot;
    use crate::render::WireCommand;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-placement-shell-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let root = StateRoot::under(base.join("state").to_str().unwrap(), "machine");
    for slot in ["0", "2"] {
        fs::create_dir_all(Path::new(root.path()).join("slots").join(slot)).unwrap();
    }
    let tmp = base.join("tmp");
    fs::create_dir_all(&tmp).unwrap();
    let host = Host {
        name: "shell".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: true,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 4,
        slots_explicit: true,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let context = HostContext {
        capabilities: Capabilities::default(),
        state_root: root,
        wire: WireCommand::default(),
    };
    let run = |script: &str| {
        let output = Command::new("sh")
            .arg("-c")
            .arg(WireCommand::default().render(script))
            .env("TMPDIR", &tmp)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };

    let composed = run(&script(&host, &context, "SD_SHELL", None, false, &[]));
    let sections = super::parse(&composed, "SD_SHELL").expect(&composed);
    assert_eq!(sections.keys().collect::<Vec<_>>(), ["occupancy"]);
    assert_eq!(sections["occupancy"].exit, Some(0));
    assert!(!sections["occupancy"].truncated);
    assert_eq!(sections["occupancy"].stdout, "slot=0\nslot=2\n");
    let policy = CapacityPolicy::for_host(&host, GpuRecovery::unsupported());
    assert_eq!(super::free(&host, &sections, policy), Some(2));

    let mut failing = super::prelude("SD_SHELL");
    super::section(&mut failing, "refused", "echo partial; exit 3", 64);
    super::section(&mut failing, "long", "printf '%s' 0123456789abcdef", 10);
    failing.push_str("printf '%s\\n' 'SD_SHELL done'\n");
    let sections = super::parse(&run(&failing), "SD_SHELL").unwrap();
    assert_eq!(sections["refused"].exit, Some(3));
    assert_eq!(sections["refused"].stdout, "partial\n");
    assert!(sections["long"].truncated);
    assert_eq!(sections["long"].stdout, "0123456789");

    assert!(
        fs::read_dir(&tmp).unwrap().next().is_none(),
        "the frame directory must be removed"
    );
    let _ = fs::remove_dir_all(base);
}

struct WaitingSample {
    ready: bool,
}

impl Transport for WaitingSample {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(future::pending())
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            if self.ready {
                chunks
                    .send(Chunk {
                        stream: Stream::Stdout,
                        text: "SD_TEST sample_done\n".to_owned(),
                    })
                    .await
                    .unwrap();
            }
            future::pending().await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn the_sample_phase_uses_its_own_deadline_and_zero_remains_unbounded() {
    let host = Host {
        name: "deadline".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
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
    };
    let result = time::timeout(
        Duration::from_secs(3),
        run(
            &WaitingSample { ready: false },
            &host,
            "unused",
            "SD_TEST",
            Some(Duration::from_millis(20)),
            |_| {},
        ),
    )
    .await
    .unwrap();
    assert!(result.is_none());
    let result = time::timeout(
        Duration::from_millis(50),
        run(
            &WaitingSample { ready: false },
            &host,
            "unused",
            "SD_TEST",
            Some(Duration::ZERO),
            |_| {},
        ),
    )
    .await;
    assert!(result.is_err());
}

#[derive(Debug)]
struct HeldPlacementTransport {
    started: UnboundedSender<usize>,
    release: Semaphore,
    probes: AtomicUsize,
}

impl Transport for HeldPlacementTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let encoded = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .expect("wire script payload");
            let script = String::from_utf8(
                general_purpose::STANDARD
                    .decode(encoded)
                    .expect("wire script decodes"),
            )
            .expect("wire script is UTF-8");
            let start = script.find("SD_PLACEMENT_").expect("placement marker");
            let tail = &script[start..];
            let marker_len = tail
                .find(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                .expect("marker terminator");
            let marker = &tail[..marker_len];
            let occupancy = general_purpose::STANDARD.encode("slot=0\n");
            let has_fresh_sample = script.contains("gpu_deadline=");
            let mut sections = format!("{marker} occupancy 0 0 {occupancy}\n");
            if has_fresh_sample {
                let call = self.probes.fetch_add(1, atomic::Ordering::SeqCst) + 1;
                self.started.send(call).expect("test receiver remains open");
                self.release
                    .acquire()
                    .await
                    .expect("test semaphore remains open")
                    .forget();
                let sample = general_purpose::STANDARD.encode(format!("uptime={call}\n"));
                let _ = writeln!(sections, "{marker} sample 0 0 {sample}");
            }
            let _ = writeln!(sections, "{marker} sample_done\n{marker} done");
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: sections,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct PlacementInvalidationFixture {
    sampler: Arc<Sampler>,
    transport: Arc<HeldPlacementTransport>,
    host: Host,
    context: HostContext,
    started_rx: UnboundedReceiver<usize>,
}

impl PlacementInvalidationFixture {
    fn new() -> Self {
        let (started_tx, started_rx) = mpsc::unbounded_channel();
        Self {
            sampler: Arc::new(Sampler::new(Duration::from_secs(60))),
            transport: Arc::new(HeldPlacementTransport {
                started: started_tx,
                release: Semaphore::new(0),
                probes: AtomicUsize::new(0),
            }),
            host: Host {
                name: "alpha".to_owned(),
                addr: "unused.invalid".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 1,
                slots_explicit: true,
                strict_gpu: false,
                strict_runner: false,
                path: None,
                state_root: None,
                mac: None,
                identity: None,
                reserve: None,
                window: None,
            },
            context: HostContext {
                capabilities: Capabilities::default(),
                state_root: StateRoot::under("/unused/state", "machine"),
                wire: WireCommand::default(),
            },
            started_rx,
        }
    }

    fn spawn_read(&self) -> JoinHandle<super::Read> {
        let sampler = Arc::clone(&self.sampler);
        let transport = Arc::clone(&self.transport);
        let host = self.host.clone();
        let context = self.context.clone();
        tokio::spawn(
            async move { super::read(&*transport, &host, &context, Some(&sampler), &[]).await },
        )
    }

    fn spawn_synchronized_reads(
        &self,
    ) -> JoinHandle<(JoinHandle<super::Read>, JoinHandle<super::Read>)> {
        let barrier = Arc::new(Barrier::new(3));
        let first = self.spawn_read_behind(Arc::clone(&barrier));
        let second = self.spawn_read_behind(Arc::clone(&barrier));
        tokio::spawn(async move {
            barrier.wait().await;
            (first, second)
        })
    }

    fn spawn_read_behind(&self, barrier: Arc<Barrier>) -> JoinHandle<super::Read> {
        let sampler = Arc::clone(&self.sampler);
        let transport = Arc::clone(&self.transport);
        let host = self.host.clone();
        let context = self.context.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            super::read(&*transport, &host, &context, Some(&sampler), &[]).await
        })
    }

    async fn wait_for_sample_start(&mut self) -> Option<usize> {
        time::timeout(Duration::from_secs(2), self.started_rx.recv())
            .await
            .expect("placement sample starts")
    }

    async fn finish_read(&self, task: JoinHandle<super::Read>) -> super::Read {
        time::timeout(Duration::from_secs(2), task)
            .await
            .expect("placement read finishes")
            .expect("placement read task completes")
    }

    fn release_sample(&self) {
        self.transport.release.add_permits(1);
    }

    fn probe_count(&self) -> usize {
        self.transport.probes.load(atomic::Ordering::SeqCst)
    }
}

#[tokio::test]
async fn invalidation_during_a_placement_sample_callback_fences_its_cache_fill() {
    let mut fixture = PlacementInvalidationFixture::new();
    let old_read = fixture.spawn_read();
    assert_eq!(fixture.wait_for_sample_start().await, Some(1));
    fixture.sampler.invalidate();

    let next_reads = fixture.spawn_synchronized_reads();
    let (first_next, second_next) = time::timeout(Duration::from_secs(2), next_reads)
        .await
        .expect("post-invalidation placement callers start")
        .expect("placement caller task completes");
    fixture.release_sample();
    assert_eq!(
        fixture.finish_read(old_read).await.sample.unwrap().uptime_s,
        Some(1)
    );
    assert_eq!(fixture.wait_for_sample_start().await, Some(2));
    fixture.release_sample();
    let (first, second) = time::timeout(Duration::from_secs(2), async {
        tokio::join!(first_next, second_next)
    })
    .await
    .expect("post-invalidation placement reads finish");
    let first = first.expect("first placement read completes");
    let second = second.expect("second placement read completes");
    assert_eq!(fixture.probe_count(), 2);
    assert_eq!(first.sample.unwrap().uptime_s, Some(2));
    assert_eq!(second.sample.unwrap().uptime_s, Some(2));
    let cached = time::timeout(
        Duration::from_secs(2),
        super::read(
            &*fixture.transport,
            &fixture.host,
            &fixture.context,
            Some(&fixture.sampler),
            &[],
        ),
    )
    .await
    .expect("in-TTL placement read completes");
    assert_eq!(cached.sample.unwrap().uptime_s, Some(2));
    assert_eq!(fixture.probe_count(), 2);
}
#[tokio::test(start_paused = true)]
async fn a_missing_recovery_completion_keeps_the_ten_second_client_bound() {
    let host = Host {
        name: "deadline".to_owned(),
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
    };
    let began = Instant::now();
    assert!(
        run(
            &WaitingSample { ready: true },
            &host,
            "unused",
            "SD_TEST",
            Some(Duration::ZERO),
            |_| {},
        )
        .await
        .is_none()
    );
    assert_eq!(began.elapsed(), recovery::PROBE_DEADLINE);
}

fn gpu_host(gpus: u32) -> Host {
    Host {
        name: "gpu-shape".to_owned(),
        addr: "unused.invalid".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus,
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

fn gpu_context(gpu_count: Option<u32>) -> HostContext {
    HostContext {
        capabilities: Capabilities {
            gpu_count,
            ..Capabilities::default()
        },
        state_root: StateRoot::under("/unused/state", "machine"),
        wire: WireCommand::default(),
    }
}

fn sample_with_gpus(count: u32) -> HostSample {
    HostSample {
        host: "gpu-shape".to_owned(),
        reachable: true,
        gpus: (0..count)
            .map(|index| GpuSample {
                index,
                name: "GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                memory: None,
                utilization_pct: 0,
                utilization_unknown: false,
                temperature_c: 40,
                temperature_unknown: false,
                uuid: None,
            })
            .collect(),
        ..HostSample::default()
    }
}

#[test]
fn recovery_runs_where_the_host_has_or_had_cards_and_nowhere_else() {
    let with_cards = sample_with_gpus(2);
    let without_cards = sample_with_gpus(0);
    // (configured gpus, probed count, cached sample, recovery runs)
    let cases = [
        (1, None, None, true),
        (0, Some(2), None, true),
        (0, Some(0), None, false),
        (0, None, Some(&with_cards), true),
        (0, None, Some(&without_cards), false),
        (0, None, None, false),
    ];
    for (gpus, count, cached, expected) in cases {
        assert_eq!(
            super::needs_recovery(&gpu_host(gpus), &gpu_context(count), cached),
            expected,
            "{gpus} {count:?} {cached:?}"
        );
    }
}

#[test]
fn placement_measures_the_sampled_cards_else_the_larger_known_count() {
    let host = gpu_host(1);
    let context = gpu_context(Some(4));
    assert_eq!(
        super::measured_gpus(&host, &context, Some(&sample_with_gpus(2))),
        2
    );
    assert_eq!(
        super::measured_gpus(&host, &context, Some(&sample_with_gpus(0))),
        4
    );
    assert_eq!(
        super::measured_gpus(&gpu_host(3), &gpu_context(None), None),
        3
    );
}

#[test]
fn a_host_with_cards_whose_exchange_failed_has_unknown_recovery() {
    let recovery = super::placement_recovery(false, &gpu_host(2), &gpu_context(None), None);
    assert_eq!(
        recovery,
        GpuRecovery::unknown("placement recovery exchange did not complete")
    );
    assert_eq!(
        super::placement_recovery(false, &gpu_host(0), &gpu_context(None), None),
        GpuRecovery::unsupported()
    );
}
