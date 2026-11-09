use super::{
    ORDINARY_SECTIONS, disk_script, free, measured_disk_paths, parse_disk, prelude, run, script,
    section,
};
use base64::Engine as _;
use std::fmt::Write as _;
use std::time::Duration;

use crate::inventory::Host;
use crate::jobs::HostContext;
use crate::recovery::{CapacityPolicy, GpuRecovery};
use crate::telemetry::DiskPathSample;
use crate::transport::{ExecOutcome, Transport};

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
        capabilities: crate::capability::Capabilities::default(),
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
    let at_ceiling = format!(" {} sd_", crate::transport::OUTPUT_CEILING_BYTES);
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
        .map(|path| crate::manifest::disk_line_bytes(path))
        .sum();
    assert_eq!(disk_script(&paths).len(), disk_script(&[]).len() + lines);
}

#[test]
fn a_script_carrying_the_whole_disk_budget_fits_the_wire() {
    use crate::job::StateRoot;
    use crate::manifest::{DISK_PATHS_BUDGET, disk_line_bytes};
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
        capabilities: crate::capability::Capabilities::default(),
        state_root: StateRoot::under(&format!("/{}", "s".repeat(4000)), "machine"),
        wire: WireCommand::default(),
    };
    let mut paths = Vec::new();
    let mut spent = 0;
    loop {
        let path = format!("/{:0>250}", paths.len());
        spent += disk_line_bytes(&path);
        if spent > DISK_PATHS_BUDGET {
            break;
        }
        paths.push(path);
    }
    let marker = format!("SD_PLACEMENT_{}", ulid::Ulid::generate());
    let measure = |disk: &[String]| {
        script(
            &host,
            &context,
            &marker,
            Some(Duration::from_secs(1)),
            true,
            &measured_disk_paths(disk, &context),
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
    let encode = |path: &str| base64::engine::general_purpose::STANDARD.encode(path);
    let requested = ["~".to_owned(), "/state".to_owned(), "/gone".to_owned()];
    let stdout = format!(
        "disk_path={},900,700\ndisk_path_error={}\n",
        encode("~"),
        encode("/state")
    );
    let (disks, errors) = parse_disk(&stdout, &requested);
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
    let (disks, errors) = parse_disk("disk_path=fn0,900\n", &[]);
    assert!(disks.is_empty());
    assert_eq!(errors.len(), 1, "{errors:?}");
}

/// An error for a child path does not answer for its parent: the match is on
/// the quoted path, so `"/data/child"` cannot stand in for `"/data"` (
/// Refuted 2026-11-09).
#[test]
fn a_child_paths_error_does_not_answer_for_its_parent() {
    let encode = |path: &str| base64::engine::general_purpose::STANDARD.encode(path);
    let requested = ["/data".to_owned(), "/data/child".to_owned()];
    let stdout = format!("disk_path_error={}\n", encode("/data/child"));
    let (disks, errors) = parse_disk(&stdout, &requested);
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
    std::fs::create_dir_all(home.join("a b")).unwrap();
    let spaced = home.join("a b").to_str().unwrap().to_owned();
    let requested = [
        "~".to_owned(),
        "~/not/made/yet".to_owned(),
        spaced,
        "relative/missing".to_owned(),
    ];
    let output = std::process::Command::new("/bin/dash")
        .arg("-c")
        .arg(disk_script(&requested))
        .env("HOME", &home)
        .current_dir(&home)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let (disks, errors) = parse_disk(&String::from_utf8(output.stdout).unwrap(), &requested);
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
    std::fs::remove_dir_all(&home).unwrap();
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
        .join(format!("spacedeck-placement-shell-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let root = StateRoot::under(base.join("state").to_str().unwrap(), "machine");
    for slot in ["0", "2"] {
        std::fs::create_dir_all(std::path::Path::new(root.path()).join("slots").join(slot))
            .unwrap();
    }
    let tmp = base.join("tmp");
    std::fs::create_dir_all(&tmp).unwrap();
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
        capabilities: crate::capability::Capabilities::default(),
        state_root: root.clone(),
        wire: WireCommand::default(),
    };
    let run = |script: &str| {
        let output = std::process::Command::new("sh")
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
    assert_eq!(free(&host, &sections, policy), Some(2));

    let mut failing = prelude("SD_SHELL");
    section(&mut failing, "refused", "echo partial; exit 3", 64);
    section(&mut failing, "long", "printf '%s' 0123456789abcdef", 10);
    failing.push_str("printf '%s\\n' 'SD_SHELL done'\n");
    let sections = super::parse(&run(&failing), "SD_SHELL").unwrap();
    assert_eq!(sections["refused"].exit, Some(3));
    assert_eq!(sections["refused"].stdout, "partial\n");
    assert!(sections["long"].truncated);
    assert_eq!(sections["long"].stdout, "0123456789");

    assert!(
        std::fs::read_dir(&tmp).unwrap().next().is_none(),
        "the frame directory must be removed"
    );
    let _ = std::fs::remove_dir_all(base);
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
    ) -> crate::transport::BoxFuture<'a, Result<ExecOutcome, crate::transport::TransportError>>
    {
        Box::pin(std::future::pending())
    }

    fn exec_streaming<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<crate::transport::Chunk>,
    ) -> crate::transport::BoxFuture<'a, Result<ExecOutcome, crate::transport::TransportError>>
    {
        Box::pin(async move {
            if self.ready {
                chunks
                    .send(crate::transport::Chunk {
                        stream: crate::contract::Stream::Stdout,
                        text: "SD_TEST sample_done\n".to_owned(),
                    })
                    .await
                    .unwrap();
            }
            std::future::pending().await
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
    let result = tokio::time::timeout(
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
    let result = tokio::time::timeout(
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
    started: tokio::sync::mpsc::UnboundedSender<usize>,
    release: tokio::sync::Semaphore,
    probes: std::sync::atomic::AtomicUsize,
}

impl Transport for HeldPlacementTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<'a, Result<ExecOutcome, crate::transport::TransportError>>
    {
        Box::pin(async move {
            let encoded = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .expect("wire script payload");
            let script = String::from_utf8(
                base64::engine::general_purpose::STANDARD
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
            let occupancy = base64::engine::general_purpose::STANDARD.encode("slot=0\n");
            let has_fresh_sample = script.contains("gpu_deadline=");
            let mut sections = format!("{marker} occupancy 0 0 {occupancy}\n");
            if has_fresh_sample {
                let call = self
                    .probes
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                self.started.send(call).expect("test receiver remains open");
                self.release
                    .acquire()
                    .await
                    .expect("test semaphore remains open")
                    .forget();
                let sample =
                    base64::engine::general_purpose::STANDARD.encode(format!("uptime={call}\n"));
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
    sampler: std::sync::Arc<crate::telemetry::Sampler>,
    transport: std::sync::Arc<HeldPlacementTransport>,
    host: Host,
    context: HostContext,
    started_rx: tokio::sync::mpsc::UnboundedReceiver<usize>,
}

impl PlacementInvalidationFixture {
    fn new() -> Self {
        let (started_tx, started_rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            sampler: std::sync::Arc::new(crate::telemetry::Sampler::new(Duration::from_secs(60))),
            transport: std::sync::Arc::new(HeldPlacementTransport {
                started: started_tx,
                release: tokio::sync::Semaphore::new(0),
                probes: std::sync::atomic::AtomicUsize::new(0),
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
                capabilities: crate::capability::Capabilities::default(),
                state_root: crate::job::StateRoot::under("/unused/state", "machine"),
                wire: crate::render::WireCommand::default(),
            },
            started_rx,
        }
    }

    fn spawn_read(&self) -> tokio::task::JoinHandle<super::Read> {
        let sampler = std::sync::Arc::clone(&self.sampler);
        let transport = std::sync::Arc::clone(&self.transport);
        let host = self.host.clone();
        let context = self.context.clone();
        tokio::spawn(
            async move { super::read(&*transport, &host, &context, Some(&sampler), &[]).await },
        )
    }

    fn spawn_synchronized_reads(
        &self,
    ) -> tokio::task::JoinHandle<(
        tokio::task::JoinHandle<super::Read>,
        tokio::task::JoinHandle<super::Read>,
    )> {
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(3));
        let first = self.spawn_read_behind(std::sync::Arc::clone(&barrier));
        let second = self.spawn_read_behind(std::sync::Arc::clone(&barrier));
        tokio::spawn(async move {
            barrier.wait().await;
            (first, second)
        })
    }

    fn spawn_read_behind(
        &self,
        barrier: std::sync::Arc<tokio::sync::Barrier>,
    ) -> tokio::task::JoinHandle<super::Read> {
        let sampler = std::sync::Arc::clone(&self.sampler);
        let transport = std::sync::Arc::clone(&self.transport);
        let host = self.host.clone();
        let context = self.context.clone();
        tokio::spawn(async move {
            barrier.wait().await;
            super::read(&*transport, &host, &context, Some(&sampler), &[]).await
        })
    }

    async fn wait_for_sample_start(&mut self) -> Option<usize> {
        tokio::time::timeout(Duration::from_secs(2), self.started_rx.recv())
            .await
            .expect("placement sample starts")
    }

    async fn finish_read(&self, task: tokio::task::JoinHandle<super::Read>) -> super::Read {
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("placement read finishes")
            .expect("placement read task completes")
    }

    fn release_sample(&self) {
        self.transport.release.add_permits(1);
    }

    fn probe_count(&self) -> usize {
        self.transport
            .probes
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[tokio::test]
async fn invalidation_during_a_placement_sample_callback_fences_its_cache_fill() {
    let mut fixture = PlacementInvalidationFixture::new();
    let old_read = fixture.spawn_read();
    assert_eq!(fixture.wait_for_sample_start().await, Some(1));
    fixture.sampler.invalidate();

    let next_reads = fixture.spawn_synchronized_reads();
    let (first_next, second_next) = tokio::time::timeout(Duration::from_secs(2), next_reads)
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
    let (first, second) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(first_next, second_next)
    })
    .await
    .expect("post-invalidation placement reads finish");
    let first = first.expect("first placement read completes");
    let second = second.expect("second placement read completes");
    assert_eq!(fixture.probe_count(), 2);
    assert_eq!(first.sample.unwrap().uptime_s, Some(2));
    assert_eq!(second.sample.unwrap().uptime_s, Some(2));
    let cached = tokio::time::timeout(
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
    let began = tokio::time::Instant::now();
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
    assert_eq!(began.elapsed(), crate::recovery::PROBE_DEADLINE);
}
