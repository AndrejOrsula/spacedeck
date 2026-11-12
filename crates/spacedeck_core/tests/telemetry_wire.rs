//! Telemetry delivery through a real shell with a BSD-style decoder fixture.
//! This checks the wire spelling, not runtime support on macOS or BSD.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use spacedeck_core::Host;
use spacedeck_core::render::sh_quote;
use spacedeck_core::telemetry::Sampler;
use spacedeck_core::transport::{
    BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError,
};

struct DecoderFixture {
    directory: PathBuf,
    local: LocalTransport,
    calls: AtomicUsize,
}

impl DecoderFixture {
    fn new() -> Self {
        let directory = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-telemetry-wire-{}",
            ulid::Ulid::generate()
        ));
        std::fs::create_dir(&directory).unwrap();
        let fixture = Self {
            directory,
            local: LocalTransport::new(),
            calls: AtomicUsize::new(0),
        };
        fixture.set_decoder("#!/bin/sh\n[ \"$1\" = '-D' ] || exit 64\nexec /usr/bin/base64 -d\n");
        // Decoder tests must not query the runner's GPUs or trigger recovery
        // probes. Tests of GPU deadlines replace this private default stub.
        install(&fixture, "nvidia-smi", "#!/bin/sh\nexit 0\n");
        fixture
    }

    fn set_decoder(&self, script: &str) {
        let path = self.directory.join("base64");
        install_executable(&path, script);
    }
}

impl Drop for DecoderFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl Transport for DecoderFixture {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let command = format!(
                "PATH={}:\"$PATH\" {command}",
                sh_quote(&self.directory.to_string_lossy())
            );
            self.local.exec(host, &command, stdin).await
        })
    }
}

fn host() -> Host {
    Host {
        name: "decoder-fixture".to_owned(),
        addr: "unused-local-transport".to_owned(),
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
    }
}

#[tokio::test]
async fn telemetry_accepts_a_bsd_decoder_fixture_in_one_exec() {
    let transport = DecoderFixture::new();
    let sampler = Sampler::new(Duration::ZERO);
    let taken = sampler.sample(&transport, &[host()], 1).await;
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
    assert!(taken[0].reachable);
    assert!(taken[0].gpus.is_empty());
    assert!(taken[0].uptime_s.is_some() || taken[0].load.is_some());
}

#[tokio::test]
async fn a_failed_decoder_is_an_unavailable_sample() {
    let transport = DecoderFixture::new();
    transport.set_decoder("#!/bin/sh\nexit 127\n");
    let samples = Sampler::new(Duration::ZERO)
        .sample(&transport, &[host()], 1)
        .await;
    assert!(!samples[0].reachable);
    assert!(samples[0].error.as_deref().unwrap().contains("127"));
    assert!(samples[0].uptime_s.is_none());
}

#[tokio::test]
async fn a_wedged_gpu_tool_is_ended_on_the_target_by_its_deadline() {
    // The client's deadline ends the wait, and without a bound on the
    // target a faulted driver's `nvidia-smi` stays behind after every sweep.
    // The stub stands in for it; the script must end at the one-second bound
    // with the same output shape, rather than after the stub's 1000 s.
    // Without timeout(1) the script runs the tool unbounded and there is no
    // deadline to observe. The test used to return, and so pass, then.
    let has_timeout = LocalTransport::new()
        .exec(&host(), "command -v timeout", None)
        .await
        .is_ok_and(|out| out.exit == Some(0));
    assert!(has_timeout, "timeout(1) is a prerequisite of this test");
    let fixture = DecoderFixture::new();
    let stub = fixture.directory.join("nvidia-smi");
    install_executable(&stub, "#!/bin/sh\nexec sleep 1000\n");
    let script = spacedeck_core::telemetry::sample_script(Duration::from_millis(900));
    assert!(script.starts_with("gpu_deadline=1\n"), "{script}");
    let command = spacedeck_core::capability::bootstrap_wire_command(&script);
    let started = std::time::Instant::now();
    let out = tokio::time::timeout(
        Duration::from_secs(20),
        fixture.exec(&host(), &command, None),
    )
    .await
    .expect("the GPU tool must be ended by timeout(1) on the target")
    .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(out.exit, Some(0), "{}", out.stderr);
    let sample = spacedeck_core::telemetry::HostSample::parse(&host(), &out.stdout);
    assert!(sample.reachable);
    assert!(sample.gpus.is_empty());
    assert!(sample.uptime_s.is_some() || sample.load.is_some());
}

#[test]
fn a_zero_deadline_leaves_the_gpu_tool_unbounded_on_the_target() {
    let script = spacedeck_core::telemetry::sample_script(Duration::ZERO);
    assert!(script.starts_with("gpu_deadline=0\n"), "{script}");
}

/// Installs an executable script named `name` in the fixture's `PATH` prefix.
fn install(fixture: &DecoderFixture, name: &str, body: &str) {
    let path = fixture.directory.join(name);
    install_executable(&path, body);
}

/// A GPU tool that answers one card and no compute processes.
const ONE_GPU_TOOL: &str = "#!/bin/sh\ncase \"$*\" in *--query-gpu=*) \
    echo '0, NVIDIA GB10, 24564, 512, 3, 41, GPU-aaaa';; esac\n";

/// Runs the bounded probe script through the fixture and parses its answer.
async fn probe_with_deadline(fixture: &DecoderFixture) -> spacedeck_core::telemetry::HostSample {
    let script = spacedeck_core::telemetry::sample_script(Duration::from_secs(30));
    let command = spacedeck_core::capability::bootstrap_wire_command(&script);
    let out = tokio::time::timeout(
        Duration::from_secs(20),
        fixture.exec(&host(), &command, None),
    )
    .await
    .expect("the probe must finish")
    .unwrap();
    assert_eq!(out.exit, Some(0), "{}", out.stderr);
    spacedeck_core::telemetry::HostSample::parse(&host(), &out.stdout)
}

#[tokio::test]
async fn a_timeout_that_rejects_the_numeric_syntax_leaves_the_gpu_tool_unwrapped() {
    // BusyBox before 1.30 spells it `timeout -t N`, so `timeout 30 nvidia-smi`
    // exits without running the tool and the host silently showed no GPUs.
    let fixture = DecoderFixture::new();
    install(
        &fixture,
        "timeout",
        "#!/bin/sh\n[ \"$1\" = '-t' ] || exit 1\nshift 2\nexec \"$@\"\n",
    );
    install(&fixture, "nvidia-smi", ONE_GPU_TOOL);
    let sample = probe_with_deadline(&fixture).await;
    assert!(sample.reachable);
    assert_eq!(sample.gpus.len(), 1, "{sample:?}");
    assert_eq!(sample.gpus[0].name, "NVIDIA GB10");
    assert_eq!(
        sample.gpus[0].memory_status(),
        spacedeck_core::telemetry::GpuMemoryStatus::Supported
    );
}

#[tokio::test]
async fn the_gpu_tool_gets_a_kill_grace_when_timeout_supports_one() {
    let fixture = DecoderFixture::new();
    let log = fixture.directory.join("timeout.argv");
    install(
        &fixture,
        "timeout",
        &format!(
            "#!/bin/sh\necho \"$*\" >> {}\n[ \"$1\" = '-k' ] && shift 2\nshift\nexec \"$@\"\n",
            sh_quote(&log.to_string_lossy())
        ),
    );
    install(&fixture, "nvidia-smi", ONE_GPU_TOOL);
    let sample = probe_with_deadline(&fixture).await;
    assert_eq!(sample.gpus.len(), 1, "{sample:?}");
    let argv = std::fs::read_to_string(&log).unwrap();
    let tool_lines: Vec<&str> = argv.lines().filter(|l| l.contains("nvidia-smi")).collect();
    assert_eq!(tool_lines.len(), 2, "{argv}");
    for line in tool_lines {
        assert!(line.starts_with("-k "), "{argv}");
        assert!(line.contains(" 30 nvidia-smi "), "{argv}");
    }
}

#[tokio::test]
async fn the_gpu_tool_runs_under_plain_timeout_when_kill_grace_is_unsupported() {
    let fixture = DecoderFixture::new();
    let log = fixture.directory.join("timeout.argv");
    install(
        &fixture,
        "timeout",
        &format!(
            "#!/bin/sh\n[ \"$1\" = '-k' ] && exit 125\necho \"$*\" >> {}\nshift\nexec \"$@\"\n",
            sh_quote(&log.to_string_lossy())
        ),
    );
    install(&fixture, "nvidia-smi", ONE_GPU_TOOL);
    let sample = probe_with_deadline(&fixture).await;
    assert_eq!(sample.gpus.len(), 1, "{sample:?}");
    let argv = std::fs::read_to_string(&log).unwrap();
    let tool_lines: Vec<&str> = argv.lines().filter(|l| l.contains("nvidia-smi")).collect();
    assert_eq!(tool_lines.len(), 2, "{argv}");
    for line in tool_lines {
        assert!(line.starts_with("30 nvidia-smi "), "{argv}");
    }
}

/// A compute-process query that fails is not an answer of "no processes":
/// the host keeps its cards but is never judged free on that silence.
#[tokio::test]
async fn a_failed_gpu_process_query_does_not_make_the_host_look_free() {
    let fixture = DecoderFixture::new();
    install(
        &fixture,
        "nvidia-smi",
        "#!/bin/sh\ncase \"$*\" in *--query-gpu=*) \
         echo '0, NVIDIA GB10, 24564, 512, 3, 41, GPU-aaaa';; *) exit 9;; esac\n",
    );
    let sample = probe_with_deadline(&fixture).await;
    assert_eq!(sample.gpus.len(), 1, "{sample:?}");
    assert_eq!(sample.gpu_processes, 0);
    assert!(sample.gpu_processes_error.is_some(), "{sample:?}");
    assert!(!sample.looks_free(), "{sample:?}");

    install(&fixture, "nvidia-smi", ONE_GPU_TOOL);
    let idle = probe_with_deadline(&fixture).await;
    assert_eq!(idle.gpu_processes_error, None, "{idle:?}");
    assert!(idle.looks_free(), "{idle:?}");
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}
