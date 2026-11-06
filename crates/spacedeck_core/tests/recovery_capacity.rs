//! Fresh GPU recovery observations must not inherit ordinary telemetry or
//! capability cache lifetimes.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use spacedeck_core::inventory::Host;
use spacedeck_core::jobs::JobClient;
use spacedeck_core::ops::fleet_samples;
use spacedeck_core::telemetry::Sampler;
use spacedeck_core::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

#[derive(Debug, Default)]
struct RecoveryTransport {
    ordinary_calls: AtomicUsize,
    recovery_calls: AtomicUsize,
    capability_calls: AtomicUsize,
    occupancy_calls: AtomicUsize,
    zero_slot_claims: AtomicUsize,
    claim_scripts: Mutex<Vec<String>>,
    recovery_failure: AtomicBool,
    unhealthy: AtomicBool,
}

impl RecoveryTransport {
    fn decoded(command: &str) -> Option<String> {
        let encoded = command
            .split_whitespace()
            .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        String::from_utf8(bytes).ok()
    }

    fn outcome(stdout: impl Into<String>) -> ExecOutcome {
        ExecOutcome {
            exit: Some(0),
            stdout: stdout.into(),
            stderr: String::new(),
            truncated: false,
        }
    }

    fn capability() -> ExecOutcome {
        Self::outcome(
            "uname=Linux x86_64\nhost=recovery-fixture\nsh=yes\nsetsid=yes\n\
             setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=fixture-machine\n\
             boot_id=fixture-boot\npath=/usr/bin:/bin\nhome=/tmp\ngpu=nvidia\ngpu_count=1\n",
        )
    }

    fn telemetry(gpus: u32) -> ExecOutcome {
        let gpu = if gpus > 0 {
            "gpu=0, NVIDIA Fixture, 1024, 10, 0, 40, GPU-fixture\n"
        } else {
            ""
        };
        Self::outcome(format!(
            "uptime=1\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=90\n{gpu}"
        ))
    }

    fn recovery(&self, command: &str) -> ExecOutcome {
        self.recovery_calls.fetch_add(1, Ordering::SeqCst);
        if command.contains("command -v nvidia-smi") {
            return Self::outcome("ready\n");
        }
        if command.contains("--help-query-gpu") {
            return Self::outcome(
                "--query-gpu=gpu_recovery_action\n\
                 --query-gpu=remapped_rows.pending\n\
                 --query-gpu=remapped_rows.failure\n\
                 --query-gpu=retired_pages.pending\n",
            );
        }
        if command.contains("--query-gpu=index,uuid,") {
            let action = if self.unhealthy.load(Ordering::SeqCst) {
                "Reset"
            } else {
                "None"
            };
            return Self::outcome(format!("0, GPU-fixture, {action}, No, No, No\n"));
        }
        if command.contains("gpu_recovery_action") {
            let action = if self.unhealthy.load(Ordering::SeqCst) {
                "Reset"
            } else {
                "None"
            };
            return Self::outcome(format!("{action}, No, No, No\n"));
        }
        Self::outcome("")
    }
}

impl Transport for RecoveryTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let decoded = Self::decoded(command);
        let command = command.to_owned();
        Box::pin(async move {
            if let Some(script) = decoded {
                if script.contains("gpu_deadline=") {
                    self.ordinary_calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(Self::telemetry(host.gpus));
                }
                if script.contains("echo \"uname=$(uname") {
                    self.capability_calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(Self::capability());
                }
                if script.contains("command -v nvidia-smi") {
                    if self.recovery_failure.load(Ordering::SeqCst) {
                        return Err(TransportError::ExecFailed {
                            host: host.name.clone(),
                            message: "fixture recovery failure".to_owned(),
                        });
                    }
                    return Ok(self.recovery(&script));
                }
                if script.contains("--help-query-gpu") || script.contains("--query-gpu=") {
                    if self.recovery_failure.load(Ordering::SeqCst) {
                        return Err(TransportError::ExecFailed {
                            host: host.name.clone(),
                            message: "fixture recovery failure".to_owned(),
                        });
                    }
                    return Ok(self.recovery(&script));
                }
                if script.contains("SD_TROOT=") {
                    self.zero_slot_claims.fetch_add(1, Ordering::SeqCst);
                    return Ok(Self::outcome("result=claimed\nrunning=1\n"));
                }
                if script.contains("SD_STATE=") && script.contains("SD_WANT=") {
                    self.claim_scripts.lock().expect("claim lock").push(script);
                    return Ok(Self::outcome("result=insufficient\nheld=0\n"));
                }
                if script.starts_with("set -e\n") && script.contains("SD_STATE=") {
                    let job_id = script
                        .lines()
                        .find_map(|line| line.strip_prefix("SD_JOB="))
                        .map(|value| value.trim_matches('\'').to_owned())
                        .unwrap_or_default();
                    return Ok(Self::outcome(format!("job_id={job_id}\n")));
                }
                if script.contains("SD_STATE=") {
                    self.occupancy_calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(Self::outcome(""));
                }
            }
            Ok(self.recovery(&command))
        })
    }
}

fn host(name: &str, root: &str, gpus: u32) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus,
        slots: gpus.max(1),
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(root.to_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn explicit_host(name: &str, root: &str, gpus: u32) -> Host {
    let mut host = host(name, root, gpus);
    host.slots = 2;
    host.slots_explicit = true;
    host
}

#[tokio::test]
async fn cached_telemetry_still_refreshes_gpu_recovery() {
    let transport = Arc::new(RecoveryTransport::default());
    let sampler = Sampler::new(std::time::Duration::from_secs(60));
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-recovery-sample-{}", std::process::id()));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);

    let first = sampler
        .sample(transport.as_ref(), std::slice::from_ref(&host), 1)
        .await;
    let first_policy = first[0].capacity_policy.as_ref().expect("policy");
    assert_eq!(first_policy.effective, 1);
    assert_eq!(
        first_policy.recovery.state,
        spacedeck_core::recovery::RecoveryState::Healthy
    );
    assert_eq!(transport.ordinary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 3);

    transport.unhealthy.store(true, Ordering::SeqCst);
    let second = sampler
        .sample(transport.as_ref(), std::slice::from_ref(&host), 1)
        .await;
    let second_policy = second[0].capacity_policy.as_ref().expect("policy");
    assert_eq!(second_policy.effective, 0);
    assert_eq!(
        second_policy.recovery.state,
        spacedeck_core::recovery::RecoveryState::Unhealthy
    );
    assert_eq!(transport.ordinary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 6);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn occupancy_refreshes_recovery_on_each_read() {
    let transport = Arc::new(RecoveryTransport::default());
    let client = JobClient::new(transport.as_ref());
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recovery-occupancy-{}",
        std::process::id()
    ));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);

    let first = client.occupancy(&host).await.expect("occupancy");
    assert_eq!(first.capacity, 1);
    assert_eq!(first.capacity_policy.as_ref().expect("policy").effective, 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 3);

    transport.unhealthy.store(true, Ordering::SeqCst);
    let second = client.occupancy(&host).await.expect("occupancy");
    assert_eq!(second.capacity, 0);
    assert_eq!(
        second.capacity_policy.as_ref().expect("policy").effective,
        0
    );
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 6);
    assert_eq!(transport.occupancy_calls.load(Ordering::SeqCst), 2);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn gpu_less_sampling_does_not_contact_recovery_probe() {
    let transport = Arc::new(RecoveryTransport::default());
    let sampler = Sampler::new(std::time::Duration::from_secs(60));
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-recovery-gpuless-{}", std::process::id()));
    let root = root.to_string_lossy().into_owned();
    let host = host("cpu", &root, 0);

    let observations = sampler
        .sample(transport.as_ref(), std::slice::from_ref(&host), 1)
        .await;
    let policy = observations[0].capacity_policy.as_ref().expect("policy");
    assert_eq!(policy.effective, 1);
    assert_eq!(
        policy.recovery.state,
        spacedeck_core::recovery::RecoveryState::Unsupported
    );
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 0);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn measured_gpu_on_undeclared_host_keeps_explicit_capacity_with_warning() {
    let transport = Arc::new(RecoveryTransport::default());
    transport.unhealthy.store(true, Ordering::SeqCst);
    let client = JobClient::new(transport.as_ref());
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recovery-measured-{}",
        std::process::id()
    ));
    let root = root.to_string_lossy().into_owned();
    let host = explicit_host("measured", &root, 0);

    let occupancy = client.occupancy(&host).await.expect("occupancy");
    let policy = occupancy.capacity_policy.as_ref().expect("policy");
    assert_eq!(occupancy.capacity, 2);
    assert_eq!(policy.configured, 2);
    assert_eq!(policy.effective, 2);
    assert_eq!(
        policy.recovery.state,
        spacedeck_core::recovery::RecoveryState::Unhealthy
    );
    assert!(policy.warning.is_some());
    assert_eq!(transport.capability_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 3);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn failed_recovery_keeps_occupancy_reachable_with_unknown_normal_capacity() {
    let transport = Arc::new(RecoveryTransport::default());
    transport.recovery_failure.store(true, Ordering::SeqCst);
    let client = JobClient::new(transport.as_ref());
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-recovery-unknown-{}", std::process::id()));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);

    let occupancy = client.occupancy(&host).await.expect("occupancy");
    let policy = occupancy.capacity_policy.as_ref().expect("policy");
    assert_eq!(occupancy.capacity, 1);
    assert_eq!(policy.effective, 1);
    assert_eq!(
        policy.recovery.state,
        spacedeck_core::recovery::RecoveryState::Unknown
    );
    assert!(policy.recovery.error.is_some());
    assert_eq!(transport.occupancy_calls.load(Ordering::SeqCst), 1);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn fleet_samples_does_not_repeat_the_fresh_recovery_probe() {
    let transport = Arc::new(RecoveryTransport::default());
    let client = JobClient::new(transport.as_ref());
    let sampler = Sampler::new(std::time::Duration::from_secs(60));
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-recovery-fleet-{}", std::process::id()));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);

    let observations = fleet_samples(
        &client,
        &sampler,
        std::slice::from_ref(&host),
        1,
        std::time::Duration::from_secs(1),
    )
    .await;
    assert_eq!(observations.len(), 1);
    assert_eq!(
        observations[0]
            .capacity_policy
            .as_ref()
            .expect("policy")
            .recovery
            .state,
        spacedeck_core::recovery::RecoveryState::Healthy
    );
    assert_eq!(transport.ordinary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 3);
    assert_eq!(transport.capability_calls.load(Ordering::SeqCst), 1);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn positive_slot_admission_uses_fresh_effective_capacity() {
    let transport = Arc::new(RecoveryTransport::default());
    transport.unhealthy.store(true, Ordering::SeqCst);
    let client = JobClient::new(transport.as_ref());
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recovery-admission-{}",
        std::process::id()
    ));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);
    let request = spacedeck_core::jobs::SubmitRequest {
        command: spacedeck_core::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 1,
        ..spacedeck_core::jobs::SubmitRequest::default()
    };

    let result = client.submit(&host, &request).await;
    assert!(matches!(
        result,
        Err(spacedeck_core::jobs::JobClientError::NoCapacity { wanted: 1, .. })
    ));
    let claims = transport.claim_scripts.lock().expect("claim lock");
    assert_eq!(claims.len(), 1);
    assert!(claims[0].contains("[ \"$SD_N\" -lt 0 ]"), "{}", claims[0]);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 3);

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn zero_slot_admission_bypasses_gpu_recovery_and_keeps_tenant_claim() {
    let transport = Arc::new(RecoveryTransport::default());
    transport.unhealthy.store(true, Ordering::SeqCst);
    let client = JobClient::new(transport.as_ref());
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-recovery-zero-slot-{}",
        std::process::id()
    ));
    let root = root.to_string_lossy().into_owned();
    let host = host("recovery", &root, 1);
    let request = spacedeck_core::jobs::SubmitRequest {
        command: spacedeck_core::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 0,
        max_tenants: Some(1),
        ..spacedeck_core::jobs::SubmitRequest::default()
    };

    let result = client.submit(&host, &request).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(transport.zero_slot_claims.load(Ordering::SeqCst), 1);
    assert_eq!(transport.recovery_calls.load(Ordering::SeqCst), 0);

    let _ = std::fs::remove_dir_all(root);
}
