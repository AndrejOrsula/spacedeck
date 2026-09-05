//! Fleet telemetry.
//!
//! One batched probe per host per tick, never one per metric: the cost is
//! O(hosts), and a fleet that grows does not multiply round trips.
//!
//! Two design points carried from 03:
//!
//! * **Reachability is a fact, not an error.** A host that is down appears in
//!   the table as unreachable with a timestamp, rather than failing the command.
//! * **The GPU section is capability-gated.** GPU-less hosts are
//!   first-class members of the fleet, so they are simply absent from `gpus`
//!   rather than being an error or a row of zeros.
//!
//! Samples are cached with a per-host TTL so several subscribers — a TUI, an
//! MCP session, a `status --watch` — share one probe stream and the targets
//! never see fan-out amplification.

#[cfg(feature = "system")]
use std::collections::HashMap;
#[cfg(feature = "system")]
use std::sync::Mutex;
#[cfg(feature = "system")]
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::inventory::Host;
#[cfg(feature = "system")]
use crate::render::WireCommand;
#[cfg(feature = "system")]
use crate::transport::Transport;

/// The telemetry probe, as POSIX `sh`.
///
/// Emits `key=value` lines. Every read is guarded, so a host missing `/proc`
/// answers with fewer keys instead of failing — the sample is then partial and
/// says so, which is more useful than an error.
pub const SAMPLE_SCRIPT: &str = r#"
echo "uptime=$(cut -d' ' -f1 /proc/uptime 2>/dev/null)"
echo "load=$(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
awk '/^MemTotal:/{print "mem_total="$2} /^MemAvailable:/{print "mem_avail="$2}' /proc/meminfo 2>/dev/null
df -P -k "$HOME" 2>/dev/null | tail -1 | awk '{print "disk_total="$2; print "disk_avail="$4}'
# One vendor per branch, and the branches are a table rather than a chain of
# special cases: adding rocm-smi or xpu-smi is a `GPU_PROBES` entry plus its
# lines here, not a change to the sampler or the parser. Both emit the same
# `gpu=index, name, total, used, util, temp` shape, so the parser never learns
# what made a line.
if command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi --query-gpu=index,name,memory.total,memory.used,utilization.gpu,temperature.gpu --format=csv,noheader,nounits 2>/dev/null | sed 's/^/gpu=/'
  echo "gpu_procs=$(nvidia-smi --query-compute-apps=pid --format=csv,noheader 2>/dev/null | grep -c . )"
fi
"#;

/// The GPU tools spacedeck can query, and the tools it can only detect.
///
/// The design says the probe set is a per-capability table so other vendors slot in
/// without touching the sampler. This is that table. A vendor with `readable =
/// false` is *detected* — the operator is warned that its GPUs will not appear
/// — rather than quietly treated as absent, which is what a host with an AMD
/// card looked like before this existed.
pub const GPU_PROBES: &[(&str, bool)] = &[("nvidia", true), ("rocm", false), ("xpu", false)];

/// Whether the sampler can read a detected GPU tool's output.
#[must_use]
pub fn gpu_tool_is_readable(tool: &str) -> bool {
    GPU_PROBES
        .iter()
        .find(|(name, _)| *name == tool)
        .is_some_and(|(_, readable)| *readable)
}

/// One GPU's state.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpuSample {
    /// Index as the driver reports it.
    pub index: u32,
    /// Marketing name.
    pub name: String,
    /// Total memory, in mebibytes.
    ///
    /// Absent when the driver does not report one. A unified-memory part —
    /// the GB10 in a DGX Spark, a Jetson — answers `[N/A]` for both memory
    /// figures because the GPU has no memory of its own to count; it is still
    /// a GPU, and `mem_total_kb` on the host is the pool it draws from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_total_mb: Option<u64>,
    /// Used memory, in mebibytes; absent under the same condition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_used_mb: Option<u64>,
    /// Utilisation percentage.
    pub utilization_pct: u32,
    /// Temperature in degrees Celsius.
    pub temperature_c: u32,
}

impl GpuSample {
    /// Parses one `nvidia-smi --format=csv,noheader,nounits` row.
    fn parse(row: &str) -> Option<Self> {
        let cells: Vec<&str> = row.split(',').map(str::trim).collect();
        if cells.len() < 6 {
            return None;
        }
        Some(Self {
            index: cells[0].parse().ok()?,
            name: cells[1].to_owned(),
            memory_total_mb: cells[2].parse().ok(),
            memory_used_mb: cells[3].parse().ok(),
            utilization_pct: cells[4].parse().unwrap_or(0),
            temperature_c: cells[5].parse().unwrap_or(0),
        })
    }
}

/// One host's telemetry at one moment.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HostSample {
    /// Inventory name.
    pub host: String,
    /// Whether the host answered.
    pub reachable: bool,
    /// Seconds since boot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime_s: Option<u64>,
    /// One, five and fifteen minute load averages.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub load: Option<[f64; 3]>,
    /// Total memory in kibibytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_total_kb: Option<u64>,
    /// Available memory in kibibytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_available_kb: Option<u64>,
    /// Total size of the filesystem holding `$HOME`, in kibibytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_total_kb: Option<u64>,
    /// Free space on that filesystem, in kibibytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_available_kb: Option<u64>,
    /// GPUs, empty on a host that has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<GpuSample>,
    /// How many compute processes the GPUs are carrying.
    ///
    /// Includes processes spacedeck did not start, which is the point: a slot
    /// that looks free to the scheduler may be occupied by a colleague.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub gpu_processes: usize,
    /// Configured schedulable capacity, carried through for the table.
    pub slots: u32,
    /// Why the host did not answer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Age of this sample in milliseconds, zero when freshly probed.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub age_ms: u64,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

impl HostSample {
    /// Parses the probe's output for one host.
    #[must_use]
    pub fn parse(host: &Host, stdout: &str) -> Self {
        let mut sample = Self {
            host: host.name.clone(),
            reachable: true,
            slots: host.slots,
            ..Self::default()
        };
        for line in stdout.lines() {
            let Some((key, value)) = line.split_once('=') else {
                continue;
            };
            match key.trim() {
                "uptime" => {
                    sample.uptime_s = value
                        .trim()
                        .split('.')
                        .next()
                        .and_then(|whole| whole.parse().ok());
                }
                "load" => {
                    let parts: Vec<f64> = value
                        .split_whitespace()
                        .filter_map(|p| p.parse().ok())
                        .collect();
                    if let [one, five, fifteen] = parts[..] {
                        sample.load = Some([one, five, fifteen]);
                    }
                }
                "mem_total" => sample.mem_total_kb = value.trim().parse().ok(),
                "mem_avail" => sample.mem_available_kb = value.trim().parse().ok(),
                "disk_total" => sample.disk_total_kb = value.trim().parse().ok(),
                "disk_avail" => sample.disk_available_kb = value.trim().parse().ok(),
                "gpu" => {
                    if let Some(gpu) = GpuSample::parse(value) {
                        sample.gpus.push(gpu);
                    }
                }
                "gpu_procs" => sample.gpu_processes = value.trim().parse().unwrap_or(0),
                _ => {}
            }
        }
        sample
    }

    /// Builds an unreachable sample.
    #[must_use]
    pub fn unreachable(host: &Host, error: String) -> Self {
        Self {
            host: host.name.clone(),
            reachable: false,
            slots: host.slots,
            error: Some(error),
            ..Self::default()
        }
    }

    /// Memory in use, as a percentage, when both figures are known.
    #[must_use]
    pub fn memory_used_pct(&self) -> Option<u32> {
        let (total, available) = (self.mem_total_kb?, self.mem_available_kb?);
        if total == 0 {
            return None;
        }
        u32::try_from(((total - available) * 100) / total).ok()
    }

    /// Whether this host looks like a placement candidate right now.
    ///
    /// Deliberately shallow: it reflects what telemetry can see, and telemetry
    /// cannot see a slot lease. Real placement reads occupancy from the target;
    /// this is the human-facing "where is there room" view.
    #[must_use]
    pub fn looks_free(&self) -> bool {
        if !self.reachable {
            return false;
        }
        if self.gpus.is_empty() {
            // A GPU-less host is judged on load against its own slot count.
            return self
                .load
                .is_none_or(|l| l[0] < f64::from(self.slots).max(1.0));
        }
        self.gpu_processes == 0
    }
}

/// A cached, TTL-bounded view of the fleet.
#[cfg(feature = "system")]
///
/// N viewers cost one probe stream: the cache is what makes a TUI, an MCP
/// subscription and a `--watch` share work rather than multiply it.
#[derive(Debug)]
pub struct Sampler {
    ttl: Duration,
    cache: Mutex<HashMap<String, (Instant, HostSample)>>,
    /// Where fresh samples are kept after they have been served, when a ring
    /// was attached. A cached answer is not recorded again: the ring is a
    /// record of probes, not of reads.
    ring: Option<crate::ring::Ring>,
}

#[cfg(feature = "system")]
impl Sampler {
    /// Creates a sampler with the given cache lifetime.
    #[must_use]
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            cache: Mutex::new(HashMap::new()),
            ring: None,
        }
    }

    /// Keeps every fresh sample in `ring`, and the sweep summary beside it.
    ///
    /// A write that fails is not reported: the sample was taken and served,
    /// and a full disk under the state directory is not a reason to call the
    /// host unreachable.
    #[must_use]
    pub fn with_ring(mut self, ring: Option<crate::ring::Ring>) -> Self {
        self.ring = ring;
        self
    }

    /// The attached ring, for readers that want the history behind a sample.
    #[must_use]
    pub fn ring(&self) -> Option<&crate::ring::Ring> {
        self.ring.as_ref()
    }

    /// Samples every host, serving any entry younger than the TTL from cache.
    ///
    /// The result is in the order the hosts were given, whatever order they
    /// answered in, because a caller that renders a table or a JSON array
    /// wants the fleet's order rather than the network's.
    pub async fn sample(
        &self,
        transport: &dyn Transport,
        hosts: &[Host],
        max_concurrent: usize,
    ) -> Vec<HostSample> {
        self.sample_each(transport, hosts, max_concurrent, |_| {})
            .await
    }

    /// Samples every host, calling `each` the moment a host answers.
    ///
    /// A sweep takes as long as its slowest host, and the slowest host on a
    /// fleet with a machine down is that machine: it costs the whole of
    /// `connect_timeout` while every other host has already replied. Waiting
    /// for it before showing anything is what makes an otherwise
    /// half-second command feel like a second and a half — the answer was
    /// there, and it was being withheld.
    ///
    /// So `each` fires in completion order, which is deliberately not the
    /// order of the returned vector: the callback is for a person watching a
    /// terminal, where the fastest host first is the useful order, and the
    /// vector is for anything that has to be deterministic.
    pub async fn sample_each(
        &self,
        transport: &dyn Transport,
        hosts: &[Host],
        max_concurrent: usize,
        mut each: impl FnMut(&HostSample),
    ) -> Vec<HostSample> {
        use std::sync::Arc;

        use futures::stream::StreamExt as _;
        use tokio::sync::Semaphore;

        let permits = Arc::new(Semaphore::new(max_concurrent.max(1)));
        let wire = WireCommand::default();
        let command = wire.render(SAMPLE_SCRIPT);

        let tasks = hosts.iter().enumerate().map(|(index, host)| {
            let permits = Arc::clone(&permits);
            let command = command.clone();
            async move {
                if let Some(cached) = self.cached(&host.name) {
                    return (index, cached);
                }
                let _permit = permits.acquire().await;
                let sample = match transport.exec(host, &command, None).await {
                    Ok(out) => HostSample::parse(host, &out.stdout),
                    Err(e) => HostSample::unreachable(host, e.to_string()),
                };
                self.store(&sample);
                if let Some(ring) = &self.ring {
                    let _ = ring.record(&sample);
                }
                (index, sample)
            }
        });

        // `FuturesUnordered` rather than `join_all`, which is the whole point:
        // it yields each future as it finishes instead of after the last one.
        // The index rides along so the vector can be put back into the order
        // the caller gave, which `join_all` used to provide for free.
        let mut running: futures::stream::FuturesUnordered<_> = tasks.collect();
        let mut done: Vec<Option<HostSample>> = (0..hosts.len()).map(|_| None).collect();
        while let Some((index, sample)) = running.next().await {
            each(&sample);
            done[index] = Some(sample);
        }
        let samples: Vec<HostSample> = done.into_iter().flatten().collect();
        if let Some(ring) = &self.ring {
            let summary = crate::ring::SweepSummary::of(&samples, crate::ring::now_unix_ms());
            let _ = ring.write_summary(&summary);
        }
        samples
    }

    fn cached(&self, host: &str) -> Option<HostSample> {
        let cache = self.cache.lock().ok()?;
        let (at, sample) = cache.get(host)?;
        let age = at.elapsed();
        if age > self.ttl {
            return None;
        }
        let mut sample = sample.clone();
        sample.age_ms = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
        Some(sample)
    }

    fn store(&self, sample: &HostSample) {
        if let Ok(mut cache) = self.cache.lock() {
            cache.insert(sample.host.clone(), (Instant::now(), sample.clone()));
        }
    }

    /// Drops every cached entry, so the next sample is a fresh probe.
    pub fn invalidate(&self) {
        if let Ok(mut cache) = self.cache.lock() {
            cache.clear();
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    #[cfg(feature = "system")]
    use crate::transport::LocalTransport;

    fn host(name: &str, slots: u32, gpus: u32) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus,
            slots,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    const GPU_HOST: &str = "\
uptime=2154359.42
load=9.79 7.80 7.14
mem_total=65520348
mem_avail=45952156
disk_total=1967357936
disk_avail=58432376
gpu=0, NVIDIA GeForce RTX 4090, 24564, 7242, 38, 52
gpu_procs=1
";

    #[test]
    fn a_sample_reads_every_field_the_probe_emits() {
        let s = HostSample::parse(&host("edge", 1, 1), GPU_HOST);
        assert!(s.reachable);
        assert_eq!(s.uptime_s, Some(2_154_359));
        assert_eq!(s.load, Some([9.79, 7.80, 7.14]));
        assert_eq!(s.mem_total_kb, Some(65_520_348));
        assert_eq!(s.disk_available_kb, Some(58_432_376));
        assert_eq!(s.gpu_processes, 1);
    }

    #[test]
    fn a_gpu_row_parses_into_its_fields() {
        let s = HostSample::parse(&host("edge", 1, 1), GPU_HOST);
        assert_eq!(s.gpus.len(), 1);
        let gpu = &s.gpus[0];
        assert_eq!(gpu.index, 0);
        assert_eq!(gpu.name, "NVIDIA GeForce RTX 4090");
        assert_eq!(gpu.memory_total_mb, Some(24_564));
        assert_eq!(gpu.memory_used_mb, Some(7_242));
        assert_eq!(gpu.utilization_pct, 38);
        assert_eq!(gpu.temperature_c, 52);
    }

    #[test]
    fn a_unified_memory_gpu_with_no_memory_figures_is_still_a_gpu() {
        // What a DGX Spark's GB10 answers: the memory cells read `[N/A]`
        // because the part shares the host's memory. Before this test the
        // row failed to parse and ten Queues showed no GPU at all.
        let text = "uptime=1
gpu=0, NVIDIA GB10, [N/A], [N/A], 0, 28
gpu_procs=0
";
        let s = HostSample::parse(&host("queue1", 1, 1), text);
        assert_eq!(s.gpus.len(), 1);
        let gpu = &s.gpus[0];
        assert_eq!(gpu.name, "NVIDIA GB10");
        assert_eq!(gpu.memory_total_mb, None);
        assert_eq!(gpu.memory_used_mb, None);
        assert_eq!(gpu.temperature_c, 28);
        let json = serde_json::to_value(gpu).unwrap();
        assert!(json.get("memory_total_mb").is_none(), "{json}");
        assert!(json.get("memory_used_mb").is_none(), "{json}");
    }

    #[test]
    fn a_gpu_less_host_simply_has_no_gpu_section() {
        let text = "uptime=100\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=50\n";
        let s = HostSample::parse(&host("nas", 2, 0), text);
        assert!(s.gpus.is_empty());
        assert!(s.reachable);
        assert_eq!(s.slots, 2);
    }

    #[test]
    fn a_partial_answer_yields_a_partial_sample_rather_than_a_failure() {
        let s = HostSample::parse(&host("bsd", 1, 0), "uptime=42\n");
        assert!(s.reachable);
        assert_eq!(s.uptime_s, Some(42));
        assert!(s.load.is_none());
        assert!(s.mem_total_kb.is_none());
    }

    #[test]
    fn memory_use_is_computed_only_when_both_figures_are_known() {
        let s = HostSample::parse(&host("edge", 1, 1), GPU_HOST);
        assert_eq!(s.memory_used_pct(), Some(29));
        let partial = HostSample::parse(&host("x", 1, 0), "mem_total=100\n");
        assert_eq!(partial.memory_used_pct(), None);
    }

    #[test]
    fn a_gpu_carrying_a_foreign_process_does_not_look_free() {
        let busy = HostSample::parse(&host("edge", 1, 1), GPU_HOST);
        assert!(!busy.looks_free());

        let idle = HostSample::parse(
            &host("edge", 1, 1),
            "gpu=0, RTX 4090, 24564, 12, 0, 30\ngpu_procs=0\n",
        );
        assert!(idle.looks_free());
    }

    #[test]
    fn an_unreachable_host_is_a_fact_in_the_table_not_an_error() {
        let s = HostSample::unreachable(&host("ghost", 1, 0), "timed out".to_owned());
        assert!(!s.reachable);
        assert!(!s.looks_free());
        assert_eq!(s.error.as_deref(), Some("timed out"));
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn the_sample_script_runs_and_answers_on_this_machine() {
        let sampler = Sampler::new(Duration::from_secs(5));
        let hosts = [host("local", 1, 0)];
        let taken = sampler.sample(&LocalTransport::new(), &hosts, 4).await;
        assert_eq!(taken.len(), 1);
        assert!(taken[0].reachable);
        // Any Linux machine answers at least this much.
        assert!(taken[0].uptime_s.is_some() || taken[0].load.is_some());
    }

    #[cfg(feature = "system")]
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn streaming_reports_as_hosts_answer_without_reordering_the_result() {
        // The two orders are deliberately different things: the callback is
        // for a person watching a terminal and fires as each host lands, while
        // the returned vector is what `--json` renders and has to stay in the
        // fleet's order however the network behaved.
        let sampler = Sampler::new(Duration::from_millis(0));
        let hosts = [host("gamma", 1, 0), host("alpha", 1, 0), host("beta", 1, 0)];
        let mut seen = Vec::new();
        let taken = sampler
            .sample_each(&LocalTransport::new(), &hosts, 4, |sample| {
                seen.push(sample.host.clone());
            })
            .await;

        let returned: Vec<&str> = taken.iter().map(|s| s.host.as_str()).collect();
        assert_eq!(returned, ["gamma", "alpha", "beta"], "{returned:?}");
        // Every host is reported exactly once, whatever order they arrived in.
        seen.sort();
        assert_eq!(seen, ["alpha", "beta", "gamma"], "{seen:?}");
    }

    #[tokio::test]
    async fn a_second_look_inside_the_ttl_is_served_from_cache() {
        let sampler = Sampler::new(Duration::from_secs(60));
        let hosts = [host("local", 1, 0)];
        let transport = LocalTransport::new();
        let first = sampler.sample(&transport, &hosts, 4).await;
        assert_eq!(first[0].age_ms, 0, "a fresh probe has no age");

        let second = sampler.sample(&transport, &hosts, 4).await;
        assert!(
            second[0].age_ms > 0 || second[0] == first[0],
            "the second look should have come from the cache"
        );

        sampler.invalidate();
        let third = sampler.sample(&transport, &hosts, 4).await;
        assert_eq!(third[0].age_ms, 0, "invalidate must force a fresh probe");
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn an_expired_entry_is_probed_again() {
        let sampler = Sampler::new(Duration::from_millis(1));
        let hosts = [host("local", 1, 0)];
        let transport = LocalTransport::new();
        let _ = sampler.sample(&transport, &hosts, 4).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        let again = sampler.sample(&transport, &hosts, 4).await;
        assert_eq!(again[0].age_ms, 0);
    }
}
