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
use std::sync::{Arc, Mutex};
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
  nvidia-smi --query-gpu=index,name,memory.total,memory.used,utilization.gpu,temperature.gpu,uuid --format=csv,noheader,nounits 2>/dev/null | sed 's/^/gpu=/'
  # The compute processes, and then one `ps` for every pid at once. Who holds a
  # card is the question `strict_gpu` answers mechanically and nobody could ask
  # by name; the driver knows the pid and the memory, and only the host
  # knows whose process it is.
  apps=$(nvidia-smi --query-compute-apps=gpu_uuid,pid,used_gpu_memory,process_name --format=csv,noheader,nounits 2>/dev/null)
  echo "gpu_procs=$(printf '%s' "$apps" | grep -c .)"
  pids=$(printf '%s\n' "$apps" | awk -F, 'NF>1 {gsub(/ /,"",$2); if ($2 != "") print $2}' | tr '\n' ',' | sed 's/,$//')
  if [ -n "$pids" ]; then
    owners=$(ps -o pid=,user= -p "$pids" 2>/dev/null | awk '{print $1"="$2}')
    printf '%s\n' "$apps" | while IFS= read -r row; do
      [ -n "$row" ] || continue
      pid=$(printf '%s' "$row" | awk -F, '{gsub(/ /,"",$2); print $2}')
      who=$(printf '%s\n' "$owners" | awk -F= -v p="$pid" '$1 == p {print $2}')
      echo "gpu_proc=$row, $who"
    done
  fi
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
    /// The driver's own identifier for this card.
    ///
    /// Carried because it is the only thing that ties a compute process to a
    /// card: `--query-compute-apps` reports the GPU's UUID and not its index,
    /// and a host with two cards would otherwise attribute every process to
    /// whichever one sorted first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uuid: Option<String>,
}

/// One compute process holding a GPU.
///
/// Includes processes spacedeck did not start, which is the whole point: on a
/// shared machine the question before submitting is "whose job is that, and
/// how much memory does it hold". `gpu_processes` counted them;
/// this says who.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpuProcess {
    /// Index of the card it is on, where the UUID matched one this sample saw.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<u32>,
    /// Process id on that host.
    pub pid: u32,
    /// The user the process belongs to, where `ps` could say.
    ///
    /// Absent rather than guessed: a process owned by another user is exactly
    /// the case this exists for, and `ps` on a locked-down host may refuse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// The process name the driver reports, which is a path on most systems.
    pub command: String,
    /// GPU memory it holds, in mebibytes, where the driver said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_mb: Option<u64>,
}

impl GpuProcess {
    /// Parses one `gpu_proc=` row: `uuid, pid, used_memory, name, user`.
    ///
    /// The user is appended by the probe rather than reported by the driver,
    /// so it is the one field that may be an empty cell — and a missing one is
    /// `None`, not `""`.
    ///
    /// The user is read from the *last* cell and the command from everything
    /// between, because the probe appends the user after a row whose last
    /// driver field is a process path: a path with a comma in it would
    /// otherwise shift every field after it and report the user as part of the
    /// command.
    fn parse(row: &str) -> Option<(Option<String>, Self)> {
        let cells: Vec<&str> = row.split(',').map(str::trim).collect();
        if cells.len() < 4 {
            return None;
        }
        let uuid = (!cells[0].is_empty()).then(|| cells[0].to_owned());
        let (command, user) = if cells.len() > 4 {
            let last = cells.len() - 1;
            (
                cells[3..last].join(", "),
                (!cells[last].is_empty()).then(|| cells[last].to_owned()),
            )
        } else {
            (cells[3].to_owned(), None)
        };
        Some((
            uuid,
            Self {
                gpu: None,
                pid: cells[1].parse().ok()?,
                user,
                command,
                memory_mb: cells[2].parse().ok(),
            },
        ))
    }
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
            uuid: cells
                .get(6)
                .filter(|uuid| !uuid.is_empty())
                .map(|uuid| (*uuid).to_owned()),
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
    /// Who those processes belong to, where the host would say.
    ///
    /// Kept beside the count rather than replacing it: the count is what the
    /// scheduler reads, and it stays right on a host whose `ps` refused.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub processes: Vec<GpuProcess>,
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
        // The processes arrive with a card's UUID and are attached to an index
        // afterwards, because the driver reports them in a separate query and
        // the `gpu=` rows may not have been read yet when one arrives.
        let mut by_uuid: Vec<(Option<String>, GpuProcess)> = Vec::new();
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
                "gpu_proc" => {
                    if let Some((uuid, process)) = GpuProcess::parse(value) {
                        by_uuid.push((uuid, process));
                    }
                }
                _ => {}
            }
        }
        for (uuid, mut process) in by_uuid {
            process.gpu = uuid.and_then(|uuid| {
                sample
                    .gpus
                    .iter()
                    .find(|gpu| gpu.uuid.as_deref() == Some(uuid.as_str()))
                    .map(|gpu| gpu.index)
            });
            sample.processes.push(process);
        }
        // By card, then by pid: a table an operator reads down, and an order
        // that does not change between two samples of the same machine.
        sample.processes.sort_by_key(|p| (p.gpu, p.pid));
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
    /// One turnstile per host, so N viewers asking about the same host at the
    /// same moment cost one probe rather than N.
    ///
    /// The cache alone bounds the amplification by `period / ttl` and does not
    /// remove it: every sweep that starts while the first is still out on the
    /// wire misses the cache, because nothing has been stored yet. Three faces
    /// refreshing a fleet on their own timers is exactly that case
    /// (The architecture says one probe stream, and this is what makes the
    /// sentence true). The waiter re-reads the cache after its turn, so it
    /// takes the first probe's answer instead of taking its own.
    in_flight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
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
            in_flight: Mutex::new(HashMap::new()),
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
                // The turnstile is taken before the permit, so a second asker
                // waits on the first host's probe rather than on a slot it
                // would only use to repeat it.
                let turnstile = self.turnstile(&host.name);
                let _turn = turnstile.lock().await;
                if let Some(cached) = self.cached(&host.name) {
                    return (index, cached);
                }
                let _permit = permits.acquire().await;
                let sample = match transport.exec(host, &command, None).await {
                    Ok(out) => HostSample::parse(host, &out.stdout),
                    Err(e) => HostSample::unreachable(host, e.to_string()),
                };
                self.store(&sample);
                if let Some(ring) = self.ring.clone() {
                    // Off the async worker: the append may compact, and the
                    // state root can be a slow or networked `$HOME` —
                    // which is a stalled runtime thread rather than a slow
                    // write.
                    let recorded = sample.clone();
                    let _ = tokio::task::spawn_blocking(move || ring.record(&recorded)).await;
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
        if let Some(ring) = self.ring.clone() {
            let summary = crate::ring::SweepSummary::of(&samples, crate::ring::now_unix_ms());
            let _ = tokio::task::spawn_blocking(move || ring.write_summary(&summary)).await;
        }
        samples
    }

    /// The turnstile for one host, created on first use.
    ///
    /// Keyed by name and never removed: the key set is the inventory, which is
    /// bounded by the file the operator wrote.
    fn turnstile(&self, host: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut in_flight = match self.in_flight.lock() {
            Ok(map) => map,
            // A poisoned turnstile map is not a reason to refuse to sample:
            // the worst case is one duplicated probe.
            Err(poisoned) => poisoned.into_inner(),
        };
        Arc::clone(in_flight.entry(host.to_owned()).or_default())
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

    /// A shared machine with two cards and two foreign processes on them.
    ///
    /// Written as the probe emits it, `ps`'s answer already appended to each
    /// row. The second card has no process, and neither process is ours —
    /// which is the case `strict_gpu` refuses mechanically and nobody could
    /// ask about by name.
    const SHARED_HOST: &str = "\
mem_total=65520348
gpu=0, NVIDIA GeForce RTX 4090, 24564, 21000, 97, 71, GPU-aaaa
gpu=1, NVIDIA GeForce RTX 4090, 24564, 512, 3, 41, GPU-bbbb
gpu_procs=2
gpu_proc=GPU-aaaa, 31145, 18000, /usr/bin/python3, ada
gpu_proc=GPU-aaaa, 4021, 2400, /opt/conda/bin/python, kwame
";

    #[test]
    fn the_processes_holding_a_card_are_named_with_their_user_and_memory() {
        let s = HostSample::parse(&host("lab01", 2, 2), SHARED_HOST);
        assert_eq!(s.gpu_processes, 2, "the count stays what it was");
        assert_eq!(s.processes.len(), 2);
        // Attached to a card by the driver's UUID, not by position: card 1 has
        // nothing on it, and attributing either process to it would be a
        // confident wrong answer about where the memory went.
        assert!(s.processes.iter().all(|p| p.gpu == Some(0)));
        let first = &s.processes[0];
        assert_eq!(first.pid, 4021);
        assert_eq!(first.user.as_deref(), Some("kwame"));
        assert_eq!(first.command, "/opt/conda/bin/python");
        assert_eq!(first.memory_mb, Some(2400));
        assert_eq!(s.processes[1].user.as_deref(), Some("ada"));
        assert_eq!(s.gpus[1].uuid.as_deref(), Some("GPU-bbbb"));
    }

    #[test]
    fn a_process_path_with_a_comma_in_it_keeps_its_owner() {
        // The probe appends the user after the driver's last field, so a comma
        // inside a process path shifts every cell after it. The user is read
        // from the end for that reason.
        let s = HostSample::parse(
            &host("lab01", 1, 1),
            "gpu=0, A100, 40536, 30000, 88, 60, GPU-cccc\ngpu_procs=1\n\
             gpu_proc=GPU-cccc, 991, 30000, /opt/weird, dir/python, ada\n",
        );
        assert_eq!(s.processes.len(), 1);
        assert_eq!(s.processes[0].command, "/opt/weird, dir/python");
        assert_eq!(s.processes[0].user.as_deref(), Some("ada"));
    }

    #[test]
    fn a_process_whose_owner_ps_would_not_say_is_still_reported() {
        // A locked-down host answers `ps` with nothing for another user's pid.
        // The process is the fact that matters; the missing name is absent
        // rather than filled in with a guess.
        let s = HostSample::parse(
            &host("lab01", 1, 1),
            "gpu=0, A100, 40536, 30000, 88, 60, GPU-cccc\ngpu_procs=1\ngpu_proc=GPU-cccc, 991, 30000, python, \n",
        );
        assert_eq!(s.processes.len(), 1);
        assert_eq!(s.processes[0].user, None);
        assert_eq!(s.processes[0].memory_mb, Some(30_000));
    }

    #[test]
    fn a_host_without_nvidia_smi_samples_exactly_as_it_did() {
        // The GPU section is capability-gated, and this is the check
        // that adding a process query did not put a key on a host that has no
        // GPU to run the query on.
        let s = HostSample::parse(&host("vps1", 1, 0), "uptime=100\nmem_total=2048\n");
        assert!(s.gpus.is_empty());
        assert_eq!(s.gpu_processes, 0);
        assert!(s.processes.is_empty());
        let json = serde_json::to_string(&s).unwrap();
        assert!(!json.contains("processes"), "{json}");
        assert!(!json.contains("gpu"), "{json}");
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

    /// A transport that counts probes and takes long enough to overlap.
    #[cfg(feature = "system")]
    #[derive(Debug, Default)]
    struct CountingTransport {
        probes: std::sync::atomic::AtomicUsize,
    }

    #[cfg(feature = "system")]
    impl crate::transport::Transport for CountingTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> futures::future::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                self.probes
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(60)).await;
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "uptime_s=1\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn two_sweeps_that_overlap_cost_one_probe_per_host() {
        // The amplification the cache does not remove: a second sweep that
        // starts while the first is still on the wire finds nothing stored,
        // because nothing has been stored yet. Three faces on three timers is
        // exactly this case, and the architecture promises one probe
        // stream.
        let sampler = Sampler::new(Duration::from_secs(60));
        let transport = CountingTransport::default();
        let hosts = [host("alpha", 1, 0), host("beta", 1, 0)];
        let (first, second) = tokio::join!(
            sampler.sample(&transport, &hosts, 4),
            sampler.sample(&transport, &hosts, 4)
        );
        assert_eq!(first.len(), 2);
        assert_eq!(second.len(), 2);
        assert_eq!(
            transport.probes.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "two hosts, two probes, however many faces asked"
        );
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
