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
use std::sync::Arc;
#[cfg(feature = "system")]
use std::sync::Mutex;
#[cfg(feature = "system")]
use std::time::Duration;
#[cfg(feature = "system")]
use std::time::Instant;

use serde::{Deserialize, Serialize};

#[cfg(feature = "system")]
use crate::capability;
use crate::capability::JobSupport;
use crate::inventory::Host;
#[cfg(feature = "system")]
use crate::recovery;
use crate::recovery::CapacityPolicy;
#[cfg(feature = "system")]
use crate::recovery::GpuRecovery;
#[cfg(feature = "system")]
use crate::ring;
#[cfg(feature = "system")]
use crate::ring::Ring;
#[cfg(feature = "system")]
use crate::ring::SweepSummary;
#[cfg(feature = "system")]
use crate::transport::Transport;
#[cfg(feature = "system")]
use futures::stream::FuturesUnordered;
use std::fmt::{Display, Formatter};
use std::{fmt, time};
#[cfg(feature = "system")]
use tokio::sync;
#[cfg(feature = "system")]
use tokio::sync::OwnedMutexGuard;
#[cfg(feature = "system")]
use tokio::sync::Semaphore;
#[cfg(feature = "system")]
use tokio::task;
#[cfg(feature = "system")]
use tokio::time as tokio_time;

/// The telemetry probe, as POSIX `sh`.
///
/// Emits `key=value` lines. Every read is guarded, so a host missing `/proc`
/// answers with fewer keys instead of failing — the sample is then partial and
/// says so, which is more useful than an error.
pub const SAMPLE_SCRIPT: &str = r#"
echo "uptime=$(cut -d' ' -f1 /proc/uptime 2>/dev/null)"
echo "load=$(cut -d' ' -f1-3 /proc/loadavg 2>/dev/null)"
awk '/^MemTotal:/{print "mem_total="$2} /^MemAvailable:/{print "mem_avail="$2}' /proc/meminfo 2>/dev/null
echo "probe_user=$(id -un 2>/dev/null)"
if command -v who >/dev/null 2>&1; then
  if sessions=$(LC_ALL=C who -u 2>/dev/null); then
    # The idle column sits just before the PID, which is the last purely numeric
    # field: `who -u` prints the login time as `Sep 16 10:02` under LC_ALL=C and
    # as `2026-09-16 10:02` elsewhere, so a fixed column number reads the time.
    printf '%s\n' "$sessions" | awk '
      NF == 0 { next }
      { p = 0; for (i = NF; i >= 4; i--) if ($i ~ /^[0-9]+$/) { p = i; break } }
      p >= 5 { print "session=" $1 "," $2 "," $(p - 1); next }
      { print "sessions_error=malformed who output" }'
  else
    echo "sessions_error=who failed"
  fi
else
  echo "sessions_error=who unavailable"
fi
df -P -k "$HOME" 2>/dev/null | tail -1 | awk '{print "disk_total="$2; print "disk_avail="$4}'
# One vendor per branch, and the branches are a table rather than a chain of
# special cases: adding rocm-smi or xpu-smi is a `GPU_PROBES` entry plus its
# lines here, not a change to the sampler or the parser. Both emit the same
# `gpu=index, name, total, used, util, temp` shape, so the parser never learns
# what made a line.
# A GPU tool is the one read here that can block for ever — a faulted driver
# hangs `nvidia-smi` in the kernel — so it runs under `timeout` when a deadline
# was set (`sample_script`; unset, it is 0) and the target's `timeout` takes
# the plain `timeout N cmd` spelling. That is probed by running it once, not by
# `command -v`: BusyBox before 1.30 only accepts `timeout -t N`, and the
# numeric spelling there exits without running the tool, which read as a host
# with no GPUs. `-k` adds a KILL after a grace for a tool that ignores TERM,
# only where it is understood. Probed here, at top level, because `gpu_tool`
# runs in pipelines and command substitutions whose assignments do not survive.
gpu_timeout=
if [ "${gpu_deadline:-0}" -gt 0 ] && command -v nvidia-smi >/dev/null 2>&1; then
  if timeout 1 true >/dev/null 2>&1; then
    if timeout -k 1 1 true >/dev/null 2>&1; then
      gpu_timeout=kill
    else
      gpu_timeout=plain
    fi
  fi
fi
gpu_tool() {
  case "$gpu_timeout" in
    kill) timeout -k 5 "$gpu_deadline" "$@" ;;
    plain) timeout "$gpu_deadline" "$@" ;;
    *) "$@" ;;
  esac
}
if command -v nvidia-smi >/dev/null 2>&1; then
  # Captured before it is prefixed: piped straight into `sed`, a query that
  # failed or timed out listed no cards and exited 0, which reads as a host
  # without GPUs and so as free.
  if cards=$(gpu_tool nvidia-smi --query-gpu=index,name,memory.total,memory.used,utilization.gpu,temperature.gpu,uuid --format=csv,noheader,nounits 2>/dev/null); then
    [ -z "$cards" ] || printf '%s\n' "$cards" | sed 's/^/gpu=/'
  else
    echo "gpu_inventory=failed"
  fi
  # The compute processes, and then one `ps` for every pid at once. Who holds a
  # card is the question `strict_gpu` answers mechanically and nobody could ask
  # by name; the driver knows the pid and the memory, and only the host
  # knows whose process it is.
  # A query that fails says nothing about the cards; an empty answer would
  # read as idle ones.
  if apps=$(gpu_tool nvidia-smi --query-compute-apps=gpu_uuid,pid,used_gpu_memory,process_name --format=csv,noheader,nounits 2>/dev/null); then
    echo "gpu_procs=$(printf '%s' "$apps" | grep -c .)"
  else
    echo "gpu_procs=failed"
    apps=
  fi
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

/// How long a telemetry probe may take by default before its host is reported
/// unreachable. The source of `defaults.telemetry_timeout`'s default.
///
/// Sixty seconds so that the dial and key exchange of a cold connection
/// through a `ProxyJump` bastion with the default connect and handshake bounds
/// (50 s) fit, and a default configuration with a jump host is not warned
/// about by `config check`; a wedged probe is still reported within a minute.
pub const DEFAULT_PROBE_DEADLINE: time::Duration = time::Duration::from_secs(60);

/// Maximum number of synchronous filesystem operations admitted to the
/// blocking pool by default.
#[cfg(feature = "system")]
pub const DEFAULT_BLOCKING_READS: usize = 32;

/// Shared admission for synchronous filesystem work started from async code.
///
/// `spawn_blocking` moves a closure off the runtime worker, but its submission
/// queue is otherwise unbounded. Every owner of a sampler or a local state
/// reader should share one of these so ring writes, history reads and plan
/// scans consume the same finite budget. The permit lives in the blocking
/// closure after dispatch; dropping the caller future therefore cannot return
/// a slot while detached work still uses it.
#[cfg(feature = "system")]
#[derive(Debug, Clone)]
pub struct BlockingAdmission {
    permits: Arc<Semaphore>,
}

#[cfg(feature = "system")]
impl BlockingAdmission {
    /// Creates an admission gate with `limit` permits. Zero is treated as one
    /// so a malformed configuration cannot make all progress impossible.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(limit.max(1))),
        }
    }

    /// Runs synchronous work on Tokio's blocking pool when a permit is free.
    ///
    /// A full gate is reported immediately rather than queued. Once a closure
    /// is dispatched, its permit is owned by that closure until it returns,
    /// including when the async caller is cancelled and drops its join handle.
    ///
    /// # Errors
    ///
    /// Returns an admission message when the finite budget is full, or the
    /// join error when the blocking task panics or the runtime shuts down.
    pub async fn run<T, F>(&self, operation: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let permit = Arc::clone(&self.permits)
            .try_acquire_owned()
            .map_err(|_| "blocking read admission is full".to_owned())?;
        task::spawn_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await
        .map_err(|error| error.to_string())
    }

    /// Returns the number of permits not held by dispatched blocking work.
    #[must_use]
    pub fn available(&self) -> usize {
        self.permits.available_permits()
    }
}

/// Whether the driver supplied usable memory measurements for this GPU.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GpuMemoryStatus {
    /// Both memory cells were numeric.
    Supported,
    /// Both memory cells were the driver's exact `[N/A]` marker.
    Unsupported,
    /// The memory cells did not prove either supported or unsupported memory.
    Unknown,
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
    /// Absent when the driver does not report a valid numeric value; consult
    /// [`Self::memory_status`] to distinguish unsupported from unknown.
    /// A unified-memory part — the GB10 in a DGX Spark, a Jetson — answers
    /// `[N/A]` for both memory
    /// figures because the GPU has no memory of its own to count; it is still
    /// a GPU, and `mem_total_kb` on the host is the pool it draws from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_total_mb: Option<u64>,
    /// Used memory, in mebibytes; absent under the same condition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_used_mb: Option<u64>,
    /// Whether the two memory cells were supported, unsupported or unknown.
    ///
    /// This is optional so responses written before that change remain readable.
    /// Call [`Self::memory_status`] when consuming a sample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<GpuMemoryStatus>,
    /// Utilisation percentage; zero when [`Self::utilization_unknown`].
    pub utilization_pct: u32,
    /// Whether the driver reported no utilisation figure.
    ///
    /// A MIG-enabled card answers `[N/A]`. Such a card is not idle for want of
    /// a number, and the figure beside this flag is a placeholder.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub utilization_unknown: bool,
    /// Temperature in degrees Celsius; zero when
    /// [`Self::temperature_unknown`].
    pub temperature_c: u32,
    /// Whether the driver reported no temperature figure.
    ///
    /// Such a card is not the coolest for want of a number, and the
    /// figure beside this flag is a placeholder.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub temperature_unknown: bool,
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
        let memory_total_mb = cells[2].parse().ok();
        let memory_used_mb = cells[3].parse().ok();
        let memory = Some(match (memory_total_mb, memory_used_mb) {
            (Some(_), Some(_)) => GpuMemoryStatus::Supported,
            _ if cells[2] == "[N/A]" && cells[3] == "[N/A]" => GpuMemoryStatus::Unsupported,
            _ => GpuMemoryStatus::Unknown,
        });
        let utilization = cells[4].parse().ok();
        let temperature = cells[5].parse().ok();
        Some(Self {
            index: cells[0].parse().ok()?,
            name: cells[1].to_owned(),
            memory_total_mb,
            memory_used_mb,
            memory,
            utilization_pct: utilization.unwrap_or(0),
            utilization_unknown: utilization.is_none(),
            temperature_c: temperature.unwrap_or(0),
            temperature_unknown: temperature.is_none(),
            uuid: cells
                .get(6)
                .filter(|uuid| !uuid.is_empty())
                .map(|uuid| (*uuid).to_owned()),
        })
    }

    /// Returns the memory availability classification for this sample.
    ///
    /// Older wire responses omit [`Self::memory`], so two numeric memory
    /// fields are the only legacy evidence that proves support. An explicit
    /// `supported` value is still checked against those fields so a malformed
    /// response cannot claim support without both figures.
    #[must_use]
    pub fn memory_status(&self) -> GpuMemoryStatus {
        match self.memory {
            Some(GpuMemoryStatus::Supported) | None
                if self.memory_total_mb.is_some() && self.memory_used_mb.is_some() =>
            {
                GpuMemoryStatus::Supported
            }
            Some(GpuMemoryStatus::Supported) | None => GpuMemoryStatus::Unknown,
            Some(status) => status,
        }
    }
}

/// Idle age reported by `who -u` for an interactive session.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SessionIdle {
    /// Activity within the last minute.
    Active,
    /// Whole idle minutes.
    Minutes(u32),
    /// More than 24 hours idle.
    Old,
    /// Missing or unrecognized idle evidence.
    Unknown,
}

impl SessionIdle {
    /// Whether this evidence meets the idle threshold; `old` meets any threshold.
    #[must_use]
    pub fn at_least_hours(&self, hours: u32) -> bool {
        match self {
            Self::Old => true,
            Self::Minutes(minutes) => u64::from(*minutes) >= u64::from(hours) * 60,
            Self::Active | Self::Unknown => false,
        }
    }

    fn parse(raw: &str) -> Self {
        match raw {
            "." => Self::Active,
            "old" => Self::Old,
            _ => raw
                .split_once(':')
                .and_then(|(hours, minutes)| {
                    if hours.is_empty()
                        || minutes.len() != 2
                        || !hours
                            .bytes()
                            .chain(minutes.bytes())
                            .all(|b| b.is_ascii_digit())
                    {
                        return None;
                    }
                    let minutes = minutes.parse::<u32>().ok().filter(|m| *m < 60)?;
                    hours
                        .parse::<u32>()
                        .ok()?
                        .checked_mul(60)?
                        .checked_add(minutes)
                })
                .map_or(Self::Unknown, Self::Minutes),
        }
    }
}

impl Display for SessionIdle {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Active => f.write_str("."),
            Self::Minutes(minutes) => write!(f, "{:02}:{:02}", minutes / 60, minutes % 60),
            Self::Old => f.write_str("old"),
            Self::Unknown => f.write_str("unknown"),
        }
    }
}

/// One interactive session reported by the host.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSample {
    /// Login user.
    pub user: String,
    /// Terminal line, such as pts/1.
    pub line: String,
    /// Reported idle age.
    pub idle: SessionIdle,
}

/// Space on the filesystem holding one path a placement needs.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskPathSample {
    /// The path as the manifest or inventory names it (`~` is the target
    /// account's home).
    pub path: String,
    /// Total size of its filesystem, in kibibytes.
    pub total_kb: u64,
    /// Free space on its filesystem, in kibibytes.
    pub available_kb: u64,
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
    /// The filesystems a placement round measured for a manifest's job
    /// working directory and the host's state root. Empty outside a
    /// placement round that needs them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disk_paths: Vec<DiskPathSample>,
    /// Required paths whose filesystem could not be measured.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disk_path_errors: Vec<String>,
    /// Account executing the probe; absent in legacy samples.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_user: Option<String>,
    /// Interactive login sessions observed by `who -u`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<SessionSample>,
    /// Why session evidence is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions_error: Option<String>,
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
    /// Why the compute-process count is unknown, when the process query or
    /// the GPU inventory query failed.
    ///
    /// `gpu_processes` is then zero for want of an answer, not because the
    /// cards are idle, so such a host is never judged free.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_processes_error: Option<String>,
    /// Configured schedulable capacity, carried through for the table.
    pub slots: u32,
    /// Fresh GPU recovery policy for this sample, when one was observed.
    ///
    /// Ordinary telemetry is TTL-cached, but recovery is deliberately read on
    /// every sample so a card that changes health cannot leave a stale
    /// capacity answer behind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_policy: Option<Box<CapacityPolicy>>,
    /// Measured detached-job support, when the capability probe answered.
    ///
    /// This is intentionally separate from configured slots. A host can have
    /// capacity and still be unable to carry the supervised job recipe, while
    /// a probe that failed tells us neither supported nor unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_support: Option<JobSupport>,
    /// Why the capability probe could not answer, when it failed or timed out.
    ///
    /// Probe uncertainty does not rewrite telemetry reachability, its error,
    /// or configured slots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_support_error: Option<String>,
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
    /// The least free space among the filesystems a placement needs.
    ///
    /// The per-path figures when the round measured them, else the HOME
    /// filesystem's; `None` when a required path could not be measured or
    /// nothing was.
    #[must_use]
    pub fn required_disk_available_kb(&self) -> Option<u64> {
        if !self.disk_path_errors.is_empty() {
            return None;
        }
        self.disk_paths
            .iter()
            .map(|disk| disk.available_kb)
            .min()
            .or(self.disk_available_kb)
    }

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
                "probe_user" => {
                    sample.probe_user = (!value.trim().is_empty()).then(|| value.trim().to_owned());
                }
                "sessions_error" => sample.sessions_error = Some(value.trim().to_owned()),
                "session" => {
                    let fields: Vec<_> = value.split(',').map(str::trim).collect();
                    if let [user, line, idle] = fields.as_slice() {
                        if user.is_empty() || line.is_empty() {
                            sample.sessions_error = Some("malformed session telemetry".to_owned());
                        } else {
                            sample.sessions.push(SessionSample {
                                user: (*user).to_owned(),
                                line: (*line).to_owned(),
                                idle: SessionIdle::parse(idle),
                            });
                        }
                    } else {
                        sample.sessions_error = Some("malformed session telemetry".to_owned());
                    }
                }
                "gpu" => {
                    if let Some(gpu) = GpuSample::parse(value) {
                        sample.gpus.push(gpu);
                    }
                }
                // No inventory says nothing about the cards, so the host is
                // not judged GPU-less, and therefore free, for want of one.
                "gpu_inventory" => {
                    sample
                        .gpu_processes_error
                        .get_or_insert_with(|| "the GPU inventory query did not answer".to_owned());
                }
                "gpu_procs" => match value.trim().parse() {
                    Ok(count) => sample.gpu_processes = count,
                    Err(_) => {
                        sample.gpu_processes_error =
                            Some("the GPU compute-process query did not answer".to_owned());
                    }
                },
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
        // More available than total is a malformed or torn /proc/meminfo
        // read, not a percentage. Widening to u128 keeps `* 100` exact for
        // any u64 figure, so the result is at most 100.
        if total == 0 || available > total {
            return None;
        }
        let used = u128::from(total - available) * 100 / u128::from(total);
        u32::try_from(used).ok()
    }

    /// Whether this host looks like a placement candidate right now.
    ///
    /// Deliberately shallow: it reflects what telemetry can see, and telemetry
    /// cannot see a slot lease. Real placement reads occupancy from the target;
    /// this is the human-facing "where is there room" view.
    #[must_use]
    pub fn looks_free(&self) -> bool {
        // An unanswered process query is checked before the GPU-less path:
        // a host whose tool listed no cards and then failed is not known to
        // be GPU-less.
        if !self.reachable || self.gpu_processes_error.is_some() {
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
    cache: Mutex<CacheState>,
    /// Where fresh samples are kept after they have been served, when a ring
    /// was attached. A cached answer is not recorded again: the ring is a
    /// record of probes, not of reads.
    ring: Option<Ring>,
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
    in_flight: Mutex<HashMap<String, Arc<sync::Mutex<()>>>>,
    /// Shared admission for synchronous ring writes. Owners that also read
    /// local state can provide the same gate to keep one process-wide budget.
    blocking: BlockingAdmission,
    /// How long one host's probe may take before it is reported unreachable;
    /// zero waits for ever. See [`Sampler::with_deadline`].
    deadline: Duration,
}

#[cfg(feature = "system")]
#[derive(Debug)]
pub(crate) struct CacheGeneration {
    _identity: u8,
}

#[cfg(feature = "system")]
#[derive(Debug)]
struct CacheState {
    generation: Arc<CacheGeneration>,
    entries: HashMap<String, (Host, Instant, HostSample)>,
}

#[cfg(feature = "system")]
impl Sampler {
    /// Creates a sampler with the given cache lifetime.
    #[must_use]
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            cache: Mutex::new(CacheState {
                generation: Arc::new(CacheGeneration { _identity: 0 }),
                entries: HashMap::new(),
            }),
            ring: None,
            in_flight: Mutex::new(HashMap::new()),
            blocking: BlockingAdmission::new(DEFAULT_BLOCKING_READS),
            deadline: DEFAULT_PROBE_DEADLINE,
        }
    }

    /// Bounds how long one host's probe may take; zero means unbounded.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Keeps every fresh sample in `ring`, and the sweep summary beside it.
    ///
    /// A write that fails is not reported: the sample was taken and served,
    /// and a full disk under the state directory is not a reason to call the
    /// host unreachable.
    #[must_use]
    pub fn with_ring(mut self, ring: Option<Ring>) -> Self {
        self.ring = ring;
        self
    }

    /// Shares a bounded blocking-work gate with the sampler owner.
    #[must_use]
    pub fn with_blocking_admission(mut self, blocking: BlockingAdmission) -> Self {
        self.blocking = blocking;
        self
    }

    /// The attached ring, for readers that want the history behind a sample.
    #[must_use]
    pub fn ring(&self) -> Option<&Ring> {
        self.ring.as_ref()
    }

    pub(crate) const fn deadline(&self) -> Duration {
        self.deadline
    }

    /// Reserves an ordinary cache fill for a composed placement read. The
    /// second cache check shares the same turnstile as `sample_each`, so a
    /// simultaneous viewer cannot duplicate or overwrite that fill.
    pub(crate) async fn prepare_placement(
        &self,
        host: &Host,
    ) -> (
        Option<OwnedMutexGuard<()>>,
        Option<HostSample>,
        Option<Arc<CacheGeneration>>,
    ) {
        if let Some(sample) = self.cached(host) {
            return (None, Some(sample), None);
        }
        let turnstile = match self.turnstile(&host.name) {
            Ok(turnstile) => turnstile,
            Err(error) => {
                return (
                    None,
                    Some(HostSample::unreachable(host, error.to_owned())),
                    None,
                );
            }
        };
        let guard = turnstile.lock_owned().await;
        let (sample, generation) = self.cached_and_generation(host);
        if sample.is_some() {
            (None, sample, None)
        } else {
            (Some(guard), None, generation)
        }
    }

    pub(crate) fn store_placement(
        &self,
        host: &Host,
        sample: &HostSample,
        guard: Option<OwnedMutexGuard<()>>,
        generation: Option<&Arc<CacheGeneration>>,
    ) {
        if guard.is_none() {
            return;
        }
        self.store(host, sample, generation);
        drop(guard);
    }

    pub(crate) async fn record_fresh(&self, sample: &HostSample) {
        if let Some(ring) = self.ring.clone() {
            let recorded = sample.clone();
            let _ = self.blocking.run(move || ring.record(&recorded)).await;
        }
    }

    pub(crate) async fn record_summary(&self, samples: &[HostSample]) {
        if let Some(ring) = self.ring.clone() {
            let summary = SweepSummary::of(samples, ring::now_unix_ms());
            let _ = self
                .blocking
                .run(move || ring.write_summary(&summary))
                .await;
        }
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
        let command = capability::bootstrap_wire_command(&sample_script(self.deadline));

        let tasks = hosts.iter().enumerate().map(|(index, host)| {
            let permits = Arc::clone(&permits);
            let command = command.clone();
            async move {
                let sample = self.sample_one(transport, host, &permits, &command).await;
                (index, sample)
            }
        });

        // `FuturesUnordered` rather than `join_all`, which is the whole point:
        // it yields each future as it finishes instead of after the last one.
        // The index rides along so the vector can be put back into the order
        // the caller gave, which `join_all` used to provide for free.
        let mut running: FuturesUnordered<_> = tasks.collect();
        let mut done: Vec<Option<HostSample>> = (0..hosts.len()).map(|_| None).collect();
        while let Some((index, sample)) = running.next().await {
            each(&sample);
            done[index] = Some(sample);
        }
        let samples: Vec<HostSample> = done.into_iter().flatten().collect();
        self.record_summary(&samples).await;
        samples
    }

    /// Samples one host: ordinary telemetry, then a fresh recovery read.
    async fn sample_one(
        &self,
        transport: &dyn Transport,
        host: &Host,
        permits: &Semaphore,
        command: &str,
    ) -> HostSample {
        let (mut sample, fresh_telemetry) = match self
            .ordinary_sample(transport, host, permits, command)
            .await
        {
            Ok(found) => found,
            Err(unreachable) => return unreachable,
        };

        // Recovery is fresh even when `sample` came from the ordinary
        // telemetry cache. Keep both reads under the same bounded
        // fanout permit so a fleet cannot create a second unbounded
        // wave of vendor queries.
        let _permit = permits.acquire().await;

        let recovery = self.recovery_for(transport, host, &sample).await;
        sample.capacity_policy = Some(Box::new(CapacityPolicy::for_host(host, recovery)));

        if fresh_telemetry {
            // Off the async worker: the append may compact, and
            // the state root can be a slow or networked `$HOME`
            // A slow or networked home can stall this runtime thread,
            // not just delay the write.
            self.record_fresh(&sample).await;
        }
        sample
    }

    /// The cached or freshly probed ordinary sample, and whether it is fresh;
    /// `Err` holds the finished sample of a host with no turnstile.
    async fn ordinary_sample(
        &self,
        transport: &dyn Transport,
        host: &Host,
        permits: &Semaphore,
        command: &str,
    ) -> Result<(HostSample, bool), HostSample> {
        // The turnstile is taken before the permit, so a second asker
        // with a cold ordinary cache waits on the first host's
        // ordinary probe rather than repeating it. Recovery remains
        // per returned sample and can run again once that cache entry
        // exists.
        if let Some(sample) = self.cached(host) {
            return Ok((sample, false));
        }
        let turnstile = match self.turnstile(&host.name) {
            Ok(turnstile) => turnstile,
            Err(error) => {
                return Err(HostSample::unreachable(host, error.to_owned()));
            }
        };
        let turn = turnstile.lock().await;
        let (sample, generation) = self.cached_and_generation(host);
        if let Some(sample) = sample {
            drop(turn);
            Ok((sample, false))
        } else {
            let _permit = permits.acquire().await;
            let probed = self.probe_ordinary(transport, host, command).await;
            self.store(host, &probed, generation.as_ref());
            // Do not serialize this host's fresh recovery reads
            // behind another ordinary caller. The turnstile only
            // protects the cache fill.
            drop(turn);
            Ok((probed, true))
        }
    }

    /// The host's recovery facts, bounded by the sampler deadline.
    async fn recovery_for(
        &self,
        transport: &dyn Transport,
        host: &Host,
        sample: &HostSample,
    ) -> GpuRecovery {
        // GPU-less hosts have no recovery query to make. A non-empty
        // observed sample still opts in when an older inventory
        // declared no GPUs.
        if sample.gpus.is_empty() && host.gpus == 0 {
            return GpuRecovery::unsupported();
        }
        let recovery_host = if sample.gpus.is_empty() {
            host.clone()
        } else {
            let mut recovery_host = host.clone();
            recovery_host.gpus = u32::try_from(sample.gpus.len()).unwrap_or(u32::MAX);
            recovery_host
        };
        let recovery = recovery::probe(transport, &recovery_host);
        if self.deadline.is_zero() {
            recovery.await
        } else {
            match tokio_time::timeout(self.deadline, recovery).await {
                Ok(recovery) => recovery,
                Err(_) => GpuRecovery::unknown(format!(
                    "GPU recovery probe did not answer within {}",
                    display_duration(self.deadline)
                )),
            }
        }
    }

    async fn probe_ordinary(
        &self,
        transport: &dyn Transport,
        host: &Host,
        command: &str,
    ) -> HostSample {
        // The deadline bounds the ordinary exec alone. The recovery probe has
        // its own fixed ten-second bound.
        let probe = transport.exec(host, command, None);
        let answered = if self.deadline.is_zero() {
            Some(probe.await)
        } else {
            tokio_time::timeout(self.deadline, probe).await.ok()
        };
        match answered {
            // Stored for the TTL and kept in the ring like any other
            // unreachable verdict. Not caching it would make every refresh
            // pay the whole deadline again against a host that has just shown
            // it will not answer.
            None => HostSample::unreachable(
                host,
                format!(
                    "telemetry probe did not answer within {}",
                    display_duration(self.deadline)
                ),
            ),
            Some(Ok(out)) if out.exit == Some(0) && !out.truncated => {
                HostSample::parse(host, &out.stdout)
            }
            Some(Ok(out)) => HostSample::unreachable(
                host,
                format!(
                    "telemetry probe did not complete: exit={}, truncated={}",
                    out.exit
                        .map_or_else(|| "missing".to_owned(), |exit| exit.to_string()),
                    out.truncated
                ),
            ),
            Some(Err(e)) => HostSample::unreachable(host, e.to_string()),
        }
    }

    /// The turnstile for one host, created on first use.
    ///
    /// Keyed by name and never removed: the key set is the inventory, which is
    /// bounded by the file the operator wrote.
    fn turnstile(&self, host: &str) -> Result<Arc<sync::Mutex<()>>, &'static str> {
        let mut in_flight = self
            .in_flight
            .lock()
            .map_err(|_| "telemetry single-flight map is poisoned")?;
        Ok(Arc::clone(in_flight.entry(host.to_owned()).or_default()))
    }

    fn cached(&self, host: &Host) -> Option<HostSample> {
        let cache = self.cache.lock().ok()?;
        let (sampled_host, at, sample) = cache.entries.get(&host.name)?;
        let age = at.elapsed();
        if sampled_host != host || age > self.ttl {
            return None;
        }
        let mut sample = sample.clone();
        sample.age_ms = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
        Some(sample)
    }

    /// Rechecks the cache and captures the token that authorizes a fill while
    /// holding the same mutex as invalidation.
    fn cached_and_generation(
        &self,
        host: &Host,
    ) -> (Option<HostSample>, Option<Arc<CacheGeneration>>) {
        let Ok(cache) = self.cache.lock() else {
            return (None, None);
        };
        let sample = cache
            .entries
            .get(&host.name)
            .and_then(|(sampled_host, at, sample)| {
                let age = at.elapsed();
                if sampled_host != host || age > self.ttl {
                    return None;
                }
                let mut sample = sample.clone();
                sample.age_ms = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
                Some(sample)
            });
        (sample, Some(Arc::clone(&cache.generation)))
    }

    fn store(&self, host: &Host, sample: &HostSample, generation: Option<&Arc<CacheGeneration>>) {
        if let (Ok(mut cache), Some(generation)) = (self.cache.lock(), generation)
            && Arc::ptr_eq(&cache.generation, generation)
        {
            cache.entries.insert(
                sample.host.clone(),
                (host.clone(), Instant::now(), sample.clone()),
            );
        }
    }

    /// Drops every cached entry, so the next sample is a fresh probe.
    pub fn invalidate(&self) {
        if let Ok(mut cache) = self.cache.lock() {
            cache.generation = Arc::new(CacheGeneration { _identity: 0 });
            cache.entries.clear();
        }
    }
}

/// A probe deadline as the configuration spells it: `30s`, `250ms`.
#[cfg(feature = "system")]
pub(crate) fn display_duration(deadline: Duration) -> String {
    let ms = deadline.as_millis();
    if ms.is_multiple_of(1000) {
        format!("{}s", ms / 1000)
    } else {
        format!("{ms}ms")
    }
}

/// The probe script with its GPU tools bounded on the target by `deadline`.
///
/// The client's deadline ends the wait, and that is what keeps every face
/// responsive; a wedged `nvidia-smi` may still be running on the target after
/// it, because nothing on a channel without a terminal sends it a hangup.
/// `timeout(1)` sends it TERM at the same bound, and KILL a grace later where
/// the target's `timeout` understands `-k`, so a tool that is merely slow or
/// ignores TERM does not pile up one process per sweep. It cannot promise
/// more than that: a driver fault that leaves the tool in uninterruptible
/// kernel sleep survives TERM and KILL alike, and such a process stays until
/// the driver lets go whatever the target-side bound says.
///
/// The target's `timeout` is used only after it has been seen to run the
/// plain `timeout N cmd` spelling — GNU coreutils, `BusyBox` 1.30 and later
/// and `FreeBSD` do; `BusyBox` before 1.30 wants `-t N`, and stock macOS has
/// none — and a host where it does not runs the tool unbounded, as before,
/// rather than not at all.
///
/// The target's clock starts after the connection is up, so its bound fires
/// after the client has already reported the host; it is cleanup, not the
/// verdict. Whole seconds, rounded up, because `BusyBox` `timeout` takes no
/// fraction. A zero deadline sets no bound on either side, and the script's
/// output is the same in every case.
#[must_use]
pub fn sample_script(deadline: time::Duration) -> String {
    let secs = if deadline.is_zero() {
        0
    } else {
        deadline.as_secs() + u64::from(deadline.subsec_nanos() > 0)
    };
    format!("gpu_deadline={secs}{SAMPLE_SCRIPT}")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    #[cfg(feature = "system")]
    use base64::Engine as _;

    use super::*;
    use crate::capability::JobSupport;
    use crate::ring;
    use crate::ring::Point;
    #[cfg(unix)]
    use crate::test_exec;
    #[cfg(feature = "system")]
    use crate::transport::ExecOutcome;
    #[cfg(feature = "system")]
    use crate::transport::LocalTransport;
    #[cfg(feature = "system")]
    use crate::transport::TransportError;
    #[cfg(feature = "system")]
    use base64::engine::general_purpose;
    #[cfg(feature = "system")]
    use futures::future;
    #[cfg(feature = "system")]
    use futures::future::BoxFuture;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::process;
    #[cfg(unix)]
    use std::process::Command;
    #[cfg(feature = "system")]
    use std::slice;
    #[cfg(feature = "system")]
    use std::sync;
    #[cfg(feature = "system")]
    use std::sync::atomic;
    #[cfg(feature = "system")]
    use std::sync::atomic::AtomicUsize;
    #[cfg(feature = "system")]
    use std::time as std_time;
    #[cfg(feature = "system")]
    use tokio::sync::Barrier;
    #[cfg(feature = "system")]
    use tokio::sync::Notify;
    #[cfg(feature = "system")]
    use tokio::sync::Semaphore;
    #[cfg(feature = "system")]
    use tokio::sync::mpsc;
    #[cfg(feature = "system")]
    use tokio::sync::mpsc::UnboundedSender;
    #[cfg(feature = "system")]
    use tokio::task;
    #[cfg(feature = "system")]
    use tokio::time;

    #[cfg(feature = "system")]
    mod poison_tests;

    fn host(name: &str, slots: u32, gpus: u32) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus,
            slots,
            slots_explicit: slots != if gpus > 0 { gpus } else { 1 },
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
        assert_eq!(gpu.memory_status(), GpuMemoryStatus::Supported);
        assert_eq!(gpu.utilization_pct, 38);
        assert_eq!(gpu.temperature_c, 52);
    }

    #[test]
    fn gpu_memory_status_keeps_individual_numeric_cells() {
        let cases = [
            (
                "24564",
                "7242",
                GpuMemoryStatus::Supported,
                Some(24_564),
                Some(7_242),
            ),
            ("[N/A]", "[N/A]", GpuMemoryStatus::Unsupported, None, None),
            (
                "24564",
                "[N/A]",
                GpuMemoryStatus::Unknown,
                Some(24_564),
                None,
            ),
            ("garbled", "512", GpuMemoryStatus::Unknown, None, Some(512)),
            ("", "", GpuMemoryStatus::Unknown, None, None),
            (
                "18446744073709551616",
                "512",
                GpuMemoryStatus::Unknown,
                None,
                Some(512),
            ),
        ];

        for (total, used, expected, expected_total, expected_used) in cases {
            let text = format!("gpu=0, RTX 4090, {total}, {used}, 38, 52\n");
            let sample = HostSample::parse(&host("edge", 1, 1), &text);
            let gpu = &sample.gpus[0];
            assert_eq!(gpu.memory_total_mb, expected_total, "{total:?}/{used:?}");
            assert_eq!(gpu.memory_used_mb, expected_used, "{total:?}/{used:?}");
            assert_eq!(gpu.memory_status(), expected, "{total:?}/{used:?}");
        }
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
        assert_eq!(gpu.memory_status(), GpuMemoryStatus::Unsupported);
        assert_eq!(gpu.temperature_c, 28);
        let json = serde_json::to_value(gpu).unwrap();
        assert!(json.get("memory_total_mb").is_none(), "{json}");
        assert!(json.get("memory_used_mb").is_none(), "{json}");
        assert_eq!(json["memory"], "unsupported");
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
    fn memory_use_is_none_for_impossible_figures_and_exact_for_huge_ones() {
        // `available > total` is a malformed or torn /proc/meminfo read; it is
        // no percentage at all rather than an underflow.
        let sample = |total: u64, available: u64| HostSample {
            mem_total_kb: Some(total),
            mem_available_kb: Some(available),
            ..HostSample::default()
        };
        assert_eq!(sample(1, 2).memory_used_pct(), None);
        assert_eq!(sample(0, 0).memory_used_pct(), None);
        assert_eq!(sample(u64::MAX, 0).memory_used_pct(), Some(100));
        assert_eq!(
            sample(u64::MAX, u64::MAX / 2 + 1).memory_used_pct(),
            Some(49)
        );
        assert_eq!(sample(u64::MAX, u64::MAX).memory_used_pct(), Some(0));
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

    /// A tool that listed no cards and then failed its process query does
    /// not make the host GPU-less and judged on load alone.
    #[test]
    fn a_failed_process_query_without_cards_does_not_look_free() {
        let s = HostSample::parse(
            &host("edge", 1, 1),
            "load=0.01 0.01 0.01\ngpu_procs=failed\n",
        );
        assert!(s.gpus.is_empty());
        assert!(s.gpu_processes_error.is_some());
        assert!(!s.looks_free());
    }

    /// A MIG card answers `[N/A]` for utilisation. Read as 0 %, a busy card
    /// was reported idle by `gpus_idle` and the window planner.
    #[test]
    fn an_unreported_utilization_is_unknown_and_never_idle() {
        let mig = HostSample::parse(
            &host("mig", 1, 1),
            "gpu=0, NVIDIA A100, 81920, 1024, [N/A], 40, GPU-a\ngpu_procs=0\n",
        );
        assert!(mig.gpus[0].utilization_unknown);
        assert!(ring::idle_gpus(&[Point::of(&mig, 1)], 5).is_empty());

        let known = HostSample::parse(
            &host("edge", 1, 1),
            "gpu=0, RTX 4090, 24564, 12, 0, 30, GPU-b\ngpu_procs=0\n",
        );
        assert!(!known.gpus[0].utilization_unknown);
        assert_eq!(ring::idle_gpus(&[Point::of(&known, 1)], 5).len(), 1);
        // The flag is additive: a sample serialised without it reads as known.
        let mut json = serde_json::to_value(&known.gpus[0]).unwrap();
        assert!(json.get("utilization_unknown").is_none());
        json.as_object_mut().unwrap().remove("utilization_unknown");
        let decoded: GpuSample = serde_json::from_value(json).unwrap();
        assert!(!decoded.utilization_unknown);
    }

    /// A GPU inventory that failed lists no cards, which used to read as a
    /// GPU-less host judged on load alone.
    #[test]
    fn a_failed_gpu_inventory_does_not_look_free() {
        let s = HostSample::parse(
            &host("edge", 1, 1),
            "load=0.01 0.01 0.01\ngpu_inventory=failed\ngpu_procs=0\n",
        );
        assert!(s.gpus.is_empty());
        assert!(s.gpu_processes_error.is_some());
        assert!(!s.looks_free());
    }

    #[cfg(unix)]
    #[test]
    fn the_sweep_reports_a_gpu_inventory_that_failed() {
        let base = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-gpu-inventory-{}", process::id()));
        let _ = fs::remove_dir_all(&base);
        let bin = base.join("bin");
        fs::create_dir_all(&bin).unwrap();
        test_exec::install_executable(
            bin.join("nvidia-smi"),
            "#!/bin/sh\ncase \"$1\" in --query-gpu=*) exit 9 ;; esac\nexit 0\n",
        );
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("gpu_deadline=0{SAMPLE_SCRIPT}"))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env("HOME", &base)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            stdout.lines().any(|line| line == "gpu_inventory=failed"),
            "{stdout}"
        );
        assert!(!HostSample::parse(&host("edge", 1, 1), &stdout).looks_free());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn an_unreachable_host_is_a_fact_in_the_table_not_an_error() {
        let s = HostSample::unreachable(&host("ghost", 1, 0), "timed out".to_owned());
        assert!(!s.reachable);
        assert!(!s.looks_free());
        assert_eq!(s.error.as_deref(), Some("timed out"));
    }

    #[test]
    fn measured_job_support_is_additive_and_old_samples_decode_as_unknown() {
        let mut sample = HostSample::parse(&host("edge", 4, 0), "uptime=42\n");
        sample.job_support = Some(JobSupport::Unsupported);
        let encoded = serde_json::to_value(&sample).unwrap();
        assert_eq!(encoded["job_support"], "unsupported");

        let old = serde_json::json!({
            "host": "edge",
            "reachable": true,
            "slots": 4
        });
        let decoded: HostSample = serde_json::from_value(old).unwrap();
        assert_eq!(decoded.job_support, None);
        assert_eq!(decoded.job_support_error, None);
    }

    #[test]
    fn gpu_memory_status_preserves_old_and_explicit_wire_values() {
        let old_numeric: GpuSample = serde_json::from_value(serde_json::json!({
            "index": 0,
            "name": "RTX 4090",
            "memory_total_mb": 24564,
            "memory_used_mb": 7242,
            "utilization_pct": 38,
            "temperature_c": 52
        }))
        .unwrap();
        assert_eq!(old_numeric.memory, None);
        assert_eq!(old_numeric.memory_status(), GpuMemoryStatus::Supported);

        let old_partial: GpuSample = serde_json::from_value(serde_json::json!({
            "index": 0,
            "name": "RTX 4090",
            "memory_total_mb": 24564,
            "utilization_pct": 38,
            "temperature_c": 52
        }))
        .unwrap();
        assert_eq!(old_partial.memory, None);
        assert_eq!(old_partial.memory_status(), GpuMemoryStatus::Unknown);

        let explicit_unknown: GpuSample = serde_json::from_value(serde_json::json!({
            "index": 0,
            "name": "RTX 4090",
            "memory_total_mb": 24564,
            "memory_used_mb": 7242,
            "memory": "unknown",
            "utilization_pct": 38,
            "temperature_c": 52
        }))
        .unwrap();
        assert_eq!(explicit_unknown.memory_status(), GpuMemoryStatus::Unknown);

        let explicit_supported_without_figures: GpuSample =
            serde_json::from_value(serde_json::json!({
                "index": 0,
                "name": "RTX 4090",
                "memory": "supported",
                "utilization_pct": 38,
                "temperature_c": 52
            }))
            .unwrap();
        assert_eq!(
            explicit_supported_without_figures.memory_status(),
            GpuMemoryStatus::Unknown
        );

        let serialized = serde_json::to_value(&old_partial).unwrap();
        assert!(serialized.get("memory").is_none(), "{serialized}");
    }

    #[cfg(feature = "schema")]
    #[test]
    fn gpu_memory_status_is_present_in_the_optional_gpu_schema() {
        let schema = schemars::schema_for!(GpuSample).to_value();
        let encoded = serde_json::to_string(&schema).unwrap();
        assert!(encoded.contains("\"memory\""), "{encoded}");
        assert!(encoded.contains("\"supported\""), "{encoded}");
        assert!(encoded.contains("\"unsupported\""), "{encoded}");
        assert!(encoded.contains("\"unknown\""), "{encoded}");
        assert!(
            !schema["required"]
                .as_array()
                .is_some_and(|required| required.iter().any(|field| field == "memory"))
        );
    }

    #[test]
    fn capability_probe_error_does_not_change_telemetry_facts() {
        let mut sample = HostSample::parse(
            &host("edge", 4, 0),
            "uptime=42\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=50\n",
        );
        sample.job_support_error = Some("capability probe timed out".to_owned());
        assert!(sample.reachable);
        assert_eq!(sample.error, None);
        assert_eq!(sample.slots, 4);
        assert_eq!(sample.job_support, None);
    }

    /// A transport that counts probes and takes long enough to overlap.
    #[cfg(feature = "system")]
    #[derive(Debug, Default)]
    struct CountingTransport {
        probes: AtomicUsize,
    }

    #[cfg(feature = "system")]
    impl Transport for CountingTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                self.probes.fetch_add(1, atomic::Ordering::SeqCst);
                time::sleep(Duration::from_millis(60)).await;
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "uptime_s=1\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    /// Holds ordinary probes until the test releases them, and tags each
    /// answer with its call number so a stale refill is directly observable.
    #[cfg(feature = "system")]
    #[derive(Debug)]
    struct HeldTransport {
        started: UnboundedSender<usize>,
        release: Semaphore,
        probes: AtomicUsize,
    }

    #[cfg(feature = "system")]
    impl Transport for HeldTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                let call = self.probes.fetch_add(1, atomic::Ordering::SeqCst) + 1;
                self.started.send(call).expect("test receiver remains open");
                self.release
                    .acquire()
                    .await
                    .expect("test semaphore remains open")
                    .forget();
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: format!("uptime={call}\n"),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    /// A transport whose probe of the host named `stalled` never answers, the
    /// way `nvidia-smi` does on a GPU whose driver has faulted, while every
    /// other host answers at once.
    #[cfg(feature = "system")]
    #[derive(Debug, Default)]
    struct StallingTransport {
        probes: AtomicUsize,
    }

    #[cfg(feature = "system")]
    impl Transport for StallingTransport {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                // Recovery is bootstrap-encoded too; decode just enough of
                // the wire command to keep this counter about ordinary
                // telemetry, which these tests assert remains single-flight.
                let ordinary = command
                    .split_whitespace()
                    .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                    .and_then(|encoded| general_purpose::STANDARD.decode(encoded).ok())
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .is_some_and(|script| script.starts_with("gpu_deadline="));
                if ordinary {
                    self.probes.fetch_add(1, atomic::Ordering::SeqCst);
                }
                if host.name == "stalled" {
                    future::pending::<()>().await;
                }
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "uptime=1\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_probe_that_never_answers_is_unreachable_at_its_deadline() {
        // A wedged driver used to hang the whole sweep, and every row
        // with it, for as long as the driver stayed wedged.
        let sampler =
            Sampler::new(Duration::from_secs(60)).with_deadline(Duration::from_millis(200));
        let transport = StallingTransport::default();
        let hosts = [host("stalled", 1, 1), host("healthy", 1, 0)];
        let started = std_time::Instant::now();
        let taken = time::timeout(
            Duration::from_secs(5),
            sampler.sample(&transport, &hosts, 4),
        )
        .await
        .expect("the sweep must end at the probe deadline, not wait for the host");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(taken[0].host, "stalled");
        assert!(!taken[0].reachable);
        let reason = taken[0].error.as_deref().unwrap();
        assert!(reason.contains("did not answer within 200ms"), "{reason}");
        assert_eq!(taken[1].host, "healthy");
        assert!(taken[1].reachable, "{:?}", taken[1].error);
        assert_eq!(taken[1].uptime_s, Some(1));
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_second_caller_is_not_held_behind_a_stalled_probe() {
        // The turnstile is held for the ordinary probe, so a probe with no end
        // queued every later caller behind it. Both callers finish at the
        // ordinary/recovery bounds, and the second takes the first ordinary
        // verdict rather than repeating that probe.
        let sampler =
            Sampler::new(Duration::from_secs(60)).with_deadline(Duration::from_millis(200));
        let transport = StallingTransport::default();
        let hosts = [host("stalled", 1, 1), host("healthy", 1, 0)];
        let started = std_time::Instant::now();
        let (first, second) = time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                sampler.sample(&transport, &hosts, 4),
                sampler.sample(&transport, &hosts, 4)
            )
        })
        .await
        .expect("a concurrent caller must not queue behind a stalled probe");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        for taken in [&first, &second] {
            assert!(!taken[0].reachable);
            assert!(taken[1].reachable);
        }
        assert_eq!(
            transport.probes.load(atomic::Ordering::SeqCst),
            2,
            "the timed-out verdict is cached like any other unreachable sample"
        );
        // A later caller inside the TTL reuses the ordinary timeout verdict;
        // recovery is deliberately refreshed and may consume its own bound.
        let again = time::timeout(
            Duration::from_secs(1),
            sampler.sample(&transport, &hosts, 4),
        )
        .await
        .expect("a cached timeout remains bounded while recovery refreshes");
        assert!(!again[0].reachable);
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_zero_deadline_waits_for_the_probe_as_before() {
        let sampler = Sampler::new(Duration::ZERO).with_deadline(Duration::ZERO);
        let transport = StallingTransport::default();
        let hosts = [host("stalled", 1, 1)];
        let outcome = time::timeout(
            Duration::from_millis(300),
            sampler.sample(&transport, &hosts, 4),
        )
        .await;
        assert!(
            outcome.is_err(),
            "zero is unbounded, so the probe is still pending"
        );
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
            transport.probes.load(atomic::Ordering::SeqCst),
            2,
            "two hosts, two probes, however many faces asked"
        );
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn invalidation_during_an_ordinary_probe_fences_its_cache_fill() {
        let sampler = Arc::new(Sampler::new(Duration::from_secs(60)));
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let transport = Arc::new(HeldTransport {
            started: started_tx,
            release: Semaphore::new(0),
            probes: AtomicUsize::new(0),
        });
        let target = host("alpha", 1, 0);
        let old_sample = {
            let sampler = Arc::clone(&sampler);
            let transport = Arc::clone(&transport);
            let target = target.clone();
            tokio::spawn(async move { sampler.sample(&*transport, &[target], 1).await })
        };
        assert_eq!(
            time::timeout(Duration::from_secs(2), started_rx.recv())
                .await
                .expect("initial ordinary probe starts"),
            Some(1)
        );
        sampler.invalidate();

        // Poll both post-invalidation callers together while the earlier probe
        // still owns the host turnstile.
        let barrier = Arc::new(Barrier::new(3));
        let next_samples = {
            let sampler = Arc::clone(&sampler);
            let transport = Arc::clone(&transport);
            let target = target.clone();
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                let first = {
                    let sampler = Arc::clone(&sampler);
                    let transport = Arc::clone(&transport);
                    let target = target.clone();
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        barrier.wait().await;
                        sampler.sample(&*transport, &[target], 1).await
                    })
                };
                let second = {
                    let sampler = Arc::clone(&sampler);
                    let transport = Arc::clone(&transport);
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        barrier.wait().await;
                        sampler.sample(&*transport, &[target], 1).await
                    })
                };
                barrier.wait().await;
                (first, second)
            })
        };
        let (first_next, second_next) = time::timeout(Duration::from_secs(2), next_samples)
            .await
            .expect("post-invalidation callers start")
            .expect("caller task completes");
        transport.release.add_permits(1);
        assert_eq!(
            time::timeout(Duration::from_secs(2), old_sample)
                .await
                .expect("old probe finishes")
                .expect("old caller completes")[0]
                .uptime_s,
            Some(1)
        );
        assert_eq!(
            time::timeout(Duration::from_secs(2), started_rx.recv())
                .await
                .expect("post-invalidation caller starts a fresh probe"),
            Some(2)
        );
        transport.release.add_permits(1);
        let (first, second) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(first_next, second_next)
        })
        .await
        .expect("post-invalidation callers finish");
        let first = first.expect("first caller completes");
        let second = second.expect("second caller completes");
        assert_eq!(transport.probes.load(atomic::Ordering::SeqCst), 2);
        assert_eq!(first[0].uptime_s, Some(2));
        assert_eq!(second[0].uptime_s, Some(2));
        let cached = time::timeout(
            Duration::from_secs(2),
            sampler.sample(&*transport, slice::from_ref(&target), 1),
        )
        .await
        .expect("in-TTL sample read completes");
        assert_eq!(cached[0].uptime_s, Some(2));
        assert_eq!(transport.probes.load(atomic::Ordering::SeqCst), 2);
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn changing_a_hosts_destination_invalidates_its_sample() {
        let sampler = Sampler::new(Duration::from_secs(60));
        let transport = CountingTransport::default();
        let mut target = host("alpha", 1, 0);
        let first = sampler
            .sample(&transport, slice::from_ref(&target), 1)
            .await;
        assert_eq!(first[0].slots, 1);
        target.addr = "replacement.example".to_owned();
        target.slots = 3;
        let second = sampler
            .sample(&transport, slice::from_ref(&target), 1)
            .await;
        assert_eq!(second[0].slots, 3);
        assert_eq!(
            transport.probes.load(atomic::Ordering::SeqCst),
            2,
            "a reused inventory alias must query its new destination"
        );
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn blocking_admission_rejects_full_work_and_holds_permit_after_cancel() {
        let admission = BlockingAdmission::new(1);
        let started = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        let (release_tx, release_rx) = sync::mpsc::channel();

        let first = tokio::spawn({
            let admission = admission.clone();
            let started = Arc::clone(&started);
            let finished = Arc::clone(&finished);
            async move {
                admission
                    .run(move || {
                        started.notify_one();
                        release_rx.recv().expect("test release");
                        finished.notify_one();
                    })
                    .await
            }
        });

        time::timeout(Duration::from_secs(1), started.notified())
            .await
            .expect("blocking operation started");
        assert_eq!(admission.available(), 0);
        assert_eq!(
            admission.run(|| 7_u8).await.unwrap_err(),
            "blocking read admission is full"
        );

        first.abort();
        task::yield_now().await;
        assert_eq!(
            admission.available(),
            0,
            "cancelling the caller cannot release a permit held by detached work"
        );

        release_tx.send(()).expect("test release receiver");
        time::timeout(Duration::from_secs(1), finished.notified())
            .await
            .expect("blocking operation finished");
        // The operation notifies before its enclosing blocking closure drops
        // the permit. Wait for that release rather than racing its destructor.
        let permit = time::timeout(Duration::from_secs(1), admission.permits.acquire())
            .await
            .expect("blocking closure released its permit")
            .expect("admission remains open");
        drop(permit);
        assert_eq!(admission.available(), 1);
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

    #[cfg(feature = "system")]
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
        time::sleep(Duration::from_millis(20)).await;
        let again = sampler.sample(&transport, &hosts, 4).await;
        assert_eq!(again[0].age_ms, 0);
    }

    /// A target whose GPU recovery readiness check always fails.
    #[cfg(feature = "system")]
    struct UnreadyRecovery;

    #[cfg(feature = "system")]
    impl Transport for UnreadyRecovery {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async {
                Ok(ExecOutcome {
                    exit: Some(1),
                    ..ExecOutcome::default()
                })
            })
        }
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn recovery_is_queried_when_either_the_inventory_or_the_sample_has_cards() {
        let sampler = Sampler::new(Duration::from_secs(60));
        let observed = HostSample {
            gpus: vec![GpuSample {
                index: 0,
                name: "GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                memory: None,
                utilization_pct: 0,
                utilization_unknown: false,
                temperature_c: 40,
                temperature_unknown: false,
                uuid: None,
            }],
            ..HostSample::default()
        };
        let queried = GpuRecovery::unknown("GPU recovery probe readiness failed");
        // (inventory gpus, sampled cards, expected recovery)
        let cases = [
            (2, &HostSample::default(), &queried),
            (0, &observed, &queried),
            (0, &HostSample::default(), &GpuRecovery::unsupported()),
        ];
        for (gpus, sample, expected) in cases {
            let recovery = sampler
                .recovery_for(&UnreadyRecovery, &host("gpu", 1, gpus), sample)
                .await;
            assert_eq!(&recovery, expected, "{gpus} {:?}", sample.gpus);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod session_policy_tests {
    use super::*;
    #[cfg(unix)]
    use crate::test_exec;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::process;
    #[cfg(unix)]
    use std::process::Command;

    #[test]
    fn sessions_parse_idle_forms_errors_and_legacy_samples() {
        let host = Host {
            name: "test".to_owned(),
            addr: "test".to_owned(),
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
            reserve: None,
            window: None,
            identity: None,
        };
        let sample = HostSample::parse(
            &host,
            "probe_user=owner\nsession=owner,pts/0,.\nsession=friend,pts/1,12:34\nsession=away,pts/2,old\nsession=odd,pts/3,broken\n",
        );
        assert_eq!(sample.probe_user.as_deref(), Some("owner"));
        assert_eq!(
            sample.sessions.iter().map(|s| &s.idle).collect::<Vec<_>>(),
            vec![
                &SessionIdle::Active,
                &SessionIdle::Minutes(754),
                &SessionIdle::Old,
                &SessionIdle::Unknown
            ]
        );
        assert!(SessionIdle::Old.at_least_hours(24));
        assert!(SessionIdle::Old.at_least_hours(0));
        assert!(SessionIdle::Minutes(1440).at_least_hours(24));
        assert!(!SessionIdle::Minutes(1439).at_least_hours(24));
        assert!(!SessionIdle::Active.at_least_hours(1));
        assert!(!SessionIdle::Unknown.at_least_hours(1));
        for idle in ["12:60", "-1:00", "99999999999999:00", "01:2"] {
            assert_eq!(SessionIdle::parse(idle), SessionIdle::Unknown);
        }
        let failure = HostSample::parse(&host, "sessions_error=who unavailable\n");
        assert_eq!(failure.sessions_error.as_deref(), Some("who unavailable"));
        let old = HostSample::parse(&host, "disk_avail=123\ngpu_procs=0\n");
        assert!(old.probe_user.is_none());
        assert!(old.sessions.is_empty());
        let decoded: HostSample =
            serde_json::from_value(serde_json::json!({"host":"test", "reachable":true, "slots":1}))
                .unwrap();
        assert!(decoded.probe_user.is_none());
        assert!(decoded.sessions.is_empty());
        assert!(decoded.sessions_error.is_none());
    }

    #[cfg(unix)]
    #[test]
    fn the_probe_reads_the_idle_column_in_both_who_date_formats() {
        // GNU `who -u` uses locale month/day and numeric date forms.
        // The idle age is the field before the PID in either form.
        // Synthetic rows preserve both forms and the parser cases.
        // reported the login time as a ten-hour idle.
        let base =
            spacedeck_test_support::scratch_root().join(format!("spacedeck-who-{}", process::id()));
        let _ = fs::remove_dir_all(&base);
        let bin = base.join("bin");
        fs::create_dir_all(&bin).unwrap();
        test_exec::install_executable(
            bin.join("who"),
            "#!/bin/sh\ncat <<'EOF'\n\
sample-a pts/4 Apr  7 08:14  old      31415 (tmux(31415).%0)\n\
sample-b pts/1 2024-04-07 22:05   .     27182 (192.0.2.10)\n\
sample-c pts/2 Feb  9 19:26  00:17    16180\n\
sample-d pts/3\n\
EOF\n",
        );
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("gpu_deadline=0{SAMPLE_SCRIPT}"))
            .env("PATH", format!("{}:/usr/bin:/bin", bin.display()))
            .env("HOME", &base)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let host = Host {
            name: "sample-host".to_owned(),
            addr: "192.0.2.10".to_owned(),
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
            reserve: None,
            window: None,
            identity: None,
        };
        let sample = HostSample::parse(&host, &stdout);
        let parsed: Vec<(&str, &str, &SessionIdle)> = sample
            .sessions
            .iter()
            .map(|s| (s.user.as_str(), s.line.as_str(), &s.idle))
            .collect();
        assert_eq!(
            parsed,
            vec![
                ("sample-a", "pts/4", &SessionIdle::Old),
                ("sample-b", "pts/1", &SessionIdle::Active),
                ("sample-c", "pts/2", &SessionIdle::Minutes(17)),
            ],
            "{stdout}"
        );
        assert_eq!(
            sample.sessions_error.as_deref(),
            Some("malformed who output"),
            "{stdout}"
        );
        assert!(sample.probe_user.is_some(), "{stdout}");
        let _ = fs::remove_dir_all(&base);
    }
}
