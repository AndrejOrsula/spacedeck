//! First-contact capability probing.
//!
//! The launch recipe needs things that are not POSIX. `setsid` is util-linux,
//! absent on macOS and the BSDs. `base64 -d` is spelled `-D` on older BSD
//! userlands. `sha256sum` is `shasum -a 256` elsewhere. `/proc` does not exist
//! outside Linux. Assuming any of them turns a documented capability into a
//! runtime surprise on the first host that lacks it.
//!
//! Two of the probes are less obvious and matter more:
//!
//! * **Is `$HOME` shared?** NFS-mounted home directories are the norm on
//!   university and lab fleets — the reference inventory's own `lab[01-05]`
//!   block is exactly that shape. A shared `$HOME` without host scoping would
//!   collapse five machines into one slot tree and make every host declare
//!   every other host's jobs lost.
//!
//! * **Will logind reap the session?** `KillUserProcesses=yes` without
//!   lingering enabled means `setsid` does not save a job: the process does not
//!   escape the systemd session cgroup, so every "detached" job dies at
//!   disconnect. That is the default on RHEL-lineage and on centrally-managed
//!   university hosts. The remedy is `loginctl enable-linger`, and the probe
//!   reports it rather than letting jobs vanish at 2 a.m.

use std::collections::BTreeMap;

use base64::Engine as _;
use serde::{Deserialize, Serialize};

#[cfg(feature = "system")]
use crate::inventory::Host;
use crate::render::WireCommand;
#[cfg(feature = "system")]
use crate::transport::{Transport, TransportError};

/// The probe, as POSIX `sh`.
///
/// Every line emits `key=value` and nothing else, so a partially-supported host
/// yields a partial answer rather than a parse failure. Nothing here writes to
/// the filesystem, and the only process it starts is a `true`.
pub const PROBE_SCRIPT: &str = r#"
echo "uname=$(uname -sm 2>/dev/null)"
echo "host=$(uname -n 2>/dev/null)"
command -v sh >/dev/null 2>&1 && echo "sh=yes" || echo "sh=no"
command -v setsid >/dev/null 2>&1 && echo "setsid=yes" || echo "setsid=no"
setsid --wait true >/dev/null 2>&1 && echo "setsid_wait=yes" || echo "setsid_wait=no"
if printf aGk= | base64 -d >/dev/null 2>&1; then echo "base64=-d"
elif printf aGk= | base64 -D >/dev/null 2>&1; then echo "base64=-D"
else echo "base64=none"; fi
if command -v sha256sum >/dev/null 2>&1; then echo "sha256=sha256sum"
elif command -v shasum >/dev/null 2>&1; then echo "sha256=shasum -a 256"
else echo "sha256=none"; fi
[ -d /proc/self ] && echo "proc=yes" || echo "proc=no"
echo "machine_id=$(cat /etc/machine-id 2>/dev/null || cat /var/lib/dbus/machine-id 2>/dev/null || uname -n 2>/dev/null)"
echo "boot_id=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null)"
echo "home_fstype=$(stat -f -c %T "$HOME" 2>/dev/null)"
echo "home_dev=$(df -P "$HOME" 2>/dev/null | tail -1 | cut -d' ' -f1)"
echo "linger=$(loginctl show-user "$(id -u)" --property=Linger 2>/dev/null | cut -d= -f2)"
echo "kill_user_processes=$(busctl get-property org.freedesktop.login1 /org/freedesktop/login1 org.freedesktop.login1.Manager KillUserProcesses 2>/dev/null | awk '{print $2}')"
echo "kill_user_conf=$(grep -h '^ *KillUserProcesses' /etc/systemd/logind.conf /etc/systemd/logind.conf.d/*.conf 2>/dev/null | tail -1 | cut -d= -f2 | tr -d ' ')"
if command -v nvidia-smi >/dev/null 2>&1; then echo "gpu=nvidia"
elif command -v rocm-smi >/dev/null 2>&1; then echo "gpu=rocm"
elif command -v xpu-smi >/dev/null 2>&1; then echo "gpu=xpu"
else echo "gpu=none"; fi
# How many, not only whether. `config check` is what the architecture says keeps inventories
# honest, and it cannot say a word about `slots = 3` on a one-GPU host without
# knowing the machine has one. Only nvidia answers today, which is the same
# vendor table the sampler uses; the others report nothing rather than a guess.
if command -v nvidia-smi >/dev/null 2>&1; then
  echo "gpu_count=$(nvidia-smi -L 2>/dev/null | grep -c '^GPU ')"
fi
echo "nproc=$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)"
# The delivery prerequisites. None of them is needed to run a command, which is
# why they were not here; all of them decide whether anything can be *put on*
# the host, which is the first question anyone asks of a new machine. `rsync` in
# particular is a hard requirement of `sync` that surfaced as an rsync error
# several minutes into a transfer rather than as a probe result.
# With the user's own bin directories, because a payload runs under sh with no
# rc file and a chezmoi installed by provisioning lives in ~/.local/bin — which
# is exactly the host this line would otherwise report as lacking it. The
# reported `path` line below stays the login PATH, unchanged.
for tool in rsync curl wget git sudo chezmoi python3 zellij tmux ethtool; do
  PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH" command -v "$tool" >/dev/null 2>&1 && echo "has_$tool=yes" || echo "has_$tool=no"
done
echo "path=$PATH"
echo "home=$HOME"
"#;

/// Encodes a script in a command whose decoder choice is made on the target.
///
/// The capability probe cannot use [`Capabilities::wire_command`]: that is the
/// answer the probe is trying to learn. This bootstrap tries both spellings
/// used by the supported userlands inside a fixed `sh -c` body. The encoded
/// payload contains only base64 characters, and the fixed body is single-quoted
/// by the caller's login shell, so fish and other non-POSIX login shells cannot
/// reinterpret the script.
#[must_use]
pub fn bootstrap_wire_command(script: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(script.as_bytes());
    format!(
        "env {}={} sh -c '{}'",
        crate::render::SCRIPT_ENV_VAR,
        encoded,
        BOOTSTRAP_DECODE_AND_RUN
    )
}

/// Fixed decoder selection and execution body for [`bootstrap_wire_command`].
///
/// `base64 -d` is the GNU and `BusyBox` spelling; `base64 -D` is the BSD and
/// macOS spelling. The first command's status controls the fallback, so a
/// missing decoder or an invalid payload cannot be mistaken for a successful
/// empty script. The script is evaluated rather than piped to `sh`, leaving
/// stdin available for the operation's actual input and secret channel.
const BOOTSTRAP_DECODE_AND_RUN: &str = r#"if __sd_script=$(printf %s "$SPACEDECK_SCRIPT_B64" | base64 -d 2>/dev/null); then
  eval "$__sd_script"
else
  __sd_script=$(printf %s "$SPACEDECK_SCRIPT_B64" | base64 -D 2>/dev/null) || exit 127
  eval "$__sd_script"
fi"#;

/// Why a host without `python3` is [`JobSupport::Degraded`].
///
/// The process-group liveness probe that every job poll runs on the target is
/// a `python3` one-liner; when it cannot run, the probe answers `unknown`, and
/// an `unknown` answer is never turned into `exited` or `lost`. While a job is
/// running, every poll therefore reports
/// `poll_unavailable reason=process_group_liveness_unknown`. Natural
/// completion and a graceful cancel still resolve, because the in-group
/// controller publishes its terminal state without the probe; what never
/// resolves is a KILL-escalated cancel, a lost controller, or a legacy record
/// without one, all of which only end on the probe's positive `absent`.
/// Launching is unaffected, so this is a status-truth degradation rather than
/// a refusal.
pub const PYTHON3_LIVENESS_WARNING: &str = "no python3: the job liveness probe needs it, so \
     every poll of a running job reports process_group_liveness_unknown; natural completion \
     and a graceful cancel still resolve through the controller, but a KILL-escalated cancel, \
     a lost controller, or a legacy record never reaches a terminal status; this host also \
     cannot relay a wake-on-LAN packet";

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// Whether a host can carry detached jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobSupport {
    /// The full two-session launch recipe works here.
    Supported,
    /// Jobs work, but with a weaker guarantee that `--plan` must state.
    ///
    /// Two findings land here: `setsid` without `--wait` (the supervisor waits
    /// on the payload's own readiness signal), and a host without `python3`
    /// (the launch works, but the liveness probe cannot run: every poll of a
    /// running job is unavailable, and only the controller's own terminal
    /// state — natural completion or a graceful cancel — still resolves;
    /// see [`PYTHON3_LIVENESS_WARNING`]).
    Degraded,
    /// Detached jobs are refused by default.
    ///
    /// Not a failure to try harder at, and not something a flag opens: without a
    /// second session the supervisor shares the payload's process group, so
    /// `kill -KILL -<pgid>` destroys the status writer — the exact defect the
    /// two-session recipe exists to fix. `--allow-degraded` reaches
    /// [`Self::Degraded`] and stops there, because opting into this case would
    /// be opting into that defect.
    ///
    /// An earlier draft promised `--allow-degraded` would take these hosts with
    /// "tree-walk cancellation by parent pid". No such cancellation was ever
    /// written, the flag never accepted them, and the promise was made in the
    /// warning an operator reads at exactly the moment they hit this.
    Unsupported,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// What one host can do, as measured rather than assumed.
// The bools are independent facts about a machine, not a state machine; folding
// them into sub-structs would obscure that each is one probe answer.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capabilities {
    /// `uname -sm`.
    pub uname: String,
    /// The host's own idea of its name.
    pub hostname: String,
    /// Whether `setsid` exists.
    pub has_setsid: bool,
    /// Whether `setsid --wait` works.
    ///
    /// Without it the supervisor cannot simply `wait`: a forking `setsid` makes
    /// `$!` name a process that exits immediately, so the supervisor would
    /// record `exited:0` milliseconds in while the payload runs on, releasing
    /// the slot under a live GPU job.
    pub setsid_wait: bool,
    /// The flag this host's `base64` uses to decode, or `None` if it has none.
    pub base64_decode_flag: Option<String>,
    /// The argv that computes a SHA-256 here.
    pub sha256: Option<Vec<String>>,
    /// Whether `/proc` is present.
    pub has_proc: bool,
    /// Stable per-machine identifier; the state root is keyed on this.
    pub machine_id: Option<String>,
    /// Boot identifier, the other half of the pgid-reuse guard.
    pub boot_id: Option<String>,
    /// Filesystem type of `$HOME`, when it could be determined.
    pub home_fstype: Option<String>,
    /// The device `$HOME` lives on.
    pub home_device: Option<String>,
    /// Whether `$HOME` looks like a network filesystem.
    pub home_shared: bool,
    /// Whether lingering is enabled for this user.
    pub lingering: bool,
    /// Whether logind kills user processes at logout.
    pub kill_user_processes: Option<bool>,
    /// GPU tooling detected, if any: `nvidia`, `rocm` or `xpu`.
    ///
    /// Detected separately from being *readable*. A host with `rocm-smi` has
    /// GPUs; spacedeck cannot query them yet, and the difference between "no
    /// GPUs" and "GPUs I cannot see" is one the operator has to be told about
    /// rather than left to infer from an empty column.
    pub gpu_tool: Option<String>,
    /// How many GPUs the host reports, where a readable vendor tool says.
    ///
    /// `None` for a host with no GPUs, and for one whose vendor tool spacedeck
    /// cannot query yet — the two are different and `gpu_tool` is what tells
    /// them apart. Present so `config check` can compare the inventory against
    /// the machine, which the architecture names as the thing that keeps inventories honest
    /// and which nothing was doing.
    pub gpu_count: Option<u32>,
    /// Visible processor count.
    pub nproc: u32,
    /// Which delivery tools the host has, by name.
    ///
    /// A map rather than a field each, because the interesting question is
    /// "what is missing" and the set will grow. Absent keys mean an older probe
    /// answered, which is a different thing from `false` and is why
    /// [`Self::lacks`] distinguishes them: a client must not report `rsync`
    /// missing on a host whose probe predates the question.
    #[serde(default)]
    pub tools: BTreeMap<String, bool>,
    /// The PATH a payload would see.
    pub path: String,
    /// The remote home directory.
    pub home: String,
}

impl Capabilities {
    /// Parses the probe's `key=value` output.
    ///
    /// Unknown keys are ignored so a newer probe can be read by an older
    /// client, and missing keys leave their defaults, so a host that answered
    /// half the questions still yields a usable answer.
    #[must_use]
    pub fn parse(stdout: &str) -> Self {
        let mut fields: BTreeMap<&str, &str> = BTreeMap::new();
        for line in stdout.lines() {
            if let Some((k, v)) = line.split_once('=') {
                fields.insert(k.trim(), v.trim());
            }
        }
        let get = |k: &str| fields.get(k).copied().unwrap_or_default();
        let yes = |k: &str| get(k) == "yes";
        let some = |k: &str| {
            let v = get(k);
            if v.is_empty() || v == "none" {
                None
            } else {
                Some(v.to_owned())
            }
        };

        let home_fstype = some("home_fstype");
        let home_device = some("home_dev");
        let home_shared = looks_shared(home_fstype.as_deref(), home_device.as_deref());

        // The runtime value from logind wins; the configuration file is only
        // consulted when the bus is unavailable.
        let kill_user_processes = match get("kill_user_processes") {
            "true" => Some(true),
            "false" => Some(false),
            _ => match get("kill_user_conf") {
                "yes" => Some(true),
                "no" => Some(false),
                _ => None,
            },
        };

        Self {
            uname: get("uname").to_owned(),
            hostname: get("host").to_owned(),
            has_setsid: yes("setsid"),
            setsid_wait: yes("setsid_wait"),
            base64_decode_flag: some("base64"),
            sha256: some("sha256")
                .map(|s| s.split_whitespace().map(str::to_owned).collect::<Vec<_>>()),
            has_proc: yes("proc"),
            machine_id: some("machine_id"),
            boot_id: some("boot_id"),
            home_fstype,
            home_device,
            home_shared,
            lingering: get("linger") == "yes",
            kill_user_processes,
            gpu_tool: some("gpu"),
            gpu_count: get("gpu_count").parse().ok(),
            nproc: get("nproc").parse().unwrap_or(1),
            tools: fields
                .iter()
                .filter_map(|(key, value)| {
                    key.strip_prefix("has_")
                        .map(|tool| (tool.to_owned(), *value == "yes"))
                })
                .collect(),
            path: get("path").to_owned(),
            home: get("home").to_owned(),
        }
    }

    /// The finding that makes this host [`JobSupport::Unsupported`], if any.
    ///
    /// This is the single place the unsupported branches are decided, and
    /// [`Self::job_support`] asks it first, so the reason a refusal names is
    /// always the finding that produced the verdict. [`Self::warnings`] cannot
    /// serve for that: it orders findings for an operator reading a report (the
    /// GPU tool first), and it also carries degraded and unrelated findings,
    /// so its first entry named an unreadable GPU tool as the reason a host
    /// without `setsid` could not carry jobs.
    ///
    /// The text is the finding and its consequence for jobs only. It does not
    /// say what still works, because [`crate::jobs::JobClientError::JobsUnsupported`]
    /// already says so around it.
    #[must_use]
    pub fn job_unsupported_reason(&self) -> Option<&'static str> {
        if !self.has_setsid {
            return Some(
                "no setsid, so the supervisor cannot take a second session; `run` is refused \
                 here too, because every run is supervised and supervision needs setsid",
            );
        }
        if !self.has_proc {
            return Some(
                "no /proc, so liveness cannot be established and a job could not be \
                 distinguished from a vanished one",
            );
        }
        // logind reaping is not a "works with caveats" case: without lingering
        // the job simply dies at disconnect.
        if self.kill_user_processes == Some(true) && !self.lingering {
            return Some(
                "logind kills user processes at logout and lingering is off, so a detached \
                 job dies at disconnect; run `loginctl enable-linger` on this host",
            );
        }
        // Keep this check in step with `jobs::context`: an empty or whitespace
        // identity cannot select the host-scoped state root, so jobs must be
        // refused even when the launch and liveness prerequisites are present.
        if self
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .is_none()
        {
            return Some(
                "no stable machine id (/etc/machine-id, the D-Bus copy and `uname -n` all came \
                 back empty), so the host-scoped job state root cannot be built",
            );
        }
        None
    }

    /// Whether this host can carry detached jobs, and how well.
    #[must_use]
    pub fn job_support(&self) -> JobSupport {
        if self.job_unsupported_reason().is_some() {
            return JobSupport::Unsupported;
        }
        if !self.setsid_wait {
            return JobSupport::Degraded;
        }
        // The launch still works without python3; what breaks is the answer.
        // The liveness probe every poll runs is a python3 one-liner, and when
        // it cannot run the probe reports `unknown`, so every poll of a running
        // job is unavailable and only the controller's own terminal state can
        // end it. That is a status-truth degradation, not a launch refusal, so
        // it is `Degraded` rather than `Unsupported`.
        if self.lacks("python3") {
            return JobSupport::Degraded;
        }
        JobSupport::Supported
    }

    /// A [`WireCommand`] using this host's own `base64` spelling.
    ///
    /// This compatibility method retains the historical GNU fallback when a
    /// capability record is absent or malformed. New operation paths should
    /// use [`Self::wire_command_if_supported`] so an unrecognised answer is
    /// refused before rendering a command for a host.
    #[must_use]
    pub fn wire_command(&self) -> WireCommand {
        self.wire_command_if_supported().unwrap_or_default()
    }

    /// Returns the wire decoder only when the probe measured a supported
    /// spelling.
    ///
    /// [`Self::wire_command`] remains as a compatibility API for callers that
    /// intentionally retain the default fallback. Operations that send a
    /// command to a probed host must use this checked form so a host reporting
    /// `base64=none` is refused before a command is rendered.
    #[must_use]
    pub fn wire_command_if_supported(&self) -> Option<WireCommand> {
        let flag = self.base64_decode_flag.as_deref()?;
        if !matches!(flag, "-d" | "-D") {
            return None;
        }
        Some(WireCommand {
            decoder: vec!["base64".to_owned(), flag.to_owned()],
        })
    }

    /// Everything an operator should be told about this host.
    ///
    /// Each entry names the consequence, not just the observation, because
    /// "`$HOME` is on NFS" is not actionable and "five hosts would share one
    /// slot tree" is.
    #[must_use]
    pub fn warnings(&self) -> Vec<String> {
        let mut out = Vec::new();
        if let Some(tool) = &self.gpu_tool
            && !crate::telemetry::gpu_tool_is_readable(tool)
        {
            // Silence here would be a lie by omission: the host would show
            // an empty GPU column, indistinguishable from a machine that
            // has none, and the scheduler would place work accordingly.
            out.push(format!(
                "this host has {tool}-smi, which spacedeck cannot query yet: \
                     its GPUs will not appear in `status` or `gpus`, and slots \
                     must be set explicitly in the inventory"
            ));
        }
        if self.wire_command_if_supported().is_none() {
            out.push(
                "no recognised base64 decoder: spacedeck cannot deliver a script to this host at all"
                    .to_owned(),
            );
        }
        if !self.has_setsid {
            out.push(
                "no setsid: jobs are unsupported here, and no flag opens that — a cancel \
                 without a second session would destroy the job's own status writer. `run` is \
                 refused here too, before the command starts, because every run is supervised \
                 and supervision needs setsid. ping, status and sync still work"
                    .to_owned(),
            );
        }
        if self.has_setsid && !self.setsid_wait {
            out.push(
                "setsid has no --wait: the supervisor must wait on the payload's own readiness \
                 signal instead, which is a weaker guarantee"
                    .to_owned(),
            );
        }
        if !self.has_proc {
            out.push(
                "no /proc: liveness cannot be established, so a job could not be distinguished \
                 from a vanished one"
                    .to_owned(),
            );
        }
        if self.lacks("python3") {
            out.push(PYTHON3_LIVENESS_WARNING.to_owned());
        }
        if self.kill_user_processes == Some(true) && !self.lingering {
            out.push(
                "logind kills user processes at logout and lingering is off, so a detached job \
                 dies at disconnect. run `loginctl enable-linger` on this host"
                    .to_owned(),
            );
        }
        if self.home_shared {
            out.push(format!(
                "$HOME looks shared ({}): the state root is keyed on machine id so this is \
                 handled, but job env files sit on the network at rest, so keep the state \
                 directory out of every sync profile",
                self.home_fstype.as_deref().unwrap_or("network filesystem")
            ));
        }
        if self
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .is_none()
        {
            out.push(
                "no stable machine id: /etc/machine-id, the D-Bus copy and `uname -n` all came \
                 back empty, so this host's job state cannot be scoped. Jobs are refused \
                 here. Run, ping, status and sync still work"
                    .to_owned(),
            );
        }
        // Delivery, last, because none of it stops a command running — and all
        // of it stops something being *put on* the machine, which is the first
        // thing anyone does to a new one.
        if self.lacks("rsync") {
            out.push(
                "no rsync: every `sync` profile fails here, and the failure arrives as an \
                 rsync error several minutes into a transfer rather than as a refusal. \
                 install it before adding this host to a profile's host set"
                    .to_owned(),
            );
        }
        if self.lacks("curl") && self.lacks("wget") {
            out.push(
                "neither curl nor wget: this host cannot fetch an installer, so anything \
                 bootstrapped from a URL has to be delivered to it instead"
                    .to_owned(),
            );
        }
        if self.lacks("git") {
            out.push(
                "no git: this host cannot clone a repository, so code has to reach it by \
                 `sync` rather than by a pull"
                    .to_owned(),
            );
        }
        out
    }

    /// Whether the probe positively reported a tool as absent.
    ///
    /// `false` for a host whose probe predates the question, which is a
    /// different thing from a host that answered "no". Reporting the two the
    /// same way would make every host on an older client look broken the day
    /// the probe grew a line.
    #[must_use]
    pub fn lacks(&self, tool: &str) -> bool {
        self.tools.get(tool) == Some(&false)
    }

    /// Whether the probe positively reported a tool as present.
    #[must_use]
    pub fn has(&self, tool: &str) -> bool {
        self.tools.get(tool) == Some(&true)
    }
}

/// Whether a filesystem type or device name indicates a network filesystem.
///
/// Public so `doctor` can ask the same question of the driver's own `$HOME`
/// that the probe asks of a target's.
#[must_use]
pub fn looks_shared(fstype: Option<&str>, device: Option<&str>) -> bool {
    const NETWORK_FS: [&str; 9] = [
        "nfs", "nfs4", "cifs", "smb2", "smb3", "lustre", "gpfs", "beegfs", "afs",
    ];
    if let Some(fstype) = fstype {
        let lower = fstype.to_ascii_lowercase();
        if NETWORK_FS.iter().any(|f| lower.contains(f)) {
            return true;
        }
    }
    // `server:/export` is what every NFS mount's device column looks like.
    if let Some(device) = device
        && (device.contains(':') || device.starts_with("//"))
    {
        return true;
    }
    false
}

/// Probes one host.
///
/// # Errors
///
/// Propagates transport failures; an unreachable host cannot be probed, and
/// pretending otherwise would cache a wrong answer.
#[cfg(feature = "system")]
pub async fn probe(transport: &dyn Transport, host: &Host) -> Result<Capabilities, TransportError> {
    // The bootstrap chooses the decoder before the probe runs. It must not use
    // `Capabilities::wire_command`, because that would depend on the answer it
    // is trying to obtain and would fail on every BSD target.
    let command = bootstrap_wire_command(PROBE_SCRIPT);
    match transport.exec(host, &command, None).await {
        Ok(out) if out.stdout.contains("uname=") => Ok(Capabilities::parse(&out.stdout)),
        Ok(_) => Err(TransportError::ExecFailed {
            host: host.name.clone(),
            message: "the capability probe produced no recognisable output".to_owned(),
        }),
        Err(error) => Err(error),
    }
}

/// Refuses `host` when `capabilities` contradict its inventory `machine_id`
/// or `hostname` expectation, before anything runs there.
///
/// The refusal is [`TransportError::ExecFailed`], the variant that proves no
/// command started, so `run` reports the row as failed and not retryable.
/// The job engine raises the typed `JobClientError::IdentityMismatch` from
/// the same comparison.
///
/// # Errors
///
/// [`TransportError::ExecFailed`] naming the field, the expectation and what
/// the probe reported.
#[cfg(feature = "system")]
pub fn check_identity(host: &Host, capabilities: &Capabilities) -> Result<(), TransportError> {
    match host.identity.as_ref().and_then(|identity| {
        identity.mismatch(capabilities.machine_id.as_deref(), &capabilities.hostname)
    }) {
        Some(mismatch) => Err(TransportError::ExecFailed {
            host: host.name.clone(),
            message: format!(
                "not the machine the inventory describes: {mismatch}; nothing ran there"
            ),
        }),
        None => Ok(()),
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One host's probe result, ready to report.
#[derive(Debug, Clone, Serialize)]
pub struct HostCapabilities {
    /// Inventory name.
    pub host: String,
    /// What was measured, when the probe succeeded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    /// Job support classification.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jobs: Option<JobSupport>,
    /// Consequences an operator should know about.
    ///
    /// `default` beside the skip so that the published JSON Schema does not
    /// require a field this type omits: a host with nothing to warn about
    /// sends no `warnings` key, and a schema that demanded one would refuse
    /// the ordinary answer.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Why the probe failed, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Probes every host, with bounded concurrency.
#[cfg(feature = "system")]
pub async fn probe_all(
    transport: &dyn Transport,
    hosts: &[Host],
    max_concurrent: usize,
) -> Vec<HostCapabilities> {
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    let permits = Arc::new(Semaphore::new(max_concurrent.max(1)));
    let tasks = hosts.iter().map(|host| {
        let permits = Arc::clone(&permits);
        async move {
            let _permit = permits.acquire().await;
            match probe(transport, host).await {
                Ok(caps) => HostCapabilities {
                    host: host.name.clone(),
                    jobs: Some(caps.job_support()),
                    warnings: caps.warnings(),
                    capabilities: Some(caps),
                    error: None,
                },
                Err(e) => HostCapabilities {
                    host: host.name.clone(),
                    capabilities: None,
                    jobs: None,
                    warnings: Vec::new(),
                    error: Some(e.to_string()),
                },
            }
        }
    });
    futures::future::join_all(tasks).await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    #[cfg(feature = "system")]
    use crate::transport::LocalTransport;

    const LINUX: &str = "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=nvidia
nproc=32
path=/usr/bin:/bin
home=/home/user
";

    const MACOS: &str = "\
uname=Darwin arm64
host=laptop
sh=yes
setsid=no
setsid_wait=no
base64=-D
sha256=shasum -a 256
proc=no
machine_id=
boot_id=
home_fstype=
home_dev=/dev/disk1s1
linger=
kill_user_processes=
kill_user_conf=
gpu=none
nproc=10
path=/usr/bin:/bin
home=/Users/fixture
";

    const UNIVERSITY: &str = "\
uname=Linux x86_64
host=lab03
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=aaaa
boot_id=bbbb
home_fstype=nfs4
home_dev=fileserver:/export/home
linger=no
kill_user_processes=true
gpu=nvidia
nproc=16
path=/usr/bin
home=/home/user
";

    #[test]
    fn a_linux_host_with_util_linux_supports_jobs() {
        let c = Capabilities::parse(LINUX);
        assert!(c.has_setsid);
        assert!(c.setsid_wait);
        assert_eq!(c.base64_decode_flag.as_deref(), Some("-d"));
        assert_eq!(c.job_support(), JobSupport::Supported);
        assert!(c.warnings().is_empty(), "{:?}", c.warnings());
    }

    /// The delivery prerequisites are reported, and an older probe is not
    /// mistaken for a host that answered "no".
    ///
    /// `config check` has to be able to name a host that cannot be synced to
    /// *before* a transfer is attempted — an rsync error several minutes in is
    /// not a probe result. And the probe grew this line after hosts were
    /// already in the field, so a fixture with no `has_*` keys at all must
    /// produce no delivery warnings rather than five.
    #[test]
    fn the_delivery_prerequisites_are_reported_and_an_older_probe_is_not() {
        let with = Capabilities::parse(&format!(
            "{LINUX}has_rsync=no\nhas_curl=yes\nhas_wget=no\nhas_git=no\nhas_sudo=no\nhas_chezmoi=no\n"
        ));
        assert!(with.lacks("rsync"));
        assert!(with.has("curl"));
        let warnings = with.warnings();
        assert!(
            warnings.iter().any(|w| w.contains("no rsync")),
            "{warnings:?}"
        );
        assert!(
            warnings.iter().any(|w| w.contains("no git")),
            "{warnings:?}"
        );
        // curl is present, so the fetcher warning must not fire on wget alone.
        assert!(
            !warnings.iter().any(|w| w.contains("neither curl nor wget")),
            "{warnings:?}"
        );

        let older = Capabilities::parse(LINUX);
        assert!(older.tools.is_empty());
        assert!(!older.lacks("rsync"), "an unanswered question is not a no");
        assert!(!older.has("rsync"), "and it is not a yes either");
        assert!(
            older.warnings().is_empty(),
            "a host probed by an older client must not look broken: {:?}",
            older.warnings()
        );
    }

    #[test]
    fn a_host_without_setsid_is_unsupported_for_jobs_rather_than_degraded() {
        let c = Capabilities::parse(MACOS);
        assert!(!c.has_setsid);
        assert_eq!(c.job_support(), JobSupport::Unsupported);
        assert!(c.warnings().iter().any(|w| w.contains("no setsid")));
    }

    #[test]
    fn a_host_without_machine_id_is_unsupported_and_names_the_refusal() {
        let c = Capabilities::parse(&format!("{LINUX}machine_id=\n"));
        assert!(c.machine_id.is_none());
        assert_eq!(c.job_support(), JobSupport::Unsupported);
        let reason = c
            .job_unsupported_reason()
            .expect("missing machine id must explain the job refusal");
        assert!(reason.contains("stable machine id"), "{reason}");
        assert!(
            c.warnings()
                .iter()
                .any(|warning| warning.contains("Jobs are refused here")),
            "{:?}",
            c.warnings()
        );

        for machine_id in ["", " \t"] {
            let mut explicit = Capabilities::parse(LINUX);
            explicit.machine_id = Some(machine_id.to_owned());
            assert_eq!(
                explicit.job_support(),
                JobSupport::Unsupported,
                "machine id {machine_id:?} must not select a state root"
            );
            assert!(
                explicit
                    .warnings()
                    .iter()
                    .any(|warning| warning.contains("Jobs are refused here")),
                "machine id {machine_id:?}: {:?}",
                explicit.warnings()
            );
        }
    }

    #[test]
    fn the_no_setsid_warning_does_not_promise_run() {
        // Every face supervises a run and the supervision wrapper
        // refuses with `reason=no_setsid` before the payload starts, so a
        // warning that told the operator `run` still works sent them straight
        // into that refusal.
        let c = Capabilities::parse(MACOS);
        let warning = c
            .warnings()
            .into_iter()
            .find(|w| w.contains("no setsid"))
            .expect("no setsid warning");
        assert!(!warning.contains("run, ping"), "{warning}");
        assert!(warning.contains("`run` is refused here"), "{warning}");
        assert!(
            warning.contains("ping, status and sync still work"),
            "{warning}"
        );
    }

    #[test]
    fn the_coreutils_spelling_is_read_from_the_host_not_assumed() {
        let c = Capabilities::parse(MACOS);
        assert_eq!(c.base64_decode_flag.as_deref(), Some("-D"));
        assert_eq!(
            c.sha256.as_deref(),
            Some(["shasum".to_owned(), "-a".to_owned(), "256".to_owned()].as_slice())
        );
        assert_eq!(c.wire_command().decoder, ["base64", "-D"]);
        assert_eq!(
            c.wire_command_if_supported()
                .expect("the measured BSD decoder is usable")
                .decoder,
            ["base64", "-D"]
        );
        assert!(
            Capabilities::parse("base64=none")
                .wire_command_if_supported()
                .is_none()
        );
        assert!(
            Capabilities::parse("base64=untrusted")
                .wire_command_if_supported()
                .is_none()
        );
        assert!(
            Capabilities::parse("base64=untrusted")
                .warnings()
                .iter()
                .any(|warning| warning.contains("no recognised base64 decoder"))
        );
        assert_eq!(
            Capabilities::parse("base64=untrusted")
                .wire_command()
                .decoder,
            ["base64", "-d"]
        );
    }

    #[test]
    fn capability_probe_bootstrap_selects_a_decoder_before_running_the_script() {
        let command = bootstrap_wire_command("printf '%s' \"stdin:$(cat)\"");
        assert!(command.contains("base64 -d"));
        assert!(command.contains("base64 -D"));
        assert!(command.contains("sh -c '"));
        // Run through a real shell with stdin. The bootstrap must leave stdin
        // for the decoded script; piping the payload to `sh` would consume it.
        let output = std::process::Command::new("sh")
            .args(["-c", &command])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut child| {
                use std::io::Write;
                child
                    .stdin
                    .take()
                    .expect("stdin pipe")
                    .write_all(b"payload")?;
                child.wait_with_output()
            })
            .expect("portable bootstrap shell");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"stdin:payload");
    }

    #[test]
    fn an_nfs_home_is_detected_from_either_the_type_or_the_device() {
        let c = Capabilities::parse(UNIVERSITY);
        assert!(c.home_shared);
        assert!(
            c.warnings()
                .iter()
                .any(|w| w.contains("$HOME looks shared"))
        );

        // The device column alone is enough, which matters because `stat -f`
        // is not universal.
        assert!(looks_shared(None, Some("fileserver:/export/home")));
        assert!(looks_shared(Some("nfs4"), None));
        assert!(!looks_shared(Some("ext2/ext3"), Some("/dev/nvme0n1p2")));
    }

    #[test]
    fn logind_reaping_without_lingering_makes_jobs_unsupported() {
        let c = Capabilities::parse(UNIVERSITY);
        assert_eq!(c.kill_user_processes, Some(true));
        assert!(!c.lingering);
        assert_eq!(c.job_support(), JobSupport::Unsupported);
        assert!(
            c.warnings()
                .iter()
                .any(|w| w.contains("loginctl enable-linger"))
        );
    }

    #[test]
    fn the_runtime_logind_value_wins_over_the_configuration_file() {
        let text = "kill_user_processes=false\nkill_user_conf=yes\n";
        assert_eq!(Capabilities::parse(text).kill_user_processes, Some(false));
        let text = "kill_user_processes=\nkill_user_conf=yes\n";
        assert_eq!(Capabilities::parse(text).kill_user_processes, Some(true));
    }

    #[test]
    fn setsid_without_wait_is_degraded_rather_than_unsupported() {
        let text = "setsid=yes\nsetsid_wait=no\nproc=yes\nbase64=-d\nmachine_id=machine\n";
        let c = Capabilities::parse(text);
        assert_eq!(c.job_support(), JobSupport::Degraded);
    }

    /// The launch recipe does not need `python3`, but the liveness probe does:
    /// without it every poll reports `unknown` and no job here ever reaches a
    /// terminal status. That is a degradation of the answer, not of the
    /// launch, so the host is `Degraded` with the reason named — and an older
    /// probe that never asked about `python3` is not mistaken for a "no".
    #[test]
    fn a_host_without_python3_is_degraded_and_names_the_liveness_probe() {
        let c = Capabilities::parse(&format!("{LINUX}has_python3=no\n"));
        assert!(c.has_setsid && c.setsid_wait && c.has_proc);
        assert_eq!(c.job_support(), JobSupport::Degraded);
        let warnings = c.warnings();
        assert!(
            warnings.iter().any(|w| w == PYTHON3_LIVENESS_WARNING),
            "{warnings:?}"
        );
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("liveness probe") && w.contains("python3")),
            "{warnings:?}"
        );

        let with = Capabilities::parse(&format!("{LINUX}has_python3=yes\n"));
        assert_eq!(with.job_support(), JobSupport::Supported);
        let older = Capabilities::parse(LINUX);
        assert_eq!(older.job_support(), JobSupport::Supported);
        assert!(!older.warnings().iter().any(|w| w.contains("python3")));
    }

    #[test]
    fn a_partial_answer_still_parses() {
        let c = Capabilities::parse("uname=Linux x86_64\n");
        assert_eq!(c.uname, "Linux x86_64");
        assert!(!c.has_setsid);
    }

    #[test]
    fn a_host_with_a_gpu_tool_we_cannot_read_is_warned_about_and_not_ignored() {
        // Before this, a machine with an AMD card looked exactly like a machine
        // with none — an empty GPU column, and a scheduler placing work on the
        // strength of it.
        let rocm = Capabilities::parse("gpu=rocm\nsh=yes\n");
        assert_eq!(rocm.gpu_tool.as_deref(), Some("rocm"));
        let warning = rocm
            .warnings()
            .into_iter()
            .find(|w| w.contains("rocm"))
            .expect("no warning about an unreadable GPU tool");
        assert!(warning.contains("will not appear"), "{warning}");

        // And an NVIDIA host, which spacedeck can read, is not warned about.
        let nvidia = Capabilities::parse("gpu=nvidia\nsh=yes\n");
        assert!(!nvidia.warnings().iter().any(|w| w.contains("cannot query")));
    }

    #[test]
    fn an_unknown_key_from_a_newer_probe_is_ignored() {
        let c = Capabilities::parse("uname=X\nsomething_new=42\n");
        assert_eq!(c.uname, "X");
    }

    #[cfg(feature = "system")]
    #[tokio::test]
    async fn the_probe_script_runs_and_answers_on_this_machine() {
        // The probe has to survive a real shell, not just a fixture.
        let host = Host {
            name: "local".to_owned(),
            addr: "local".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        let caps = probe(&LocalTransport::new(), &host).await.unwrap();
        assert!(!caps.uname.is_empty(), "the probe returned no uname");
        assert!(caps.nproc >= 1);
        assert!(!caps.home.is_empty());
        // Whatever this machine is, the classification must be one of the three.
        assert!(matches!(
            caps.job_support(),
            JobSupport::Supported | JobSupport::Degraded | JobSupport::Unsupported
        ));
    }
}
