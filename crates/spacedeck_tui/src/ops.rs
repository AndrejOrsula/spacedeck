//! The seam between what the cockpit draws and where the data comes from.
//!
//! The TUI holds no fleet logic of its own. It asks a [`FleetOps`] for
//! snapshots and issues, and renders whatever it gets — which is what lets the
//! same view code run in two places that cannot share a transport.
//!
//! # Why this trait exists rather than a direct call
//!
//! `spacedeck_core`'s transport is russh over tokio, which does not build for
//! `wasm32-unknown-unknown`. Under WASM the core supplies *types* only — that is
//! exactly what the `system` feature gate buys — and the cockpit's data source
//! becomes the REST/WS API instead of an SSH session. Two implementations, one
//! trait, one view layer.
//!
//! The seam is also what makes the views testable: every test in this crate
//! renders against a canned implementation, with no host and no terminal.

use std::collections::BTreeMap;

use spacedeck::job::JobStatus;
use spacedeck::telemetry::HostSample;

/// One row of the jobs view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRow {
    /// The job.
    pub id: String,
    /// Where it runs.
    pub host: String,
    /// Its label, when the manifest gave it one.
    pub tag: Option<String>,
    /// The manifest it came from.
    pub manifest: Option<String>,
    /// Where it is in its life.
    pub status: JobStatus,
}

/// One row of the sync view.
///
/// Deserialisable because the HTTP data source reads these straight from
/// `/api/v1/sync` — the server's configuration is authoritative for the fleet
/// being driven, and a hand-written second parser is a second thing to keep in
/// step with the first.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SyncRow {
    /// Profile name.
    pub name: String,
    /// Push or pull.
    pub direction: String,
    /// The host-set expression it operates on.
    pub host_set: String,
}

/// One row of the sessions view.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionRow {
    /// The host it lives on.
    pub host: String,
    /// The session name.
    pub name: String,
    /// Which multiplexer.
    pub backend: String,
    /// Whether it has ended.
    pub exited: bool,
}

/// One host, as the *configuration* declares it rather than as it measured.
///
/// The Config view answers "what did I say about this fleet", which is a
/// different question from the Fleet view's "what is it doing" — and the
/// difference is where inventory drift lives.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ConfigHostRow {
    /// Inventory name.
    pub name: String,
    /// How this client reaches it.
    pub addr: String,
    /// Labels.
    pub tags: Vec<String>,
    /// Declared GPU count.
    pub gpus: u32,
    /// Schedulable slots.
    pub slots: u32,
    /// Whether the host refuses exec verbs.
    pub no_exec: bool,
    /// What the capability probe said, once it has been asked.
    pub probe: Option<String>,
}

/// One named group or tag, and what it resolves to.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SetRow {
    /// `@group` or `%tag`, as it is written.
    pub name: String,
    /// Which kind it is.
    pub kind: String,
    /// The hosts it names.
    pub members: Vec<String>,
}

/// One plan token waiting to be confirmed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PlanRow {
    /// The token.
    pub token: String,
    /// The verb it authorises.
    pub action: String,
    /// The line a person reads before approving.
    pub summary: String,
    /// Seconds until it expires.
    pub expires_in: i64,
}

/// How far back the idle mark looks.
///
/// An hour: long enough that a card between two jobs does not read as idle,
/// short enough that a card freed twenty minutes ago is visible as free.
pub const IDLE_WINDOW_MS: u64 = 60 * 60 * 1000;

/// One line of the ledger's totals.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LedgerRow {
    /// What the total is for: a manifest, an actor or a host.
    pub key: String,
    /// How many jobs were seen ending.
    pub jobs: u64,
    /// Slot-hours they occupied.
    pub slot_hours: f64,
}

/// One line of `doctor`'s report.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckRow {
    /// What was checked.
    pub name: String,
    /// `ok`, `warn` or `fail`.
    pub verdict: String,
    /// What was found.
    pub detail: String,
}

/// One record from the audit log, as history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HistoryRow {
    /// RFC 3339, UTC.
    pub at: String,
    /// The verb.
    pub action: String,
    /// The host set, as it was written.
    pub on: String,
    /// The argv, element by element.
    pub argv: Vec<String>,
    /// Whether it was only planned.
    pub plan_only: bool,
}

/// One job, in full — everything `job --json` returns.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JobDetail {
    /// The job.
    pub id: String,
    /// Where it ran.
    pub host: String,
    /// Where it is in its life.
    pub status: String,
    /// Its label.
    pub tag: Option<String>,
    /// The manifest it came from.
    pub manifest: Option<String>,
    /// The gang it belongs to.
    pub gang: Option<String>,
    /// Its exit code, once it has one.
    pub exit: Option<i32>,
    /// The last line the payload wrote to its result file.
    ///
    /// The ecosystem's result convention, and until now reachable only
    /// through `job --json`.
    pub result_line: Option<String>,
    /// What was run.
    pub argv: Vec<String>,
    /// Anything else worth showing, as label and value.
    pub extra: Vec<(String, String)>,
}

/// A slice of a job's log, plus where to read from next.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogChunk {
    /// The text read.
    pub text: String,
    /// The offset to ask for next time.
    pub next_offset: u64,
    /// The file generation, so a rotation is visible.
    pub generation: u64,
}

/// What a fan-out read came back with, and how much of the fleet it could
/// not ask.
///
/// A host that is switched off contributes no rows to `jobs` or `sessions`,
/// and that is right: a cockpit that goes blank because one machine rebooted is
/// worse than one with a gap. But a gap that is not *announced* is a lie by
/// omission — a job on the rebooted host simply vanishes from the table, and
/// "3 job(s), 1 active" reads as the whole truth. The count travels with the
/// rows so every face can say "and 2 host(s) could not be asked" next to them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing<T> {
    /// What the reachable hosts answered.
    pub rows: Vec<T>,
    /// How many hosts answered nothing at all.
    pub unreachable: usize,
}

impl<T> Listing<T> {
    /// A listing from hosts that all answered.
    #[must_use]
    pub fn complete(rows: Vec<T>) -> Self {
        Self {
            rows,
            unreachable: 0,
        }
    }
}

/// One host's answer to an interactive fan-out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRow {
    /// The hosts that gave this answer, folded.
    pub hosts: String,
    /// Their shared exit code.
    pub exit: Option<i32>,
    /// Their shared output.
    pub output: String,
}

/// What a `run` came back with.
///
/// A face may hold a wide run at its own plan gate rather than performing it,
/// and the cockpit has to be able to tell that apart from an answer: over HTTP
/// this used to arrive as an error saying "confirm from a shell", which made a
/// run past `autoconfirm_max_hosts` impossible from a phone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunAnswer {
    /// The run happened; these are the folded answers.
    Rows(Vec<RunRow>),
    /// The face's gate held it. Read the summary, then confirm with the token.
    NeedsConfirmation {
        /// The token that authorises exactly this call, once.
        token: String,
        /// The line a person reads before approving.
        summary: String,
    },
}

/// The future a [`FleetOps`] method returns.
///
/// `Send` off the web, and not on it. A browser is single-threaded and its
/// `fetch` futures hold `Rc` handles, so requiring `Send` there does not merely
/// fail to help — it makes the WASM implementation impossible to write. This
/// alias is where that difference between the two targets lives, and it is the
/// only place it does.
#[cfg(not(target_arch = "wasm32"))]
pub type OpsFuture<'a, T> = futures::future::BoxFuture<'a, T>;

/// The future a [`FleetOps`] method returns.
#[cfg(target_arch = "wasm32")]
pub type OpsFuture<'a, T> = futures::future::LocalBoxFuture<'a, T>;

/// Thread-safety, where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub trait Threadsafe: Send + Sync {}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync> Threadsafe for T {}

/// Thread-safety, where the target has none.
#[cfg(target_arch = "wasm32")]
pub trait Threadsafe {}

#[cfg(target_arch = "wasm32")]
impl<T> Threadsafe for T {}

/// The trend series per host: activity per point, oldest first, a gap where
/// the host was down.
pub type Trends = BTreeMap<String, Vec<Option<u64>>>;

/// A run's events as they arrive, for the Run view to fold line by line.
///
/// A standard-library channel rather than an async one, so the event loop can
/// drain it between frames with `try_recv` on any target.
pub type LiveRun = std::sync::mpsc::Receiver<spacedeck::contract::StreamEvent>;

/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::{FleetError as OpsError, FleetErrorKind as OpsErrorKind};

/// What the cockpit can ask of a fleet.
///
/// Deliberately small. Anything a view needs that is not here is a sign the
/// view is about to grow logic that belongs in the core.
pub trait FleetOps: Threadsafe {
    /// A telemetry snapshot of every host.
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>>;

    /// The trend behind each host's row: the last few points' activity from
    /// the telemetry ring, oldest first, a gap where the host was down.
    ///
    /// Asked after [`FleetOps::fleet`], which is what appends to the ring.
    /// Empty by default, for a source that keeps no history.
    fn trends(&self) -> OpsFuture<'_, Result<Trends, OpsError>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }

    /// Every job the fleet knows about.
    ///
    /// `all` includes the finished ones. It is a parameter rather than a filter
    /// on the answer because a finished job has left the target's active index,
    /// so listing them means reading job directories — a different, more
    /// expensive read that the default should not pay for.
    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>>;

    /// A slice of one job's log.
    ///
    /// `stderr` picks the stream. The two are captured into separate files,
    /// so there is no ordering between them and a combined view would
    /// invent one — which is why this is a toggle rather than a merge.
    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>>;

    /// The configured sync profiles.
    fn sync_profiles(&self) -> Vec<SyncRow>;

    /// A fan-out, folded.
    ///
    /// `cwd` and `env` are the Run view's other two fields, and they are
    /// parameters rather than something folded into `command` because they
    /// mean different things on the wire: a directory is entered by the script,
    /// and an environment name is carried as channel data on stdin
    /// so the value is in no argv on either machine. A backend that
    /// cannot honour one refuses rather than running the command without it.
    fn run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>>;

    /// Re-sends a run the face's gate held, with the token it minted.
    ///
    /// Defaulted to a plain run, because a backend that never holds one has
    /// nothing to confirm: the local faces gate in the cockpit itself, before
    /// a byte is sent.
    fn confirm_run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = plan_token;
        self.run(host_set, command, None, &[])
    }

    /// Start a run whose output arrives line by line, or say that this source
    /// cannot: `Ok(None)` means "use [`FleetOps::run`]", which every source
    /// supports. clush's `-bL` gathers by line as results arrive rather than
    /// after completion; over SSH that is `run --stream`'s event set, and the
    /// Run view folds each partial answer as it grows.
    ///
    /// # Errors
    ///
    /// The same refusals as [`FleetOps::run`] — an unknown set, a `no-exec`
    /// host, an environment name that is not set here.
    fn run_live(
        &self,
        _host_set: &str,
        _command: &[String],
        _cwd: Option<&str>,
        _env: &[String],
    ) -> Result<Option<LiveRun>, String> {
        Ok(None)
    }

    /// Stop a job.
    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, OpsError>>;

    /// How OpenSSH should be told to reach this host, or `None` if this
    /// backend cannot say.
    ///
    /// Deliberately *not* a russh session. An interactive login wants a pty,
    /// job control, `ProxyJump`, agent forwarding and every other thing
    /// `~/.ssh/config` already says — which the architecture names as authoritative for how
    /// to connect. Re-implementing that inside the cockpit would be a second,
    /// worse ssh client; shelling out to the real one costs nothing and
    /// inherits all of it.
    ///
    /// The answer is the inventory's `addr`, not the inventory *name*: the two
    /// differ whenever a host is keyed by something other than its ssh alias.
    fn ssh_target(&self, host: &str) -> Option<String>;

    /// Counts one use of `verb`, when the read-path counter is on.
    ///
    /// The cockpit's half of `.md` §6.1. The event loop calls this when
    /// a keystroke changes the view and for a `peek`, never for a timer
    /// refresh — the question is what the person opened, not how often the
    /// screen redrew. The default counts nothing: the canned backend has no
    /// configuration, and the browser cockpit has no file to write.
    fn note(&self, _verb: &str) {}

    // Everything below has a default that refuses, and that is the design.
    //
    // The cockpit runs against two backends with genuinely different reach: the
    // native one holds an inventory, a transport and a plan store, while the
    // browser one holds a URL and a token. A trait where every method had to be
    // written twice would either grow stubs nobody read or push `#[cfg]` into
    // the view layer, and the acceptance criterion is that `view.rs` never
    // learns which backend it is on. So the seam answers "this backend cannot"
    // in a sentence, the view renders the sentence, and both faces stay honest.

    /// Free capacity per host, which is a lease fact rather than a telemetry
    /// one and therefore its own read.
    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, u32>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("free slots")) })
    }

    /// Reachability for one host, as a sentence.
    fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = host;
        Box::pin(async move { Err(OpsError::unsupported("ping")) })
    }

    /// What the capability probe says about one host, as label and value.
    ///
    /// The rows are `(label, value)` rather than a struct because the two
    /// backends learn different things about a host and this pane prints
    /// whatever it is given.
    fn host_detail<'a>(
        &'a self,
        host: &'a str,
    ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
        let _ = host;
        Box::pin(async move { Err(OpsError::unsupported("host detail")) })
    }

    /// One job's full record.
    fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
        let _ = job;
        Box::pin(async move { Err(OpsError::unsupported("job detail")) })
    }

    /// The terminal sessions on every host.
    fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("sessions")) })
    }

    /// One session's visible pane, without attaching to it.
    fn peek<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = (host, session);
        Box::pin(async move { Err(OpsError::unsupported("peek")) })
    }

    /// The argv that attaches a terminal to a session, or `None` if this
    /// backend has no terminal to hand over.
    fn attach_argv(&self, host: &str, session: &str) -> Option<Vec<String>> {
        let _ = (host, session);
        None
    }

    /// What was run against this fleet, newest first.
    fn history(&self) -> OpsFuture<'_, Result<Vec<HistoryRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("history")) })
    }

    /// Manifest files the submit picker can offer.
    fn manifests(&self) -> Vec<String> {
        Vec::new()
    }

    /// Queue a manifest, or plan it.
    fn submit<'a>(
        &'a self,
        manifest: &'a str,
        token: &'a str,
        on: Option<&'a str>,
        plan: bool,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = (manifest, token, on, plan);
        Box::pin(async move { Err(OpsError::unsupported("submit")) })
    }

    /// Re-adopt a half-drained manifest.
    fn resume<'a>(&'a self, manifest: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = manifest;
        Box::pin(async move { Err(OpsError::unsupported("resume")) })
    }

    /// Run a sync profile, or plan it. The plan is a list of lines to show.
    fn sync<'a>(
        &'a self,
        profile: &'a str,
        on: Option<&'a str>,
        plan: bool,
    ) -> OpsFuture<'a, Result<Vec<String>, OpsError>> {
        let _ = (profile, on, plan);
        Box::pin(async move { Err(OpsError::unsupported("sync")) })
    }

    /// Whether this backend can read the inventory at all.
    ///
    /// The three inventory reads below return a `Vec` rather than a `Result`,
    /// and the default is empty — which over HTTP rendered the Config view's
    /// Hosts, Sets and New-host panes as *empty tables*, indistinguishable from
    /// an inventory with nothing in it. `write_host` had the refusal sentence
    /// this side needed and the reads had nowhere to put one; this is where the
    /// view learns to print it.
    fn reads_inventory(&self) -> bool {
        false
    }

    /// The inventory as configured, which is a different question from what
    /// the fleet is doing.
    fn config_hosts(&self) -> Vec<ConfigHostRow> {
        Vec::new()
    }

    /// Every group and tag, with its members.
    fn config_sets(&self) -> Vec<SetRow> {
        Vec::new()
    }

    /// Wake one host that is off.
    ///
    /// Mutating, and confirmed first whatever the count: a key pressed
    /// on the wrong row must not put a packet on the wire.
    fn wake<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = host;
        Box::pin(async move { Err(OpsError::unsupported("wake")) })
    }

    /// How many of each host's cards the ring saw idle through the window.
    ///
    /// A mark beside the trend column, on `gpus --idle`'s rule: a card counts
    /// only when every sample in the window is at or under the threshold.
    fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("idle GPUs")) })
    }

    /// Slot-hours over the window, by whatever the ledger totals by.
    fn ledger(&self) -> OpsFuture<'_, Result<Vec<LedgerRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("the ledger")) })
    }

    /// What this machine says about itself, as `doctor` reports it.
    fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("the self-check")) })
    }

    /// The plan tokens waiting to be confirmed.
    fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("plans")) })
    }

    /// Withdraw a plan token.
    fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = token;
        Box::pin(async move { Err(OpsError::unsupported("plans revoke")) })
    }

    /// `~/.ssh/config` aliases that are not in the inventory yet.
    ///
    /// Candidates for the host proposer, and nothing more: the inventory *is*
    /// the allowlist, so appearing here is not membership.
    fn candidate_hosts(&self) -> Vec<String> {
        Vec::new()
    }

    /// The block `config init --write` would add for this alias, as a preview.
    fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = alias;
        Box::pin(async move { Err(OpsError::unsupported("proposing a host")) })
    }

    /// Write a proposed host into the configuration.
    ///
    /// **Propose, never grant.** The refusal in the default is the important
    /// half: the inventory belongs to the machine running `serve`, and a phone
    /// driving a fleet over HTTP does not get to widen its own allowlist.
    fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = alias;
        Box::pin(async move {
            Err(OpsError::refused(
                "adding a host is refused from this backend: the inventory is the allowlist \
                 and it belongs to the machine holding the keys",
            ))
        })
    }

    /// The configuration file, for the editor.
    fn config_path(&self) -> Option<String> {
        None
    }

    /// Hosts an expression resolves to, for the confirmation modal.
    ///
    /// `None` when this backend cannot resolve without a round trip, in which
    /// case the modal names the expression rather than the hosts.
    fn resolve(&self, expression: &str) -> Option<Vec<String>> {
        let _ = expression;
        None
    }

    /// Above how many hosts a mutating action has to be confirmed.
    ///
    /// The same rail the CLI and MCP already share. Two by default,
    /// which is what an unconfigured fleet gets.
    fn autoconfirm_max_hosts(&self) -> usize {
        2
    }

    /// How often the Fleet and Jobs views re-read.
    fn refresh_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(5)
    }
}

/// The processes holding this host's GPUs, as host-detail rows.
///
/// One rendering for both backends: the native one samples the host itself and
/// the remote one reads the server's sample, and a detail pane that described
/// the same processes two ways would be two panes.
///
/// A host with no GPU, or one whose cards are free, contributes nothing —
/// which is what makes this safe to call unconditionally.
#[must_use]
pub fn gpu_process_rows(sample: &spacedeck::telemetry::HostSample) -> Vec<(String, String)> {
    sample
        .processes
        .iter()
        .map(|process| {
            (
                match process.gpu {
                    Some(index) => format!("gpu {index} pid {}", process.pid),
                    None => format!("gpu ? pid {}", process.pid),
                },
                format!(
                    "{} {} {}",
                    process.user.as_deref().unwrap_or("?"),
                    process
                        .memory_mb
                        .map_or_else(|| "?".to_owned(), |mb| format!("{mb} MiB")),
                    process.command,
                ),
            )
        })
        .collect()
}

/// A [`FleetOps`] that answers from canned data.
///
/// Not only a test double: it is how the view layer is developed and reviewed
/// without a fleet, and how a reader of these tests can see exactly what a
/// screen looks like for a given state.
#[derive(Debug, Default, Clone)]
pub struct CannedOps {
    /// Every verb `note` was given, so a test can read what was counted.
    pub noted: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    /// What `fleet` returns.
    pub hosts: Vec<HostSample>,
    /// What `jobs` returns.
    pub jobs: Vec<JobRow>,
    /// What `sync_profiles` returns.
    pub profiles: Vec<SyncRow>,
    /// Log text keyed by job id.
    pub logs: BTreeMap<String, String>,
    /// What `run` returns.
    pub run: Vec<RunRow>,
    /// When set, every call fails with this message.
    pub failure: Option<String>,
}

impl FleetOps for CannedOps {
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(self.hosts.clone()),
            }
        })
    }

    fn jobs(&self, _all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(Listing::complete(self.jobs.clone())),
            }
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        _stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
        Box::pin(async move {
            let whole = self.logs.get(job).cloned().unwrap_or_default();
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(whole.len());
            let text = whole[start..].to_owned();
            Ok(LogChunk {
                next_offset: whole.len() as u64,
                text,
                generation: 0,
            })
        })
    }

    fn sync_profiles(&self) -> Vec<SyncRow> {
        self.profiles.clone()
    }

    // The canned backend knows no inventory, so it answers with the name it
    // was given: enough for a test to assert that the effect carried the host
    // the cursor was on.
    fn ssh_target(&self, host: &str) -> Option<String> {
        Some(host.to_owned())
    }

    fn note(&self, verb: &str) {
        if let Ok(mut noted) = self.noted.lock() {
            noted.push(verb.to_owned());
        }
    }

    fn run<'a>(
        &'a self,
        _host_set: &'a str,
        _command: &'a [String],
        _cwd: Option<&'a str>,
        _env: &'a [String],
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone().into()),
                None => Ok(RunAnswer::Rows(self.run.clone())),
            }
        })
    }

    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
        Box::pin(async move { Ok(format!("cancelled {job}")) })
    }
}

#[cfg(feature = "native")]
mod native {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::{OpsError, Trends};

    use spacedeck::hostset::Allowlist;
    use spacedeck::jobs::JobClient;
    use spacedeck::ssh::SshTransport;
    use spacedeck::telemetry::Sampler;
    use spacedeck::{Config, Host, HostSet, Inventory};

    use super::{
        CheckRow, ConfigHostRow, FleetOps, HistoryRow, JobDetail, JobRow, LedgerRow, Listing,
        LogChunk, OpsFuture, PlanRow, RunAnswer, RunRow, SessionRow, SetRow, SyncRow,
        IDLE_WINDOW_MS,
    };

    /// The direct-SSH data source.
    pub struct NativeOps {
        config: Config,
        inventory: Inventory,
        transport: Arc<SshTransport>,
        hosts: Vec<Host>,
        sampler: std::sync::Arc<Sampler>,
        /// The telemetry ring the sampler appends to, read back for trends.
        ring: Option<spacedeck::ring::Ring>,
        /// Where plan tokens live, so the Config view can show and revoke them.
        plans: Option<spacedeck::plan::PlanStore>,
        /// The audit log, read back as history and as the Run view's recall.
        audit: Option<spacedeck::audit::AuditLog>,
        /// The configuration file, for `e` and for the host proposer.
        config_path: Option<std::path::PathBuf>,
        /// The read-path counter, when `[usage] enabled = true`.
        usage: Option<spacedeck::usage::UsageCounter>,
        /// What this session has already counted.
        ///
        /// The counter answers "which verbs does anyone use", and the
        /// cockpit's own answer is a keystroke: `j`, `k`, tab, tab, tab. One
        /// line per view switch made `usage.tsv` grow without bound on a
        /// cockpit left open, and made every reading of the file say that the
        /// TUI's views are the most-used part of the tool because they are the
        /// cheapest thing to press. Counted once per session per verb: a
        /// session that opened the Jobs view is the fact worth having, and the
        /// four hundred times it flipped back is not.
        counted: std::sync::Mutex<std::collections::BTreeSet<String>>,
    }

    impl NativeOps {
        /// Builds a data source over an inventory and a transport.
        ///
        /// # Errors
        ///
        /// When `@all` does not resolve — an inventory with no usable hosts is
        /// worth refusing at start-up rather than showing as an empty grid.
        pub fn new(
            config: Config,
            inventory: Inventory,
            transport: SshTransport,
        ) -> Result<Self, String> {
            let set = HostSet::resolve("@all", &inventory, Allowlist::Enforced)
                .map_err(|e| e.to_string())?;
            let hosts: Vec<Host> = set
                .hosts()
                .iter()
                .filter_map(|name| inventory.get(name).cloned())
                .collect();
            if hosts.is_empty() {
                return Err("the inventory has no hosts to show".to_owned());
            }
            let ring = spacedeck::ring::Ring::discover(config.defaults.ring_samples);
            let sampler = std::sync::Arc::new(
                Sampler::new(config.defaults.sampler_ttl).with_ring(ring.clone()),
            );
            let usage = spacedeck::usage::UsageCounter::if_enabled(&config.usage);
            Ok(Self {
                usage,
                config,
                inventory,
                transport: Arc::new(transport),
                hosts,
                sampler,
                ring,
                plans: spacedeck::plan::PlanStore::discover(),
                audit: spacedeck::audit::AuditLog::discover(),
                config_path: None,
                counted: std::sync::Mutex::new(std::collections::BTreeSet::new()),
            })
        }

        /// Tells the cockpit which file the configuration came from.
        ///
        /// Passed in rather than rediscovered, because the CLI already resolved
        /// `--config`, `$SPACEDECK_CONFIG` and the default in that order, and
        /// two answers to "which file is this" is one too many.
        #[must_use]
        pub fn with_config_path(mut self, path: Option<std::path::PathBuf>) -> Self {
            self.config_path = path;
            self
        }

        /// The hosts a set expression names, or an empty list if it does not
        /// resolve.
        ///
        /// Read-only: these are the hosts a view is about to *show*, so a host
        /// tagged `no-exec` is one of them.
        fn resolve_hosts(&self, expression: &str) -> Vec<Host> {
            self.resolve_with(expression, spacedeck::hostset::Usage::ReadOnly)
                .unwrap_or_default()
        }

        /// The hosts and the script a run needs, with the same rails the other
        /// faces apply: a fan-out typed into the Run view reaches the same
        /// fleet as one typed at a shell.
        fn prepare_run(
            &self,
            host_set: &str,
            command: &[String],
            cwd: Option<&str>,
            env: &[String],
        ) -> Result<(Vec<Host>, spacedeck::Script), String> {
            let hosts = self.exec_hosts(host_set)?;
            let mut script = spacedeck::Script::new(command.to_vec());
            if let Some(cwd) = cwd {
                script = script.with_cwd(cwd);
            }
            // Refused rather than sent empty, as `run --env` refuses: a command
            // running with a credential silently absent is the failure the
            // field exists to avoid. The rule is the core's; the wording is
            // this face's, because the field has a different name here.
            let carried = spacedeck::env::carried(env).map_err(|missing| {
                format!(
                    "env {}: not set in this environment, so there is nothing to carry",
                    missing.join(", ")
                )
            })?;
            for (name, value) in carried {
                script = script.with_secret_env(&name, value);
            }
            Ok((hosts, script))
        }

        /// The bounds every other face applies to a run.
        ///
        /// Left at the type's default this was *no* bound, and the cockpit had
        /// no way out of a command that hung.
        fn run_options(&self) -> spacedeck::exec::RunOptions {
            spacedeck::exec::RunOptions::for_commands(&self.config.defaults)
        }

        /// The deployment's half of a submit's options, as the other faces
        /// build it from the same configuration.
        fn submit_options(
            &self,
            token: Option<String>,
            drain_to_completion: bool,
        ) -> spacedeck::schedule::SubmitOptions {
            spacedeck::schedule::SubmitOptions {
                token,
                allow_degraded: false,
                drain_to_completion,
                retention_days: self.config.defaults.job_retention_days,
                concurrency: self.config.defaults.max_concurrent,
                env_passthrough: self.config.defaults.env_passthrough.clone(),
                max_tenants: Some(self.config.limits.max_tenants),
                sampler: Some(std::sync::Arc::clone(&self.sampler)),
            }
        }

        /// The hosts a verb may *run something on*: resolved, capped, and with
        /// the `no-exec` refusal the CLI and MCP faces apply.
        ///
        /// One function, because the cockpit had three copies of "resolve a
        /// set" and only `run` applied the rails — `submit` and `resume` would
        /// have placed work on a host tagged not to run things, and past the
        /// per-operation cap, from a keystroke.
        fn exec_hosts(&self, expression: &str) -> Result<Vec<Host>, String> {
            self.resolve_with(expression, spacedeck::hostset::Usage::Exec)
        }

        /// The cockpit's one call into the core resolver.
        ///
        /// `Allowlist::Enforced`, always: the cockpit has no
        /// `--unsafe-any-host` and is not going to grow one from a keystroke.
        fn resolve_with(
            &self,
            expression: &str,
            usage: spacedeck::hostset::Usage,
        ) -> Result<Vec<Host>, String> {
            spacedeck::hostset::resolve_hosts(
                expression,
                &self.inventory,
                Allowlist::Enforced,
                &self.config.limits,
                usage,
            )
            .map_err(|e| e.to_string())
        }

        /// Appends one record to the audit log, if there is one.
        ///
        /// The cockpit is a face like the other three, and for a while it was
        /// the one face whose mutating actions left no trace: a `run` typed
        /// here reached the same fleet as one typed at a shell and was in no
        /// trail. A failure to write is reported on the status line by the
        /// caller if it cares; the action has already happened.
        fn record(&self, entry: &spacedeck::audit::AuditEntry) {
            if let Some(log) = &self.audit {
                let _ = log.append(entry);
            }
        }

        /// The inventory entry for a name, refused the same way everywhere.
        fn host_named(&self, host: &str) -> Result<&Host, OpsError> {
            self.inventory.get(host).ok_or_else(|| {
                OpsError::not_found(format!("{host} is not in the inventory")).on_host(host)
            })
        }

        /// Finds the host holding a job, so a per-job read does not fan out
        /// twice.
        ///
        /// The search itself is the core's, and fanned out there: this face
        /// walked the fleet one host at a time, so opening a log with one
        /// machine switched off waited for its whole `connect_timeout` first.
        async fn host_of(&self, id: &spacedeck::job::JobId) -> Option<&Host> {
            let client = JobClient::new(self.transport.as_ref());
            spacedeck::ops::locate_job(
                &client,
                &self.hosts,
                id,
                spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
            )
            .await
            .map(|found| found.host)
        }
    }

    impl FleetOps for NativeOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, OpsError>> {
            Box::pin(async move {
                Ok(self
                    .sampler
                    .sample(
                        self.transport.as_ref(),
                        &self.hosts,
                        self.config.defaults.max_concurrent,
                    )
                    .await)
            })
        }

        fn trends(&self) -> OpsFuture<'_, Result<Trends, OpsError>> {
            Box::pin(async move {
                let Some(ring) = &self.ring else {
                    return Ok(BTreeMap::new());
                };
                Ok(self
                    .hosts
                    .iter()
                    .map(|host| {
                        let points = ring.read(&host.name);
                        (
                            host.name.clone(),
                            spacedeck::ring::series(
                                &points,
                                spacedeck::ring::TREND_POINTS,
                                spacedeck::ring::Point::activity,
                            ),
                        )
                    })
                    .collect())
            })
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let scope = if all {
                    spacedeck::launch::PollScope::All
                } else {
                    spacedeck::launch::PollScope::Active
                };
                // The core listing, like every other face (§15 S2). What this
                // loses along with the duplication: a `meta.json` read per job,
                // which cost one round trip each for a label the poll line
                // already carries — sixteen jobs on a loopback host took 1.10 s
                // against a 0.15 s baseline. An unreachable host still
                // contributes nothing rather than failing the whole view, and
                // is still counted, so the gap is announced rather than hidden.
                let listing = spacedeck::listing::list_jobs(
                    &client,
                    &self.hosts,
                    scope,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                    spacedeck::listing::Retention::Days(self.config.defaults.job_retention_days),
                )
                .await;
                let rows = listing
                    .rows
                    .into_iter()
                    .map(|row| JobRow {
                        id: row.job_id.to_string(),
                        host: row.host,
                        tag: row.tag,
                        manifest: row.manifest_id,
                        status: row.status,
                    })
                    .collect();
                Ok(Listing {
                    rows,
                    unreachable: listing.unreachable,
                })
            })
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            Box::pin(async move {
                let id = spacedeck::job::JobId::parse(job).map_err(|e| e.to_string())?;
                let client = JobClient::new(self.transport.as_ref());
                for host in &self.hosts {
                    let Ok(report) = client.poll(host, std::slice::from_ref(&id)).await else {
                        continue;
                    };
                    if !report.jobs.iter().any(|j| j.id == id) {
                        continue;
                    }
                    let slice = client.log(host, &id, stderr, offset, 64 * 1024).await?;
                    return Ok(LogChunk {
                        text: slice.text().into_owned(),
                        next_offset: slice.next_offset,
                        generation: slice.generation,
                    });
                }
                Err(OpsError::not_found(format!("no job {job} on any host")))
            })
        }

        fn note(&self, verb: &str) {
            let Some(counter) = &self.usage else {
                return;
            };
            // First time this session, or not at all. See `counted`.
            if let Ok(mut seen) = self.counted.lock() {
                if !seen.insert(verb.to_owned()) {
                    return;
                }
            }
            let _ = counter.note(spacedeck::audit::Face::Tui, verb);
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            let entry = self.inventory.get(host)?;
            // The same function the `shell` verb calls, so the two cannot
            // drift. Everything subtle about it — why the user is resolved
            // here rather than left to OpenSSH, why the alias is passed rather
            // than the hostname — is documented on `SshTransport::shell_argv`.
            let argv = self.transport.shell_argv(entry);
            argv.into_iter().nth(1)
        }

        fn sync_profiles(&self) -> Vec<SyncRow> {
            self.config
                .sync
                .iter()
                .map(|(name, profile)| SyncRow {
                    name: name.clone(),
                    direction: profile.direction.to_string(),
                    host_set: profile.host_set(name).unwrap_or_else(|_| "?".to_owned()),
                })
                .collect()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            Box::pin(async move {
                let (hosts, script) = self.prepare_run(host_set, command, cwd, env)?;
                let results = spacedeck::exec::run(
                    self.transport.as_ref(),
                    &hosts,
                    &script,
                    &spacedeck::WireCommand::default(),
                    &self.run_options(),
                )
                .await?;
                // Every field a replay needs, which this face used to omit:
                // a cockpit run replayed from `history` ran in the wrong
                // directory and without its credentials.
                let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
                self.record(&spacedeck::audit::AuditEntry::for_run(
                    spacedeck::audit::RunRecord {
                        face: spacedeck::audit::Face::Tui,
                        on: host_set,
                        hosts: &names,
                        argv: command,
                        cwd,
                        env,
                        script: None,
                        replay_of: None,
                    },
                ));
                Ok(RunAnswer::Rows(
                    spacedeck::contract::fold_results(&results)
                        .iter()
                        .map(|fold| RunRow {
                            hosts: fold.label(),
                            exit: fold.exit,
                            output: fold.output.clone(),
                        })
                        .collect(),
                ))
            })
        }

        fn run_live(
            &self,
            host_set: &str,
            command: &[String],
            cwd: Option<&str>,
            env: &[String],
        ) -> Result<Option<super::LiveRun>, String> {
            let (hosts, script) = self.prepare_run(host_set, command, cwd, env)?;
            let (tx, rx) = std::sync::mpsc::channel();
            let (events, mut incoming) = tokio::sync::mpsc::channel(256);
            let transport = Arc::clone(&self.transport);
            let options = self.run_options();
            let audit = self.audit.clone();
            let on = host_set.to_owned();
            let argv = command.to_vec();
            let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
            let cwd = cwd.map(str::to_owned);
            let env = env.to_vec();
            // The run itself, on the runtime; the events cross to the event
            // loop's channel as they come, and the trail is written when the
            // run ends, as the one-shot path writes it.
            tokio::spawn(async move {
                let forward = async {
                    while let Some(event) = incoming.recv().await {
                        if tx.send(event).is_err() {
                            break;
                        }
                    }
                };
                let wire = spacedeck::WireCommand::default();
                let run = spacedeck::exec::run_streamed(
                    transport.as_ref(),
                    &hosts,
                    &script,
                    &wire,
                    &options,
                    events,
                );
                let ((), _finished) = tokio::join!(forward, run);
                if let Some(log) = audit {
                    let _ = log.append(&spacedeck::audit::AuditEntry::for_run(
                        spacedeck::audit::RunRecord {
                            face: spacedeck::audit::Face::Tui,
                            on: &on,
                            hosts: &names,
                            argv: &argv,
                            cwd: cwd.as_deref(),
                            env: &env,
                            script: None,
                            replay_of: None,
                        },
                    ));
                }
            });
            Ok(Some(rx))
        }

        fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                // The selector rule is core's, so the cockpit finds the
                // same job the command line would.
                let selector =
                    spacedeck::jobs::CancelSelector::from_parts(Some(job), None, None, false)
                        .map_err(|e| e.to_string())?;
                let client = JobClient::new(self.transport.as_ref());
                let targets =
                    spacedeck::jobs::resolve_cancel(&client, &self.hosts, &selector).await;
                let Some((host, id)) = targets.first() else {
                    return Err(OpsError::not_found(format!("no job {job} on any host")));
                };
                let outcome = client
                    .cancel(host, id, spacedeck::launch::DEFAULT_KILL_GRACE_SECS)
                    .await?;
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "cancel")
                        .on(&host.name)
                        .hosts([host.name.clone()])
                        .argv([job.to_owned()]),
                );
                Ok(format!("{job} on {}: {outcome:?}", host.name))
            })
        }

        fn free_slots(
            &self,
        ) -> OpsFuture<'_, Result<std::collections::BTreeMap<String, u32>, OpsError>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                // Leases, which is what capacity means. This pane used
                // to count the non-terminal jobs a poll returned instead, and
                // that is a different question: a slot another operator is
                // holding showed here as free.
                let capacity = spacedeck::ops::capacity(
                    &client,
                    &self.hosts,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                )
                .await;
                Ok(capacity
                    .iter()
                    .map(|host| (host.host.clone(), host.free()))
                    .collect())
            })
        }

        fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let entry = self.host_named(host)?;
                let pong = spacedeck::ops::ping(self.transport.as_ref(), entry).await?;
                Ok(format!("{host}: answered in {} ms", pong.elapsed_ms))
            })
        }

        fn host_detail<'a>(
            &'a self,
            host: &'a str,
        ) -> OpsFuture<'a, Result<Vec<(String, String)>, OpsError>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(
                        OpsError::not_found(format!("{host} is not in the inventory"))
                            .on_host(host),
                    );
                };
                let mut facts = vec![
                    ("addr".to_owned(), entry.addr.clone()),
                    ("tags".to_owned(), entry.tags.join(", ")),
                    ("slots".to_owned(), entry.slots.to_string()),
                    ("gpus (declared)".to_owned(), entry.gpus.to_string()),
                ];
                // A probe rather than a re-read of the configuration: the point
                // of this pane is the difference between the two.
                match spacedeck::capability::probe(self.transport.as_ref(), entry).await {
                    Ok(caps) => {
                        facts.push(("jobs".to_owned(), format!("{:?}", caps.job_support())));
                        facts.push(("uname".to_owned(), caps.uname.clone()));
                        facts.push(("hostname".to_owned(), caps.hostname.clone()));
                        facts.push(("nproc".to_owned(), caps.nproc.to_string()));
                        facts.push((
                            "gpus (measured)".to_owned(),
                            caps.gpu_count
                                .map_or_else(|| "-".to_owned(), |n| n.to_string()),
                        ));
                        facts.push(("path".to_owned(), caps.path.clone()));
                        let missing: Vec<&str> = ["rsync", "curl", "git", "sudo", "chezmoi"]
                            .into_iter()
                            .filter(|tool| caps.lacks(tool))
                            .collect();
                        if !missing.is_empty() {
                            facts.push(("missing".to_owned(), missing.join(", ")));
                        }
                        for (index, warning) in caps.warnings().into_iter().enumerate() {
                            facts.push((format!("warning {}", index + 1), warning));
                        }
                    }
                    // Unreachable is a fact about the host, not a failure of
                    // this pane: the row exists, and saying so beats an error
                    // where a detail view should be.
                    Err(error) => facts.push(("probe".to_owned(), error.to_string())),
                }
                // Who is on the card, from the sweep this cockpit is already
                // running: the question before asking for a machine's GPUs is
                // whether somebody else is on it.
                let sampled = self
                    .sampler
                    .sample(self.transport.as_ref(), std::slice::from_ref(entry), 1)
                    .await;
                if let Some(sample) = sampled.first() {
                    facts.extend(super::gpu_process_rows(sample));
                }
                Ok(facts)
            })
        }

        fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, OpsError>> {
            Box::pin(async move {
                let id = spacedeck::job::JobId::parse(job).map_err(|e| e.to_string())?;
                let Some(host) = self.host_of(&id).await else {
                    return Err(OpsError::not_found(format!("no job {job} on any host")));
                };
                let client = JobClient::new(self.transport.as_ref());
                let meta = client.meta(host, &id).await?;
                let report = client.poll(host, std::slice::from_ref(&id)).await?;
                let status = report
                    .jobs
                    .iter()
                    .find(|j| j.id == id)
                    .map(|j| j.reconcile(&report.boot_id));
                // The supervisor's own record, which is where `result_line`
                // lives — the ecosystem's result convention, and until now
                // reachable only through `job --json`.
                let outcome = client.outcome(host, &id).await.unwrap_or_default();
                let mut extra: Vec<(String, String)> = vec![
                    ("owner".to_owned(), meta.owner.clone()),
                    ("submitted".to_owned(), meta.submitted_at.clone()),
                ];
                if let Some(started) = &outcome.started_at {
                    extra.push(("started".to_owned(), started.clone()));
                }
                if let Some(ended) = &outcome.ended_at {
                    extra.push(("ended".to_owned(), ended.clone()));
                }
                if let Some(rank) = meta.rank {
                    extra.push(("rank".to_owned(), rank.to_string()));
                }
                extra.extend(meta.axes.iter().map(|(k, v)| (k.clone(), v.clone())));
                Ok(JobDetail {
                    id: job.to_owned(),
                    host: host.name.clone(),
                    status: status
                        .as_ref()
                        .map_or_else(|| "unknown".to_owned(), ToString::to_string),
                    tag: meta.tag.clone(),
                    manifest: meta.manifest_id.clone(),
                    gang: meta.gang_id.clone(),
                    exit: match status {
                        Some(spacedeck::job::JobStatus::Exited(code)) => Some(code),
                        _ => None,
                    },
                    result_line: outcome.result_line.clone(),
                    // The argv is not in `meta.json`: the payload is delivered
                    // base64-encoded and the record keeps identity rather than
                    // the script. Saying nothing beats reconstructing it.
                    argv: Vec::new(),
                    extra,
                })
            })
        }

        fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                // The sweep is the core's; the rows are this view's. A host
                // that cannot be reached contributes nothing and is counted,
                // which is the same everywhere because it happens once.
                let sweep = spacedeck::ops::sessions(
                    &client,
                    &self.hosts,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                )
                .await;
                Ok(Listing {
                    rows: sweep
                        .sightings
                        .iter()
                        .map(|sighting| SessionRow {
                            host: sighting.host.clone(),
                            name: sighting.session.name.clone(),
                            backend: sighting.session.backend.as_str().to_owned(),
                            exited: sighting.session.exited,
                        })
                        .collect(),
                    unreachable: sweep.unreachable,
                })
            })
        }

        fn peek<'a>(
            &'a self,
            host: &'a str,
            session: &'a str,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let entry = self.host_named(host)?;
                let client = JobClient::new(self.transport.as_ref());
                // The multiplexer is resolved by listing, as the other two
                // faces have always resolved it. This one asked zellij for
                // every session, so a tmux session listed one pane away could
                // not be read from the pane that listed it.
                let peek = spacedeck::ops::peek_session(
                    &client,
                    entry,
                    session,
                    None,
                    spacedeck::ops::DEFAULT_PEEK_LINES,
                )
                .await?;
                Ok(peek.text)
            })
        }

        fn attach_argv(&self, host: &str, session: &str) -> Option<Vec<String>> {
            let entry = self.inventory.get(host)?;
            let resolved = self.transport.resolve(entry);
            let local = std::env::var("USER").unwrap_or_default();
            // The user spacedeck itself would connect as, stated only when
            // `ssh` would not arrive at the same one — otherwise the printed
            // line logs in as whoever runs it, whose $HOME holds none of the
            // sessions just listed.
            let user = (resolved.user != local).then(|| resolved.user.clone());
            Some(spacedeck::session::attach_command(
                spacedeck::session::Backend::Zellij,
                &entry.addr,
                session,
                user.as_deref(),
            ))
        }

        fn history(&self) -> OpsFuture<'_, Result<Vec<HistoryRow>, OpsError>> {
            Box::pin(async move {
                let Some(log) = &self.audit else {
                    return Ok(Vec::new());
                };
                let actor = std::env::var("USER").unwrap_or_default();
                let entries = log
                    .read(200, &|entry| {
                        !entry.plan_only && (actor.is_empty() || entry.actor == actor)
                    })
                    .map_err(|e| e.to_string())?;
                Ok(entries
                    .into_iter()
                    .map(|entry| HistoryRow {
                        at: entry.at,
                        action: entry.action,
                        on: entry.on.unwrap_or_default(),
                        argv: entry.argv,
                        plan_only: entry.plan_only,
                    })
                    .collect())
            })
        }

        fn manifests(&self) -> Vec<String> {
            let mut out = Vec::new();
            for dir in &self.config.tui.manifest_dirs {
                let expanded = if let Some(rest) = dir.strip_prefix("~/") {
                    std::env::var("HOME")
                        .map_or_else(|_| dir.clone(), |home| format!("{home}/{rest}"))
                } else {
                    dir.clone()
                };
                let Ok(entries) = std::fs::read_dir(&expanded) else {
                    continue;
                };
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().is_some_and(|e| e == "toml") {
                        out.push(path.display().to_string());
                    }
                }
            }
            out.sort();
            out
        }

        fn sync<'a>(
            &'a self,
            profile: &'a str,
            on: Option<&'a str>,
            plan: bool,
        ) -> OpsFuture<'a, Result<Vec<String>, OpsError>> {
            Box::pin(async move {
                let found = spacedeck::sync::lookup(&self.config.sync, profile)
                    .map_err(|e| e.to_string())?;
                found.validate(profile).map_err(|e| e.to_string())?;
                let expression = match on {
                    Some(on) => on.to_owned(),
                    None => found.host_set(profile).map_err(|e| e.to_string())?,
                };
                let hosts = self.resolve_hosts(&expression);
                if hosts.is_empty() {
                    return Err(OpsError::not_found(format!(
                        "{expression} matched no hosts"
                    )));
                }
                let mut transfers = Vec::with_capacity(hosts.len());
                for host in &hosts {
                    transfers.push(
                        found
                            .transfer(profile, &host.name, &host.addr, plan)
                            .map_err(|e| e.to_string())?,
                    );
                }
                let outcomes = spacedeck::sync::execute_all(
                    &transfers,
                    &found.verify,
                    self.config.defaults.max_concurrent,
                )
                .await
                .map_err(|e| e.to_string())?;
                let mut entry =
                    spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "sync")
                        .on(&expression)
                        .hosts(hosts.iter().map(|h| h.name.clone()))
                        .argv([profile.to_owned()]);
                if plan {
                    entry = entry.plan_only();
                }
                self.record(&entry);
                Ok(outcomes
                    .iter()
                    .map(|outcome| {
                        let state = if outcome.ok() {
                            "ok"
                        } else if outcome.alias_unresolved().is_some() {
                            // Before `unreachable`, which it also satisfies:
                            // the host may be perfectly reachable and the name
                            // is what rsync's ssh could not resolve. Saying
                            // "unreachable" here is the false verdict the CLI
                            // spells out in full.
                            "alias unresolved"
                        } else if outcome.unreachable() {
                            "unreachable"
                        } else if outcome.source_absent() {
                            "source absent"
                        } else {
                            "failed"
                        };
                        let files = outcome
                            .stdout
                            .lines()
                            .find(|line| line.contains("Number of regular files transferred"))
                            .unwrap_or("")
                            .trim()
                            .to_owned();
                        format!("{:<14} {state}  {files}", outcome.host)
                    })
                    .collect())
            })
        }

        fn reads_inventory(&self) -> bool {
            true
        }

        fn config_hosts(&self) -> Vec<ConfigHostRow> {
            self.hosts
                .iter()
                .map(|host| ConfigHostRow {
                    name: host.name.clone(),
                    addr: host.addr.clone(),
                    tags: host.tags.clone(),
                    gpus: host.gpus,
                    slots: host.slots,
                    no_exec: host.is_no_exec(),
                    probe: None,
                })
                .collect()
        }

        fn config_sets(&self) -> Vec<SetRow> {
            let mut out: Vec<SetRow> = self
                .config
                .groups
                .keys()
                .map(|name| SetRow {
                    name: format!("@{name}"),
                    kind: "group".to_owned(),
                    members: self
                        .resolve_hosts(&format!("@{name}"))
                        .iter()
                        .map(|h| h.name.clone())
                        .collect(),
                })
                .collect();
            let mut tags: Vec<String> = self
                .hosts
                .iter()
                .flat_map(|h| h.tags.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            tags.sort();
            for tag in tags {
                out.push(SetRow {
                    members: self
                        .hosts
                        .iter()
                        .filter(|h| h.tags.contains(&tag))
                        .map(|h| h.name.clone())
                        .collect(),
                    name: format!("%{tag}"),
                    kind: "tag".to_owned(),
                });
            }
            out
        }

        fn wake<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(
                        OpsError::not_found(format!("{host} is not in the inventory"))
                            .on_host(host),
                    );
                };
                let packets = spacedeck::wake::packets_for(std::slice::from_ref(entry))
                    .map_err(|e| e.to_string())?;
                let sent = spacedeck::wake::send_locally(&packets);
                match sent.first() {
                    Some((_, None)) => Ok(format!(
                        "{host}: magic packet sent; the fleet view says when it answers"
                    )),
                    Some((_, Some(error))) => {
                        Err(OpsError::transport(format!("{host}: {error}"), false).on_host(host))
                    }
                    None => Err(
                        OpsError::transport(format!("{host}: nothing to send"), false)
                            .on_host(host),
                    ),
                }
            })
        }

        fn idle_gpus(&self) -> OpsFuture<'_, Result<BTreeMap<String, usize>, OpsError>> {
            Box::pin(async move {
                let Some(ring) = spacedeck::ring::Ring::discover(self.config.defaults.ring_samples)
                else {
                    // Not an error: a fleet with the ring off has no idleness
                    // to report, and a column that is simply blank says that
                    // better than a message nobody asked for.
                    return Ok(BTreeMap::new());
                };
                let names: Vec<String> = self.hosts.iter().map(|h| h.name.clone()).collect();
                let report = spacedeck::ring::idle_over(
                    &ring,
                    &names,
                    IDLE_WINDOW_MS,
                    spacedeck::ring::DEFAULT_IDLE_THRESHOLD,
                    spacedeck::ring::now_unix_ms(),
                );
                Ok(report
                    .hosts
                    .into_iter()
                    .filter(|host| !host.idle.is_empty())
                    .map(|host| (host.host, host.idle.len()))
                    .collect())
            })
        }

        fn ledger(&self) -> OpsFuture<'_, Result<Vec<LedgerRow>, OpsError>> {
            Box::pin(async move {
                let Some(ledger) = spacedeck::ledger::Ledger::discover() else {
                    return Ok(Vec::new());
                };
                let read = ledger
                    .read_counted(
                        spacedeck::ring::now_unix_ms(),
                        spacedeck::ledger::DEFAULT_DAYS,
                    )
                    .map_err(|e| e.to_string())?;
                Ok(
                    spacedeck::ledger::tally(&read.entries, spacedeck::ledger::By::Manifest)
                        .into_iter()
                        .map(|row| LedgerRow {
                            key: row.key,
                            jobs: row.jobs as u64,
                            slot_hours: row.slot_hours,
                        })
                        .collect(),
                )
            })
        }

        fn checks(&self) -> OpsFuture<'_, Result<Vec<CheckRow>, OpsError>> {
            Box::pin(async move {
                // This machine only: probing the fleet is a connection per
                // host, and the Config view is a description of what was
                // configured rather than a sweep.
                Ok(spacedeck::doctor::local_checks(Some(&self.config))
                    .into_iter()
                    .map(|check| CheckRow {
                        name: check.name,
                        verdict: check.verdict.to_string(),
                        detail: check.detail,
                    })
                    .collect())
            })
        }

        fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, OpsError>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Ok(Vec::new());
                };
                let now = spacedeck::plan::now_secs();
                // Off the async worker: the scan reads every file in the store
                // and deletes the expired ones, and the design allows the state root
                // to be a slow or networked `$HOME`.
                let store = store.clone();
                let pending = tokio::task::spawn_blocking(move || store.pending(now))
                    .await
                    .map_err(|e| e.to_string())?
                    .map_err(|e| e.to_string())?;
                Ok(pending
                    .into_iter()
                    .map(|plan| PlanRow {
                        expires_in: i64::try_from(plan.expires_at).unwrap_or(0)
                            - i64::try_from(now).unwrap_or(0),
                        token: plan.token,
                        action: plan.action,
                        summary: plan.summary,
                    })
                    .collect())
            })
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Err(OpsError::not_found(
                        "there is no plan store on this machine",
                    ));
                };
                match store.revoke(token) {
                    Ok(()) => {
                        self.record(
                            &spacedeck::audit::AuditEntry::new(
                                spacedeck::audit::Face::Tui,
                                "plans revoke",
                            )
                            .argv([token.to_owned()]),
                        );
                        Ok(format!("{token} revoked"))
                    }
                    Err(error) => Err(error.to_string().into()),
                }
            })
        }

        fn config_path(&self) -> Option<String> {
            self.config_path
                .as_ref()
                .map(|path| path.display().to_string())
        }

        fn resolve(&self, expression: &str) -> Option<Vec<String>> {
            HostSet::resolve(expression, &self.inventory, Allowlist::Enforced)
                .ok()
                .map(|set| set.hosts().to_vec())
        }

        fn autoconfirm_max_hosts(&self) -> usize {
            self.config.limits.autoconfirm_max_hosts
        }

        fn submit<'a>(
            &'a self,
            manifest: &'a str,
            token: &'a str,
            on: Option<&'a str>,
            plan: bool,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let text = std::fs::read_to_string(manifest)
                    .map_err(|e| format!("could not read {manifest}: {e}"))?;
                // Read, override, expand, resolve — in core. The exec
                // rails come with it: a job naming its own machine is confined
                // to it, and a `no-exec` host is refused rather than placed on.
                let prepared = spacedeck::schedule::prepare_submit(
                    &text,
                    on,
                    None,
                    &self.config.limits,
                    &|expression| self.exec_hosts(expression),
                )
                .map_err(|e| e.to_string())?;

                let mut entry =
                    spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "submit")
                        .on(&prepared.expression)
                        .hosts(prepared.hosts.iter().map(|h| h.name.clone()))
                        .argv([manifest.to_owned()]);
                if plan {
                    entry = entry.plan_only();
                }
                self.record(&entry);
                if plan {
                    return Ok(format!(
                        "{} — {} job(s) on {} candidate host(s): {}",
                        prepared.manifest.manifest.name,
                        prepared.planned.len(),
                        prepared.hosts.len(),
                        prepared
                            .hosts
                            .iter()
                            .map(|h| h.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }

                let client = JobClient::new(self.transport.as_ref());
                // Placed, not drained. A cockpit that blocked for the length of
                // a sweep is a cockpit that has stopped being one; the Jobs
                // view is where the rest of the story is told, and closing the
                // cockpit mid-drain leaves the jobs running.
                let submitted = spacedeck::schedule::submit_manifest(
                    &client,
                    &prepared,
                    &self.submit_options(Some(token.to_owned()), false),
                    // The ledger and the `job_done` hook, by construction: a
                    // submit from the cockpit reaches the same fleet as one
                    // from a shell, and used to leave no ledger line at all.
                    &spacedeck::schedule::Recorder::for_manifest(&prepared.manifest.manifest.name)
                        .with_job_done(self.config.hooks.job_done.clone()),
                )
                .await
                .map_err(|e| e.to_string())?;
                let report = match submitted {
                    spacedeck::schedule::Submitted::AlreadyDone { owner } => {
                        return Ok(format!(
                            "token {token} was already used by {owner}; nothing submitted"
                        ))
                    }
                    spacedeck::schedule::Submitted::Placed(placed) => placed.report,
                };
                Ok(format!(
                    "{}: {} placed, {} unplaced — watch them on the Jobs tab",
                    prepared.manifest.manifest.name,
                    report.running.len() + report.finished.len(),
                    report.unplaced.len()
                ))
            })
        }

        fn resume<'a>(&'a self, manifest: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let found = spacedeck::schedule::find_resumption(
                    &client,
                    &self.hosts,
                    manifest,
                    None,
                    &self.config.limits,
                    &|expression| self.exec_hosts(expression),
                )
                .await
                .map_err(|e| e.to_string())?;
                if found.remaining.is_empty() {
                    return Ok(format!(
                        "{manifest} (stored on {}): nothing left to place",
                        found.found_on
                    ));
                }
                let report = spacedeck::schedule::resume_manifest(
                    &client,
                    &found,
                    &self.submit_options(None, false),
                    &spacedeck::schedule::Recorder::for_manifest(&found.manifest.manifest.name)
                        .with_job_done(self.config.hooks.job_done.clone()),
                )
                .await?;
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "resume")
                        .on(&found.manifest.manifest.on)
                        .hosts(found.hosts.iter().map(|h| h.name.clone()))
                        .argv([manifest.to_owned()]),
                );
                Ok(format!(
                    "{manifest}: {} of {} remaining job(s) placed",
                    report.running.len() + report.finished.len(),
                    found.remaining.len()
                ))
            })
        }

        fn candidate_hosts(&self) -> Vec<String> {
            let Some(text) = ssh_config_text() else {
                return Vec::new();
            };
            let parsed = spacedeck::ssh::SshConfigFile::parse(&text);
            let mut out: Vec<String> = parsed
                .entries
                .iter()
                .flat_map(|entry| entry.patterns.clone())
                // A wildcard is refused rather than offered, exactly as
                // `config init` refuses it: a wildcard in an allowlist is not
                // an allowlist.
                .filter(|pattern| !pattern.contains('*') && !pattern.contains('?'))
                .filter(|pattern| self.inventory.get(pattern).is_none())
                .collect();
            out.sort();
            out.dedup();
            out
        }

        fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let text = ssh_config_text()
                    .ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
                let proposal = spacedeck::propose::propose_host(&text, alias)
                    .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?;
                if proposal.accepted == 0 {
                    return Err(OpsError::refused(format!(
                        "{alias} would be proposed commented out:\n{}",
                        proposal.rendered.trim()
                    )));
                }
                Ok(proposal.rendered)
            })
        }

        fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            Box::pin(async move {
                let Some(path) = self.config_path.clone() else {
                    return Err(OpsError::not_found("no configuration file to write to"));
                };
                let text = ssh_config_text()
                    .ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
                let proposal = spacedeck::propose::propose_host(&text, alias)
                    .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?;
                if proposal.accepted == 0 {
                    return Err(OpsError::refused(format!(
                        "{alias} is not something to add unreviewed; edit the file by hand"
                    )));
                }
                // Appended, never rewritten. The configuration is the operator's
                // file and holds comments this has no business reflowing, so the
                // block goes on the end exactly as `config init --write` renders
                // it and the operator moves it if they care where it sits.
                let mut current = std::fs::read_to_string(&path).unwrap_or_default();
                if !current.ends_with('\n') {
                    current.push('\n');
                }
                current.push('\n');
                current.push_str(proposal.rendered.trim_end());
                current.push('\n');
                // Through a temporary and a rename, keeping the file's own
                // permissions. This is a read-modify-write of the operator's
                // configuration — which *is* the allowlist — and the direct
                // `write` it replaces truncated first: an interrupted cockpit
                // left an empty `config.toml`, which reads as a fleet with no
                // hosts and an allowlist that permits nothing.
                spacedeck::statedir::replace_atomically(&path, current.as_bytes(), None)
                    .map_err(|e| format!("could not write {}: {e}", path.display()))?;
                // A grant of access is the one thing the trail must never miss.
                self.record(
                    &spacedeck::audit::AuditEntry::new(
                        spacedeck::audit::Face::Tui,
                        "config add-host",
                    )
                    .hosts([alias.to_owned()])
                    .argv([alias.to_owned(), path.display().to_string()]),
                );
                Ok(format!(
                    "{alias} added to {} — restart the cockpit to load it",
                    path.display()
                ))
            })
        }

        fn refresh_interval(&self) -> std::time::Duration {
            self.config.tui.refresh
        }
    }

    /// The user's `~/.ssh/config`, if there is one.
    fn ssh_config_text() -> Option<String> {
        let home = std::env::var_os("HOME")?;
        std::fs::read_to_string(std::path::PathBuf::from(home).join(".ssh").join("config")).ok()
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    mod tests {
        use super::{Inventory, NativeOps, SshTransport};
        use crate::FleetOps;

        /// Two hosts, one of them somewhere commands must not be run.
        const INVENTORY: &str = r#"
[limits]
max_hosts_per_op = 1

[hosts.edge]
[hosts.login]
tags = ["no-exec"]
"#;

        fn ops() -> NativeOps {
            let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
            // No connection is opened by construction, and none should be
            // opened by the calls below — the refusals happen first.
            let transport = SshTransport::from_user_config("nobody".to_owned());
            NativeOps::new(config, inventory, transport).unwrap()
        }

        #[tokio::test]
        async fn the_run_view_refuses_a_no_exec_host_like_every_other_face() {
            // The Run view is a fan-out with a text box in front of it. It
            // reaches the same fleet a shell does, so "it is only a view" is
            // not a reason for it to have a different blast radius — and for a
            // while it had neither this rail nor the next one.
            let error = ops()
                .run("login", &["true".to_owned()], None, &[])
                .await
                .expect_err("a no-exec host must be refused");
            assert!(error.message.contains("login"), "{error}");
            assert!(error.message.contains("no-exec"), "{error}");
        }

        #[tokio::test]
        async fn the_run_view_obeys_the_blast_radius_cap() {
            let error = ops()
                .run("edge,login", &["true".to_owned()], None, &[])
                .await
                .expect_err("two hosts against a cap of one must be refused");
            assert!(
                error.message.contains('2') && error.message.contains('1'),
                "{error}"
            );
        }
    }
}

#[cfg(feature = "native")]
pub use native::NativeOps;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::gpu_process_rows;
    use spacedeck::telemetry::{GpuProcess, HostSample};

    /// The methods `FleetOps` defaults to a refusal, and the backends that
    /// answer them for real.
    ///
    /// The audit's finding was that a defaulted method drifts without the
    /// compiler noticing: add one, implement it in the native backend, forget
    /// the HTTP one, and the cockpit silently says "not available from this
    /// backend" forever. Requiring all of them is the wrong fix — the two
    /// backends have genuinely different reach, and stubs nobody reads are
    /// worse than a refusal that is read. So the census is written down, and
    /// changing it is a deliberate edit rather than an omission.
    const DEFAULTED: &[&str] = &[
        "free_slots",
        "ping",
        "host_detail",
        "job_detail",
        "sessions",
        "peek",
        "history",
        "submit",
        "resume",
        "sync",
        "wake",
        "idle_gpus",
        "ledger",
        "checks",
        "plans",
        "revoke_plan",
        "propose_host",
    ];

    /// What the HTTP backend deliberately leaves refused, and why.
    ///
    /// Proposing a host reads the operator's own `~/.ssh/config`, which is a
    /// file on the machine holding the keys and not on the one holding the
    /// browser.
    const HTTP_LEAVES_REFUSED: &[&str] = &["propose_host"];

    /// The trait's own text, read as text.
    ///
    /// A test in the style of the server's route census: the source is the
    /// only place the defaults exist, so the source is what is read.
    fn defaulted_in_source() -> Vec<String> {
        let source = include_str!("ops.rs");
        let trait_start = source
            .find("pub trait FleetOps")
            .expect("the trait is in this file");
        let trait_end = source[trait_start..].find("\n}\n").expect("the trait ends") + trait_start;
        source[trait_start..trait_end]
            .split("\n    fn ")
            .skip(1)
            .filter(|method| method.contains("OpsError::unsupported("))
            .map(|method| {
                method
                    .split(['<', '('])
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_owned()
            })
            .collect()
    }

    /// Every refusal a backend gives for something it cannot do, checked as a
    /// contract rather than as a sentence.
    ///
    /// The `Transport` conformance suite's shape: one function that any
    /// implementation can be run through, so a second backend inherits the
    /// checks instead of restating them.
    #[cfg(feature = "native")]
    async fn conformance_a_refusal_is_typed_as_one(ops: &dyn super::FleetOps) {
        let refusals: Vec<(&str, super::OpsError)> = vec![
            ("free_slots", ops.free_slots().await.expect_err("refused")),
            ("ping", ops.ping("h").await.expect_err("refused")),
            (
                "host_detail",
                ops.host_detail("h").await.expect_err("refused"),
            ),
            (
                "job_detail",
                ops.job_detail("j").await.expect_err("refused"),
            ),
            ("sessions", ops.sessions().await.expect_err("refused")),
            ("peek", ops.peek("h", "s").await.expect_err("refused")),
            ("history", ops.history().await.expect_err("refused")),
            (
                "submit",
                ops.submit("m", "t", None, false)
                    .await
                    .expect_err("refused"),
            ),
            ("resume", ops.resume("m").await.expect_err("refused")),
            (
                "sync",
                ops.sync("p", None, false).await.expect_err("refused"),
            ),
            ("wake", ops.wake("h").await.expect_err("refused")),
            ("idle_gpus", ops.idle_gpus().await.expect_err("refused")),
            ("ledger", ops.ledger().await.expect_err("refused")),
            ("checks", ops.checks().await.expect_err("refused")),
            ("plans", ops.plans().await.expect_err("refused")),
            (
                "revoke_plan",
                ops.revoke_plan("tok").await.expect_err("refused"),
            ),
            (
                "propose_host",
                ops.propose_host("a").await.expect_err("refused"),
            ),
        ];
        assert_eq!(refusals.len(), DEFAULTED.len());
        for (name, error) in refusals {
            assert_eq!(
                error.kind,
                super::OpsErrorKind::Unsupported,
                "{name}: a backend that cannot do a thing says so as Unsupported"
            );
            assert!(
                !error.retryable,
                "{name}: asking a backend twice for something it cannot do is still no"
            );
            assert!(
                !error.message.is_empty(),
                "{name}: a refusal a person cannot read is not a refusal"
            );
        }
    }

    #[cfg(feature = "native")]
    #[tokio::test]
    async fn a_backend_that_takes_the_defaults_refuses_in_one_voice() {
        conformance_a_refusal_is_typed_as_one(&super::CannedOps::default()).await;
    }

    #[test]
    fn every_defaulted_method_is_in_the_census() {
        assert_eq!(defaulted_in_source(), DEFAULTED);
    }

    #[test]
    fn the_native_backend_answers_every_defaulted_method_for_real() {
        let source = include_str!("ops.rs");
        let native = &source[source
            .find("impl FleetOps for NativeOps")
            .expect("the native backend is in this file")..];
        for method in DEFAULTED {
            assert!(
                native.contains(&format!("fn {method}")),
                "the native backend leaves {method} refused, which is not what it is for"
            );
        }
    }

    #[test]
    fn the_http_backend_answers_every_defaulted_method_it_can_reach() {
        let source = include_str!("remote.rs");
        let http = &source[source
            .find("impl FleetOps for HttpOps")
            .expect("the HTTP backend is in that file")..];
        for method in DEFAULTED {
            let implemented = http.contains(&format!("fn {method}"));
            let excused = HTTP_LEAVES_REFUSED.contains(method);
            assert!(
                implemented != excused,
                "{method}: the HTTP backend and HTTP_LEAVES_REFUSED disagree; \
                 implement it or say here why it stays refused"
            );
        }
    }

    #[test]
    fn the_detail_pane_names_who_is_holding_each_card() {
        let sample = HostSample {
            host: "lab01".to_owned(),
            reachable: true,
            gpu_processes: 2,
            processes: vec![
                GpuProcess {
                    gpu: Some(0),
                    pid: 4021,
                    user: Some("kwame".to_owned()),
                    command: "/opt/conda/bin/python".to_owned(),
                    memory_mb: Some(2400),
                },
                // The owner `ps` would not say, which is exactly the case this
                // exists for: another user's process on a shared machine.
                GpuProcess {
                    gpu: Some(1),
                    pid: 991,
                    user: None,
                    command: "python".to_owned(),
                    memory_mb: None,
                },
            ],
            ..HostSample::default()
        };
        let rows = gpu_process_rows(&sample);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, "gpu 0 pid 4021");
        assert!(rows[0].1.contains("kwame"), "{rows:?}");
        assert!(rows[0].1.contains("2400 MiB"), "{rows:?}");
        assert_eq!(rows[1].0, "gpu 1 pid 991");
        assert!(rows[1].1.starts_with("? ?"), "{rows:?}");
    }

    #[test]
    fn a_host_with_nothing_on_its_cards_adds_no_rows() {
        // What makes this safe to call for every host: a GPU-less machine is a
        // first-class member of the fleet and its detail pane says nothing
        // about GPUs at all.
        let sample = HostSample {
            host: "vps1".to_owned(),
            reachable: true,
            ..HostSample::default()
        };
        assert!(gpu_process_rows(&sample).is_empty());
    }
}
