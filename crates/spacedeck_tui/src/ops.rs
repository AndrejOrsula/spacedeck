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

/// What the cockpit can ask of a fleet.
///
/// Deliberately small. Anything a view needs that is not here is a sign the
/// view is about to grow logic that belongs in the core.
pub trait FleetOps: Threadsafe {
    /// A telemetry snapshot of every host.
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, String>>;

    /// The trend behind each host's row: the last few points' activity from
    /// the telemetry ring, oldest first, a gap where the host was down.
    ///
    /// Asked after [`FleetOps::fleet`], which is what appends to the ring.
    /// Empty by default, for a source that keeps no history.
    fn trends(&self) -> OpsFuture<'_, Result<Trends, String>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }

    /// Every job the fleet knows about.
    ///
    /// `all` includes the finished ones. It is a parameter rather than a filter
    /// on the answer because a finished job has left the target's active index,
    /// so listing them means reading job directories — a different, more
    /// expensive read that the default should not pay for.
    fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, String>>;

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
    ) -> OpsFuture<'a, Result<LogChunk, String>>;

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
    ) -> OpsFuture<'a, Result<Vec<RunRow>, String>>;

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
    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, String>>;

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
    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, u32>, String>> {
        Box::pin(async move { Err(unsupported("free slots")) })
    }

    /// Reachability for one host, as a sentence.
    fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, String>> {
        let _ = host;
        Box::pin(async move { Err(unsupported("ping")) })
    }

    /// What the capability probe says about one host, as label and value.
    fn host_detail<'a>(
        &'a self,
        host: &'a str,
    ) -> OpsFuture<'a, Result<Vec<(String, String)>, String>> {
        let _ = host;
        Box::pin(async move { Err(unsupported("host detail")) })
    }

    /// One job's full record.
    fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, String>> {
        let _ = job;
        Box::pin(async move { Err(unsupported("job detail")) })
    }

    /// The terminal sessions on every host.
    fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, String>> {
        Box::pin(async move { Err(unsupported("sessions")) })
    }

    /// One session's visible pane, without attaching to it.
    fn peek<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
    ) -> OpsFuture<'a, Result<String, String>> {
        let _ = (host, session);
        Box::pin(async move { Err(unsupported("peek")) })
    }

    /// The argv that attaches a terminal to a session, or `None` if this
    /// backend has no terminal to hand over.
    fn attach_argv(&self, host: &str, session: &str) -> Option<Vec<String>> {
        let _ = (host, session);
        None
    }

    /// What was run against this fleet, newest first.
    fn history(&self) -> OpsFuture<'_, Result<Vec<HistoryRow>, String>> {
        Box::pin(async move { Err(unsupported("history")) })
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
    ) -> OpsFuture<'a, Result<String, String>> {
        let _ = (manifest, token, on, plan);
        Box::pin(async move { Err(unsupported("submit")) })
    }

    /// Re-adopt a half-drained manifest.
    fn resume<'a>(&'a self, manifest: &'a str) -> OpsFuture<'a, Result<String, String>> {
        let _ = manifest;
        Box::pin(async move { Err(unsupported("resume")) })
    }

    /// Run a sync profile, or plan it. The plan is a list of lines to show.
    fn sync<'a>(
        &'a self,
        profile: &'a str,
        on: Option<&'a str>,
        plan: bool,
    ) -> OpsFuture<'a, Result<Vec<String>, String>> {
        let _ = (profile, on, plan);
        Box::pin(async move { Err(unsupported("sync")) })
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

    /// The plan tokens waiting to be confirmed.
    fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, String>> {
        Box::pin(async move { Err(unsupported("plans")) })
    }

    /// Withdraw a plan token.
    fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, String>> {
        let _ = token;
        Box::pin(async move { Err(unsupported("plans revoke")) })
    }

    /// `~/.ssh/config` aliases that are not in the inventory yet.
    ///
    /// Candidates for the host proposer, and nothing more: the inventory *is*
    /// the allowlist, so appearing here is not membership.
    fn candidate_hosts(&self) -> Vec<String> {
        Vec::new()
    }

    /// The block `config init --write` would add for this alias, as a preview.
    fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, String>> {
        let _ = alias;
        Box::pin(async move { Err(unsupported("proposing a host")) })
    }

    /// Write a proposed host into the configuration.
    ///
    /// **Propose, never grant.** The refusal in the default is the important
    /// half: the inventory belongs to the machine running `serve`, and a phone
    /// driving a fleet over HTTP does not get to widen its own allowlist.
    fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, String>> {
        let _ = alias;
        Box::pin(async move {
            Err(
                "adding a host is refused from this backend: the inventory is the allowlist \
                 and it belongs to the machine holding the keys"
                    .to_owned(),
            )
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

/// The sentence a backend gives for something it cannot do.
///
/// One phrasing, so the refusals read as a deliberate boundary rather than as
/// several different things going wrong.
fn unsupported(what: &str) -> String {
    format!("{what} is not available from this backend")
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
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, String>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone()),
                None => Ok(self.hosts.clone()),
            }
        })
    }

    fn jobs(&self, _all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, String>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone()),
                None => Ok(Listing::complete(self.jobs.clone())),
            }
        })
    }

    fn logs<'a>(
        &'a self,
        job: &'a str,
        offset: u64,
        _stderr: bool,
    ) -> OpsFuture<'a, Result<LogChunk, String>> {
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
    ) -> OpsFuture<'a, Result<Vec<RunRow>, String>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone()),
                None => Ok(self.run.clone()),
            }
        })
    }

    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, String>> {
        Box::pin(async move { Ok(format!("cancelled {job}")) })
    }
}

#[cfg(feature = "native")]
mod native {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::Trends;

    use spacedeck::hostset::Allowlist;
    use spacedeck::jobs::JobClient;
    use spacedeck::ssh::SshTransport;
    use spacedeck::telemetry::Sampler;
    use spacedeck::{Config, Host, HostSet, Inventory};

    use super::{
        ConfigHostRow, FleetOps, HistoryRow, JobDetail, JobRow, Listing, LogChunk, OpsFuture,
        PlanRow, RunRow, SessionRow, SetRow, SyncRow,
    };

    /// The direct-SSH data source.
    pub struct NativeOps {
        config: Config,
        inventory: Inventory,
        transport: Arc<SshTransport>,
        hosts: Vec<Host>,
        sampler: Sampler,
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
            let sampler = Sampler::new(config.defaults.sampler_ttl).with_ring(ring.clone());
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
        fn resolve_hosts(&self, expression: &str) -> Vec<Host> {
            HostSet::resolve(expression, &self.inventory, Allowlist::Enforced)
                .map(|set| {
                    set.hosts()
                        .iter()
                        .filter_map(|name| self.inventory.get(name).cloned())
                        .collect()
                })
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
            for name in env {
                // Refused rather than sent empty, as `run --env` refuses: a
                // command running with a credential silently absent is the
                // failure the field exists to avoid.
                let value = std::env::vars()
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value)
                    .ok_or_else(|| {
                        format!(
                            "env {name}: no {name} in this environment, so there is nothing to carry"
                        )
                    })?;
                script = script.with_secret_env(name, value);
            }
            Ok((hosts, script))
        }

        /// The bounds every other face applies to a run.
        ///
        /// Left at the type's default this was *no* bound, and the cockpit had
        /// no way out of a command that hung.
        fn run_options(&self) -> spacedeck::exec::RunOptions {
            spacedeck::exec::RunOptions {
                max_concurrent: self.config.defaults.max_concurrent,
                timeout: self.config.defaults.command_timeout,
                ..spacedeck::exec::RunOptions::default()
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
            let set = HostSet::resolve(expression, &self.inventory, Allowlist::Enforced)
                .map_err(|e| e.to_string())?;
            let cap = self.config.limits.max_hosts_per_op;
            if set.len() > cap {
                return Err(spacedeck::exec::ExecError::TooManyHosts {
                    count: set.len(),
                    cap,
                }
                .to_string());
            }
            let hosts: Vec<Host> = set
                .hosts()
                .iter()
                .filter_map(|name| self.inventory.get(name).cloned())
                .collect();
            if hosts.is_empty() {
                return Err(format!("{expression} matched no hosts"));
            }
            if let Some(refusal) = spacedeck::inventory::no_exec_refusal(&hosts) {
                return Err(refusal);
            }
            Ok(hosts)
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

        /// Finds the host holding a job, so a per-job read does not fan out
        /// twice.
        async fn host_of(&self, id: &spacedeck::job::JobId) -> Option<&Host> {
            let client = JobClient::new(self.transport.as_ref());
            for host in &self.hosts {
                let Ok(report) = client.poll(host, std::slice::from_ref(id)).await else {
                    continue;
                };
                if report.jobs.iter().any(|j| j.id == *id) {
                    return Some(host);
                }
            }
            None
        }
    }

    impl FleetOps for NativeOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, String>> {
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

        fn trends(&self) -> OpsFuture<'_, Result<Trends, String>> {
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

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, String>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let scope = if all {
                    spacedeck::launch::PollScope::All
                } else {
                    spacedeck::launch::PollScope::Active
                };
                // Fanned out, not walked: a fleet with nine unreachable hosts
                // paid nine connect timeouts in a row on every refresh, which
                // is a Jobs view that takes a minute to answer.
                // A loop rather than a closure: a closure here has to satisfy
                // a higher-ranked bound the borrow of `client` cannot meet.
                let client = &client;
                let mut pending = Vec::with_capacity(self.hosts.len());
                for host in &self.hosts {
                    pending.push(async move { (host, client.poll_scoped(host, &[], scope).await) });
                }
                let reports = spacedeck::fanout::buffered(
                    pending,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                )
                .await;
                let mut rows = Vec::new();
                let mut unreachable = 0;
                for (host, report) in reports {
                    // An unreachable host contributes nothing rather than
                    // failing the whole view: a cockpit that goes blank because
                    // one machine rebooted is worse than one with a gap. It is
                    // counted, though, so the gap is announced.
                    let Ok(report) = report else {
                        unreachable += 1;
                        continue;
                    };
                    for observation in &report.jobs {
                        let meta = client.meta(host, &observation.id).await.ok();
                        rows.push(JobRow {
                            id: observation.id.to_string(),
                            host: host.name.clone(),
                            tag: meta.as_ref().and_then(|m| m.tag.clone()),
                            manifest: meta.and_then(|m| m.manifest_id),
                            status: observation.reconcile(&report.boot_id),
                        });
                    }
                }
                rows.sort_by(|a, b| a.id.cmp(&b.id));
                Ok(Listing { rows, unreachable })
            })
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, String>> {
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
                    let slice = client
                        .log(host, &id, stderr, offset, 64 * 1024)
                        .await
                        .map_err(|e| e.to_string())?;
                    return Ok(LogChunk {
                        text: slice.text().into_owned(),
                        next_offset: slice.next_offset,
                        generation: slice.generation,
                    });
                }
                Err(format!("no job {job} on any host"))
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
        ) -> OpsFuture<'a, Result<Vec<RunRow>, String>> {
            Box::pin(async move {
                let (hosts, script) = self.prepare_run(host_set, command, cwd, env)?;
                let results = spacedeck::exec::run(
                    self.transport.as_ref(),
                    &hosts,
                    &script,
                    &spacedeck::WireCommand::default(),
                    &self.run_options(),
                )
                .await
                .map_err(|e| e.to_string())?;
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "run")
                        .on(host_set)
                        .hosts(hosts.iter().map(|h| h.name.clone()))
                        .argv(command.to_vec()),
                );
                Ok(spacedeck::contract::fold_results(&results)
                    .iter()
                    .map(|fold| RunRow {
                        hosts: fold.label(),
                        exit: fold.exit,
                        output: fold.output.clone(),
                    })
                    .collect())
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
                    let _ = log.append(
                        &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "run")
                            .on(on)
                            .hosts(names)
                            .argv(argv),
                    );
                }
            });
            Ok(Some(rx))
        }

        fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, String>> {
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
                    let outcome = client
                        .cancel(host, &id, spacedeck::launch::DEFAULT_KILL_GRACE_SECS)
                        .await
                        .map_err(|e| e.to_string())?;
                    self.record(
                        &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "cancel")
                            .on(&host.name)
                            .hosts([host.name.clone()])
                            .argv([job.to_owned()]),
                    );
                    return Ok(format!("{job} on {}: {outcome:?}", host.name));
                }
                Err(format!("no job {job} on any host"))
            })
        }

        fn free_slots(
            &self,
        ) -> OpsFuture<'_, Result<std::collections::BTreeMap<String, u32>, String>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let client = &client;
                let mut pending = Vec::with_capacity(self.hosts.len());
                for host in &self.hosts {
                    pending.push(async move { (host, client.poll(host, &[]).await) });
                }
                let reports = spacedeck::fanout::buffered(
                    pending,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                )
                .await;
                let mut out = std::collections::BTreeMap::new();
                for (host, report) in reports {
                    // Occupancy is read from the host rather than remembered
                    // here, so a second operator's jobs are visible.
                    let used: u32 = report
                        .map_or(0, |report| {
                            report
                                .jobs
                                .iter()
                                .filter(|job| !job.reconcile(&report.boot_id).is_terminal())
                                .count()
                        })
                        .try_into()
                        .unwrap_or(u32::MAX);
                    out.insert(host.name.clone(), host.slots.saturating_sub(used));
                }
                Ok(out)
            })
        }

        fn ping<'a>(&'a self, host: &'a str) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(format!("{host} is not in the inventory"));
                };
                let started = std::time::Instant::now();
                let script = spacedeck::Script::new(["true"]);
                let results = spacedeck::exec::run(
                    self.transport.as_ref(),
                    std::slice::from_ref(entry),
                    &script,
                    &spacedeck::WireCommand::default(),
                    &spacedeck::exec::RunOptions::default(),
                )
                .await
                .map_err(|e| e.to_string())?;
                let elapsed = started.elapsed().as_millis();
                match results.first() {
                    Some(result) if result.error.is_none() => {
                        Ok(format!("{host}: answered in {elapsed} ms"))
                    }
                    Some(result) => Err(format!(
                        "{host}: {}",
                        result.error.as_deref().unwrap_or("unreachable")
                    )),
                    None => Err(format!("{host}: no answer")),
                }
            })
        }

        fn host_detail<'a>(
            &'a self,
            host: &'a str,
        ) -> OpsFuture<'a, Result<Vec<(String, String)>, String>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(format!("{host} is not in the inventory"));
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
                Ok(facts)
            })
        }

        fn job_detail<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<JobDetail, String>> {
            Box::pin(async move {
                let id = spacedeck::job::JobId::parse(job).map_err(|e| e.to_string())?;
                let Some(host) = self.host_of(&id).await else {
                    return Err(format!("no job {job} on any host"));
                };
                let client = JobClient::new(self.transport.as_ref());
                let meta = client.meta(host, &id).await.map_err(|e| e.to_string())?;
                let report = client
                    .poll(host, std::slice::from_ref(&id))
                    .await
                    .map_err(|e| e.to_string())?;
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

        fn sessions(&self) -> OpsFuture<'_, Result<Listing<SessionRow>, String>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let client = &client;
                let mut pending = Vec::with_capacity(self.hosts.len());
                for host in &self.hosts {
                    pending.push(async move { (host, client.sessions(host).await) });
                }
                let answers = spacedeck::fanout::buffered(
                    pending,
                    spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
                )
                .await;
                let mut rows = Vec::new();
                let mut unreachable = 0;
                for (host, sessions) in answers {
                    // A host that cannot be reached contributes nothing rather
                    // than failing the view, as everywhere else here — and is
                    // counted, as everywhere else here.
                    let Ok(sessions) = sessions else {
                        unreachable += 1;
                        continue;
                    };
                    for session in sessions {
                        rows.push(SessionRow {
                            host: host.name.clone(),
                            name: session.name.clone(),
                            backend: session.backend.as_str().to_owned(),
                            exited: session.exited,
                        });
                    }
                }
                Ok(Listing { rows, unreachable })
            })
        }

        fn peek<'a>(
            &'a self,
            host: &'a str,
            session: &'a str,
        ) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let Some(entry) = self.inventory.get(host) else {
                    return Err(format!("{host} is not in the inventory"));
                };
                let client = JobClient::new(self.transport.as_ref());
                let bytes = client
                    .peek(entry, spacedeck::session::Backend::Zellij, session, 200)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(String::from_utf8_lossy(&bytes).into_owned())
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

        fn history(&self) -> OpsFuture<'_, Result<Vec<HistoryRow>, String>> {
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
        ) -> OpsFuture<'a, Result<Vec<String>, String>> {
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
                    return Err(format!("{expression} matched no hosts"));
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

        fn plans(&self) -> OpsFuture<'_, Result<Vec<PlanRow>, String>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Ok(Vec::new());
                };
                let now = spacedeck::plan::now_secs();
                let pending = store.pending(now).map_err(|e| e.to_string())?;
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

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let Some(store) = &self.plans else {
                    return Err("there is no plan store on this machine".to_owned());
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
                    Err(error) => Err(error.to_string()),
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
        ) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let text = std::fs::read_to_string(manifest)
                    .map_err(|e| format!("could not read {manifest}: {e}"))?;
                let mut parsed =
                    spacedeck::Manifest::from_toml(&text).map_err(|e| e.to_string())?;
                if let Some(on) = on {
                    // Before `expand`, never beside it: expansion copies the
                    // manifest's `on` onto every planned job and placement
                    // filters by that copy, so an override applied afterwards
                    // widens the candidate list and is then filtered back out.
                    on.clone_into(&mut parsed.manifest.on);
                }
                let expression = parsed.manifest.on.clone();
                let planned = parsed
                    .expand(self.config.limits.max_jobs_per_manifest)
                    .map_err(|e| e.to_string())?;
                // The exec rails and the per-job host sets, as every other
                // face resolves them: a job naming its own machine is confined
                // to it, and a `no-exec` host is refused rather than placed on.
                let (hosts, host_sets) = spacedeck::schedule::resolve_job_host_sets(
                    &planned,
                    &self.exec_hosts(&expression)?,
                    &expression,
                    &|on| self.exec_hosts(on),
                )?;
                let mut entry =
                    spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "submit")
                        .on(&expression)
                        .hosts(hosts.iter().map(|h| h.name.clone()))
                        .argv([manifest.to_owned()]);
                if plan {
                    entry = entry.plan_only();
                }
                self.record(&entry);
                if plan {
                    return Ok(format!(
                        "{} — {} job(s) on {} candidate host(s): {}",
                        parsed.manifest.name,
                        planned.len(),
                        hosts.len(),
                        hosts
                            .iter()
                            .map(|h| h.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }

                let client = JobClient::new(self.transport.as_ref());
                if let Some(answer) = claim(&client, &hosts, token, &parsed.manifest.name).await? {
                    return Ok(answer);
                }
                let _ = client
                    .store_manifest(
                        spacedeck::token::home(&parsed.manifest.name, &hosts).unwrap_or(&hosts[0]),
                        &parsed.manifest.name,
                        &text,
                    )
                    .await;

                let max_parallel = parsed
                    .manifest
                    .max_parallel
                    .unwrap_or(self.config.limits.max_running_per_manifest)
                    .min(self.config.limits.max_running_per_manifest);
                // Placed, not drained. A cockpit that blocked for the length of
                // a sweep is a cockpit that has stopped being one; the Jobs
                // view is where the rest of the story is told, and closing the
                // cockpit mid-drain leaves the jobs running.
                let options = spacedeck::schedule::DrainOptions {
                    max_parallel,
                    log_cap_bytes: parsed
                        .manifest
                        .log_cap_bytes
                        .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
                    poll_interval: spacedeck::schedule::ACTIVE_POLL_INTERVAL,
                    max_placements: Some(max_parallel),
                    wait_for_completion: false,
                    env_passthrough: self.config.defaults.env_passthrough.clone(),
                    max_tenants: Some(self.config.limits.max_tenants),
                    host_sets,
                    ..spacedeck::schedule::DrainOptions::default()
                };
                let report = spacedeck::schedule::drain(
                    &client,
                    &hosts,
                    &parsed,
                    &planned,
                    &options,
                    &spacedeck::schedule::SilentObserver,
                )
                .await
                .map_err(|e| e.to_string())?;
                Ok(format!(
                    "{}: {} placed, {} unplaced — watch them on the Jobs tab",
                    parsed.manifest.name,
                    report.running.len() + report.finished.len(),
                    report.unplaced.len()
                ))
            })
        }

        fn resume<'a>(&'a self, manifest: &'a str) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let Some((found_on, text)) = client
                    .find_manifest(&self.hosts, manifest)
                    .await
                    .map_err(|e| e.to_string())?
                else {
                    return Err(format!("no stored manifest {manifest:?} on any host"));
                };
                let parsed = spacedeck::Manifest::from_toml(&text).map_err(|e| e.to_string())?;
                let planned = parsed
                    .expand(self.config.limits.max_jobs_per_manifest)
                    .map_err(|e| e.to_string())?;
                let existing = client
                    .jobs_of_manifest(&self.hosts, manifest)
                    .await
                    .map_err(|e| e.to_string())?;
                let placed: std::collections::BTreeSet<usize> = existing
                    .iter()
                    .filter_map(|(_, meta, _)| meta.axes.get("index").and_then(|i| i.parse().ok()))
                    .collect();
                let remaining: Vec<_> = planned
                    .iter()
                    .filter(|job| !placed.contains(&job.index))
                    .cloned()
                    .collect();
                if remaining.is_empty() {
                    return Ok(format!(
                        "{manifest} (stored on {found_on}): nothing left to place"
                    ));
                }
                let (hosts, host_sets) = spacedeck::schedule::resolve_job_host_sets(
                    &remaining,
                    &self.exec_hosts(&parsed.manifest.on)?,
                    &parsed.manifest.on,
                    &|on| self.exec_hosts(on),
                )?;
                let max_parallel = parsed
                    .manifest
                    .max_parallel
                    .unwrap_or(self.config.limits.max_running_per_manifest)
                    .min(self.config.limits.max_running_per_manifest);
                let options = spacedeck::schedule::DrainOptions {
                    max_parallel,
                    log_cap_bytes: parsed
                        .manifest
                        .log_cap_bytes
                        .unwrap_or(spacedeck::launch::DEFAULT_LOG_CAP_BYTES),
                    poll_interval: spacedeck::schedule::ACTIVE_POLL_INTERVAL,
                    max_placements: Some(max_parallel),
                    wait_for_completion: false,
                    env_passthrough: self.config.defaults.env_passthrough.clone(),
                    max_tenants: Some(self.config.limits.max_tenants),
                    host_sets,
                    ..spacedeck::schedule::DrainOptions::default()
                };
                let report = spacedeck::schedule::drain(
                    &client,
                    &hosts,
                    &parsed,
                    &remaining,
                    &options,
                    &spacedeck::schedule::SilentObserver,
                )
                .await
                .map_err(|e| e.to_string())?;
                self.record(
                    &spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Tui, "resume")
                        .on(&parsed.manifest.on)
                        .hosts(hosts.iter().map(|h| h.name.clone()))
                        .argv([manifest.to_owned()]),
                );
                Ok(format!(
                    "{manifest}: {} of {} remaining job(s) placed",
                    report.running.len() + report.finished.len(),
                    remaining.len()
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

        fn propose_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let text = ssh_config_text()
                    .ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
                let proposal = spacedeck::propose::propose_host(&text, alias)
                    .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?;
                if proposal.accepted == 0 {
                    return Err(format!(
                        "{alias} would be proposed commented out:\n{}",
                        proposal.rendered.trim()
                    ));
                }
                Ok(proposal.rendered)
            })
        }

        fn write_host<'a>(&'a self, alias: &'a str) -> OpsFuture<'a, Result<String, String>> {
            Box::pin(async move {
                let Some(path) = self.config_path.clone() else {
                    return Err("no configuration file to write to".to_owned());
                };
                let text = ssh_config_text()
                    .ok_or_else(|| "no ~/.ssh/config to propose from".to_owned())?;
                let proposal = spacedeck::propose::propose_host(&text, alias)
                    .ok_or_else(|| format!("{alias} is not in ~/.ssh/config"))?;
                if proposal.accepted == 0 {
                    return Err(format!(
                        "{alias} is not something to add unreviewed; edit the file by hand"
                    ));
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

    /// Claims an idempotency token across `hosts`, and says what to answer if
    /// the claim means nothing should be submitted.
    ///
    /// An empty token is no token, as `submit` without `--token` is — not a
    /// token every submission shares. Claiming `""` would have made the second
    /// `:submit` of the evening answer "already used" whatever manifest it
    /// named.
    async fn claim(
        client: &JobClient<'_>,
        hosts: &[Host],
        token: &str,
        manifest: &str,
    ) -> Result<Option<String>, String> {
        if token.is_empty() {
            return Ok(None);
        }
        match client.claim_token_fleetwide(hosts, token, manifest).await {
            Ok(spacedeck::token::TokenClaim::Won) => Ok(None),
            Ok(spacedeck::token::TokenClaim::Lost { owner }) => Ok(Some(format!(
                "token {token} was already used by {owner}; nothing submitted"
            ))),
            Ok(spacedeck::token::TokenClaim::Pending) => {
                Err("another client is claiming that token right now".to_owned())
            }
            Err(error) => Err(error.to_string()),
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
            assert!(error.contains("login"), "{error}");
            assert!(error.contains("no-exec"), "{error}");
        }

        #[tokio::test]
        async fn the_run_view_obeys_the_blast_radius_cap() {
            let error = ops()
                .run("edge,login", &["true".to_owned()], None, &[])
                .await
                .expect_err("two hosts against a cap of one must be refused");
            assert!(error.contains('2') && error.contains('1'), "{error}");
        }
    }
}

#[cfg(feature = "native")]
pub use native::NativeOps;
