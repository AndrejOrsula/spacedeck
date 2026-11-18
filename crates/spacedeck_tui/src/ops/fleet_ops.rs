use std::collections::BTreeMap;

use spacedeck::telemetry::HostSample;

use super::{
    CancelAnswer, CancelRequest, CapacityRow, CheckRow, ConfigHostRow, Counted, Gated, HistoryRow,
    JobDetail, JobListing, JobRow, LedgerRow, Listing, LiveRun, LogChunk, OpsFuture, PlanRow,
    ResumeAnswer, ResumeRequest, RunAnswer, SessionListing, SessionRow, SetRow, SubmitAnswer,
    SubmitRequest, SyncAnswer, SyncRequest, SyncRow, Threadsafe, Trends, WakeAnswer, WakeRequest,
};

use spacedeck::contract::HostResult;
use spacedeck::env::SecretEnvironment;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::FleetError as OpsError;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::FleetErrorKind as OpsErrorKind;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::GangWatchMember;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::GangWatchSnapshot;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::GangWatchSpec;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::SyncWatchSpec;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WATCH_ACTIVE_HARD_CAP;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WATCH_LEASE_SECS;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchControlId;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchControlRequest;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchEvent;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchEventLog;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchHeartbeat;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchKind;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchLifecycle;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchPolicy;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchSpec;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchStartAnswer;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchStartRequest;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchStarted;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchState;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchStatus;
/// The failure every operation reports, which is the core's own.
///
/// Re-exported rather than redefined: this seam is the cockpit's presentation
/// adapter over `spacedeck::ops`, and an adapter that invents a second error
/// vocabulary is the drift S1 exists to remove.
pub use spacedeck::ops::WatchStopped;
use spacedeck::session::Backend;
#[cfg(feature = "native")]
use std::process::Command;
use std::time::Duration;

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

    /// Jobs plus retention cleanup warnings, when the backend can report them.
    ///
    /// The default keeps existing implementations compatible and reports no
    /// warnings while preserving their existing jobs result.
    fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
        Box::pin(async move { self.jobs(all).await.map(JobListing::from) })
    }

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

    /// Runs with explicit private environment values supplied by a browser.
    ///
    /// Native callers use the ordinary run method so names retain their
    /// existing process-environment lookup. A browser must send the already
    /// validated values; a backend that cannot carry this typed field refuses
    /// rather than looking names up somewhere else.
    fn run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a SecretEnvironment,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = (host_set, command, cwd, env);
        Box::pin(async {
            Err(OpsError::unsupported(
                "this backend does not support explicit browser environments",
            ))
        })
    }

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

    /// Confirms a run while preserving the original directory and environment names.
    ///
    /// Existing backends keep their context-free confirmation behavior. A
    /// backend must explicitly support context before it can confirm such a
    /// request; dropping fields or bypassing an overridden gate is unsafe.
    fn confirm_run_with_context<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a [String],
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        if cwd.is_some() || !env.is_empty() {
            return Box::pin(async {
                Err(OpsError::refused(
                    "this backend does not support run confirmation with context",
                ))
            });
        }
        self.confirm_run(host_set, command, plan_token)
    }

    /// Confirms a browser run while preserving its explicit private values.
    fn confirm_run_with_explicit_environment<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
        cwd: Option<&'a str>,
        env: &'a SecretEnvironment,
        plan_token: &'a str,
    ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
        let _ = (host_set, command, cwd, env, plan_token);
        Box::pin(async {
            Err(OpsError::unsupported(
                "this backend does not support explicit browser environments",
            ))
        })
    }

    /// The hosts of the last run answered with rows that did not run, taken.
    ///
    /// Only for a source whose run answer arrives already folded: a
    /// [`RunRow`](crate::ops::RunRow) has no per-host status, so without this an unreachable host
    /// read as a run that printed nothing. Each entry keeps its
    /// `status` and `error` and no output. Taken rather than peeked, so an
    /// answer is read against the run it came from and never a later one;
    /// the default, for a source whose rows need no such note, is empty.
    fn take_run_outcomes(&self) -> Vec<HostResult> {
        Vec::new()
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

    /// Stop a job, or return a typed plan before signalling it.
    fn cancel<'a>(
        &'a self,
        request: &'a CancelRequest,
    ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>>;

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
    /// The event loop calls this when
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
    /// one and therefore its own read. Each row may also carry the fresh
    /// recovery policy used to compute effective capacity.
    fn free_slots(&self) -> OpsFuture<'_, Result<BTreeMap<String, CapacityRow>, OpsError>> {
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

    /// Sessions plus the hosts that could not be asked, when the backend can
    /// name them.
    ///
    /// The default keeps existing implementations compatible: it names
    /// nobody and preserves their sessions result.
    fn sessions_with_diagnostics(&self) -> OpsFuture<'_, Result<SessionListing, OpsError>> {
        Box::pin(async move { self.sessions().await.map(SessionListing::from) })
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

    /// One session's visible pane, constrained to the backend named by its
    /// selected listing row. Implementations without backend-aware peeking
    /// retain their existing behavior through `peek`.
    fn peek_for_backend<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
        backend: Backend,
    ) -> OpsFuture<'a, Result<String, OpsError>> {
        let _ = backend;
        self.peek(host, session)
    }

    /// The argv that attaches a terminal to a session, or `None` if this
    /// backend has no terminal to hand over or `backend` names no multiplexer
    /// it knows.
    ///
    /// `backend` is the session row's own spelling (`tmux`, `zellij`): the two
    /// multiplexers spell attach differently, and the listing is the only
    /// thing that knows which one holds a given name.
    fn attach_argv(&self, host: &str, session: &str, backend: &str) -> Option<Vec<String>> {
        let _ = (host, session, backend);
        None
    }

    /// Resolves an attach command when a local multiplexer needs a bounded
    /// session lookup. The default keeps remote and HTTP adapters synchronous.
    #[cfg(feature = "native")]
    fn attach_argv_async<'a>(
        &'a self,
        host: &'a str,
        session: &'a str,
        backend: &'a str,
    ) -> OpsFuture<'a, Result<Option<Vec<String>>, OpsError>> {
        let argv = self.attach_argv(host, session, backend);
        Box::pin(async move { Ok(argv) })
    }

    /// Builds the command handed to the foreground terminal.
    ///
    /// Native local hosts override this to apply the same sanitized process
    /// environment used by local transport execution. Remote and HTTP faces
    /// retain the ordinary argv path.
    ///
    /// # Errors
    ///
    /// Returns a message when the command cannot be constructed.
    #[cfg(feature = "native")]
    fn foreground_command(&self, _host: &str, argv: &[String]) -> Result<Command, String> {
        let executable = argv
            .first()
            .ok_or_else(|| "cannot start an empty foreground command".to_owned())?;
        let mut command = Command::new(executable);
        command.args(&argv[1..]);
        Ok(command)
    }

    /// What was run against this fleet, newest first.
    fn history(&self) -> OpsFuture<'_, Result<Counted<HistoryRow>, OpsError>> {
        Box::pin(async move { Err(OpsError::unsupported("history")) })
    }

    /// Manifest files the submit picker can offer.
    fn manifests(&self) -> Vec<String> {
        Vec::new()
    }

    /// Queue a manifest, or return a typed plan before doing so.
    fn submit<'a>(
        &'a self,
        request: &'a SubmitRequest,
    ) -> OpsFuture<'a, Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("submit")) })
    }

    /// Re-adopt a half-drained manifest, or return a typed plan.
    fn resume<'a>(
        &'a self,
        request: &'a ResumeRequest,
    ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("resume")) })
    }

    /// Run a sync profile, or return a typed plan before transferring.
    fn sync<'a>(
        &'a self,
        request: &'a SyncRequest,
    ) -> OpsFuture<'a, Result<Gated<SyncAnswer, SyncRequest>, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("sync")) })
    }

    /// Starts a client-attached sync or gang watch.
    ///
    /// The request carries the caller-private control identity. Backends must
    /// retain the exact effective request across a plan/confirm retry and
    /// refuse a reused identity whose inputs differ.
    fn watch_start<'a>(
        &'a self,
        request: &'a WatchStartRequest,
    ) -> OpsFuture<'a, Result<WatchStartAnswer, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch start")) })
    }

    /// Renews an attached watch's monotonic client lease.
    fn watch_heartbeat<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchHeartbeat, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch heartbeat")) })
    }

    /// Reads a watch's lifecycle and bounded event history.
    fn watch_status<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStatus, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch status")) })
    }

    /// Stops or detaches a watch. Gang supervision never kills ranks solely
    /// because this explicit control request arrived.
    fn watch_stop<'a>(
        &'a self,
        request: &'a WatchControlRequest,
    ) -> OpsFuture<'a, Result<WatchStopped, OpsError>> {
        let _ = request;
        Box::pin(async move { Err(OpsError::unsupported("watch stop")) })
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

    /// Wake one host that is off, or return a typed plan before sending.
    ///
    /// Mutating, and confirmed first whatever the count: a key pressed
    /// on the wrong row must not put a packet on the wire.
    fn wake<'a>(&'a self, request: &'a WakeRequest) -> OpsFuture<'a, Result<WakeAnswer, OpsError>> {
        let _ = request;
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
    fn ledger(&self) -> OpsFuture<'_, Result<Counted<LedgerRow>, OpsError>> {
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
    fn refresh_interval(&self) -> Duration {
        Duration::from_secs(5)
    }
}

/// [`FleetOps::jobs`] for a source whose real read is
/// [`FleetOps::jobs_with_diagnostics`]: the same rows and unreachable count,
/// without the names and warnings, so the two answers cannot disagree.
/// `sessions` for a backend whose own read is `sessions_with_diagnostics`.
pub(crate) fn sessions_without_diagnostics<O: FleetOps + ?Sized>(
    ops: &O,
) -> OpsFuture<'_, Result<Listing<SessionRow>, OpsError>> {
    Box::pin(async move {
        ops.sessions_with_diagnostics()
            .await
            .map(|result| result.listing)
    })
}

pub(crate) fn jobs_without_diagnostics<O: FleetOps + ?Sized>(
    ops: &O,
    all: bool,
) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
    Box::pin(async move {
        ops.jobs_with_diagnostics(all)
            .await
            .map(|result| result.listing)
    })
}
