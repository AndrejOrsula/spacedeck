//! State shared by every face: the inventory, the transport, the plan store and
//! the audit log.
//!
//! Both the MCP face and the HTTP API are adapters over this. Keeping the
//! safety rails here rather than in either face is what stops the two drifting
//! apart — an allowlist enforced in one and forgotten in the other is worse
//! than no allowlist, because it reads as a guarantee.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use spacedeck::audit::{AuditEntry, AuditLog, ClientRecord, Face};
use spacedeck::contract::ErrorCode;
use spacedeck::hostset::Allowlist;
#[cfg(any(feature = "http", feature = "mcp"))]
use spacedeck::ledger::Ledger;
use spacedeck::local::HostTransport;
use spacedeck::plan::PlanStore;
#[cfg(test)]
use spacedeck::ssh::SshTransport;
use spacedeck::transport::Transport;
use spacedeck::usage::UsageCounter;
use spacedeck::{Config, Host, Inventory, plan};

/// Maximum number of synchronous state reads admitted to the blocking pool.
///
/// `spawn_blocking` by itself only moves work to an unbounded queue. History
/// and pending-plan reads share this semaphore so a burst of requests cannot
/// retain an unbounded queue of filesystem scans.
pub const DEFAULT_BLOCKING_READS: usize = 32;

/// Maximum number of legacy resource watchers retained by one server.
///
/// The newer `subscriptions/listen` path owns its watcher in the request
/// future. The legacy path keeps handles in a process registry, so it needs an
/// explicit cap for many authenticated sessions that each subscribe to one
/// URI.
pub const MAX_LEGACY_WATCHERS: usize = 256;

tokio::task_local! {
    /// The MCP client behind the request being served, set by the MCP face
    /// around every tool call so that [`Spacedeck::record`] can name it
    /// without every tool threading it through by hand.
    pub static CLIENT: Option<ClientRecord>;

    /// Which face is being served, set by whichever one entered.
    ///
    /// HTTP and MCP call the same typed handlers, so those handlers
    /// cannot name their own face: a `run` from the cockpit that recorded
    /// itself as `mcp` would put the
    /// wrong word in the trail and in the usage counter. The default is
    /// [`Face::Mcp`], because that face is the one that reaches a tool without
    /// going through anything else.
    pub static FACE: Face;

    /// Which of the listener's tokens authorised the request being served.
    ///
    /// Set by the HTTP face around every handler, including the one that
    /// carries MCP. Unset everywhere else, which is what "no token was
    /// involved" means: a local `mcp --stdio` has no listener and no token,
    /// and recording one would be inventing an authorisation.
    pub static GRANT: Grant;
}

/// What a request presenting a token may do.
///
/// A listener can hold two tokens. The full one is the operator's; the
/// read-only one is what a phone gets, and the difference between them is the
/// difference between reading a fleet and running a command on twenty
/// machines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grant {
    /// Everything this face can do.
    Full,
    /// Reads only: the `GET` routes, `resources/read`, and the tools that
    /// declare themselves read-only.
    ReadOnly,
}

impl Grant {
    /// The word the audit trail records — the token's name, never its value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::ReadOnly => "readonly",
        }
    }

    /// Whether this grant may perform an action that changes something.
    #[must_use]
    pub fn may_mutate(self) -> bool {
        self == Self::Full
    }

    /// The grant in scope, when a face put one there.
    #[must_use]
    pub fn current() -> Option<Self> {
        GRANT.try_with(|grant| *grant).ok()
    }
}

/// The `pick` keys of a `run` request on either face, borrowed from
/// the request so the MCP tool and the REST route read them one way.
#[derive(Debug, Clone, Copy)]
pub struct PickKeys<'a> {
    /// Whether to run on one chosen host.
    pub pick: Option<bool>,
    /// The local-time window, including optional whole weekdays, in its manifest spelling.
    pub window: Option<&'a Window>,
    /// The free-disk floor, as a size such as `200G`.
    pub min_disk_avail: Option<&'a str>,
    /// The foreign-session rule.
    pub unattended: Option<&'a Unattended>,
    /// Which of equally free hosts to take.
    pub prefer: Option<Prefer>,
    /// Where the command runs, which the disk floor measures.
    pub cwd: Option<&'a str>,
}

impl PickKeys<'_> {
    /// The effective pick, or `None` without `pick: true`.
    ///
    /// # Errors
    ///
    /// `invalid_arguments`, before any host is contacted, for a policy key
    /// without `pick: true` and for a window or size that does not parse.
    pub fn options(&self) -> Result<Option<PickOptions>, FaceError> {
        if !self.pick.unwrap_or(false) {
            let given: Vec<&str> = [
                ("window", self.window.is_some()),
                ("min_disk_avail", self.min_disk_avail.is_some()),
                ("unattended", self.unattended.is_some()),
                ("prefer", self.prefer.is_some()),
            ]
            .into_iter()
            .filter_map(|(key, given)| given.then_some(key))
            .collect();
            if given.is_empty() {
                return Ok(None);
            }
            return Err(FaceError::refused(format!(
                "{} {} only with `pick: true`, which chooses one host to run on",
                given.join(", "),
                if given.len() == 1 { "applies" } else { "apply" },
            )));
        }
        PickOptions::try_from_keys(
            self.window.cloned(),
            self.min_disk_avail,
            self.unattended.cloned(),
            self.prefer,
            self.cwd.map(str::to_owned),
        )
        .map(Some)
        .map_err(FaceError::refused)
    }
}

/// The hosts a `run` executes on, and what it left out of the set.
#[derive(Debug)]
pub struct RunTargets {
    /// The hosts the command is sent to.
    pub hosts: Vec<Host>,
    /// The hosts a weekday reservation kept out of an unpicked run.
    pub reserved: Vec<Exclusion>,
    /// The effective pick policy the approval binds; `None` without
    /// a pick.
    pub pick: Option<PickOptions>,
    /// A pick's choice and exclusions; `None` without a pick.
    pub placement: Option<Pick>,
}

/// What a face says when it will not do something.
///
/// Carries a machine-readable [`ErrorCode`] beside the sentence: an agent
/// deciding what to do about a refusal had only English to branch on, and
/// "host \"qeuue1\" is not in the inventory" and "the host set matched no
/// hosts" call for different actions while differing only in prose.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct FaceError {
    /// Whose fault it was, which decides the HTTP status and the JSON-RPC code.
    pub kind: FaceErrorKind,
    /// The classification an agent branches on.
    pub code: ErrorCode,
    /// The sentence a person reads.
    pub message: String,
    /// Structured details attached by a delegated face, when available.
    pub data: Option<serde_json::Value>,
}

/// Whether a refusal was the caller's doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaceErrorKind {
    /// The caller asked for something the configuration refuses.
    Refused,
    /// Something went wrong that is not the caller's fault.
    Internal,
}

impl FaceError {
    /// Preserve the structured details and classification from a shared
    /// operation without routing REST through a JSON-RPC error first.
    fn with_data(mut self, data: Option<Value>) -> Self {
        if let Some(code) = data
            .as_ref()
            .and_then(|data| data.get("code"))
            .and_then(Value::as_str)
            .and_then(|code| code.parse().ok())
        {
            self.code = code;
        }
        self.data = data;
        self
    }

    pub(crate) fn refused_with_data(message: impl Into<String>, data: Option<Value>) -> Self {
        Self::refused(message).with_data(data)
    }

    pub(crate) fn internal_with_data(message: impl Into<String>, data: Option<Value>) -> Self {
        Self::internal(message).with_data(data)
    }

    /// A refusal with an explicit code.
    #[must_use]
    pub fn coded(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            kind: FaceErrorKind::Refused,
            code,
            message: message.into(),
            data: None,
        }
    }

    /// A refusal whose only classification is "the arguments are wrong".
    ///
    /// The fallback, for the refusals that are about this call's own
    /// arguments rather than about the fleet.
    #[must_use]
    pub fn refused(message: impl Into<String>) -> Self {
        Self::coded(ErrorCode::InvalidArguments, message)
    }

    /// Something that is not the caller's fault.
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            kind: FaceErrorKind::Internal,
            code: ErrorCode::Internal,
            message: message.into(),
            data: None,
        }
    }
}

/// A transfer the core would not build: a push to a host outside its window
/// is `no_eligible_host`, as `run` answers it; anything else is the
/// refusal it always was.
pub(crate) fn transfer_error(error: &SyncError) -> FaceError {
    match error {
        SyncError::HostWindowClosed { .. } => {
            FaceError::coded(ErrorCode::NoEligibleHost, error.to_string())
        }
        _ => FaceError::refused_with_data(error.to_string(), None),
    }
}

/// The error a resume failure carries, classified from the core's own error.
///
/// This shared projection is also used by native gang watch, which is built
/// without the protocol `operations` module in one supported feature set.
pub(crate) fn resume_error(error: &ResumeError) -> FaceError {
    if let Some(run_error) = coordinated_selection_error_details(error) {
        return run_error;
    }
    let mut data = serde_json::json!({
        "code": contract::ErrorCode::from(error),
        "host": error.host(),
    });
    if let Some(retryable) = error.retryable() {
        data["retryable"] = serde_json::json!(retryable);
    }
    match error {
        ResumeError::Unreachable {
            hosts, retryable, ..
        } => {
            data["hosts"] = serde_json::json!(hosts);
            data["retryable"] = serde_json::json!(retryable.unwrap_or(false));
        }
        ResumeError::UnreadableRecord { records, .. } => {
            data["records"] = records
                .iter()
                .map(|record| {
                    serde_json::json!({
                        "host": record.host,
                        "job_id": record.job_id.to_string(),
                        "path": record.path,
                    })
                })
                .collect();
        }
        _ => {}
    }
    FaceError::internal_with_data(error.to_string(), Some(data))
}

/// Keeps run selection failures machine-readable while preserving the public
/// envelope and existing general error codes.
fn coordinated_selection_error_details(error: &ResumeError) -> Option<FaceError> {
    use spacedeck::contract::ErrorCode;
    match error {
        ResumeError::AmbiguousRuns { name, run_ids } => Some(FaceError::refused_with_data(
            error.to_string(),
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "ambiguous_run",
                    "manifest_id": name,
                    "candidate_run_ids": run_ids.iter().map(RunId::as_str).collect::<Vec<_>>(),
                },
            })),
        )),
        ResumeError::UnknownRun { name, run_id } => Some(FaceError::refused_with_data(
            error.to_string(),
            Some(serde_json::json!({
                "code": ErrorCode::NotFound,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "unknown_run",
                    "manifest_id": name,
                    "run_id": run_id.as_str(),
                },
            })),
        )),
        ResumeError::LegacyPlacementRefused { name } => Some(FaceError::refused_with_data(
            error.to_string(),
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "legacy_placement_refused",
                    "manifest_id": name,
                },
            })),
        )),
        ResumeError::RunCapIncrease {
            run_id,
            persisted,
            requested,
        } => Some(FaceError::refused_with_data(
            error.to_string(),
            Some(serde_json::json!({
                "code": ErrorCode::InvalidArguments,
                "run_error": {
                    "schema": "spacedeck/run-error-v1",
                    "kind": "cap_increase_refused",
                    "run_id": run_id.as_str(),
                    "persisted_max_parallel": persisted,
                    "requested_max_parallel": requested,
                },
            })),
        )),
        _ => None,
    }
}

/// Shared entry point for operation adapters and native watch selection.
pub(crate) fn coordinated_selection_error(error: &ResumeError) -> FaceError {
    coordinated_selection_error_details(error).unwrap_or_else(|| resume_error(error))
}

#[cfg(all(feature = "mcp", feature = "http"))]
impl From<rmcp::ErrorData> for FaceError {
    /// A refusal that came back from a tool, read as this face's own.
    ///
    /// Retained for callers converting MCP errors when both faces are built.
    /// REST handlers now use typed operations directly. This compatibility
    /// conversion preserves both the JSON-RPC fault class and the structured
    /// `data.code` classification, including additional failure details.
    fn from(error: rmcp::ErrorData) -> Self {
        let coded = error
            .data
            .as_ref()
            .and_then(|data| data.get("code"))
            .and_then(serde_json::Value::as_str)
            .and_then(|text| text.parse::<ErrorCode>().ok());
        let caller = error.code == model::ErrorCode::INVALID_PARAMS;
        Self {
            kind: if caller {
                FaceErrorKind::Refused
            } else {
                FaceErrorKind::Internal
            },
            code: coded.unwrap_or(if caller {
                ErrorCode::InvalidArguments
            } else {
                ErrorCode::Internal
            }),
            message: error.message.into_owned(),
            data: error.data,
        }
    }
}

impl From<HostSetError> for FaceError {
    fn from(error: HostSetError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<CancelError> for FaceError {
    fn from(error: CancelError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<PrepareError> for FaceError {
    fn from(error: PrepareError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<JobClientError> for FaceError {
    fn from(error: JobClientError) -> Self {
        let code = ErrorCode::from(&error);
        Self {
            kind: if code == ErrorCode::Internal {
                FaceErrorKind::Internal
            } else {
                FaceErrorKind::Refused
            },
            code,
            message: error.to_string(),
            data: None,
        }
    }
}

/// Preserve the typed classification and diagnostic while exposing the
/// failure-origin host and retryability when the job client knows them.
pub(crate) fn coordinated_job_client_error(error: JobClientError) -> FaceError {
    let host = error.host().map(str::to_owned);
    let (source_code, retryable) = job_client_retry_evidence(&error);
    let mut face_error = FaceError::from(error);
    if let Some(source_code) = source_code {
        face_error.code = source_code;
    }
    if face_error.code == contract::ErrorCode::Unreachable {
        face_error.kind = FaceErrorKind::Internal;
    }
    if host.is_some() || retryable.is_some() {
        let mut data = serde_json::json!({"code": face_error.code});
        if let Some(host) = host {
            data["host"] = serde_json::json!(host);
        }
        if let Some(retryable) = retryable {
            data["retryable"] = serde_json::json!(retryable);
        }
        face_error.data = Some(data);
    }
    face_error
}

/// The code a wrapped source failure overrides with, and whether a retry can
/// help, for the job client errors that know either.
fn job_client_retry_evidence(error: &JobClientError) -> (Option<ErrorCode>, Option<bool>) {
    match error {
        JobClientError::Transport(transport) => (None, Some(transport.is_retryable())),
        // Neither is worth a retry: acknowledged progress must be reconciled
        // first, and a target that answered with a failed command will answer
        // the same again (the CLI says so too).
        JobClientError::AcknowledgedRunProgress { .. } | JobClientError::RemoteFailed { .. } => {
            (None, Some(false))
        }
        JobClientError::PartialGangLaunch { source, .. } => (
            Some(FaceError::from(source.as_ref().clone()).code),
            Some(false),
        ),
        _ => (None, None),
    }
}

/// What [`Spacedeck::resolve_cancel`] found, owned.
///
/// The server's copy of [`spacedeck::jobs::CancelResolution`], with the hosts
/// cloned out of the slice they were resolved from and the selector's own
/// description beside them.
#[derive(Debug)]
pub struct ResolvedCancel {
    /// The jobs the selector names on hosts that answered, sorted by host name
    /// and then by job id.
    pub targets: Vec<(Host, JobId)>,
    /// The hosts whose poll failed, each with its typed error, sorted by host
    /// name. Empty for a single job id an answering host reported.
    pub unreachable: Vec<(Host, JobClientError)>,
    /// The selector in words, for summaries and the audit trail.
    pub what: String,
}

/// A registered legacy resource watcher.
///
/// The worker's join handle stays with a small reaper task, while the
/// registry keeps only an abort handle. This lets the reaper observe normal
/// completion and panics without leaving a join handle in the map, and lets a
/// replacement abort the old worker without detaching it from cleanup.
#[derive(Debug)]
struct WatcherEntry {
    generation: u64,
    abort: AbortHandle,
}

/// Failure to register or remove a legacy watcher without guessing at state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegacyWatcherError {
    /// The registry could not be inspected.
    Unavailable,
    /// The bounded legacy watcher registry has no free entry.
    Capacity,
    /// The monotonic generation counter cannot allocate another generation.
    GenerationExhausted,
}

/// Maximum hosts whose derived trend series one server retains.
///
/// The inventory normally bounds this far lower; the cap keeps a server whose
/// callers name many distinct hosts from growing the cache without limit.
pub const MAX_TREND_CACHE_HOSTS: usize = 4096;

/// Ring directory entries beyond which no fingerprint is taken.
///
/// A directory this large is read uncached rather than stat'ed in full on
/// every request.
const MAX_TREND_FINGERPRINT_ENTRIES: usize = 16_384;

/// Trend series derived from a ring directory that has not changed since.
///
/// The view needs [`spacedeck::ring::TREND_POINTS`] values per host, while a
/// ring read parses the whole host file. Core chooses which file belongs to a
/// host (v2 with identity, v1, refused legacy), so the server does not
/// duplicate that selection; it fingerprints the whole ring directory
/// instead. Every input of the selection and of the parse — data files,
/// identity sidecars, legacy names and owner markers — is a directory entry,
/// so any append, compaction, publication, migration or removal changes the
/// fingerprint and empties the cache. A result is stored only when the
/// fingerprint taken before the locked core read equals the one taken after
/// it, so a concurrent writer can never pin a stale series. Errors are never
/// cached: an unreadable or unverifiable file is reported on every request,
/// exactly as before.
#[derive(Debug, Default)]
struct TrendCache {
    state: Mutex<TrendCacheState>,
    /// Host files parsed through core, the narrowest observable seam.
    ring_reads: AtomicU64,
}

#[derive(Debug, Default)]
struct TrendCacheState {
    fingerprint: Option<RingFingerprint>,
    series: HashMap<String, Vec<Option<u64>>>,
}

/// The observable state of one ring directory entry.
#[derive(Debug, Clone, PartialEq, Eq)]
struct EntryStamp {
    len: u64,
    modified: Option<SystemTime>,
    file_type: Option<FileType>,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64, u32),
}

impl EntryStamp {
    fn of(metadata: &fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt as _;
        Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            file_type: Some(metadata.file_type()),
            // Inode, device, change time and mode catch replacement by
            // rename and metadata-only changes that keep length and mtime.
            #[cfg(unix)]
            identity: (
                metadata.ino(),
                metadata.dev(),
                metadata.ctime(),
                metadata.ctime_nsec(),
                metadata.mode(),
            ),
        }
    }
}

/// Sorted per-entry stamps of a ring directory, plus the directory itself.
///
/// A symlink entry also records its target's stamp, because core's existence
/// checks follow links even though its reads refuse them.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RingFingerprint {
    directory: Option<EntryStamp>,
    entries: Vec<(OsString, EntryStamp, Option<EntryStamp>)>,
}

impl RingFingerprint {
    /// Takes the fingerprint, or `None` when it cannot be taken reliably.
    fn take(dir: &Path) -> Option<Self> {
        let directory = match fs::symlink_metadata(dir) {
            Ok(metadata) => Some(EntryStamp::of(&metadata)),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Some(Self {
                    directory: None,
                    entries: Vec::new(),
                });
            }
            Err(_) => return None,
        };
        let mut entries = Vec::new();
        for entry in fs::read_dir(dir).ok()? {
            if entries.len() >= MAX_TREND_FINGERPRINT_ENTRIES {
                return None;
            }
            entries.push(Self::entry(entry)?);
        }
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Some(Self { directory, entries })
    }

    /// One entry's name and stamp and, for a symlink, its target's stamp.
    fn entry(entry: io::Result<DirEntry>) -> Option<(OsString, EntryStamp, Option<EntryStamp>)> {
        let entry = entry.ok()?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path).ok()?;
        let target = metadata
            .file_type()
            .is_symlink()
            .then(|| fs::metadata(&path).ok().map(|m| EntryStamp::of(&m)))
            .flatten();
        Some((entry.file_name(), EntryStamp::of(&metadata), target))
    }
}

impl TrendCache {
    /// Trend series for `hosts`, parsing only files not already cached for
    /// the ring's current fingerprint. Runs on the blocking pool.
    fn series(
        &self,
        ring: &Ring,
        hosts: Vec<Host>,
    ) -> Result<BTreeMap<String, Vec<Option<u64>>>, String> {
        let before = RingFingerprint::take(ring.dir());
        let mut trends = BTreeMap::new();
        let (cache_usable, misses) = self.cached(before.as_ref(), hosts, &mut trends);
        if misses.is_empty() {
            return Ok(trends);
        }
        let mut fresh = Vec::with_capacity(misses.len());
        for name in misses {
            self.ring_reads.fetch_add(1, Ordering::Relaxed);
            let points = ring
                .read_report(&name)
                .map_err(|error| error.to_string())?
                .points;
            let series = ring::series(&points, ring::TREND_POINTS, Point::activity);
            fresh.push((name.clone(), series.clone()));
            trends.insert(name, series);
        }
        if cache_usable
            && let Some(before) = before
            && RingFingerprint::take(ring.dir()).as_ref() == Some(&before)
        {
            self.store(before, fresh);
        }
        Ok(trends)
    }

    /// Fills `trends` from the series cached for the fingerprint `before`,
    /// and says whether the cache could be read and which hosts need a parse.
    fn cached(
        &self,
        before: Option<&RingFingerprint>,
        hosts: Vec<Host>,
        trends: &mut BTreeMap<String, Vec<Option<u64>>>,
    ) -> (bool, Vec<String>) {
        let mut misses = Vec::new();
        let Ok(state) = self.state.lock() else {
            misses.extend(hosts.into_iter().map(|host| host.name));
            return (false, misses);
        };
        let current = before.is_some() && state.fingerprint.as_ref() == before;
        for host in hosts {
            match state.series.get(&host.name).filter(|_| current) {
                Some(series) => {
                    trends.insert(host.name, series.clone());
                }
                None => misses.push(host.name),
            }
        }
        (true, misses)
    }

    /// Keeps freshly parsed series under the fingerprint they were read at.
    fn store(&self, before: RingFingerprint, fresh: Vec<(String, Vec<Option<u64>>)>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.fingerprint.as_ref() != Some(&before) {
            state.series.clear();
            state.fingerprint = Some(before);
        }
        for (name, series) in fresh {
            if state.series.len() < MAX_TREND_CACHE_HOSTS || state.series.contains_key(&name) {
                state.series.insert(name, series);
            }
        }
    }
}

/// Everything the tools share.
struct Inner {
    config: Config,
    inventory: Inventory,
    transport: Arc<dyn Transport>,
    #[cfg(any(feature = "http", feature = "mcp"))]
    host_transport: Option<Arc<HostTransport>>,
    plans: PlanStore,
    audit: Option<AuditLog>,
    usage: Option<UsageCounter>,
    /// The ledger paired with the explicitly selected audit state, when any.
    ///
    /// Deriving this from the audit path keeps the constructor's existing
    /// injection seam intact while preventing doctor and ledger reads from
    /// reopening the process-global state root.
    #[cfg(any(feature = "http", feature = "mcp"))]
    ledger: Option<Ledger>,
    /// The `spacedeck schema` document, handed in by the CLI face.
    ///
    /// The server crate cannot build it: the document is a walk of the CLI's
    /// own `clap` tree, and the CLI depends on this crate, not the other way
    /// round. So the value arrives from the one caller that has it and the
    /// faces serve it as the resource and the endpoint they promise.
    schema: OnceLock<Arc<Value>>,
    /// The MCP resource watchers, keyed by session and URI.
    ///
    /// A legacy `resources/subscribe` registers one; `unsubscribe` aborts it.
    /// A `subscriptions/listen` runs inside its own request and needs no
    /// entry here. The generation prevents an old worker's cleanup from
    /// removing a replacement for the same owner and URI.
    watchers: Mutex<HashMap<(usize, String), WatcherEntry>>,
    /// Monotonic owner/URI generation for watcher cleanup.
    next_watcher_generation: AtomicU64,
    /// Admission shared by all synchronous state reads that use
    /// `spawn_blocking`.
    blocking_reads: BlockingAdmission,
    /// One capability cache for the whole process.
    ///
    /// A `JobClient` borrows the transport, so the server cannot hold one; it
    /// holds what a client learns instead, and every request builds a cheap
    /// client over it. Before this, ten call sites each constructed a client
    /// with an empty cache, so `serve` re-probed every host on every call —
    /// the shared-sampling promise was true of the CLI and false
    /// of the face built to have viewers.
    contexts: ContextCache,
    /// One sampler for the whole process, so its TTL means something.
    ///
    /// Constructed per request, a five-second cache never had a second request
    /// to serve.
    sampler: Arc<Sampler>,
    /// One bounded resource poller for all connections in this process.
    ///
    /// Watches carry a scope, so sharing this cache does not share answers
    /// across different host selections or grants.
    resource_poller: Arc<ResourcePoller>,
    /// Bounded interactive operation registry shared by HTTP and MCP.
    watch_registry: WatchRegistry,
    /// Trend series already derived from an unchanged ring directory.
    trend_cache: Arc<TrendCache>,
}

/// The shared server state.
#[derive(Clone)]
pub struct Spacedeck {
    inner: Arc<Inner>,
    /// Whether this handle is the one an HTTP listener mounted `/mcp` over.
    ///
    /// The read-only rail in `call_tool` reads the grant the listener put in
    /// the request's extensions, and a grant it cannot find has to mean
    /// *refuse* rather than *allow* — a rail that silently stops applying
    /// because a transport stopped carrying something is the failure this
    /// check exists to prevent, and it has already happened once. Over stdio
    /// there is no listener and no token, so this stays `false` and every tool
    /// is open, which is what a process the operator started themselves has.
    over_http: bool,
}

/// Poisons the legacy watcher registry from a joined thread for adapter tests.
#[cfg(test)]
pub(crate) fn poison_legacy_watcher_registry(deck: &Spacedeck) {
    let inner = Arc::clone(&deck.inner);
    let poison = thread::spawn(move || {
        let _guard = inner.watchers.lock().unwrap();
        panic!("poison legacy watcher registry");
    });
    assert!(poison.join().is_err(), "the poisoning panic must be joined");
}

impl Debug for Spacedeck {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Spacedeck")
            .field("hosts", &self.inner.inventory.hosts().len())
            .field("over_http", &self.over_http)
            .finish()
    }
}

/// The payload a `run` call names: a command or a script, never both.
///
/// Shared by the MCP tool and the HTTP endpoint so the two faces accept and
/// refuse the same shapes as `run --script` does. Returns the script and the
/// argv the plan, the summary and the audit record carry — the command
/// itself, or `--script inline`, because a script body is not something a
/// one-line summary or a trail should quote.
///
/// # Errors
///
/// Refuses an empty command, an empty or over-long script, and both at once.
pub fn run_payload(
    command: &[String],
    script: Option<&str>,
) -> Result<(spacedeck::Script, Vec<String>), FaceError> {
    match (script, command.is_empty()) {
        (Some(body), true) => {
            if let Some(why) = render::body_refusal(body) {
                return Err(FaceError::refused(why));
            }
            Ok((
                spacedeck::Script::from_body(body.to_owned()),
                vec!["--script".to_owned(), "inline".to_owned()],
            ))
        }
        (Some(_), false) => Err(FaceError::refused(
            "a script and a command are two things to run; pass `command` or `script`, not both"
                .to_owned(),
        )),
        (None, true) => Err(FaceError::refused("command is empty".to_owned())),
        (None, false) => Ok((spacedeck::Script::new(command.to_vec()), command.to_vec())),
    }
}

/// [`run_payload`] with the request's working directory and secret environment applied.
#[cfg(any(feature = "http", feature = "mcp"))]
pub(crate) fn run_script(
    command: &[String],
    script: Option<&str>,
    cwd: Option<&String>,
    secret_env: &SecretEnvironment,
) -> Result<(spacedeck::Script, Vec<String>), FaceError> {
    let (script, recorded) = run_payload(command, script)?;
    let mut script = script;
    if let Some(cwd) = cwd {
        script = script.with_cwd(cwd);
    }
    for (name, value) in secret_env.iter() {
        script = script.with_secret_env(name, value);
    }
    Ok((script, recorded))
}

use crate::answers::PlanRequired;
use crate::requests::JobCancelArgs;
use crate::resources;
use crate::resources::ResourcePoller;
use crate::watch::{WatchError, WatchRegistry};
#[cfg(all(feature = "http", feature = "mcp"))]
use rmcp::model;
#[cfg(any(feature = "http", feature = "mcp"))]
use spacedeck::doctor::LocalStores;
#[cfg(any(feature = "http", feature = "mcp"))]
use spacedeck::env::SecretEnvironment;
use spacedeck::exec::RunOptions;
use spacedeck::hostset::{HostSetError, Usage};
use spacedeck::job::JobId;
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::jobs::{CancelError, CancelSelector, ContextCache, JobClient, JobClientError};
use spacedeck::manifest::{Prefer, Unattended, Window};
use spacedeck::ops::ReadBounds;
/// One mutating call, as the permission check reads it.
///
/// Core's: the rail is a function every face calls rather than a
/// method on this server, so the command line and the cockpit apply the same
/// rules to the same tokens.
pub use spacedeck::plan::Gate;
use spacedeck::ring::{Point, Ring};
use spacedeck::run::RunId;
use spacedeck::schedule::{Exclusion, Pick, PickOptions, PrepareError, ResumeError, SubmitOptions};
use spacedeck::sync::SyncError;
use spacedeck::telemetry::{BlockingAdmission, Sampler};
use spacedeck::token::TokenAuthority;
use spacedeck::{
    audit, contract, env, hostset, job_diagnostics, jobs, render, ring, schedule, workflow,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::fmt::{Debug, Formatter};
use std::fs::{DirEntry, FileType};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Mutex, OnceLock};
#[cfg(test)]
use std::thread;
use std::time::{Duration, SystemTime};
use std::{fmt, fs, io};
use tokio::task::{AbortHandle, JoinHandle};

impl Spacedeck {
    /// Builds a server over an inventory, a transport, and an audit log.
    ///
    /// The audit log is a parameter rather than something this constructor
    /// finds for itself, and that is deliberate. It used to call
    /// [`AuditLog::discover`], which resolves `XDG_STATE_HOME` or `$HOME` — so
    /// every server built inside a test appended to the *operator's* real
    /// security audit trail. 620 fabricated records, 31% of the file,
    /// accumulated four per test run, and two revisions of the  drew
    /// confident conclusions from them before anyone noticed. Passing it in
    /// removes the ambient dependency rather than masking it, and makes what
    /// was written assertable.
    ///
    /// Production callers pass [`AuditLog::discover`]; tests pass a temporary
    /// path, or `None` to record nothing.
    ///
    /// `usage` is the read-path counter and follows the same rule for the same
    /// reason: production passes [`UsageCounter::if_enabled`], which is `None`
    /// unless the configuration turned counting on, and a test passes its own
    /// path or nothing.
    #[must_use]
    pub fn new(
        config: Config,
        inventory: Inventory,
        transport: impl Into<HostTransport>,
        plans: PlanStore,
        audit: Option<AuditLog>,
        usage: Option<UsageCounter>,
    ) -> Self {
        // Keep every selected local store under the same state root. In
        // particular, a test or an embedded caller that disables the audit
        // sink must not make the server's sampler rediscover the operator's
        // ambient telemetry directory.
        let ring = audit
            .as_ref()
            .and_then(|audit| {
                (config.defaults.ring_samples != 0).then(|| {
                    audit.path().parent().map(|parent| {
                        Ring::at(
                            parent.join("telemetry"),
                            config.defaults.ring_samples as usize,
                        )
                    })
                })
            })
            .flatten();
        #[cfg(any(feature = "http", feature = "mcp"))]
        let (transport_dyn, host_transport) = {
            let host_transport = Arc::new(transport.into());
            (
                Arc::clone(&host_transport) as Arc<dyn Transport>,
                Some(host_transport),
            )
        };
        #[cfg(not(any(feature = "http", feature = "mcp")))]
        let transport_dyn: Arc<dyn Transport> = Arc::new(transport.into());
        Self::build(
            config,
            inventory,
            transport_dyn,
            #[cfg(any(feature = "http", feature = "mcp"))]
            host_transport,
            plans,
            audit,
            usage,
            ring,
        )
    }

    /// Builds a server with an injected transport and telemetry ring.
    ///
    /// The production constructor remains [`Self::new`]. This seam exists so
    /// service tests can own every external effect: a recording transport can
    /// prove a plan-only request made no remote call, and a scratch ring keeps
    /// tests away from the operator's state directory.
    #[must_use]
    pub fn new_with_transport(
        config: Config,
        inventory: Inventory,
        transport: Arc<dyn Transport>,
        plans: PlanStore,
        audit: Option<AuditLog>,
        usage: Option<UsageCounter>,
        ring: Option<Ring>,
    ) -> Self {
        Self::build(
            config,
            inventory,
            transport,
            #[cfg(any(feature = "http", feature = "mcp"))]
            None,
            plans,
            audit,
            usage,
            ring,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        config: Config,
        inventory: Inventory,
        transport: Arc<dyn Transport>,
        #[cfg(any(feature = "http", feature = "mcp"))] host_transport: Option<Arc<HostTransport>>,
        plans: PlanStore,
        audit: Option<AuditLog>,
        usage: Option<UsageCounter>,
        ring: Option<Ring>,
    ) -> Self {
        #[cfg(any(feature = "http", feature = "mcp"))]
        let ledger = audit.as_ref().and_then(|audit| {
            audit
                .path()
                .parent()
                .map(|parent| Ledger::at(parent.join("ledger.jsonl")))
        });
        let configured_concurrency = config.defaults.max_concurrent.max(1);
        let configured_watch_limit = config.limits.max_watch_operations;
        let blocking_reads = BlockingAdmission::new(DEFAULT_BLOCKING_READS);
        let sampler = Arc::new(
            Sampler::new(config.defaults.sampler_ttl)
                .with_deadline(config.defaults.telemetry_timeout)
                .with_ring(ring.map(|ring| ring.with_sampled_by("server")))
                .with_blocking_admission(blocking_reads.clone()),
        );
        Self {
            over_http: false,
            inner: Arc::new(Inner {
                config,
                inventory,
                transport,
                #[cfg(any(feature = "http", feature = "mcp"))]
                host_transport,
                plans,
                audit,
                usage,
                #[cfg(any(feature = "http", feature = "mcp"))]
                ledger,
                schema: OnceLock::new(),
                watchers: Mutex::new(HashMap::new()),
                next_watcher_generation: AtomicU64::new(0),
                blocking_reads,
                contexts: ContextCache::default(),
                sampler,
                resource_poller: Arc::new(ResourcePoller::with_concurrency(
                    resources::WATCH_INTERVAL,
                    configured_concurrency,
                )),
                watch_registry: WatchRegistry::new(configured_watch_limit),
                trend_cache: Arc::new(TrendCache::default()),
            }),
        }
    }

    /// The same server, marked as reached through an HTTP listener.
    ///
    /// Only [`crate::http`]'s `/mcp` mount calls this. It makes the read-only
    /// rail fail closed: a tool call that arrives without a grant over a
    /// listener that decides one is a call whose authorisation was lost, and a
    /// lost authorisation is not a full one.
    #[must_use]
    pub fn served_over_http(mut self) -> Self {
        self.over_http = true;
        self
    }

    /// Whether this handle serves requests through the HTTP listener.
    #[must_use]
    #[cfg(feature = "mcp")]
    pub(crate) fn is_http(&self) -> bool {
        self.over_http
    }

    /// Whether a mutating tool may run for the grant this call arrived with.
    ///
    /// `None` over stdio is every tool; `None` over a listener is nothing that
    /// changes anything, because the grant should have been there.
    #[must_use]
    pub fn may_mutate_with(&self, grant: Option<Grant>) -> bool {
        match grant {
            Some(grant) => grant.may_mutate(),
            None => !self.over_http,
        }
    }

    /// Keeps a watcher, aborting any earlier one for the same owner and URI.
    ///
    /// The returned generation belongs to this registration. A reaper waits
    /// for the worker, including a panic, and removes only this generation;
    /// an old worker can therefore never remove a reconnect's replacement.
    /// This compatibility wrapper returns `None` for either unavailable state
    /// or a full registry; request handlers use the checked method.
    #[must_use]
    pub fn try_add_watcher(
        &self,
        session: usize,
        uri: String,
        handle: JoinHandle<()>,
    ) -> Option<u64> {
        self.try_add_watcher_checked(session, uri, handle).ok()
    }

    /// Keeps a legacy watcher, reporting unavailable state and capacity.
    ///
    /// Refused workers are aborted and reaped. A poisoned registry is never
    /// opened to inspect or repair its contents.
    pub(crate) fn try_add_watcher_checked(
        &self,
        session: usize,
        uri: String,
        handle: JoinHandle<()>,
    ) -> Result<u64, LegacyWatcherError> {
        let abort = handle.abort_handle();
        let key = (session, uri.clone());
        let (generation, replaced) = {
            let mut watchers = match self.inner.watchers.lock() {
                Ok(watchers) => watchers,
                Err(poisoned) => {
                    drop(poisoned);
                    abort.abort();
                    tokio::spawn(async move {
                        let _ = handle.await;
                    });
                    return Err(LegacyWatcherError::Unavailable);
                }
            };
            if watchers.len() >= MAX_LEGACY_WATCHERS && !watchers.contains_key(&key) {
                drop(watchers);
                abort.abort();
                tokio::spawn(async move {
                    let _ = handle.await;
                });
                return Err(LegacyWatcherError::Capacity);
            }
            let Ok(previous) = self.inner.next_watcher_generation.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |generation| generation.checked_add(1),
            ) else {
                drop(watchers);
                abort.abort();
                tokio::spawn(async move {
                    let _ = handle.await;
                });
                return Err(LegacyWatcherError::GenerationExhausted);
            };
            let generation = previous + 1;
            let replaced = watchers.insert(key, WatcherEntry { generation, abort });
            (generation, replaced)
        };
        if let Some(old) = replaced {
            old.abort.abort();
        }

        // Keep ownership of the join handle outside the registry. This task
        // observes both normal completion and panic (`JoinError`) and is the
        // only path that performs generation-checked cleanup. Refused workers
        // also get a reaper above after being aborted.
        let deck = self.clone();
        tokio::spawn(async move {
            let _ = handle.await;
            deck.remove_watcher_if(session, &uri, generation);
        });
        Ok(generation)
    }

    /// Keeps a legacy watcher, dropping it when registration is refused.
    ///
    /// The infallible wrapper remains for the small internal test seam and
    /// older callers; zero means that the handle was refused.
    #[must_use]
    pub fn add_watcher(&self, session: usize, uri: String, handle: JoinHandle<()>) -> u64 {
        self.try_add_watcher(session, uri, handle).unwrap_or(0)
    }

    /// Aborts and removes the current watcher for an owner and URI when the
    /// registry is available. Request handlers use the checked method.
    pub fn remove_watcher(&self, session: usize, uri: &str) {
        let _ = self.try_remove_watcher_checked(session, uri);
    }

    /// Removes the current watcher, reporting when registry state is unknown.
    pub(crate) fn try_remove_watcher_checked(
        &self,
        session: usize,
        uri: &str,
    ) -> Result<(), WatchError> {
        let entry = match self.inner.watchers.lock() {
            Ok(mut watchers) => watchers.remove(&(session, uri.to_owned())),
            Err(poisoned) => {
                drop(poisoned);
                return Err(WatchError::Unavailable);
            }
        };
        if let Some(entry) = entry {
            entry.abort.abort();
        }
        Ok(())
    }

    /// Removes a watcher only when the registration still has `generation`.
    ///
    /// This is intentionally separate from [`Self::remove_watcher`]: a worker
    /// that is already finishing may race a reconnect that installed a new
    /// worker under the same owner and URI.
    fn remove_watcher_if(&self, session: usize, uri: &str, generation: u64) {
        let entry = match self.inner.watchers.lock() {
            Ok(mut watchers) => {
                let key = (session, uri.to_owned());
                if watchers
                    .get(&key)
                    .is_some_and(|entry| entry.generation == generation)
                {
                    watchers.remove(&key)
                } else {
                    None
                }
            }
            Err(_) => None,
        };
        if let Some(entry) = entry {
            // The worker has already completed, but aborting its handle is
            // harmless and makes this helper safe for an early owner cleanup.
            entry.abort.abort();
        }
    }

    /// Number of legacy watchers currently registered.
    ///
    /// Returns zero when the registry is unavailable. This diagnostic count is
    /// not proof that workers have stopped; admission and cleanup use the
    /// registry directly and refuse to infer ownership from a failed lock.
    #[must_use]
    pub fn watcher_count(&self) -> usize {
        self.inner
            .watchers
            .lock()
            .map_or(0, |watchers| watchers.len())
    }

    /// Runs one synchronous state read on the blocking pool.
    ///
    /// Admission happens before `spawn_blocking`. The permit is moved into
    /// the closure, so dropping this future after dispatch detaches the
    /// blocking task without releasing its slot while that task still runs.
    /// The result type stays generic so audit and plan errors retain their
    /// native detail at the caller.
    ///
    /// # Errors
    ///
    /// Returns an admission error when the blocking-read budget is full, or a
    /// task-join error when the blocking pool cannot complete the operation.
    pub async fn run_blocking<T, F>(&self, operation: F) -> Result<T, String>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.inner.blocking_reads.run(operation).await
    }

    /// Number of free synchronous-read permits, for diagnostics and tests.
    #[must_use]
    pub fn blocking_reads_available(&self) -> usize {
        self.inner.blocking_reads.available()
    }

    /// Attaches the `spacedeck schema` document, for `spacedeck://schema` and
    /// `GET /api/v1/schema`.
    ///
    /// Set once by the face that built the server. A second call is ignored
    /// rather than replacing the first: the document describes one binary.
    #[must_use]
    pub fn with_schema(self, schema: Value) -> Self {
        let _ = self.inner.schema.set(Arc::new(schema));
        self
    }

    /// The schema document, when the constructing face attached one.
    #[must_use]
    pub fn schema(&self) -> Option<Arc<Value>> {
        self.inner.schema.get().cloned()
    }

    /// The process's sampler, which keeps what it probes in the telemetry ring.
    ///
    /// Shared rather than built per call: the TTL is what stops N viewers
    /// costing N probe streams, and a sampler that lives for one request has
    /// nothing to keep.
    #[must_use]
    pub fn sampler(&self) -> Arc<Sampler> {
        Arc::clone(&self.inner.sampler)
    }

    /// The process-shared resource poller used by MCP subscriptions.
    #[must_use]
    pub fn resource_poller(&self) -> Arc<ResourcePoller> {
        Arc::clone(&self.inner.resource_poller)
    }

    /// The bounded interactive operation registry shared by server faces.
    #[must_use]
    pub fn watch_registry(&self) -> WatchRegistry {
        self.inner.watch_registry.clone()
    }

    /// A job client over this server's transport, sharing the process's
    /// capability cache.
    #[must_use]
    pub fn job_client(&self) -> JobClient<'_> {
        let contexts = Arc::clone(&self.inner.contexts);
        match self.token_authority() {
            Some(authority) => spacedeck::jobs::JobClient::with_contexts_and_authority(
                self.transport(),
                contexts,
                authority,
            ),
            None => spacedeck::jobs::JobClient::with_contexts(self.transport(), contexts),
        }
    }

    /// The trend series per host, from the ring: the last few points'
    /// activity, a gap where the host was down.
    #[must_use]
    pub fn trends(&self, hosts: &[Host]) -> BTreeMap<String, Vec<Option<u64>>> {
        let Some(ring) = self.inner.sampler.ring() else {
            return BTreeMap::new();
        };
        hosts
            .iter()
            .map(|host| {
                let points = ring.read(&host.name);
                (
                    host.name.clone(),
                    ring::series(&points, ring::TREND_POINTS, Point::activity),
                )
            })
            .collect()
    }

    /// Reads trend points through the bounded blocking-read admission.
    ///
    /// Ring files belong to the operator's state root and may be slow or
    /// networked. Callers on async faces must use this seam so a fleet view
    /// cannot stall a runtime worker while preserving the synchronous helper
    /// for native callers that already run outside an async worker. Series
    /// derived from an unchanged ring directory are reused rather than
    /// reparsed while its fingerprint is unchanged.
    ///
    /// # Errors
    ///
    /// Returns an admission or blocking-task error, or the ring read error for
    /// any host whose trend file cannot be read.
    pub async fn trends_bounded(
        &self,
        hosts: &[Host],
    ) -> Result<BTreeMap<String, Vec<Option<u64>>>, String> {
        let Some(ring) = self.inner.sampler.ring().cloned() else {
            return Ok(BTreeMap::new());
        };
        let hosts = hosts.to_vec();
        let cache = Arc::clone(&self.inner.trend_cache);
        self.run_blocking(move || cache.series(&ring, hosts))
            .await?
    }

    /// Host ring files parsed by [`Self::trends_bounded`], for tests.
    #[doc(hidden)]
    #[must_use]
    pub fn trend_ring_reads(&self) -> u64 {
        self.inner.trend_cache.ring_reads.load(Ordering::Relaxed)
    }

    /// Reads historical job telemetry from this server's selected ring.
    ///
    /// The bounded blocking admission owns filesystem work. Missing history
    /// and admission/read failures remain diagnostics beside the job state.
    pub async fn job_telemetry_context(
        &self,
        host: &str,
        started_at: Option<String>,
        ended_at: Option<String>,
    ) -> TelemetryContext {
        let ring = self.inner.sampler.ring().cloned();
        let host = host.to_owned();
        let now_ms = ring::now_unix_ms();
        self.run_blocking(move || {
            job_diagnostics::from_ring(
                ring.as_ref(),
                &host,
                started_at.as_deref(),
                ended_at.as_deref(),
                now_ms,
                "server",
            )
        })
        .await
        .unwrap_or_else(|error| TelemetryContext::unavailable("server", error))
    }

    /// Counts one use of `verb` through `face`, when counting is on.
    ///
    /// The read-path counter: a date, the face and the
    /// verb, and nothing else. A failure to count is not reported — the call
    /// that was counted is the thing that matters, and it has not failed.
    pub fn note_usage(&self, face: Face, verb: &str) {
        if let Some(counter) = &self.inner.usage {
            let _ = counter.note(face, verb);
        }
    }

    /// The plan store that keeps and checks confirmation tokens.
    #[must_use]
    pub fn plans(&self) -> &PlanStore {
        &self.inner.plans
    }

    /// Which face is being served.
    ///
    /// [`Face::Mcp`] unless something set it, which is what the stdio face
    /// does by not needing to.
    #[must_use]
    pub fn face(&self) -> Face {
        FACE.try_with(|face| *face).unwrap_or(Face::Mcp)
    }

    /// The audit log, for the faces that read it back as history.
    #[must_use]
    pub fn audit_log(&self) -> Option<&AuditLog> {
        self.inner.audit.as_ref()
    }

    /// Where this server records mutating actions, if anywhere.
    ///
    /// Exposed so a test can assert what a face wrote without knowing how the
    /// server found the file.
    #[must_use]
    pub fn audit_path(&self) -> Option<&Path> {
        self.inner.audit.as_ref().map(AuditLog::path)
    }

    /// The local state handles selected when this server was built.
    ///
    /// Diagnostics must inspect these handles, rather than discovering paths
    /// from the environment of the blocking worker. That distinction keeps a
    /// test fixture and a service launched with explicit state on their own
    /// files.
    #[cfg(any(feature = "http", feature = "mcp"))]
    pub(crate) fn doctor_stores(&self) -> LocalStores {
        LocalStores {
            audit: self.inner.audit.clone(),
            usage: self.inner.usage.clone(),
            ring: self.inner.sampler.ring().cloned(),
            ledger: self.inner.ledger.clone(),
            plans: Some(self.inner.plans.clone()),
        }
    }

    /// The ledger selected alongside this server's audit state.
    #[must_use]
    #[cfg(any(feature = "http", feature = "mcp"))]
    pub(crate) fn ledger_store(&self) -> Option<&Ledger> {
        self.inner.ledger.as_ref()
    }

    /// The configuration, for the faces that render parts of it.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// The configured token authority, when this deployment can make new
    /// idempotency claims.
    #[must_use]
    pub fn token_authority(&self) -> Option<TokenAuthority> {
        self.inner.config.token_authority.clone()
    }

    /// Resolves the configured token authority against the complete inventory.
    ///
    /// The authority is deliberately checked against every inventory host,
    /// rather than the candidate set for the current operation. A submit
    /// narrowed to one worker must not silently move token ownership to that
    /// worker, and a missing authority must refuse before a token can be
    /// claimed. Inventory parsing performs the same validation for normal
    /// construction; this guard also covers callers that construct `Config`
    /// and `Inventory` independently in a service or test.
    ///
    /// # Errors
    ///
    /// Returns a refused error when the authority is missing, invalid, points
    /// at an unknown or mismatched host, or is tagged `no-exec`.
    pub fn require_token_authority(&self) -> Result<(TokenAuthority, Host), FaceError> {
        let authority = self.token_authority().ok_or_else(|| {
            FaceError::coded(
                ErrorCode::InvalidArguments,
                "submit with an idempotency_token needs [token_authority] with locator, machine_id and namespace; no token claim was attempted",
            )
        })?;
        authority
            .validate()
            .map_err(|error| FaceError::coded(ErrorCode::InvalidArguments, error.to_string()))?;
        let host = authority
            .host(self.inner.inventory.hosts())
            .map_err(|error| FaceError::coded(ErrorCode::InvalidArguments, error.to_string()))?;
        if host.is_no_exec() {
            return Err(FaceError::coded(
                ErrorCode::NoExec,
                format!(
                    "token authority host {:?} is tagged no-exec and cannot carry token metadata",
                    host.name
                ),
            ));
        }
        Ok((authority, host.clone()))
    }

    /// Resolves the fixed run authority and requires its explicitly configured
    /// state root before a coordinated operation can be approved or placed.
    ///
    /// Kept in shared state because gang watch is available in native-only
    /// builds where protocol operations are not compiled.
    pub(crate) fn require_run_authority(&self) -> Result<(TokenAuthority, Host), FaceError> {
        let (authority, host) = self.require_token_authority().map_err(|error| {
            FaceError::refused_with_data(
                error.message,
                Some(serde_json::json!({
                    "code": error.code,
                    "run_error": {
                        "schema": "spacedeck/run-error-v1",
                        "kind": "authority_required",
                    },
                })),
            )
        })?;
        if !host
            .state_root
            .as_deref()
            .is_some_and(|root| Path::new(root).is_absolute())
        {
            return Err(FaceError::refused_with_data(
                format!(
                    "coordinated manifest operations require an explicit absolute state_root on token authority host {:?}; no approval, manifest or run state was written",
                    host.name
                ),
                Some(serde_json::json!({
                    "code": contract::ErrorCode::InvalidArguments,
                    "run_error": {
                        "schema": "spacedeck/run-error-v1",
                        "kind": "absolute_authority_root_required",
                    },
                })),
            ));
        }
        Ok((authority, host))
    }

    /// The effective safety policy carried in a private approval binding.
    ///
    /// This is input to the HMAC-backed plan binding, never a public answer or
    /// audit payload. Passthrough values belong in this private identity so a
    /// server restart with different credentials invalidates old approvals.
    /// A missing variable stays absent; public projections expose names only.
    #[must_use]
    pub fn approval_config(&self) -> Value {
        let config = &self.inner.config;
        serde_json::json!({
            "limits": {
                "max_hosts_per_op": config.limits.max_hosts_per_op,
                "max_jobs_per_manifest": config.limits.max_jobs_per_manifest,
                "max_running_per_manifest": config.limits.max_running_per_manifest,
                "max_tenants": config.limits.max_tenants,
                "autoconfirm_max_hosts": config.limits.autoconfirm_max_hosts,
                "max_watch_operations": config.limits.max_watch_operations,
                "max_event_connections": config.limits.max_event_connections,
            },
            "defaults": {
                "user": config.defaults.user,
                "max_concurrent": config.defaults.max_concurrent,
                "connect_timeout_secs": config.defaults.connect_timeout.as_secs(),
                "connect_timeout_nanos": config.defaults.connect_timeout.subsec_nanos(),
                "handshake_timeout_secs": config.defaults.handshake_timeout.as_secs(),
                "handshake_timeout_nanos": config.defaults.handshake_timeout.subsec_nanos(),
                "command_timeout_secs": config.defaults.command_timeout.as_secs(),
                "command_timeout_nanos": config.defaults.command_timeout.subsec_nanos(),
                "sampler_ttl_secs": config.defaults.sampler_ttl.as_secs(),
                "sampler_ttl_nanos": config.defaults.sampler_ttl.subsec_nanos(),
                "ring_samples": config.defaults.ring_samples,
                "job_retention_days": config.defaults.job_retention_days,
                "env_passthrough": config.defaults.env_passthrough,
                "env_passthrough_values": env::lift(&config.defaults.env_passthrough),
                "state_root": config.defaults.state_root,
            },
            "hooks": {
                "job_done": config.hooks.job_done,
            },
            "token_authority": config.token_authority.as_ref().map(|authority| {
                serde_json::json!({
                    "locator": authority.locator,
                    "machine_id": authority.machine_id,
                    "namespace": authority.namespace,
                })
            }),
        })
    }

    /// Target identities included in a private approval binding.
    ///
    /// Inventory names alone are insufficient: changing an address behind an
    /// unchanged name would make a confirmed request reach a different target.
    #[must_use]
    pub fn approval_targets(&self, hosts: &[Host]) -> Value {
        hosts
            .iter()
            .map(|host| {
                serde_json::json!({
                    "name": host.name,
                    "addr": host.addr,
                    "mac": host.mac,
                    "local": host.local,
                    "peer_addr": host.peer_addr,
                    "state_root": host.state_root,
                    "slots": host.slots,
                    "gpus": host.gpus,
                    "slots_explicit": host.slots_explicit,
                    "path": host.path,
                    "strict_gpu": host.strict_gpu,
                    "strict_runner": host.strict_runner,
                    "tags": host.tags,
                })
            })
            .collect::<Vec<_>>()
            .into()
    }

    /// The inventory.
    #[must_use]
    pub fn inventory(&self) -> &Inventory {
        &self.inner.inventory
    }

    /// The transport used by every operation.
    #[must_use]
    pub fn transport(&self) -> &dyn Transport {
        self.inner.transport.as_ref()
    }

    /// Resolves a host-set expression under the inventory allowlist.
    ///
    /// Always `Allowlist::Enforced`: no face has an equivalent of the CLI's
    /// `--unsafe-any-host`, by design, and no argument that reaches this
    /// function can change that. The rules it applies — matched nothing, and
    /// the blast-radius cap, which is the configuration's — live in core, so
    /// the three faces cannot answer the same expression differently.
    ///
    /// Read-only: a host tagged `no-exec` resolves like any other, because
    /// `fleet_status` and the sync tools have every reason to see it.
    /// [`Self::exec_hosts`] is the one for tools that run something.
    ///
    /// # Errors
    ///
    /// [`FaceError::refused`] when the expression does not parse, matches
    /// nothing, or resolves to more hosts than `limits.max_hosts_per_op`.
    pub fn hosts(&self, expression: &str) -> Result<Vec<Host>, FaceError> {
        self.resolve(expression, Usage::ReadOnly)
    }

    /// Resolves one exact inventory identity for a workflow query.
    ///
    /// Workflow ownership is host scoped. A group or rangeset that happens to
    /// contain one host is still not an identity the caller can safely bind to,
    /// so the expression must be the selected host's exact inventory name.
    ///
    /// # Errors
    ///
    /// Returns a refused error when the expression is invalid, does not select
    /// exactly one host, or does not name that host exactly.
    pub fn workflow_host(&self, expression: &str) -> Result<Host, FaceError> {
        let hosts = self.hosts(expression)?;
        let Some(host) = hosts.into_iter().next() else {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                "workflow requires exactly one inventory host",
            ));
        };
        if host.name != expression {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                format!(
                    "workflow requires the exact singleton inventory identity {:?}",
                    host.name
                ),
            ));
        }
        Ok(host)
    }

    /// Resolves one exact inventory identity for a mutating workflow stage.
    ///
    /// The query path may inspect a sync-only host, while a stage must honor
    /// the inventory's `no-exec` boundary just like every other mutation.
    ///
    /// # Errors
    ///
    /// Returns a refused error when the expression is invalid, does not select
    /// exactly one exact host, or selects a host tagged `no-exec`.
    pub fn workflow_exec_host(&self, expression: &str) -> Result<Host, FaceError> {
        let hosts = self.exec_hosts(expression)?;
        let Some(host) = hosts.into_iter().next() else {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                "workflow requires exactly one inventory host",
            ));
        };
        if host.name != expression {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                format!(
                    "workflow requires the exact singleton inventory identity {:?}",
                    host.name
                ),
            ));
        }
        Ok(host)
    }

    /// Resolves and validates a public workflow context against inventory.
    ///
    /// # Errors
    ///
    /// Returns a refused error when the context is invalid, its host is not an
    /// exact executable inventory host, or its state base differs from that
    /// host's configured state root.
    pub fn workflow_context_host(&self, context: &workflow::Context) -> Result<Host, FaceError> {
        context
            .validate()
            .map_err(|error| FaceError::coded(ErrorCode::InvalidArguments, error.to_string()))?;
        let host = self.workflow_exec_host(&context.host)?;
        if host.state_root != context.state_base {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                "workflow context state_base differs from the selected inventory host",
            ));
        }
        Ok(host)
    }

    fn resolve(&self, expression: &str, usage: Usage) -> Result<Vec<Host>, FaceError> {
        hostset::resolve_hosts(
            expression,
            &self.inner.inventory,
            Allowlist::Enforced,
            &self.inner.config.limits,
            usage,
        )
        // Coded, not just worded: `unknown_host`, `matched_nothing`,
        // `too_many_hosts` and `no_exec` are four different things to do about
        // it and used to differ only in prose.
        .map_err(FaceError::from)
    }

    /// Turns a cancel selector into the jobs it names.
    ///
    /// The rule is [`spacedeck::jobs::resolve_cancel`], which every face
    /// now shares: exactly one selector, terminal jobs dropped for everything
    /// but a single job id, a gang matched by its id or by the manifest name
    /// it launched under, and a stable order so two calls against an unchanged
    /// fleet name the same jobs in the same sequence.
    ///
    /// The hosts whose poll failed come back beside the targets, each with its
    /// typed error: a face turns "no target, some host unanswered" into
    /// `unreachable` and "targets, some host unanswered" into a partial answer,
    /// and neither is possible from a list of targets alone.
    ///
    /// # Errors
    ///
    /// [`FaceError::refused`] when no selector was given, more than one was, or
    /// a job id does not parse.
    pub async fn resolve_cancel(
        &self,
        client: &JobClient<'_>,
        hosts: &[Host],
        args: &JobCancelArgs,
    ) -> Result<ResolvedCancel, FaceError> {
        // This face has no `--all-mine`: an agent must not be able to stop
        // every job on the fleet with one argument it chose itself.
        let selector = CancelSelector::try_from_parts(
            args.job_id.as_deref(),
            args.manifest_id.as_deref(),
            args.gang_id.as_deref(),
            false,
        )
        .map_err(|e| match e {
            // This face has no `--all-mine`, so its sentence names three
            // selectors rather than four.
            CancelError::Selector => FaceError::coded(
                ErrorCode::InvalidArguments,
                "give exactly one of job_id, manifest_id or gang_id",
            ),
            other @ CancelError::Job(_) => FaceError::from(other),
        })?;
        let resolution =
            jobs::resolve_cancel(client, hosts, &selector, ReadBounds::of(self.config())).await;
        // Owned, so the answer does not borrow the host slice the caller
        // resolved: the tool holds it through permission checking and the cancel loop.
        Ok(ResolvedCancel {
            targets: resolution
                .targets
                .into_iter()
                .map(|target| (target.host.clone(), target.job_id))
                .collect(),
            unreachable: resolution
                .unreachable
                .into_iter()
                .map(|unreachable| (unreachable.host.clone(), unreachable.error))
                .collect(),
            what: selector.describe(),
        })
    }

    /// Resolves a host set for a verb that will run something on every host.
    ///
    /// [`Self::hosts`] with the `no-exec` refusal added. The tag means "do not
    /// run things here" and not "hide this machine", so the read-only tools
    /// keep using the plain resolver — a tagged login node should still appear
    /// in `fleet_status` and still be a sync destination.
    ///
    /// # Errors
    ///
    /// As [`Self::hosts`], plus [`FaceError::refused`] naming the tagged hosts.
    pub fn exec_hosts(&self, expression: &str) -> Result<Vec<Host>, FaceError> {
        self.resolve(expression, Usage::Exec)
    }

    /// Resolves every exec-eligible inventory host for implicit diagnostic
    /// sweeps, skipping `no-exec` hosts while keeping `limits.max_hosts_per_op`.
    ///
    /// # Errors
    ///
    /// Returns [`FaceError::refused`] when the exec-eligible hosts exceed
    /// `limits.max_hosts_per_op`.
    pub fn default_exec_hosts(&self) -> Result<Vec<Host>, FaceError> {
        hostset::default_exec_hosts(&self.inner.inventory, &self.inner.config.limits)
            .map_err(FaceError::from)
    }

    #[cfg(any(feature = "http", feature = "mcp"))]
    pub(crate) async fn shutdown_transport(&self) {
        if let Some(transport) = &self.inner.host_transport {
            transport.shutdown().await;
        }
    }

    /// Resolves a `run` set and sets aside every host a weekday reservation
    /// keeps out of it now, as the command-line face does.
    ///
    /// # Errors
    ///
    /// What [`Self::exec_hosts`] refuses, and `no_eligible_host` when the
    /// reservations leave nothing to run on.
    pub fn run_hosts(&self, expression: &str) -> Result<(Vec<Host>, Vec<Exclusion>), FaceError> {
        let hosts = self.exec_hosts(expression)?;
        let split = schedule::split_by_reservation_now(hosts, expression);
        if split.kept.is_empty() {
            return Err(FaceError::coded(
                ErrorCode::NoEligibleHost,
                schedule::reserved_refusal(expression, &split.excluded),
            ));
        }
        Ok((split.kept, split.excluded))
    }

    /// The fan-out options a `run` request asks for over the shared command
    /// defaults: its `max_concurrent`, which may lower the configured cap and
    /// never raise it, and its `timeout_secs`. Both faces read them so.
    #[must_use]
    pub fn run_options(
        &self,
        max_concurrent: Option<usize>,
        timeout_secs: Option<u64>,
    ) -> RunOptions {
        let defaults = &self.config().defaults;
        RunOptions {
            max_concurrent: max_concurrent
                .unwrap_or(defaults.max_concurrent)
                .min(defaults.max_concurrent)
                .max(1),
            timeout: timeout_secs.map_or(defaults.command_timeout, Duration::from_secs),
            ..RunOptions::for_commands(defaults)
        }
    }

    /// The hosts a `run` executes on and what it left out, as the command
    /// line decides them: with a pick, the one host the matrix placement
    /// path chooses with this process's sampler; without, the set
    /// less its weekday reservations. Every malformed pick key is
    /// refused first, so a pick contacts no host for a call that could not
    /// run.
    ///
    /// # Errors
    ///
    /// What [`PickKeys::options`] and [`Self::run_hosts`] refuse, and for a
    /// pick that admitted nothing `no_eligible_host` with every exclusion as
    /// `excluded` in its data, so nothing runs.
    pub async fn run_targets(
        &self,
        expression: &str,
        keys: PickKeys<'_>,
    ) -> Result<RunTargets, FaceError> {
        let Some(options) = keys.options()? else {
            let (hosts, reserved) = self.run_hosts(expression)?;
            return Ok(RunTargets {
                hosts,
                reserved,
                pick: None,
                placement: None,
            });
        };
        let hosts = self.exec_hosts(expression)?;
        let client = spacedeck::jobs::JobClient::new(self.transport());
        let sampler = self.sampler();
        let pick =
            schedule::pick_host_now(&client, &hosts, expression, &options, Some(&sampler)).await;
        let Some(chosen) = pick
            .chosen
            .as_deref()
            .and_then(|name| hosts.iter().find(|host| host.name == name))
        else {
            return Err(FaceError::refused_with_data(
                pick.refusal(expression),
                Some(serde_json::json!({
                    "code": ErrorCode::NoEligibleHost,
                    "excluded": pick.excluded,
                })),
            ));
        };
        Ok(RunTargets {
            hosts: vec![chosen.clone()],
            reserved: Vec::new(),
            pick: Some(options),
            placement: Some(pick),
        })
    }

    /// Resolves a sync profile's endpoint and an optional caller narrowing.
    ///
    /// A narrowing expression must select a nonempty subset of the profile's
    /// own endpoint. This check is performed before planning and execution, so
    /// the selected hosts and the bound approval request stay identical across
    /// both phases.
    ///
    /// # Errors
    ///
    /// Returns a refused error when either expression is invalid, selects no
    /// hosts, or the narrowing would widen the profile's endpoint.
    pub fn sync_hosts(
        &self,
        profile_expression: &str,
        narrowed: Option<&str>,
    ) -> Result<(String, Vec<Host>), FaceError> {
        let profile_hosts = self.hosts(profile_expression)?;
        let Some(narrowed) = narrowed else {
            return Ok((profile_expression.to_owned(), profile_hosts));
        };
        let requested = self.hosts(narrowed)?;
        let allowed: BTreeSet<&str> = profile_hosts
            .iter()
            .map(|host| host.name.as_str())
            .collect();
        if requested
            .iter()
            .any(|host| !allowed.contains(host.name.as_str()))
        {
            return Err(FaceError::coded(
                ErrorCode::InvalidArguments,
                format!(
                    "sync host set {narrowed:?} widens profile host set {profile_expression:?}"
                ),
            ));
        }
        // Keep inventory/profile order even when the narrowing expression uses
        // a different order. Stable order is part of the approval binding.
        let selected: BTreeSet<&str> = requested.iter().map(|host| host.name.as_str()).collect();
        let hosts = profile_hosts
            .into_iter()
            .filter(|host| selected.contains(host.name.as_str()))
            .collect();
        Ok((narrowed.to_owned(), hosts))
    }

    /// The deployment's half of a submit's options.
    ///
    /// The same fields the command line fills in, from the same configuration:
    /// a face that quietly dropped the environment passthrough or the tenant
    /// cap would be a different tool wearing the same file.
    #[must_use]
    pub fn submit_options(
        &self,
        token: Option<String>,
        drain_to_completion: bool,
    ) -> SubmitOptions {
        let config = &self.inner.config;
        SubmitOptions {
            token,
            allow_degraded: false,
            drain_to_completion,
            retention_days: config.defaults.job_retention_days,
            concurrency: config.defaults.max_concurrent,
            env_passthrough: config.defaults.env_passthrough.clone(),
            max_tenants: Some(config.limits.max_tenants),
            run_id: None,
            sampler: Some(self.sampler()),
            wall_clock: None,
        }
    }

    /// Appends one audit record, best effort.
    ///
    /// A failure to write the audit is worth reporting but not worth aborting a
    /// completed action over: the action already happened, and the record is a
    /// reconstruction aid rather than a control.
    pub fn record(&self, entry: &AuditEntry) {
        let Some(log) = &self.inner.audit else {
            return;
        };
        // The client and the token are stamped by `AuditLog::append` itself,
        // from the core's own task-locals, so every face gets them and not
        // only this one — an action recorded without saying which token
        // authorised it is one the trail cannot attribute to the phone or to
        // the operator, which is why grant attribution is recorded.
        // What is left here is bridging this crate's `Grant`, which is an
        // authorisation decision, to the *name* the trail records.
        let _ = audit::AUTHORISED_BY.sync_scope(
            Grant::current().map(|grant| grant.as_str().to_owned()),
            || log.append(entry),
        );
    }

    /// The plan and confirmation check every mutating tool uses.
    ///
    /// Returns `Ok(None)` when the caller may proceed — either it presented a
    /// valid token, or the blast radius is inside `autoconfirm_max_hosts` — and
    /// `Ok(Some(plan))` when it must read the plan and call again.
    ///
    /// # Errors
    ///
    /// [`FaceError::refused`] for a token that is unknown, spent, expired or
    /// minted for another verb, and [`FaceError::internal`] when the plan store
    /// cannot be written.
    pub fn gate(&self, request: &Gate<'_>) -> Result<Option<PlanRequired>, FaceError> {
        self.gate_with_plan(request, false)
    }

    /// Checks permission, optionally requiring a plan without performing work.
    ///
    /// Explicit plan mode is a request semantic, not a host-count hint. It
    /// therefore reaches the shared core permission check before any workload operation,
    /// including calls small enough for automatic confirmation.
    ///
    /// # Errors
    ///
    /// Returns a refused error for an invalid, expired, spent, or mismatched
    /// plan token, and an internal error when the plan store cannot be read or
    /// written.
    pub fn gate_with_plan(
        &self,
        request: &Gate<'_>,
        plan_only: bool,
    ) -> Result<Option<PlanRequired>, FaceError> {
        let mut request = request.clone().with_plan_only(plan_only);
        // A host name is only an inventory alias.  Bind the effective
        // configuration and the resolved transport target as part of every
        // server approval so a token cannot be confirmed after an address,
        // SSH alias, connection policy, or safety limit changed underneath
        // it. Keeping this in the shared permission check also gives HTTP and MCP the
        // same private binding without making every tool remember the fields.
        // `run` has a typed canonical payload shared with the CLI, including
        // the exact rendered script and effective fan-out options. Every
        // other server action uses the generic deployment envelope below.
        if request.action != "run"
            || request.payload.get("kind").and_then(Value::as_str) != Some("run")
        {
            request.payload = self.approval_payload(&request)?;
        }
        let decided = plan::check(
            &self.inner.plans,
            &request,
            self.inner.config.limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .map_err(gate_error)?;
        // A picked run's plan and confirmation are marked as its execution
        // is; only a picked run's payload carries `pick`.
        let picked = request.action == "run" && request.payload.get("pick").is_some();
        match decided {
            plan::Gated::Proceed { entry } => {
                if let Some(entry) = entry {
                    self.record(&entry.picked(picked));
                }
                Ok(None)
            }
            plan::Gated::Confirm { entry, plan } => {
                self.record(&entry.picked(picked));
                Ok(Some(PlanRequired {
                    confirmation_required: true,
                    plan_token: plan.token,
                    expires_at: plan.expires_at,
                    action: request.action.to_owned(),
                    run_id: None,
                    summary: request.summary.to_owned(),
                    hosts: request.hosts.to_vec(),
                    next_step: format!(
                        "read the summary, then call {} again with plan_token to execute",
                        request.action
                    ),
                    liveness_errors: Vec::new(),
                    jobs: Vec::new(),
                    placement: None,
                }))
            }
        }
    }

    /// Adds deployment and target identity to the private approval request.
    ///
    /// The original tool payload remains nested under `request`: it is the
    /// action's effective arguments, while `config` and `targets` are the
    /// server-side facts that determine where and how those arguments run.
    /// Relay hosts are included when a payload names them under
    /// `relay_hosts`, as `wake --via` has two sets of targets.
    fn approval_payload(&self, request: &Gate<'_>) -> Result<Value, FaceError> {
        let mut names = request.hosts.to_vec();
        if let Some(relays) = request.payload.get("relay_hosts").and_then(Value::as_array) {
            for name in relays.iter().filter_map(Value::as_str) {
                if !names.iter().any(|known| known == name) {
                    names.push(name.to_owned());
                }
            }
        }

        let mut targets = Vec::with_capacity(names.len());
        for name in names {
            let host = self.inner.inventory.get(&name).ok_or_else(|| {
                FaceError::internal(format!("approval target {name:?} is not in the inventory"))
            })?;
            let transport = self
                .inner
                .transport
                .approval_identity(host)
                .map_err(|error| FaceError::internal(error.to_string()))?;
            targets.push(serde_json::json!({
                "name": host.name,
                "inventory": {
                    "addr": host.addr,
                    "mac": host.mac,
                    "local": host.local,
                    "peer_addr": host.peer_addr,
                    "state_root": host.state_root,
                    "slots": host.slots,
                    "gpus": host.gpus,
                    "slots_explicit": host.slots_explicit,
                    "path": host.path,
                    "strict_gpu": host.strict_gpu,
                    "strict_runner": host.strict_runner,
                    "tags": host.tags,
                },
                "transport": transport,
            }));
        }

        Ok(serde_json::json!({
            "approval_version": 1,
            "request": request.payload,
            "config": self.approval_config(),
            "targets": targets,
        }))
    }
}

/// The face error when permission is refused: internal only when the plan store failed.
fn gate_error(error: plan::GateError) -> FaceError {
    match error {
        plan::GateError::Token(plan::PlanError::Io { .. }) => {
            FaceError::internal(error.to_string())
        }
        other => FaceError::coded(ErrorCode::from(&other), other.to_string()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    #[cfg(any(feature = "http", feature = "mcp"))]
    use crate::requests::{CopyArgs, FetchArgs, GpusIdleArgs, WakeArgs};
    #[cfg(unix)]
    use spacedeck::exec::RunOptions;
    use spacedeck::ring::Ring;
    use spacedeck::telemetry::HostSample;
    use std::path::Path;
    use std::sync::atomic;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, SystemTime};
    use std::{fs, future, process, thread, time as std_time};
    use tokio::{task, time};

    /// A tool call over a listener that arrives with no grant is refused, not
    /// run.
    ///
    /// The read-only rail reads a decision the listener made and put in the
    /// request. Once, it read a task-local the transport did not carry and
    /// silently stopped applying; this asserts what the absent case means, so
    /// the same loss cannot become permission again.
    #[test]
    fn a_listener_call_with_no_grant_may_not_mutate() {
        let over_stdio = deck("no-grant-stdio");
        assert!(over_stdio.may_mutate_with(None));
        assert!(over_stdio.may_mutate_with(Some(Grant::Full)));
        assert!(!over_stdio.may_mutate_with(Some(Grant::ReadOnly)));

        let over_http = deck("no-grant-http").served_over_http();
        assert!(!over_http.may_mutate_with(None));
        assert!(over_http.may_mutate_with(Some(Grant::Full)));
        assert!(!over_http.may_mutate_with(Some(Grant::ReadOnly)));
    }

    #[tokio::test]
    async fn watcher_cleanup_keeps_reconnect_replacement() {
        let deck = deck("watcher-reconnect");
        let old = tokio::spawn(future::pending::<()>());
        let old_generation = deck.add_watcher(7, "spacedeck://jobs".to_owned(), old);
        let replacement = tokio::spawn(future::pending::<()>());
        let replacement_generation =
            deck.add_watcher(7, "spacedeck://jobs".to_owned(), replacement);
        assert_ne!(old_generation, replacement_generation);

        for _ in 0..32 {
            if deck.watcher_count() == 1 {
                break;
            }
            task::yield_now().await;
        }
        assert_eq!(deck.watcher_count(), 1);
        deck.remove_watcher(7, "spacedeck://jobs");
        for _ in 0..32 {
            if deck.watcher_count() == 0 {
                break;
            }
            task::yield_now().await;
        }
        assert_eq!(deck.watcher_count(), 0);
    }

    #[tokio::test]
    async fn watcher_reaper_removes_completed_and_panicked_workers() {
        let deck = deck("watcher-reaper");
        let completed = tokio::spawn(async {});
        assert_ne!(
            deck.add_watcher(8, "spacedeck://jobs".to_owned(), completed),
            0
        );
        for _ in 0..32 {
            if deck.watcher_count() == 0 {
                break;
            }
            task::yield_now().await;
        }
        assert_eq!(deck.watcher_count(), 0);

        let panicked = tokio::spawn(async {
            panic!("test watcher panic");
        });
        assert_ne!(
            deck.add_watcher(8, "spacedeck://jobs".to_owned(), panicked),
            0
        );
        for _ in 0..32 {
            if deck.watcher_count() == 0 {
                break;
            }
            task::yield_now().await;
        }
        assert_eq!(deck.watcher_count(), 0);
    }

    #[tokio::test]
    async fn poisoned_watcher_registry_refuses_and_reaps_worker() {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let deck = deck("watcher-poison");
        let watchers = Arc::clone(&deck.inner);
        let poison = thread::spawn(move || {
            let _guard = watchers.watchers.lock().unwrap();
            panic!("poison watcher registry");
        });
        assert!(poison.join().is_err(), "the poisoning panic must be joined");

        let dropped = Arc::new(AtomicBool::new(false));
        let worker_dropped = Dropped(Arc::clone(&dropped));
        let handle = tokio::spawn(async move {
            let _dropped = worker_dropped;
            future::pending::<()>().await;
        });
        assert!(
            deck.try_add_watcher(1, "spacedeck://jobs".to_owned(), handle)
                .is_none()
        );
        for _ in 0..32 {
            if dropped.load(Ordering::Acquire) {
                break;
            }
            task::yield_now().await;
        }
        assert!(
            dropped.load(Ordering::Acquire),
            "the refused worker must be aborted and reaped"
        );
    }

    #[tokio::test]
    async fn exhausted_watcher_generations_preserve_the_existing_registration() {
        let deck = deck("watcher-generation-exhaustion");
        let original = tokio::spawn(future::pending::<()>());
        let original_abort = original.abort_handle();
        assert!(
            deck.try_add_watcher(9, "spacedeck://jobs".to_owned(), original)
                .is_some()
        );
        deck.inner
            .next_watcher_generation
            .store(u64::MAX, atomic::Ordering::Relaxed);
        let replacement = tokio::spawn(future::pending::<()>());
        let replacement_abort = replacement.abort_handle();
        assert!(
            deck.try_add_watcher(9, "spacedeck://jobs".to_owned(), replacement)
                .is_none()
        );
        assert_eq!(deck.watcher_count(), 1);
        assert!(!original_abort.is_finished());
        time::timeout(Duration::from_secs(1), async {
            while !replacement_abort.is_finished() {
                task::yield_now().await;
            }
        })
        .await
        .expect("refused worker must be reaped");
        deck.remove_watcher(9, "spacedeck://jobs");
    }

    #[tokio::test]
    async fn legacy_watcher_registry_refuses_beyond_its_bound() {
        let deck = deck("watcher-cap");
        let mut registered = Vec::with_capacity(MAX_LEGACY_WATCHERS);
        for session in 0..MAX_LEGACY_WATCHERS {
            let uri = format!("spacedeck://jobs/{session}/log");
            let handle = tokio::spawn(future::pending::<()>());
            assert!(deck.try_add_watcher(session, uri.clone(), handle).is_some());
            registered.push((session, uri));
        }
        assert_eq!(deck.watcher_count(), MAX_LEGACY_WATCHERS);

        let overflow = tokio::spawn(future::pending::<()>());
        assert!(
            deck.try_add_watcher(
                MAX_LEGACY_WATCHERS,
                "spacedeck://jobs/overflow/log".to_owned(),
                overflow
            )
            .is_none()
        );
        assert_eq!(deck.watcher_count(), MAX_LEGACY_WATCHERS);

        for (session, uri) in registered {
            deck.remove_watcher(session, &uri);
        }
        for _ in 0..64 {
            if deck.watcher_count() == 0 {
                break;
            }
            task::yield_now().await;
        }
        assert_eq!(deck.watcher_count(), 0);
    }

    /// A server over a small inventory, with its plan store in a scratch
    /// directory and no audit log.
    ///
    /// No audit log on purpose: `AuditLog::discover` resolves `$HOME`, and a
    /// test that found it would append to the operator's own security trail —
    /// which is exactly what happened for a fortnight (see `Spacedeck::new`).
    /// A scratch server whose sampler ring lives under a private directory.
    fn deck_with_ring(name: &str) -> (Spacedeck, Ring, Vec<Host>) {
        let (config, inventory) = Inventory::from_toml(
            r#"
[hosts.queue1]
addr = "10.254.0.2"

[hosts.queue2]
addr = "10.254.0.3"
"#,
        )
        .unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-state-trends-{}-{name}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        let ring = Ring::at(dir.join("telemetry"), 64);
        let hosts = inventory.hosts().to_vec();
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from(SshTransport::from_user_config(
                "nobody".to_owned(),
            ))),
            PlanStore::at(dir.join("plans")),
            None,
            None,
            Some(ring.clone()),
        );
        (deck, ring, hosts)
    }

    fn sample(host: &str) -> HostSample {
        HostSample {
            host: host.to_owned(),
            reachable: true,
            ..HostSample::default()
        }
    }

    /// Repeated fleet views over an unchanged ring parse each file once, and
    /// a changed ring is read again rather than served from the cache.
    #[tokio::test]
    async fn trends_bounded_reuses_unchanged_ring_and_rereads_changes() {
        let (deck, ring, hosts) = deck_with_ring("cache");
        for host in &hosts {
            ring.record_at(&sample(&host.name), 1_000).unwrap();
        }
        let first = deck.trends_bounded(&hosts).await.unwrap();
        let reads = deck.trend_ring_reads();
        assert_eq!(reads, hosts.len() as u64);
        assert_eq!(first["queue1"].len(), 1);

        let second = deck.trends_bounded(&hosts).await.unwrap();
        assert_eq!(second, first);
        assert_eq!(
            deck.trend_ring_reads(),
            reads,
            "an unchanged ring must not be parsed again"
        );

        ring.record_at(&sample("queue1"), 2_000).unwrap();
        let third = deck.trends_bounded(&hosts).await.unwrap();
        assert_eq!(third["queue1"].len(), 2, "the appended point is visible");
        assert_eq!(third["queue2"].len(), 1);
        assert!(
            deck.trend_ring_reads() > reads,
            "a changed ring must be read again"
        );
    }

    #[tokio::test]
    async fn poisoned_trend_cache_is_bypassed() {
        let (deck, ring, hosts) = deck_with_ring("cache-poison");
        for host in &hosts {
            ring.record_at(&sample(&host.name), 1_000).unwrap();
        }
        let cache = Arc::clone(&deck.inner.trend_cache);
        let poison = thread::spawn(move || {
            let _guard = cache.state.lock().unwrap();
            panic!("poison trend cache");
        });
        assert!(poison.join().is_err(), "the poisoning panic must be joined");

        let first = deck.trends_bounded(&hosts).await.unwrap();
        assert_eq!(first["queue1"].len(), 1);
        assert_eq!(deck.trend_ring_reads(), hosts.len() as u64);
        let second = deck.trends_bounded(&hosts).await.unwrap();
        assert_eq!(second, first);
        assert_eq!(
            deck.trend_ring_reads(),
            (hosts.len() * 2) as u64,
            "a poisoned cache must be bypassed on every request"
        );
    }

    #[test]
    fn trend_cache_does_not_store_beyond_its_host_bound() {
        let cache = TrendCache::default();
        let fingerprint = RingFingerprint {
            directory: None,
            entries: Vec::new(),
        };
        let fresh = (0..=MAX_TREND_CACHE_HOSTS)
            .map(|index| (format!("host-{index}"), vec![Some(index as u64)]))
            .collect();

        cache.store(fingerprint, fresh);

        let state = cache.state.lock().unwrap();
        assert_eq!(state.series.len(), MAX_TREND_CACHE_HOSTS);
        assert!(
            state
                .series
                .contains_key(&format!("host-{}", MAX_TREND_CACHE_HOSTS - 1))
        );
        assert!(
            !state
                .series
                .contains_key(&format!("host-{MAX_TREND_CACHE_HOSTS}"))
        );
    }

    /// A ring directory nothing has written to yet has a fingerprint of its
    /// own, distinct from an empty directory's, so a cache can be held
    /// against it; a path that cannot be listed has none and is never cached.
    #[test]
    fn a_ring_fingerprint_tells_an_absent_directory_from_an_empty_or_unlistable_one() {
        let dir = spacedeck_test_support::scratch("state-ring-fingerprint");
        let absent =
            RingFingerprint::take(&dir.join("absent")).expect("an absent ring is a known state");
        assert!(absent.directory.is_none());
        assert!(absent.entries.is_empty());

        let empty = RingFingerprint::take(&dir).expect("an empty ring directory");
        assert!(empty.directory.is_some());
        assert!(empty.entries.is_empty());
        assert!(absent != empty, "an absent ring read as an empty one");

        fs::write(dir.join("queue1.jsonl"), "{}\n").unwrap();
        let written = RingFingerprint::take(&dir).expect("a ring directory with one file");
        assert_eq!(written.entries.len(), 1);
        assert_eq!(written.entries[0].0, "queue1.jsonl");
        assert!(
            written != empty,
            "a new ring file left the fingerprint unchanged"
        );

        assert!(
            RingFingerprint::take(&dir.join("queue1.jsonl")).is_none(),
            "a file was fingerprinted as a ring directory"
        );
        let _ = fs::remove_dir_all(dir);
    }

    /// `gpus_idle` answers from the ring the deck's sampler writes: one row
    /// per host asked about, resting on the samples inside the window.
    #[cfg(any(feature = "http", feature = "mcp"))]
    #[tokio::test]
    async fn gpus_idle_reads_the_decks_own_ring_over_the_requested_window() {
        let (deck, ring, _hosts) = deck_with_ring("gpus-idle");
        let now = ring::now_unix_ms();
        ring.record_at(&sample("queue1"), now - 60_000).unwrap();
        ring.record_at(&sample("queue1"), now - 30_000).unwrap();
        // Outside a thirty-minute window, so not evidence for it.
        ring.record_at(&sample("queue2"), now - 3 * 3_600_000)
            .unwrap();

        let answer = deck
            .gpus_idle_operation(GpusIdleArgs {
                hosts: None,
                window: Some("30m".to_owned()),
                threshold: Some(7),
            })
            .await
            .unwrap();
        assert_eq!(answer.window_s, 30 * 60);
        assert_eq!(answer.idle_threshold_pct, 7);
        assert_eq!(answer.skipped_lines, 0);
        let rows: Vec<(&str, usize)> = answer
            .results
            .iter()
            .map(|row| (row.host.as_str(), row.samples))
            .collect();
        assert_eq!(rows, [("queue1", 2), ("queue2", 0)]);

        let refused = deck
            .gpus_idle_operation(GpusIdleArgs {
                hosts: None,
                window: Some("soon".to_owned()),
                threshold: None,
            })
            .await
            .unwrap_err();
        assert_eq!(refused.kind, FaceErrorKind::Refused);
        assert!(
            refused
                .message
                .contains("could not read \"soon\" as a duration"),
            "{}",
            refused.message
        );
    }

    /// A tool's error read as this face's own keeps its JSON-RPC fault class
    /// and the `data.code` classification, with the details beside it.
    #[cfg(all(feature = "mcp", feature = "http"))]
    #[test]
    fn an_mcp_error_keeps_its_fault_class_and_data_code_as_a_face_error() {
        let data = serde_json::json!({"code": "no_eligible_host", "host": "h1"});
        let refused = FaceError::from(rmcp::ErrorData::invalid_params(
            "no host is eligible",
            Some(data.clone()),
        ));
        assert_eq!(refused.kind, FaceErrorKind::Refused);
        assert_eq!(refused.code, ErrorCode::NoEligibleHost);
        assert_eq!(refused.message, "no host is eligible");
        assert_eq!(refused.data, Some(data));

        let uncoded = FaceError::from(rmcp::ErrorData::invalid_params("bad argument", None));
        assert_eq!(uncoded.kind, FaceErrorKind::Refused);
        assert_eq!(uncoded.code, ErrorCode::InvalidArguments);

        let fault = FaceError::from(rmcp::ErrorData::internal_error("it broke", None));
        assert_eq!(fault.kind, FaceErrorKind::Internal);
        assert_eq!(fault.code, ErrorCode::Internal);
        assert_eq!(fault.data, None);

        let down = FaceError::from(rmcp::ErrorData::internal_error(
            "h1 did not answer",
            Some(serde_json::json!({"code": "unreachable"})),
        ));
        assert_eq!(down.kind, FaceErrorKind::Internal);
        assert_eq!(down.code, ErrorCode::Unreachable);
    }

    /// `run` on a served face skips a host reserved for other days, keeps it
    /// for its own name, and refuses a set that leaves nothing.
    #[test]
    fn run_hosts_set_aside_reserved_hosts_and_refuse_when_none_remain() {
        // Two days that are neither today nor tomorrow in UTC; 1970-01-01
        // was a Thursday.
        let days = SystemTime::now()
            .duration_since(std_time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            / 86_400;
        let names = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
        let today = usize::try_from((days + 3) % 7).unwrap();
        let text = format!(
            "[hosts.queue1]\naddr = \"10.254.0.2\"\nreserve = {{ tz = \"UTC\", days = [{:?}, {:?}] }}\n\n[hosts.queue2]\naddr = \"10.254.0.3\"\n",
            names[(today + 2) % 7],
            names[(today + 3) % 7],
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-state-reserve-{}", process::id()));
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from(SshTransport::from_user_config(
                "nobody".to_owned(),
            ))),
            PlanStore::at(dir.join("plans")),
            None,
            None,
            None,
        );
        let (hosts, reserved) = deck.run_hosts("queue[1-2]").unwrap();
        assert_eq!(
            hosts.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
            ["queue2"]
        );
        assert_eq!(reserved.len(), 1);
        assert_eq!(reserved[0].host, "queue1");
        assert!(
            reserved[0]
                .reason
                .contains("(UTC); name the host to use it")
        );
        let (hosts, reserved) = deck.run_hosts("queue1").unwrap();
        assert_eq!(hosts[0].name, "queue1");
        assert!(reserved.is_empty());
        let refused = deck.run_hosts("queue[1-2]!queue2").unwrap_err();
        assert_eq!(refused.code, ErrorCode::NoEligibleHost);
        assert!(
            refused.message.contains("queue1: reserved for"),
            "{}",
            refused.message
        );
        let _ = fs::remove_dir_all(dir);
    }

    /// `run` on a served face sets aside a host outside its own window and
    /// refuses it even by its exact name.
    #[test]
    fn run_hosts_refuse_a_host_outside_its_window_even_by_name() {
        // A UTC window opening two hours from now and closing an hour later.
        let now = SystemTime::now()
            .duration_since(std_time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let edge = |hours: u64| {
            let minute = ((now / 60) + hours * 60) % (24 * 60);
            format!("{:02}:{:02}", minute / 60, minute % 60)
        };
        let text = format!(
            "[hosts.lab03]\naddr = \"10.254.0.2\"\nwindow = {{ tz = \"UTC\", open = {:?}, close = {:?} }}\n\n[hosts.relay01]\naddr = \"10.254.0.3\"\n",
            edge(2),
            edge(3),
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-state-window-{}", process::id()));
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from(SshTransport::from_user_config(
                "nobody".to_owned(),
            ))),
            PlanStore::at(dir.join("plans")),
            None,
            None,
            None,
        );
        let (hosts, reserved) = deck.run_hosts("lab03,relay01").unwrap();
        assert_eq!(
            hosts.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
            ["relay01"]
        );
        assert_eq!(reserved.len(), 1);
        assert_eq!(reserved[0].host, "lab03");
        assert!(reserved[0].reason.starts_with("host window closed — UTC "));
        let refused = deck.run_hosts("lab03").unwrap_err();
        assert_eq!(refused.code, ErrorCode::NoEligibleHost);
        assert!(
            refused.message.contains("lab03: host window closed"),
            "{}",
            refused.message
        );
        let _ = fs::remove_dir_all(dir);
    }

    /// A served push, a wake of a host and a wake through it all refuse a
    /// host outside its window with `no_eligible_host`, plans included and
    /// before any transport, while a pull still plans.
    #[cfg(any(feature = "http", feature = "mcp"))]
    #[tokio::test]
    async fn pushes_and_wakes_refuse_a_host_outside_its_window_before_any_plan() {
        let now = SystemTime::now()
            .duration_since(std_time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let edge = |hours: u64| {
            let minute = ((now / 60) + hours * 60) % (24 * 60);
            format!("{:02}:{:02}", minute / 60, minute % 60)
        };
        let text = format!(
            "[hosts.lab03]\naddr = \"10.254.0.2\"\nmac = \"02:aa:bb:12:34:55\"\nwindow = {{ tz = \"UTC\", open = {:?}, close = {:?} }}\n\n[hosts.relay01]\naddr = \"10.254.0.3\"\nmac = \"02:aa:bb:12:34:56\"\n",
            edge(2),
            edge(3),
        );
        let (config, inventory) = Inventory::from_toml(&text).unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-state-window-reach-{}", process::id()));
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from(SshTransport::from_user_config(
                "nobody".to_owned(),
            ))),
            PlanStore::at(dir.join("plans")),
            None,
            None,
            None,
        );
        let copy = |hosts: &str| {
            serde_json::from_value::<CopyArgs>(serde_json::json!({
                "hosts": hosts,
                "sources": ["/tmp/spacedeck-window-source"],
                "destination": "/tmp/spacedeck-window-destination/",
                "plan": true,
            }))
            .unwrap()
        };
        let wake = |hosts: &str, via: Option<&str>| {
            serde_json::from_value::<WakeArgs>(serde_json::json!({
                "hosts": hosts,
                "via": via,
                "plan": true,
            }))
            .unwrap()
        };
        let refusals = [
            deck.copy_operation(copy("lab03")).await.err(),
            deck.wake_operation(wake("lab03", None)).await.err(),
            deck.wake_operation(wake("relay01", Some("lab03")))
                .await
                .err(),
        ];
        for refused in refusals {
            let refused = refused.expect("a host outside its window refuses");
            assert_eq!(
                refused.code,
                ErrorCode::NoEligibleHost,
                "{}",
                refused.message
            );
            assert!(
                refused.message.contains("lab03") && refused.message.contains("host window closed"),
                "{}",
                refused.message
            );
        }
        assert!(deck.copy_operation(copy("relay01")).await.is_ok());
        let fetch = serde_json::from_value::<FetchArgs>(serde_json::json!({
            "hosts": "lab03",
            "remote": "/tmp/spacedeck-window-results",
            "into": "/tmp/spacedeck-window-fetched/{host}/",
            "plan": true,
        }))
        .unwrap();
        assert!(
            deck.fetch_operation(fetch).await.is_ok(),
            "a pull still plans"
        );
        let _ = fs::remove_dir_all(dir);
    }

    fn deck(name: &str) -> Spacedeck {
        let text = r#"
[limits]
max_hosts_per_op = 3
autoconfirm_max_hosts = 2

[hosts.queue1]
addr = "10.254.0.2"
tags = ["gpu"]

[hosts.queue2]
addr = "10.254.0.3"
tags = ["gpu"]

[hosts.login]
addr = "10.254.0.6"
tags = ["no-exec"]

[hosts.edge]
addr = "10.254.0.4"

[hosts.queue3]
addr = "10.254.0.5"
tags = ["gpu"]
"#;
        let (config, inventory) = Inventory::from_toml(text).unwrap();
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-state-tests-{}-{name}", process::id()));
        let _ = fs::remove_dir_all(&dir);
        Spacedeck::new(
            config,
            inventory,
            SshTransport::from_user_config("nobody".to_owned()),
            PlanStore::at(dir),
            None,
            None,
        )
    }

    fn gate_for<'a>(
        action: &'a str,
        hosts: &'a [String],
        payload: &'a Value,
        token: Option<&'a str>,
    ) -> Gate<'a> {
        Gate {
            face: Face::Mcp,
            action,
            token,
            summary: "a summary a person reads",
            on: "@all",
            argv: vec!["echo".to_owned(), "hi".to_owned()],
            hosts,
            payload: payload.clone(),
            plan_only: false,
        }
    }

    #[test]
    fn wake_approval_binds_target_mac_without_sending_packets() {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-wake-approval-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(std_time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let configured = |mac: &str, relay_addr: &str| {
            let text = format!(
                "[hosts.target]\naddr = '192.0.2.1'\nmac = {mac:?}\n\n[hosts.relay]\naddr = {relay_addr:?}\n"
            );
            let (config, inventory) = Inventory::from_toml(&text).unwrap();
            Spacedeck::new(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                PlanStore::at(&root),
                None,
                None,
            )
        };
        let original = configured("02:00:00:00:00:01", "192.0.2.2");
        let changed_mac = configured("02:00:00:00:00:02", "192.0.2.2");
        let changed_relay = configured("02:00:00:00:00:01", "192.0.2.3");
        let hosts = vec!["target".to_owned()];
        for face in [Face::Mcp, Face::Server] {
            for payload in [
                serde_json::json!({"hosts": "target", "via": null, "relay_hosts": []}),
                serde_json::json!({"hosts": "target", "via": "relay", "relay_hosts": ["relay"]}),
            ] {
                let mut request = gate_for("wake", &hosts, &payload, None);
                request.face = face;
                let token = original
                    .gate_with_plan(&request, true)
                    .unwrap()
                    .unwrap()
                    .plan_token;
                let confirmed = Gate {
                    token: Some(&token),
                    ..request.clone()
                };
                assert!(original.gate(&confirmed).unwrap().is_none());
                assert!(
                    original.gate(&confirmed).is_err(),
                    "confirmation must spend the token"
                );

                let token = original
                    .gate_with_plan(&request, true)
                    .unwrap()
                    .unwrap()
                    .plan_token;
                let confirmed = Gate {
                    token: Some(&token),
                    ..request.clone()
                };
                let error = changed_mac.gate(&confirmed).unwrap_err();
                assert!(
                    error.to_string().contains("created for a different wake"),
                    "{error}"
                );
                assert!(
                    original.gate(&confirmed).is_err(),
                    "mismatch must spend the token"
                );

                if payload["via"].is_string() {
                    let token = original
                        .gate_with_plan(&request, true)
                        .unwrap()
                        .unwrap()
                        .plan_token;
                    let confirmed = Gate {
                        token: Some(&token),
                        ..request
                    };
                    assert!(
                        changed_relay.gate(&confirmed).is_err(),
                        "relay identity must remain bound"
                    );
                    assert!(
                        original.gate(&confirmed).is_err(),
                        "relay mismatch must spend the token"
                    );
                }
            }
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn strict_runner_approval_contract_requires_a_fresh_plan_after_policy_change() {
        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-runner-approval-{}", process::id()));
        let configured = |strict_runner: bool| {
            let (config, inventory) = Inventory::from_toml(&format!(
                "[hosts.fixture]\naddr = '192.0.2.1'\nstrict_runner = {strict_runner}\n"
            ))
            .unwrap();
            Spacedeck::new(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                PlanStore::at(&root),
                None,
                None,
            )
        };
        let relaxed = configured(false);
        let strict = configured(true);
        let hosts = vec!["fixture".to_owned()];
        let payload = serde_json::json!({"manifest": "fixture"});
        for face in [Face::Server, Face::Mcp] {
            for (before, after) in [(&relaxed, &strict), (&strict, &relaxed)] {
                let mut request = gate_for("submit", &hosts, &payload, None);
                request.face = face;
                let token = before
                    .gate_with_plan(&request, true)
                    .unwrap()
                    .unwrap()
                    .plan_token;
                let confirmed = Gate {
                    token: Some(&token),
                    ..request.clone()
                };
                assert!(
                    before.gate(&confirmed).unwrap().is_none(),
                    "unchanged policy confirms"
                );
                let token = before
                    .gate_with_plan(&request, true)
                    .unwrap()
                    .unwrap()
                    .plan_token;
                let confirmed = Gate {
                    token: Some(&token),
                    ..request
                };
                let error = after
                    .gate(&confirmed)
                    .expect_err("changed strict_runner must refuse confirmation");
                assert!(
                    error.to_string().contains("created for a different submit"),
                    "{error}"
                );
                assert!(before.gate(&confirmed).is_err(), "mismatch spends token");
            }
        }
        for (deck, expected) in [(&relaxed, false), (&strict, true)] {
            let targets =
                deck.approval_targets(&[deck.inventory().get("fixture").unwrap().clone()]);
            assert_eq!(
                targets[0]["strict_runner"],
                serde_json::json!(expected),
                "operation target fixture"
            );
            let request = gate_for("submit", &hosts, &payload, None);
            let binding = deck.approval_payload(&request).unwrap();
            assert_eq!(
                binding["targets"][0]["inventory"]["strict_runner"],
                serde_json::json!(expected),
                "deployment fixture"
            );
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn changing_slot_provenance_invalidates_an_existing_approval() {
        fn configured(explicit: bool, root: &Path) -> Spacedeck {
            let slots = if explicit { "slots = 2" } else { "" };
            let text = format!("[hosts.recovery]\naddr = '127.0.0.1'\ngpus = 2\n{slots}\n");
            let (config, inventory) = Inventory::from_toml(&text).unwrap();
            Spacedeck::new(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                PlanStore::at(root),
                None,
                None,
            )
        }

        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-recovery-approval-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(std_time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let derived = configured(false, &root);
        let explicit = configured(true, &root);
        let hosts = vec!["recovery".to_owned()];
        let payload = serde_json::json!({"command": ["true"]});
        let planned = gate_for("run", &hosts, &payload, None);
        let token = derived
            .gate_with_plan(&planned, true)
            .unwrap()
            .unwrap()
            .plan_token;
        let error = explicit
            .gate(&gate_for("run", &hosts, &payload, Some(&token)))
            .unwrap_err();
        assert!(
            error.to_string().contains("created for a different run"),
            "{error}"
        );
        let _ = fs::remove_dir_all(root);
    }

    #[cfg(unix)]
    #[test]
    fn changing_local_backend_or_execution_path_invalidates_an_existing_approval() {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-local-approval-{}-{}",
            process::id(),
            SystemTime::now()
                .duration_since(std_time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let configured = |local: bool, path: &str| {
            let route = if local { "local = true" } else { "" };
            let (config, inventory) =
                Inventory::from_toml(&format!("[hosts.fixture]\n{route}\npath = {path:?}\n"))
                    .unwrap();
            Spacedeck::new(
                config,
                inventory,
                SshTransport::from_user_config("nobody".to_owned()),
                PlanStore::at(&root),
                None,
                None,
            )
        };
        let local = configured(true, "/usr/bin:/bin");
        let changed_path = configured(true, "/different/bin");
        let ssh = configured(false, "/usr/bin:/bin");
        let hosts = vec!["fixture".to_owned()];
        let payload = serde_json::json!({"command": ["true"]});
        let typed_payload = |deck: &Spacedeck| {
            let script = spacedeck::Script::new(["true"]);
            let options = RunOptions::for_commands(&deck.config().defaults);
            let identity = deck
                .transport()
                .approval_identity(deck.inventory().get("fixture").unwrap())
                .unwrap();
            spacedeck::plan::RunApproval::new(&script, &options, &deck.config().limits, &[identity])
                .payload()
        };
        for (before, after) in [(&local, &ssh), (&ssh, &local), (&local, &changed_path)] {
            // HTTP/MCP run use this canonical typed payload and deliberately
            // bypass the generic server approval envelope.
            for (planned_payload, confirmed_payload) in [
                (payload.clone(), payload.clone()),
                (typed_payload(before), typed_payload(after)),
            ] {
                let planned = gate_for("run", &hosts, &planned_payload, None);
                let token = before
                    .gate_with_plan(&planned, true)
                    .unwrap()
                    .unwrap()
                    .plan_token;
                let error = after
                    .gate(&gate_for("run", &hosts, &confirmed_payload, Some(&token)))
                    .unwrap_err();
                assert!(
                    error.to_string().contains("created for a different run"),
                    "{error}"
                );
            }
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_host_set_over_the_cap_is_refused_by_the_configuration_and_not_by_the_caller() {
        let deck = deck("cap");
        // Four hosts, a cap of three: no argument reaching this function can
        // raise it, which is the whole point of the cap living in the config.
        let error = deck.hosts("@all").unwrap_err();
        assert!(format!("{error:?}").contains("exceeds"), "{error:?}");
        // And a set inside the cap resolves, so the refusal is about the count
        // and not about the expression.
        assert_eq!(deck.hosts("queue1,queue2").unwrap().len(), 2);
    }

    #[test]
    fn an_expression_matching_nothing_is_refused_rather_than_answered_emptily() {
        let deck = deck("empty");
        let error = deck.hosts("%nosuchtag").unwrap_err();
        assert!(
            format!("{error:?}").contains("matched no hosts"),
            "{error:?}"
        );
    }

    #[test]
    fn a_no_exec_host_is_readable_but_not_runnable() {
        let deck = deck("noexec");
        // The tag means "do not run things here", not "hide this machine": the
        // read-only resolver keeps it and the exec one refuses it by name.
        assert_eq!(deck.hosts("login").unwrap().len(), 1);
        let error = deck.exec_hosts("login").unwrap_err();
        assert!(format!("{error:?}").contains("login"), "{error:?}");
    }

    #[test]
    fn a_small_blast_radius_needs_no_plan_and_a_large_one_does() {
        let deck = deck("autoconfirm");
        let payload = serde_json::json!({"command": ["echo", "hi"]});
        let two = vec!["queue1".to_owned(), "queue2".to_owned()];
        assert!(
            deck.gate(&gate_for("run", &two, &payload, None))
                .unwrap()
                .is_none()
        );

        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let plan = deck
            .gate(&gate_for("run", &three, &payload, None))
            .unwrap()
            .expect("three hosts is over autoconfirm_max_hosts");
        assert!(!plan.plan_token.is_empty(), "{plan:?}");
    }

    #[test]
    fn a_token_authorises_the_plan_it_was_minted_for_and_nothing_else() {
        let deck = deck("binding");
        let payload = serde_json::json!({"command": ["echo", "hi"]});
        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let plan = deck
            .gate(&gate_for("run", &three, &payload, None))
            .unwrap()
            .unwrap();
        let token = plan.plan_token;

        // A different payload on the same hosts: refused, and the token is
        // spent either way — otherwise a caller could try variations until one
        // was accepted, which is the opposite of what one-shot is for.
        let other = serde_json::json!({"command": ["rm", "-rf", "/data"]});
        let error = deck
            .gate(&gate_for("run", &three, &other, Some(&token)))
            .unwrap_err();
        assert!(
            format!("{error:?}").contains("created for a different run"),
            "{error:?}"
        );
        let spent = deck
            .gate(&gate_for("run", &three, &payload, Some(&token)))
            .unwrap_err();
        assert!(format!("{spent:?}").contains("token"), "{spent:?}");
    }

    #[test]
    fn a_token_minted_for_one_verb_does_not_open_another() {
        let deck = deck("scope");
        let payload = serde_json::json!({"command": ["echo", "hi"]});
        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let token = deck
            .gate(&gate_for("run", &three, &payload, None))
            .unwrap()
            .unwrap()
            .plan_token;
        let error = deck
            .gate(&gate_for("sync", &three, &payload, Some(&token)))
            .unwrap_err();
        assert!(format!("{error:?}").contains("token"), "{error:?}");
    }

    #[test]
    fn an_unknown_token_is_refused_rather_than_ignored() {
        let deck = deck("unknown");
        let payload = serde_json::json!({});
        let hosts = vec!["queue1".to_owned()];
        let token = "not-a-token".to_owned();
        let error = deck
            .gate(&gate_for("run", &hosts, &payload, Some(&token)))
            .unwrap_err();
        // Not autoconfirmed on the strength of being small: a token that was
        // offered and is not valid is an answer about intent.
        assert!(format!("{error:?}").contains("token"), "{error:?}");
    }

    /// One case per code an agent can provoke through this face.
    ///
    /// The point of the codes is that these five refusals call for five
    /// different actions — fix the name, widen the set, narrow it, drop the
    /// login node, mint a fresh plan — and used to differ only in English.
    #[test]
    fn every_refusal_this_face_can_give_carries_its_code() {
        use spacedeck::contract::ErrorCode;

        let deck = deck("codes");

        let unknown = deck.hosts("qeuue1").unwrap_err();
        assert_eq!(unknown.code, ErrorCode::UnknownHost);
        assert!(unknown.message.contains("queue1"), "{}", unknown.message);

        assert_eq!(
            deck.hosts("%nothing-carries-this").unwrap_err().code,
            ErrorCode::MatchedNothing
        );
        // Five hosts, a cap of three.
        assert_eq!(
            deck.hosts("queue1,queue2,queue3,edge,login")
                .unwrap_err()
                .code,
            ErrorCode::TooManyHosts
        );
        assert_eq!(
            deck.exec_hosts("edge,login").unwrap_err().code,
            ErrorCode::NoExec
        );
        assert_eq!(
            deck.hosts("@nope").unwrap_err().code,
            ErrorCode::UnknownGroup
        );
        assert_eq!(
            deck.hosts("queue[1-").unwrap_err().code,
            ErrorCode::InvalidHostSet
        );

        // A token that never existed: the permission check refuses it.
        let hosts = vec![
            "queue1".to_owned(),
            "queue2".to_owned(),
            "queue3".to_owned(),
        ];
        let payload = serde_json::json!({"command": ["true"]});
        let token = "not-a-token".to_owned();
        let refused = deck
            .gate(&gate_for("run", &hosts, &payload, Some(&token)))
            .unwrap_err();
        assert_eq!(refused.code, ErrorCode::PlanRefused);
        assert_eq!(refused.kind, FaceErrorKind::Refused);
    }
}
