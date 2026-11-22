//! The MCP resources: the fleet, the jobs and a job's log as things a client
//! reads and subscribes to, rather than tools it polls.
//!
//! Four URIs. `spacedeck://schema` is the command line's description
//! (see the MCP reference). `spacedeck://fleet/status` is the telemetry sweep,
//! `spacedeck://jobs` the active jobs across the fleet, and
//! `spacedeck://jobs/<id>/log` one job's standard output — the same bytes
//! `logs` prints. Each read is the tool of the same name with its defaults,
//! so the two faces of one fact cannot disagree.
//!
//! A subscription turns two polls into notifications: a job reaching a
//! terminal state or changing its liveness diagnostic updates
//! `spacedeck://jobs`, a terminal state also updates that job's log, a host
//! changing reachability updates `spacedeck://fleet/status`, and a subscribed
//! log that grew updates itself. There is no daemon, so the
//! watching is done by the connection that asked — over stdio it ends with
//! the conversation, over `serve` with the session — on a fixed cadence that
//! is one cheap active-index read per host and one telemetry sweep.
//! A client speaking 2026-07-28 asks through `subscriptions/listen`; an older
//! one through `resources/subscribe`; both drive the same watcher.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(feature = "mcp")]
use rmcp::ErrorData;
#[cfg(feature = "mcp")]
use rmcp::handler::server::wrapper::Parameters;
#[cfg(feature = "mcp")]
use rmcp::model::Resource;
#[cfg(feature = "mcp")]
use rmcp::model::ResourceTemplate;
use spacedeck::Host;
use spacedeck::job::{JobId, JobObservation, JobStatus, LogSlice, PollReport};
use spacedeck::jobs::JobClientError;

#[cfg(feature = "mcp")]
use crate::mcp::HostsArgs;
#[cfg(feature = "mcp")]
use crate::mcp::JobLogsArgs;
#[cfg(feature = "mcp")]
use crate::mcp::JobStatusArgs;
use crate::state::Spacedeck;
#[cfg(feature = "mcp")]
use rmcp::model::CacheScope;
use spacedeck::transport::TransportError;
use std::collections::hash_map;
use std::future;
use std::time::Instant;
use tokio::sync;
use tokio::sync::{OwnedMutexGuard, Semaphore};

/// The command line's description.
pub const SCHEMA_URI: &str = "spacedeck://schema";
/// The telemetry sweep.
pub const FLEET_URI: &str = "spacedeck://fleet/status";
/// The active jobs.
pub const JOBS_URI: &str = "spacedeck://jobs";
/// One job's log, by id.
pub const LOG_TEMPLATE: &str = "spacedeck://jobs/{id}/log";

/// How often a watcher looks: one active-index read per host, one sweep.
pub const WATCH_INTERVAL: Duration = Duration::from_secs(5);

/// The largest number of cached host/job answers retained by one resource
/// poller. Resource URIs are client input, so the cache cannot grow with the
/// number of sessions or with arbitrary job ids forever.
pub const DEFAULT_CACHE_ENTRIES: usize = 256;

/// The process-wide ceiling on in-flight resource adapter calls for a poller.
///
/// A per-call fan-out bound is insufficient when several subscriptions have
/// different scopes: each call could otherwise fill its own bound at once.
/// The server constructs its poller with the configured concurrency; this
/// default keeps the public test seam bounded too.
pub const DEFAULT_POLL_CONCURRENCY: usize = 16;

/// Maximum resource URIs retained by one subscription request.
///
/// The protocol acknowledgement exposes the accepted subset, so a caller can
/// observe when its request exceeds this bound instead of retaining an
/// unbounded URI vector in a long-lived subscription.
pub const MAX_SUBSCRIPTION_URIS: usize = 64;

/// A boxed operation used by [`ResourceSource`]. The source owns the real
/// adapter call; tests can provide the same seam without an SSH daemon.
pub type ResourceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The target operations a resource watcher needs.
///
/// This is deliberately the same adapter boundary used by production
/// [`Spacedeck`] calls: a watcher does not count an invented callback or read a
/// second representation of job state. The source is borrowed for the whole
/// operation, while the poller owns only bounded cached results and
/// per-host turnstiles.
pub trait ResourceSource: Send + Sync {
    /// Read one host's active job index.
    fn poll_jobs(&self, host: Host) -> ResourceFuture<'_, Result<PollReport, JobClientError>>;

    /// Read one log's metadata. The production source asks for a zero-byte
    /// slice, so no log body is retained by the watcher.
    fn log_metadata(
        &self,
        host: Host,
        id: JobId,
        stderr: bool,
    ) -> ResourceFuture<'_, Result<LogSlice, JobClientError>>;
}

impl ResourceSource for Spacedeck {
    fn poll_jobs(&self, host: Host) -> ResourceFuture<'_, Result<PollReport, JobClientError>> {
        Box::pin(async move { self.job_client().poll(&host, &[]).await })
    }

    fn log_metadata(
        &self,
        host: Host,
        id: JobId,
        stderr: bool,
    ) -> ResourceFuture<'_, Result<LogSlice, JobClientError>> {
        Box::pin(async move { self.job_client().log(&host, &id, stderr, 0, 0).await })
    }
}

/// The authorization and host-selection boundary for a shared resource
/// answer.
///
/// The value is supplied by the connection owner. Two sessions may share a
/// poller only when they pass the same stable scope; a grant or host selection
/// change must produce a different one. The poller never guesses this from a
/// URI, because doing so would turn a missing authorization context into a
/// cache hit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResourceScope {
    selection: Arc<str>,
    grant: Arc<str>,
}

impl ResourceScope {
    /// Creates a scope from stable selection and authorization identities.
    #[must_use]
    pub fn new(selection: impl Into<String>, grant: impl Into<String>) -> Self {
        Self {
            selection: Arc::from(selection.into()),
            grant: Arc::from(grant.into()),
        }
    }

    /// Builds a canonical scope for an inventory selection and grant.
    ///
    /// Host order is normalized because the resource result is keyed by host,
    /// while the caller's order remains the order used for rendering.
    #[must_use]
    pub fn for_hosts(hosts: &[Host], grant: impl Into<String>) -> Self {
        let mut names: Vec<&str> = hosts.iter().map(|host| host.name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        let selection = names
            .into_iter()
            .map(|name| format!("{}:{name}", name.len()))
            .collect::<Vec<_>>()
            .join("\u{1f}");
        Self::new(selection, grant)
    }

    /// The stable host-selection identity.
    #[must_use]
    pub fn selection(&self) -> &str {
        &self.selection
    }

    /// The stable authorization identity.
    #[must_use]
    pub fn grant(&self) -> &str {
        &self.grant
    }
}

impl Default for ResourceScope {
    fn default() -> Self {
        Self::new("legacy", "legacy")
    }
}

/// A host's result in a shared active-job sweep.
#[derive(Debug, Clone)]
pub struct HostJobSample {
    /// The inventory host that was asked.
    pub host: Host,
    /// The real adapter result. Failed results are not cached.
    pub result: Result<PollReport, JobClientError>,
}

/// One log request in a shared metadata sweep.
#[derive(Debug, Clone)]
pub struct LogRequest {
    /// The inventory host that holds the job.
    pub host: Host,
    /// The job whose log is being watched.
    pub id: JobId,
    /// Whether standard error is requested.
    pub stderr: bool,
}

/// The bounded metadata retained for one log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogMetadata {
    /// Current byte length of the log.
    pub size: u64,
    /// Current log generation.
    pub generation: u64,
}

/// A log request's result in a shared metadata sweep.
#[derive(Debug, Clone)]
pub struct LogSample {
    /// The request that produced this result.
    pub request: LogRequest,
    /// The real adapter result. Failed results are not cached.
    pub result: Result<LogMetadata, JobClientError>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct JobCacheKey {
    scope: ResourceScope,
    host: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LogCacheKey {
    scope: ResourceScope,
    host: String,
    id: JobId,
    stderr: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HostTurnstileKey {
    scope: ResourceScope,
    host: String,
}

#[derive(Debug, Clone)]
struct Cached<T> {
    at: Instant,
    value: T,
}

#[derive(Debug)]
struct Turnstile {
    lock: Arc<sync::Mutex<()>>,
    users: AtomicUsize,
}

#[derive(Debug, Clone, Copy)]
enum TurnstileKind {
    Jobs,
    Logs,
}

/// Owns one host turnstile through an adapter call, including cancellation.
///
/// The owned mutex guard makes the cleanup path run when a subscriber is
/// disconnected while its read is waiting or in flight. The map entry is
/// removed only when this is still the current turnstile and no waiter holds a
/// reference to it.
struct TurnstileLease {
    inner: Arc<PollerInner>,
    kind: TurnstileKind,
    key: HostTurnstileKey,
    turnstile: Arc<Turnstile>,
    guard: Option<OwnedMutexGuard<()>>,
}

impl Drop for TurnstileLease {
    fn drop(&mut self) {
        // Release the async mutex before taking the synchronous registry lock.
        // The user count includes callers queued for the async lock, so this
        // remains correct when cancellation drops the lock future first or
        // last.
        let _ = self.guard.take();
        if self.turnstile.users.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let entries = match self.kind {
            TurnstileKind::Jobs => &self.inner.job_turnstiles,
            TurnstileKind::Logs => &self.inner.log_turnstiles,
        };
        let Ok(mut entries) = entries.lock() else {
            return;
        };
        if entries.get(&self.key).is_some_and(|current| {
            Arc::ptr_eq(current, &self.turnstile) && current.users.load(Ordering::Acquire) == 0
        }) {
            entries.remove(&self.key);
        }
    }
}

#[derive(Debug)]
struct PollerInner {
    ttl: Duration,
    max_entries: usize,
    /// Shared across all calls and scopes in this process.
    work: Arc<Semaphore>,
    jobs: Mutex<HashMap<JobCacheKey, Cached<PollReport>>>,
    logs: Mutex<HashMap<LogCacheKey, Cached<LogMetadata>>>,
    job_turnstiles: Mutex<HashMap<HostTurnstileKey, Arc<Turnstile>>>,
    log_turnstiles: Mutex<HashMap<HostTurnstileKey, Arc<Turnstile>>>,
}

/// Process-wide state for resource polling, shared by all connections of one
/// server.
///
/// The poller has no background task. A connection calls it when its cadence
/// fires; successful answers are shared for the short TTL, and a per-host
/// turnstile coalesces overlapping cold reads. This makes disconnect cleanup
/// simple: dropping a caller drops its future and guard, with no task handle
/// left in this object.
#[derive(Debug, Clone)]
pub struct ResourcePoller {
    inner: Arc<PollerInner>,
}

/// Observable bounded-state counters for tests and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollerStats {
    /// Number of retained job answers, including entries whose TTL expired.
    pub job_cache_entries: usize,
    /// Number of retained log metadata answers, including expired entries.
    pub log_cache_entries: usize,
    /// Number of per-scope host job turnstiles.
    pub job_turnstiles: usize,
    /// Number of per-scope host log turnstiles.
    pub log_turnstiles: usize,
}

impl ResourcePoller {
    /// Creates a poller with a bounded cache.
    #[must_use]
    pub fn new(ttl: Duration) -> Self {
        Self::with_limits(ttl, DEFAULT_CACHE_ENTRIES)
    }

    /// Creates a poller with an explicit retained-entry bound.
    #[must_use]
    pub fn with_limits(ttl: Duration, max_entries: usize) -> Self {
        Self::with_limits_and_concurrency(ttl, max_entries, DEFAULT_POLL_CONCURRENCY)
    }

    /// Creates a poller with explicit cache and process-wide work bounds.
    #[must_use]
    pub fn with_limits_and_concurrency(
        ttl: Duration,
        max_entries: usize,
        max_concurrent: usize,
    ) -> Self {
        Self {
            inner: Arc::new(PollerInner {
                ttl,
                max_entries,
                work: Arc::new(Semaphore::new(max_concurrent.max(1))),
                jobs: Mutex::new(HashMap::new()),
                logs: Mutex::new(HashMap::new()),
                job_turnstiles: Mutex::new(HashMap::new()),
                log_turnstiles: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Creates a poller with the default cache bound and a process-wide work
    /// bound supplied by the server configuration.
    #[must_use]
    pub fn with_concurrency(ttl: Duration, max_concurrent: usize) -> Self {
        Self::with_limits_and_concurrency(ttl, DEFAULT_CACHE_ENTRIES, max_concurrent)
    }

    /// Returns bounded-state counters without waiting on an operation.
    #[must_use]
    pub fn stats(&self) -> PollerStats {
        PollerStats {
            job_cache_entries: self.inner.jobs.lock().map_or(0, |entries| entries.len()),
            log_cache_entries: self.inner.logs.lock().map_or(0, |entries| entries.len()),
            job_turnstiles: self
                .inner
                .job_turnstiles
                .lock()
                .map_or(0, |entries| entries.len()),
            log_turnstiles: self
                .inner
                .log_turnstiles
                .lock()
                .map_or(0, |entries| entries.len()),
        }
    }

    /// Polls every host with one in-flight adapter call per host at most.
    ///
    /// Results stay in the caller's host order. A failed host is returned as a
    /// failed sample and is never cached, so the next independent tick can
    /// retry it. The registry mutexes are held only for synchronous map access;
    /// no registry lock crosses an await.
    pub async fn poll_jobs(
        &self,
        source: &dyn ResourceSource,
        scope: &ResourceScope,
        hosts: &[Host],
        max_concurrent: usize,
    ) -> Vec<HostJobSample> {
        // The local bounded driver keeps ready hosts moving when an earlier
        // host is slow. The indexes restore the caller's order after all work
        // ends, and avoiding `tokio::spawn` keeps the borrowed adapter seam.
        let mut indexed = drive_bounded(
            hosts.iter().cloned().enumerate().map(|(index, host)| {
                (
                    index,
                    Box::pin(async move { self.poll_one_job(source, scope, host).await })
                        as ResourceFuture<'_, Result<PollReport, JobClientError>>,
                )
            }),
            max_concurrent,
        )
        .await;
        indexed.sort_unstable_by_key(|(index, _)| *index);
        hosts
            .iter()
            .cloned()
            .zip(indexed.into_iter().map(|(_, result)| result))
            .map(|(host, result)| HostJobSample { host, result })
            .collect()
    }

    /// Polls log metadata with a bound on concurrent host work.
    ///
    /// The per-host turnstile means several log URIs on one host are serialized
    /// while different hosts can proceed under `max_concurrent`. Metadata is
    /// cached per scope, host, job and stream, so two sessions do not pay for
    /// the same read when their scope is shared.
    pub async fn poll_logs(
        &self,
        source: &dyn ResourceSource,
        scope: &ResourceScope,
        requests: &[LogRequest],
        max_concurrent: usize,
    ) -> Vec<LogSample> {
        // Schedule one future per host. A future waiting for that host's
        // turnstile must not consume a fan-out slot while a different host is
        // ready, so a dead host cannot hold every other log behind it. Requests
        // for one host stay serial, and the cache turns duplicate URIs into a
        // single adapter read.
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut group_for_host: HashMap<&str, usize> = HashMap::new();
        for (index, request) in requests.iter().enumerate() {
            let group = match group_for_host.entry(request.host.name.as_str()) {
                hash_map::Entry::Occupied(entry) => *entry.get(),
                hash_map::Entry::Vacant(entry) => {
                    let group = groups.len();
                    groups.push(Vec::new());
                    entry.insert(group);
                    group
                }
            };
            groups[group].push(index);
        }
        let mut results = drive_bounded(
            groups.into_iter().enumerate().map(|(group_index, group)| {
                (
                    group_index,
                    Box::pin(async move {
                        let mut results = Vec::with_capacity(group.len());
                        for index in group {
                            results.push((
                                index,
                                self.poll_one_log(source, scope, &requests[index]).await,
                            ));
                        }
                        results
                    })
                        as ResourceFuture<'_, Vec<(usize, Result<LogMetadata, JobClientError>)>>,
                )
            }),
            max_concurrent,
        )
        .await;
        results.sort_unstable_by_key(|(group_index, _)| *group_index);
        let mut indexed: Vec<_> = results.into_iter().flat_map(|(_, group)| group).collect();
        indexed.sort_unstable_by_key(|(index, _)| *index);
        requests
            .iter()
            .cloned()
            .zip(indexed.into_iter().map(|(_, result)| result))
            .map(|(request, result)| LogSample { request, result })
            .collect()
    }

    async fn poll_one_job(
        &self,
        source: &dyn ResourceSource,
        scope: &ResourceScope,
        host: Host,
    ) -> Result<PollReport, JobClientError> {
        let key = JobCacheKey {
            scope: scope.clone(),
            host: host.name.clone(),
        };
        if let Some(cached) = self.cached_job(&key) {
            return Ok(cached);
        }
        let turnstile_key = HostTurnstileKey {
            scope: scope.clone(),
            host: host.name.clone(),
        };
        let turnstile = self.job_turnstile(&turnstile_key)?;
        // Create the lease before awaiting the lock. If this caller is
        // cancelled while queued behind another host read, its registry entry
        // still gets the same cleanup path as an in-flight caller.
        let mut lease = TurnstileLease {
            inner: Arc::clone(&self.inner),
            kind: TurnstileKind::Jobs,
            key: turnstile_key,
            turnstile,
            guard: None,
        };
        lease.guard = Some(Arc::clone(&lease.turnstile.lock).lock_owned().await);
        if let Some(cached) = self.cached_job(&key) {
            return Ok(cached);
        }
        // This permit is process-wide, including across different scopes and
        // calls. It is acquired only after the per-host turnstile, so queued
        // work does not hold a host lease, and it stays alive for the complete
        // adapter call when the caller is cancelled.
        let Ok(permit) = Arc::clone(&self.inner.work).acquire_owned().await else {
            return Err(JobClientError::Transport(TransportError::ExecFailed {
                host: host.name,
                message: "resource poller work admission closed".to_owned(),
            }));
        };
        let result = source.poll_jobs(host).await;
        drop(permit);
        if let Ok(report) = &result {
            self.store_job(key, report.clone());
        }
        result
    }

    async fn poll_one_log(
        &self,
        source: &dyn ResourceSource,
        scope: &ResourceScope,
        request: &LogRequest,
    ) -> Result<LogMetadata, JobClientError> {
        let key = LogCacheKey {
            scope: scope.clone(),
            host: request.host.name.clone(),
            id: request.id.clone(),
            stderr: request.stderr,
        };
        if let Some(cached) = self.cached_log(&key) {
            return Ok(cached);
        }
        let turnstile_key = HostTurnstileKey {
            scope: scope.clone(),
            host: request.host.name.clone(),
        };
        let turnstile = self.log_turnstile(&turnstile_key)?;
        // Keep the lease alive while lock acquisition is pending so dropping
        // a disconnected watcher cannot strand the per-host registry entry.
        let mut lease = TurnstileLease {
            inner: Arc::clone(&self.inner),
            kind: TurnstileKind::Logs,
            key: turnstile_key,
            turnstile,
            guard: None,
        };
        lease.guard = Some(Arc::clone(&lease.turnstile.lock).lock_owned().await);
        if let Some(cached) = self.cached_log(&key) {
            return Ok(cached);
        }
        // Keep the process-wide permit through the whole metadata operation;
        // a dropped watcher must not make another read look admitted while a
        // detached adapter future is still using the slot.
        let Ok(permit) = Arc::clone(&self.inner.work).acquire_owned().await else {
            return Err(JobClientError::Transport(TransportError::ExecFailed {
                host: request.host.name.clone(),
                message: "resource poller work admission closed".to_owned(),
            }));
        };
        let result = source
            .log_metadata(request.host.clone(), request.id.clone(), request.stderr)
            .await
            .map(|slice| LogMetadata {
                size: slice.size,
                generation: slice.generation,
            });
        drop(permit);
        match result {
            Ok(metadata) => {
                self.store_log(key, metadata);
                Ok(metadata)
            }
            Err(error) => Err(error),
        }
    }

    fn cached_job(&self, key: &JobCacheKey) -> Option<PollReport> {
        let Ok(entries) = self.inner.jobs.lock() else {
            return None;
        };
        entries.get(key).and_then(|cached| {
            (cached.at.elapsed() <= self.inner.ttl).then(|| cached.value.clone())
        })
    }

    fn cached_log(&self, key: &LogCacheKey) -> Option<LogMetadata> {
        let Ok(entries) = self.inner.logs.lock() else {
            return None;
        };
        entries
            .get(key)
            .and_then(|cached| (cached.at.elapsed() <= self.inner.ttl).then_some(cached.value))
    }

    fn store_job(&self, key: JobCacheKey, value: PollReport) {
        let Ok(mut entries) = self.inner.jobs.lock() else {
            return;
        };
        bounded_insert(
            &mut entries,
            self.inner.max_entries,
            key,
            Cached {
                at: Instant::now(),
                value,
            },
        );
    }

    fn store_log(&self, key: LogCacheKey, value: LogMetadata) {
        let Ok(mut entries) = self.inner.logs.lock() else {
            return;
        };
        bounded_insert(
            &mut entries,
            self.inner.max_entries,
            key,
            Cached {
                at: Instant::now(),
                value,
            },
        );
    }

    fn job_turnstile(&self, key: &HostTurnstileKey) -> Result<Arc<Turnstile>, JobClientError> {
        let mut entries = self.inner.job_turnstiles.lock().map_err(|_| {
            unavailable_error(
                &key.host,
                "resource poller job turnstile registry unavailable",
            )
        })?;
        let turnstile = entries.entry(key.clone()).or_insert_with(|| {
            Arc::new(Turnstile {
                lock: Arc::new(sync::Mutex::new(())),
                users: AtomicUsize::new(0),
            })
        });
        turnstile.users.fetch_add(1, Ordering::AcqRel);
        Ok(Arc::clone(turnstile))
    }

    fn log_turnstile(&self, key: &HostTurnstileKey) -> Result<Arc<Turnstile>, JobClientError> {
        let mut entries = self.inner.log_turnstiles.lock().map_err(|_| {
            unavailable_error(
                &key.host,
                "resource poller log turnstile registry unavailable",
            )
        })?;
        let turnstile = entries.entry(key.clone()).or_insert_with(|| {
            Arc::new(Turnstile {
                lock: Arc::new(sync::Mutex::new(())),
                users: AtomicUsize::new(0),
            })
        });
        turnstile.users.fetch_add(1, Ordering::AcqRel);
        Ok(Arc::clone(turnstile))
    }
}

fn unavailable_error(host: &str, message: &str) -> JobClientError {
    JobClientError::Transport(TransportError::ExecFailed {
        host: host.to_owned(),
        message: message.to_owned(),
    })
}

/// Drives borrowed futures with a bounded number of active operations.
///
/// This is the small part of `buffer_unordered` needed here. Keeping it local
/// avoids making the resource module depend on the optional HTTP `futures`
/// feature; the stdio MCP build has the same bounded behavior. A single
/// `poll_fn` waker drives every pending operation, so a ready fast host is
/// collected without waiting for an earlier slow host.
async fn drive_bounded<'a, T, I>(tasks: I, concurrency: usize) -> Vec<(usize, T)>
where
    I: IntoIterator<Item = (usize, ResourceFuture<'a, T>)>,
    T: 'a,
{
    use std::task::Poll;

    let mut tasks = tasks.into_iter();
    let limit = concurrency.max(1);
    // Do not reserve `concurrency` up front: it is configuration input and a
    // hostile `usize::MAX` would otherwise turn a bounded fan-out into an
    // immediate allocation attempt before the iterator reveals its size.
    let mut pending = Vec::new();
    while pending.len() < limit {
        let Some(task) = tasks.next() else {
            break;
        };
        pending.push(task);
    }

    let mut complete = Vec::new();
    while !pending.is_empty() {
        let mut ready = Vec::new();
        future::poll_fn(|cx| {
            let mut index = 0;
            while index < pending.len() {
                match pending[index].1.as_mut().poll(cx) {
                    Poll::Ready(value) => {
                        let (task_index, _) = pending.swap_remove(index);
                        ready.push((task_index, value));
                    }
                    Poll::Pending => index += 1,
                }
            }
            if ready.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        complete.extend(ready);
        while pending.len() < limit {
            let Some(task) = tasks.next() else {
                break;
            };
            pending.push(task);
        }
    }
    complete
}

impl Default for ResourcePoller {
    fn default() -> Self {
        Self::new(WATCH_INTERVAL)
    }
}

fn bounded_insert<K, T>(
    entries: &mut HashMap<K, Cached<T>>,
    max_entries: usize,
    key: K,
    value: Cached<T>,
) where
    K: Eq + Hash + Clone,
{
    if max_entries == 0 {
        return;
    }
    if entries.len() >= max_entries
        && !entries.contains_key(&key)
        && let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, cached)| cached.at)
            .map(|(key, _)| key.clone())
    {
        entries.remove(&oldest);
    }
    entries.insert(key, value);
}

/// Every fixed resource this face advertises.
#[must_use]
#[cfg(feature = "mcp")]
pub fn resource_manifest() -> Vec<Resource> {
    vec![
        Resource::new(SCHEMA_URI, "schema")
            .with_title("The command line, described")
            .with_description(
                "Every verb of the `spacedeck` binary with its arguments, flags and \
                 defaults; which of the two machine-readable shapes each prints and the \
                 JSON Schema of those shapes; the exit codes; one example per verb. The \
                 same document `spacedeck schema` prints and `GET /api/v1/schema` serves.",
            )
            .with_mime_type("application/json"),
        Resource::new(FLEET_URI, "fleet")
            .with_title("The fleet, sampled")
            .with_description(
                "Per-host reachability, measured job support, load, memory, disk and GPU snapshot \
                 of every host not tagged `no-exec` — what `fleet_status` answers. Subscribed, it updates \
                 when a host's reachability changes.",
            )
            .with_mime_type("application/json"),
        Resource::new(JOBS_URI, "jobs")
            .with_title("The active jobs")
            .with_description(
                "Every job in the active index of every host, with its status — what \
                 `job_status` answers with no arguments. Subscribed, it updates when a job \
                 reaches a terminal state or its liveness diagnostic changes.",
            )
            .with_mime_type("application/json"),
    ]
}

/// Every resource template this face advertises.
#[must_use]
#[cfg(feature = "mcp")]
pub fn template_manifest() -> Vec<ResourceTemplate> {
    vec![
        ResourceTemplate::new(LOG_TEMPLATE, "log")
            .with_title("One job's log")
            .with_description(
                "The first 64 KiB of the job's standard output, using `job_logs` defaults. \
             Use `job_logs` with `next_offset` for later slices. Subscribed, it updates \
             when the log grows and when the job ends.",
            )
            .with_mime_type("text/plain"),
    ]
}

/// The log URI for a job.
#[must_use]
pub fn log_uri(id: &str) -> String {
    format!("spacedeck://jobs/{id}/log")
}

/// The job id a log URI names, if it is one.
#[must_use]
pub fn parse_log_uri(uri: &str) -> Option<&str> {
    let rest = uri.strip_prefix("spacedeck://jobs/")?;
    let id = rest.strip_suffix("/log")?;
    (!id.is_empty() && !id.contains('/')).then_some(id)
}

/// Whether a URI names something this face serves.
#[must_use]
pub fn is_known(uri: &str) -> bool {
    matches!(uri, SCHEMA_URI | FLEET_URI | JOBS_URI) || parse_log_uri(uri).is_some()
}

/// How long a read of `uri` may be treated as fresh (SEP-2549).
///
/// The answer is the cadence at which the fact behind the URI can change,
/// not a guess: the fleet is served from the sampler, so its answer is
/// exactly as old as `defaults.sampler_ttl` allows; the jobs and a job's log
/// change no faster than a watcher looks; and the schema describes the binary
/// that is running, which cannot change while it runs — an hour is a
/// courtesy to a client that reconnects, not a promise about the next
/// release.
#[must_use]
pub fn freshness(uri: &str, sampler_ttl: Duration) -> u64 {
    let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    match uri {
        SCHEMA_URI => millis(Duration::from_secs(3600)),
        FLEET_URI => millis(sampler_ttl),
        _ => millis(WATCH_INTERVAL),
    }
}

/// Who may cache a read of this face.
///
/// Always the client alone. Every answer here names hosts, their load and
/// their jobs — an inventory is an allowlist, and it is not shared with
/// whoever else a proxy is serving.
#[cfg(feature = "mcp")]
pub const CACHE_SCOPE: CacheScope = CacheScope::Private;

/// The jobs that reached a terminal state between two readings of the
/// active index.
///
/// A job that left the index is terminal too: the supervisor removes it when
/// it ends, so absence after presence is the transition, and a reader that
/// only compared statuses would miss the common case.
#[must_use]
pub fn transitions(
    prev: &BTreeMap<String, JobStatus>,
    next: &BTreeMap<String, JobStatus>,
) -> Vec<String> {
    let mut out = Vec::new();
    for (id, status) in next {
        let was_terminal = prev.get(id).is_some_and(JobStatus::is_terminal);
        if status.is_terminal() && !was_terminal {
            out.push(id.clone());
        }
    }
    for (id, status) in prev {
        if !status.is_terminal() && !next.contains_key(id) {
            out.push(id.clone());
        }
    }
    out.sort();
    out.dedup();
    out
}

/// The part of a poll row that can change what a subscribed jobs resource
/// says. Terminal transitions deliberately use the status projection below;
/// a liveness diagnostic must not make a job's log look finished.
#[derive(Debug, Clone, PartialEq, Eq)]
struct JobWatchState {
    host: String,
    status: JobStatus,
    liveness_error: Option<String>,
}

impl JobWatchState {
    fn from_observation(observation: &JobObservation, boot_id: &str, host: &Host) -> Self {
        Self {
            host: host.name.clone(),
            status: observation.reconcile(boot_id),
            liveness_error: observation.liveness_error.clone(),
        }
    }
}

fn status_projection(jobs: &BTreeMap<String, JobWatchState>) -> BTreeMap<String, JobStatus> {
    jobs.iter()
        .map(|(id, state)| (id.clone(), state.status.clone()))
        .collect()
}

/// Whether the watched job map changed and which job ids left active state.
struct JobChanges {
    /// `true` when any job's status, host, or liveness diagnostic changed.
    changed: bool,
    /// Job ids that transitioned into a terminal state or disappeared.
    transitions: Vec<String>,
}

fn job_changes(
    prev: &BTreeMap<String, JobWatchState>,
    next: &BTreeMap<String, JobWatchState>,
) -> JobChanges {
    let prev_status = status_projection(prev);
    let next_status = status_projection(next);
    JobChanges {
        changed: prev != next,
        transitions: transitions(&prev_status, &next_status),
    }
}

/// Job observations, their owning hosts, and the hosts whose poll failed.
struct CollectedJobObservations {
    /// Observed jobs keyed by job id.
    jobs: BTreeMap<String, JobWatchState>,
    /// Owning host for each observed job id.
    hosts: BTreeMap<String, Host>,
    /// Inventory names of hosts whose job poll failed.
    unreachable_hosts: BTreeSet<String>,
}

fn collect_job_observations(samples: Vec<HostJobSample>) -> CollectedJobObservations {
    let mut jobs = BTreeMap::new();
    let mut hosts = BTreeMap::new();
    let mut unreachable_hosts = BTreeSet::new();
    for sample in samples {
        let host_name = sample.host.name.clone();
        let Ok(report) = sample.result else {
            unreachable_hosts.insert(host_name);
            continue;
        };
        for observation in &report.jobs {
            let id = observation.id.to_string();
            jobs.insert(
                id.clone(),
                JobWatchState::from_observation(observation, &report.boot_id, &sample.host),
            );
            hosts.insert(id, sample.host.clone());
        }
    }
    CollectedJobObservations {
        jobs,
        hosts,
        unreachable_hosts,
    }
}

fn retain_failed_host_jobs(
    previous: &BTreeMap<String, JobWatchState>,
    current: &mut BTreeMap<String, JobWatchState>,
    failed_hosts: &BTreeSet<String>,
) {
    for (id, state) in previous {
        if failed_hosts.contains(&state.host) {
            current.entry(id.clone()).or_insert_with(|| state.clone());
        }
    }
}

/// What one subscribed connection remembers between looks.
#[derive(Debug, Default)]
pub struct Watch {
    /// The URIs the client asked for.
    uris: Vec<String>,
    /// The process-shared poller. A legacy watch gets a private one; the
    /// connection owner supplies a shared one through [`Self::over_with`].
    poller: Arc<ResourcePoller>,
    /// Authorization and host-selection boundary for cached answers.
    scope: ResourceScope,
    /// The last active index, job id to status and liveness diagnostic.
    jobs: Option<BTreeMap<String, JobWatchState>>,
    /// The last sweep, host to reachable.
    reach: Option<BTreeMap<String, bool>>,
    /// The last known size of each subscribed log.
    log_size: BTreeMap<String, (u64, u64)>,
}

impl Watch {
    /// A watch over `uris`, remembering nothing yet: the first look sets the
    /// baseline and reports nothing, so a subscription does not open with a
    /// notification about the state the client just read.
    #[must_use]
    pub fn over(uris: Vec<String>) -> Self {
        Self::over_with(
            uris,
            Arc::new(ResourcePoller::new(WATCH_INTERVAL)),
            ResourceScope::new("legacy", "legacy"),
        )
    }

    /// Creates a watch using a poller shared by the server's connections.
    ///
    /// The caller must use a stable [`ResourceScope`] for equivalent
    /// authorization and selection contexts, and a different scope whenever
    /// either changes. The poller enforces the boundary in its cache key.
    #[must_use]
    pub fn over_with(uris: Vec<String>, poller: Arc<ResourcePoller>, scope: ResourceScope) -> Self {
        Self {
            uris,
            poller,
            scope,
            ..Self::default()
        }
    }

    /// The URIs watched.
    #[must_use]
    pub fn uris(&self) -> &[String] {
        &self.uris
    }

    fn watches_jobs(&self) -> bool {
        self.uris
            .iter()
            .any(|u| u == JOBS_URI || parse_log_uri(u).is_some())
    }

    fn watches_fleet(&self) -> bool {
        self.uris.iter().any(|u| u == FLEET_URI)
    }

    async fn tick_jobs(&mut self, deck: &Spacedeck, hosts: &[Host]) -> Vec<String> {
        let samples = self
            .poller
            .poll_jobs(
                deck,
                &self.scope,
                hosts,
                deck.config().defaults.max_concurrent.max(1),
            )
            .await;
        let CollectedJobObservations {
            jobs: mut now,
            hosts: homes,
            unreachable_hosts: failed_hosts,
        } = collect_job_observations(samples);
        let mut changed = self.job_changes(&mut now, &failed_hosts);
        let requests = self.log_requests(&homes);
        let samples = self
            .poller
            .poll_logs(
                deck,
                &self.scope,
                &requests,
                deck.config().defaults.max_concurrent.max(1),
            )
            .await;
        self.append_log_changes(samples, &mut changed);
        self.jobs = Some(now);
        changed
    }

    fn job_changes(
        &self,
        current: &mut BTreeMap<String, JobWatchState>,
        failed_hosts: &BTreeSet<String>,
    ) -> Vec<String> {
        let mut changed = Vec::new();
        if let Some(previous) = &self.jobs {
            retain_failed_host_jobs(previous, current, failed_hosts);
            let JobChanges {
                changed: jobs_changed,
                transitions: ended,
            } = job_changes(previous, current);
            if jobs_changed && self.uris.iter().any(|uri| uri == JOBS_URI) {
                changed.push(JOBS_URI.to_owned());
            }
            for id in &ended {
                let uri = log_uri(id);
                if self.uris.contains(&uri) {
                    changed.push(uri);
                }
            }
        }
        changed
    }

    fn log_requests(&self, homes: &BTreeMap<String, Host>) -> Vec<LogRequest> {
        self.uris
            .iter()
            .filter_map(|uri| {
                let id = parse_log_uri(uri)?;
                let host = homes.get(id)?.clone();
                Some(LogRequest {
                    host,
                    id: JobId::parse(id).ok()?,
                    stderr: false,
                })
            })
            .collect()
    }

    fn append_log_changes(&mut self, samples: Vec<LogSample>, changed: &mut Vec<String>) {
        for sample in samples {
            let Ok(metadata) = sample.result else {
                continue;
            };
            let id = sample.request.id.to_string();
            let uri = log_uri(&id);
            let last = self
                .log_size
                .insert(id, (metadata.size, metadata.generation));
            if last.is_some_and(|previous| previous != (metadata.size, metadata.generation))
                && !changed.contains(&uri)
            {
                changed.push(uri);
            }
        }
    }

    async fn tick_fleet(&mut self, deck: &Spacedeck, hosts: &[Host]) -> Vec<String> {
        let sampler = deck.sampler();
        let fresh = sampler
            .sample(
                deck.transport(),
                hosts,
                deck.config().defaults.max_concurrent.max(1),
            )
            .await;
        let now: BTreeMap<String, bool> = fresh
            .iter()
            .map(|sample| (sample.host.clone(), sample.reachable))
            .collect();
        let changed = self.reach.as_ref().is_some_and(|previous| *previous != now);
        self.reach = Some(now);
        if changed {
            vec![FLEET_URI.to_owned()]
        } else {
            Vec::new()
        }
    }

    /// Looks once, and says which subscribed URIs changed since the last look.
    pub async fn tick(&mut self, deck: &Spacedeck) -> Vec<String> {
        let Ok(hosts) = deck.hosts("@all") else {
            return Vec::new();
        };
        let mut changed = Vec::new();
        if self.watches_jobs() {
            changed.extend(self.tick_jobs(deck, &hosts).await);
        }
        if self.watches_fleet() {
            changed.extend(self.tick_fleet(deck, &hosts).await);
        }
        changed
    }
}

#[cfg(feature = "mcp")]
impl Spacedeck {
    /// Reads one resource: its text and its media type.
    ///
    /// # Errors
    ///
    /// An unknown URI, a log for a job no host holds, or a face without the
    /// schema attached.
    pub async fn read_resource_text(&self, uri: &str) -> Result<(String, &'static str), ErrorData> {
        match uri {
            SCHEMA_URI => {
                let Some(schema) = self.schema() else {
                    // Listed and unreadable would be a lie; this is the one
                    // face that can be built without the document, and it
                    // says so by name.
                    return Err(ErrorData::internal_error(
                        "the schema document was not attached to this server".to_owned(),
                        None,
                    ));
                };
                let text = serde_json::to_string(schema.as_ref())
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            FLEET_URI => {
                let body = self
                    .fleet_status(Parameters(HostsArgs { hosts: None }))
                    .await?;
                let text = serde_json::to_string(&body.0)
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            JOBS_URI => {
                let body = self
                    .job_status(Parameters(JobStatusArgs {
                        job_id: None,
                        manifest_id: None,
                        gang_id: None,
                        hosts: None,
                    }))
                    .await?;
                let text = serde_json::to_string(&body.0)
                    .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
                Ok((text, "application/json"))
            }
            other => {
                let Some(id) = parse_log_uri(other) else {
                    return Err(ErrorData::resource_not_found(
                        format!("no resource at {other}"),
                        None,
                    ));
                };
                let body = self
                    .job_logs(Parameters(JobLogsArgs {
                        job_id: id.to_owned(),
                        offset: Some(0),
                        max_bytes: None,
                        stderr: None,
                        hosts: None,
                    }))
                    .await?;
                let text = body.0.text;
                Ok((text, "text/plain"))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use spacedeck::Inventory;
    use spacedeck::capability::PROBE_SCRIPT;
    use spacedeck::plan::PlanStore;
    use spacedeck::transport::{BoxFuture, ExecOutcome, Transport};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::{process, thread};

    fn poison<T: Send>(lock: &Mutex<T>) {
        let joined = thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _guard = lock.lock().expect("lock starts healthy");
                    panic!("poison resource state for test");
                })
                .join()
        });
        assert!(joined.is_err(), "poisoning thread must have panicked");
    }

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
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

    fn turnstile_key() -> HostTurnstileKey {
        HostTurnstileKey {
            scope: ResourceScope::default(),
            host: "host".to_owned(),
        }
    }

    #[derive(Default)]
    struct CountingSource {
        calls: AtomicUsize,
    }

    impl ResourceSource for CountingSource {
        fn poll_jobs(&self, _host: Host) -> ResourceFuture<'_, Result<PollReport, JobClientError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(PollReport::default()) })
        }

        fn log_metadata(
            &self,
            _host: Host,
            _id: JobId,
            _stderr: bool,
        ) -> ResourceFuture<'_, Result<LogSlice, JobClientError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(LogSlice {
                    data: Vec::new(),
                    next_offset: 0,
                    size: 0,
                    generation: 0,
                })
            })
        }
    }

    #[test]
    fn poisoned_optional_caches_are_skipped() {
        let poller = ResourcePoller::default();
        let job_key = JobCacheKey {
            scope: ResourceScope::default(),
            host: "host".to_owned(),
        };
        let log_key = LogCacheKey {
            scope: ResourceScope::default(),
            host: "host".to_owned(),
            id: JobId::parse("sd-00000000000000000000000000").expect("valid fixture id"),
            stderr: false,
        };

        poller.store_job(job_key.clone(), PollReport::default());
        poller.store_log(
            log_key.clone(),
            LogMetadata {
                size: 1,
                generation: 1,
            },
        );
        assert!(poller.cached_job(&job_key).is_some());
        assert!(poller.cached_log(&log_key).is_some());
        poison(&poller.inner.jobs);
        poison(&poller.inner.logs);

        assert!(poller.cached_job(&job_key).is_none());
        poller.store_job(job_key, PollReport::default());
        assert!(poller.cached_log(&log_key).is_none());
        poller.store_log(
            log_key,
            LogMetadata {
                size: 1,
                generation: 1,
            },
        );
        assert_eq!(poller.stats().job_cache_entries, 0);
        assert_eq!(poller.stats().log_cache_entries, 0);
    }

    #[tokio::test]
    async fn poisoned_turnstile_registries_reject_reads_without_probing() {
        let poller = ResourcePoller::default();
        poison(&poller.inner.job_turnstiles);
        poison(&poller.inner.log_turnstiles);
        let source = CountingSource::default();
        let scope = ResourceScope::default();

        let jobs = poller.poll_jobs(&source, &scope, &[host("host")], 1).await;
        assert_eq!(jobs.len(), 1);
        assert!(jobs[0].result.is_err());
        let logs = poller
            .poll_logs(
                &source,
                &scope,
                &[LogRequest {
                    host: host("host"),
                    id: JobId::parse("sd-00000000000000000000000000").expect("valid fixture id"),
                    stderr: false,
                }],
                1,
            )
            .await;
        assert_eq!(logs.len(), 1);
        assert!(logs[0].result.is_err());
        assert_eq!(source.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn turnstile_lease_drop_skips_a_poisoned_registry() {
        let poller = ResourcePoller::default();
        let key = turnstile_key();
        let turnstile = poller.job_turnstile(&key).expect("healthy registry");
        let lease = TurnstileLease {
            inner: Arc::clone(&poller.inner),
            kind: TurnstileKind::Jobs,
            key,
            turnstile,
            guard: None,
        };

        poison(&poller.inner.job_turnstiles);
        drop(lease);
    }

    #[test]
    fn a_log_uri_names_its_job_and_nothing_else_parses_as_one() {
        assert_eq!(
            parse_log_uri("spacedeck://jobs/sd-01ABC/log"),
            Some("sd-01ABC")
        );
        assert_eq!(log_uri("sd-01ABC"), "spacedeck://jobs/sd-01ABC/log");
        assert!(parse_log_uri("spacedeck://jobs").is_none());
        assert!(parse_log_uri("spacedeck://jobs//log").is_none());
        assert!(parse_log_uri("spacedeck://jobs/a/b/log").is_none());
        assert!(is_known(JOBS_URI) && is_known(FLEET_URI) && is_known(SCHEMA_URI));
        assert!(!is_known("spacedeck://nope"));
    }

    #[test]
    fn a_terminal_transition_is_reported_once_and_only_for_the_job_that_ended() {
        let mut prev = BTreeMap::new();
        prev.insert("a".to_owned(), JobStatus::Running);
        prev.insert("b".to_owned(), JobStatus::Running);
        prev.insert("c".to_owned(), JobStatus::Exited(0));
        let mut next = BTreeMap::new();
        next.insert("a".to_owned(), JobStatus::Exited(1));
        next.insert("b".to_owned(), JobStatus::Running);
        next.insert("c".to_owned(), JobStatus::Exited(0));
        // `a` ended; `b` runs on; `c` was already over.
        assert_eq!(transitions(&prev, &next), vec!["a".to_owned()]);
        // The next look: `a` has left the index, which is not a second
        // transition; `b` leaving the index while running is one.
        let mut later = BTreeMap::new();
        later.insert("c".to_owned(), JobStatus::Exited(0));
        assert_eq!(transitions(&next, &later), vec!["b".to_owned()]);
        assert!(transitions(&later, &later).is_empty());
    }

    fn watched_job(status: JobStatus, liveness_error: Option<&str>) -> JobWatchState {
        watched_job_on("host", status, liveness_error)
    }

    fn watched_job_on(
        host: &str,
        status: JobStatus,
        liveness_error: Option<&str>,
    ) -> JobWatchState {
        JobWatchState {
            host: host.to_owned(),
            status,
            liveness_error: liveness_error.map(str::to_owned),
        }
    }

    struct WatchTransport;

    const WATCH_JOB_ID: &str = "sd-00000000000000000000000000";

    fn decoded_wire_script(command: &str) -> String {
        let Some(encoded) = command
            .split_once("SPACEDECK_SCRIPT_B64=")
            .and_then(|(_, rest)| rest.split_whitespace().next())
        else {
            return String::new();
        };
        let mut value = 0_u32;
        let mut bits = 0_u8;
        let mut bytes = Vec::new();
        for byte in encoded.bytes() {
            let digit = match byte {
                b'A'..=b'Z' => u32::from(byte - b'A'),
                b'a'..=b'z' => u32::from(byte - b'a' + 26),
                b'0'..=b'9' => u32::from(byte - b'0' + 52),
                b'+' => 62,
                b'/' => 63,
                b'=' => break,
                _ => return String::new(),
            };
            value = (value << 6) | digit;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                bytes.push(u8::try_from(value >> bits).expect("masked to one byte"));
                value &= (1_u32 << bits) - 1;
            }
        }
        String::from_utf8(bytes).unwrap_or_default()
    }

    impl Transport for WatchTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            let script = decoded_wire_script(command);
            let stdout = if script.contains("poll_complete") {
                format!(
                    "boot_id\tboot\njob\t{WATCH_JOB_ID}\texited:0\t\tno,no\t\t\t\tno\t\tliveness=ok\tlegacy\npoll_complete\t1\n"
                )
            } else if script == PROBE_SCRIPT {
                "uname=Linux x86_64\nhost=host\nbase64=-d\nmachine_id=fixture-machine\nboot_id=boot\nhome=/tmp\n"
                    .to_owned()
            } else if script.contains("uptime=$(cut") {
                "uptime=1\nload=0 0 0\n".to_owned()
            } else {
                panic!("unexpected resource watch script: {script:?}");
            };
            Box::pin(async move {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout,
                    ..ExecOutcome::default()
                })
            })
        }
    }

    fn watch_deck() -> Spacedeck {
        let (config, inventory) = Inventory::from_toml("[hosts.host]\naddr = \"host.example\"\n")
            .expect("watch fixture inventory");
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-watch-resource-{}-{}",
            process::id(),
            WATCH_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(WatchTransport),
            PlanStore::at(root),
            None,
            None,
            None,
        )
    }

    static WATCH_FIXTURE: AtomicUsize = AtomicUsize::new(0);

    #[test]
    fn liveness_diagnostic_changes_update_jobs_without_ending_a_log() {
        for (before, after) in [
            (None, Some("process_group_liveness_unknown")),
            (Some("process_group_liveness_unknown"), None),
            (
                Some("process_group_liveness_unknown"),
                Some("supervisor_liveness_unknown"),
            ),
        ] {
            let prev =
                BTreeMap::from([("job".to_owned(), watched_job(JobStatus::Running, before))]);
            let next = BTreeMap::from([("job".to_owned(), watched_job(JobStatus::Running, after))]);
            let JobChanges {
                changed: jobs_changed,
                transitions: ended,
            } = job_changes(&prev, &next);
            assert!(jobs_changed, "diagnostic change was not retained");
            assert!(ended.is_empty(), "diagnostic change fabricated an end");
        }
    }

    #[test]
    fn repeated_liveness_diagnostic_does_not_notify_again() {
        let prev = BTreeMap::from([(
            "job".to_owned(),
            watched_job(JobStatus::Running, Some("process_group_liveness_unknown")),
        )]);
        let next = prev.clone();
        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&prev, &next);
        assert!(!jobs_changed);
        assert!(ended.is_empty());
    }

    #[test]
    fn terminal_transition_with_unchanged_diagnostic_ends_once() {
        let prev = BTreeMap::from([(
            "job".to_owned(),
            watched_job(JobStatus::Running, Some("process_group_liveness_unknown")),
        )]);
        let next = BTreeMap::from([(
            "job".to_owned(),
            watched_job(JobStatus::Exited(1), Some("process_group_liveness_unknown")),
        )]);
        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&prev, &next);
        assert!(jobs_changed);
        assert_eq!(ended, vec!["job".to_owned()]);

        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&next, &next);
        assert!(!jobs_changed);
        assert!(ended.is_empty());
    }

    #[test]
    fn terminal_job_with_unchanged_diagnostic_has_no_transition() {
        let prev = BTreeMap::from([(
            "job".to_owned(),
            watched_job(JobStatus::Exited(1), Some("process_group_liveness_unknown")),
        )]);
        let next = prev.clone();
        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&prev, &next);
        assert!(!jobs_changed);
        assert!(ended.is_empty());
    }

    #[test]
    fn failed_host_is_retained_while_a_healthy_host_ends() {
        let previous = BTreeMap::from([
            (
                "failed-job".to_owned(),
                watched_job_on("failed", JobStatus::Running, None),
            ),
            (
                "healthy-job".to_owned(),
                watched_job_on("healthy", JobStatus::Running, None),
            ),
        ]);
        let mut current = BTreeMap::from([(
            "healthy-job".to_owned(),
            watched_job_on("healthy", JobStatus::Exited(0), None),
        )]);
        retain_failed_host_jobs(
            &previous,
            &mut current,
            &BTreeSet::from(["failed".to_owned()]),
        );

        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&previous, &current);
        assert!(jobs_changed);
        assert_eq!(ended, vec!["healthy-job".to_owned()]);
        assert!(current.contains_key("failed-job"));
    }

    #[test]
    fn failed_host_recovery_allows_a_real_disappearance_to_end() {
        let previous = BTreeMap::from([(
            "job".to_owned(),
            watched_job_on("host", JobStatus::Running, None),
        )]);
        let mut current = BTreeMap::new();
        retain_failed_host_jobs(&previous, &mut current, &BTreeSet::new());

        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&previous, &current);
        assert!(jobs_changed);
        assert_eq!(ended, vec!["job".to_owned()]);
    }

    #[test]
    fn failed_host_retention_does_not_hide_an_answered_diagnostic_change() {
        let previous = BTreeMap::from([
            (
                "failed-job".to_owned(),
                watched_job_on("failed", JobStatus::Running, None),
            ),
            (
                "healthy-job".to_owned(),
                watched_job_on("healthy", JobStatus::Running, None),
            ),
        ]);
        let mut current = BTreeMap::from([(
            "healthy-job".to_owned(),
            watched_job_on(
                "healthy",
                JobStatus::Running,
                Some("process_group_liveness_unknown"),
            ),
        )]);
        retain_failed_host_jobs(
            &previous,
            &mut current,
            &BTreeSet::from(["failed".to_owned()]),
        );

        let JobChanges {
            changed: jobs_changed,
            transitions: ended,
        } = job_changes(&previous, &current);
        assert!(jobs_changed);
        assert!(ended.is_empty());
    }

    #[test]
    fn a_watch_over_the_jobs_reports_only_the_uris_it_was_asked_for() {
        // The dispatch from transitions to URIs, without a fleet: the watch
        // keeps its previous index and the tick's own poll is what `tick`
        // does over a transport, so this pins the URI rule on its own.
        let watch = Watch::over(vec![JOBS_URI.to_owned(), log_uri("a")]);
        assert!(watch.watches_jobs());
        assert!(!watch.watches_fleet());
        let ended = vec!["a".to_owned(), "b".to_owned()];
        let mut changed = vec![JOBS_URI.to_owned()];
        for id in &ended {
            let uri = log_uri(id);
            if watch.uris().contains(&uri) {
                changed.push(uri);
            }
        }
        assert_eq!(changed, vec![JOBS_URI.to_owned(), log_uri("a")]);
    }

    #[test]
    fn job_changes_notify_only_a_subscribed_jobs_uri_for_a_real_change() {
        let mut watch = Watch::over(vec![JOBS_URI.to_owned()]);
        let previous = BTreeMap::from([("job".to_owned(), watched_job(JobStatus::Running, None))]);
        watch.jobs = Some(previous.clone());
        let mut unchanged = previous.clone();
        assert!(
            watch
                .job_changes(&mut unchanged, &BTreeSet::new())
                .is_empty()
        );

        let mut ended =
            BTreeMap::from([("job".to_owned(), watched_job(JobStatus::Exited(0), None))]);
        assert_eq!(
            watch.job_changes(&mut ended, &BTreeSet::new()),
            vec![JOBS_URI.to_owned()]
        );
    }

    #[test]
    fn job_changes_notify_a_subscribed_log_when_its_job_ends() {
        let uri = log_uri("job");
        let mut watch = Watch::over(vec![uri.clone()]);
        watch.jobs = Some(BTreeMap::from([(
            "job".to_owned(),
            watched_job(JobStatus::Running, None),
        )]));
        let mut ended =
            BTreeMap::from([("job".to_owned(), watched_job(JobStatus::Exited(0), None))]);
        assert_eq!(watch.job_changes(&mut ended, &BTreeSet::new()), vec![uri]);
    }

    #[test]
    fn log_requests_include_only_valid_subscribed_logs_with_a_known_host() {
        let id = "sd-00000000000000000000000000";
        let watch = Watch::over(vec![
            log_uri(id),
            log_uri("bad id"),
            "spacedeck://jobs/sd-00000000000000000000000111/log".to_owned(),
        ]);
        let requests = watch.log_requests(&BTreeMap::from([(
            "sd-00000000000000000000000000".to_owned(),
            host("host"),
        )]));
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].host.name, "host");
        assert_eq!(requests[0].id.to_string(), id);
        assert!(!requests[0].stderr);
    }

    #[test]
    fn log_metadata_notifies_once_when_size_or_generation_changes() {
        let id = JobId::parse("sd-00000000000000000000000000").expect("valid fixture id");
        let request = LogRequest {
            host: host("host"),
            id,
            stderr: false,
        };
        let mut watch = Watch::over(vec![log_uri("sd-00000000000000000000000000")]);
        let sample = |size, generation| LogSample {
            request: request.clone(),
            result: Ok(LogMetadata { size, generation }),
        };
        let uri = log_uri("sd-00000000000000000000000000");
        let mut changed = Vec::new();
        watch.append_log_changes(vec![sample(1, 1)], &mut changed);
        assert!(
            changed.is_empty(),
            "first metadata sample establishes baseline"
        );
        watch.append_log_changes(vec![sample(1, 1)], &mut changed);
        assert!(changed.is_empty(), "unchanged metadata does not notify");
        watch.append_log_changes(vec![sample(2, 1)], &mut changed);
        assert_eq!(changed, vec![uri.clone()]);
        watch.append_log_changes(vec![sample(2, 2)], &mut changed);
        assert_eq!(changed, vec![uri], "one URI is reported once per tick");
    }

    #[tokio::test]
    async fn tick_jobs_reports_the_jobs_uri_when_a_watched_job_ends() {
        let deck = watch_deck();
        let mut watch = Watch::over(vec![JOBS_URI.to_owned()]);
        watch.jobs = Some(BTreeMap::from([(
            WATCH_JOB_ID.to_owned(),
            watched_job(JobStatus::Running, None),
        )]));
        let changed = watch
            .tick_jobs(&deck, &deck.hosts("@all").expect("fixture hosts"))
            .await;
        assert_eq!(changed, vec![JOBS_URI.to_owned()]);
        assert_eq!(
            watch.jobs,
            Some(BTreeMap::from([(
                WATCH_JOB_ID.to_owned(),
                watched_job(JobStatus::Exited(0), None),
            )]))
        );
    }

    #[tokio::test]
    async fn tick_fleet_reports_reachability_changes() {
        let deck = watch_deck();
        let mut watch = Watch::over(vec![FLEET_URI.to_owned()]);
        watch.reach = Some(BTreeMap::from([("host".to_owned(), false)]));
        let changed = watch
            .tick_fleet(&deck, &deck.hosts("@all").expect("fixture hosts"))
            .await;
        assert_eq!(changed, vec![FLEET_URI.to_owned()]);
    }

    #[tokio::test]
    async fn tick_dispatches_changed_resource_uris() {
        let deck = watch_deck();
        let mut watch = Watch::over(vec![JOBS_URI.to_owned(), FLEET_URI.to_owned()]);
        watch.jobs = Some(BTreeMap::from([(
            WATCH_JOB_ID.to_owned(),
            watched_job(JobStatus::Running, None),
        )]));
        watch.reach = Some(BTreeMap::from([("host".to_owned(), false)]));
        let changed = watch.tick(&deck).await;
        assert_eq!(changed, vec![JOBS_URI.to_owned(), FLEET_URI.to_owned()]);
    }
}
