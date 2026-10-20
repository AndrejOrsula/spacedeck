//! Client construction, the per-host context cache, and script execution.

use std::sync::Arc;

use crate::capability::{self, Capabilities};
use crate::inventory::Host;
use crate::job::StateRoot;
use crate::token::TokenAuthority;
use crate::transport::Transport;

use super::{ContextCache, ContextEntry, HostContext, JobClient, JobClientError};

impl<'a> JobClient<'a> {
    /// Creates a client over a transport, with a cache of its own.
    #[must_use]
    pub fn new(transport: &'a dyn Transport) -> Self {
        Self {
            transport,
            contexts: ContextCache::default(),
            authority: None,
        }
    }

    /// Creates a client sharing an existing capability cache.
    ///
    /// For a process that answers many requests over one transport. The cache
    /// is keyed by inventory name and invalidated when a host's `boot_id`
    /// changes, so a rebooted machine is re-probed rather than remembered
    /// wrongly.
    #[must_use]
    pub fn with_contexts(transport: &'a dyn Transport, contexts: ContextCache) -> Self {
        Self {
            transport,
            contexts,
            authority: None,
        }
    }

    /// Creates a client with a stable target-side token authority.
    ///
    /// The authority is deliberately supplied independently from a placement
    /// host set. Callers that load an inventory should pass its complete
    /// configured authority here before claiming an idempotency token.
    #[must_use]
    pub fn with_authority(transport: &'a dyn Transport, authority: TokenAuthority) -> Self {
        Self {
            transport,
            contexts: ContextCache::default(),
            authority: Some(authority),
        }
    }

    /// Alias for [`Self::with_authority`] for callers that prefer constructor
    /// names which distinguish it from [`Self::new`].
    #[must_use]
    pub fn new_with_authority(transport: &'a dyn Transport, authority: TokenAuthority) -> Self {
        Self::with_authority(transport, authority)
    }

    /// Creates a client sharing a context cache and using a stable authority.
    #[must_use]
    pub fn with_contexts_and_authority(
        transport: &'a dyn Transport,
        contexts: ContextCache,
        authority: TokenAuthority,
    ) -> Self {
        Self {
            transport,
            contexts,
            authority: Some(authority),
        }
    }

    /// Alias for [`Self::with_contexts_and_authority`].
    #[must_use]
    pub fn with_contexts_authority(
        transport: &'a dyn Transport,
        contexts: ContextCache,
        authority: TokenAuthority,
    ) -> Self {
        Self::with_contexts_and_authority(transport, contexts, authority)
    }

    /// This client's capability cache, to hand to the next client.
    #[must_use]
    pub fn contexts(&self) -> ContextCache {
        Arc::clone(&self.contexts)
    }

    /// The configured stable token authority, if this client has one.
    #[must_use]
    pub fn authority(&self) -> Option<&TokenAuthority> {
        self.authority.as_ref()
    }

    /// Forgets what was probed about `host`.
    ///
    /// Called when a host's `boot_id` no longer matches what the cached
    /// context was probed against: everything in it — the state root, the
    /// wire encoding, what the host can do — was true of a machine that has
    /// since restarted.
    pub async fn forget(&self, host: &str) {
        // Remove the entry from the map first, without awaiting its per-host
        // lock. A probe already in flight keeps its own entry alive for its
        // caller, while the next caller gets a fresh turnstile and cannot be
        // blocked by that probe.
        self.contexts.lock().await.remove(host);
    }

    /// The raw capabilities measured on `host`.
    ///
    /// Successful probe answers are cached even when they cannot authorize a
    /// job state root, such as a host with no machine identity. Transport and
    /// parse failures are left uncached so a later caller may retry. The same
    /// per-host lock as [`Self::context`] covers the cold probe, including
    /// callers that share this cache through another `JobClient`.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the host could not be probed.
    pub async fn capabilities(&self, host: &Host) -> Result<Arc<Capabilities>, JobClientError> {
        let entry = self.context_entry(host).await;
        self.capabilities_for_entry(entry, host).await
    }

    /// The transport this client reaches hosts through, for a sampler that
    /// rides the same connections.
    #[must_use]
    pub fn transport(&self) -> &'a dyn Transport {
        self.transport
    }

    /// Reads a fresh GPU recovery observation and applies the host's capacity
    /// policy. Recovery is intentionally independent from the cached context:
    /// a card may enter or leave recovery while all ordinary host capability
    /// facts remain unchanged. An inventory that omitted its GPU count still
    /// gets a recovery read when the cached capability probe measured GPUs;
    /// the returned policy always applies to the original inventory host so a
    /// measured count cannot silently change configured capacity.
    pub async fn capacity_policy(&self, host: &Host) -> crate::recovery::CapacityPolicy {
        let recovery = if host.gpus > 0 {
            crate::recovery::probe(self.transport, host).await
        } else {
            let capabilities = match self.capabilities(host).await {
                Ok(capabilities) => capabilities,
                Err(error) => {
                    return crate::recovery::CapacityPolicy::for_host(
                        host,
                        crate::recovery::GpuRecovery::unknown(format!(
                            "GPU count capability probe failed: {error}"
                        )),
                    );
                }
            };
            match capabilities.gpu_count {
                Some(count) if count > 0 => {
                    let mut measured = host.clone();
                    measured.gpus = count;
                    crate::recovery::probe(self.transport, &measured).await
                }
                Some(_) => crate::recovery::GpuRecovery::unsupported(),
                None if capabilities.gpu_tool.is_none() => {
                    crate::recovery::GpuRecovery::unsupported()
                }
                None => crate::recovery::GpuRecovery::unknown(
                    "GPU count capability probe did not establish a count",
                ),
            }
        };
        crate::recovery::CapacityPolicy::for_host(host, recovery)
    }

    /// The per-host context, probing on first use.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the host cannot be reached, and
    /// [`JobClientError::IdentityMismatch`] when the probe contradicts the
    /// host's `machine_id` or `hostname` expectation.
    pub async fn context(&self, host: &Host) -> Result<Arc<HostContext>, JobClientError> {
        let entry = self.context_entry(host).await;
        let capabilities = self
            .capabilities_for_entry(Arc::clone(&entry), host)
            .await?;
        // Checked on every call, cached probe or not: the cache entry belongs
        // to this exact host configuration, so the comparison is cheap and an
        // expectation can never be skipped by a context built before it.
        if let Some(mismatch) = host.identity.as_ref().and_then(|identity| {
            identity.mismatch(capabilities.machine_id.as_deref(), &capabilities.hostname)
        }) {
            return Err(JobClientError::IdentityMismatch {
                host: host.name.clone(),
                field: mismatch.field,
                expected: mismatch.expected,
                probed: mismatch.probed,
            });
        }

        let mut value = entry.value.lock().await;
        if let Some(cached) = value.context.as_ref() {
            return Ok(Arc::clone(cached));
        }

        // Refused rather than pooled under a constant: see `NoMachineId`.
        let machine_id = capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| JobClientError::NoMachineId {
                host: host.name.clone(),
            })?;
        let state_root = match &host.state_root {
            Some(base) => StateRoot::under(base, machine_id),
            None => StateRoot::new(&capabilities.home, machine_id),
        };
        let context = Arc::new(HostContext {
            wire: capabilities.wire_command(),
            capabilities: (*capabilities).clone(),
            state_root,
        });
        value.context = Some(Arc::clone(&context));
        Ok(context)
    }

    /// Finds the cache entry for the exact host configuration.
    ///
    /// Replacing an entry when any host setting changes gives the new
    /// configuration an independent turnstile. A probe for an old destination
    /// therefore cannot stall or populate the new one.
    async fn context_entry(&self, host: &Host) -> Arc<ContextEntry> {
        let mut contexts = self.contexts.lock().await;
        match contexts.get(&host.name) {
            Some(entry) if entry.host == *host => Arc::clone(entry),
            _ => {
                let entry = Arc::new(ContextEntry::new(host.clone()));
                contexts.insert(host.name.clone(), Arc::clone(&entry));
                entry
            }
        }
    }

    /// Reads or fills the raw capability half of one cache entry.
    async fn capabilities_for_entry(
        &self,
        entry: Arc<ContextEntry>,
        host: &Host,
    ) -> Result<Arc<Capabilities>, JobClientError> {
        let mut value = entry.value.lock().await;
        if let Some(cached) = value.capabilities.as_ref() {
            return Ok(Arc::clone(cached));
        }

        // Failed or cancelled initialisers leave `capabilities` empty, so the
        // next caller retries. The guard is also the shared turnstile between
        // raw capability readers and context builders.
        let capabilities = Arc::new(capability::probe(self.transport, host).await?);
        value.capabilities = Some(Arc::clone(&capabilities));
        Ok(capabilities)
    }

    /// Resolves and freshly probes the configured authority host.
    ///
    /// A cached context is useful for ordinary fleet operations, but a pinned
    /// authority is an identity boundary: checking a stale machine id after a
    /// host replacement could publish claims into a different machine's state.
    /// Forget and probe this host for every authority operation.
    pub(super) async fn authority_context<'i>(
        &self,
        authority: &TokenAuthority,
        inventory: &'i [Host],
    ) -> Result<(&'i Host, Arc<HostContext>), JobClientError> {
        authority.validate()?;
        let host = authority.host(inventory)?;
        self.forget(&host.name).await;
        let context = match self.context(host).await {
            Ok(context) => context,
            Err(JobClientError::NoMachineId { .. }) => {
                return Err(JobClientError::AuthorityIdentityMismatch {
                    host: host.name.clone(),
                    found: String::new(),
                    expected: authority.machine_id.clone(),
                });
            }
            Err(error) => return Err(error),
        };
        let actual = context
            .capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_default();
        if actual != authority.machine_id {
            return Err(JobClientError::AuthorityIdentityMismatch {
                host: host.name.clone(),
                found: actual.to_owned(),
                expected: authority.machine_id.clone(),
            });
        }
        Ok((host, context))
    }

    /// Runs one already-rendered script on a host and returns its stdout.
    pub(super) async fn exec(
        &self,
        host: &Host,
        context: &HostContext,
        operation: &str,
        script: &str,
        stdin: Option<&[u8]>,
    ) -> Result<String, JobClientError> {
        let outcome = self
            .transport
            .exec(host, &context.wire.render(script), stdin)
            .await?;
        if outcome.truncated {
            return Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit: outcome.exit.unwrap_or(-1),
                stderr: "the remote response exceeded the output ceiling and may be incomplete"
                    .to_owned(),
            });
        }
        match outcome.exit {
            Some(0) => Ok(outcome.stdout),
            // No exit status means the channel ended without one — the peer
            // dropped, or the command was signalled. Whatever arrived is a
            // *prefix*, and every parser below this point reads a prefix as a
            // complete answer: a truncated poll is a job that has vanished from
            // the listing, a truncated cancel is `no_such_job`. `exec.rs` has
            // always called this a failure for `run`; the job path treated it
            // as success, which is the same evidence read two ways.
            None => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit: -1,
                stderr: "the remote command ended without an exit status, so its \
                         output may be incomplete"
                    .to_owned(),
            }),
            Some(exit) => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit,
                stderr: outcome.stderr.trim().to_owned(),
            }),
        }
    }
}
