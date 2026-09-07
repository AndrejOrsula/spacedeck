//! State shared by every face: the inventory, the transport, the plan store and
//! the audit log.
//!
//! Both the MCP face and the HTTP API are adapters over this. Keeping the
//! safety rails here rather than in either face is what stops the two drifting
//! apart — an allowlist enforced in one and forgotten in the other is worse
//! than no allowlist, because it reads as a guarantee.

use std::sync::Arc;

use serde_json::Value;
use spacedeck::audit::{AuditEntry, AuditLog, ClientRecord, Face};
use spacedeck::contract::ErrorCode;
use spacedeck::hostset::Allowlist;
use spacedeck::plan::{self, PlanStore};
use spacedeck::ssh::SshTransport;
use spacedeck::usage::UsageCounter;
use spacedeck::{Config, Host, Inventory};

tokio::task_local! {
    /// The MCP client behind the request being served, set by the MCP face
    /// around every tool call so that [`Spacedeck::record`] can name it
    /// without every tool threading it through by hand.
    pub static CLIENT: Option<ClientRecord>;

    /// Which face is being served, set by whichever one entered.
    ///
    /// The HTTP routes call the MCP face's tools rather than reimplementing
    /// them, so the tool bodies cannot name their own face any more: a
    /// `run` from the cockpit that recorded itself as `mcp` would put the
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
    /// A refusal with an explicit code.
    #[must_use]
    pub fn coded(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            kind: FaceErrorKind::Refused,
            code,
            message: message.into(),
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
        }
    }
}

#[cfg(all(feature = "mcp", feature = "http"))]
impl From<rmcp::ErrorData> for FaceError {
    /// A refusal that came back from a tool, read as this face's own.
    ///
    /// The HTTP routes call the MCP face's tools rather than reimplementing
    /// them, so a refusal crosses one boundary on its way out. What has
    /// to survive that crossing is the classification: the JSON-RPC code says
    /// whose fault it was, and the `code` this server puts in `data` says
    /// what kind of refusal it was. Losing either would make the HTTP face's
    /// answers vaguer than the MCP face's for the same call.
    fn from(error: rmcp::ErrorData) -> Self {
        let coded = error
            .data
            .as_ref()
            .and_then(|data| data.get("code"))
            .and_then(serde_json::Value::as_str)
            .and_then(|text| text.parse::<ErrorCode>().ok());
        let caller = error.code == rmcp::model::ErrorCode::INVALID_PARAMS;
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
        }
    }
}

impl From<spacedeck::hostset::HostSetError> for FaceError {
    fn from(error: spacedeck::hostset::HostSetError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<spacedeck::jobs::CancelError> for FaceError {
    fn from(error: spacedeck::jobs::CancelError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<spacedeck::schedule::PrepareError> for FaceError {
    fn from(error: spacedeck::schedule::PrepareError) -> Self {
        Self::coded(ErrorCode::from(&error), error.to_string())
    }
}

impl From<spacedeck::jobs::JobClientError> for FaceError {
    fn from(error: spacedeck::jobs::JobClientError) -> Self {
        let code = ErrorCode::from(&error);
        Self {
            kind: if code == ErrorCode::Internal {
                FaceErrorKind::Internal
            } else {
                FaceErrorKind::Refused
            },
            code,
            message: error.to_string(),
        }
    }
}

/// Everything the tools share.
struct Inner {
    config: Config,
    inventory: Inventory,
    transport: SshTransport,
    plans: PlanStore,
    audit: Option<AuditLog>,
    usage: Option<UsageCounter>,
    /// The `spacedeck schema` document, handed in by the CLI face.
    ///
    /// The server crate cannot build it: the document is a walk of the CLI's
    /// own `clap` tree, and the CLI depends on this crate, not the other way
    /// round. So the value arrives from the one caller that has it and the
    /// faces serve it as the resource and the endpoint they promise.
    schema: std::sync::OnceLock<Arc<Value>>,
    /// The MCP resource watchers, keyed by session and URI.
    ///
    /// A legacy `resources/subscribe` spawns one; `unsubscribe` aborts it.
    /// A `subscriptions/listen` runs inside its own request and needs no
    /// entry here.
    watchers:
        std::sync::Mutex<std::collections::HashMap<(usize, String), tokio::task::JoinHandle<()>>>,
    /// One capability cache for the whole process.
    ///
    /// A `JobClient` borrows the transport, so the server cannot hold one; it
    /// holds what a client learns instead, and every request builds a cheap
    /// client over it. Before this, ten call sites each constructed a client
    /// with an empty cache, so `serve` re-probed every host on every call —
    /// §12's "N viewers cost one probe stream" was true of the CLI and false
    /// of the face built to have viewers.
    contexts: spacedeck::jobs::ContextCache,
    /// One sampler for the whole process, so its TTL means something.
    ///
    /// Constructed per request, a five-second cache never had a second request
    /// to serve.
    sampler: Arc<spacedeck::telemetry::Sampler>,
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

impl std::fmt::Debug for Spacedeck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
            if let Some(why) = spacedeck::render::body_refusal(body) {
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

/// One mutating call, as the gate reads it.
///
/// Core's: the rail is a function every face calls rather than a
/// method on this server, so the command line and the cockpit apply the same
/// rules to the same tokens.
pub use spacedeck::plan::Gate;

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
        transport: SshTransport,
        plans: PlanStore,
        audit: Option<AuditLog>,
        usage: Option<UsageCounter>,
    ) -> Self {
        let sampler = Arc::new(
            spacedeck::telemetry::Sampler::new(config.defaults.sampler_ttl).with_ring(
                spacedeck::ring::Ring::discover(config.defaults.ring_samples),
            ),
        );
        Self {
            over_http: false,
            inner: Arc::new(Inner {
                config,
                inventory,
                transport,
                plans,
                audit,
                usage,
                schema: std::sync::OnceLock::new(),
                watchers: std::sync::Mutex::new(std::collections::HashMap::new()),
                contexts: spacedeck::jobs::ContextCache::default(),
                sampler,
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

    /// Keeps a watcher, aborting any earlier one for the same session and URI.
    pub fn add_watcher(&self, session: usize, uri: String, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut watchers) = self.inner.watchers.lock() {
            if let Some(old) = watchers.insert((session, uri), handle) {
                old.abort();
            }
        }
    }

    /// Aborts a watcher, if there is one.
    pub fn remove_watcher(&self, session: usize, uri: &str) {
        if let Ok(mut watchers) = self.inner.watchers.lock() {
            if let Some(old) = watchers.remove(&(session, uri.to_owned())) {
                old.abort();
            }
        }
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
    pub fn sampler(&self) -> Arc<spacedeck::telemetry::Sampler> {
        Arc::clone(&self.inner.sampler)
    }

    /// A job client over this server's transport, sharing the process's
    /// capability cache.
    #[must_use]
    pub fn job_client(&self) -> spacedeck::jobs::JobClient<'_> {
        spacedeck::jobs::JobClient::with_contexts(
            self.transport(),
            Arc::clone(&self.inner.contexts),
        )
    }

    /// The trend series per host, from the ring: the last few points'
    /// activity, a gap where the host was down.
    #[must_use]
    pub fn trends(&self, hosts: &[Host]) -> std::collections::BTreeMap<String, Vec<Option<u64>>> {
        let Some(ring) = spacedeck::ring::Ring::discover(self.inner.config.defaults.ring_samples)
        else {
            return std::collections::BTreeMap::new();
        };
        hosts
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
            .collect()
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

    /// The plan store this server mints and consumes tokens in.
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
    pub fn audit_path(&self) -> Option<&std::path::Path> {
        self.inner.audit.as_ref().map(AuditLog::path)
    }

    /// The configuration, for the faces that render parts of it.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// The inventory.
    #[must_use]
    pub fn inventory(&self) -> &Inventory {
        &self.inner.inventory
    }

    /// The SSH transport.
    #[must_use]
    pub fn transport(&self) -> &SshTransport {
        &self.inner.transport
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
        self.resolve(expression, spacedeck::hostset::Usage::ReadOnly)
    }

    fn resolve(
        &self,
        expression: &str,
        usage: spacedeck::hostset::Usage,
    ) -> Result<Vec<Host>, FaceError> {
        spacedeck::hostset::resolve_hosts(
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
    /// # Errors
    ///
    /// [`FaceError::refused`] when no selector was given, more than one was, or
    /// a job id does not parse.
    pub async fn resolve_cancel(
        &self,
        client: &spacedeck::jobs::JobClient<'_>,
        hosts: &[Host],
        args: &crate::mcp::JobCancelArgs,
    ) -> Result<(Vec<(Host, spacedeck::job::JobId)>, String), FaceError> {
        // This face has no `--all-mine`: an agent must not be able to stop
        // every job on the fleet with one argument it chose itself.
        let selector = spacedeck::jobs::CancelSelector::from_parts(
            args.job_id.as_deref(),
            args.manifest_id.as_deref(),
            args.gang_id.as_deref(),
            false,
        )
        .map_err(|e| match e {
            // This face has no `--all-mine`, so its sentence names three
            // selectors rather than four.
            spacedeck::jobs::CancelError::Selector => FaceError::coded(
                ErrorCode::InvalidArguments,
                "give exactly one of job_id, manifest_id or gang_id",
            ),
            other @ spacedeck::jobs::CancelError::Job(_) => FaceError::from(other),
        })?;
        let targets = spacedeck::jobs::resolve_cancel(client, hosts, &selector)
            .await
            .into_iter()
            .map(|(host, id)| (host.clone(), id))
            .collect();
        Ok((targets, selector.describe()))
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
        self.resolve(expression, spacedeck::hostset::Usage::Exec)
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
    ) -> spacedeck::schedule::SubmitOptions {
        let config = &self.inner.config;
        spacedeck::schedule::SubmitOptions {
            token,
            allow_degraded: false,
            drain_to_completion,
            retention_days: config.defaults.job_retention_days,
            concurrency: config.defaults.max_concurrent,
            env_passthrough: config.defaults.env_passthrough.clone(),
            max_tenants: Some(config.limits.max_tenants),
            sampler: Some(self.sampler()),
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
        // The client and the token, when a face put them in scope and the
        // entry does not already name them. Stamped in one place rather than
        // by every caller: an action recorded without saying which token
        // authorised it is one the trail cannot attribute to the phone or to
        // the operator, and that is the question the design exists to answer.
        let client = CLIENT.try_with(Clone::clone).ok().flatten();
        let mut stamped = None;
        if let (Some(client), true) = (client, entry.client.is_none()) {
            stamped = Some(entry.clone().client(client));
        }
        if let (Some(grant), true) = (Grant::current(), entry.token.is_none()) {
            stamped = Some(
                stamped
                    .unwrap_or_else(|| entry.clone())
                    .token(grant.as_str()),
            );
        }
        let _ = log.append(stamped.as_ref().unwrap_or(entry));
    }

    /// The plan-then-confirm gate every mutating tool passes through.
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
    pub fn gate(
        &self,
        request: &Gate<'_>,
    ) -> Result<Option<crate::answers::PlanRequired>, FaceError> {
        let decided = plan::check(
            &self.inner.plans,
            request,
            self.inner.config.limits.autoconfirm_max_hosts,
            plan::now_secs(),
        )
        .map_err(|e| match e {
            plan::GateError::Token(plan::PlanError::Io { .. }) => {
                FaceError::internal(e.to_string())
            }
            other => FaceError::coded(ErrorCode::from(&other), other.to_string()),
        })?;
        match decided {
            plan::Gated::Proceed { entry } => {
                if let Some(entry) = entry {
                    self.record(&entry);
                }
                Ok(None)
            }
            plan::Gated::Confirm { entry, plan } => {
                self.record(&entry);
                Ok(Some(crate::answers::PlanRequired {
                    confirmation_required: true,
                    plan_token: plan.token,
                    expires_at: plan.expires_at,
                    action: request.action.to_owned(),
                    summary: request.summary.to_owned(),
                    hosts: request.hosts.to_vec(),
                    next_step: format!(
                        "read the summary, then call {} again with plan_token to execute",
                        request.action
                    ),
                }))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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

    /// A server over a small inventory, with its plan store in a scratch
    /// directory and no audit log.
    ///
    /// No audit log on purpose: `AuditLog::discover` resolves `$HOME`, and a
    /// test that found it would append to the operator's own security trail —
    /// which is exactly what happened for a fortnight (see `Spacedeck::new`).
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
        let dir = std::env::temp_dir().join(format!(
            "spacedeck-state-tests-{}-{name}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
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
        }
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
        assert!(deck
            .gate(&gate_for("run", &two, &payload, None))
            .unwrap()
            .is_none());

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
            format!("{error:?}").contains("minted for a different run"),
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

        // A token that never existed: the gate's own refusal.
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
