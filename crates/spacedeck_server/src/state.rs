//! State shared by every face: the inventory, the transport, the plan store and
//! the audit log.
//!
//! Both the MCP face and the HTTP API are adapters over this. Keeping the
//! safety rails here rather than in either face is what stops the two drifting
//! apart — an allowlist enforced in one and forgotten in the other is worse
//! than no allowlist, because it reads as a guarantee.

use std::sync::Arc;

use serde_json::{json, Value};
use spacedeck::audit::{AuditEntry, AuditLog, ClientRecord, Face};
use spacedeck::hostset::Allowlist;
use spacedeck::plan::{self, PlanStore};
use spacedeck::ssh::SshTransport;
use spacedeck::usage::UsageCounter;
use spacedeck::{Config, Host, HostSet, Inventory};

tokio::task_local! {
    /// The MCP client behind the request being served, set by the MCP face
    /// around every tool call so that [`Spacedeck::record`] can name it
    /// without every tool threading it through by hand.
    pub static CLIENT: Option<ClientRecord>;
}

/// The error type the faces translate into their own.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FaceError {
    /// The caller asked for something the configuration refuses.
    #[error("{0}")]
    Refused(String),
    /// Something went wrong that is not the caller's fault.
    #[error("{0}")]
    Internal(String),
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
}

impl std::fmt::Debug for Spacedeck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spacedeck")
            .field("hosts", &self.inner.inventory.hosts().len())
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
                return Err(FaceError::Refused(why));
            }
            Ok((
                spacedeck::Script::from_body(body.to_owned()),
                vec!["--script".to_owned(), "inline".to_owned()],
            ))
        }
        (Some(_), false) => Err(FaceError::Refused(
            "a script and a command are two things to run; pass `command` or `script`, not both"
                .to_owned(),
        )),
        (None, true) => Err(FaceError::Refused("command is empty".to_owned())),
        (None, false) => Ok((spacedeck::Script::new(command.to_vec()), command.to_vec())),
    }
}

/// One call's way through the plan-then-confirm gate.
///
/// A struct rather than eight positional parameters, because two of them are
/// the fields whose absence made a plan record unreadable (`on` and `argv`) and
/// a third is the face, which was hardcoded to [`Face::Mcp`] — so every plan a
/// browser or the cockpit produced over HTTP was filed under the wrong face.
/// Naming them at each call site is what stops the next one being wrong.
pub struct Gate<'a> {
    /// Which face is asking.
    pub face: Face,
    /// The verb, as it appears in the audit trail and in the token's scope.
    pub action: &'a str,
    /// A token from a previous plan, if this is the confirming call.
    pub token: Option<&'a String>,
    /// One line a person reads before approving.
    pub summary: &'a str,
    /// The host-set expression, as written.
    pub on: &'a str,
    /// The verb's arguments, in the same shape the completed record uses.
    pub argv: Vec<String>,
    /// The resolved host names.
    pub hosts: &'a [String],
    /// The payload the token is bound to, so a token cannot authorise a
    /// different call.
    pub payload: Value,
}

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
    /// function can change that.
    ///
    /// # Errors
    ///
    /// [`FaceError::Refused`] when the expression does not parse, matches
    /// nothing, or resolves to more hosts than `limits.max_hosts_per_op`.
    pub fn hosts(&self, expression: &str) -> Result<Vec<Host>, FaceError> {
        let set = HostSet::resolve(expression, &self.inner.inventory, Allowlist::Enforced)
            .map_err(|e| FaceError::Refused(e.to_string()))?;
        if set.is_empty() {
            return Err(FaceError::Refused(format!(
                "{expression} matched no hosts in the inventory"
            )));
        }
        // The cap is the configuration's, and no argument reaching this
        // function can raise it.
        let cap = self.inner.config.limits.max_hosts_per_op;
        if set.len() > cap {
            return Err(FaceError::Refused(
                spacedeck::exec::ExecError::TooManyHosts {
                    count: set.len(),
                    cap,
                }
                .to_string(),
            ));
        }
        set.hosts()
            .iter()
            .map(|name| {
                self.inner.inventory.get(name).cloned().ok_or_else(|| {
                    FaceError::Refused(format!(
                        "{name} resolved from {expression} but is not in the inventory"
                    ))
                })
            })
            .collect()
    }

    /// Turns a cancel selector into the jobs it names.
    ///
    /// Shared with nothing — the CLI has its own, over its own argument type —
    /// but the rule is the same one, and it is here rather than in the tool so
    /// the tool reads as a decision about *what to stop* rather than a loop.
    ///
    /// Terminal jobs are dropped: a manifest that finished forty of its fifty
    /// points should report ten cancelled, not fifty results most of which say
    /// `already_gone`.
    ///
    /// # Errors
    ///
    /// [`FaceError::Refused`] when no selector was given, more than one was, or
    /// a job id does not parse.
    pub async fn resolve_cancel(
        &self,
        client: &spacedeck::jobs::JobClient<'_>,
        hosts: &[Host],
        args: &crate::mcp::JobCancelArgs,
    ) -> Result<(Vec<(Host, spacedeck::job::JobId)>, String), FaceError> {
        let given = [
            args.job_id.as_deref(),
            args.manifest_id.as_deref(),
            args.gang_id.as_deref(),
        ]
        .into_iter()
        .flatten()
        .count();
        if given != 1 {
            return Err(FaceError::Refused(
                "give exactly one of job_id, manifest_id or gang_id".to_owned(),
            ));
        }

        if let Some(raw) = &args.job_id {
            let id =
                spacedeck::job::JobId::parse(raw).map_err(|e| FaceError::Refused(e.to_string()))?;
            for host in hosts {
                if let Ok(report) = client.poll(host, std::slice::from_ref(&id)).await {
                    if report.jobs.iter().any(|j| j.id == id) {
                        return Ok((vec![(host.clone(), id)], format!("job {raw}")));
                    }
                }
            }
            return Ok((Vec::new(), format!("job {raw}")));
        }

        let gang = args.gang_id.is_some();
        let wanted = args.manifest_id.as_deref().or(args.gang_id.as_deref());
        let what = if gang {
            format!("gang {}", wanted.unwrap_or_default())
        } else {
            format!("manifest {}", wanted.unwrap_or_default())
        };

        let mut targets = Vec::new();
        for host in hosts {
            let Ok(report) = client
                .poll_scoped(host, &[], spacedeck::launch::PollScope::Active)
                .await
            else {
                continue;
            };
            for observation in &report.jobs {
                if observation.reconcile(&report.boot_id).is_terminal() {
                    continue;
                }
                // A gang matches on its own id, falling back to the manifest
                // name it launched under: a rank from before gangs recorded a
                // gang id has only the second.
                let matches = if gang {
                    observation.gang.as_deref() == wanted
                        || observation.manifest.as_deref() == wanted
                } else {
                    observation.manifest.as_deref() == wanted
                };
                if matches {
                    targets.push((host.clone(), observation.id.clone()));
                }
            }
        }
        targets.sort_by(|a, b| (&a.0.name, &a.1).cmp(&(&b.0.name, &b.1)));
        Ok((targets, what))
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
    /// As [`Self::hosts`], plus [`FaceError::Refused`] naming the tagged hosts.
    pub fn exec_hosts(&self, expression: &str) -> Result<Vec<Host>, FaceError> {
        let hosts = self.hosts(expression)?;
        match spacedeck::inventory::no_exec_refusal(&hosts) {
            Some(refusal) => Err(FaceError::Refused(refusal)),
            None => Ok(hosts),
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
        // The client, when a face put one in scope and the entry does not
        // already name one.
        let client = CLIENT.try_with(Clone::clone).ok().flatten();
        match (client, entry.client.is_none()) {
            (Some(client), true) => {
                let named = entry.clone().client(client);
                let _ = log.append(&named);
            }
            _ => {
                let _ = log.append(entry);
            }
        }
    }

    /// The plan-then-confirm gate every mutating tool passes through.
    ///
    /// Returns `Ok(None)` when the caller may proceed — either it presented a
    /// valid token, or the blast radius is inside `autoconfirm_max_hosts` — and
    /// `Ok(Some(plan))` when it must read the plan and call again.
    ///
    /// # Errors
    ///
    /// [`FaceError::Refused`] for a token that is unknown, spent, expired or
    /// minted for another verb, and [`FaceError::Internal`] when the plan store
    /// cannot be written.
    pub fn gate(&self, request: Gate<'_>) -> Result<Option<Value>, FaceError> {
        let Gate {
            face,
            action,
            token,
            summary,
            on,
            argv,
            hosts,
            payload,
        } = request;
        let now = plan::now_secs();
        if let Some(token) = token {
            let plan = self
                .inner
                .plans
                .consume(token, action, now)
                .map_err(|e| FaceError::Refused(e.to_string()))?;

            // The token authorises *this plan*, not the verb in general. Only
            // the action and the one-shot rule were checked, so a token minted
            // for `run ["echo","hi"]` on forty hosts executed
            // `run ["rm","-rf","/data"]` on forty hosts — the rail exists so a
            // person reads what will happen, and a token that authorises
            // anything makes the reading pointless.
            //
            // The token is spent either way. A token offered for the wrong call
            // should not stay usable: keeping it would let a caller try
            // variations until one is accepted, which is the opposite of what
            // one-shot is for.
            if plan.hosts != hosts || plan.payload != payload {
                return Err(FaceError::Refused(format!(
                    "plan token {token:?} was minted for a different {action}: it approved \
                     {} host(s) and these arguments, and this call has {} host(s) and other \
                     arguments. The token is now spent; call {action} again without one to \
                     get a plan for what you actually want to do",
                    plan.hosts.len(),
                    hosts.len()
                )));
            }

            self.record(
                &AuditEntry::new(face, action)
                    .on(on)
                    .hosts(plan.hosts.clone())
                    .argv(argv.clone()),
            );
            return Ok(None);
        }
        // Host count alone, never command content: "this looks read-only" is
        // not machine-classifiable, and `curl … | sh` reads like a fetch.
        if plan::may_autoconfirm(hosts.len(), self.inner.config.limits.autoconfirm_max_hosts) {
            return Ok(None);
        }
        let minted = self
            .inner
            .plans
            .mint(action, summary, hosts, payload, plan::DEFAULT_TTL_SECS, now)
            .map_err(|e| FaceError::Internal(e.to_string()))?;
        // The same identifying fields a completed record carries. A plan-only
        // record used to hold `hosts` and `plan_only` and nothing else — no
        // `on`, no `argv` — so the trail could say that somebody looked but not
        // what they looked at, while the CLI's plan records carried both.
        self.record(
            &AuditEntry::new(face, action)
                .on(on)
                .hosts(hosts.to_vec())
                .argv(argv)
                .plan_only(),
        );
        Ok(Some(json!({
            "confirmation_required": true,
            "plan_token": minted.token,
            "expires_at": minted.expires_at,
            "action": action,
            "summary": summary,
            "hosts": hosts,
            "next_step": format!(
                "read the summary, then call {action} again with plan_token to execute"
            ),
        })))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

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
        token: Option<&'a String>,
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
            .gate(gate_for("run", &two, &payload, None))
            .unwrap()
            .is_none());

        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let plan = deck
            .gate(gate_for("run", &three, &payload, None))
            .unwrap()
            .expect("three hosts is over autoconfirm_max_hosts");
        assert!(plan.get("plan_token").is_some(), "{plan}");
    }

    #[test]
    fn a_token_authorises_the_plan_it_was_minted_for_and_nothing_else() {
        let deck = deck("binding");
        let payload = serde_json::json!({"command": ["echo", "hi"]});
        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let plan = deck
            .gate(gate_for("run", &three, &payload, None))
            .unwrap()
            .unwrap();
        let token = plan
            .get("plan_token")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned();

        // A different payload on the same hosts: refused, and the token is
        // spent either way — otherwise a caller could try variations until one
        // was accepted, which is the opposite of what one-shot is for.
        let other = serde_json::json!({"command": ["rm", "-rf", "/data"]});
        let error = deck
            .gate(gate_for("run", &three, &other, Some(&token)))
            .unwrap_err();
        assert!(
            format!("{error:?}").contains("minted for a different run"),
            "{error:?}"
        );
        let spent = deck
            .gate(gate_for("run", &three, &payload, Some(&token)))
            .unwrap_err();
        assert!(format!("{spent:?}").contains("token"), "{spent:?}");
    }

    #[test]
    fn a_token_minted_for_one_verb_does_not_open_another() {
        let deck = deck("scope");
        let payload = serde_json::json!({"command": ["echo", "hi"]});
        let three = vec!["queue1".to_owned(), "queue2".to_owned(), "edge".to_owned()];
        let token = deck
            .gate(gate_for("run", &three, &payload, None))
            .unwrap()
            .unwrap()
            .get("plan_token")
            .and_then(Value::as_str)
            .unwrap()
            .to_owned();
        let error = deck
            .gate(gate_for("sync", &three, &payload, Some(&token)))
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
            .gate(gate_for("run", &hosts, &payload, Some(&token)))
            .unwrap_err();
        // Not autoconfirmed on the strength of being small: a token that was
        // offered and is not valid is an answer about intent.
        assert!(format!("{error:?}").contains("token"), "{error:?}");
    }
}
