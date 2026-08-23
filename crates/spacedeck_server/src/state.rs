//! State shared by every face: the inventory, the transport, the plan store and
//! the audit log.
//!
//! Both the MCP face and the HTTP API are adapters over this. Keeping the
//! safety rails here rather than in either face is what stops the two drifting
//! apart — an allowlist enforced in one and forgotten in the other is worse
//! than no allowlist, because it reads as a guarantee.

use std::sync::Arc;

use serde_json::{json, Value};
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::hostset::Allowlist;
use spacedeck::plan::{self, PlanStore};
use spacedeck::ssh::SshTransport;
use spacedeck::{Config, Host, HostSet, Inventory};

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

impl Spacedeck {
    /// Builds a server over an inventory and a transport.
    #[must_use]
    pub fn new(
        config: Config,
        inventory: Inventory,
        transport: SshTransport,
        plans: PlanStore,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                config,
                inventory,
                transport,
                plans,
                audit: AuditLog::discover(),
            }),
        }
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
        if let Some(log) = &self.inner.audit {
            let _ = log.append(entry);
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
    pub fn gate(
        &self,
        action: &str,
        token: Option<&String>,
        summary: &str,
        hosts: &[String],
        payload: Value,
    ) -> Result<Option<Value>, FaceError> {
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
                &AuditEntry::new(Face::Mcp, action)
                    .hosts(plan.hosts.clone())
                    .argv([format!("plan_token={token}")]),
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
        self.record(
            &AuditEntry::new(Face::Mcp, action)
                .hosts(hosts.to_vec())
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
