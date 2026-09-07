//! The MCP face: the same core the CLI drives, exposed as typed tools.
//!
//! Everything here is a thin adapter over [`spacedeck::jobs::JobClient`] and the
//! other core types; no behaviour is defined in this module that the CLI does
//! not also get. The safety rails live in [`crate::state`], shared with the HTTP
//! face, so the rule cannot drift between them.
//!
//! # The session tools, and what they are for
//!
//! `list_sessions` and `peek_session` were the two the MCP spec names that stayed absent
//! rather than stubbed. They are here now: the session adapter turned out not
//! to need the zellij upgrade it had been parked behind, because 0.42.1 already
//! answers `list-sessions` and `dump-screen` against a session that is not the
//! current one.
//!
//! Both are read-only and neither is behind the plan-then-confirm rail, which
//! is a deliberate line rather than an oversight: a peek cannot move the focus
//! of whoever is sitting at that machine and cannot send it a key. What it can
//! do is show an agent that somebody is already working on a host before it
//! asks for that host's GPUs.
//!
//! # `watch`, which is named in the MCP spec and is not here
//!
//! Absent rather than stubbed, and the reason is a real one rather than
//! unfinished work. Supervision is a property of a live client: the
//! thing that enforces `on_worker_exit` is a process watching the ranks, and
//! over `mcp --stdio` that process is this one — it ends when the conversation
//! does. A `watch` tool could return immediately having attached nothing, which
//! would be a lie, or block the tool call for the gang's lifetime, which is not
//! a shape a tool call has.
//!
//! What is here instead is honesty at the point of asking: `job_status` with a
//! `gang_id` reports `supervision: "unsupervised"`, because that is what a gang
//! launched from here is. `spacedeck watch <gang-id>` from a shell — inside a
//! session on an always-on host — is the thing that supervises one, and it is
//! the same core underneath.
//!
//! The gang lifecycle events 05 sketches (`gang_up`, `worker_exited`,
//! `gang_failed`) belong to that same missing subscription and are absent for
//! the same reason. A tool that exists and does nothing is worse for an agent
//! than one that is missing, because absence is discoverable and a lie is not.

use rmcp::handler::server::wrapper::{Json, Parameters};
use rmcp::model::{
    Implementation, ListResourceTemplatesResult, ListResourcesResult, PaginatedRequestParams,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult,
    ResourceContents, ServerCapabilities, ServerInfo, SubscribeRequestParams, SubscriptionFilter,
    UnsubscribeRequestParams,
};
use rmcp::{ErrorData, ServerHandler};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use spacedeck::audit::{AuditEntry, Face};
use spacedeck::contract::Summary;
use spacedeck::job::JobId;
use spacedeck::schedule::{self};

use crate::answers;
use crate::state::{FaceError, Spacedeck};

impl From<FaceError> for ErrorData {
    fn from(error: FaceError) -> Self {
        // The code travels in the error's `data`, which is the only field of a
        // JSON-RPC error an agent can read structurally.
        let data = Some(serde_json::json!({"code": error.code}));
        match error.kind {
            crate::state::FaceErrorKind::Refused => Self::invalid_params(error.message, data),
            crate::state::FaceErrorKind::Internal => Self::internal_error(error.message, data),
        }
    }
}

/// `hosts` for the read-only tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct HostsArgs {
    /// Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`.
    /// Defaults to every inventory host that is not tagged `no-exec`.
    pub hosts: Option<String>,
}

/// Arguments for `gpus_idle`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct GpusIdleArgs {
    /// Host-set expression. Defaults to `@all`.
    pub hosts: Option<String>,
    /// How far back to look, as a duration such as `30m`, `2h` or `1d`.
    /// Defaults to `1h`.
    pub window: Option<String>,
    /// The utilisation, in percent, a card must have stayed at or under for
    /// every sample in the window. Defaults to 5.
    pub threshold: Option<u32>,
}

/// Arguments for `doctor`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct DoctorArgs {
    /// Probe every host as well, which costs one connection each. Defaults to
    /// true; false reports this machine only.
    pub probe: Option<bool>,
}

/// Arguments for `ledger`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct LedgerArgs {
    /// How many days back to total. Defaults to 30.
    pub days: Option<u32>,
    /// What to total by: `manifest`, `actor` or `host`. Defaults to
    /// `manifest`.
    pub by: Option<String>,
}

/// Arguments for `free_slots`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct FreeSlotsArgs {
    /// Host-set expression. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Tags every candidate must carry, as bare names.
    pub require: Option<Vec<String>>,
    /// Mebibytes of memory a candidate must have available.
    ///
    /// A slot says how many jobs a host will take, not how much memory each
    /// one needs. A host with a free slot and 400 MiB left will accept a job
    /// and then have it OOM-killed, which spacedeck reports faithfully as a
    /// job that died — true, and not the answer that helps.
    pub min_free_mem_mb: Option<u64>,
}

/// Arguments for `job_status`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job from one manifest.
    pub manifest_id: Option<String>,
    /// Every rank of one gang, with its supervision state.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `list_sessions`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ListSessionsArgs {
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Include sessions that have already exited. Defaults to false.
    ///
    /// zellij keeps an exited session listed so it can be resurrected, and they
    /// accumulate: on the reference fleet 151 of 154 were dead. An agent asking
    /// "is somebody working here" is answered wrongly by those, and pays for
    /// them in context.
    pub include_exited: Option<bool>,
}

/// Arguments for `peek_session`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct PeekSessionArgs {
    /// The host the session is on.
    pub host: String,
    /// The session name, as `list_sessions` reported it.
    pub session: String,
    /// How many lines of the pane to return. Defaults to 200.
    pub lines: Option<u32>,
    /// Which multiplexer, when one name exists in both. Usually unnecessary.
    pub backend: Option<String>,
}

/// Arguments for `job_logs`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct JobLogsArgs {
    /// The job.
    pub job_id: String,
    /// Byte offset to read from. Pass back `next_offset` to pay only for new
    /// output.
    pub offset: Option<u64>,
    /// Most bytes to return.
    pub max_bytes: Option<u64>,
    /// Read the error stream instead of the output stream.
    pub stderr: Option<bool>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `run`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct RunArgs {
    /// Host-set expression.
    pub hosts: String,
    /// The command, as an argv array. Element zero is the program. Omit it
    /// when `script` carries the payload.
    #[serde(default)]
    pub command: Vec<String>,
    /// A shell script to run instead of a command: the body itself, not a
    /// path. It runs under `sh` with `set -e`, so the first failing line ends
    /// it and is the host's exit status. At most 65536 bytes. One of
    /// `command` and `script`, never both.
    pub script: Option<String>,
    /// Seconds before a host is given up on. Zero means no limit.
    pub timeout_secs: Option<u64>,
    /// Hosts to operate on at once. May lower the configured cap, never raise.
    pub max_concurrent: Option<usize>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `submit`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SubmitArgs {
    /// The manifest, as inline TOML.
    pub manifest: String,
    /// Run the queue to completion rather than placing what fits and returning.
    pub drain: Option<bool>,
    /// Required. Submitting twice with the same token submits once.
    pub idempotency_token: String,
    /// Host-set expression, overriding the manifest's own.
    pub hosts: Option<String>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `wake`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct WakeArgs {
    /// Host-set expression naming what to wake. Every host in it needs a
    /// `mac` in the inventory.
    pub hosts: String,
    /// A host set to send the packet from as well, for targets this machine
    /// has no broadcast route to — a tailnet carries none. Each relay needs
    /// `python3`.
    pub via: Option<String>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `replay`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ReplayArgs {
    /// The record's id, or enough of its start to name one record.
    pub record_id: String,
    /// Host-set expression to run it on instead of the one the record names.
    pub hosts: Option<String>,
    /// Required when the record is a `submit`: submitting twice with the same
    /// token submits once, and the token is the caller's to choose.
    pub idempotency_token: Option<String>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `job_cancel`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct JobCancelArgs {
    /// One job to stop. Give exactly one of this, `manifest_id` or `gang_id`.
    pub job_id: Option<String>,
    /// Every job of one manifest. A sweep is stopped as a unit.
    pub manifest_id: Option<String>,
    /// Every rank of one gang. Ranks are co-scheduled, so they stop together.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Seconds between `SIGTERM` and `SIGKILL`.
    pub grace_secs: Option<u32>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the sync tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `copy`: a push with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct CopyArgs {
    /// Host-set expression: where the files go.
    pub hosts: String,
    /// Local paths to send.
    pub sources: Vec<String>,
    /// The destination directory on each host.
    pub destination: String,
    /// Patterns to skip, as `rsync` spells them.
    pub exclude: Option<Vec<String>>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `fetch`: a pull with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct FetchArgs {
    /// Host-set expression: where the files come from.
    pub hosts: String,
    /// The path on each host.
    pub remote: String,
    /// Local destination. Put `{host}` in it to keep the hosts apart; a set of
    /// more than one host is refused without it.
    pub into: String,
    /// Patterns to skip, as `rsync` spells them.
    pub exclude: Option<Vec<String>>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `config_check`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ConfigCheckArgs {
    /// Host-set expression. Defaults to `@all`.
    pub hosts: Option<String>,
}

/// Arguments for `history`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct HistoryArgs {
    /// How many records to return. Defaults to 20, capped at 200.
    pub limit: Option<usize>,
    /// Only records naming this host among the ones an action reached.
    pub host: Option<String>,
    /// Only this verb.
    pub action: Option<String>,
    /// Include actions that were only planned. Off by default.
    pub plans: Option<bool>,
    /// Every actor, not only the one running this server. Off by default,
    /// as the CLI verb's `--all-actors` is.
    pub all_actors: Option<bool>,
}

/// Arguments for `plans_revoke`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct PlansRevokeArgs {
    /// The token to revoke.
    pub plan_token: String,
}

/// Arguments for `resume`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
pub struct ResumeArgs {
    /// The manifest's name, as its `[manifest] name` gives it.
    pub manifest_id: String,
    /// Host-set expression to search and place on. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Report what is left and place nothing.
    pub plan: Option<bool>,
    /// A token from a previous `resume` answer, to confirm it.
    pub plan_token: Option<String>,
}

#[rmcp::tool_router]
impl Spacedeck {
    /// Per-host reachability, load, memory, disk and GPU snapshot.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn fleet_status(
        &self,
        Parameters(args): Parameters<HostsArgs>,
    ) -> Result<Json<answers::FleetStatus>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let sampler = self.sampler();
        let samples = sampler
            .sample(
                self.transport(),
                &hosts,
                self.config().defaults.max_concurrent,
            )
            .await;
        // The trend series beside the sample, as `GET /api/v1/fleet` already
        // answers it: the operator's cockpit shows a host's last few points
        // and the agent's `fleet_status` did not, so the two faces described
        // the same fleet differently.
        Ok(Json(answers::FleetStatus {
            schema: answers::schema(),
            hosts: samples,
            trends: self.trends(&hosts),
        }))
    }

    /// The GPUs the telemetry ring saw idle for a whole window.
    ///
    /// What `gpus --idle` answers, from the same ring and the same rule: a
    /// card counts as idle only when every sample in the window is at or under
    /// the threshold, so one busy minute disqualifies it. A host the sweep
    /// could not reach contributes no samples and therefore no verdict — the
    /// `samples` count is what says whether a row rests on anything.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn gpus_idle(
        &self,
        Parameters(args): Parameters<GpusIdleArgs>,
    ) -> Result<Json<answers::GpusIdle>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let raw = args.window.as_deref().unwrap_or("1h");
        let window = spacedeck::inventory::parse_duration(raw).ok_or_else(|| {
            ErrorData::invalid_params(
                format!("could not read {raw:?} as a duration; try \"30m\", \"2h\" or \"90s\""),
                None,
            )
        })?;
        let threshold = args
            .threshold
            .unwrap_or(spacedeck::ring::DEFAULT_IDLE_THRESHOLD);
        let ring = spacedeck::ring::Ring::discover(self.config().defaults.ring_samples)
            .ok_or_else(|| {
                ErrorData::invalid_params(
                    "the telemetry ring is off (`defaults.ring_samples = 0`) or there is no \
                     state directory, so there is nothing to judge idleness from",
                    None,
                )
            })?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let report = spacedeck::ring::idle_over(
            &ring,
            &names,
            u64::try_from(window.as_millis()).unwrap_or(u64::MAX),
            threshold,
            spacedeck::ring::now_unix_ms(),
        );
        Ok(Json(answers::GpusIdle {
            schema: answers::schema(),
            window_s: window.as_secs(),
            idle_threshold_pct: threshold,
            results: report.hosts,
            // A damaged ring file makes every verdict above rest on less than
            // it says. The CLI says so on stderr; a tool has no stderr, so it
            // is a field.
            skipped_lines: report.skipped,
        }))
    }

    /// Why this machine cannot do what it is being asked to do.
    ///
    /// The same report `spacedeck doctor` prints, from the same checks: the
    /// state directory and whether `$HOME` is shared, the SSH agent, the
    /// audit trail, the counter, the ring, the ledger, the plan store, and —
    /// unless `probe` is false — every host as the first-contact probe
    /// measures it. An agent that is refused by a host should be able to ask
    /// why without a human reading a terminal.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn doctor(
        &self,
        Parameters(args): Parameters<DoctorArgs>,
    ) -> Result<Json<answers::Doctor>, ErrorData> {
        // This face's own first line: a server was handed its configuration,
        // so "where it came from" is not a path it can name.
        let mut checks = vec![spacedeck::doctor::Check::ok(
            "config",
            format!(
                "as given to this server: {} host(s), {} group(s), {} sync profile(s)",
                self.inventory().hosts().len(),
                self.config().groups.len(),
                self.config().sync.len()
            ),
        )];
        checks.extend(spacedeck::doctor::local_checks(Some(self.config())));
        if args.probe.unwrap_or(true) {
            let hosts = self.hosts("@all")?;
            checks.extend(
                spacedeck::doctor::host_checks(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent,
                )
                .await,
            );
        } else {
            checks.push(spacedeck::doctor::Check::ok(
                "hosts",
                "not probed (`probe: false`); `config_check` or `doctor` without it measures them",
            ));
        }
        let worst = spacedeck::doctor::worst(&checks);
        let counted =
            |want: spacedeck::doctor::Verdict| checks.iter().filter(|c| c.verdict == want).count();
        let summary = answers::VerdictCounts {
            ok: counted(spacedeck::doctor::Verdict::Ok),
            warn: counted(spacedeck::doctor::Verdict::Warn),
            fail: counted(spacedeck::doctor::Verdict::Fail),
        };
        Ok(Json(answers::Doctor {
            schema: answers::schema(),
            ok: worst == spacedeck::doctor::Verdict::Ok,
            worst,
            checks,
            summary,
        }))
    }

    /// Who ran what, where, and for how long, over the last few days.
    ///
    /// The totals `spacedeck ledger` prints, from the same file: the ledger is
    /// written by whichever client watched a job to its end, so it is
    /// a record of observed work rather than of every job ever placed.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn ledger(
        &self,
        Parameters(args): Parameters<LedgerArgs>,
    ) -> Result<Json<answers::LedgerAnswer>, ErrorData> {
        let by = match args.by.as_deref().unwrap_or("manifest") {
            "manifest" => spacedeck::ledger::By::Manifest,
            "actor" => spacedeck::ledger::By::Actor,
            "host" => spacedeck::ledger::By::Host,
            other => {
                return Err(ErrorData::invalid_params(
                    format!("{other:?} is not one of `manifest`, `actor` or `host`"),
                    None,
                ))
            }
        };
        let days = args.days.unwrap_or(spacedeck::ledger::DEFAULT_DAYS);
        let ledger = spacedeck::ledger::Ledger::discover().ok_or_else(|| {
            ErrorData::invalid_params(
                "no state directory: $HOME and $XDG_STATE_HOME are both unset, so there is no \
                 ledger to read",
                None,
            )
        })?;
        let read = ledger
            .read_counted(spacedeck::ring::now_unix_ms(), days)
            .map_err(|e| {
                ErrorData::internal_error(
                    format!("could not read {}: {e}", ledger.path().display()),
                    None,
                )
            })?;
        Ok(Json(answers::LedgerAnswer {
            schema: answers::schema(),
            days,
            by: args.by.as_deref().unwrap_or("manifest").to_owned(),
            totals: spacedeck::ledger::tally(&read.entries, by),
            jobs: read.entries.len(),
            skipped_lines: read.skipped,
        }))
    }

    /// Placement candidates: hosts and how many capacity slots each has free.
    ///
    /// Named for capacity rather than GPUs, so it answers a fleet with none.
    /// Occupancy is read from the hosts, not remembered here, so a
    /// second operator's jobs are visible.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn free_slots(
        &self,
        Parameters(args): Parameters<FreeSlotsArgs>,
    ) -> Result<Json<answers::FreeSlots>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let require = args.require.unwrap_or_default();
        let client = self.job_client();

        // Memory is only sampled when it was asked about. It is a second round
        // trip per host, and most callers want capacity rather than a full
        // telemetry sweep.
        let memory = if args.min_free_mem_mb.is_some() {
            let sampler = self.sampler();
            sampler
                .sample(
                    self.transport(),
                    &hosts,
                    self.config().defaults.max_concurrent,
                )
                .await
                .into_iter()
                .map(|s| (s.host.clone(), s.mem_available_kb))
                .collect()
        } else {
            std::collections::BTreeMap::new()
        };

        // Filtered first, then asked all at once. The filters are local — tags
        // come from the inventory and memory from the sweep above — so nothing
        // here needs a round trip to decide, and a host that survives them is a
        // host worth dialling in parallel with the others. Serially, an
        // unreachable machine cost its full `connect_timeout` before the next
        // was tried, which is the same arithmetic that made the CLI's
        // `status --free` take 3.0s where it now takes 1.24s.
        let eligible: Vec<&spacedeck::Host> = hosts
            .iter()
            .filter(|host| require.iter().all(|t| host.tags.iter().any(|h| h == t)))
            .filter(|host| {
                // A host that could not be asked is not a host that qualifies:
                // reporting it as a candidate on the strength of not knowing is
                // the kind of confident wrong answer this tool exists to avoid.
                args.min_free_mem_mb.is_none_or(|want_mb| {
                    let available_mb = memory
                        .get(&host.name)
                        .copied()
                        .flatten()
                        .map_or(0, |kb| kb / 1024);
                    available_mb >= want_mb
                })
            })
            .collect();

        let eligible: Vec<spacedeck::Host> = eligible.into_iter().cloned().collect();
        let read = spacedeck::ops::capacity(
            &client,
            &eligible,
            spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
        )
        .await;

        let mut candidates = Vec::new();
        for (host, capacity) in eligible.iter().zip(read) {
            match capacity.occupancy {
                Ok(occupancy) => candidates.push(answers::SlotCandidate::Free(answers::FreeHost {
                    host: host.name.clone(),
                    free: occupancy.free(),
                    capacity: occupancy.capacity,
                    tags: host.tags.clone(),
                    gpus: host.gpus,
                    mem_available_mb: memory
                        .get(&host.name)
                        .copied()
                        .flatten()
                        .map(|kb| kb / 1024),
                })),
                Err(error) => {
                    candidates.push(answers::SlotCandidate::Unreachable(
                        answers::UnreachableHost {
                            host: host.name.clone(),
                            unreachable: error.message,
                        },
                    ));
                }
            }
        }
        Ok(Json(answers::FreeSlots {
            schema: answers::schema(),
            candidates,
        }))
    }

    /// Terminal sessions per host: who is working where, and on what.
    ///
    /// Sessions are a person's interactive presence, not spacedeck jobs. This
    /// is how an agent answers "is somebody already on that machine" before
    /// asking for its GPUs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn list_sessions(
        &self,
        Parameters(args): Parameters<ListSessionsArgs>,
    ) -> Result<Json<answers::Sessions>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The sweep is the core's, fanned out there: asked one at a time, an
        // unreachable host put its whole `connect_timeout` in series with the
        // rest. What is left here is the filter this face offers and the
        // envelope it answers in.
        let sweep = spacedeck::ops::sessions(
            &client,
            &hosts,
            spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
        )
        .await;

        let include_exited = args.include_exited.unwrap_or(false);
        let sessions: Vec<answers::SessionRow> = sweep
            .sightings
            .iter()
            .filter(|sighting| include_exited || !sighting.session.exited)
            .map(|sighting| answers::SessionRow {
                host: sighting.host.clone(),
                backend: sighting.session.backend.as_str().to_owned(),
                name: sighting.session.name.clone(),
                created_unix: sighting.session.created_unix,
                attached: sighting.session.attached,
                windows: sighting.session.windows,
                exited: sighting.session.exited,
            })
            .collect();
        let summary = answers::SessionCounts {
            total: sessions.len(),
            // Named rather than silently dropped, so an agent that wanted them
            // knows they exist and which argument returns them.
            exited_hidden: if include_exited { 0 } else { sweep.exited },
            // A host that cannot be reached is counted rather than dropped:
            // "no sessions anywhere" and "I could not look at four machines"
            // mean different things to whoever asked.
            unreachable: sweep.unreachable,
        };
        Ok(Json(answers::Sessions {
            schema: answers::schema(),
            sessions,
            summary,
        }))
    }

    /// The text a session is currently showing, without attaching to it.
    ///
    /// Read-only in both backends, which is what makes it safe to hand an
    /// agent with no plan-then-confirm rail: it cannot move the focus of
    /// whoever is sitting at that machine, and it cannot send it a key.
    ///
    /// What comes back is the session's *focused pane*, not its whole layout —
    /// neither multiplexer offers a version-independent way to ask for one
    /// pane, and getting there by sending focus commands would stop this being
    /// read-only.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn peek_session(
        &self,
        Parameters(args): Parameters<PeekSessionArgs>,
    ) -> Result<Json<answers::Peek>, ErrorData> {
        let hosts = self.hosts(&args.host)?;
        let host = hosts.first().ok_or_else(|| {
            ErrorData::invalid_params(format!("{} matched no host", args.host), None)
        })?;
        let hint = match args.backend.as_deref() {
            None => None,
            Some(text) => Some(spacedeck::session::Backend::parse(text).ok_or_else(|| {
                ErrorData::invalid_params(format!("{text:?} is not a known backend"), None)
            })?),
        };

        let client = self.job_client();
        // Resolved by listing rather than by making the caller name a
        // multiplexer: an agent knows the session name it was told about.
        // Both halves are the core's, so all three faces resolve it the same
        // way and the pane is decoded once.
        let peek = spacedeck::ops::peek_session(
            &client,
            host,
            &args.session,
            hint,
            args.lines.unwrap_or(spacedeck::ops::DEFAULT_PEEK_LINES),
        )
        .await
        .map_err(|e| match e.kind {
            spacedeck::ops::FleetErrorKind::NotFound => ErrorData::invalid_params(e.message, None),
            _ => ErrorData::internal_error(e.message, None),
        })?;
        Ok(Json(answers::Peek {
            schema: answers::schema(),
            host: peek.host,
            session: peek.session,
            backend: peek.backend.as_str().to_owned(),
            text: peek.text,
        }))
    }

    /// Lifecycle state, placement, timing and `result_line` for jobs.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_status(
        &self,
        Parameters(args): Parameters<JobStatusArgs>,
    ) -> Result<Json<answers::JobStatus>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        if let Some(gang_id) = &args.gang_id {
            // The MCP spec asks for this and for "the supervision state" beside it. Ranks
            // are matched on the gang id the launch recorded, falling back to
            // the manifest name for a gang launched before that was written.
            let mut pending = Vec::with_capacity(hosts.len());
            for host in &hosts {
                pending.push(client.poll_scoped(host, &[], spacedeck::launch::PollScope::All));
            }
            let polled =
                spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                    .await;

            let mut ranks = Vec::new();
            for (host, result) in hosts.iter().zip(polled) {
                let Ok(report) = result else {
                    continue;
                };
                for observation in &report.jobs {
                    if observation.gang.as_deref() != Some(gang_id.as_str())
                        && observation.manifest.as_deref() != Some(gang_id.as_str())
                    {
                        continue;
                    }
                    let meta = client.meta(host, &observation.id).await.ok();
                    ranks.push(answers::RankRow {
                        host: host.name.clone(),
                        job_id: observation.id.clone(),
                        rank: meta.as_ref().and_then(|m| m.rank),
                        tag: observation.tag.clone(),
                        status: observation.reconcile(&report.boot_id).to_string(),
                    });
                }
            }
            ranks.sort_by_key(|r| r.rank);
            return Ok(Json(answers::JobStatus::Gang(answers::GangStatus {
                schema: answers::schema(),
                gang_id: gang_id.clone(),
                ranks,
                // Supervision is a property of a live client, not of the gang.
                // Nothing here is attached, so saying anything else
                // would be a promise this face cannot keep — a gang submitted
                // over `mcp --stdio` goes unsupervised when the conversation
                // ends, and `on_worker_exit` is not enforced.
                supervision: "unsupervised".to_owned(),
            })));
        }

        if let Some(manifest_id) = &args.manifest_id {
            let jobs = client
                .jobs_of_manifest(&hosts, manifest_id)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            return Ok(Json(answers::JobStatus::Manifest(
                answers::ManifestStatus {
                    schema: answers::schema(),
                    manifest_id: manifest_id.clone(),
                    jobs: jobs
                        .iter()
                        .map(|(host, meta, status)| answers::ManifestJobRow {
                            host: host.clone(),
                            job_id: meta.job_id.clone(),
                            tag: meta.tag.clone(),
                            axes: meta.axes.clone(),
                            status: status.to_string(),
                        })
                        .collect(),
                },
            )));
        }

        if let Some(raw) = &args.job_id {
            let id =
                JobId::parse(raw).map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
            let mut pending = Vec::with_capacity(hosts.len());
            for host in &hosts {
                pending.push(client.poll(host, std::slice::from_ref(&id)));
            }
            let polled =
                spacedeck::fanout::buffered(pending, spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY)
                    .await;

            for (host, result) in hosts.iter().zip(polled) {
                let Ok(report) = result else {
                    continue;
                };
                let Some(observation) = report.jobs.iter().find(|j| j.id == id) else {
                    continue;
                };
                let meta = client.meta(host, &id).await.ok();
                // The result line and the timings the supervisor wrote at exit.
                // This tool's own doc comment has always promised them, and the architecture
                // names this return alongside `job --json` as where the result
                // line is surfaced — it was surfaced in neither.
                let outcome = client.outcome(host, &id).await.unwrap_or_default();
                return Ok(Json(answers::JobStatus::One(Box::new(
                    answers::JobDetail {
                        schema: answers::schema(),
                        job_id: id.clone(),
                        host: host.name.clone(),
                        status: observation.reconcile(&report.boot_id).to_string(),
                        result_line: outcome.result_line,
                        started_at: outcome.started_at,
                        ended_at: outcome.ended_at,
                        meta,
                    },
                ))));
            }
            return Err(ErrorData::invalid_params(
                format!("no job {id} on any host in that set"),
                None,
            ));
        }

        // The core listing, like every other face (§15 S2). This branch asked
        // the hosts one at a time, so a fleet with nine machines down paid nine
        // connect timeouts in sequence before an agent got an answer — and it
        // returned them unsorted, where the CLI sorted by id. The retention
        // sweep travels with the listing, which is how an agent-only
        // operator collects finished job directories at all.
        let listing = spacedeck::listing::list_jobs(
            &client,
            &hosts,
            spacedeck::launch::PollScope::Active,
            spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
            spacedeck::listing::Retention::Days(self.config().defaults.job_retention_days),
        )
        .await;
        let active = listing
            .rows
            .iter()
            .map(|row| answers::ActiveJobRow {
                host: row.host.clone(),
                job_id: row.job_id.clone(),
                status: row.status.to_string(),
            })
            .collect();
        Ok(Json(answers::JobStatus::Active(answers::ActiveJobs {
            schema: answers::schema(),
            active,
        })))
    }

    /// A slice of one job's log, with the offset to ask for next.
    ///
    /// The offset is the whole point: an agent following a two-hour run pays
    /// for new bytes only. A slice that would end inside a multi-byte character
    /// holds the partial sequence back rather than returning a broken one.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn job_logs(
        &self,
        Parameters(args): Parameters<JobLogsArgs>,
    ) -> Result<Json<answers::JobLogs>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let id = JobId::parse(&args.job_id)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let client = self.job_client();
        let offset = args.offset.unwrap_or(0);
        let max_bytes = args.max_bytes.unwrap_or(64 * 1024).min(1024 * 1024);

        // The search is the core's, fanned out there and keeping the hosts'
        // order so the same host answers as before. Serially, an agent tailing
        // a log paid every switched-off machine's `connect_timeout` per poll.
        if let Some(found) = spacedeck::ops::locate_job(
            &client,
            &hosts,
            &id,
            spacedeck::fanout::DEFAULT_PROBE_CONCURRENCY,
        )
        .await
        {
            let host = found.host;
            let slice = client
                .log(host, &id, args.stderr.unwrap_or(false), offset, max_bytes)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            return Ok(Json(answers::JobLogs {
                schema: answers::schema(),
                job_id: id,
                host: host.name.clone(),
                text: slice.text().into_owned(),
                next_offset: slice.next_offset,
                size: slice.size,
                generation: slice.generation,
            }));
        }
        Err(ErrorData::invalid_params(
            format!("no job {id} on any host in that set"),
            None,
        ))
    }

    /// What a sync profile would transfer, without transferring it.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn sync_plan(
        &self,
        Parameters(args): Parameters<SyncArgs>,
    ) -> Result<Json<answers::SyncPlan>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(&expression)?;
        let mut planned = Vec::with_capacity(hosts.len());
        for host in &hosts {
            planned.push(
                profile
                    .transfer(&args.profile, &host.name, &host.addr, true)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        // `execute_all` decides for itself whether these can overlap: a pull
        // whose `into` has no `{host}` writes every machine into one directory,
        // and running those at once would interleave them.
        let outcomes =
            spacedeck::sync::execute_all(&planned, &[], self.config().defaults.max_concurrent)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut transfers = Vec::with_capacity(planned.len());
        for ((host, transfer), outcome) in hosts.iter().zip(&planned).zip(outcomes) {
            transfers.push(answers::PlannedTransfer {
                host: host.name.clone(),
                destination: transfer.destination.clone(),
                would_transfer: outcome.files_transferred(),
                argv: transfer.argv.clone(),
            });
        }
        Ok(Json(answers::SyncPlan {
            schema: answers::schema(),
            profile: args.profile.clone(),
            direction: profile.direction.to_string(),
            transfers,
        }))
    }

    /// Run one command across a host set and fold identical answers together.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    async fn run(
        &self,
        Parameters(args): Parameters<RunArgs>,
    ) -> Result<Json<answers::Gated<answers::Run>>, ErrorData> {
        let (script, recorded) = crate::state::run_payload(&args.command, args.script.as_deref())?;
        let hosts = self.exec_hosts(&args.hosts)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let summary = format!(
            "run {} on {} host(s): {}",
            spacedeck::render::sh_display(&recorded),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "run",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &args.hosts,
            argv: recorded.clone(),
            hosts: &names,
            payload: json!({"hosts": args.hosts, "command": args.command, "script": args.script}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let options = spacedeck::exec::RunOptions {
            // Lower, never raise: the configured cap is a ceiling that a tool
            // call may choose to stay under.
            max_concurrent: args
                .max_concurrent
                .unwrap_or(self.config().defaults.max_concurrent)
                .min(self.config().defaults.max_concurrent)
                .max(1),
            timeout: args
                .timeout_secs
                .map_or(self.config().defaults.command_timeout, |s| {
                    std::time::Duration::from_secs(s)
                }),
            ..spacedeck::exec::RunOptions::for_commands(&self.config().defaults)
        };
        let results = spacedeck::exec::run(
            self.transport(),
            &hosts,
            &script,
            &spacedeck::WireCommand::default(),
            &options,
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let summary_counts = Summary::of(&results);
        self.record(
            // This face has no working directory and forwards no environment:
            // a script arrives as a body rather than a path, so there is
            // nothing local to name. Said here rather than left out.
            &AuditEntry::for_run(spacedeck::audit::RunRecord {
                face: self.face(),
                on: &args.hosts,
                hosts: &names,
                argv: &recorded,
                cwd: None,
                env: &[],
                script: None,
                replay_of: None,
            })
            .summary(summary_counts),
        );
        // Folded, so ten identical Queue answers cost one string rather than
        // ten copies of it.
        let folds = spacedeck::contract::fold_results(&results);
        Ok(Json(answers::Gated::Done(answers::Run {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            folded: folded(&folds),
            summary: summary_counts,
        })))
    }

    /// Send local files to a host set, without a profile.
    ///
    /// The one-off half of `sync`: a model file to every Queue, where writing
    /// a `[sync.<name>]` block first would be ceremony. It builds the same
    /// profile type in memory and hands it to the same transfer, so the bytes
    /// move exactly as a written profile's would.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn copy(
        &self,
        Parameters(args): Parameters<CopyArgs>,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        let mut profile = spacedeck::sync::SyncProfile::copy(
            &args.hosts,
            args.sources.clone(),
            &args.destination,
        );
        profile.exclude = args.exclude.clone().unwrap_or_default();
        let mut argv = args.sources.clone();
        argv.push(args.destination.clone());
        self.transfer_once(
            "copy",
            &profile,
            &args.hosts,
            args.plan_token.as_deref(),
            argv,
            json!({
                "hosts": args.hosts,
                "sources": args.sources,
                "destination": args.destination,
                "exclude": args.exclude,
            }),
        )
        .await
    }

    /// Bring a path back from each host, without a profile.
    ///
    /// `{host}` in `into` is what keeps the hosts apart, and a set of more
    /// than one host without it is refused: the shape this is used for is
    /// `~/runs` from every machine, where the file names are the same on all
    /// of them and the last one would win.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn fetch(
        &self,
        Parameters(args): Parameters<FetchArgs>,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        let mut profile =
            spacedeck::sync::SyncProfile::fetch(&args.hosts, &args.remote, &args.into);
        profile.exclude = args.exclude.clone().unwrap_or_default();
        self.transfer_once(
            "fetch",
            &profile,
            &args.hosts,
            args.plan_token.as_deref(),
            vec![args.remote.clone(), args.into.clone()],
            json!({
                "hosts": args.hosts,
                "remote": args.remote,
                "into": args.into,
                "exclude": args.exclude,
            }),
        )
        .await
    }

    /// Wake hosts that are off, by wake-on-LAN.
    ///
    /// Every target needs a `mac` in the inventory, and a set containing one
    /// without is refused whole rather than half done. The packet is UDP to
    /// the broadcast address and is harmless where it cannot reach, so the
    /// local send is always attempted; `via` names peers to send it from as
    /// well, for a fleet this machine has no broadcast route to.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) async fn wake(
        &self,
        Parameters(args): Parameters<WakeArgs>,
    ) -> Result<Json<answers::Gated<answers::Wake>>, ErrorData> {
        let hosts = self.hosts(&args.hosts)?;
        let packets = spacedeck::wake::packets_for(&hosts)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        let summary = format!(
            "wake {} host(s): {}{}",
            names.len(),
            names.join(", "),
            args.via
                .as_deref()
                .map_or(String::new(), |via| format!(" (through {via})"))
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "wake",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &args.hosts,
            argv: args
                .via
                .iter()
                .flat_map(|v| ["--via".to_owned(), v.clone()])
                .collect(),
            hosts: &names,
            payload: json!({"hosts": args.hosts, "via": args.via}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let local = spacedeck::wake::send_locally(&packets);
        let relayed = match &args.via {
            Some(via) => {
                let peers = self.exec_hosts(via)?;
                let options = spacedeck::exec::RunOptions::for_contact(&self.config().defaults);
                spacedeck::wake::through_relays(self.transport(), &peers, &packets, &options)
                    .await
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?
            }
            None => Vec::new(),
        };

        self.record(
            &AuditEntry::new(self.face(), "wake")
                .on(&args.hosts)
                .hosts(names.clone())
                .argv(
                    args.via
                        .iter()
                        .flat_map(|v| ["--via".to_owned(), v.clone()]),
                ),
        );
        let relayed_summary = Summary::of(&relayed);
        Ok(Json(answers::Gated::Done(answers::Wake {
            schema: answers::schema(),
            // A packet sent is not a host awake: the answer says what was sent
            // and from where, and `fleet_status` says who came back.
            ok: args.via.is_none() || relayed.is_empty() || relayed_summary.ok > 0,
            sent: local
                .iter()
                .map(|(host, error)| answers::WakeSent {
                    host: host.clone(),
                    sent: error.is_none(),
                    error: error.clone(),
                })
                .collect(),
            relayed,
            summary: relayed_summary,
        })))
    }

    /// Run an earlier record again, exactly as it ran.
    ///
    /// The record is the plan: its host set, its command or script path, its
    /// working directory and its environment. Only `run` and `submit` records
    /// replay, and a `run` whose script arrived as a body over a face that
    /// does not keep bodies is refused by name rather than replayed as
    /// something else.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn replay(
        &self,
        Parameters(args): Parameters<ReplayArgs>,
    ) -> Result<Json<answers::Gated<answers::Replay>>, ErrorData> {
        let log = self.audit_log().ok_or_else(|| {
            ErrorData::invalid_params(
                "this server keeps no audit log, so there is no record to replay",
                None,
            )
        })?;
        // Every actor's records: a server is driven by agents that do not
        // share the operator's user name, and a record made through this face
        // must be replayable through it.
        let entry = spacedeck::audit::find_record(log, &args.record_id, "")
            .map_err(|e| ErrorData::invalid_params(e, None))?;
        let replay =
            spacedeck::audit::replay_of(&entry).map_err(|e| ErrorData::invalid_params(e, None))?;

        match replay {
            spacedeck::audit::Replay::Run {
                on,
                argv,
                cwd,
                env,
                script,
            } => {
                let expression = args.hosts.clone().unwrap_or(on);
                let Json(answer) = self
                    .replay_run(&args, &entry, &expression, &argv, cwd, &env, script)
                    .await?;
                Ok(Json(match answer {
                    answers::Gated::Plan(plan) => answers::Gated::Plan(plan),
                    answers::Gated::Done(run) => answers::Gated::Done(answers::Replay::Run(run)),
                }))
            }
            spacedeck::audit::Replay::Submit {
                on,
                manifest,
                digest,
            } => {
                let token = args.idempotency_token.clone().ok_or_else(|| {
                    ErrorData::invalid_params(
                        format!(
                            "record {} is a submit, and replaying it needs an \
                             `idempotency_token`: without one a retry after a timeout places the \
                             work twice",
                            entry.id
                        ),
                        None,
                    )
                })?;
                let text = std::fs::read_to_string(&manifest).map_err(|e| {
                    ErrorData::invalid_params(
                        format!("could not read {}: {e}", manifest.display()),
                        None,
                    )
                })?;
                if spacedeck::token::digest(&text) != digest {
                    return Err(ErrorData::invalid_params(
                        format!(
                            "{} has changed since record {} submitted it; submit it afresh \
                             rather than replaying a record of a different file",
                            manifest.display(),
                            entry.id
                        ),
                        None,
                    ));
                }
                let Json(answer) = self
                    .submit(Parameters(SubmitArgs {
                        manifest: text,
                        drain: Some(false),
                        idempotency_token: token,
                        hosts: args.hosts.clone().or(on),
                        plan_token: args.plan_token.clone(),
                    }))
                    .await?;
                Ok(Json(match answer {
                    answers::Gated::Plan(plan) => answers::Gated::Plan(plan),
                    answers::Gated::Done(submitted) => {
                        answers::Gated::Done(answers::Replay::Submit(Box::new(submitted)))
                    }
                }))
            }
        }
    }

    /// The half `copy` and `fetch` share: check, gate, transfer, record.
    ///
    /// A one-off goes through the same `execute_all` a named profile does, so
    /// there is one transfer implementation on this face as there is on the
    /// command line.
    async fn transfer_once(
        &self,
        verb: &'static str,
        profile: &spacedeck::sync::SyncProfile,
        expression: &str,
        plan_token: Option<&str>,
        argv: Vec<String>,
        payload: Value,
    ) -> Result<Json<answers::Gated<answers::Transfers>>, ErrorData> {
        profile
            .validate(verb)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        profile
            .check_one_destination_per_host(hosts.len())
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;

        let summary = format!(
            "{verb} ({}) across {} host(s): {}",
            profile.direction,
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: verb,
            token: plan_token,
            summary: &summary,
            on: expression,
            argv: argv.clone(),
            hosts: &names,
            payload,
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let mut transfers = Vec::with_capacity(hosts.len());
        for host in &hosts {
            transfers.push(
                profile
                    .transfer(verb, &host.name, &host.addr, false)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        let outcomes = spacedeck::sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent,
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut results = Vec::with_capacity(outcomes.len());
        for ((host, transfer), outcome) in hosts.iter().zip(&transfers).zip(outcomes) {
            results.push(answers::TransferResult {
                host: host.name.clone(),
                ok: outcome.ok(),
                exit: outcome.exit,
                files: outcome.files_transferred(),
                destination: transfer.destination.clone(),
            });
        }
        self.record(
            &AuditEntry::new(self.face(), verb)
                .on(expression)
                .hosts(names)
                .argv(argv),
        );
        Ok(Json(answers::Gated::Done(answers::Transfers {
            schema: answers::schema(),
            ok: results.iter().all(|row| row.ok),
            direction: profile.direction.to_string(),
            transfers: results,
        })))
    }

    /// The `run` half of a replay: the gate, the run, and a record that says
    /// which record it came from.
    ///
    /// Not `run`'s own body, because a replay carries a working directory and
    /// an environment that a `run` call over this face cannot: they came from
    /// wherever the original ran, and dropping them would replay something
    /// else.
    #[allow(clippy::too_many_arguments)]
    async fn replay_run(
        &self,
        args: &ReplayArgs,
        entry: &AuditEntry,
        expression: &str,
        command: &[String],
        cwd: Option<String>,
        env: &[String],
        script: Option<std::path::PathBuf>,
    ) -> Result<Json<answers::Gated<answers::ReplayRun>>, ErrorData> {
        let hosts = self.exec_hosts(expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();
        let script_argv;
        let mut rendered = if let Some(path) = &script {
            let body = std::fs::read_to_string(path).map_err(|e| {
                ErrorData::invalid_params(format!("could not read {}: {e}", path.display()), None)
            })?;
            script_argv = vec!["--script".to_owned(), path.display().to_string()];
            spacedeck::render::Script::from_body(body)
        } else {
            script_argv = command.to_vec();
            spacedeck::render::Script::new(command.to_vec())
        };
        if let Some(cwd) = &cwd {
            rendered = rendered.with_cwd(cwd);
        }
        // The record names the variables it carried, not their values: a
        // secret travels on stdin and is never written to the trail.
        // So a replay lifts them from *this* process's environment, and a name
        // that is not set here is refused rather than sent empty — the failure
        // a silently absent credential produces is minutes away from its cause.
        let missing = spacedeck::env::missing(env);
        if !missing.is_empty() {
            return Err(ErrorData::invalid_params(
                format!(
                    "record {} carried {}, which {} not set for this server, so a replay would \
                     run without {}",
                    entry.id,
                    missing.join(", "),
                    if missing.len() == 1 { "is" } else { "are" },
                    if missing.len() == 1 { "it" } else { "them" }
                ),
                None,
            ));
        }
        for (name, value) in spacedeck::env::lift(env) {
            rendered = rendered.with_secret_env(name, value);
        }
        let summary = format!(
            "replay {} on {} host(s): {}",
            entry.id,
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "replay",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: expression,
            argv: script_argv.clone(),
            hosts: &names,
            payload: json!({"record_id": entry.id, "hosts": expression}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let wire = spacedeck::WireCommand::default();
        let options = spacedeck::exec::RunOptions::for_commands(&self.config().defaults);
        let results = spacedeck::exec::run(self.transport(), &hosts, &rendered, &wire, &options)
            .await
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let summary_counts = Summary::of(&results);
        self.record(
            &AuditEntry::for_run(spacedeck::audit::RunRecord {
                face: self.face(),
                on: expression,
                hosts: &names,
                argv: &script_argv,
                cwd: cwd.as_deref(),
                env,
                script: script.as_ref().map(|p| p.display().to_string()).as_deref(),
                replay_of: Some(&entry.id),
            })
            .summary(summary_counts),
        );
        let folds = spacedeck::contract::fold_results(&results);
        Ok(Json(answers::Gated::Done(answers::ReplayRun {
            schema: answers::schema(),
            ok: summary_counts.failed == 0 && summary_counts.unreachable == 0,
            replay_of: entry.id.clone(),
            folded: folded(&folds),
            summary: summary_counts,
        })))
    }

    /// Queue a manifest's jobs onto the fleet.
    ///
    /// `idempotency_token` is required rather than optional: an agent that
    /// retries after a timeout is the ordinary case, and without a token the
    /// retry launches a second copy of work that is already running.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn submit(
        &self,
        Parameters(args): Parameters<SubmitArgs>,
    ) -> Result<Json<answers::Gated<answers::Submit>>, ErrorData> {
        // Read, override, expand, resolve — in core, so this face cannot
        // drift from the command line about where a manifest's jobs may land.
        // The candidate pool is the union of what every planned job can reach,
        // and `host_sets` is what confines each job to its own `on`.
        let prepared = schedule::prepare_submit(
            &args.manifest,
            args.hosts.as_deref(),
            None,
            &self.config().limits,
            &|on| self.exec_hosts(on).map_err(|e| e.to_string()),
        )
        .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let names: Vec<String> = prepared.hosts.iter().map(|h| h.name.clone()).collect();
        let expression = prepared.expression.clone();

        // The plan names the job set, not the placement: placement is
        // recomputed at drain time by design, and implying host-level approval
        // would be a promise this cannot keep.
        let summary = format!(
            "submit manifest {:?}: {} job(s), placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            prepared.manifest.manifest.name,
            prepared.planned.len(),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "submit",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &expression,
            argv: vec![args.manifest.clone()],
            hosts: &names,
            payload: json!({"manifest": args.manifest, "hosts": expression}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let drain_all = args.drain.unwrap_or(false);
        let client = self.job_client();
        let submitted = schedule::submit_manifest(
            &client,
            &prepared,
            &self.submit_options(Some(args.idempotency_token.clone()), drain_all),
            &schedule::Recorder::for_manifest(&prepared.manifest.manifest.name)
                .with_job_done(self.config().hooks.job_done.clone()),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let report = match submitted {
            schedule::Submitted::AlreadyDone { owner } => {
                return Ok(Json(answers::Gated::Done(answers::Submit::Already(
                    answers::AlreadySubmitted {
                        schema: answers::schema(),
                        ok: true,
                        idempotent: true,
                        manifest_id: owner,
                        note: "this idempotency token was already used; nothing was submitted"
                            .to_owned(),
                    },
                ))))
            }
            schedule::Submitted::Placed(placed) => placed.report,
        };

        self.record(
            &AuditEntry::new(self.face(), "submit")
                .on(&expression)
                .hosts(names)
                .argv([prepared.manifest.manifest.name.clone()]),
        );
        Ok(Json(answers::Gated::Done(answers::Submit::Placed(
            Box::new(answers::Submitted {
                schema: answers::schema(),
                // A failed job counts. This asked only whether everything was
                // *placed*, so a drain in which every job ran and every job
                // exited non-zero came back `ok: true` — while the CLI, over
                // the same core and the same report, called it a failure. Two
                // faces are allowed to say different things; they are not
                // allowed to disagree about whether the work succeeded.
                ok: report.failed() == 0 && report.unplaced.is_empty(),
                manifest_id: prepared.manifest.manifest.name.clone(),
                total: prepared.planned.len(),
                finished: report
                    .finished
                    .iter()
                    .map(|j| answers::FinishedJob {
                        job_id: j.id.clone(),
                        host: j.host.clone(),
                        tag: j.tag.clone(),
                        status: j.status.to_string(),
                    })
                    .collect(),
                running: running_jobs(&report.running),
                unplaced: unplaced_jobs(&report.unplaced),
                note: if drain_all {
                    "the queue was drained to completion"
                } else {
                    "only what fits now was placed; call submit again with drain=true, \
                     or use the CLI's resume, to run the rest"
                }
                .to_owned(),
            }),
        ))))
    }

    /// Whether each host can carry detached jobs, and what it is missing.
    ///
    /// The `config check` verb, which had no tool at all — so an agent could
    /// place work on a host and only then discover that it has no `setsid`, or
    /// push to one that has no `rsync`. Read-only, and it answers before a
    /// transfer rather than during one.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn config_check(
        &self,
        Parameters(args): Parameters<ConfigCheckArgs>,
    ) -> Result<Json<answers::ConfigCheck>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let reports = spacedeck::capability::probe_all(
            self.transport(),
            &hosts,
            self.config().defaults.max_concurrent,
        )
        .await;
        Ok(Json(answers::ConfigCheck {
            schema: answers::schema(),
            hosts: reports,
        }))
    }

    /// What was run against this fleet, newest first.
    ///
    /// Reads the audit log rather than a second store: every mutating action is
    /// already one line there, and the design guarantees no secret is, because values
    /// that must not be readable travel as channel data and never enter argv.
    /// The question it answers is "what did I run on that host yesterday",
    /// which an agent otherwise has no way to ask at all.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) fn history(
        &self,
        Parameters(args): Parameters<HistoryArgs>,
    ) -> Result<Json<answers::HistoryAnswer>, ErrorData> {
        let Some(log) = self.audit_log() else {
            return Ok(Json(answers::HistoryAnswer::None(answers::NoHistory {
                schema: answers::schema(),
                records: Vec::new(),
                note: "this server records no audit trail, so it has no history".to_owned(),
            })));
        };
        let plans = args.plans.unwrap_or(false);
        let limit = args.limit.unwrap_or(20).min(200);
        let actor = if args.all_actors.unwrap_or(false) {
            String::new()
        } else {
            std::env::var("USER").unwrap_or_default()
        };
        let records = log
            .read(limit, &|entry| {
                if !plans && entry.plan_only {
                    return false;
                }
                if !actor.is_empty() && entry.actor != actor {
                    return false;
                }
                if let Some(action) = &args.action {
                    if &entry.action != action {
                        return false;
                    }
                }
                if let Some(host) = &args.host {
                    if !entry.hosts.iter().any(|h| h == host) {
                        return false;
                    }
                }
                true
            })
            .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(Json(answers::HistoryAnswer::Records(answers::History {
            schema: answers::schema(),
            records,
        })))
    }

    /// The plan tokens this fleet has minted and not yet consumed.
    ///
    /// An agent that issued a plan and changed its mind had no way to see it,
    /// let alone withdraw it — so the token sat until it expired, still able to
    /// authorise the call.
    #[rmcp::tool(annotations(read_only_hint = true))]
    pub(crate) async fn plans_list(&self) -> Result<Json<answers::PlansList>, ErrorData> {
        // The scan reads and may delete every file in the store, on a state
        // root that allows to be a slow or networked `$HOME`. On the
        // async worker that is a stalled runtime thread rather than a slow
        // listing, and this face serves other calls from the same threads.
        let store = self.plans().clone();
        let pending =
            tokio::task::spawn_blocking(move || store.pending(spacedeck::plan::now_secs()))
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
        Ok(Json(answers::PlansList {
            schema: answers::schema(),
            plans: pending,
        }))
    }

    /// Withdraw a plan token before it is used or expires.
    ///
    /// Not destructive in the sense the annotation means: revoking a token
    /// removes an *authorisation*, so the failure mode is that something does
    /// not happen. That is the safe direction, and it is why this needs no gate
    /// of its own.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = false))]
    pub(crate) fn plans_revoke(
        &self,
        Parameters(args): Parameters<PlansRevokeArgs>,
    ) -> Json<answers::PlansRevoke> {
        // A missing token is not an error: an agent revoking something that
        // has already been used, revoked or expired has got the outcome it
        // wanted, and reporting a failure would invite a retry loop over a
        // token that will never exist again.
        let revoked = self.plans().revoke(&args.plan_token).is_ok();
        self.record(&AuditEntry::new(self.face(), "plans revoke").argv([args.plan_token.clone()]));
        Json(answers::PlansRevoke {
            schema: answers::schema(),
            ok: true,
            revoked,
            note: if revoked {
                "the token can no longer authorise anything"
            } else {
                "no such token; it was already used, revoked, or expired"
            }
            .to_owned(),
        })
    }

    /// Re-adopt a half-drained manifest and place what is left.
    ///
    /// The whole point, reachable from an agent: the manifest's text and
    /// every job it produced live on the targets, so this works from a process
    /// that has never seen the file. An agent whose session ended mid-drain had
    /// no way back before this — the jobs kept running, and nothing would ever
    /// place the rest of the queue.
    ///
    /// It places what fits and returns, rather than draining to completion. A
    /// tool call that blocked for the length of a sweep is not a tool an agent
    /// can use; poll `job_status`, and call this again for the rest.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn resume(
        &self,
        Parameters(args): Parameters<ResumeArgs>,
    ) -> Result<Json<answers::Gated<answers::ResumeAnswer>>, ErrorData> {
        let expression = args.hosts.clone().unwrap_or_else(|| "@all".to_owned());
        let search = self.exec_hosts(&expression)?;
        let client = self.job_client();

        // Find, parse, expand, subtract what already ran, resolve — in core.
        // `search` is where the stored manifest is looked for; the
        // candidates come from the manifest's own expression, narrowed by each
        // job's `on`, exactly as at submit.
        let found = schedule::find_resumption(
            &client,
            &search,
            &args.manifest_id,
            None,
            &self.config().limits,
            &|on| self.exec_hosts(on).map_err(|e| e.to_string()),
        )
        .await
        .map_err(|e| match e {
            schedule::ResumeError::NotStored { name } => ErrorData::invalid_params(
                format!(
                    "no stored manifest {name:?} on any host matching {expression}; submit it \
                     once and it becomes resumable"
                ),
                None,
            ),
            other => ErrorData::internal_error(other.to_string(), None),
        })?;

        if args.plan.unwrap_or(false) || found.remaining.is_empty() {
            return Ok(Json(answers::Gated::Done(answers::ResumeAnswer::Preview(
                answers::ResumePreview {
                    schema: answers::schema(),
                    ok: true,
                    manifest_id: args.manifest_id.clone(),
                    found_on: found.found_on.clone(),
                    total: found.planned.len(),
                    already_placed: found.existing.len(),
                    remaining: found.remaining.len(),
                    placed_now: 0,
                },
            ))));
        }

        let names: Vec<String> = found.hosts.iter().map(|h| h.name.clone()).collect();

        // Gated like `submit`, because it is a submit: this places work on
        // machines, and an agent that had a gated `submit` refused must not
        // find the same placement ungated one verb over.
        let summary = format!(
            "resume manifest {:?}: {} of {} job(s) left, placed among {} candidate host(s) ({}). \
             Placement is chosen at drain time, so this approves the job set rather \
             than a host assignment.",
            args.manifest_id,
            found.remaining.len(),
            found.planned.len(),
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "resume",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &expression,
            argv: vec![args.manifest_id.clone()],
            hosts: &names,
            payload: json!({"manifest_id": args.manifest_id, "hosts": expression}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        // Placed, not drained: an agent's call returns, and the queue is
        // picked up by the next `resume`.
        let report = schedule::resume_manifest(
            &client,
            &found,
            &self.submit_options(None, false),
            &schedule::Recorder::for_manifest(&found.manifest.manifest.name)
                .with_job_done(self.config().hooks.job_done.clone()),
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        self.record(
            &AuditEntry::new(self.face(), "resume")
                .on(&expression)
                .hosts(names)
                .argv([args.manifest_id.clone()]),
        );
        Ok(Json(answers::Gated::Done(answers::ResumeAnswer::Placed(
            Box::new(answers::Resume {
                schema: answers::schema(),
                ok: report.unplaced.is_empty(),
                manifest_id: args.manifest_id.clone(),
                found_on: found.found_on.clone(),
                total: found.planned.len(),
                already_placed: found.existing.len(),
                remaining: found.remaining.len(),
                running: running_jobs(&report.running),
                unplaced: unplaced_jobs(&report.unplaced),
                note: "what fitted now was placed; call resume again for the rest".to_owned(),
            }),
        ))))
    }

    /// Stop a job, killing its whole process group.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn job_cancel(
        &self,
        Parameters(args): Parameters<JobCancelArgs>,
    ) -> Result<Json<answers::Gated<answers::Cancel>>, ErrorData> {
        let hosts = self.hosts(args.hosts.as_deref().unwrap_or("@all"))?;
        let client = self.job_client();

        // The MCP spec specifies `job_id | manifest_id | gang_id`, and this face had only
        // the first — so an agent that submitted a fifty-point sweep could stop
        // it only one job at a time, while the CLI stopped it in one call. Two
        // faces over one core should not disagree about what a verb can name.
        let (targets, what) = self.resolve_cancel(&client, &hosts, &args).await?;
        if targets.is_empty() {
            return Err(ErrorData::invalid_params(
                format!("{what} matched no running job in that host set"),
                None,
            ));
        }

        let names: Vec<String> = targets
            .iter()
            .map(|(host, _)| host.name.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let summary = format!(
            "cancel {} job(s) for {what} on {}",
            targets.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "job_cancel",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: args.hosts.as_deref().unwrap_or("@all"),
            argv: vec![what.clone()],
            hosts: &names,
            payload: json!({
                "job_id": args.job_id,
                "manifest_id": args.manifest_id,
                "gang_id": args.gang_id,
                "jobs": targets.iter().map(|(h, id)| json!({
                    "host": h.name,
                    "job_id": id,
                })).collect::<Vec<_>>(),
            }),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let grace = args
            .grace_secs
            .unwrap_or(spacedeck::launch::DEFAULT_KILL_GRACE_SECS);
        let mut results = Vec::new();
        for (host, id) in &targets {
            let outcome = client
                .cancel(host, id, grace)
                .await
                .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;
            results.push(answers::CancelledJob {
                host: host.name.clone(),
                job_id: id.clone(),
                outcome: format!("{outcome:?}"),
            });
        }
        self.record(
            &AuditEntry::new(self.face(), "job_cancel")
                .hosts(names.clone())
                .argv([what.clone()]),
        );
        Ok(Json(answers::Gated::Done(answers::Cancel {
            schema: answers::schema(),
            // A cancel that matched nothing is refused above, so reaching here
            // means every named job was signalled. Said in a field rather than
            // left to be inferred, because that is what the other mutating
            // tools on this face do.
            ok: true,
            summary: answers::CancelCounts {
                total: results.len(),
            },
            cancelled: results,
        })))
    }

    /// Execute a named sync profile.
    #[rmcp::tool(annotations(read_only_hint = false, destructive_hint = true))]
    pub(crate) async fn sync(
        &self,
        Parameters(args): Parameters<SyncArgs>,
    ) -> Result<Json<answers::Gated<answers::Sync>>, ErrorData> {
        let profile = spacedeck::sync::lookup(&self.config().sync, &args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let expression = profile
            .host_set(&args.profile)
            .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?;
        let hosts = self.hosts(&expression)?;
        let names: Vec<String> = hosts.iter().map(|h| h.name.clone()).collect();

        let summary = format!(
            "sync profile {:?} ({}) across {} host(s): {}",
            args.profile,
            profile.direction,
            names.len(),
            names.join(", ")
        );
        if let Some(plan) = self.gate(&crate::state::Gate {
            face: self.face(),
            action: "sync",
            token: args.plan_token.as_deref(),
            summary: &summary,
            on: &args.profile,
            argv: vec![args.profile.clone()],
            hosts: &names,
            payload: json!({"profile": args.profile}),
        })? {
            return Ok(Json(answers::Gated::Plan(plan)));
        }

        let mut transfers = Vec::with_capacity(hosts.len());
        for host in &hosts {
            transfers.push(
                profile
                    .transfer(&args.profile, &host.name, &host.addr, false)
                    .map_err(|e| ErrorData::invalid_params(e.to_string(), None))?,
            );
        }
        let outcomes = spacedeck::sync::execute_all(
            &transfers,
            &profile.verify,
            self.config().defaults.max_concurrent,
        )
        .await
        .map_err(|e| ErrorData::internal_error(e.to_string(), None))?;

        let mut results = Vec::with_capacity(outcomes.len());
        for (host, outcome) in hosts.iter().zip(outcomes) {
            results.push(answers::SyncResult {
                host: host.name.clone(),
                ok: outcome.ok(),
                exit: outcome.exit,
                files: outcome.files_transferred(),
            });
        }
        self.record(
            &AuditEntry::new(self.face(), "sync")
                .on(&expression)
                .hosts(names)
                .argv([args.profile.clone()]),
        );
        let failed = results.iter().filter(|row| !row.ok).count();
        Ok(Json(answers::Gated::Done(answers::Sync {
            schema: answers::schema(),
            // The verdict, which this had only per host. An agent asking
            // whether a sync worked had to fold `results` itself, while the
            // same profile over the CLI answered in one field — and `run` and
            // `submit` on this very face answer in one field too.
            ok: failed == 0,
            profile: args.profile.clone(),
            direction: profile.direction.to_string(),
            summary: answers::SyncCounts {
                total: results.len(),
                ok: results.len() - failed,
                failed,
            },
            results,
        })))
    }
}

/// Which of a listener's tokens authorised this request, if either.
///
/// The HTTP face puts the [`crate::state::Grant`] in the request's extensions
/// and rmcp carries the request's parts into the tool call's context, so this
/// reads the same decision the middleware already made rather than comparing
/// a token a second time. Over stdio there is no listener and no token: the
/// answer is `None`, which means every tool.
#[cfg(feature = "http")]
fn grant_of(
    context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Option<crate::state::Grant> {
    context
        .extensions
        .get::<axum::http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<crate::state::Grant>().copied())
}

/// Without the HTTP face there is no listener, so there is no token.
#[cfg(not(feature = "http"))]
#[allow(clippy::needless_pass_by_value)]
fn grant_of(
    _context: &rmcp::service::RequestContext<rmcp::RoleServer>,
) -> Option<crate::state::Grant> {
    None
}

/// Whether a tool declares itself read-only.
///
/// Absent annotations mean mutating, as the reference page's own rule does: an
/// unannotated tool is one nobody has classified.
fn tool_is_read_only(name: &str) -> bool {
    tool_manifest()
        .iter()
        .find(|tool| tool.name == name)
        .and_then(|tool| tool.annotations.as_ref())
        .and_then(|annotations| annotations.read_only_hint)
        .unwrap_or(false)
}

/// The running jobs of a placement report, as the answer type carries them.
fn running_jobs(running: &[spacedeck::schedule::JobOutcome]) -> Vec<answers::RunningJob> {
    running
        .iter()
        .map(|j| answers::RunningJob {
            job_id: j.id.clone(),
            host: j.host.clone(),
            tag: j.tag.clone(),
        })
        .collect()
}

/// The matrix points nothing could take.
fn unplaced_jobs(unplaced: &[(usize, String)]) -> Vec<answers::UnplacedJob> {
    unplaced
        .iter()
        .map(|(index, reason)| answers::UnplacedJob {
            index: *index,
            reason: reason.clone(),
        })
        .collect()
}

/// The folded answers, as the answer type carries them.
///
/// `Fold` keeps the hosts as a list and renders them as a rangeset on demand;
/// the answer carries the rendered form, because that is what a reader wants
/// and what this face has always sent.
fn folded(folds: &[spacedeck::contract::Fold]) -> Vec<answers::Fold> {
    folds
        .iter()
        .map(|fold| answers::Fold {
            hosts: fold.label(),
            exit: fold.exit,
            stdout: fold.output.clone(),
        })
        .collect()
}

/// Every prompt this face advertises, without starting a server.
pub use crate::prompts::prompt_manifest;
/// Every resource this face advertises, without starting a server.
pub use crate::resources::resource_manifest;
/// Every resource template this face advertises.
pub use crate::resources::template_manifest;
/// The URI of the schema resource.
pub use crate::resources::SCHEMA_URI as SCHEMA_RESOURCE_URI;

/// Every tool this face advertises, without starting a server or touching a
/// fleet.
///
/// The point is that a reference page can be generated from the same router the
/// server answers `tools/list` from, rather than from a list somebody keeps up
/// to date by hand.
#[must_use]
pub fn tool_manifest() -> Vec<rmcp::model::Tool> {
    Spacedeck::tool_router().list_all()
}

// The macro generates an `async fn` that dispatches without awaiting when the
// router answers from its own table, which is what `get_info` does.
#[allow(
    unknown_lints,
    clippy::unused_async_trait_impl,
    reason = "generated by rmcp's tool_handler; the lint postdates the pinned MSRV"
)]
#[rmcp::tool_handler]
#[allow(deprecated)]
impl ServerHandler for Spacedeck {
    // Written out rather than generated, so that every tool call passes one
    // place on its way to the router: the read-path counter sees the tool's
    // name here and nowhere else, and a tool added later is counted without
    // anyone remembering to. The body is what the macro would have written.
    async fn call_tool(
        &self,
        request: rmcp::model::CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::CallToolResponse, ErrorData> {
        let router = Self::tool_router();
        // Only a name the router knows is counted. The name is the client's
        // text, and the counter's file is line-oriented: a client that named
        // a tool with a newline in it would otherwise write a line of its own
        // choosing into a file the operator reads back. Nothing decides
        // anything on that file, but it should not be writable by the far
        // end of a socket either.
        if router.get(&request.name).is_some() {
            self.note_usage(Face::Mcp, &request.name);
        }
        // Which token authorised this call, when it arrived over a listener
        // that has two. Read from the request rather than from a
        // task-local: the streamable-HTTP service runs a tool call on a task
        // of its own, so anything scoped around the middleware is gone by the
        // time the tool runs — and a rail that silently stopped applying is
        // the failure mode this whole check exists to prevent.
        let grant = grant_of(&context);
        // The read-only token opens the tools that declare themselves
        // read-only and no others. Checked here, once, rather than in twenty
        // tool bodies: a tool added later is covered by the annotation it
        // already has to carry, and a tool with no annotation is treated as
        // mutating — an unclassified tool called read-only is the wrong way to
        // be wrong. A call that arrives over a listener with no grant at all
        // is refused for the same reason: the decision was made and did not
        // reach here, and a lost authorisation is not a full one.
        if !self.may_mutate_with(grant) && !tool_is_read_only(&request.name) {
            return Err(ErrorData::invalid_params(
                format!(
                    "{} changes something on the fleet, and this is the read-only token; it \
                     opens the tools that only read",
                    request.name
                ),
                Some(serde_json::json!({"code": "refused"})),
            ));
        }
        // What the client declared when it connected, in scope for the
        // audit record of whatever this call does (§12 A0).
        let client = context.peer.peer_info().map(|info| client_record(&info));
        let tcc = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        // Both: this crate's `CLIENT`, which tool bodies read, and the core's
        // `ACTOR`, which is what `AuditLog::append` stamps every record with
        // whatever face wrote it (§15 S4).
        let call = spacedeck::audit::ACTOR.scope(
            client.clone(),
            crate::state::CLIENT.scope(client, router.call(tcc)),
        );
        match grant {
            // In scope so the record says which token acted, stamped in the
            // one place records are written.
            Some(grant) => crate::state::GRANT.scope(grant, call).await,
            None => call.await,
        }
    }

    // The prompts. A client that turns them into typed commands — Claude
    // Code does — is the only reason this primitive is here: it is where the
    // *order* of a fleet investigation is written down, which no tool
    // description has a place for.
    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::ListPromptsResult, ErrorData> {
        Ok(rmcp::model::ListPromptsResult::with_all_items(
            crate::prompts::prompt_manifest(),
        ))
    }

    async fn get_prompt(
        &self,
        request: rmcp::model::GetPromptRequestParams,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::GetPromptResponse, ErrorData> {
        // Counted as `resources/read` is: the point of the counter is to say
        // which parts of this face anyone actually uses, and a prompt nobody
        // types is a paragraph to delete rather than to maintain.
        self.note_usage(Face::Mcp, "prompt");
        Ok(crate::prompts::render(&request.name, request.arguments.as_ref())?.into())
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        // The catalogue changes only when the binary does (SEP-2549), and it
        // names the fleet's resources, so it is the client's to cache and
        // nobody else's.
        Ok(ListResourcesResult::with_all_items(resource_manifest())
            .with_ttl_ms(crate::resources::freshness(
                crate::resources::SCHEMA_URI,
                self.config().defaults.sampler_ttl,
            ))
            .with_cache_scope(crate::resources::CACHE_SCOPE))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        Ok(
            ListResourceTemplatesResult::with_all_items(template_manifest())
                .with_ttl_ms(crate::resources::freshness(
                    crate::resources::SCHEMA_URI,
                    self.config().defaults.sampler_ttl,
                ))
                .with_cache_scope(crate::resources::CACHE_SCOPE),
        )
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        self.note_usage(Face::Mcp, "resource");
        let (text, mime) = self.read_resource_text(&request.uri).await?;
        // How long this answer may be treated as fresh, and by whom
        // (SEP-2549): the sampler's own window for the fleet, the watcher's
        // cadence for the jobs and a log, and the client alone in every case,
        // because each of these names hosts.
        let ttl_ms = crate::resources::freshness(&request.uri, self.config().defaults.sampler_ttl);
        Ok(
            ReadResourceResult::new(vec![ResourceContents::TextResourceContents {
                uri: request.uri,
                mime_type: Some(mime.to_owned()),
                text,
                meta: None,
            }])
            .with_ttl_ms(ttl_ms)
            .with_cache_scope(crate::resources::CACHE_SCOPE)
            .into(),
        )
    }

    // The legacy pair, for a client that does not speak 2026-07-28. Both
    // drive the same watcher `listen` does; the difference is who carries the
    // notification.
    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<(), ErrorData> {
        if !crate::resources::is_known(&request.uri) {
            return Err(ErrorData::resource_not_found(
                format!("no resource at {}", request.uri),
                None,
            ));
        }
        let key = session_key(&context);
        let deck = self.clone();
        let peer = context.peer.clone();
        let uri = request.uri.clone();
        let handle = tokio::spawn(async move {
            let mut watch = crate::resources::Watch::over(vec![uri]);
            loop {
                tokio::time::sleep(crate::resources::WATCH_INTERVAL).await;
                for changed in watch.tick(&deck).await {
                    let param = rmcp::model::ResourceUpdatedNotificationParam::new(changed);
                    if peer.notify_resource_updated(param).await.is_err() {
                        return;
                    }
                }
            }
        });
        self.add_watcher(key, request.uri, handle);
        Ok(())
    }

    async fn unsubscribe(
        &self,
        request: UnsubscribeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<(), ErrorData> {
        self.remove_watcher(session_key(&context), &request.uri);
        Ok(())
    }

    fn accepted_subscription_filter(
        &self,
        requested: &SubscriptionFilter,
    ) -> Option<SubscriptionFilter> {
        let uris: Vec<String> = requested
            .resource_subscriptions
            .clone()
            .unwrap_or_default()
            .into_iter()
            .filter(|u| crate::resources::is_known(u))
            .collect();
        Some(
            SubscriptionFilter::builder()
                .resource_subscriptions(uris)
                .build(),
        )
    }

    async fn listen(&self, context: rmcp::service::SubscriptionContext) -> Result<(), ErrorData> {
        let uris = context
            .accepted()
            .resource_subscriptions
            .clone()
            .unwrap_or_default();
        let mut watch = crate::resources::Watch::over(uris);
        loop {
            tokio::select! {
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(crate::resources::WATCH_INTERVAL) => {}
            }
            for changed in watch.tick(self).await {
                if context
                    .sink()
                    .notify_resource_updated(changed)
                    .await
                    .is_err()
                {
                    return Ok(());
                }
            }
        }
    }

    fn get_info(&self) -> ServerInfo {
        let mut identity = Implementation::from_build_env();
        "spacedeck".clone_into(&mut identity.name);
        spacedeck::VERSION.clone_into(&mut identity.version);
        let mut info = ServerInfo::default();
        info.protocol_version = ProtocolVersion::LATEST;
        info.capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_prompts()
            .enable_resources()
            .enable_resources_subscribe()
            .build();
        info.server_info = identity;
        info.instructions = Some(
            "Command deck for a personal compute fleet.\n\n\
                 Mutating tools (run, submit, resume, job_cancel, sync) answer with a plan and a \
                 one-shot plan_token instead of acting, whenever they would touch more \
                 hosts than the configured autoconfirm limit. Read the summary, then call \
                 the same tool again with plan_token to execute. A token is valid for one \
                 call, for one verb, and expires.\n\n\
                 submit requires an idempotency_token: a retry with the same one returns \
                 the original submission rather than launching the work twice.\n\n\
                 job_logs takes an offset and returns next_offset — pass it back to read \
                 only what is new, rather than re-reading a growing log.\n\n\
                 Hosts outside the configured inventory are refused. There is no override."
                .to_owned(),
        );
        info
    }
}

/// One connection's key for its watchers: the peer's own initialise record,
/// which every request of a session shares and no other session does.
fn session_key(context: &rmcp::service::RequestContext<rmcp::RoleServer>) -> usize {
    context
        .peer
        .peer_info()
        .map_or(0, |info| std::sync::Arc::as_ptr(&info) as usize)
}

/// The audit record's view of a connected client.
///
/// The protocol is what the two sides settled on: the client's own version
/// when this server knows it, and the server's latest otherwise, which is the
/// negotiation `rmcp` performs at `initialize`.
fn client_record(info: &rmcp::model::InitializeRequestParams) -> spacedeck::audit::ClientRecord {
    let known = ProtocolVersion::KNOWN_VERSIONS.contains(&info.protocol_version);
    let protocol = if known {
        info.protocol_version.clone()
    } else {
        ProtocolVersion::LATEST
    };
    let mut extensions: Vec<String> = info
        .capabilities
        .extensions
        .as_ref()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    extensions.sort();
    spacedeck::audit::ClientRecord {
        name: info.client_info.name.clone(),
        version: info.client_info.version.clone(),
        protocol: protocol.to_string(),
        extensions,
        capabilities: declared_capabilities(&info.capabilities),
    }
}

/// What a client said it can be asked to do, as a sorted list of names.
///
/// Only the capabilities a server can act on are listed, and each is named as
/// the wire names it, dotted where the capability has a shape beneath it:
/// `elicitation.form` is the one the plan gate needs to have seen before it
/// can become a dialog rather than a convention. `experimental` is not
/// listed — it carries whatever a client wants and has no agreed meaning — and
/// neither are the extensions, which have a field of their own.
fn declared_capabilities(capabilities: &rmcp::model::ClientCapabilities) -> Vec<String> {
    let mut declared = Vec::new();
    if let Some(elicitation) = &capabilities.elicitation {
        declared.push("elicitation".to_owned());
        if elicitation.form.is_some() {
            declared.push("elicitation.form".to_owned());
        }
        if elicitation.url.is_some() {
            declared.push("elicitation.url".to_owned());
        }
    }
    if capabilities.roots.is_some() {
        declared.push("roots".to_owned());
    }
    if capabilities.sampling.is_some() {
        declared.push("sampling".to_owned());
    }
    declared.sort();
    declared
}

/// Serves over stdio until the client disconnects.
///
/// # Errors
///
/// Propagates transport failures from the MCP layer.
pub async fn serve_stdio(server: Spacedeck) -> Result<(), Box<dyn std::error::Error>> {
    use rmcp::ServiceExt;

    let service = server
        .serve((tokio::io::stdin(), tokio::io::stdout()))
        .await?;
    service.waiting().await?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{client_record, declared_capabilities, tool_is_read_only, tool_manifest};

    /// Every tool the read-only token may call.
    ///
    /// Written down rather than derived, because deriving it from the same
    /// annotation the rail reads would assert nothing. A tool added without an
    /// annotation is treated as mutating and fails this list loudly, which is
    /// the safe direction; a *mutating* tool that gains `read_only_hint` by
    /// copy-paste is the failure this exists to catch.
    const READ_ONLY: &[&str] = &[
        "config_check",
        "doctor",
        "fleet_status",
        "free_slots",
        "gpus_idle",
        "history",
        "job_logs",
        "job_status",
        "ledger",
        "list_sessions",
        "peek_session",
        "plans_list",
        "sync_plan",
    ];

    #[test]
    fn the_read_only_rail_opens_exactly_the_tools_that_only_read() {
        let mut open: Vec<String> = tool_manifest()
            .iter()
            .map(|tool| tool.name.to_string())
            .filter(|name| tool_is_read_only(name))
            .collect();
        open.sort();
        assert_eq!(open, READ_ONLY);
    }

    #[test]
    fn a_tool_nobody_has_heard_of_is_not_read_only() {
        // The rail asks this question of whatever name arrived on the wire.
        // An unknown tool must fall on the mutating side: the call fails
        // either way, and failing as "not for this token" is the honest order
        // to fail in.
        assert!(!tool_is_read_only("rm_minus_rf"));
        assert!(!tool_is_read_only(""));
    }

    #[test]
    fn a_client_that_declares_nothing_declares_nothing() {
        let capabilities = rmcp::model::ClientCapabilities::default();
        assert!(declared_capabilities(&capabilities).is_empty());
    }

    #[test]
    fn the_capabilities_a_client_declares_are_named_the_way_the_wire_names_them() {
        // Built from the wire's own JSON rather than from a struct literal:
        // these types are `non_exhaustive`, and a test that goes through the
        // deserializer is testing what a client actually sends.
        let capabilities: rmcp::model::ClientCapabilities = serde_json::from_value(
            serde_json::json!({"elicitation": {"form": {}}, "roots": {"listChanged": false}}),
        )
        .expect("the wire shape of a client's capabilities");
        // Sorted, dotted where the capability has a shape beneath it, and
        // `sampling` absent because it was not offered. the plan-gate dialog
        // turns on `elicitation.form` being visible here.
        assert_eq!(
            declared_capabilities(&capabilities),
            ["elicitation", "elicitation.form", "roots"]
        );
    }

    #[test]
    fn a_client_speaking_a_protocol_this_server_does_not_know_is_recorded_as_the_latest() {
        // The trail must not carry a version string the client invented: what
        // was negotiated is what rmcp will speak, which is the latest known.
        let latest = rmcp::model::ProtocolVersion::LATEST.to_string();
        let info: rmcp::model::InitializeRequestParams =
            serde_json::from_value(serde_json::json!({
                "protocolVersion": latest,
                "capabilities": {},
                "clientInfo": {"name": "a-client", "version": "9.9.9"},
            }))
            .expect("the wire shape of an initialize request");
        let known = client_record(&info);
        assert_eq!(known.name, "a-client");
        assert_eq!(known.version, "9.9.9");
        assert_eq!(known.protocol, latest);

        let invented: rmcp::model::InitializeRequestParams =
            serde_json::from_value(serde_json::json!({
                "protocolVersion": "1999-01-01",
                "capabilities": {},
                "clientInfo": {"name": "a-client", "version": "9.9.9"},
            }))
            .expect("a client may send any string here");
        assert_eq!(client_record(&invented).protocol, latest);
    }
}
