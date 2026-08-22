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

/// What the cockpit can ask of a fleet.
///
/// Deliberately small. Anything a view needs that is not here is a sign the
/// view is about to grow logic that belongs in the core.
pub trait FleetOps: Threadsafe {
    /// A telemetry snapshot of every host.
    fn fleet(&self) -> OpsFuture<'_, Result<Vec<HostSample>, String>>;

    /// Every job the fleet knows about.
    fn jobs(&self) -> OpsFuture<'_, Result<Vec<JobRow>, String>>;

    /// A slice of one job's log.
    fn logs<'a>(&'a self, job: &'a str, offset: u64) -> OpsFuture<'a, Result<LogChunk, String>>;

    /// The configured sync profiles.
    fn sync_profiles(&self) -> Vec<SyncRow>;

    /// A fan-out, folded.
    fn run<'a>(
        &'a self,
        host_set: &'a str,
        command: &'a [String],
    ) -> OpsFuture<'a, Result<Vec<RunRow>, String>>;

    /// Stop a job.
    fn cancel<'a>(&'a self, job: &'a str) -> OpsFuture<'a, Result<String, String>>;
}

/// A [`FleetOps`] that answers from canned data.
///
/// Not only a test double: it is how the view layer is developed and reviewed
/// without a fleet, and how a reader of these tests can see exactly what a
/// screen looks like for a given state.
#[derive(Debug, Default, Clone)]
pub struct CannedOps {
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

    fn jobs(&self) -> OpsFuture<'_, Result<Vec<JobRow>, String>> {
        Box::pin(async move {
            match &self.failure {
                Some(message) => Err(message.clone()),
                None => Ok(self.jobs.clone()),
            }
        })
    }

    fn logs<'a>(&'a self, job: &'a str, offset: u64) -> OpsFuture<'a, Result<LogChunk, String>> {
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

    fn run<'a>(
        &'a self,
        _host_set: &'a str,
        _command: &'a [String],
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
    use std::sync::Arc;

    use spacedeck::hostset::Allowlist;
    use spacedeck::jobs::JobClient;
    use spacedeck::ssh::SshTransport;
    use spacedeck::telemetry::Sampler;
    use spacedeck::{Config, Host, HostSet, Inventory};

    use super::{FleetOps, JobRow, LogChunk, OpsFuture, RunRow, SyncRow};

    /// The direct-SSH data source.
    pub struct NativeOps {
        config: Config,
        inventory: Inventory,
        transport: Arc<SshTransport>,
        hosts: Vec<Host>,
        sampler: Sampler,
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
            let sampler = Sampler::new(config.defaults.sampler_ttl);
            Ok(Self {
                config,
                inventory,
                transport: Arc::new(transport),
                hosts,
                sampler,
            })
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

        fn jobs(&self) -> OpsFuture<'_, Result<Vec<JobRow>, String>> {
            Box::pin(async move {
                let client = JobClient::new(self.transport.as_ref());
                let mut rows = Vec::new();
                for host in &self.hosts {
                    // An unreachable host contributes nothing rather than
                    // failing the whole view: a cockpit that goes blank because
                    // one machine rebooted is worse than one with a gap.
                    let Ok(report) = client.poll(host, &[]).await else {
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
                Ok(rows)
            })
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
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
                        .log(host, &id, false, offset, 64 * 1024)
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
        ) -> OpsFuture<'a, Result<Vec<RunRow>, String>> {
            Box::pin(async move {
                let set = HostSet::resolve(host_set, &self.inventory, Allowlist::Enforced)
                    .map_err(|e| e.to_string())?;
                // The two rails the other faces apply, which this one did not.
                // A fan-out typed into the Run view reaches the same fleet as
                // one typed at a shell, so "the cockpit is a view" is not a
                // reason for it to have a different blast radius.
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
                if let Some(refusal) = spacedeck::inventory::no_exec_refusal(&hosts) {
                    return Err(refusal);
                }
                let script = spacedeck::Script::new(command.to_vec());
                let results = spacedeck::exec::run(
                    self.transport.as_ref(),
                    &hosts,
                    &script,
                    &spacedeck::WireCommand::default(),
                    &spacedeck::exec::RunOptions {
                        max_concurrent: self.config.defaults.max_concurrent,
                        ..spacedeck::exec::RunOptions::default()
                    },
                )
                .await
                .map_err(|e| e.to_string())?;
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
                    return Ok(format!("{job} on {}: {outcome:?}", host.name));
                }
                Err(format!("no job {job} on any host"))
            })
        }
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
                .run("login", &["true".to_owned()])
                .await
                .expect_err("a no-exec host must be refused");
            assert!(error.contains("login"), "{error}");
            assert!(error.contains("no-exec"), "{error}");
        }

        #[tokio::test]
        async fn the_run_view_obeys_the_blast_radius_cap() {
            let error = ops()
                .run("edge,login", &["true".to_owned()])
                .await
                .expect_err("two hosts against a cap of one must be refused");
            assert!(error.contains('2') && error.contains('1'), "{error}");
        }
    }
}

#[cfg(feature = "native")]
pub use native::NativeOps;
