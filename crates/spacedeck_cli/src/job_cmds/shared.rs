//! State and records shared by job command implementations.

use spacedeck::Host;
use spacedeck::contract::ExitCode;
use spacedeck::schedule::{DrainObserver, JobOutcome};

/// Prints a drain's progress as it happens.
pub(super) struct Printer {
    pub(super) json: bool,
    /// Durable manifest lineage, when this is a coordinated submission.
    pub(super) run_id: Option<String>,
    /// How many jobs this drain has placed on a host.
    ///
    /// The exit code depends on it. The CLI spec's table gives 2 to "nothing was
    /// executed", which is the promise `docs/automation.md` makes to callers
    /// deciding whether a retry is safe; a drain that dies after placing three
    /// jobs has executed something, so its failure is never 2.
    pub(super) placed: std::sync::atomic::AtomicUsize,
}

impl Printer {
    /// Whether anything reached a host during this drain.
    pub(super) fn anything_placed(&self) -> bool {
        self.placed.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// The exit code for a drain that failed outright, given the class the
    /// typed error carries on its own.
    ///
    /// Jobs already on hosts make the failure partial (1): they run on. With
    /// nothing placed the error speaks for itself — a transport failure is 3,
    /// a refusal 2 — except that a `submit` has claimed its token and stored
    /// its manifest by the time a drain starts, so [`Printer::after_claim`]
    /// turns 2 into 3 there.
    pub(super) fn failure_code(&self, error_exit: ExitCode) -> ExitCode {
        if self.anything_placed() {
            ExitCode::PartialFailure
        } else {
            error_exit
        }
    }

    /// [`Printer::failure_code`] for a submit whose claim has already run:
    /// never [`ExitCode::Usage`], because something was executed.
    pub(super) fn after_claim(&self, error_exit: ExitCode) -> ExitCode {
        match self.failure_code(error_exit) {
            ExitCode::Usage => ExitCode::TotalFailure,
            code => code,
        }
    }
}

impl DrainObserver for Printer {
    fn held(&self, reason: &str) {
        if self.json {
            let mut body = serde_json::json!({"schema": spacedeck::contract::SCHEMA, "type": "held", "reason": reason});
            super::drain::attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!("held: {reason}");
        }
    }

    fn waiting(&self, index: usize, reason: &str) {
        if self.json {
            let mut body = serde_json::json!({"schema": spacedeck::contract::SCHEMA, "type": "waiting", "index": index, "reason": reason});
            super::drain::attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!("waiting [{index}]: {reason}");
        }
    }

    fn placed(&self, outcome: &JobOutcome) {
        self.placed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.json {
            let mut body = serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "job_placed",
                "job_id": outcome.id,
                "host": outcome.host,
                "tag": outcome.tag,
            });
            super::drain::attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!(
                "placed  {}  {}  {}",
                outcome.id,
                outcome.host,
                outcome.tag.as_deref().unwrap_or("-")
            );
        }
    }

    fn finished(&self, outcome: &JobOutcome) {
        if self.json {
            let mut body = serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "type": "job_finished",
                "job_id": outcome.id,
                "host": outcome.host,
                "tag": outcome.tag,
                "status": outcome.status.to_string(),
            });
            super::drain::attach_run_id(&mut body, self.run_id.as_deref());
            println!("{body}");
        } else {
            eprintln!(
                "done    {}  {}  {}",
                outcome.id, outcome.host, outcome.status
            );
        }
    }
}

/// What a mutating verb resolved before it acted, for the audit trail.
///
/// `submit` and `sync` used to record `hosts: []`. The audit log therefore
/// could not answer "which machines did manifest X place work on" — for the
/// single most consequential action there is, the one that puts long-running
/// work on other people's machines — and analysing the log for real fleet
/// activity had to fall back to guessing from job state. `run` recorded its
/// host set from the start; these two now do the same.
#[derive(Debug, Clone, Default)]
pub struct Placement {
    /// The host-set expression that was actually used, override included.
    pub on: String,
    /// The inventory names it resolved to.
    pub hosts: Vec<String>,
}

impl Placement {
    pub(super) fn of(on: &str, hosts: &[Host]) -> Self {
        Self {
            on: on.to_owned(),
            hosts: hosts.iter().map(|h| h.name.clone()).collect(),
        }
    }
}

/// Expands a leading `~` against `$HOME`.
///
/// For paths the *watcher* opens directly. This used to say that everything
/// handed to `rsync` keeps its tilde "because `rsync` and the remote shell
/// expand their own", and only the second half of that was true: the remote
/// shell rsync starts does expand `edge:~/ws`, but rsync itself expands
/// nothing, and spacedeck spawns it without a shell. A local path therefore has
/// to arrive expanded, which `SyncProfile::transfer_for_host` now does.
pub(super) fn expand_tilde(path: &str) -> String {
    spacedeck::paths::expand_tilde(path)
}

/// How often a `submit --drain` polls the gang it is supervising.
///
/// The same default `spacedeck watch` uses, because it is the same loop.
pub(super) const DEFAULT_GANG_WATCH_INTERVAL_SECS: u64 = 2;

/// Stable machine-readable records emitted by `watch --json`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum GangWatchEvent {
    /// One retained worker reached a terminal status.
    WorkerExited {
        /// Public contract version.
        schema: String,
        /// Watched gang identity.
        gang_id: String,
        /// Worker identity.
        job_id: String,
        /// Host retaining the worker.
        host: String,
        /// Rank, retaining the existing optional string representation.
        rank: Option<String>,
        /// Target status in its stable display representation.
        status: String,
        /// Manifest policy, retaining the existing capitalized spelling.
        policy: String,
    },
    /// Final record for an attached watch.
    Summary {
        /// Public contract version.
        schema: String,
        /// Whether every observed rank completed successfully.
        ok: bool,
        /// Watched gang identity.
        gang_id: String,
        /// Completion or detachment reason.
        outcome: String,
        /// Number of ranks covered by the watch.
        summary: GangWatchSummary,
        /// Why supervision failed, in the words the verb's `--json` error
        /// envelope gives as `error`: present only with outcome
        /// `polling_failed`. This and the three fields after it are additive
        /// and optional within v1.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The failure's machine-readable class, when it has one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<spacedeck::contract::ErrorCode>,
        /// The one host the failure is about, when there is exactly one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        /// Whether the same call could succeed later, when that is known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retryable: Option<bool>,
        /// The closing sentence of a watch that ended without completing.
        /// It names each host whose membership could not be read when policy
        /// acted on a partial poll. Additive and optional within v1.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

/// Rank count in the existing gang-watch summary contract.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub(crate) struct GangWatchSummary {
    /// Number of retained members in the watch snapshot.
    pub(super) total: usize,
}
