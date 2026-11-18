//! Typed server request arguments shared by REST and MCP.

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::state::PickKeys;
use spacedeck::env::SecretEnvironment;
use spacedeck::manifest::{Prefer, Unattended, Window};

/// Lists `on` beside `hosts` in a read tool's published input schema.
///
/// `on` is the command line's spelling and REST's query alias, and the read
/// tools accept it through `#[serde(alias)]` — which `schemars` does not
/// publish, so an agent reading `tools/list` could not know it was accepted.
/// Listed rather than hidden: an argument a tool accepts is one
/// its schema names. Giving both is refused as a duplicate field.
fn list_on_alias(schema: &mut schemars::Schema) {
    if let Some(properties) = schema
        .get_mut("properties")
        .and_then(serde_json::Value::as_object_mut)
        && properties.contains_key("hosts")
    {
        properties.insert(
            "on".to_owned(),
            json!({
                "type": ["string", "null"],
                "description": "The same as `hosts`, as the command line spells it. Give one or the other.",
            }),
        );
    }
}

/// `hosts` for the read-only tools.
///
/// Every read tool's arguments refuse a field they do not declare, as the
/// mutating ones always have. A read that ignored one answered a
/// different question: `job_status {"job": ...}`, a slip for `job_id`, came
/// back as the active listing — an empty one reads as "my job is not
/// running". The refusal names the fields that do exist.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct HostsArgs {
    /// Host-set expression such as `@queues`, `queue[1-10]` or `%gpu!edge`.
    /// Defaults to every inventory host that is not tagged `no-exec`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `gpus_idle`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct GpusIdleArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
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
#[serde(deny_unknown_fields)]
pub struct DoctorArgs {
    /// Probe every host as well, which costs one connection each. Defaults to
    /// true; false reports this machine only.
    pub probe: Option<bool>,
}

/// What the ledger totals by.
///
/// An enum in the schema rather than a string checked in the tool body: a value
/// outside the set is then refused as input validation, the `isError` result a
/// model reads and corrects, and the schema lists the three it may use.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum LedgerBy {
    /// By manifest name.
    #[default]
    Manifest,
    /// By the actor that placed the work.
    Actor,
    /// By host.
    Host,
}

impl LedgerBy {
    /// The wire word, as the answer's `by` echoes it.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manifest => "manifest",
            Self::Actor => "actor",
            Self::Host => "host",
        }
    }
}

/// Which multiplexer a session peek asks, when a name exists in both.
///
/// An enum in the schema for the reason [`LedgerBy`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PeekBackend {
    /// tmux.
    Tmux,
    /// zellij.
    Zellij,
}

/// Arguments for `ledger`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LedgerArgs {
    /// How many days back to total. Defaults to 30.
    pub days: Option<u32>,
    /// What to total by: `manifest`, `actor` or `host`. Defaults to
    /// `manifest`.
    pub by: Option<LedgerBy>,
}

/// Arguments for `free_slots`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct FreeSlotsArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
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
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job from one manifest.
    pub manifest_id: Option<String>,
    /// Every rank of one gang, with its supervision state.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `list_sessions`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct ListSessionsArgs {
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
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
#[serde(deny_unknown_fields)]
pub struct PeekSessionArgs {
    /// The host the session is on.
    pub host: String,
    /// The session name, as `list_sessions` reported it.
    pub session: String,
    /// How many lines of the pane to return. Defaults to 200.
    pub lines: Option<u32>,
    /// Which multiplexer, `tmux` or `zellij`, when one name exists in both.
    /// Usually unnecessary.
    pub backend: Option<PeekBackend>,
}

/// Arguments for `job_logs`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct JobLogsArgs {
    /// The job.
    pub job_id: String,
    /// Byte offset to read from. Pass back `next_offset` to pay only for new
    /// output.
    pub offset: Option<u64>,
    /// Most log bytes to read. Defaults to 65536; larger requests are capped at
    /// 262144. Pass back `next_offset` for subsequent slices.
    pub max_bytes: Option<u64>,
    /// Read the error stream instead of the output stream.
    pub stderr: Option<bool>,
    /// Host-set expression to search. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `run`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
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
    /// Working directory on the target. A leading `~` is not expanded.
    pub cwd: Option<String>,
    /// Explicit secret environment values delivered on stdin. The server does
    /// not look up these names in its own environment.
    #[serde(default)]
    pub env: SecretEnvironment,
    /// Preview and mint a confirmation token without running anything.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
    /// Run on one host chosen from the set instead of on all of them, as
    /// `spacedeck run --pick` does. A weekday reservation and
    /// `window` come first, then a pinned identity, then `min_disk_avail` and
    /// `unattended`, then a free slot; among the hosts left the one with the
    /// fewest free slots wins, `prefer` breaking a tie and then the host
    /// name. The answer names the choice and every excluded host in
    /// `placement`; with no host admitted nothing runs, and the refusal is
    /// `no_eligible_host` with the exclusions as `excluded`. A run holds no
    /// slot lease, so two picks at once can choose the same host.
    pub pick: Option<bool>,
    /// With `pick`, a local-time window the pick must fall in, as a
    /// manifest writes it: `{"tz": "Europe/Paris", "open": "22:00",
    /// "close": "06:00"}`. Optional `"all_day": ["sat", "sun"]` also opens
    /// those entire local weekdays; the daily hours and whole days form a
    /// union. Outside it every host is excluded and none is contacted.
    pub window: Option<Window>,
    /// With `pick`, the free disk space a host needs where the command runs
    /// (`cwd`, else the home directory), as `200G` or `512M`.
    pub min_disk_avail: Option<String>,
    /// With `pick`, exclude a host where another account's interactive
    /// session has been idle for less than `idle_hours`; `0` excludes a host
    /// with any such session.
    pub unattended: Option<Unattended>,
    /// With `pick`, which of equally free hosts to take: `most-disk`,
    /// `least-loaded`, `coolest` or `fewest-jobs`.
    pub prefer: Option<Prefer>,
}

impl RunArgs {
    /// The `pick` keys, as the shared run path reads them.
    #[must_use]
    pub fn pick_keys(&self) -> PickKeys<'_> {
        crate::state::PickKeys {
            pick: self.pick,
            window: self.window.as_ref(),
            min_disk_avail: self.min_disk_avail.as_deref(),
            unattended: self.unattended.as_ref(),
            prefer: self.prefer,
            cwd: self.cwd.as_deref(),
        }
    }
}

/// Arguments for `submit`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubmitArgs {
    /// The manifest, as inline TOML.
    pub manifest: String,
    /// Run the queue to completion rather than placing what fits and returning.
    pub drain: Option<bool>,
    /// Required. Submitting twice with the same token submits once.
    pub idempotency_token: String,
    /// Run ID returned by a pending submit plan, required when confirming it.
    /// A caller cannot choose the identity on an initial submit.
    pub run_id: Option<String>,
    /// Host-set expression, overriding the manifest's own.
    pub hosts: Option<String>,
    /// Preview and mint a confirmation token without storing or launching the
    /// manifest.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `wake`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakeArgs {
    /// Host-set expression naming what to wake. Every host in it needs a
    /// `mac` in the inventory.
    pub hosts: String,
    /// A host set to send the packet from as well, for targets this machine
    /// has no broadcast route to — a tailnet carries none. Each relay needs
    /// `python3`.
    pub via: Option<String>,
    /// Preview and mint a confirmation token without sending packets.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `replay`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayArgs {
    /// The record's id, or enough of its start to name one record.
    pub record_id: String,
    /// Host-set expression to run it on instead of the one the record names.
    pub hosts: Option<String>,
    /// Required when the record is a `submit`: submitting twice with the same
    /// token submits once, and the token is the caller's to choose.
    pub idempotency_token: Option<String>,
    /// Run ID returned by a pending replayed-submit plan.
    pub run_id: Option<String>,
    /// Preview and mint a confirmation token without replaying the record.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `job_cancel`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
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
    /// Preview and mint a confirmation token without signalling jobs.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the sync tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowed from the profile's endpoint.
    #[serde(alias = "hosts")]
    pub on: Option<String>,
    /// Preview and mint a confirmation token without running rsync.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for the read-only `sync_plan` preview.
///
/// This is intentionally a separate schema from [`SyncArgs`]. A preview is
/// already dry-run and has no confirmation token; reusing the mutating input
/// advertised fields that the handler then rejected, which made the published
/// tool contract claim to accept arguments it could never use.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct SyncPlanArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowed from the profile's endpoint.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `copy`: a push with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CopyArgs {
    /// Host-set expression: where the files go.
    pub hosts: String,
    /// Local paths to send.
    pub sources: Vec<String>,
    /// The destination directory on each host.
    pub destination: String,
    /// Patterns to skip, as `rsync` spells them.
    pub exclude: Option<Vec<String>>,
    /// Create missing remote destination parents before a push.
    ///
    /// The mode is opt-in and is part of the approval binding. Omitted wire
    /// values remain the historical `false` default.
    #[serde(default)]
    pub mkpath: bool,
    /// Preview and mint a confirmation token without transferring files.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `fetch`: a pull with no profile behind it.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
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
    /// Preview and mint a confirmation token without transferring files.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous call's plan.
    pub plan_token: Option<String>,
}

/// Arguments for `config_check`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct ConfigCheckArgs {
    /// Host-set expression. Defaults to `@all`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `history`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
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

/// The arguments of a tool that takes none.
///
/// A struct rather than no parameter at all, so the published schema says
/// `additionalProperties: false` like every other tool's and an argument sent
/// by mistake is refused rather than ignored.
#[derive(Debug, Default, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoArgs {}

/// Arguments for `plans_revoke`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PlansRevokeArgs {
    /// The token to revoke.
    pub plan_token: String,
}

/// Arguments for `resume`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResumeArgs {
    /// The manifest's name, as its `[manifest] name` gives it.
    pub manifest_id: String,
    /// The coordinated run to re-adopt: when given, it selects exactly that
    /// run. Required only when the manifest name matches more than one run;
    /// omit it only when the authority catalog contains exactly one.
    pub run_id: Option<String>,
    /// Host-set expression narrowing a matrix resume: the rest is placed only
    /// on hosts in both this set and each job's own `on`, never outside it.
    /// Unanswered excluded hosts are reported in `unread_excluded`, but that
    /// does not free uncertain permits or authorize replacements. Missing
    /// records for submitted permits can still refuse resume.
    pub hosts: Option<String>,
    /// Report what is left and place nothing.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// A token from a previous `resume` answer, to confirm it.
    pub plan_token: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::{ResumeArgs, RunArgs, SubmitArgs};

    #[test]
    fn run_windows_accept_whole_weekdays_and_bind_them_to_the_pick() {
        let value = serde_json::json!({
            "hosts": "fieldnode", "command": ["true"], "pick": true,
            "window": {"tz": "Europe/Paris", "open": "18:00", "close": "10:00", "all_day": ["sat", "sun"]}
        });
        let args: RunArgs = serde_json::from_value(value.clone()).expect("weekday window request");
        let options = args
            .pick_keys()
            .options()
            .expect("valid pick")
            .expect("picked run");
        assert_eq!(options.window, args.window);
        assert_eq!(
            serde_json::to_value(&args).expect("serialized request")["window"],
            value["window"]
        );
        let mut duplicate = value.clone();
        duplicate["window"]["all_day"] = serde_json::json!(["sat", "sat"]);
        let args: RunArgs =
            serde_json::from_value(duplicate).expect("duplicate parses before validation");
        assert!(args.pick_keys().options().is_err());
        let mut unknown = value;
        unknown["window"]["all_days"] = serde_json::json!(["sat"]);
        assert!(serde_json::from_value::<RunArgs>(unknown).is_err());
        let schema = serde_json::to_value(schemars::schema_for!(RunArgs)).expect("request schema");
        assert!(
            schema["$defs"]["Window"]["properties"]
                .get("all_day")
                .is_some()
        );
        // schemars spells a documented unit enum as one `const` per variant.
        let days: Vec<&str> = schema["$defs"]["Weekday"]["oneOf"]
            .as_array()
            .expect("weekday variants")
            .iter()
            .filter_map(|variant| variant["const"].as_str())
            .collect();
        assert_eq!(days, ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]);
    }

    #[test]
    fn submit_plan_run_id_is_optional_and_round_trips() {
        let args = serde_json::from_value::<SubmitArgs>(serde_json::json!({
            "manifest": "[manifest]\\nname = 'sweep'\\n",
            "idempotency_token": "retry-token"
        }))
        .expect("initial submit leaves run_id server-minted");
        assert_eq!(args.run_id, None);

        let run_id = "a".repeat(64);
        let confirming = serde_json::from_value::<SubmitArgs>(serde_json::json!({
            "manifest": "[manifest]\\nname = 'sweep'\\n",
            "idempotency_token": "retry-token",
            "run_id": run_id,
            "plan_token": "approval"
        }))
        .expect("submit confirmation can echo its run identity");
        assert_eq!(confirming.run_id.as_deref(), Some(run_id.as_str()));
    }

    #[test]
    fn resume_run_selector_is_optional_and_round_trips() {
        let legacy_shape = serde_json::from_value::<ResumeArgs>(serde_json::json!({
            "manifest_id": "sweep"
        }))
        .expect("run selector remains optional");
        assert_eq!(legacy_shape.run_id, None);

        let run_id = "a".repeat(64);
        let selected = serde_json::from_value::<ResumeArgs>(serde_json::json!({
            "manifest_id": "sweep",
            "run_id": run_id
        }))
        .expect("run selector is accepted");
        assert_eq!(selected.run_id.as_deref(), Some(run_id.as_str()));
    }
}
