//! Typed server request arguments shared by REST and MCP.

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::state::PickKeys;
use spacedeck::env::SecretEnvironment;
use spacedeck::manifest::{Prefer, Unattended, Window};

/// Lists the read tools’ `on` alias in their input schemas.
///
/// Serde accepts `on` for `hosts`, but schemars omits aliases. Supplying both fails.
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
                "description": "Alias for `hosts`; provide only one.",
            }),
        );
    }
}

/// `hosts` for the read-only tools.
///
/// Read tools reject unknown fields and list the accepted names.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct HostsArgs {
    /// Host-set expression, such as `@lab` or `lab[1-3]`. Defaults to
    /// inventory hosts not tagged `no-exec`.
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
    /// Maximum GPU usage (%) in every sample of the window. Defaults to 5.
    pub threshold: Option<u32>,
}

/// Arguments for `doctor`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct DoctorArgs {
    /// Probe selected hosts as well. Defaults to true; false reports this
    /// machine only.
    pub probe: Option<bool>,
    /// Host-set expression to probe when `probe` is not false. Defaults to
    /// inventory hosts not tagged `no-exec`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// How to group ledger totals.
///
/// The schema lists the three valid choices.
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

/// Selects a multiplexer when both report the same session name.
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
    /// Group totals by `manifest`, `actor` or `host`. Defaults to `manifest`.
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
    /// Minimum available memory for each candidate, in MiB.
    pub min_free_mem_mb: Option<u64>,
}

/// Arguments for `job_status`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct JobStatusArgs {
    /// One job. Omit to list what is active.
    pub job_id: Option<String>,
    /// Every job belonging to this manifest.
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
    /// Include exited sessions. Defaults to false; zellij retains them for
    /// resurrection, so use this when inspecting old sessions.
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
    /// Pane lines to return. Defaults to 200.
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
    /// Byte offset. Pass back `next_offset` to read only new output.
    pub offset: Option<u64>,
    /// Log bytes per read. Defaults to 65536, up to 262144.
    pub max_bytes: Option<u64>,
    /// Read standard error instead of standard output.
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
    /// Program and arguments. Omit when using `script`.
    #[serde(default)]
    pub command: Vec<String>,
    /// Script text, up to 65536 bytes. Runs under `sh` with `set -e` and returns
    /// its exit status. Supply exactly one of `command` and `script`.
    pub script: Option<String>,
    /// Host timeout in seconds. Zero means no limit.
    pub timeout_secs: Option<u64>,
    /// Maximum concurrent hosts. May lower, but not raise, the configured cap.
    pub max_concurrent: Option<usize>,
    /// Working directory on the target. A leading `~` is not expanded.
    pub cwd: Option<String>,
    /// Supply secret values explicitly. They travel over stdin.
    #[serde(default)]
    pub env: SecretEnvironment,
    /// Set true to preview. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
    /// Choose one eligible host. `placement` lists the choice and exclusions.
    /// If none qualify, `no_eligible_host` lists the exclusions and nothing runs.
    /// No slot is reserved. Concurrent picks can choose the same host.
    pub pick: Option<bool>,
    /// With `pick`, require this local-time window, using the manifest shape:
    /// `{"tz": "Europe/Paris", "open": "22:00", "close": "06:00"}`.
    /// Optional `all_day` weekdays are added to the window. Outside it, hosts
    /// are excluded without contact.
    pub window: Option<Window>,
    /// With `pick`, minimum free disk space at `cwd` (or home), such as `200G`
    /// or `512M`.
    pub min_disk_avail: Option<String>,
    /// With `pick`, exclude hosts with another account's interactive session
    /// idle for less than `idle_hours`; zero excludes any such session.
    pub unattended: Option<Unattended>,
    /// With `pick`, tie-break equally free hosts by `most-disk`,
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
    /// Drain the queue to completion instead of returning after placement.
    pub drain: Option<bool>,
    /// Retry with the same key and inputs to reuse the original submission.
    pub idempotency_token: String,
    /// Omit for a new submission. To confirm a plan, supply the run ID it returned.
    pub run_id: Option<String>,
    /// Host-set expression, overriding the manifest's own.
    pub hosts: Option<String>,
    /// Set true to preview. Does not save the manifest or launch jobs. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for `wake`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WakeArgs {
    /// Hosts to wake. Each needs a `mac` in the inventory.
    pub hosts: String,
    /// A host set to send the packet from as well, for targets this machine
    /// has no broadcast route to — a tailnet carries none. Each relay needs
    /// `python3`.
    pub via: Option<String>,
    /// Set true to preview. Does not send wake packets. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for `replay`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayArgs {
    /// Record ID or a unique prefix.
    pub record_id: String,
    /// Host-set expression to run it on instead of the one the record names.
    pub hosts: Option<String>,
    /// Required for a replayed `submit`; repeated requests with this token
    /// return the original submission.
    pub idempotency_token: Option<String>,
    /// Run ID returned by a pending replayed-submit plan.
    pub run_id: Option<String>,
    /// Set true to preview. Does not replay the record. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for `job_cancel`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobCancelArgs {
    /// One job to stop. Provide exactly one of `job_id`, `manifest_id` or
    /// `gang_id`.
    pub job_id: Option<String>,
    /// Stop every job of this manifest as a unit.
    pub manifest_id: Option<String>,
    /// Stop every co-scheduled rank of this gang.
    pub gang_id: Option<String>,
    /// Host-set expression to search. Defaults to `@all`.
    pub hosts: Option<String>,
    /// Seconds between `SIGTERM` and `SIGKILL`.
    pub grace_secs: Option<u32>,
    /// Set true to preview. Does not signal jobs. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for the sync tools.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SyncArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowing the profile's endpoint.
    #[serde(alias = "hosts")]
    pub on: Option<String>,
    /// Set true to preview. Does not sync files. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for the read-only `sync_plan` preview.
///
/// Unlike [`SyncArgs`], a preview accepts no confirmation token.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct SyncPlanArgs {
    /// Profile name, as declared under `[sync.<name>]`.
    pub profile: String,
    /// Optional host set narrowing the profile's endpoint.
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
    /// `rsync` exclude patterns.
    pub exclude: Option<Vec<String>>,
    /// Create missing remote destination parents before a push. Defaults to
    /// false and is included in approval binding.
    #[serde(default)]
    pub mkpath: bool,
    /// Set true to preview. Does not transfer files. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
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
    /// Local destination. Include `{host}` for multiple hosts; otherwise the
    /// request is refused.
    pub into: String,
    /// `rsync` exclude patterns.
    pub exclude: Option<Vec<String>>,
    /// Set true to preview. Does not transfer files. Returns a token.
    #[serde(alias = "plan_only")]
    pub plan: Option<bool>,
    /// One-use token returned by the preview.
    pub plan_token: Option<String>,
}

/// Arguments for `config_check`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(transform = list_on_alias)]
pub struct ConfigCheckArgs {
    /// Host-set expression. Defaults to inventory hosts not tagged `no-exec`.
    #[serde(alias = "on")]
    pub hosts: Option<String>,
}

/// Arguments for `history`.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HistoryArgs {
    /// Maximum records to return. Defaults to 20; capped at 200.
    pub limit: Option<usize>,
    /// Only records for actions that reached this host.
    pub host: Option<String>,
    /// Only this verb.
    pub action: Option<String>,
    /// Include actions that were only planned. Off by default.
    pub plans: Option<bool>,
    /// Include every actor, not just this server's actor. Defaults to false.
    pub all_actors: Option<bool>,
}

/// The arguments of a tool that takes none.
///
/// `additionalProperties: false` rejects unexpected arguments.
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
    /// Manifest name from `[manifest] name`.
    pub manifest_id: String,
    /// Select this run. Required when several runs share the manifest name.
    /// Optional when exactly one matches.
    pub run_id: Option<String>,
    /// Narrow a matrix resume to hosts also allowed by each job's `on` field.
    /// Unanswered excluded hosts appear in `unread_excluded`; uncertain permits
    /// remain held and missing submitted records may still refuse resume.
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
