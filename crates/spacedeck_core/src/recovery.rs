//! Fresh, read-only GPU recovery observations.
//!
//! The model in this module is available to the browser build.  The probe is
//! system-gated because it reaches a target through the transport seam. Recovery
//! is deliberately not part of the ordinary telemetry cache: a driver may
//! ask for a reset between two otherwise identical samples.

use serde::{Deserialize, Serialize};

use crate::inventory::Host;

#[cfg(feature = "system")]
use crate::transport::{ExecOutcome, Transport};
#[cfg(feature = "system")]
use std::time::Duration;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// The confidence and health classification of a recovery observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryState {
    /// Every observed recovery field was healthy.
    Healthy,
    /// At least one observed recovery field requires operator action.
    Unhealthy,
    /// The target answered that recovery fields are not available.
    Unsupported,
    /// The observation could not establish a safe classification.
    Unknown,
}

impl RecoveryState {
    /// Returns the stable wire spelling used by serde.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Unhealthy => "unhealthy",
            Self::Unsupported => "unsupported",
            Self::Unknown => "unknown",
        }
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// Recovery facts for one GPU.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryCard {
    /// Stable card identity, normally the NVIDIA UUID and otherwise its index.
    pub id: String,
    /// The card's aggregate recovery classification.
    pub state: RecoveryState,
    /// Bounded, human-readable facts explaining the classification.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<String>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One fresh host-wide GPU recovery observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpuRecovery {
    /// Aggregate classification across all cards.
    pub state: RecoveryState,
    /// Per-card observations, in target query order.
    #[serde(default)]
    pub cards: Vec<RecoveryCard>,
    /// A bounded diagnostic when the observation could not be completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl GpuRecovery {
    /// Builds an unknown result with a short, stable diagnostic.
    #[must_use]
    pub fn unknown(reason: impl Into<String>) -> Self {
        Self {
            state: RecoveryState::Unknown,
            cards: Vec::new(),
            error: Some(bound_reason(&reason.into())),
        }
    }

    /// Builds a result for a host without supported recovery fields.
    #[must_use]
    pub const fn unsupported() -> Self {
        Self {
            state: RecoveryState::Unsupported,
            cards: Vec::new(),
            error: None,
        }
    }

    #[cfg(feature = "system")]
    fn from_cards(cards: Vec<RecoveryCard>, error: Option<&str>) -> Self {
        let mut state = aggregate_state(&cards).unwrap_or(RecoveryState::Unknown);
        // A partial read cannot establish that a card is healthy.  A positive
        // unhealthy fact remains actionable even when another field was lost.
        if error.is_some() && state != RecoveryState::Unhealthy {
            state = RecoveryState::Unknown;
        }
        Self {
            state,
            cards,
            error: error.map(bound_reason),
        }
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// Effective host capacity after applying a fresh recovery observation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityPolicy {
    /// Configured capacity before the recovery observation.
    pub configured: u32,
    /// Capacity admission should use for GPU-derived slots.
    pub effective: u32,
    /// The recovery observation used for this policy.
    pub recovery: GpuRecovery,
    /// A bounded operator-facing consequence, when one exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

impl CapacityPolicy {
    /// Applies a recovery observation to one inventory host.
    ///
    /// Only slots derived from a positive GPU count are gated.  An explicitly
    /// configured slot count is an operator override, including when it is
    /// numerically equal to the GPU count, and remains usable with a warning.
    #[must_use]
    pub fn for_host(host: &Host, recovery: GpuRecovery) -> Self {
        let configured = host.slots;
        let unhealthy = recovery.state == RecoveryState::Unhealthy
            || recovery
                .cards
                .iter()
                .any(|card| card.state == RecoveryState::Unhealthy);
        let should_gate = host.gpus > 0 && unhealthy;

        let (effective, warning) = if unhealthy && host.slots_explicit {
            (
                configured,
                Some(
                    "GPU recovery is unhealthy; explicit slots remain configured and require operator review"
                        .to_owned(),
                ),
            )
        } else if should_gate {
            (
                0,
                Some("GPU recovery is unhealthy; GPU-derived slots are suppressed".to_owned()),
            )
        } else {
            (configured, None)
        };

        Self {
            configured,
            effective,
            recovery,
            warning,
        }
    }
}

#[cfg(feature = "system")]
pub(crate) const PROBE_DEADLINE: Duration = Duration::from_secs(10);
#[cfg(feature = "system")]
const COMMAND_DEADLINE_SECONDS: &str = "3";
#[cfg(feature = "system")]
const COMMAND_KILL_GRACE_SECONDS: &str = "1";
#[cfg(feature = "system")]
pub(crate) const OUTPUT_LIMIT: usize = 64 * 1024;
#[cfg(feature = "system")]
const RECOVERY_FIELDS: [&str; 4] = [
    "gpu_recovery_action",
    "remapped_rows.pending",
    "remapped_rows.failure",
    "retired_pages.pending",
];

#[cfg(feature = "system")]
const READINESS_COMMAND: &str = r"
if ! command -v nvidia-smi >/dev/null 2>&1; then
  printf '%s\n' absent
  exit 0
fi
if ! command -v timeout >/dev/null 2>&1; then
  printf '%s\n' no_timeout
  exit 0
fi
if ! timeout 1 true >/dev/null 2>&1; then
  printf '%s\n' no_numeric_timeout
  exit 0
fi
if ! timeout -k 1 1 true >/dev/null 2>&1; then
  printf '%s\n' no_numeric_kill_timeout
  exit 0
fi
printf '%s\n' ready
";

#[cfg(feature = "system")]
/// Probes one host's GPU recovery state.
///
/// Every vendor-tool command is run through a target `timeout -k 1 3 ...`
/// wrapper only after the numeric spelling has been proven.  The client adds a
/// fixed ten-second deadline around the complete read and caps every returned
/// stream.  No command in this path changes hardware.
pub async fn probe(transport: &dyn Transport, host: &Host) -> GpuRecovery {
    match tokio::time::timeout(PROBE_DEADLINE, probe_inner(transport, host)).await {
        Ok(result) => result,
        Err(_) => GpuRecovery::unknown("GPU recovery probe timed out"),
    }
}

#[cfg(feature = "system")]
async fn probe_inner(transport: &dyn Transport, host: &Host) -> GpuRecovery {
    let readiness_command = crate::capability::bootstrap_wire_command(READINESS_COMMAND);
    let readiness = match run(transport, host, &readiness_command).await {
        Ok(outcome) if !outcome.truncated && outcome.exit == Some(0) => outcome,
        Ok(_) => return GpuRecovery::unknown("GPU recovery probe readiness failed"),
        Err(()) => return GpuRecovery::unknown("GPU recovery probe transport failed"),
    };

    match readiness.stdout.trim() {
        "absent" => return GpuRecovery::unsupported(),
        "ready" => {}
        _ => return GpuRecovery::unknown("numeric target timeout is unavailable"),
    }

    let Some(help) = run_target(transport, host, "--help-query-gpu").await else {
        return GpuRecovery::unknown("GPU recovery help query failed");
    };
    if help.truncated {
        return GpuRecovery::unknown("GPU recovery help query was truncated");
    }
    if help.exit != Some(0) {
        if target_wrapper_failed(help.exit) {
            return GpuRecovery::unknown("GPU recovery help query failed");
        }
        return fallback_query(transport, host).await;
    }
    let Some(fields) = select_recovery_fields(&help.stdout) else {
        return GpuRecovery::unknown("GPU recovery help output was malformed");
    };
    if fields.is_empty() {
        return fallback_query(transport, host).await;
    }

    let query = format!(
        "--query-gpu=index,uuid,{} --format=csv,noheader,nounits",
        fields.join(",")
    );
    let values = run_target(transport, host, &query).await;
    let Some(values) = values else {
        return GpuRecovery::unknown("GPU recovery query failed");
    };

    parse_csv_observation(host, fields, &values)
}

#[cfg(feature = "system")]
fn parse_csv_observation(host: &Host, fields: Vec<String>, values: &ExecOutcome) -> GpuRecovery {
    let csv_fields = std::iter::once("index".to_owned())
        .chain(std::iter::once("uuid".to_owned()))
        .chain(fields)
        .collect::<Vec<_>>();
    if values.exit != Some(0) {
        let (failed_cards, _) = parse_csv_recovery(&csv_fields, &values.stdout, host.gpus);
        if failed_cards
            .iter()
            .any(|card| card.state == RecoveryState::Unhealthy)
        {
            return GpuRecovery::from_cards(
                failed_cards,
                Some("GPU recovery CSV query failed after an unhealthy fact"),
            );
        }
        if values.truncated {
            return GpuRecovery::unknown("GPU recovery query output was truncated");
        }
        if target_wrapper_failed(values.exit) {
            return GpuRecovery::unknown("GPU recovery query timed out or was not runnable");
        }
        return GpuRecovery::unknown("GPU recovery query failed");
    }
    let (cards, malformed) = parse_csv_recovery(&csv_fields, &values.stdout, host.gpus);
    let error = if values.truncated
        || malformed
        || cards
            .iter()
            .any(|card| card.state == RecoveryState::Unknown)
    {
        Some("GPU recovery CSV output was incomplete or malformed")
    } else {
        None
    };
    GpuRecovery::from_cards(cards, error)
}

#[cfg(feature = "system")]
async fn fallback_query(transport: &dyn Transport, host: &Host) -> GpuRecovery {
    let Some(outcome) = run_target(transport, host, "-q").await else {
        return GpuRecovery::unknown("GPU recovery fallback query failed");
    };
    parse_fallback_observation(host, &outcome)
}

#[cfg(feature = "system")]
fn parse_fallback_observation(host: &Host, outcome: &ExecOutcome) -> GpuRecovery {
    let (cards, malformed, saw_card) = parse_query_output(&outcome.stdout, host.gpus);
    if !saw_card && host.gpus == 0 && outcome.exit == Some(0) && !outcome.truncated && !malformed {
        return GpuRecovery::unsupported();
    }
    if outcome.exit != Some(0)
        && cards
            .iter()
            .all(|card| card.state != RecoveryState::Unhealthy)
    {
        return GpuRecovery::unknown("GPU recovery fallback query failed");
    }
    if cards.is_empty() {
        return GpuRecovery::unknown("GPU recovery fallback output was malformed");
    }
    let error = if outcome.truncated
        || malformed
        || outcome.exit != Some(0)
        || cards
            .iter()
            .any(|card| card.state == RecoveryState::Unknown)
    {
        Some("GPU recovery fallback output was incomplete or malformed")
    } else {
        None
    };
    GpuRecovery::from_cards(cards, error)
}

#[cfg(feature = "system")]
async fn run_target(
    transport: &dyn Transport,
    host: &Host,
    arguments: &str,
) -> Option<ExecOutcome> {
    let target_script = format!(
        "timeout -k {COMMAND_KILL_GRACE_SECONDS} {COMMAND_DEADLINE_SECONDS} nvidia-smi {arguments} 2>/dev/null"
    );
    let command = crate::capability::bootstrap_wire_command(&target_script);
    run(transport, host, &command).await.ok()
}

#[cfg(feature = "system")]
fn target_wrapper_failed(exit: Option<i32>) -> bool {
    matches!(exit, None | Some(124..=127))
}

#[cfg(feature = "system")]
async fn run(transport: &dyn Transport, host: &Host, command: &str) -> Result<ExecOutcome, ()> {
    transport
        .exec_with_limit(host, command, None, OUTPUT_LIMIT)
        .await
        .map_err(|_| ())
}

#[cfg(feature = "system")]
fn select_recovery_fields(help: &str) -> Option<Vec<String>> {
    if !framed(help) {
        return None;
    }
    let mut found = Vec::new();
    for line in help.lines() {
        let token = line
            .trim()
            .strip_prefix("--query-gpu=")
            .unwrap_or_else(|| line.trim())
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .trim_matches(|character: char| matches!(character, ',' | ':' | '`' | '\'' | '"'));
        if RECOVERY_FIELDS.contains(&token) && !found.iter().any(|field| field == token) {
            found.push(token.to_owned());
        }
    }
    Some(found)
}

/// The folded protocol mirrors `probe_inner`, including its deliberately
/// narrow fallback conditions. Rust verifies the shell's selected fields
/// before interpreting any CSV.
#[cfg(feature = "system")]
pub(crate) fn placement_script() -> String {
    use crate::placement_read::section;
    let mut script = format!(
        "sd_recovery_limit={OUTPUT_LIMIT}\nsd_recovery_grace={COMMAND_KILL_GRACE_SECONDS}\nsd_recovery_deadline={COMMAND_DEADLINE_SECONDS}\nsd_recovery_allowed={}\nsd_recovery() {{\n",
        crate::render::sh_quote(&RECOVERY_FIELDS.join(",")),
    );
    section(&mut script, "readiness", READINESS_COMMAND, OUTPUT_LIMIT);
    script.push_str(
        r#"
  [ "$sd_frame_exit" = 0 ] && [ "$sd_frame_truncated" = 0 ] || return
  [ "$(cat "$sd_frame_dir/output")" = ready ] || return
"#,
    );
    section(
        &mut script,
        "help",
        "timeout -k \"$sd_recovery_grace\" \"$sd_recovery_deadline\" nvidia-smi --help-query-gpu",
        OUTPUT_LIMIT,
    );
    script.push_str(
        r#"
  [ "$sd_frame_truncated" = 0 ] || return
  case "$sd_frame_exit" in
    0) ;;
    124|125|126|127) return ;;
    *) sd_capture fallback "$sd_recovery_limit" sd_fallback; return ;;
  esac
  sd_recovery_fields=$(awk -v allowed="$sd_recovery_allowed" '
    BEGIN { n=split(allowed,names,","); for (i=1;i<=n;i++) supported[names[i]]=1 }
    { line=$0; sub(/^[ \t\r]+/, "", line); sub(/^--query-gpu=/, "", line);
      split(line, words, /[ \t\r]+/); token=words[1];
      gsub(/^[,:`\047"]+|[,:`\047"]+$/, "", token);
      if (supported[token] && !seen[token]++) {
        printf "%s%s", sep, token; sep=",";
      }
    }' "$sd_frame_dir/output")
"#,
    );
    section(
        &mut script,
        "fields",
        "printf '%s\\n' \"$sd_recovery_fields\"",
        OUTPUT_LIMIT,
    );
    script.push_str(r#"
  if [ -z "$sd_recovery_fields" ]; then
    sd_capture fallback "$sd_recovery_limit" sd_fallback
  else
    sd_capture query "$sd_recovery_limit" sd_csv
  fi
}
sd_fallback() { timeout -k "$sd_recovery_grace" "$sd_recovery_deadline" nvidia-smi -q; }
sd_csv() { timeout -k "$sd_recovery_grace" "$sd_recovery_deadline" nvidia-smi "--query-gpu=index,uuid,$sd_recovery_fields" --format=csv,noheader,nounits; }
sd_recovery
"#);
    script
}

#[cfg(feature = "system")]
pub(crate) fn parse_placement(
    host: &Host,
    sections: &crate::placement_read::Sections,
) -> GpuRecovery {
    let Some(readiness) = sections.get("readiness") else {
        return GpuRecovery::unknown("GPU recovery probe readiness failed");
    };
    if readiness.truncated || readiness.exit != Some(0) {
        return GpuRecovery::unknown("GPU recovery probe readiness failed");
    }
    match readiness.stdout.trim() {
        "absent" => return GpuRecovery::unsupported(),
        "ready" => {}
        _ => return GpuRecovery::unknown("numeric target timeout is unavailable"),
    }
    let Some(help) = sections.get("help") else {
        return GpuRecovery::unknown("GPU recovery help query failed");
    };
    if help.truncated {
        return GpuRecovery::unknown("GPU recovery help query was truncated");
    }
    let fields = if help.exit == Some(0) {
        let Some(fields) = select_recovery_fields(&help.stdout) else {
            return GpuRecovery::unknown("GPU recovery help output was malformed");
        };
        let Some(selected) = sections.get("fields") else {
            return GpuRecovery::unknown("GPU recovery field selection was missing");
        };
        if selected.exit != Some(0)
            || selected.truncated
            || selected.stdout != format!("{}\n", fields.join(","))
        {
            return GpuRecovery::unknown("GPU recovery field selection disagreed");
        }
        fields
    } else if target_wrapper_failed(help.exit) {
        return GpuRecovery::unknown("GPU recovery help query failed");
    } else {
        Vec::new()
    };
    if fields.is_empty() {
        sections.get("fallback").map_or_else(
            || GpuRecovery::unknown("GPU recovery fallback query failed"),
            |outcome| parse_fallback_observation(host, outcome),
        )
    } else {
        sections.get("query").map_or_else(
            || GpuRecovery::unknown("GPU recovery query failed"),
            |outcome| parse_csv_observation(host, fields, outcome),
        )
    }
}

#[cfg(feature = "system")]
fn parse_csv_recovery(
    fields: &[String],
    output: &str,
    expected_gpus: u32,
) -> (Vec<RecoveryCard>, bool) {
    let framed = framed(output);
    let rows: Vec<Option<Vec<String>>> = if framed {
        output.lines().map(split_csv).collect()
    } else {
        Vec::new()
    };
    let mut malformed = !framed
        || rows.iter().any(|row| {
            row.as_ref()
                .is_none_or(|values| values.len() != fields.len())
        });
    let count = rows.len();
    let mut cards = Vec::with_capacity(count);
    let mut indices = Vec::with_capacity(count);
    let mut uuids = Vec::with_capacity(count);
    for index in 0..count {
        let values = rows
            .get(index)
            .and_then(Option::as_ref)
            .cloned()
            .unwrap_or_default();
        if values.iter().any(|value| has_terminal_control(value)) {
            malformed = true;
        }
        let identity_valid = values.first().is_some_and(|value| {
            !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
        }) && values
            .get(1)
            .is_some_and(|value| !value.is_empty() && !has_terminal_control(value));
        if !identity_valid {
            malformed = true;
        }
        if let Some(card_index) = values.first().filter(|value| {
            !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
        }) {
            if indices.iter().any(|seen| seen == card_index) {
                malformed = true;
            } else {
                indices.push(card_index.clone());
            }
        }
        if let Some(uuid) = values
            .get(1)
            .filter(|value| !value.is_empty() && !is_na(value) && !has_terminal_control(value))
        {
            if uuids.iter().any(|seen| seen == uuid) {
                malformed = true;
            } else {
                uuids.push(uuid.clone());
            }
        }
        let id = values
            .first()
            .filter(|value| {
                !value.is_empty() && value.chars().all(|character| character.is_ascii_digit())
            })
            .and_then(|_| values.get(1))
            .filter(|value| !value.is_empty() && !is_na(value) && !has_terminal_control(value))
            .map_or_else(
                || {
                    values
                        .first()
                        .filter(|value| {
                            !value.is_empty()
                                && value.chars().all(|character| character.is_ascii_digit())
                        })
                        .map_or_else(|| format!("gpu-{index}"), |value| format!("gpu-{value}"))
                },
                |value| bounded_value(value),
            );
        let recovery_fields = fields.get(2..).unwrap_or(&[]);
        let recovery_values = values.get(2..).unwrap_or(&[]);
        let (state, reasons) = assess_fields(recovery_values, recovery_fields);
        cards.push(RecoveryCard { id, state, reasons });
    }
    if expected_gpus > 0 && cards.len() != expected_gpus as usize {
        malformed = true;
    }
    if malformed {
        mark_cards_unknown(&mut cards, "recovery CSV framing was incomplete");
    }
    (cards, malformed)
}

#[cfg(feature = "system")]
fn assess_fields(values: &[String], fields: &[String]) -> (RecoveryState, Vec<String>) {
    let mut saw_healthy = false;
    let mut saw_unsupported = false;
    let mut saw_unknown = false;
    let mut reasons = Vec::new();
    let mut unhealthy = false;
    for (index, field) in fields.iter().enumerate() {
        let value = values.get(index).map_or("", |value| value.trim());
        if is_na(value) {
            saw_unsupported = true;
            continue;
        }
        if value.is_empty() {
            saw_unknown = true;
            reasons.push(format!("{field} was missing"));
            continue;
        }
        let classification = classify_field(field, value);
        match classification {
            FieldClassification::Healthy => saw_healthy = true,
            FieldClassification::Unhealthy => {
                unhealthy = true;
                reasons.push(format!("{field}={}", bounded_value(value)));
            }
            FieldClassification::Unknown => {
                saw_unknown = true;
                reasons.push(format!("{field} was unknown"));
            }
        }
    }
    let state = if unhealthy {
        RecoveryState::Unhealthy
    } else if saw_unknown {
        RecoveryState::Unknown
    } else if saw_healthy {
        RecoveryState::Healthy
    } else if saw_unsupported {
        RecoveryState::Unsupported
    } else {
        RecoveryState::Unknown
    };
    (state, reasons)
}

#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldClassification {
    Healthy,
    Unhealthy,
    Unknown,
}

#[cfg(feature = "system")]
fn classify_field(field: &str, value: &str) -> FieldClassification {
    if field == "gpu_recovery_action" {
        if value == "None" {
            FieldClassification::Healthy
        } else if matches!(value, "Reset" | "Reboot" | "Drain P2P" | "Drain and Reset") {
            FieldClassification::Unhealthy
        } else {
            FieldClassification::Unknown
        }
    } else if matches!(value.to_ascii_lowercase().as_str(), "no" | "false" | "0") {
        FieldClassification::Healthy
    } else if matches!(value.to_ascii_lowercase().as_str(), "yes" | "true" | "1") {
        FieldClassification::Unhealthy
    } else {
        FieldClassification::Unknown
    }
}

#[cfg(feature = "system")]
fn aggregate_state(cards: &[RecoveryCard]) -> Option<RecoveryState> {
    if cards.is_empty() {
        return None;
    }
    if cards
        .iter()
        .any(|card| card.state == RecoveryState::Unhealthy)
    {
        return Some(RecoveryState::Unhealthy);
    }
    if cards
        .iter()
        .any(|card| card.state == RecoveryState::Unknown)
    {
        return Some(RecoveryState::Unknown);
    }
    if cards
        .iter()
        .all(|card| card.state == RecoveryState::Unsupported)
    {
        Some(RecoveryState::Unsupported)
    } else {
        Some(RecoveryState::Healthy)
    }
}

#[cfg(feature = "system")]
#[derive(Debug, Clone)]
struct QueryCard {
    id: String,
    values: Vec<(String, String)>,
}

#[cfg(feature = "system")]
#[allow(clippy::too_many_lines)]
fn parse_query_output(output: &str, expected_gpus: u32) -> (Vec<RecoveryCard>, bool, bool) {
    if !framed(output) {
        return (Vec::new(), true, false);
    }
    let mut cards: Vec<QueryCard> = Vec::new();
    let mut current: Option<QueryCard> = None;
    let mut section = String::new();
    let mut malformed = false;
    let mut saw_field = false;

    for line in output.lines() {
        if has_unsafe_line_control(line) {
            malformed = true;
        }
        let indentation = line
            .chars()
            .take_while(|character| matches!(character, ' ' | '\t'))
            .count();
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if is_gpu_header(trimmed) {
            if let Some(card) = current.take() {
                cards.push(card);
            }
            current = Some(QueryCard {
                id: trimmed[4..].trim().to_owned(),
                values: Vec::new(),
            });
            section.clear();
            continue;
        }
        let Some((label, raw_value)) = trimmed.split_once(':') else {
            if indentation <= 4 && matches!(trimmed, "Remapped Rows" | "Retired Pages") {
                section = trimmed.to_ascii_lowercase();
            } else if indentation <= 4 {
                section.clear();
            }
            continue;
        };
        let label = label.trim().to_ascii_lowercase();
        let value = raw_value.trim().to_owned();
        let Some(card) = current.as_mut() else {
            // Version, driver and attached-GPU headers precede the first
            // `GPU ...` block.  They are outside the recovery framing.
            continue;
        };
        if indentation <= 4 && matches!(label.as_str(), "remapped rows" | "retired pages") {
            section.clone_from(&label);
            continue;
        }
        if indentation <= 4
            && label != "uuid"
            && label != "gpu recovery action"
            && label != "remapped rows"
            && label != "retired pages"
        {
            section.clear();
        }
        let field = if indentation <= 4 && label == "uuid" {
            if !value.is_empty() && !is_na(&value) {
                card.id.clone_from(&value);
            }
            None
        } else if indentation <= 4 && label == "gpu recovery action" {
            Some("gpu_recovery_action")
        } else if indentation > 4 && label == "pending" && section == "remapped rows" {
            Some("remapped_rows.pending")
        } else if indentation > 4
            && matches!(label.as_str(), "failure" | "remapping failure occurred")
            && section == "remapped rows"
        {
            Some("remapped_rows.failure")
        } else if indentation > 4
            && matches!(label.as_str(), "pending" | "pending page blacklist")
            && section == "retired pages"
        {
            Some("retired_pages.pending")
        } else {
            None
        };
        if let Some(field) = field {
            saw_field = true;
            if has_terminal_control(&value) {
                malformed = true;
            }
            card.values.push((field.to_owned(), value));
        }
    }
    if let Some(card) = current {
        cards.push(card);
    }

    if cards.is_empty() && expected_gpus > 0 {
        return (Vec::new(), true, false);
    }
    let saw_card = !cards.is_empty();
    let mut duplicate_unhealthy = Vec::with_capacity(cards.len());
    for card in &cards {
        let mut card_has_duplicate_unhealthy = false;
        for field in RECOVERY_FIELDS {
            let occurrences = card.values.iter().filter(|(name, _)| name == field).count();
            if occurrences > 1 {
                malformed = true;
                if card.values.iter().any(|(name, value)| {
                    name == field
                        && classify_field(field, value.trim()) == FieldClassification::Unhealthy
                }) {
                    card_has_duplicate_unhealthy = true;
                }
            }
        }
        duplicate_unhealthy.push(card_has_duplicate_unhealthy);
    }
    let mut recovery_cards: Vec<RecoveryCard> = cards
        .into_iter()
        .enumerate()
        .map(|(card_index, card)| {
            let fields: Vec<String> = RECOVERY_FIELDS
                .iter()
                .map(|field| (*field).to_owned())
                .collect();
            let values: Vec<String> = fields
                .iter()
                .map(|field| {
                    card.values
                        .iter()
                        .find(|(name, _)| name == field)
                        .map_or_else(String::new, |(_, value)| value.clone())
                })
                .collect();
            let (mut state, mut reasons) = if saw_field {
                assess_fields(&values, &fields)
            } else {
                (
                    RecoveryState::Unknown,
                    vec!["recovery fields were absent".to_owned()],
                )
            };
            if duplicate_unhealthy[card_index] {
                state = RecoveryState::Unhealthy;
                reasons.push("duplicate recovery field included an unhealthy fact".to_owned());
            }
            RecoveryCard {
                id: if card.id.is_empty() || has_terminal_control(&card.id) {
                    "gpu-unknown".to_owned()
                } else {
                    bounded_value(&card.id)
                },
                state,
                reasons,
            }
        })
        .collect();
    if expected_gpus > 0 && recovery_cards.len() != expected_gpus as usize {
        malformed = true;
    }
    let mut identities = Vec::with_capacity(recovery_cards.len());
    for card in &recovery_cards {
        if identities.iter().any(|seen| seen == &card.id) {
            malformed = true;
        } else {
            identities.push(card.id.clone());
        }
    }
    if malformed {
        mark_cards_unknown(
            &mut recovery_cards,
            "recovery fallback framing was incomplete",
        );
    }
    (recovery_cards, malformed, saw_card)
}

#[cfg(feature = "system")]
fn is_gpu_header(line: &str) -> bool {
    if !line.starts_with("GPU ") || line.contains(" : ") {
        return false;
    }
    let body = line[4..].trim();
    !body.is_empty() && !body.eq_ignore_ascii_case("recovery action")
}

#[cfg(feature = "system")]
fn split_csv(line: &str) -> Option<Vec<String>> {
    let characters: Vec<char> = line.chars().collect();
    let mut fields = Vec::new();
    let mut index = 0;
    loop {
        let mut value = String::new();
        if characters.get(index) == Some(&'"') {
            index += 1;
            let mut closed = false;
            while index < characters.len() {
                match characters[index] {
                    '"' if characters.get(index + 1) == Some(&'"') => {
                        value.push('"');
                        index += 2;
                    }
                    '"' => {
                        closed = true;
                        index += 1;
                        break;
                    }
                    character => {
                        value.push(character);
                        index += 1;
                    }
                }
            }
            if !closed {
                return None;
            }
            while matches!(characters.get(index), Some(' ' | '\t')) {
                index += 1;
            }
            if index < characters.len() && characters[index] != ',' {
                return None;
            }
        } else {
            while index < characters.len() && characters[index] != ',' {
                if characters[index] == '"' {
                    return None;
                }
                value.push(characters[index]);
                index += 1;
            }
        }
        fields.push(value.trim().to_owned());
        if index == characters.len() {
            break;
        }
        index += 1;
        if index == characters.len() {
            fields.push(String::new());
            break;
        }
    }
    Some(fields)
}

#[cfg(feature = "system")]
fn framed(text: &str) -> bool {
    !text.is_empty() && text.ends_with('\n') && !text.contains('\0')
}

#[cfg(feature = "system")]
fn is_na(value: &str) -> bool {
    matches!(value.trim(), "N/A" | "[N/A]")
}

#[cfg(feature = "system")]
fn has_terminal_control(value: &str) -> bool {
    value.chars().any(char::is_control)
}

#[cfg(feature = "system")]
fn has_unsafe_line_control(value: &str) -> bool {
    value
        .chars()
        .any(|character| character.is_control() && character != '\t')
}

#[cfg(feature = "system")]
fn mark_cards_unknown(cards: &mut [RecoveryCard], reason: &str) {
    for card in cards {
        if card.state != RecoveryState::Unhealthy {
            card.state = RecoveryState::Unknown;
            if !card.reasons.iter().any(|existing| existing == reason) {
                card.reasons.push(reason.to_owned());
            }
        }
    }
}

fn bounded_value(value: &str) -> String {
    let mut bounded = String::new();
    let mut count = 0;
    let mut truncated = false;
    for character in value.trim().chars() {
        if character.is_control() {
            continue;
        }
        if count == 96 {
            truncated = true;
            break;
        }
        bounded.push(character);
        count += 1;
    }
    if truncated {
        bounded.push('…');
    }
    bounded
}

fn bound_reason(reason: &str) -> String {
    bounded_value(reason)
}

#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod folded_tests {
    use super::*;
    use crate::placement_read::Sections;

    fn target() -> Host {
        Host {
            name: "folded".to_owned(),
            addr: "unused.invalid".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 1,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    fn observation(stdout: &str, exit: i32) -> ExecOutcome {
        ExecOutcome {
            stdout: stdout.to_owned(),
            exit: Some(exit),
            ..ExecOutcome::default()
        }
    }

    fn csv() -> Sections {
        [
            ("readiness", "ready\n"),
            ("help", "gpu_recovery_action\n"),
            ("fields", "gpu_recovery_action\n"),
            ("query", "0, GPU-folded, None\n"),
        ]
        .into_iter()
        .map(|(name, text)| (name.to_owned(), observation(text, 0)))
        .collect()
    }

    #[test]
    fn folded_readiness_distinguishes_absent_tools_and_unsupported_timeouts() {
        for (text, expected) in [
            ("absent\n", RecoveryState::Unsupported),
            ("no_timeout\n", RecoveryState::Unknown),
            ("no_numeric_timeout\n", RecoveryState::Unknown),
            ("no_numeric_kill_timeout\n", RecoveryState::Unknown),
        ] {
            let mut sections = csv();
            sections.insert("readiness".to_owned(), observation(text, 0));
            assert_eq!(parse_placement(&target(), &sections).state, expected);
        }
        assert_eq!(
            parse_placement(&target(), &Sections::new()).state,
            RecoveryState::Unknown
        );
    }

    #[test]
    fn folded_help_failures_only_fall_back_when_the_vendor_query_is_runnable() {
        for exit in [2, 124, 125, 126, 127] {
            let mut sections = csv();
            sections.insert("help".to_owned(), observation("", exit));
            sections.insert(
                "fallback".to_owned(),
                observation(
                    "GPU 0000:01:00.0\n    UUID : GPU-fallback\n    GPU Recovery Action : Reset\n",
                    0,
                ),
            );
            assert_eq!(
                parse_placement(&target(), &sections).state,
                if exit == 2 {
                    RecoveryState::Unhealthy
                } else {
                    RecoveryState::Unknown
                }
            );
        }
        let mut sections = csv();
        sections.insert("help".to_owned(), observation("name\n", 0));
        sections.insert("fields".to_owned(), observation("\n", 0));
        sections.insert(
            "fallback".to_owned(),
            observation(
                "GPU 0000:01:00.0\n    UUID : GPU-fallback\n    GPU Recovery Action : Reset\n",
                0,
            ),
        );
        assert_eq!(
            parse_placement(&target(), &sections).state,
            RecoveryState::Unhealthy
        );
    }

    #[test]
    fn folded_truncation_and_field_disagreement_cannot_establish_health() {
        assert_eq!(
            parse_placement(&target(), &csv()).state,
            RecoveryState::Healthy
        );
        for name in ["readiness", "help", "fields", "query"] {
            let mut sections = csv();
            sections.get_mut(name).unwrap().truncated = true;
            assert_eq!(
                parse_placement(&target(), &sections).state,
                RecoveryState::Unknown,
                "section={name}"
            );
        }
        let mut sections = csv();
        sections.get_mut("fields").unwrap().stdout = "remapped_rows.pending\n".to_owned();
        assert_eq!(
            parse_placement(&target(), &sections).state,
            RecoveryState::Unknown
        );
        sections.get_mut("help").unwrap().stdout = "gpu_recovery_action".to_owned();
        assert_eq!(
            parse_placement(&target(), &sections).state,
            RecoveryState::Unknown
        );
    }

    #[test]
    fn folded_partial_csv_keeps_an_unhealthy_card_actionable() {
        let mut sections = csv();
        sections.insert("query".to_owned(), observation("0, GPU-folded, Reset\n", 2));
        sections.get_mut("query").unwrap().truncated = true;
        let recovery = parse_placement(&target(), &sections);
        assert_eq!(recovery.state, RecoveryState::Unhealthy);
        assert!(recovery.error.is_some());
        assert_eq!(CapacityPolicy::for_host(&target(), recovery).effective, 0);
    }
}
