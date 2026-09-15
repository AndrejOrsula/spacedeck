//! Plan tokens: the plan-then-confirm rail behind every mutating verb.
//!
//! An agent asks for something destructive, gets back the fully expanded plan
//! and a one-shot token, and has to call again with that token to execute. The
//! round trip is where a human — or the agent's own second thought — gets to
//! read what is about to happen.
//!
//! # What a token actually promises
//!
//! It pins the **expansion**: which jobs, which command strings, which caps, and
//! a bounded lifetime. It deliberately does *not* pin placement for a submit,
//! because placement is recomputed at drain time by design. Somebody approving
//! "12 jobs on queue1–8" is approving the job set, and the plan text says so in
//! those words rather than implying host-level approval it cannot keep.
//!
//! # Why tokens live on disk
//!
//! `spacedeck mcp --stdio` is one process per conversation. A token held in
//! memory would not survive the process that minted it, so the confirm step
//! would have to happen inside a single session — which is exactly the
//! constraint a human reviewing a plan should not be under. On disk, beside the
//! audit log, a plan can be approved minutes later or by a different face
//! entirely, and it can be revoked.
//!
//! The store is a directory of one file per token, not a single file, so two
//! concurrent faces cannot lose each other's writes, and consuming a token is a
//! `remove_file` — atomic, and therefore genuinely one-shot.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[cfg(feature = "system")]
use hmac::{Hmac, KeyInit as _, Mac as _};
#[cfg(feature = "system")]
use sha2::Sha256;

/// How long a minted plan stays valid.
///
/// Long enough for a human to read a twelve-job plan and answer, short enough
/// that an approval cannot be banked and spent against a fleet that has since
/// changed underneath it.
pub const DEFAULT_TTL_SECS: u64 = 900;

/// Maximum bytes in one private stored approval record.
pub const MAX_STORED_PLAN_BYTES: u64 = 8 * 1024 * 1024;
/// Maximum directory entries examined by one pending-approval scan.
pub const MAX_PENDING_PLAN_ENTRIES: usize = 8192;
/// Maximum record bytes read by one pending-approval scan.
pub const MAX_PENDING_PLAN_BYTES: u64 = 32 * 1024 * 1024;

/// Version of the private approval record.
const STORED_PLAN_VERSION: u16 = 2;
/// Version of the canonical approval binding.
const APPROVAL_BINDING_VERSION: u16 = 1;
/// Domain separator for approval fingerprints.
const APPROVAL_BINDING_DOMAIN: &str = "spacedeck/plan-approval";
/// Number of bytes in each private per-plan HMAC key.
#[cfg(feature = "system")]
const APPROVAL_KEY_LEN: usize = 32;

/// Private effective material for a `run` approval.
///
/// Every mutating face builds this from the same typed inputs before it calls
/// [`check`]. The resulting value belongs in [`Gate::payload`], which is
/// intentionally private approval material even though that compatibility
/// field remains public on `Gate`. Callers must not put it in a response,
/// audit summary or log. In particular, `secret_env` values are included so a
/// token cannot be reused with a different credential, but they never enter a
/// public [`Plan`].
#[cfg(feature = "system")]
#[derive(Debug, Clone, Copy)]
struct EffectiveRunLimits {
    max_hosts_per_op: usize,
    max_jobs_per_manifest: usize,
    max_running_per_manifest: usize,
    max_tenants: usize,
    autoconfirm_max_hosts: usize,
}

#[cfg(feature = "system")]
impl From<&crate::inventory::Limits> for EffectiveRunLimits {
    fn from(limits: &crate::inventory::Limits) -> Self {
        Self {
            max_hosts_per_op: limits.max_hosts_per_op,
            max_jobs_per_manifest: limits.max_jobs_per_manifest,
            max_running_per_manifest: limits.max_running_per_manifest,
            max_tenants: limits.max_tenants,
            autoconfirm_max_hosts: limits.autoconfirm_max_hosts,
        }
    }
}

/// Builds the canonical private payload for a `run` plan gate.
///
/// `Script` and `RunOptions` are borrowed so the same effective values can be
/// passed to rendering and execution after the gate. Target identities are
/// copied into the payload because they commonly come from a temporary
/// transport-resolution result. Their order must match the resolved host
/// order supplied to the gate.
#[cfg(feature = "system")]
pub struct RunApproval<'a> {
    script: &'a crate::render::Script,
    options: &'a crate::exec::RunOptions,
    limits: EffectiveRunLimits,
    target_identities: &'a [serde_json::Value],
}

#[cfg(feature = "system")]
impl<'a> RunApproval<'a> {
    /// Starts a run approval from the exact script and effective options that
    /// will be sent to the targets.
    #[must_use]
    pub fn new(
        script: &'a crate::render::Script,
        options: &'a crate::exec::RunOptions,
        limits: &'a crate::inventory::Limits,
        target_identities: &'a [serde_json::Value],
    ) -> Self {
        Self {
            script,
            options,
            limits: limits.into(),
            target_identities,
        }
    }

    /// Describes the effective run without exposing environment values or
    /// transport credentials. Command arguments are public execution metadata.
    #[must_use]
    pub fn summary(&self, recorded: &[String], hosts: &[String]) -> String {
        let names = self
            .script
            .env
            .iter()
            .chain(&self.script.secret_env)
            .map(|(name, _)| name.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let directory = self
            .script
            .cwd
            .as_deref()
            .map_or_else(|| "target default".to_owned(), |cwd| format!("{cwd:?}"));
        format!(
            "run {} on {} host(s): {}; directory: {}; environment names: {:?}; timeout: {}; concurrency: {}; retries: {}",
            crate::render::sh_display(recorded),
            hosts.len(),
            hosts.join(", "),
            directory,
            names,
            // Zero is "no limit" on every face; `0ns` read as a limit of
            // nothing at all.
            if self.options.timeout.is_zero() {
                "none".to_owned()
            } else {
                format!("{:?}", self.options.timeout)
            },
            self.options.max_concurrent.max(1),
            self.options.retries,
        )
    }

    /// Returns the private value to assign to [`Gate::payload`].
    ///
    /// The value contains secret environment values by design. Keep it inside
    /// the gate/check/execute path; public plan projection drops it before
    /// serialization. Per-call supervision nonces are deliberately reduced to
    /// their protocol mode: a fresh nonce is an execution handle, not a change to
    /// the approved operation, and binding it would make independently created
    /// default options impossible to confirm.
    #[must_use]
    pub fn payload(&self) -> serde_json::Value {
        let options = self.options;
        serde_json::json!({
            "kind": "run",
            "script": {
                "argv": self.script.argv,
                "body": self.script.body,
                "cwd": self.script.cwd,
                "env": self.script.env,
                "secret_env": self.script.secret_env,
                "supervise": supervision_mode(self.script.supervise.as_ref()),
            },
            "options": {
                "max_concurrent": options.max_concurrent.max(1),
                "timeout": duration_value(options.timeout),
                "retries": options.retries,
                "retry_backoff": duration_value(options.retry_backoff),
                "supervision": supervision_mode(options.supervision.as_ref()),
                "aggregate_output_bytes": options.aggregate_output_bytes,
            },
            "limits": {
                "max_hosts_per_op": self.limits.max_hosts_per_op,
                "max_jobs_per_manifest": self.limits.max_jobs_per_manifest,
                "max_running_per_manifest": self.limits.max_running_per_manifest,
                "max_tenants": self.limits.max_tenants,
                "autoconfirm_max_hosts": self.limits.autoconfirm_max_hosts,
            },
            "output_bounds": {
                "per_host_bytes": crate::transport::OUTPUT_CEILING_BYTES,
                "stream_chunk_bytes": crate::transport::STREAM_CHUNK_CEILING_BYTES,
                "line_remainder_bytes": crate::transport::LINE_REMAINDER_CEILING_BYTES,
            },
            "target_identities": self.target_identities,
        })
    }
}

#[cfg(feature = "system")]
fn duration_value(duration: std::time::Duration) -> serde_json::Value {
    serde_json::json!({
        "secs": duration.as_secs(),
        "nanos": duration.subsec_nanos(),
    })
}

#[cfg(feature = "system")]
fn supervision_mode(token: Option<&String>) -> &'static str {
    if token.is_some() {
        "process-group-v1"
    } else {
        "none"
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// A plan awaiting confirmation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    /// Contract version.
    pub schema: String,
    /// The token itself — the id and the secret are the same string, because a
    /// plan is not a capability worth stealing separately from the file it
    /// lives in.
    pub token: String,
    /// Which verb this plan is for. A token minted for `run` cannot confirm a
    /// `submit`.
    pub action: String,
    /// Human-readable expansion: exactly what will happen, in words.
    pub summary: String,
    /// The hosts the expansion resolved to at mint time.
    pub hosts: Vec<String>,
    /// The verb's own arguments, retained as a source-compatible
    /// compatibility slot. It is always `null` in values returned by this
    /// module and is absent from JSON; the private stored record contains only
    /// a keyed binding of the effective request.
    #[cfg_attr(feature = "schema", schemars(skip))]
    #[serde(skip)]
    pub payload: serde_json::Value,
    /// Unix seconds when this was minted.
    pub minted_at: u64,
    /// Unix seconds after which it is refused.
    pub expires_at: u64,
}

impl Plan {
    /// Whether this plan is past its lifetime, given the current time.
    #[must_use]
    pub fn is_expired(&self, now: u64) -> bool {
        now >= self.expires_at
    }
}

/// The on-disk representation of an approval.
///
/// This type intentionally remains private. Its payload is not retained at
/// all: confirmation receives the effective payload again and verifies it
/// against `binding_fingerprint` using the private key. Keeping this shape
/// separate from [`Plan`] prevents a future public serializer from growing a
/// secret-bearing field by accident.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredPlan {
    /// Private storage format version.
    version: u16,
    /// Public contract schema this record belongs to.
    schema: String,
    /// The public token identifier.
    token: String,
    /// The action this token authorises.
    action: String,
    /// Public human-readable explanation.
    summary: String,
    /// Public resolved target set.
    hosts: Vec<String>,
    /// Unix seconds when this was minted.
    minted_at: u64,
    /// Unix seconds after which it is refused.
    expires_at: u64,
    /// Private per-plan HMAC key, retained for confirmation after restart.
    binding_key: Vec<u8>,
    /// HMAC-SHA256 of the canonical effective request.
    binding_fingerprint: Vec<u8>,
    /// The approved matrix points for a `resume` request.
    ///
    /// Resume is the one operation whose effective request may legitimately
    /// become smaller between planning and confirmation: jobs can finish while
    /// an agent is reading the preview. Keep the original point set private so
    /// confirmation can prove that the recomputed set is a subset without
    /// retaining the full (possibly secret-bearing) payload.
    #[serde(default)]
    approved_remaining: Option<Vec<u64>>,
}

impl std::fmt::Debug for StoredPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredPlan")
            .field("version", &self.version)
            .field("schema", &self.schema)
            .field("action", &self.action)
            .field("hosts", &self.hosts)
            .field("minted_at", &self.minted_at)
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "system")]
struct StoredPlanInput<'a> {
    action: &'a str,
    summary: &'a str,
    hosts: &'a [String],
    on: &'a str,
    argv: &'a [String],
    payload: serde_json::Value,
    autoconfirm_max_hosts: usize,
}

impl StoredPlan {
    #[cfg(feature = "system")]
    fn new(input: &StoredPlanInput<'_>, ttl_secs: u64, now: u64) -> Result<Self, PlanError> {
        let binding_key = mint_binding_key();
        let binding = canonical_binding_parts(
            input.action,
            input.on,
            input.hosts,
            input.argv,
            &input.payload,
            input.autoconfirm_max_hosts,
        )?;
        let binding_fingerprint = sign_binding(&binding, &binding_key)?;
        Ok(Self {
            version: STORED_PLAN_VERSION,
            schema: crate::contract::SCHEMA.to_owned(),
            token: mint_token(),
            action: input.action.to_owned(),
            summary: input.summary.to_owned(),
            hosts: input.hosts.to_vec(),
            minted_at: now,
            expires_at: now.saturating_add(ttl_secs),
            binding_key,
            binding_fingerprint,
            approved_remaining: (input.action == "resume")
                .then(|| resume_remaining(&input.payload))
                .flatten(),
        })
    }

    fn validate(&self, offered_token: &str) -> Result<Self, PlanError> {
        if self.version != STORED_PLAN_VERSION {
            return Err(PlanStore::unsupported(
                offered_token,
                format!("version {}", self.version),
            ));
        }
        if self.schema != crate::contract::SCHEMA {
            // Never echo an untrusted stored string through a public error:
            // the old record may itself contain material a caller must not
            // receive.
            return Err(PlanStore::unsupported(offered_token, "schema"));
        }
        if self.token != offered_token {
            return Err(PlanStore::unsupported(offered_token, "token mismatch"));
        }
        if self.binding_key.len() != APPROVAL_KEY_LEN
            || self.binding_fingerprint.len() != sha256_output_len()
        {
            return Err(PlanStore::unsupported(offered_token, "invalid binding"));
        }
        Ok(self.clone())
    }

    fn is_expired(&self, now: u64) -> bool {
        now >= self.expires_at
    }

    fn public(&self) -> Plan {
        Plan {
            schema: self.schema.clone(),
            token: self.token.clone(),
            action: self.action.clone(),
            summary: self.summary.clone(),
            hosts: self.hosts.clone(),
            // Compatibility slot only; the private request never leaves the
            // stored record and is not reconstructed for public callers.
            payload: serde_json::Value::Null,
            minted_at: self.minted_at,
            expires_at: self.expires_at,
        }
    }

    #[cfg(feature = "system")]
    fn binding_matches(&self, binding: &[u8]) -> Result<bool, PlanError> {
        verify_binding(binding, &self.binding_key, &self.binding_fingerprint)
    }

    #[cfg(feature = "system")]
    fn binding_matches_resume(
        &self,
        request: &Gate<'_>,
        autoconfirm_max_hosts: usize,
    ) -> Result<bool, PlanError> {
        if request.action != "resume" {
            return Ok(false);
        }
        let Some(approved) = self.approved_remaining.as_deref() else {
            return Ok(false);
        };
        let Some(payload) = normalized_resume_payload(&request.payload, approved) else {
            return Ok(false);
        };
        let binding = canonical_binding_parts(
            request.action,
            request.on,
            request.hosts,
            &request.argv,
            &payload,
            autoconfirm_max_hosts,
        )?;
        self.binding_matches(&binding)
    }
}

fn sha256_output_len() -> usize {
    32
}

/// Reads the resumable point set from the private approval payload.
///
/// The server emits `remaining` as a JSON array of matrix indices. Invalid or
/// duplicated values are treated as unavailable subset metadata; the normal
/// HMAC comparison still protects such a request as an exact binding.
#[cfg(feature = "system")]
fn resume_remaining(payload: &serde_json::Value) -> Option<Vec<u64>> {
    let values = payload.get("remaining")?.as_array()?;
    let mut remaining = Vec::with_capacity(values.len());
    for value in values {
        let index = value.as_u64()?;
        if remaining.contains(&index) {
            return None;
        }
        remaining.push(index);
    }
    Some(remaining)
}

/// Replaces the current `resume` point set with the approved one for the
/// canonical comparison, after proving that the current set only shrank.
#[cfg(feature = "system")]
fn normalized_resume_payload(
    payload: &serde_json::Value,
    approved: &[u64],
) -> Option<serde_json::Value> {
    let current = resume_remaining(payload)?;
    if !current.iter().all(|index| approved.contains(index)) {
        return None;
    }
    let mut normalized = payload.clone();
    let object = normalized.as_object_mut()?;
    object.insert("remaining".to_owned(), serde_json::to_value(approved).ok()?);
    Some(normalized)
}

#[cfg(feature = "system")]
fn canonical_binding(
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
) -> Result<Vec<u8>, PlanError> {
    canonical_binding_parts(
        request.action,
        request.on,
        request.hosts,
        &request.argv,
        &request.payload,
        autoconfirm_max_hosts,
    )
}

#[cfg(feature = "system")]
fn canonical_binding_parts(
    action: &str,
    on: &str,
    hosts: &[String],
    argv: &[String],
    payload: &serde_json::Value,
    autoconfirm_max_hosts: usize,
) -> Result<Vec<u8>, PlanError> {
    let value = serde_json::json!({
        "action": action,
        "argv": argv,
        "autoconfirm_max_hosts": autoconfirm_max_hosts,
        "domain": APPROVAL_BINDING_DOMAIN,
        "hosts": hosts,
        "on": on,
        "payload": payload,
        "schema": crate::contract::SCHEMA,
        "version": APPROVAL_BINDING_VERSION,
    });
    canonical_json(&value).map_err(|error| PlanError::Io {
        path: "approval binding".to_owned(),
        message: error,
    })
}

/// Writes JSON in a deterministic form. `serde_json::Map` is currently sorted
/// by default, but sorting here makes the approval contract independent of
/// that implementation detail (and of a future `preserve_order` feature).
#[cfg(feature = "system")]
fn canonical_json(value: &serde_json::Value) -> Result<Vec<u8>, String> {
    fn write(value: &serde_json::Value, output: &mut Vec<u8>) -> Result<(), String> {
        match value {
            serde_json::Value::Null => output.extend_from_slice(b"null"),
            serde_json::Value::Bool(value) => {
                output.extend_from_slice(if *value { b"true" } else { b"false" });
            }
            serde_json::Value::Number(value) => {
                output.extend_from_slice(value.to_string().as_bytes());
            }
            serde_json::Value::String(value) => {
                let encoded = serde_json::to_vec(value).map_err(|error| error.to_string())?;
                output.extend_from_slice(&encoded);
            }
            serde_json::Value::Array(values) => {
                output.push(b'[');
                for (index, value) in values.iter().enumerate() {
                    if index > 0 {
                        output.push(b',');
                    }
                    write(value, output)?;
                }
                output.push(b']');
            }
            serde_json::Value::Object(values) => {
                let mut keys: Vec<&String> = values.keys().collect();
                keys.sort_unstable();
                output.push(b'{');
                for (index, key) in keys.into_iter().enumerate() {
                    if index > 0 {
                        output.push(b',');
                    }
                    let encoded = serde_json::to_vec(key).map_err(|error| error.to_string())?;
                    output.extend_from_slice(&encoded);
                    output.push(b':');
                    // The key came from `values`, so this lookup cannot fail.
                    let Some(value) = values.get(key) else {
                        return Err("canonical object key disappeared".to_owned());
                    };
                    write(value, output)?;
                }
                output.push(b'}');
            }
        }
        Ok(())
    }

    let mut output = Vec::new();
    write(value, &mut output)?;
    Ok(output)
}

#[cfg(feature = "system")]
fn sign_binding(binding: &[u8], key: &[u8]) -> Result<Vec<u8>, PlanError> {
    type HmacSha256 = Hmac<Sha256>;

    let mut mac = HmacSha256::new_from_slice(key).map_err(|error| PlanError::Io {
        path: "approval binding".to_owned(),
        message: error.to_string(),
    })?;
    mac.update(binding);
    Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(feature = "system")]
fn verify_binding(binding: &[u8], key: &[u8], expected: &[u8]) -> Result<bool, PlanError> {
    type HmacSha256 = Hmac<Sha256>;

    let mut mac = HmacSha256::new_from_slice(key).map_err(|error| PlanError::Io {
        path: "approval binding".to_owned(),
        message: error.to_string(),
    })?;
    mac.update(binding);
    Ok(mac.verify_slice(expected).is_ok())
}

#[cfg(feature = "system")]
fn mint_binding_key() -> Vec<u8> {
    let first = ulid::Ulid::generate().to_bytes();
    let second = ulid::Ulid::generate().to_bytes();
    let mut key = Vec::with_capacity(APPROVAL_KEY_LEN);
    key.extend_from_slice(&first);
    key.extend_from_slice(&second);
    key
}

/// Errors from the plan store.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// No such token, or it has already been spent.
    ///
    /// The two are deliberately one error: a token is one-shot, so "already
    /// used" and "never existed" are the same answer to the only question that
    /// matters — this call is not authorised.
    #[error("plan token {token:?} is unknown, already used, or revoked")]
    Unknown {
        /// The token that was offered.
        token: String,
    },
    /// The token was valid but is past its lifetime.
    #[error("plan token {token:?} expired; make the plan again and re-read it")]
    Expired {
        /// The token that was offered.
        token: String,
    },
    /// The token was minted for a different verb.
    #[error("plan token {token:?} was minted for {minted_for:?}, not {offered_for:?}")]
    WrongAction {
        /// The token that was offered.
        token: String,
        /// What it was minted for.
        minted_for: String,
        /// What it was offered for.
        offered_for: String,
    },
    /// The stored record predates the private approval format or uses a
    /// format this release does not understand.
    #[error(
        "plan token {token:?} uses unsupported approval format {format:?}; make the plan again"
    )]
    Unsupported {
        /// The token whose record could not be used.
        token: String,
        /// A safe format label, never the record body.
        format: String,
    },
    /// The stored record is valid, but the confirming request differs from
    /// the request that was approved. A confirming call spends this token.
    #[error("plan token {token:?} does not match the approved request: {difference}")]
    BindingMismatch {
        /// The token that was offered.
        token: String,
        /// How many hosts were approved.
        approved: usize,
        /// How many hosts the confirming request names.
        asked: usize,
        /// What differs, as far as the public summaries can say it: both
        /// summaries when they differ, otherwise that the difference is in
        /// something a summary does not show. The private binding is a keyed
        /// hash and cannot name a field, so this is the most the store knows.
        difference: String,
    },
    /// The store could not be read or written.
    #[error("cannot use the plan store at {path}: {message}")]
    Io {
        /// Where the store is.
        path: String,
        /// The operating system's message.
        message: String,
    },
}

/// What differs between an approved call and the one confirming it, in words.
///
/// Only public text is compared — the summary a plan already shows to anyone
/// who may list plans — so naming the difference reveals nothing the token
/// did not. Summaries describe the effective call (command, hosts, directory,
/// environment names, limits), so a changed command shows as two summaries
/// that differ there; a changed secret value or an argument no summary
/// renders is said to be one.
#[cfg(feature = "system")]
fn binding_difference(approved: &str, asked: &str) -> String {
    if approved == asked {
        "what differs is not in the plan summary (for example a secret environment value)"
            .to_owned()
    } else {
        format!("it approved \"{approved}\", and this call is \"{asked}\"")
    }
}

/// A directory of pending plans.
#[derive(Debug, Clone)]
pub struct PlanStore {
    dir: PathBuf,
}

impl PlanStore {
    /// Opens a store at an explicit directory.
    #[must_use]
    pub fn at(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// The conventional location, beside the audit log.
    #[must_use]
    pub fn default_path() -> Option<PathBuf> {
        crate::audit::AuditLog::default_path()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .map(|p| p.join("plans"))
    }

    /// Opens the conventional store, if a home directory can be determined.
    #[must_use]
    pub fn discover() -> Option<Self> {
        Self::default_path().map(Self::at)
    }

    /// Where this store keeps its files.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.dir
    }

    fn file(&self, token: &str) -> Result<PathBuf, PlanError> {
        // A token becomes a filename, so it is validated rather than trusted:
        // these arrive from agents and from HTTP requests, and `../../` is the
        // obvious thing to send.
        let usable = !token.is_empty()
            && token.len() <= 64
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
        if !usable {
            return Err(PlanError::Unknown {
                token: token.to_owned(),
            });
        }
        Ok(self.dir.join(format!("{token}.json")))
    }

    /// All files in a store share one stable lock. The path is intentionally a
    /// synthetic sibling name: locking one token file would not serialize a
    /// directory scan or a second token's publication.
    fn lock_target(&self) -> PathBuf {
        self.dir.join("plans")
    }

    fn io_error(&self, error: impl std::fmt::Display) -> PlanError {
        PlanError::Io {
            path: self.dir.display().to_string(),
            message: error.to_string(),
        }
    }

    fn directory_exists(&self) -> Result<bool, PlanError> {
        match std::fs::metadata(&self.dir) {
            Ok(metadata) if metadata.is_dir() => Ok(true),
            Ok(_) => Err(self.io_error("plan store path is not a directory")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(self.io_error(error)),
        }
    }

    #[cfg(feature = "system")]
    fn acquire_lock(&self) -> Result<crate::statedir::StateLock, PlanError> {
        crate::statedir::StateLock::acquire(&self.lock_target())
            .map_err(|error| self.io_error(error))
    }

    #[cfg(feature = "system")]
    fn with_lock<T>(
        &self,
        operation: impl FnOnce() -> Result<T, PlanError>,
    ) -> Result<T, PlanError> {
        let lock = self.acquire_lock()?;
        let result = operation();
        let release = lock.release();
        if result.is_ok() {
            release.map_err(|error| self.io_error(error))?;
        }
        result
    }

    fn unsupported(token: &str, format: impl Into<String>) -> PlanError {
        PlanError::Unsupported {
            token: token.to_owned(),
            format: format.into(),
        }
    }

    fn stored_from_body(token: &str, body: &str) -> Result<StoredPlan, PlanError> {
        let stored = serde_json::from_str::<StoredPlan>(body)
            .map_err(|_| Self::unsupported(token, "legacy or malformed"))?;
        stored.validate(token)
    }

    fn read_stored_locked(&self, token: &str) -> Result<StoredPlan, PlanError> {
        let mut remaining = MAX_STORED_PLAN_BYTES;
        self.read_stored_with_budget(token, &mut remaining)
    }

    fn read_stored_with_budget(
        &self,
        token: &str,
        remaining: &mut u64,
    ) -> Result<StoredPlan, PlanError> {
        use std::io::Read as _;

        let path = self.file(token)?;
        let metadata = std::fs::symlink_metadata(&path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                PlanError::Unknown {
                    token: token.to_owned(),
                }
            } else {
                self.io_error(error)
            }
        })?;
        if metadata.file_type().is_symlink() {
            return Err(Self::unsupported(token, "symlinked record"));
        }
        if !metadata.is_file() {
            return Err(self.io_error("plan record is not a regular file"));
        }
        let read_limit = MAX_STORED_PLAN_BYTES.min(*remaining);
        if metadata.len() > read_limit {
            return Err(self.io_error("plan record exceeds the remaining input budget"));
        }
        let file = std::fs::File::open(&path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                PlanError::Unknown {
                    token: token.to_owned(),
                }
            } else {
                self.io_error(error)
            }
        })?;
        // Bound the read as well as the metadata check: a cooperating writer
        // is locked out, but growth by an older writer must not defeat the cap.
        let mut body = String::new();
        file.take(read_limit + 1)
            .read_to_string(&mut body)
            .map_err(|error| self.io_error(error))?;
        if body.len() as u64 > read_limit {
            return Err(self.io_error("plan record exceeds the remaining input budget"));
        }
        *remaining -= body.len() as u64;
        Self::stored_from_body(token, &body)
    }

    #[cfg(feature = "system")]
    fn persist(&self, stored: &StoredPlan) -> Result<Plan, PlanError> {
        let path = self.file(&stored.token)?;
        let body = serde_json::to_vec(&stored).map_err(|error| self.io_error(error))?;
        if body.len() as u64 > MAX_STORED_PLAN_BYTES {
            return Err(self.io_error("plan record exceeds the 8 MiB input budget"));
        }
        crate::statedir::create_private_dir(&self.dir).map_err(|error| self.io_error(error))?;
        self.with_lock(|| {
            // The stable store lock is held by this function. No-clobber
            // publication also protects the record if an older/uncooperating
            // writer races the token filename during publication.
            crate::statedir::publish_private_noclobber(&path, &body)
                .map_err(|error| self.io_error(error))?;
            Ok(stored.public())
        })
    }

    /// Mints a plan and stores it, returning the stored record.
    ///
    /// # Errors
    ///
    /// [`PlanError::Io`] when the store cannot be written.
    #[cfg(feature = "system")]
    pub fn mint(
        &self,
        action: &str,
        summary: &str,
        hosts: &[String],
        payload: serde_json::Value,
        ttl_secs: u64,
        now: u64,
    ) -> Result<Plan, PlanError> {
        let input = StoredPlanInput {
            action,
            summary,
            hosts,
            on: "",
            argv: &[],
            payload,
            autoconfirm_max_hosts: usize::MAX,
        };
        let stored = StoredPlan::new(&input, ttl_secs, now)?;
        self.persist(&stored)
    }

    #[cfg(feature = "system")]
    fn mint_for_gate(
        &self,
        request: &Gate<'_>,
        autoconfirm_max_hosts: usize,
        now: u64,
    ) -> Result<Plan, PlanError> {
        let input = StoredPlanInput {
            action: request.action,
            summary: request.summary,
            hosts: request.hosts,
            on: request.on,
            argv: &request.argv,
            payload: request.payload.clone(),
            autoconfirm_max_hosts,
        };
        let stored = StoredPlan::new(&input, DEFAULT_TTL_SECS, now)?;
        self.persist(&stored)
    }

    /// Reads a plan without spending it.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`] or [`PlanError::Expired`].
    pub fn peek(&self, token: &str, now: u64) -> Result<Plan, PlanError> {
        if !self.directory_exists()? {
            return Err(PlanError::Unknown {
                token: token.to_owned(),
            });
        }
        self.with_lock(|| {
            let stored = self.read_stored_locked(token)?;
            if stored.is_expired(now) {
                return Err(PlanError::Expired {
                    token: token.to_owned(),
                });
            }
            Ok(stored.public())
        })
    }

    /// Spends a plan: reads it, checks it, and removes it.
    ///
    /// The removal happens *before* the caller acts, and that ordering is the
    /// point. A token spent after a successful action would let a crash between
    /// action and cleanup leave a live token for work already done — and the
    /// retry would do it twice.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`], [`PlanError::Expired`] or
    /// [`PlanError::WrongAction`].
    pub fn consume(&self, token: &str, action: &str, now: u64) -> Result<Plan, PlanError> {
        if !self.directory_exists()? {
            return Err(PlanError::Unknown {
                token: token.to_owned(),
            });
        }
        self.with_lock(|| {
            let stored = self.read_stored_locked(token)?;
            if stored.is_expired(now) {
                return Err(PlanError::Expired {
                    token: token.to_owned(),
                });
            }
            if stored.action != action {
                return Err(PlanError::WrongAction {
                    token: token.to_owned(),
                    minted_for: stored.action,
                    offered_for: action.to_owned(),
                });
            }
            self.remove_locked(token)?;
            Ok(stored.public())
        })
    }

    #[cfg(feature = "system")]
    fn consume_for_gate(
        &self,
        request: &Gate<'_>,
        autoconfirm_max_hosts: usize,
        now: u64,
    ) -> Result<Plan, PlanError> {
        if !self.directory_exists()? {
            return Err(PlanError::Unknown {
                token: request.token.unwrap_or_default().to_owned(),
            });
        }
        let token = request.token.unwrap_or_default();
        self.with_lock(|| {
            let stored = self.read_stored_locked(token)?;
            if stored.is_expired(now) {
                return Err(PlanError::Expired {
                    token: token.to_owned(),
                });
            }
            if stored.action != request.action {
                return Err(PlanError::WrongAction {
                    token: token.to_owned(),
                    minted_for: stored.action,
                    offered_for: request.action.to_owned(),
                });
            }
            let binding = canonical_binding(request, autoconfirm_max_hosts)?;
            let matches = if stored.binding_matches(&binding)? {
                true
            } else {
                // `resume` may lose already-finished points while the caller
                // reads a plan. The fallback binds the original point set and
                // accepts only a recomputed subset; every other field remains
                // covered by the same HMAC.
                stored.binding_matches_resume(request, autoconfirm_max_hosts)?
            };
            let plan = stored.public();
            // Spend after checking the action, but before returning a
            // same-action mismatch. This preserves the one-shot contract: a
            // caller cannot try payload variations against one approval.
            self.remove_locked(token)?;
            if !matches {
                return Err(PlanError::BindingMismatch {
                    token: token.to_owned(),
                    approved: stored.hosts.len(),
                    asked: request.hosts.len(),
                    difference: binding_difference(&stored.summary, request.summary),
                });
            }
            Ok(plan)
        })
    }

    #[cfg(feature = "system")]
    fn remove_locked(&self, token: &str) -> Result<(), PlanError> {
        let path = self.file(token)?;
        std::fs::remove_file(&path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                PlanError::Unknown {
                    token: token.to_owned(),
                }
            } else {
                self.io_error(error)
            }
        })?;
        // Removing the name is the one-shot boundary. Flush the directory
        // entry before reporting success so a crash cannot resurrect a token
        // that this call already consumed or revoked.
        crate::statedir::sync_parent_dir(&self.dir).map_err(|error| self.io_error(error))
    }

    /// Removes a plan without using it.
    ///
    /// # Errors
    ///
    /// [`PlanError::Unknown`] when there is nothing to revoke.
    pub fn revoke(&self, token: &str) -> Result<(), PlanError> {
        if !self.directory_exists()? {
            return Err(PlanError::Unknown {
                token: token.to_owned(),
            });
        }
        self.with_lock(|| self.remove_locked(token))
    }

    /// Every plan still pending, expired ones removed on the way.
    ///
    /// Garbage collection happens here rather than on a timer because there is
    /// no daemon to run a timer in, and a store nobody lists is a store nobody
    /// is filling either.
    ///
    /// # Errors
    ///
    /// [`PlanError::Io`] when the directory cannot be read.
    pub fn pending(&self, now: u64) -> Result<Vec<Plan>, PlanError> {
        // A store that has never been written to is empty, not broken.
        if !self.directory_exists()? {
            return Ok(Vec::new());
        }
        self.with_lock(|| {
            let entries = std::fs::read_dir(&self.dir).map_err(|error| self.io_error(error))?;
            let mut out = Vec::new();
            let mut remaining = MAX_PENDING_PLAN_BYTES;
            for (index, entry) in entries.enumerate() {
                if index >= MAX_PENDING_PLAN_ENTRIES {
                    return Err(self.io_error("pending-plan directory entry budget exhausted"));
                }
                let path = entry.map_err(|error| self.io_error(error))?.path();
                if path.extension().and_then(std::ffi::OsStr::to_str) != Some("json") {
                    continue;
                }
                let Some(token) = path.file_stem().and_then(std::ffi::OsStr::to_str) else {
                    continue;
                };
                let stored = match self.read_stored_with_budget(token, &mut remaining) {
                    Ok(stored) => stored,
                    Err(PlanError::Unknown { .. } | PlanError::Unsupported { .. }) => {
                        // A concurrent consume may remove a record, while
                        // legacy, malformed and unsupported records are never
                        // returned as executable/public plans. They remain on
                        // disk for an operator to inspect or revoke explicitly.
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                if stored.is_expired(now) {
                    match self.remove_locked(token) {
                        Ok(()) | Err(PlanError::Unknown { .. }) => {}
                        Err(error) => return Err(error),
                    }
                    continue;
                }
                out.push(stored.public());
            }
            out.sort_by(|left, right| {
                left.minted_at
                    .cmp(&right.minted_at)
                    .then_with(|| left.token.cmp(&right.token))
            });
            Ok(out)
        })
    }
}

#[must_use]
/// One mutating call, as the gate reads it.
///
/// The fields are what a person needs to approve the call and what a token has
/// to be bound to, which are the same list.
#[derive(Clone)]
pub struct Gate<'a> {
    /// Which face is asking.
    pub face: crate::audit::Face,
    /// The verb, as it appears in the audit trail and in the token's scope.
    pub action: &'a str,
    /// A token from a previous plan, if this is the confirming call.
    pub token: Option<&'a str>,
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
    pub payload: serde_json::Value,
    /// Force the planning round trip even when the host count is below the
    /// automatic-confirmation cap. This is an explicit request mode; it is
    /// never inferred from the payload or an ignored request field.
    pub plan_only: bool,
}

impl std::fmt::Debug for Gate<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Gate")
            .field("face", &self.face)
            .field("action", &self.action)
            .field("on", &self.on)
            .field("hosts", &self.hosts)
            .field("plan_only", &self.plan_only)
            .field("has_token", &self.token.is_some())
            .finish_non_exhaustive()
    }
}

impl Gate<'_> {
    /// Requests a plan without executing, regardless of host count.
    #[must_use = "use the returned gate when checking the request"]
    pub fn force_plan(mut self) -> Self {
        self.plan_only = true;
        self
    }

    /// Sets the explicit plan-only mode.
    #[must_use = "use the returned gate when checking the request"]
    pub fn with_plan_only(mut self, plan_only: bool) -> Self {
        self.plan_only = plan_only;
        self
    }
}

/// What the gate decided, with the record the caller should append.
///
/// The record comes back rather than being written here because a face may
/// have more to say about who is calling — the server names the MCP client on
/// every entry — and because a core function that writes to the audit log as a
/// side effect is one a test cannot run without a state directory.
#[derive(Debug, Clone)]
pub enum Gated {
    /// The caller may proceed: it presented a valid token, or the blast radius
    /// is inside `autoconfirm_max_hosts`.
    Proceed {
        /// The record to append, or `None` when the call autoconfirmed and the
        /// face writes its own completed record afterwards.
        ///
        /// Boxed like the other variant's: an `AuditEntry` is large, and a
        /// caller matching on this enum should not carry that size on the
        /// common path.
        entry: Option<Box<crate::audit::AuditEntry>>,
    },
    /// The caller must read the plan and call again with the token.
    Confirm {
        /// The plan-only record to append.
        entry: Box<crate::audit::AuditEntry>,
        /// The minted plan.
        plan: Box<Plan>,
    },
}

/// Errors the gate itself raises.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GateError {
    /// The token is unknown, spent, expired, or minted for another verb.
    #[error(transparent)]
    Token(#[from] PlanError),
    /// The token was valid but was minted for a different call.
    ///
    /// Spent either way: a token offered for the wrong call must not stay
    /// usable, or a caller can try variations until one is accepted, which is
    /// the opposite of what one-shot is for.
    #[error(
        "plan token {token:?} was minted for a different {action}: it approved {approved} \
         host(s) and this call has {asked} host(s); {difference}. The token is now spent; \
         call {action} again without one to get a plan for what you actually want to do"
    )]
    WrongCall {
        /// The token that was offered.
        token: String,
        /// The verb.
        action: String,
        /// How many hosts the plan approved.
        approved: usize,
        /// How many hosts this call names.
        asked: usize,
        /// What changed, in the public summaries' words (see
        /// [`PlanError::BindingMismatch`]). "It approved 3 host(s) and other
        /// arguments" never said which argument, and the command had changed.
        difference: String,
    },
    /// A plan token was supplied to a preview request. Preview never spends a
    /// token and never executes; confirm by sending the token without this
    /// mode enabled.
    #[error("plan-only request cannot also consume plan token {token:?}")]
    PlanOnlyToken {
        /// The token that was offered.
        token: String,
    },
}

/// The plan-then-confirm rail, for every face.
///
/// One function rather than one per face, because the parts that are easy to
/// leave out are the parts that matter: that a token authorises *this plan*
/// rather than the verb in general, that it is spent even when it is refused,
/// and that the plan-only record carries the same identifying fields a
/// completed one does.
///
/// # Errors
///
/// [`GateError::Token`] for a token that is unknown, spent, expired or minted
/// for another verb, [`GateError::WrongCall`] for one minted for a different
/// call, and [`GateError::Token`] wrapping [`PlanError::Io`] when the store
/// cannot be written.
#[cfg(feature = "system")]
pub fn check(
    store: &PlanStore,
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
    now: u64,
) -> Result<Gated, GateError> {
    if request.plan_only {
        if let Some(token) = request.token {
            return Err(GateError::PlanOnlyToken {
                token: token.to_owned(),
            });
        }
        let plan = store.mint_for_gate(request, autoconfirm_max_hosts, now)?;
        let entry = crate::audit::AuditEntry::new(request.face, request.action)
            .on(request.on)
            .hosts(request.hosts.to_vec())
            .argv(request.argv.clone())
            .plan_only();
        return Ok(Gated::Confirm {
            entry: Box::new(entry),
            plan: Box::new(plan),
        });
    }

    if request.token.is_some() {
        let plan = store
            .consume_for_gate(request, autoconfirm_max_hosts, now)
            .map_err(|error| match error {
                PlanError::BindingMismatch {
                    token,
                    approved,
                    asked,
                    difference,
                } => GateError::WrongCall {
                    token,
                    action: request.action.to_owned(),
                    approved,
                    asked,
                    difference,
                },
                other => GateError::Token(other),
            })?;
        return Ok(Gated::Proceed {
            entry: Some(Box::new(
                crate::audit::AuditEntry::new(request.face, request.action)
                    .on(request.on)
                    .hosts(plan.hosts.clone())
                    .argv(request.argv.clone()),
            )),
        });
    }

    // Host count alone, never command content: "this looks read-only" is not
    // machine-classifiable, and `curl … | sh` reads like a fetch.
    if may_autoconfirm(request.hosts.len(), autoconfirm_max_hosts) {
        return Ok(Gated::Proceed { entry: None });
    }

    let plan = store.mint_for_gate(request, autoconfirm_max_hosts, now)?;
    // The same identifying fields a completed record carries. A plan-only
    // record used to hold `hosts` and `plan_only` and nothing else — no `on`,
    // no `argv` — so the trail could say that somebody looked but not what
    // they looked at.
    let entry = crate::audit::AuditEntry::new(request.face, request.action)
        .on(request.on)
        .hosts(request.hosts.to_vec())
        .argv(request.argv.clone())
        .plan_only();
    Ok(Gated::Confirm {
        entry: Box::new(entry),
        plan: Box::new(plan),
    })
}

/// Whether a call may skip the confirmation round trip.
///
/// Scoped by **host count alone**, deliberately. "This command is read-only" is
/// not machine-classifiable — `curl … | sh` is a read-only-looking string — so
/// command content never widens the exemption, however harmless it looks.
#[must_use]
pub fn may_autoconfirm(host_count: usize, autoconfirm_max_hosts: usize) -> bool {
    host_count <= autoconfirm_max_hosts
}

/// A fresh plan token.
///
/// A ULID, minted rather than derived. The previous version hashed the action,
/// the current second and the payload, which made two plans minted in the same
/// second for the same action and payload share a token — and therefore share
/// a file, since the token names it. `mint` writes that file unconditionally,
/// so the first plan was silently overwritten and the surviving token then
/// authorised the *other* plan's hosts: the host set is a field of the record,
/// not of the material the hash was taken over. The `sync` gate's payload omits
/// hosts entirely, so this was reachable rather than theoretical.
///
/// Not a secret even now: the token names a file in the operator's own state
/// directory, and anything that can read that directory can already run the
/// CLI. What it has to be is unique, which is what a ULID is for — and it is
/// the same primitive a job id and a supervision token already use, so there is
/// no new dependency and no second answer to "how does this project mint an
/// identifier".
///
/// Behind `system` because minting needs randomness: `ulid` reaches `getrandom`,
/// which refuses to build for `wasm32-unknown-unknown` without a chosen backend.
/// A browser reads and confirms plans it was handed; it never mints one.
#[cfg(feature = "system")]
#[must_use]
fn mint_token() -> String {
    format!("plan-{}", ulid::Ulid::generate())
}

/// The current time in Unix seconds.
#[must_use]
pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// Every test here mints, and minting is behind `system` because it needs
// randomness. The wasm build takes neither the feature nor the tests; CI and
// the pre-commit hooks run `--all-features`, so nothing is skipped where it
// would be missed.
#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn store(name: &str) -> PlanStore {
        let dir =
            std::env::temp_dir().join(format!("spacedeck-plans-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        PlanStore::at(dir)
    }

    fn mint(store: &PlanStore, action: &str, now: u64) -> Plan {
        store
            .mint(
                action,
                "12 jobs on queue1-8",
                &["queue1".to_owned()],
                serde_json::json!({"manifest": "sweep"}),
                DEFAULT_TTL_SECS,
                now,
            )
            .unwrap()
    }

    #[test]
    fn a_plan_survives_the_process_that_minted_it() {
        // The reason the store is on disk: `mcp --stdio` is one process per
        // conversation, and a human reading a plan should not have to answer
        // inside it.
        let store = store("survives");
        let plan = mint(&store, "submit", 1000);
        let reopened = PlanStore::at(store.path());
        assert_eq!(reopened.peek(&plan.token, 1001).unwrap(), plan);
    }

    #[test]
    fn a_token_can_only_be_spent_once() {
        let store = store("once");
        let plan = mint(&store, "submit", 1000);
        assert!(store.consume(&plan.token, "submit", 1001).is_ok());
        assert!(matches!(
            store.consume(&plan.token, "submit", 1002),
            Err(PlanError::Unknown { .. })
        ));
    }

    #[test]
    fn a_token_minted_for_one_verb_cannot_confirm_another() {
        // Otherwise a human approving a `run` has approved a `submit`.
        let store = store("verbs");
        let plan = mint(&store, "run", 1000);
        assert!(matches!(
            store.consume(&plan.token, "submit", 1001),
            Err(PlanError::WrongAction { .. })
        ));
        // And the refusal must not have spent it.
        assert!(store.consume(&plan.token, "run", 1002).is_ok());
    }

    #[test]
    fn an_expired_token_is_refused_and_swept_up() {
        let store = store("expiry");
        let plan = mint(&store, "submit", 1000);
        let after = 1000 + DEFAULT_TTL_SECS;
        assert!(matches!(
            store.consume(&plan.token, "submit", after),
            Err(PlanError::Expired { .. })
        ));
        assert!(store.pending(after).unwrap().is_empty());
    }

    #[test]
    fn a_revoked_token_is_gone() {
        let store = store("revoke");
        let plan = mint(&store, "submit", 1000);
        store.revoke(&plan.token).unwrap();
        assert!(matches!(
            store.consume(&plan.token, "submit", 1001),
            Err(PlanError::Unknown { .. })
        ));
    }

    #[test]
    fn a_token_that_is_a_path_is_not_a_token() {
        // Tokens arrive from agents and from HTTP requests, and they become
        // filenames.
        let store = store("traversal");
        for hostile in [
            "../../etc/passwd",
            "plan-../x",
            "",
            "a/b",
            "plan with spaces",
            &"x".repeat(65),
        ] {
            assert!(
                matches!(store.peek(hostile, 1), Err(PlanError::Unknown { .. })),
                "accepted {hostile:?}"
            );
        }
    }

    #[test]
    fn two_plans_minted_in_the_same_second_are_distinct() {
        let store = store("collision");
        let one = store
            .mint("run", "a", &[], serde_json::json!({"n": 1}), 900, 1000)
            .unwrap();
        let two = store
            .mint("run", "b", &[], serde_json::json!({"n": 2}), 900, 1000)
            .unwrap();
        assert_ne!(one.token, two.token);
        assert_eq!(store.pending(1001).unwrap().len(), 2);
    }

    #[test]
    fn autoconfirm_is_decided_by_host_count_alone() {
        // "This command is read-only" is not machine-classifiable, so content
        // never widens the exemption. `curl … | sh` reads like a fetch.
        assert!(may_autoconfirm(1, 2));
        assert!(may_autoconfirm(2, 2));
        assert!(!may_autoconfirm(3, 2));
        assert!(!may_autoconfirm(1, 0));
    }

    #[test]
    fn only_one_of_many_concurrent_confirmations_wins() {
        // Not a theoretical race. MCP handles requests concurrently, and an
        // agent that fires the same confirmation twice is the ordinary shape of
        // a retry — observed against the real server, where the second call
        // reached `consume` before the first had returned.
        let store = store("concurrent");
        let plan = mint(&store, "run", 1000);
        let winners = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let store = store.clone();
                let token = plan.token.clone();
                let winners = std::sync::Arc::clone(&winners);
                scope.spawn(move || {
                    if store.consume(&token, "run", 1001).is_ok() {
                        winners.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                });
            }
        });

        assert_eq!(
            winners.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a one-shot token was spent more than once"
        );
    }

    #[test]
    fn a_store_that_was_never_written_lists_nothing_rather_than_failing() {
        let store = PlanStore::at(
            std::env::temp_dir().join(format!("spacedeck-plans-absent-{}", std::process::id())),
        );
        assert!(store.pending(1).unwrap().is_empty());
    }

    fn gate_for<'a>(
        hosts: &'a [String],
        token: Option<&'a str>,
        payload: serde_json::Value,
    ) -> Gate<'a> {
        gate_for_action("run", hosts, token, payload)
    }

    fn gate_for_action<'a>(
        action: &'a str,
        hosts: &'a [String],
        token: Option<&'a str>,
        payload: serde_json::Value,
    ) -> Gate<'a> {
        Gate {
            face: crate::audit::Face::Cli,
            action,
            token,
            summary: "run uname on three hosts",
            on: "@work",
            argv: vec!["uname".to_owned(), "-m".to_owned()],
            hosts,
            payload,
            plan_only: false,
        }
    }

    #[test]
    fn resume_confirmation_accepts_only_a_shrunk_approved_point_set() {
        let store = store("resume-subset");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let approved = serde_json::json!({
            "manifest_id": "sweep",
            "remaining": [0, 1, 2],
            "candidates": ["a", "b"]
        });
        let Gated::Confirm { plan, .. } = check(
            &store,
            &gate_for_action("resume", &hosts, None, approved.clone()),
            2,
            1_000,
        )
        .unwrap() else {
            panic!("a three-host call under a cap of two must be held");
        };

        let token = plan.token.clone();
        let shrunk = serde_json::json!({
            "manifest_id": "sweep",
            "remaining": [0, 2],
            "candidates": ["a", "b"]
        });
        assert!(matches!(
            check(
                &store,
                &gate_for_action("resume", &hosts, Some(&token), shrunk),
                2,
                1_001,
            )
            .unwrap(),
            Gated::Proceed { entry: Some(_) }
        ));
    }

    #[test]
    fn resume_confirmation_rejects_a_point_added_after_approval() {
        let store = store("resume-subset-add");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let approved = serde_json::json!({
            "manifest_id": "sweep",
            "remaining": [0, 1, 2],
            "candidates": ["a", "b"]
        });
        let Gated::Confirm { plan, .. } = check(
            &store,
            &gate_for_action("resume", &hosts, None, approved),
            2,
            1_000,
        )
        .unwrap() else {
            panic!("a three-host call under a cap of two must be held");
        };

        let token = plan.token.clone();
        let widened = serde_json::json!({
            "manifest_id": "sweep",
            "remaining": [0, 1, 2, 3],
            "candidates": ["a", "b"]
        });
        assert!(matches!(
            check(
                &store,
                &gate_for_action("resume", &hosts, Some(&token), widened),
                2,
                1_001,
            )
            .unwrap_err(),
            GateError::WrongCall { .. }
        ));
        assert!(matches!(
            store.peek(&token, 1_002),
            Err(PlanError::Unknown { .. })
        ));
    }

    /// The rail, end to end: a wide call is held, the token it mints spends
    /// once, and the second attempt is refused.
    #[test]
    fn a_wide_call_is_held_and_its_token_spends_exactly_once() {
        let store = store("gate-once");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let payload = serde_json::json!({"hosts": "@work", "command": ["uname"]});
        let now = 1_000;

        let held = check(&store, &gate_for(&hosts, None, payload.clone()), 2, now).unwrap();
        let Gated::Confirm { entry, plan } = held else {
            panic!("a three-host call under a cap of two must be held");
        };
        assert!(entry.plan_only, "the trail says it was only a plan");
        assert_eq!(entry.on.as_deref(), Some("@work"));
        assert_eq!(entry.argv, ["uname", "-m"], "and what was looked at");

        let token = plan.token.clone();
        let proceed = check(
            &store,
            &gate_for(&hosts, Some(&token), payload.clone()),
            2,
            now,
        )
        .unwrap();
        assert!(matches!(proceed, Gated::Proceed { entry: Some(_) }));

        let again = check(&store, &gate_for(&hosts, Some(&token), payload), 2, now).unwrap_err();
        assert!(
            matches!(again, GateError::Token(_)),
            "a spent token is not a second authorisation: {again}"
        );
    }

    /// A token authorises *that plan*, not the verb in general — and is spent
    /// even when it is refused, so a caller cannot try variations until one is
    /// accepted.
    #[test]
    fn a_token_is_bound_to_the_hosts_and_the_payload_it_approved() {
        let store = store("gate-bound");
        let hosts = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
        let approved = serde_json::json!({"command": ["echo", "hi"]});
        let now = 1_000;

        let Gated::Confirm { plan, .. } =
            check(&store, &gate_for(&hosts, None, approved.clone()), 2, now).unwrap()
        else {
            panic!("held");
        };
        let token = plan.token.clone();

        let other = serde_json::json!({"command": ["rm", "-rf", "/data"]});
        let refused = check(&store, &gate_for(&hosts, Some(&token), other), 2, now).unwrap_err();
        assert!(matches!(refused, GateError::WrongCall { .. }), "{refused}");

        // Spent, even though it was refused.
        let after = check(&store, &gate_for(&hosts, Some(&token), approved), 2, now).unwrap_err();
        assert!(matches!(after, GateError::Token(_)), "{after}");
    }

    /// Inside the limit, no round trip and no record: the face writes its own
    /// completed entry when the call is done.
    #[test]
    fn a_narrow_call_autoconfirms() {
        let store = store("gate-narrow");
        let hosts = vec!["a".to_owned(), "b".to_owned()];
        let decided = check(
            &store,
            &gate_for(&hosts, None, serde_json::json!({})),
            2,
            1_000,
        )
        .unwrap();
        assert!(matches!(decided, Gated::Proceed { entry: None }));
    }

    #[test]
    fn a_thousand_plans_minted_in_one_second_are_a_thousand_tokens() {
        // The token used to be a hash of the action, the second and the
        // payload, so this loop produced one token a thousand times and the
        // store held one file.
        let store = store("same-second");
        let mut seen = std::collections::HashSet::new();
        for _ in 0..1000 {
            let plan = mint(&store, "run", 1_000);
            assert!(
                seen.insert(plan.token.clone()),
                "{} minted twice",
                plan.token
            );
        }
        assert_eq!(seen.len(), 1000);
    }

    #[test]
    fn two_plans_minted_in_one_second_for_different_hosts_both_survive() {
        // The defect this pins is not that a token was guessable. It is that
        // the host set is a field of the record and was not part of what the
        // token was derived from, so the second mint overwrote the first file
        // and the surviving token authorised the other plan's machines.
        let store = store("different-hosts");
        let payload = serde_json::json!({"profile": "pull-logs"});
        let first = store
            .mint(
                "sync",
                "pull-logs from nova",
                &["nova".to_owned()],
                payload.clone(),
                DEFAULT_TTL_SECS,
                1_000,
            )
            .unwrap();
        let second = store
            .mint(
                "sync",
                "pull-logs from @all",
                &["nova".to_owned(), "relay01".to_owned()],
                payload,
                DEFAULT_TTL_SECS,
                1_000,
            )
            .unwrap();

        assert_ne!(first.token, second.token);
        assert_eq!(
            store.peek(&first.token, 1_001).unwrap().hosts,
            vec!["nova".to_owned()]
        );
        assert_eq!(
            store.peek(&second.token, 1_001).unwrap().hosts,
            vec!["nova".to_owned(), "relay01".to_owned()]
        );
    }
}
