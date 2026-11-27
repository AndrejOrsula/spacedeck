//! One-use tokens for operations that require confirmation. A request
//! within `autoconfirm_max_hosts` can proceed without a token.
//!
//! Tokens identify the approved jobs, commands and limits until expiry. Submit
//! selects hosts when the queue drains. A later client can review, confirm or
//! revoke a plan stored beside the audit log. Each token has its own file.
//! Atomic `remove_file` prevents a second confirmation.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::audit::{AuditEntry, AuditLog, Face};
use crate::contract;
#[cfg(feature = "system")]
use crate::exec::RunOptions;
#[cfg(feature = "system")]
use crate::inventory::Limits;
#[cfg(feature = "system")]
use crate::render;
#[cfg(feature = "system")]
use crate::render::Script;
#[cfg(feature = "system")]
use crate::schedule::PickOptions;
#[cfg(feature = "system")]
use crate::statedir;
#[cfg(feature = "system")]
use crate::statedir::StateLock;
#[cfg(feature = "system")]
use crate::transport;
#[cfg(feature = "system")]
use hmac::Hmac;
#[cfg(feature = "system")]
use hmac::KeyInit as _;
#[cfg(feature = "system")]
use hmac::Mac as _;
#[cfg(feature = "system")]
use sha2::Sha256;
#[cfg(feature = "system")]
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fmt::{Debug, Display, Formatter};
use std::fs::File;
use std::io::ErrorKind;
#[cfg(feature = "system")]
use std::time::Duration;
use std::time::SystemTime;
use std::{fmt, fs, io, time};

/// How long a created plan stays valid.
///
/// Long enough for a human to read a twelve-job plan and answer, but short
/// enough that approval cannot be saved and used after the fleet changes.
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
impl From<&Limits> for EffectiveRunLimits {
    fn from(limits: &Limits) -> Self {
        Self {
            max_hosts_per_op: limits.max_hosts_per_op,
            max_jobs_per_manifest: limits.max_jobs_per_manifest,
            max_running_per_manifest: limits.max_running_per_manifest,
            max_tenants: limits.max_tenants,
            autoconfirm_max_hosts: limits.autoconfirm_max_hosts,
        }
    }
}

/// Builds the canonical private payload for a `run` plan approval.
///
/// `Script` and `RunOptions` are borrowed so the same effective values can be
/// passed to rendering and execution after approval. Target identities are
/// copied into the payload because they commonly come from a temporary
/// transport-resolution result. Their order must match the resolved host
/// order supplied for the plan.
#[cfg(feature = "system")]
pub struct RunApproval<'a> {
    script: &'a Script,
    options: &'a RunOptions,
    limits: EffectiveRunLimits,
    target_identities: &'a [serde_json::Value],
    pick: Option<serde_json::Value>,
}

#[cfg(feature = "system")]
impl<'a> RunApproval<'a> {
    /// Starts a run approval from the exact script and effective options that
    /// will be sent to the targets.
    #[must_use]
    pub fn new(
        script: &'a Script,
        options: &'a RunOptions,
        limits: &'a Limits,
        target_identities: &'a [serde_json::Value],
    ) -> Self {
        Self {
            script,
            options,
            limits: limits.into(),
            target_identities,
            pick: None,
        }
    }

    /// Binds the effective `pick` policy of a picked run: the payload
    /// carries it as `pick`, so a confirmation whose policy changed does not
    /// match its token, and the chosen host is bound as every run's hosts
    /// are. Without a pick the payload is what it was, byte for byte.
    #[must_use]
    pub fn with_pick(mut self, pick: Option<&PickOptions>) -> Self {
        self.pick = pick.map(PickOptions::approval);
        self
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
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let directory = self
            .script
            .cwd
            .as_deref()
            .map_or_else(|| "target default".to_owned(), |cwd| format!("{cwd:?}"));
        format!(
            "run {} on {} host(s): {}; directory: {}; environment names: {:?}; timeout: {}; concurrency: {}; retries: {}",
            render::sh_display(recorded),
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
    /// the approval/check/execute path; public plan projection drops it before
    /// serialization. Per-call supervision nonces are deliberately reduced to
    /// their protocol mode: a fresh nonce is an execution handle, not a change to
    /// the approved operation, and binding it would make independently created
    /// default options impossible to confirm.
    #[must_use]
    pub fn payload(&self) -> serde_json::Value {
        let options = self.options;
        let mut payload = serde_json::json!({
            "kind": "run",
            "script": {
                "argv": self.script.argv,
                "body": self.script.body,
                "cwd": self.script.cwd,
                "env": self.script.env,
                "secret_env": self.script.secret_env,
                "supervise": supervision_mode(self.script.supervise.as_deref()),
            },
            "options": {
                "max_concurrent": options.max_concurrent.max(1),
                "timeout": duration_value(options.timeout),
                "retries": options.retries,
                "retry_backoff": duration_value(options.retry_backoff),
                "supervision": supervision_mode(options.supervision.as_deref()),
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
                "per_host_bytes": transport::OUTPUT_CEILING_BYTES,
                "stream_chunk_bytes": transport::STREAM_CHUNK_CEILING_BYTES,
                "line_remainder_bytes": transport::LINE_REMAINDER_CEILING_BYTES,
            },
            "target_identities": self.target_identities,
        });
        if let Some(pick) = &self.pick {
            payload["pick"] = pick.clone();
        }
        payload
    }
}

#[cfg(feature = "system")]
fn duration_value(duration: Duration) -> serde_json::Value {
    serde_json::json!({
        "secs": duration.as_secs(),
        "nanos": duration.subsec_nanos(),
    })
}

#[cfg(feature = "system")]
fn supervision_mode(token: Option<&str>) -> &'static str {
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
    /// Which action this plan is for. A token created for `run` cannot confirm
    /// a `submit`.
    pub action: String,
    /// Human-readable expansion: exactly what will happen, in words.
    pub summary: String,
    /// The hosts the plan resolved to when it was created.
    pub hosts: Vec<String>,
    /// The verb's own arguments, retained as a source-compatible
    /// compatibility slot. It is always `null` in values returned by this
    /// module and is absent from JSON; the private stored record contains only
    /// a keyed binding of the effective request.
    #[cfg_attr(feature = "schema", schemars(skip))]
    #[serde(skip)]
    pub payload: serde_json::Value,
    /// Unix seconds when this plan was created.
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
    /// Unix seconds when this plan was created.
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

impl Debug for StoredPlan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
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
            schema: contract::SCHEMA.to_owned(),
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
        if self.schema != contract::SCHEMA {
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
        "schema": contract::SCHEMA,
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
    /// The token does not exist or has already been used.
    ///
    /// Both cases return one error because neither token authorizes this call.
    #[error("plan token is unknown, already used, or revoked")]
    Unknown {
        /// The token that was offered.
        token: String,
    },
    /// The token was valid but is past its lifetime.
    #[error("plan token expired; make the plan again and re-read it")]
    Expired {
        /// The token that was offered.
        token: String,
    },
    /// The token was created for a different action.
    #[error("plan token was created for {minted_for:?}, not {offered_for:?}")]
    WrongAction {
        /// The token that was offered.
        token: String,
        /// The action this token was created for.
        minted_for: String,
        /// What it was offered for.
        offered_for: String,
    },
    /// The stored record predates the private approval format or uses a
    /// format this release does not understand.
    #[error("plan token uses unsupported approval format {format:?}; make the plan again")]
    Unsupported {
        /// The token whose record could not be used.
        token: String,
        /// A safe format label, never the record body.
        format: String,
    },
    /// The stored record is valid, but the confirming request differs from
    /// the approved request. The call uses up this token.
    #[error("plan token does not match the approved request: {difference}")]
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
        AuditLog::default_path()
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

    fn io_error(&self, error: impl Display) -> PlanError {
        PlanError::Io {
            path: self.dir.display().to_string(),
            message: error.to_string(),
        }
    }

    fn directory_exists(&self) -> Result<bool, PlanError> {
        match fs::metadata(&self.dir) {
            Ok(metadata) if metadata.is_dir() => Ok(true),
            Ok(_) => Err(self.io_error("plan store path is not a directory")),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(self.io_error(error)),
        }
    }

    #[cfg(feature = "system")]
    fn acquire_lock(&self) -> Result<StateLock, PlanError> {
        StateLock::acquire(&self.lock_target()).map_err(|error| self.io_error(error))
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

    /// A missing record as [`PlanError::Unknown`], any other failure as I/O.
    fn missing_as_unknown(&self, token: &str, error: io::Error) -> PlanError {
        if error.kind() == ErrorKind::NotFound {
            PlanError::Unknown {
                token: token.to_owned(),
            }
        } else {
            self.io_error(error)
        }
    }

    fn read_stored_with_budget(
        &self,
        token: &str,
        remaining: &mut u64,
    ) -> Result<StoredPlan, PlanError> {
        use std::io::Read as _;

        let path = self.file(token)?;
        let metadata =
            fs::symlink_metadata(&path).map_err(|error| self.missing_as_unknown(token, error))?;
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
        let file = File::open(&path).map_err(|error| self.missing_as_unknown(token, error))?;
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
        statedir::create_private_dir(&self.dir).map_err(|error| self.io_error(error))?;
        self.with_lock(|| {
            // The stable store lock is held by this function. No-clobber
            // publication also protects the record if an older/uncooperating
            // writer races the token filename during publication.
            statedir::publish_private_noclobber(&path, &body)
                .map_err(|error| self.io_error(error))?;
            Ok(stored.public())
        })
    }

    /// Creates a plan and stores it, returning the stored record.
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

    /// Reads a plan without using up its token.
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

    /// Checks a plan and removes its token so it cannot be used again.
    ///
    /// The token is removed *before* the caller acts. If removal happened after
    /// the action, a crash could leave a usable token for work already done. A
    /// retry would run it twice.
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
            // Remove the token after checking the action, but before returning a
            // same-action mismatch. This preserves the one-use rule: a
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
        fs::remove_file(&path).map_err(|error| {
            if error.kind() == ErrorKind::NotFound {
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
        statedir::sync_parent_dir(&self.dir).map_err(|error| self.io_error(error))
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
        self.with_lock(|| self.pending_locked(now))
    }

    /// The pending plans, read under the store lock.
    fn pending_locked(&self, now: u64) -> Result<Vec<Plan>, PlanError> {
        let entries = fs::read_dir(&self.dir).map_err(|error| self.io_error(error))?;
        let mut out = Vec::new();
        let mut remaining = MAX_PENDING_PLAN_BYTES;
        for (index, entry) in entries.enumerate() {
            if index >= MAX_PENDING_PLAN_ENTRIES {
                return Err(self.io_error("pending-plan directory entry budget exhausted"));
            }
            let path = entry.map_err(|error| self.io_error(error))?.path();
            if let Some(plan) = self.pending_record(&path, now, &mut remaining)? {
                out.push(plan);
            }
        }
        out.sort_by(|left, right| {
            left.minted_at
                .cmp(&right.minted_at)
                .then_with(|| left.token.cmp(&right.token))
        });
        Ok(out)
    }

    /// One directory entry's pending plan, removing it when it has expired.
    fn pending_record(
        &self,
        path: &Path,
        now: u64,
        remaining: &mut u64,
    ) -> Result<Option<Plan>, PlanError> {
        if path.extension().and_then(OsStr::to_str) != Some("json") {
            return Ok(None);
        }
        let Some(token) = path.file_stem().and_then(OsStr::to_str) else {
            return Ok(None);
        };
        let stored = match self.read_stored_with_budget(token, remaining) {
            Ok(stored) => stored,
            Err(PlanError::Unknown { .. } | PlanError::Unsupported { .. }) => {
                // A concurrent consume may remove a record, while
                // legacy, malformed and unsupported records are never
                // returned as executable/public plans. They remain on
                // disk for an operator to inspect or revoke explicitly.
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if stored.is_expired(now) {
            match self.remove_locked(token) {
                Ok(()) | Err(PlanError::Unknown { .. }) => {}
                Err(error) => return Err(error),
            }
            return Ok(None);
        }
        Ok(Some(stored.public()))
    }
}

#[must_use]
/// One mutating call to check for approval.
///
/// The fields are what a person needs to approve the call and what a token has
/// to be bound to, which are the same list.
#[derive(Clone)]
pub struct Gate<'a> {
    /// Which face is asking.
    pub face: Face,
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

impl Debug for Gate<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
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
    #[must_use = "use the returned request when checking it"]
    pub fn force_plan(mut self) -> Self {
        self.plan_only = true;
        self
    }

    /// Sets the explicit plan-only mode.
    #[must_use = "use the returned request when checking it"]
    pub fn with_plan_only(mut self, plan_only: bool) -> Self {
        self.plan_only = plan_only;
        self
    }
}

/// Whether the call may proceed, and the record the caller should append.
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
        entry: Option<Box<AuditEntry>>,
    },
    /// The caller must read the plan and call again with the token.
    Confirm {
        /// The plan-only record to append.
        entry: Box<AuditEntry>,
        /// The created plan.
        plan: Box<Plan>,
    },
}

/// Errors raised while checking plan approval.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GateError {
    /// The token is unknown, already used, expired, or created for another action.
    #[error(transparent)]
    Token(#[from] PlanError),
    /// The token was valid but was created for a different call.
    ///
    /// The token is removed even when the call is wrong. Otherwise a caller
    /// could try different requests until one matches the token.
    #[error(
        "plan token was created for a different {action}: it approved {approved} \
         host(s) and this call has {asked} host(s); {difference}. This token cannot be \
         used again. Call {action} without a token to get a plan for the intended operation"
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
    /// A plan token was supplied to a preview request. Preview never uses a
    /// token or executes. To confirm, send the token without preview mode.
    #[error("plan-only request cannot also consume a plan token")]
    PlanOnlyToken {
        /// The token that was offered.
        token: String,
    },
}

/// Checks plan approval for every face.
///
/// One function rather than one per face, because the parts that are easy to
/// leave out are the parts that matter: that a token authorises *this plan*
/// rather than the verb in general, that it is removed even when the call
/// is refused, and that the plan-only record carries the same identifying fields a
/// completed one does.
///
/// # Errors
///
/// [`GateError::Token`] for an unknown, used, expired, or differently scoped
/// token; [`GateError::WrongCall`] when the token names a different call; and
/// [`GateError::Token`] wrapping [`PlanError::Io`] when the store cannot be
/// written.
#[cfg(feature = "system")]
pub fn check(
    store: &PlanStore,
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
    now: u64,
) -> Result<Gated, GateError> {
    if request.plan_only {
        return plan_only_gate(store, request, autoconfirm_max_hosts, now);
    }

    if request.token.is_some() {
        return confirmed_gate(store, request, autoconfirm_max_hosts, now);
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
    let entry = AuditEntry::new(request.face, request.action)
        .on(request.on)
        .hosts(request.hosts.to_vec())
        .argv(request.argv.clone())
        .plan_only();
    Ok(Gated::Confirm {
        entry: Box::new(entry),
        plan: Box::new(plan),
    })
}

/// A `--plan-only` call creates a plan and never runs; it rejects a token.
#[cfg(feature = "system")]
fn plan_only_gate(
    store: &PlanStore,
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
    now: u64,
) -> Result<Gated, GateError> {
    if let Some(token) = request.token {
        return Err(GateError::PlanOnlyToken {
            token: token.to_owned(),
        });
    }
    let plan = store.mint_for_gate(request, autoconfirm_max_hosts, now)?;
    let entry = AuditEntry::new(request.face, request.action)
        .on(request.on)
        .hosts(request.hosts.to_vec())
        .argv(request.argv.clone())
        .plan_only();
    Ok(Gated::Confirm {
        entry: Box::new(entry),
        plan: Box::new(plan),
    })
}

/// A confirming call removes the token, then proceeds on the approved hosts.
#[cfg(feature = "system")]
fn confirmed_gate(
    store: &PlanStore,
    request: &Gate<'_>,
    autoconfirm_max_hosts: usize,
    now: u64,
) -> Result<Gated, GateError> {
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
    Ok(Gated::Proceed {
        entry: Some(Box::new(
            AuditEntry::new(request.face, request.action)
                .on(request.on)
                .hosts(plan.hosts)
                .argv(request.argv.clone()),
        )),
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

/// Generate the plan filename from a random ULID. Publishing refuses collisions.
/// State-directory access already grants CLI access. Creating tokens needs
/// the `system` randomness backend. Browsers can review and confirm plans.
#[cfg(feature = "system")]
#[must_use]
fn mint_token() -> String {
    format!("plan-{}", ulid::Ulid::generate())
}

/// The current time in Unix seconds.
#[must_use]
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// Every test here creates a token. Token creation requires `system` because
// it needs randomness. The wasm build takes neither the feature nor the tests; CI and
// the pre-commit hooks run `--all-features`, so nothing is skipped where it
// would be missed.
#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "plan/tests.rs"]
mod tests;
