//! Idempotency tokens: how a retried submit stays one submit.
//!
//! The case this exists for is narrow and unavoidable. A client launches a job,
//! the launch succeeds on the target, and the client dies — or the connection
//! drops — before it records the id. The operator, or more likely the agent,
//! retries. Without a token the retry launches a second copy of a job that is
//! already running, on a fleet where the first copy holds a GPU.
//!
//! Two details make the difference between a token that works and one that
//! looks like it does.
//!
//! **The token's home is derived from the token, never from placement.** If the
//! home were "the host the job landed on", a retry would re-run placement,
//! land somewhere else, find no token there, and launch exactly the duplicate
//! the mechanism exists to prevent. Hashing the token over the sorted inventory
//! makes the home a property of the token alone, so both attempts look in the
//! same place.
//!
//! **The claim is two `mkdir`s, not a `mkdir` and a write.** `mkdir` is atomic,
//! so the first one settles who won — but the winner then has to record *which
//! job* it launched, and a file write is not atomic with respect to a reader.
//! The record is therefore a uniquely-named child directory, and a loser that
//! finds the parent still empty retries with bounded backoff rather than
//! concluding anything.

use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::inventory::{Host, LocalIdentity};

/// Version of the target-side token ownership protocol.
///
/// This is independent of the public JSON schema. A target must refuse a
/// writer that does not understand the authority and owner record below;
/// treating an old rendezvous claim as a new claim would turn an outage or
/// inventory edit into duplicate work.
pub const TOKEN_PROTOCOL_VERSION: &str = "spacedeck/token-v3";

/// Version of the digest used below an authority namespace.
pub const TOKEN_DIGEST_VERSION: &str = "sha256-v1";

/// Version of the opaque owner frame sent to a target.
pub const TOKEN_OWNER_FRAME_VERSION: &str = "owner-v1";

/// Maximum byte length of one configured authority component.
pub const MAX_AUTHORITY_COMPONENT_BYTES: usize = 256;

/// Maximum byte length of an owner identity before framing.
pub const MAX_OWNER_BYTES: usize = 4096;

/// Version of the stable submission identity derivation.
pub const SUBMISSION_ID_VERSION: &str = "submission-v1";

/// Legacy durable submission record version, readable for inspection only.
pub const LEGACY_SUBMISSION_RECORD_VERSION: &str = "spacedeck/submission-v3";

/// Current durable submission record version used for coordinated runs.
///
/// Exact-version readers predating coordinated runs reject this version before
/// they can continue a token retry without the run permit boundary.
pub const SUBMISSION_RECORD_VERSION: &str = "spacedeck/submission-v4";

/// Classification of a recognized durable submission record version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmissionRecordVersion {
    /// A legacy record that remains readable but cannot authorize coordinated
    /// placement.
    LegacyV3,
    /// The current record version that fences older token retry readers.
    CoordinatedV4,
}

/// Maximum number of members one durable submission can describe.
pub const MAX_SUBMISSION_MEMBERS: usize = 16_384;

/// Maximum number of distinct hosts in one durable submission admission.
pub const MAX_SUBMISSION_HOSTS: usize = 4_096;

/// Maximum encoded size of one durable submission record.
pub const MAX_SUBMISSION_RECORD_BYTES: usize = 8 * 1024 * 1024;

/// Largest timestamp representable by the 48-bit ULID time prefix.
pub const MAX_ULID_TIMESTAMP_MS: u64 = (1_u64 << 48) - 1;

/// An authority configuration that is stable across inventory and placement
/// changes.
///
/// `locator` is an inventory host name, `machine_id` is the identity expected
/// from that host's capability probe, and `namespace` is the fleet-wide token
/// namespace. The namespace is deliberately explicit: an empty or generated
/// namespace is not a safe way to recover from an authority outage because it
/// forgets claims made under the old one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenAuthority {
    /// The inventory host that stores token metadata. Required when the
    /// `[token_authority]` table is present.
    pub locator: String,
    /// The immutable machine identity pinned by configuration. Required when
    /// the `[token_authority]` table is present.
    pub machine_id: String,
    /// The stable namespace shared by every client of this fleet. Required
    /// when the `[token_authority]` table is present.
    pub namespace: String,
}

impl TokenAuthority {
    /// Creates and validates an authority configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] when a component is missing or could be
    /// interpreted as a path, control record, or unbounded input.
    pub fn new(
        locator: impl Into<String>,
        machine_id: impl Into<String>,
        namespace: impl Into<String>,
    ) -> Result<Self, AuthorityError> {
        let authority = Self {
            locator: locator.into(),
            machine_id: machine_id.into(),
            namespace: namespace.into(),
        };
        authority.validate()?;
        Ok(authority)
    }

    /// Validates an authority loaded from configuration.
    ///
    /// Host names and namespaces are later used in shell and filesystem
    /// boundaries. Rejecting path separators and control characters here is a
    /// second boundary after shell quoting, and keeps all faces on the same
    /// interpretation of the configuration.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] when a component is empty, oversized, or
    /// contains whitespace, control characters, or path separators.
    pub fn validate(&self) -> Result<(), AuthorityError> {
        validate_component("locator", &self.locator)?;
        validate_component("machine_id", &self.machine_id)?;
        validate_component("namespace", &self.namespace)?;
        Ok(())
    }

    /// Resolves the pinned locator in an inventory independent of candidates.
    ///
    /// The caller passes the complete declared inventory, not the selected
    /// host set. A submit aimed at one host therefore cannot accidentally move
    /// the authority just because placement changed.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError::UnknownLocator`] when the configured host is
    /// absent, or [`AuthorityError::DuplicateLocator`] when an invalid input
    /// inventory contains it more than once.
    pub fn host<'a>(&self, inventory: &'a [Host]) -> Result<&'a Host, AuthorityError> {
        self.validate()?;
        let mut found = None;
        for host in inventory {
            if host.name == self.locator {
                if found.is_some() {
                    return Err(AuthorityError::DuplicateLocator {
                        locator: self.locator.clone(),
                    });
                }
                found = Some(host);
            }
        }
        found.ok_or_else(|| AuthorityError::UnknownLocator {
            locator: self.locator.clone(),
        })
    }

    /// Builds a namespace-scoped identity for one caller token.
    ///
    /// The raw token never enters a path or owner record. The digest includes
    /// the namespace with length prefixes, so concatenation ambiguities cannot
    /// make two token requests share an identity.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError::InvalidToken`] for an empty, oversized, or
    /// control-bearing token.
    pub fn token(&self, token: &str) -> Result<TokenIdentity, AuthorityError> {
        self.validate()?;
        let digest = namespaced_digest(&self.namespace, token)?;
        Ok(TokenIdentity {
            protocol: TOKEN_PROTOCOL_VERSION.to_owned(),
            digest_version: TOKEN_DIGEST_VERSION.to_owned(),
            namespace: self.namespace.clone(),
            digest,
        })
    }

    /// Verifies the immutable identity returned by the authority probe.
    ///
    /// A locator can be reused for a replacement machine. Continuing to write
    /// claims there would combine two machines' state under one name, so the
    /// pinned identity is checked before every authority operation.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError::MachineIdMismatch`] when the probe is empty or
    /// differs from the configured identity.
    pub fn verify_machine_id(&self, actual: &str) -> Result<(), AuthorityError> {
        self.validate()?;
        if actual != self.machine_id {
            return Err(AuthorityError::MachineIdMismatch {
                expected: self.machine_id.clone(),
                actual: actual.to_owned(),
            });
        }
        Ok(())
    }
}

/// The target-side identity of one idempotency token.
///
/// Only the digest is used as a path component. The namespace and versions
/// travel in the framed claim request so a reader cannot silently reinterpret
/// a legacy record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenIdentity {
    /// Token ownership protocol version.
    pub protocol: String,
    /// Digest algorithm/version.
    pub digest_version: String,
    /// Fleet namespace that owns the claim.
    pub namespace: String,
    /// Hex digest of the namespace and raw token.
    pub digest: String,
}

impl TokenIdentity {
    /// Validates a decoded token identity before it reaches a target helper.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] for an unsupported version or malformed
    /// digest/path component.
    pub fn validate(&self) -> Result<(), AuthorityError> {
        if self.protocol != TOKEN_PROTOCOL_VERSION {
            return Err(AuthorityError::UnsupportedProtocol {
                found: self.protocol.clone(),
                expected: TOKEN_PROTOCOL_VERSION,
            });
        }
        if self.digest_version != TOKEN_DIGEST_VERSION {
            return Err(AuthorityError::UnsupportedDigest {
                found: self.digest_version.clone(),
                expected: TOKEN_DIGEST_VERSION,
            });
        }
        validate_component("namespace", &self.namespace)?;
        if self.digest.len() != 64 || !self.digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(AuthorityError::InvalidDigest {
                digest: self.digest.clone(),
            });
        }
        Ok(())
    }
}

/// One complete owner record for a token claim.
///
/// `owner` is already framed and therefore safe to carry through a line
/// protocol or use as a target path component. `fingerprint` binds the token
/// to the effective submission. A replay with a changed manifest is a
/// conflict, never a second launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenOwner {
    /// Opaque framed owner identity.
    pub owner: String,
    /// Immutable effective-submission fingerprint, when known.
    pub fingerprint: Option<String>,
    /// Timestamp selected when the authority first won the claim.
    ///
    /// `None` is retained only for legacy records. New authority records
    /// always carry this value so retries can rebuild the same ULID prefix.
    pub created_at_ms: Option<u64>,
}

impl TokenOwner {
    /// Frames a caller identity and validates its optional fingerprint.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] for malformed owner or fingerprint data.
    pub fn new(owner: &str, fingerprint: Option<&str>) -> Result<Self, AuthorityError> {
        Self::new_at(owner, fingerprint, None)
    }

    /// Frames an owner and records the authority's persisted creation time.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] for malformed owner, fingerprint, or ULID
    /// timestamp data.
    pub fn new_at(
        owner: &str,
        fingerprint: Option<&str>,
        created_at_ms: Option<u64>,
    ) -> Result<Self, AuthorityError> {
        let owner = frame_owner(owner)?;
        let fingerprint = fingerprint.map(validate_fingerprint).transpose()?;
        validate_created_at(created_at_ms)?;
        Ok(Self {
            owner,
            fingerprint,
            created_at_ms,
        })
    }

    /// Constructs a record from a frame read from a target.
    ///
    /// This refuses a raw display name. The target parser must not turn a
    /// slash, newline, dot, or Unicode name into a path or control record.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] when the frame or fingerprint is malformed.
    pub fn from_frame(owner: &str, fingerprint: Option<&str>) -> Result<Self, AuthorityError> {
        Self::from_frame_at(owner, fingerprint, None)
    }

    /// Constructs a record from a frame and its persisted creation time.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] when any owner metadata is malformed.
    pub fn from_frame_at(
        owner: &str,
        fingerprint: Option<&str>,
        created_at_ms: Option<u64>,
    ) -> Result<Self, AuthorityError> {
        let decoded = unframe_owner(owner)?;
        let framed = frame_owner(&decoded)?;
        if framed != owner {
            return Err(AuthorityError::InvalidOwner {
                reason: "owner frame is not canonically encoded",
            });
        }
        let fingerprint = fingerprint.map(validate_fingerprint).transpose()?;
        validate_created_at(created_at_ms)?;
        Ok(Self {
            owner: framed,
            fingerprint,
            created_at_ms,
        })
    }

    /// Returns the caller identity represented by this record.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] if the stored frame is malformed.
    pub fn decode_owner(&self) -> Result<String, AuthorityError> {
        unframe_owner(&self.owner)
    }
}

/// Derives the immutable identity shared by every retry of one submission.
///
/// The token is included in the domain separated digest so two callers using
/// the same manifest and options with different idempotency tokens cannot
/// accidentally reuse job directories. The returned value is opaque metadata;
/// callers must not use it as an unvalidated filesystem path.
#[must_use]
pub fn stable_submission_id(
    manifest_id: &str,
    kind: &str,
    token: &str,
    fingerprint: &str,
) -> String {
    fingerprint_fields(&[
        ("version", SUBMISSION_ID_VERSION.as_bytes()),
        ("manifest", manifest_id.as_bytes()),
        ("kind", kind.as_bytes()),
        ("token", token.as_bytes()),
        ("fingerprint", fingerprint.as_bytes()),
    ])
}

/// Derives a deterministic job id while preserving the persisted ULID time.
///
/// The first 48 bits come from the authority claim's creation time. Only the
/// lower 80 bits are derived per member, so retries retain both age and rank
/// identity while distinct ranks remain distinct.
///
/// # Panics
///
/// Panics when `created_at_ms` is zero or cannot be represented by a ULID
/// timestamp.
#[must_use]
#[allow(
    clippy::expect_used,
    clippy::missing_panics_doc,
    reason = "the fixed-width digest and generated JobId shape are internal invariants"
)]
pub fn stable_job_id(submission_id: &str, member: &str, created_at_ms: u64) -> crate::job::JobId {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let digest = digest_bytes_raw(
        b"spacedeck/job-identity/v1\0",
        format!("{submission_id}\0{member}").as_bytes(),
    );
    assert!(created_at_ms > 0 && created_at_ms <= MAX_ULID_TIMESTAMP_MS);
    let timestamp = created_at_ms;
    let mut suffix = [0_u8; 16];
    suffix[6..].copy_from_slice(&digest[22..]);
    let mut value = (u128::from(timestamp) << 80) | u128::from_be_bytes(suffix);
    let mut body = [b'0'; 26];
    // 26 Crockford characters carry 130 bits. The first two are zero because
    // a JobId's ULID body has only 128 identity bits here.
    for slot in body.iter_mut().rev() {
        *slot = ALPHABET[(value & 31) as usize];
        value >>= 5;
    }
    // `JobId::parse` validates the shape and this construction is fixed-size,
    // so failure would indicate an internal regression rather than input.
    crate::job::JobId::parse(&format!("sd-{}", String::from_utf8_lossy(&body)))
        .expect("stable job identity has a valid JobId shape")
}

/// Effective options that are safe to retain in a submission record.
///
/// Secret environment values and command bodies remain in the manifest and
/// launch channels. This structure contains only options that affect
/// admission, placement, retention, or retry identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionOptions {
    /// Whether a host with weaker detached-job support was accepted.
    pub allow_degraded: bool,
    /// Whether the caller asked the drain to continue until every member is
    /// terminal or placed.
    pub drain_to_completion: bool,
    /// Maximum number of jobs launched concurrently by this submission.
    pub max_parallel: usize,
    /// Maximum number of zero-slot tenants per host, when configured.
    pub max_tenants: Option<usize>,
    /// Maximum number of days retained job directories remain on a target.
    pub retention_days: u32,
    /// Maximum bytes retained for each job log.
    pub log_cap_bytes: u64,
    /// Names of environment variables passed through from the caller.
    pub env_passthrough: Vec<String>,
}

impl SubmissionOptions {
    /// Validates options retained in a record.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for zero limits or malformed duplicate
    /// environment names.
    pub fn validate(&self) -> Result<(), AuthorityError> {
        if self.max_parallel == 0 {
            return Err(invalid_submission_record("max_parallel must be positive"));
        }
        if self.max_tenants == Some(0) {
            return Err(invalid_submission_record(
                "max_tenants must be positive when set",
            ));
        }
        if self.log_cap_bytes == 0 {
            return Err(invalid_submission_record("log_cap_bytes must be positive"));
        }
        let mut names = std::collections::BTreeSet::new();
        for name in &self.env_passthrough {
            if !is_submission_env_name(name)
                || name.starts_with(crate::render::RESERVED_INTERNAL_ENV_PREFIX)
                || !names.insert(name)
            {
                return Err(invalid_submission_record(
                    "env_passthrough has an invalid or duplicate name",
                ));
            }
        }
        Ok(())
    }

    /// Returns the canonical fingerprint of these effective options.
    #[must_use]
    pub fn fingerprint(&self) -> String {
        let max_tenants = self
            .max_tenants
            .map_or_else(|| "none".to_owned(), |value| value.to_string());
        let env_passthrough = self.env_passthrough.join("\0");
        let allow_degraded = self.allow_degraded.to_string();
        let drain_to_completion = self.drain_to_completion.to_string();
        let max_parallel = self.max_parallel.to_string();
        let retention_days = self.retention_days.to_string();
        let log_cap_bytes = self.log_cap_bytes.to_string();
        fingerprint_fields(&[
            ("allow_degraded", allow_degraded.as_bytes()),
            ("drain_to_completion", drain_to_completion.as_bytes()),
            ("max_parallel", max_parallel.as_bytes()),
            ("max_tenants", max_tenants.as_bytes()),
            ("retention_days", retention_days.as_bytes()),
            ("log_cap_bytes", log_cap_bytes.as_bytes()),
            ("env_passthrough", env_passthrough.as_bytes()),
        ])
    }

    /// Returns the effective options fingerprint with one captured passthrough
    /// environment bound to it.
    ///
    /// The captured values contribute only their digest. They remain private
    /// launch material and never become part of this serializable options
    /// structure or its debug representation.
    #[must_use]
    pub fn fingerprint_with_environment(
        &self,
        environment: &crate::env::CapturedEnvironment,
    ) -> String {
        let options = self.fingerprint();
        let environment = environment.fingerprint();
        fingerprint_fields(&[
            ("options", options.as_bytes()),
            ("passthrough_environment", environment.as_bytes()),
        ])
    }
}

/// A concrete member identity and its pinned target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionMember {
    /// Stable member or rank identity, usually a deterministic job id.
    pub id: String,
    /// Rank or matrix point ordinal.
    pub ordinal: u32,
    /// Pinned host. It remains absent until admission has selected a target.
    pub host: Option<String>,
    /// Rank-local ordinal on the pinned host, when the member is a gang rank.
    #[serde(default)]
    pub local_rank: u32,
    /// Slots reserved by this member.
    #[serde(default)]
    pub slots: u32,
}

/// Immutable identity captured for one candidate target before submission.
///
/// The display name alone is not a target identity: an inventory alias can be
/// pointed at a replacement machine between retries. The endpoint, probed
/// machine id and derived state root are retained so a retry can refuse that
/// replacement instead of searching it for a possibly existing member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionCandidateHost {
    /// Inventory name used by the placement expression.
    pub name: String,
    /// Endpoint selected by the client for this target.
    pub addr: String,
    /// Stable machine identity returned by the target capability probe.
    pub machine_id: String,
    /// Host-scoped state root derived from the target identity.
    pub state_root: String,
    /// Effective local process identity, when this candidate uses the local
    /// backend. SSH records omit this field for compatibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_identity: Option<LocalIdentity>,
}

impl SubmissionCandidateHost {
    /// Builds a captured candidate identity.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for an empty or unbounded identity
    /// component.
    pub fn new(
        name: impl Into<String>,
        addr: impl Into<String>,
        machine_id: impl Into<String>,
        state_root: impl Into<String>,
    ) -> Result<Self, AuthorityError> {
        let candidate = Self {
            name: name.into(),
            addr: addr.into(),
            machine_id: machine_id.into(),
            state_root: state_root.into(),
            local_identity: None,
        };
        candidate.validate()?;
        Ok(candidate)
    }

    /// Attaches the identity bound by the local transport.
    ///
    /// The identity is captured from the transport approval seam, never from
    /// environment variables or an inventory field. SSH callers leave it
    /// absent so old records retain their representation.
    ///
    /// # Errors
    ///
    /// Returns [`AuthorityError`] when the candidate or local hostname fails
    /// the submission-record validation rules.
    pub fn with_local_identity(
        mut self,
        local_identity: LocalIdentity,
    ) -> Result<Self, AuthorityError> {
        self.local_identity = Some(local_identity);
        self.validate()?;
        Ok(self)
    }

    pub(crate) fn validate(&self) -> Result<(), AuthorityError> {
        validate_submission_component("candidate host", &self.name)?;
        validate_submission_text("candidate address", &self.addr)?;
        validate_submission_component("candidate machine id", &self.machine_id)?;
        validate_submission_text("candidate state root", &self.state_root)?;
        if let Some(identity) = &self.local_identity {
            validate_submission_component("candidate local hostname", &identity.hostname)?;
        }
        Ok(())
    }
}

impl SubmissionMember {
    /// Creates a member identity before placement.
    #[must_use]
    pub fn new(id: impl Into<String>, ordinal: u32) -> Self {
        Self {
            id: id.into(),
            ordinal,
            host: None,
            local_rank: 0,
            slots: 0,
        }
    }

    /// Creates a member whose target is already pinned.
    #[must_use]
    pub fn on_host(id: impl Into<String>, ordinal: u32, host: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            ordinal,
            host: Some(host.into()),
            local_rank: 0,
            slots: 0,
        }
    }

    /// Adds target admission facts to a member identity.
    #[must_use]
    pub fn with_admission_facts(mut self, local_rank: u32, slots: u32) -> Self {
        self.local_rank = local_rank;
        self.slots = slots;
        self
    }

    fn validate(&self) -> Result<(), AuthorityError> {
        validate_submission_component("member id", &self.id)?;
        if let Some(host) = &self.host {
            validate_submission_component("member host", host)?;
        }
        Ok(())
    }
}

/// Immutable admission facts for a submission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionAdmission {
    /// Hosts considered by this admission, in deterministic order.
    pub hosts: Vec<String>,
    /// Concrete members and their pinned target hosts.
    pub members: Vec<SubmissionMember>,
    /// Digest of the admission input and deterministic placement policy.
    pub fingerprint: String,
    /// Number of members represented by the target rendezvous.
    #[serde(default)]
    pub world_size: u32,
    /// Coordinator peer address for a gang admission.
    #[serde(default)]
    pub coord_addr: String,
    /// Coordinator port for a gang admission.
    #[serde(default)]
    pub coord_port: u16,
    /// Rank ordered peer endpoints for a gang admission.
    #[serde(default)]
    pub peers: Vec<String>,
}

impl SubmissionAdmission {
    /// Builds and validates an immutable admission snapshot.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for duplicate, missing, or unpinned
    /// identities.
    pub fn new(
        hosts: Vec<String>,
        members: Vec<SubmissionMember>,
        fingerprint: impl Into<String>,
    ) -> Result<Self, AuthorityError> {
        let world_size = u32::try_from(members.len()).unwrap_or(u32::MAX);
        let admission = Self {
            hosts,
            members,
            fingerprint: fingerprint.into(),
            world_size,
            coord_addr: String::new(),
            coord_port: 0,
            peers: Vec::new(),
        };
        admission.validate()?;
        Ok(admission)
    }

    pub(crate) fn validate(&self) -> Result<(), AuthorityError> {
        if self.hosts.is_empty() || self.hosts.len() > MAX_SUBMISSION_HOSTS {
            return Err(invalid_submission_record(
                "admission host list is empty or oversized",
            ));
        }
        let mut hosts = std::collections::BTreeSet::<&str>::new();
        for host in &self.hosts {
            validate_submission_component("admission host", host)?;
            if !hosts.insert(host.as_str()) {
                return Err(invalid_submission_record(
                    "admission host list contains a duplicate",
                ));
            }
        }
        if self.members.is_empty() || self.members.len() > MAX_SUBMISSION_MEMBERS {
            return Err(invalid_submission_record(
                "admission member list is empty or oversized",
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut ordinals = std::collections::BTreeSet::new();
        for member in &self.members {
            member.validate()?;
            if !ids.insert(&member.id) || !ordinals.insert(member.ordinal) {
                return Err(invalid_submission_record(
                    "admission member identity is duplicated",
                ));
            }
            let Some(host) = member.host.as_deref() else {
                return Err(invalid_submission_record(
                    "admitted member has no pinned host",
                ));
            };
            if !hosts.contains(host) {
                return Err(invalid_submission_record(
                    "member host is outside the admission host list",
                ));
            }
        }
        validate_fingerprint(&self.fingerprint)?;
        if self.world_size == 0 {
            return Err(invalid_submission_record(
                "admission world size must be positive",
            ));
        }
        if !self.peers.is_empty() && self.peers.len() != self.members.len() {
            return Err(invalid_submission_record(
                "admission peer list does not cover its members",
            ));
        }
        Ok(())
    }
}

/// Progress of the caller-owned pre-launch hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SubmissionHookPhase {
    /// The hook has not started.
    Pending,
    /// The hook is in flight or its result is unknown; it must not be repeated.
    Running,
    /// The hook completed successfully.
    Completed,
}

/// Progress of target-side admission and member publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SubmissionLaunchPhase {
    /// No immutable admission has been published.
    Pending,
    /// Admission and required target artifacts are ready for member launch.
    Ready,
    /// Every expected member has a durable launch record.
    Completed,
}

/// Mutable progress attached to an otherwise immutable submission record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionProgress {
    /// Hook lifecycle.
    pub hook: SubmissionHookPhase,
    /// Target launch lifecycle.
    pub launch: SubmissionLaunchPhase,
    /// Members whose launch was durably observed.
    pub launched_members: Vec<String>,
}

impl Default for SubmissionProgress {
    fn default() -> Self {
        Self {
            hook: SubmissionHookPhase::Pending,
            launch: SubmissionLaunchPhase::Pending,
            launched_members: Vec::new(),
        }
    }
}

/// Durable authority record for one matrix or gang submission.
///
/// Identity, manifest fingerprint, effective options, admission and member
/// ids are immutable once published. Only [`SubmissionProgress`] advances. This
/// lets a retry converge on the same target records after a lost response
/// without rerunning a hook or choosing a fresh placement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmissionRecord {
    /// Record protocol version.
    pub schema: String,
    /// Stable key shared by every retry.
    pub submission_id: String,
    /// Manifest identity stored on the authority.
    pub manifest_id: String,
    /// Matrix or gang.
    pub kind: crate::manifest::ManifestKind,
    /// Effective manifest and submission fingerprint.
    pub fingerprint: String,
    /// Timestamp from the winning authority claim.
    pub created_at_ms: u64,
    /// Effective non-secret submit options.
    pub options: SubmissionOptions,
    /// Candidate hosts captured before any hook or launch side effect.
    ///
    /// This is the recovery search boundary. It remains immutable when a
    /// retry's current candidate set is reordered, grown, or shrunk.
    pub candidate_hosts: Vec<String>,
    /// Probed identity for every candidate host, captured in the same order
    /// as [`Self::candidate_hosts`].
    #[serde(default)]
    pub candidate_host_identities: Vec<SubmissionCandidateHost>,
    /// Planned members, in deterministic ordinal order.
    pub member_ids: Vec<SubmissionMember>,
    /// Pinned admission, once preparation and target artifacts are ready.
    pub admission: Option<SubmissionAdmission>,
    /// Hook and launch progress.
    pub progress: SubmissionProgress,
}

impl SubmissionRecord {
    /// Classifies a recognized record version without validating its contents.
    ///
    /// `None` means the schema field is unknown. Call [`Self::validate`] or
    /// [`Self::decode`] before trusting any record data.
    #[must_use]
    pub fn version_classification(&self) -> Option<SubmissionRecordVersion> {
        match self.schema.as_str() {
            LEGACY_SUBMISSION_RECORD_VERSION => Some(SubmissionRecordVersion::LegacyV3),
            SUBMISSION_RECORD_VERSION => Some(SubmissionRecordVersion::CoordinatedV4),
            _ => None,
        }
    }

    /// Returns whether this record carries the coordinated v4 fence.
    ///
    /// This only classifies the schema field; callers must validate decoded
    /// records before using their contents.
    #[must_use]
    pub fn is_coordinated(&self) -> bool {
        self.version_classification() == Some(SubmissionRecordVersion::CoordinatedV4)
    }

    /// Validates a record before it is allowed to authorize coordinated work.
    ///
    /// Legacy records remain valid for inspection and round-tripping, but do
    /// not carry the fence required for coordinated placement.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error when the record is malformed or is a
    /// recognized legacy version.
    pub fn validate_coordinated(&self) -> Result<(), AuthorityError> {
        self.validate()?;
        if !self.is_coordinated() {
            return Err(invalid_submission_record(
                "legacy submission record cannot authorize coordinated work",
            ));
        }
        Ok(())
    }

    /// Creates a pending record before target side effects.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error when identity, options, members, or
    /// timestamp are invalid.
    pub fn new(
        submission_id: impl Into<String>,
        manifest_id: impl Into<String>,
        kind: crate::manifest::ManifestKind,
        fingerprint: impl Into<String>,
        created_at_ms: u64,
        options: SubmissionOptions,
        member_ids: Vec<SubmissionMember>,
    ) -> Result<Self, AuthorityError> {
        Self::new_with_candidates(
            submission_id,
            manifest_id,
            kind,
            fingerprint,
            created_at_ms,
            options,
            Vec::new(),
            member_ids,
        )
    }

    /// Creates a pending record with its complete original candidate set.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error when identity, options, candidates,
    /// members, or timestamp are invalid.
    #[allow(
        clippy::too_many_arguments,
        reason = "the constructor mirrors the immutable fields of the wire record"
    )]
    pub fn new_with_candidates(
        submission_id: impl Into<String>,
        manifest_id: impl Into<String>,
        kind: crate::manifest::ManifestKind,
        fingerprint: impl Into<String>,
        created_at_ms: u64,
        options: SubmissionOptions,
        candidate_hosts: Vec<String>,
        member_ids: Vec<SubmissionMember>,
    ) -> Result<Self, AuthorityError> {
        Self::new_with_candidates_and_identities(
            submission_id,
            manifest_id,
            kind,
            fingerprint,
            created_at_ms,
            options,
            candidate_hosts,
            Vec::new(),
            member_ids,
        )
    }

    /// Creates a pending record with candidate names and their probed target
    /// identities.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error when any identity does not correspond
    /// to the candidate snapshot.
    #[allow(
        clippy::too_many_arguments,
        reason = "the constructor mirrors the immutable fields of the wire record"
    )]
    pub fn new_with_candidates_and_identities(
        submission_id: impl Into<String>,
        manifest_id: impl Into<String>,
        kind: crate::manifest::ManifestKind,
        fingerprint: impl Into<String>,
        created_at_ms: u64,
        options: SubmissionOptions,
        candidate_hosts: Vec<String>,
        candidate_host_identities: Vec<SubmissionCandidateHost>,
        member_ids: Vec<SubmissionMember>,
    ) -> Result<Self, AuthorityError> {
        let record = Self {
            schema: SUBMISSION_RECORD_VERSION.to_owned(),
            submission_id: submission_id.into(),
            manifest_id: manifest_id.into(),
            kind,
            fingerprint: fingerprint.into(),
            created_at_ms,
            options,
            candidate_hosts,
            candidate_host_identities,
            member_ids,
            admission: None,
            progress: SubmissionProgress::default(),
        };
        record.validate()?;
        Ok(record)
    }

    /// Validates a decoded or newly built record.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for malformed immutable fields or
    /// impossible phase combinations.
    #[allow(
        clippy::too_many_lines,
        reason = "all durable submission phase invariants are validated together"
    )]
    pub fn validate(&self) -> Result<(), AuthorityError> {
        if self.version_classification().is_none() {
            return Err(invalid_submission_record(
                "unsupported submission record version",
            ));
        }
        validate_submission_component("submission id", &self.submission_id)?;
        validate_submission_component("manifest id", &self.manifest_id)?;
        if self.submission_id.len() != 64
            || !self
                .submission_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(invalid_submission_record(
                "submission id is not a 64-character digest",
            ));
        }
        validate_fingerprint(&self.fingerprint)?;
        validate_created_at(Some(self.created_at_ms))?;
        self.options.validate()?;
        if self.candidate_hosts.len() > MAX_SUBMISSION_HOSTS {
            return Err(invalid_submission_record(
                "submission candidate host list is oversized",
            ));
        }
        let mut candidate_hosts = std::collections::BTreeSet::new();
        for host in &self.candidate_hosts {
            validate_submission_component("submission candidate host", host)?;
            if !candidate_hosts.insert(host.as_str()) {
                return Err(invalid_submission_record(
                    "submission candidate host list contains a duplicate",
                ));
            }
        }
        if !self.candidate_host_identities.is_empty() {
            if self.candidate_host_identities.len() != self.candidate_hosts.len() {
                return Err(invalid_submission_record(
                    "candidate host identities do not cover the candidate snapshot",
                ));
            }
            let mut identity_hosts = std::collections::BTreeSet::new();
            for (name, identity) in self
                .candidate_hosts
                .iter()
                .zip(&self.candidate_host_identities)
            {
                identity.validate()?;
                if identity.name != *name || !identity_hosts.insert(identity.name.as_str()) {
                    return Err(invalid_submission_record(
                        "candidate host identity does not match the candidate snapshot",
                    ));
                }
            }
        }
        if self.member_ids.len() > MAX_SUBMISSION_MEMBERS {
            return Err(invalid_submission_record(
                "submission member list is oversized",
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut ordinals = std::collections::BTreeSet::new();
        for member in &self.member_ids {
            member.validate()?;
            if !ids.insert(&member.id) || !ordinals.insert(member.ordinal) {
                return Err(invalid_submission_record(
                    "submission member identity is duplicated",
                ));
            }
        }
        if let Some(admission) = &self.admission {
            admission.validate()?;
            let mut admission_ordinals = std::collections::BTreeSet::new();
            for member in &admission.members {
                let Some(immutable) = self.member_ids.iter().find(|candidate| {
                    candidate.id == member.id && candidate.ordinal == member.ordinal
                }) else {
                    return Err(invalid_submission_record(
                        "admission contains an unknown immutable member",
                    ));
                };
                if immutable.id != member.id || !admission_ordinals.insert(member.ordinal) {
                    return Err(invalid_submission_record(
                        "admission members differ from immutable submission members",
                    ));
                }
            }
            let launched: std::collections::BTreeSet<&str> = self
                .progress
                .launched_members
                .iter()
                .map(String::as_str)
                .collect();
            if launched
                .iter()
                .any(|id| !admission.members.iter().any(|member| member.id == *id))
            {
                return Err(invalid_submission_record(
                    "launched member has no immutable admission",
                ));
            }
        }
        let launched: std::collections::BTreeSet<&str> = self
            .progress
            .launched_members
            .iter()
            .map(String::as_str)
            .collect();
        if launched.len() != self.progress.launched_members.len()
            || self
                .progress
                .launched_members
                .iter()
                .any(|id| !ids.contains(id))
        {
            return Err(invalid_submission_record(
                "launched member list is invalid or duplicated",
            ));
        }
        match self.progress.launch {
            SubmissionLaunchPhase::Pending if self.admission.is_some() => {
                return Err(invalid_submission_record("pending launch has an admission"));
            }
            SubmissionLaunchPhase::Ready | SubmissionLaunchPhase::Completed
                if self.admission.is_none() =>
            {
                return Err(invalid_submission_record(
                    "launch progress has no admission",
                ));
            }
            SubmissionLaunchPhase::Completed
                if launched.len()
                    != self
                        .admission
                        .as_ref()
                        .map_or(0, |admission| admission.members.len())
                    || (self.kind == crate::manifest::ManifestKind::Matrix
                        && self
                            .admission
                            .as_ref()
                            .is_none_or(|admission| admission.members.len() != ids.len())) =>
            {
                return Err(invalid_submission_record(
                    "completed launch does not cover every member",
                ));
            }
            _ => {}
        }
        if self.progress.launch == SubmissionLaunchPhase::Completed
            && self.progress.hook != SubmissionHookPhase::Completed
        {
            return Err(invalid_submission_record(
                "completed launch has an incomplete hook",
            ));
        }
        Ok(())
    }

    /// Returns the stable filename or key for this record.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.submission_id
    }

    /// Returns whether the hook may safely be invoked by this client.
    #[must_use]
    pub fn hook_may_start(&self) -> bool {
        self.progress.hook == SubmissionHookPhase::Pending
    }

    /// Marks the hook as in flight. Unknown completion remains in this state,
    /// so reconnecting callers never repeat a potentially applied side effect.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error if the phase is not pending.
    pub fn mark_hook_running(&mut self) -> Result<(), AuthorityError> {
        if !self.hook_may_start() {
            return Err(invalid_submission_record(
                "hook is already running or complete",
            ));
        }
        self.progress.hook = SubmissionHookPhase::Running;
        Ok(())
    }

    /// Marks a successfully completed hook.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error when no hook is in flight.
    pub fn mark_hook_completed(&mut self) -> Result<(), AuthorityError> {
        if self.progress.hook != SubmissionHookPhase::Running {
            return Err(invalid_submission_record("hook is not running"));
        }
        self.progress.hook = SubmissionHookPhase::Completed;
        Ok(())
    }

    /// Publishes immutable admission and marks target artifacts launch-ready.
    ///
    /// An existing admission must compare byte-for-byte, which makes a retry
    /// reuse the original placement instead of selecting a new one.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for an invalid or conflicting admission,
    /// or an incomplete hook.
    pub fn mark_launch_ready(
        &mut self,
        admission: SubmissionAdmission,
    ) -> Result<(), AuthorityError> {
        admission.validate()?;
        if self.progress.hook != SubmissionHookPhase::Completed {
            return Err(invalid_submission_record(
                "launch cannot become ready before hook completion",
            ));
        }
        if self.admission.as_ref().is_some_and(|old| old != &admission) {
            return Err(invalid_submission_record(
                "retry supplied a different admission",
            ));
        }
        if admission.members.iter().any(|admitted| {
            !self
                .member_ids
                .iter()
                .any(|member| member.id == admitted.id && member.ordinal == admitted.ordinal)
        }) {
            return Err(invalid_submission_record(
                "admission contains a member outside the immutable submission",
            ));
        }
        self.admission = Some(admission);
        if self.progress.launch == SubmissionLaunchPhase::Pending {
            self.progress.launch = SubmissionLaunchPhase::Ready;
        }
        self.validate()
    }

    /// Records one member's pinned admission before its target launch.
    ///
    /// Matrix placement is incremental: a full admission cannot be known
    /// while the drain is waiting for capacity. The partial admission remains
    /// durable, and a retry therefore knows every member that was already
    /// assigned before a response was lost. Gang callers use
    /// [`Self::mark_launch_ready`] once their all-or-nothing admission exists.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for an unknown member, a changed host,
    /// or an invalid admission snapshot.
    pub fn mark_member_admitted(
        &mut self,
        member_id: &str,
        host: &str,
        hosts: &[String],
    ) -> Result<(), AuthorityError> {
        let immutable = self
            .member_ids
            .iter()
            .find(|member| member.id == member_id)
            .cloned()
            .ok_or_else(|| invalid_submission_record("admitted member is not in submission"))?;
        validate_submission_component("admission host", host)?;
        let mut admission_hosts = hosts.to_vec();
        if !admission_hosts.iter().any(|candidate| candidate == host) {
            admission_hosts.push(host.to_owned());
        }
        admission_hosts.sort();
        admission_hosts.dedup();
        let mut members = self
            .admission
            .as_ref()
            .map_or_else(Vec::new, |admission| admission.members.clone());
        if let Some(existing) = members.iter().find(|member| member.id == member_id) {
            if existing.host.as_deref() != Some(host) {
                return Err(invalid_submission_record(
                    "retry supplied a different admitted host",
                ));
            }
        } else {
            members.push(SubmissionMember::on_host(
                immutable.id.clone(),
                immutable.ordinal,
                host,
            ));
        }
        members.sort_by_key(|member| member.ordinal);
        let admission =
            SubmissionAdmission::new(admission_hosts, members, self.fingerprint.clone())?;
        if let Some(old) = &self.admission
            && old.members.iter().any(|old_member| {
                admission
                    .members
                    .iter()
                    .find(|member| member.id == old_member.id)
                    .is_none_or(|member| member.host != old_member.host)
            })
        {
            return Err(invalid_submission_record(
                "retry changed an already admitted member",
            ));
        }
        self.admission = Some(admission);
        if self.progress.launch == SubmissionLaunchPhase::Pending {
            self.progress.launch = SubmissionLaunchPhase::Ready;
        }
        self.validate()
    }

    /// Records one member's durable launch result.
    ///
    /// Duplicate observations are idempotent. The record reaches Completed
    /// only after every immutable member id has been observed, so a partial
    /// matrix drain cannot be reported as `AlreadyDone`.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for an unknown member or an attempt
    /// before launch-ready.
    pub fn mark_member_launched(&mut self, member_id: &str) -> Result<(), AuthorityError> {
        if !self.member_ids.iter().any(|member| member.id == member_id) {
            return Err(invalid_submission_record(
                "launched member is not in the submission",
            ));
        }
        if self.progress.launch == SubmissionLaunchPhase::Completed {
            if self
                .progress
                .launched_members
                .iter()
                .any(|id| id == member_id)
            {
                return Ok(());
            }
            return Err(invalid_submission_record(
                "completed launch is missing the observed member",
            ));
        }
        if self.progress.launch != SubmissionLaunchPhase::Ready {
            return Err(invalid_submission_record("member launch is not ready"));
        }
        if !self.admission.as_ref().is_some_and(|admission| {
            admission
                .members
                .iter()
                .any(|member| member.id == member_id)
        }) {
            return Err(invalid_submission_record(
                "member launch has no pinned admission",
            ));
        }
        if !self
            .progress
            .launched_members
            .iter()
            .any(|id| id == member_id)
        {
            self.progress.launched_members.push(member_id.to_owned());
        }
        let complete_members = self
            .admission
            .as_ref()
            .map_or(self.member_ids.len(), |admission| admission.members.len());
        if self.progress.launched_members.len() == complete_members
            && (self.kind == crate::manifest::ManifestKind::Gang
                || complete_members == self.member_ids.len())
        {
            self.progress.launch = SubmissionLaunchPhase::Completed;
        }
        self.validate()
    }

    /// Returns true only when the hook and every planned member are complete.
    #[must_use]
    pub fn is_completed(&self) -> bool {
        let complete_members = self
            .admission
            .as_ref()
            .map_or(self.member_ids.len(), |admission| admission.members.len());
        self.progress.hook == SubmissionHookPhase::Completed
            && self.progress.launch == SubmissionLaunchPhase::Completed
            && self.progress.launched_members.len() == complete_members
            && (self.kind == crate::manifest::ManifestKind::Gang
                || complete_members == self.member_ids.len())
    }

    /// Encodes a validated record for atomic target publication.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for invalid or oversized records.
    pub fn encode(&self) -> Result<Vec<u8>, AuthorityError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)
            .map_err(|_| invalid_submission_record("record serialization failed"))?;
        if bytes.len() > MAX_SUBMISSION_RECORD_BYTES {
            return Err(invalid_submission_record("record exceeds the size limit"));
        }
        Ok(bytes)
    }

    /// Decodes a bounded, validated record from target state.
    ///
    /// # Errors
    ///
    /// Returns an invalid-record error for oversized, malformed, or
    /// semantically inconsistent bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, AuthorityError> {
        if bytes.len() > MAX_SUBMISSION_RECORD_BYTES {
            return Err(invalid_submission_record("record exceeds the size limit"));
        }
        let record: Self = serde_json::from_slice(bytes)
            .map_err(|_| invalid_submission_record("record is not valid submission JSON"))?;
        record.validate()?;
        Ok(record)
    }
}

fn invalid_submission_record(reason: &'static str) -> AuthorityError {
    AuthorityError::InvalidSubmissionRecord { reason }
}

fn validate_submission_component(field: &'static str, value: &str) -> Result<(), AuthorityError> {
    if value.is_empty()
        || value.len() > MAX_AUTHORITY_COMPONENT_BYTES
        || value == "."
        || value == ".."
        || value
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace() || matches!(ch, '/' | '\\'))
    {
        return Err(AuthorityError::InvalidSubmissionField { field });
    }
    Ok(())
}

fn validate_submission_text(field: &'static str, value: &str) -> Result<(), AuthorityError> {
    if value.is_empty()
        || value.len() > MAX_SUBMISSION_RECORD_BYTES
        || value.chars().any(char::is_control)
    {
        return Err(AuthorityError::InvalidSubmissionField { field });
    }
    Ok(())
}

fn is_submission_env_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_AUTHORITY_COMPONENT_BYTES
        && name.bytes().enumerate().all(|(index, byte)| {
            byte == b'_'
                || (byte.is_ascii_alphanumeric() && (index > 0 || byte.is_ascii_alphabetic()))
        })
}

fn validate_created_at(created_at_ms: Option<u64>) -> Result<(), AuthorityError> {
    if created_at_ms.is_some_and(|value| value == 0 || value > MAX_ULID_TIMESTAMP_MS) {
        return Err(AuthorityError::InvalidCreatedAt);
    }
    Ok(())
}

/// A typed result from an authority claim operation.
///
/// The older [`TokenClaim`] remains for compatibility with read-only legacy
/// helpers. New writers use this shape so a changed submission is distinct
/// from an ordinary replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthorityClaim {
    /// The caller won the exclusive claim and may proceed to side effects.
    Won(TokenOwner),
    /// A complete existing owner record was found.
    Existing(TokenOwner),
    /// The claim directory exists but its owner record is not published yet.
    Pending,
    /// A lookup found no claim directory at all.
    ///
    /// This is distinct from [`Self::Pending`]: a pending record is owned by
    /// another in-flight writer and cannot be taken over on elapsed time.
    Absent,
    /// The token exists, but its owner fingerprint differs from the request.
    Conflict {
        /// Existing owner record.
        existing: TokenOwner,
        /// Fingerprint requested by the replay.
        requested_fingerprint: String,
    },
}

impl AuthorityClaim {
    /// Classifies an existing authority record for a replay.
    ///
    /// A record without a fingerprint is never accepted as an equivalent
    /// replay: old records do not prove that their submission bytes match the
    /// new request. This keeps a legacy or partially published record from
    /// turning a changed manifest into a second accepted execution.
    #[must_use]
    pub fn for_existing(existing: TokenOwner, requested_fingerprint: &str) -> Self {
        if existing.fingerprint.as_deref() == Some(requested_fingerprint) {
            Self::Existing(existing)
        } else {
            Self::Conflict {
                existing,
                requested_fingerprint: requested_fingerprint.to_owned(),
            }
        }
    }
}

/// A legacy token claim discovered during a read-only migration scan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyClaim {
    /// Legacy authority locator that was scanned.
    pub authority: String,
    /// Namespace recorded by the legacy reader, when available.
    pub namespace: String,
    /// Legacy token digest/path component.
    pub digest: String,
    /// Raw or framed owner value.
    pub owner: String,
    /// Immutable fingerprint, if the old record carried one.
    pub fingerprint: Option<String>,
}

/// Evidence returned by a read-only legacy-authority scanner.
///
/// A boolean such as "scan complete" is only an assertion by the caller. The
/// scanner instead records every authority it actually opened, allowing the
/// planner to compare that set with the declared set before it merges any
/// claims. Empty authorities remain representable in `scanned_authorities`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyScan {
    /// Authorities visited successfully by the scanner.
    pub scanned_authorities: std::collections::BTreeSet<String>,
    /// Claims read from those authorities.
    pub claims: Vec<LegacyClaim>,
}

impl LegacyScan {
    /// Creates scan evidence from visited authorities and decoded claims.
    #[must_use]
    pub fn new(
        scanned_authorities: impl IntoIterator<Item = String>,
        claims: Vec<LegacyClaim>,
    ) -> Self {
        Self {
            scanned_authorities: scanned_authorities.into_iter().collect(),
            claims,
        }
    }
}

/// Two claims that cannot be merged automatically during migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyConflict {
    /// Token digest shared by the conflicting records.
    pub digest: String,
    /// All distinct owners retained for operator resolution.
    pub owners: Vec<TokenOwner>,
}

/// The read-only result of a legacy claim scan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MigrationPlan {
    /// Authority that will own the migrated records after an explicit cutover.
    pub authority: TokenAuthority,
    /// Claims that were provably identical and can be merged.
    pub claims: std::collections::BTreeMap<String, TokenOwner>,
    /// Conflicting claims retained without choosing a winner.
    pub conflicts: Vec<LegacyConflict>,
    /// Whether the scan has enough evidence for an operator-approved cutover.
    pub ready_to_cutover: bool,
}

/// Errors from planning a legacy authority migration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MigrationError {
    /// A writer could still publish to a legacy authority.
    #[error("legacy token authorities must be fenced before migration")]
    WritersNotFenced,
    /// The declared authority set was not scanned completely.
    #[error(
        "legacy token migration needs a complete scan of {expected} declared authority set(s); only {observed} were scanned"
    )]
    IncompleteScan {
        /// Number of declared authorities.
        expected: usize,
        /// Number of authorities present in claims.
        observed: usize,
    },
    /// The scanner's visited-authority evidence does not match the declared
    /// set. Claims are never merged from a partial or over-broad scan.
    #[error(
        "legacy token migration scan covered {observed} authority set(s), but {expected} were declared"
    )]
    ScanSetMismatch {
        /// Number of declared authorities.
        expected: usize,
        /// Number of distinct authorities actually visited.
        observed: usize,
    },
    /// No legacy authority was declared.
    #[error("legacy token migration needs at least one declared authority")]
    NoDeclaredAuthorities,
    /// A new namespace would forget old claims.
    #[error(
        "token migration cannot reset namespace from {old:?} to {new:?}; retain the old namespace or perform an explicit fenced migration"
    )]
    NamespaceReset {
        /// Namespace in old claims.
        old: String,
        /// Proposed target namespace.
        new: String,
    },
    /// A claim came from an authority outside the declared scan set.
    #[error("legacy token claim names undeclared authority {authority:?}")]
    UndeclaredAuthority {
        /// Authority named by the claim.
        authority: String,
    },
    /// A digest/path component was malformed.
    #[error("legacy token claim has malformed digest {digest:?}")]
    MalformedDigest {
        /// The invalid digest.
        digest: String,
    },
    /// The same authority was listed twice.
    #[error("legacy migration declares authority {authority:?} more than once")]
    DuplicateAuthority {
        /// The duplicate authority.
        authority: String,
    },
    /// A legacy owner record could not be decoded or safely framed.
    #[error("legacy token claim for digest {digest:?} has malformed owner metadata")]
    MalformedOwner {
        /// The digest whose owner was malformed.
        digest: String,
    },
    /// The proposed authority configuration is invalid.
    #[error("legacy migration proposed an invalid authority: {message}")]
    InvalidAuthority {
        /// Validation detail.
        message: String,
    },
}

/// Plans a migration from explicit scanner evidence.
///
/// The older [`plan_legacy_migration`] compatibility entry point accepts a
/// caller boolean because it predates this evidence type. New migration code
/// must call this function so an omitted empty authority cannot be mistaken
/// for a complete scan.
///
/// # Errors
///
/// Returns [`MigrationError::ScanSetMismatch`] or the same validation errors
/// as [`plan_legacy_migration`].
pub fn plan_legacy_migration_from_scan(
    authority: TokenAuthority,
    declared_authorities: &[String],
    scan: &LegacyScan,
    writers_fenced: bool,
) -> Result<MigrationPlan, MigrationError> {
    let declared: std::collections::BTreeSet<&str> =
        declared_authorities.iter().map(String::as_str).collect();
    let observed: std::collections::BTreeSet<&str> = scan
        .scanned_authorities
        .iter()
        .map(String::as_str)
        .collect();
    if declared != observed {
        return Err(MigrationError::ScanSetMismatch {
            expected: declared.len(),
            observed: observed.len(),
        });
    }
    plan_legacy_migration(
        authority,
        declared_authorities,
        &scan.claims,
        writers_fenced,
        true,
    )
}

/// Plans migration without writing either old or new authority state.
///
/// The caller must fence every old writer first and provide the complete
/// declared authority set. Claims with exactly the same owner and fingerprint
/// are merged. Any disagreement is retained in [`MigrationPlan::conflicts`],
/// and the plan is not marked ready. The function never selects a fresh
/// namespace as a recovery shortcut.
///
/// # Errors
///
/// Returns [`MigrationError`] when evidence is incomplete or the proposed
/// authority would reset the old namespace.
pub fn plan_legacy_migration(
    authority: TokenAuthority,
    declared_authorities: &[String],
    claims: &[LegacyClaim],
    writers_fenced: bool,
    scan_complete: bool,
) -> Result<MigrationPlan, MigrationError> {
    authority
        .validate()
        .map_err(|error| MigrationError::InvalidAuthority {
            message: error.to_string(),
        })?;
    if !writers_fenced {
        return Err(MigrationError::WritersNotFenced);
    }
    if declared_authorities.is_empty() {
        return Err(MigrationError::NoDeclaredAuthorities);
    }
    let mut declared = std::collections::BTreeSet::<String>::new();
    for locator in declared_authorities {
        validate_component("locator", locator).map_err(|error| {
            MigrationError::InvalidAuthority {
                message: error.to_string(),
            }
        })?;
        if !declared.insert(locator.clone()) {
            return Err(MigrationError::DuplicateAuthority {
                authority: locator.clone(),
            });
        }
    }
    for claim in claims {
        if !declared.contains(&claim.authority) {
            return Err(MigrationError::UndeclaredAuthority {
                authority: claim.authority.clone(),
            });
        }
    }
    // `scan_complete` is the scanner's attestation that every declared
    // authority was visited. An authority with no claims has no `LegacyClaim`
    // row, so deriving completeness from the set of claim rows would reject a
    // valid empty authority and confuse "no records" with "not scanned".
    if !scan_complete {
        return Err(MigrationError::IncompleteScan {
            expected: declared.len(),
            observed: claims
                .iter()
                .map(|claim| claim.authority.as_str())
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
        });
    }
    for claim in claims {
        if claim.digest.is_empty()
            || claim.digest.len() > 256
            || claim.digest == "."
            || claim.digest == ".."
            || claim
                .digest
                .chars()
                .any(|ch| !(ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')))
        {
            return Err(MigrationError::MalformedDigest {
                digest: claim.digest.clone(),
            });
        }
        if claim.namespace != authority.namespace {
            return Err(MigrationError::NamespaceReset {
                old: claim.namespace.clone(),
                new: authority.namespace.clone(),
            });
        }
    }

    let mut grouped: std::collections::BTreeMap<String, Vec<TokenOwner>> =
        std::collections::BTreeMap::new();
    for claim in claims {
        // A frame is `owner-v1.<len>.<payload>` (see `frame_owner`), so only
        // the version *followed by its delimiter* marks one; a raw legacy
        // owner such as `owner-v1legacy` merely shares the letters.
        let is_frame = claim
            .owner
            .strip_prefix(TOKEN_OWNER_FRAME_VERSION)
            .is_some_and(|rest| rest.starts_with('.'));
        let owner = if is_frame {
            TokenOwner::from_frame(&claim.owner, claim.fingerprint.as_deref())
        } else {
            TokenOwner::new(&claim.owner, claim.fingerprint.as_deref())
        }
        .map_err(|_| MigrationError::MalformedOwner {
            digest: claim.digest.clone(),
        })?;
        let owners = grouped.entry(claim.digest.clone()).or_default();
        if !owners.contains(&owner) {
            owners.push(owner);
        }
    }

    let mut merged = std::collections::BTreeMap::new();
    let mut conflicts = Vec::new();
    for (digest, owners) in grouped {
        if owners.len() == 1 {
            if let Some(owner) = owners.into_iter().next() {
                merged.insert(digest, owner);
            }
        } else {
            conflicts.push(LegacyConflict { digest, owners });
        }
    }
    Ok(MigrationPlan {
        authority,
        ready_to_cutover: conflicts.is_empty(),
        claims: merged,
        conflicts,
    })
}

/// Frames an owner identity as a bounded, path-safe value.
///
/// The frame carries a version and byte length in addition to URL-safe base64.
/// This makes a line parser reject truncation, duplicate fields, and control
/// names before any value reaches a target path.
///
/// # Errors
///
/// Returns [`AuthorityError::InvalidOwner`] for an empty or oversized owner.
pub fn frame_owner(owner: &str) -> Result<String, AuthorityError> {
    let bytes = owner.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_OWNER_BYTES {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner must be non-empty and within the size limit",
        });
    }
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    Ok(format!(
        "{TOKEN_OWNER_FRAME_VERSION}.{}.{}",
        bytes.len(),
        encoded
    ))
}

/// Decodes and validates an opaque owner frame.
///
/// # Errors
///
/// Returns [`AuthorityError::InvalidOwner`] for any version, length, base64,
/// UTF-8, or size mismatch.
pub fn unframe_owner(frame: &str) -> Result<String, AuthorityError> {
    let mut fields = frame.split('.');
    let Some(version) = fields.next() else {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame has no version",
        });
    };
    let Some(length) = fields.next() else {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame has no byte length",
        });
    };
    let Some(encoded) = fields.next() else {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame has no payload",
        });
    };
    if version != TOKEN_OWNER_FRAME_VERSION || fields.next().is_some() {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame has an unsupported version or extra fields",
        });
    }
    let expected = length
        .parse::<usize>()
        .map_err(|_| AuthorityError::InvalidOwner {
            reason: "owner frame length is not a number",
        })?;
    if expected == 0 || expected > MAX_OWNER_BYTES {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame length is outside the size limit",
        });
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| AuthorityError::InvalidOwner {
            reason: "owner frame payload is not URL-safe base64",
        })?;
    if bytes.len() != expected {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame length does not match its payload",
        });
    }
    let canonical = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&bytes);
    if canonical != encoded {
        return Err(AuthorityError::InvalidOwner {
            reason: "owner frame payload is not canonically encoded",
        });
    }
    String::from_utf8(bytes).map_err(|_| AuthorityError::InvalidOwner {
        reason: "owner frame payload is not UTF-8",
    })
}

/// Creates a stable SHA-256 fingerprint of canonical effective submission
/// bytes.
///
/// Uses the vetted `sha2` dependency in both native and types-only builds, so
/// browser fixtures and native submissions compare the same digest. The
/// types-only build still performs no launch or target claim.
#[must_use]
pub fn fingerprint(bytes: &[u8]) -> String {
    digest_bytes(b"spacedeck/submission-fingerprint/v1\0", bytes)
}

/// Creates the compare-and-swap digest for one encoded submission record.
///
/// The target computes the same digest over the bytes already on disk while
/// holding its submission lock. Keeping this separate from the effective
/// submission fingerprint makes the CAS cover the complete serialized record,
/// including mutable progress, without changing the public submit identity.
#[must_use]
pub fn submission_record_digest(bytes: &[u8]) -> String {
    digest_bytes(b"spacedeck/submission-record/v1\0", bytes)
}

/// Hashes a set of labelled fields with unambiguous length prefixes.
///
/// This is the canonical helper for effective submit options. Callers should
/// include every safety-relevant field after defaults and normalization, while
/// keeping raw secret values inside the hashed bytes only.
#[must_use]
pub fn fingerprint_fields(fields: &[(&str, &[u8])]) -> String {
    let mut canonical = Vec::new();
    for (name, value) in fields {
        append_len_prefixed(&mut canonical, name.as_bytes());
        append_len_prefixed(&mut canonical, value);
    }
    fingerprint(&canonical)
}

/// Computes a namespace-scoped digest for a raw token.
fn namespaced_digest(namespace: &str, token: &str) -> Result<String, AuthorityError> {
    if token.is_empty() || token.len() > MAX_OWNER_BYTES || token.chars().any(char::is_control) {
        return Err(AuthorityError::InvalidToken);
    }
    let mut canonical = Vec::new();
    append_len_prefixed(&mut canonical, namespace.as_bytes());
    append_len_prefixed(&mut canonical, token.as_bytes());
    Ok(digest_bytes(b"spacedeck/token/v2\0", &canonical))
}

fn append_len_prefixed(out: &mut Vec<u8>, bytes: &[u8]) {
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn digest_bytes(domain: &[u8], bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let digest = digest_bytes_raw(domain, bytes);
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

fn digest_bytes_raw(domain: &[u8], bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest as _, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(domain);
    hasher.update(bytes);
    let digest = hasher.finalize();
    digest.into()
}

fn validate_component(field: &'static str, value: &str) -> Result<(), AuthorityError> {
    if value.is_empty() {
        return Err(AuthorityError::EmptyComponent { field });
    }
    if value.len() > MAX_AUTHORITY_COMPONENT_BYTES {
        return Err(AuthorityError::InvalidComponent {
            field,
            reason: "value exceeds the byte-size limit",
        });
    }
    if value == "." || value == ".." {
        return Err(AuthorityError::InvalidComponent {
            field,
            reason: "dot path components are not allowed",
        });
    }
    if value
        .chars()
        .any(|ch| ch.is_control() || ch.is_whitespace() || matches!(ch, '/' | '\\'))
    {
        return Err(AuthorityError::InvalidComponent {
            field,
            reason: "value contains whitespace, control characters, or path separators",
        });
    }
    Ok(())
}

fn validate_fingerprint(value: &str) -> Result<String, AuthorityError> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(AuthorityError::InvalidFingerprint);
    }
    Ok(value.to_owned())
}

/// Errors from authority, owner, and token identity validation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthorityError {
    /// A required component was empty.
    #[error("token authority {field} is empty")]
    EmptyComponent {
        /// Component name.
        field: &'static str,
    },
    /// A component violates its bounded path/configuration grammar.
    #[error("token authority {field} is invalid: {reason}")]
    InvalidComponent {
        /// Component name.
        field: &'static str,
        /// Validation reason.
        reason: &'static str,
    },
    /// The configured locator does not exist in the complete inventory.
    #[error("token authority locator {locator:?} is not present in the inventory")]
    UnknownLocator {
        /// Configured host name.
        locator: String,
    },
    /// An invalid inventory contains the locator more than once.
    #[error("token authority locator {locator:?} appears more than once in the inventory")]
    DuplicateLocator {
        /// Configured host name.
        locator: String,
    },
    /// The protocol version is not understood.
    #[error("token protocol {found:?} is unsupported; expected {expected:?}")]
    UnsupportedProtocol {
        /// Record version.
        found: String,
        /// Supported version.
        expected: &'static str,
    },
    /// The digest version is not understood.
    #[error("token digest {found:?} is unsupported; expected {expected:?}")]
    UnsupportedDigest {
        /// Record version.
        found: String,
        /// Supported version.
        expected: &'static str,
    },
    /// A token digest is malformed.
    #[error("token digest {digest:?} is not a 64-character hexadecimal value")]
    InvalidDigest {
        /// Malformed digest.
        digest: String,
    },
    /// A token is outside the bounded request grammar.
    #[error("idempotency token is empty, oversized, or contains control characters")]
    InvalidToken,
    /// An owner identity cannot be framed or decoded safely.
    #[error("token owner is invalid: {reason}")]
    InvalidOwner {
        /// Validation reason.
        reason: &'static str,
    },
    /// A stored owner fingerprint is malformed.
    #[error("token owner fingerprint is not a 64-character hexadecimal value")]
    InvalidFingerprint,
    /// A persisted creation time cannot fit in the ULID timestamp prefix.
    #[error("token owner creation time is outside the 48-bit ULID range")]
    InvalidCreatedAt,
    /// The authority locator answered with a different machine identity.
    #[error("token authority machine identity mismatch: expected {expected:?}, got {actual:?}")]
    MachineIdMismatch {
        /// Identity pinned in configuration.
        expected: String,
        /// Identity returned by the probe.
        actual: String,
    },
    /// A durable submission record is malformed or violates its phase
    /// invariants.
    #[error("submission record is invalid: {reason}")]
    InvalidSubmissionRecord {
        /// Validation detail that is safe to expose without record contents.
        reason: &'static str,
    },
    /// A submission record field is outside its bounded path-safe grammar.
    #[error("submission record field {field} is invalid")]
    InvalidSubmissionField {
        /// Field name.
        field: &'static str,
    },
}

/// A 64-bit FNV-1a hash of a token.
///
/// Hand-rolled rather than `DefaultHasher`, which is explicitly not stable
/// across Rust releases: a token's home host must be the same on a laptop, on
/// the drain client, and next year, or the mechanism silently stops working
/// after a toolchain upgrade. FNV-1a is four lines and fixed forever.
#[must_use]
pub fn hash(token: &str) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut acc = OFFSET;
    for byte in token.as_bytes() {
        acc ^= u64::from(*byte);
        acc = acc.wrapping_mul(PRIME);
    }
    acc
}

/// The hash, as the directory name a claim uses.
#[must_use]
pub fn digest(token: &str) -> String {
    format!("{:016x}", hash(token))
}

/// Which host holds a token's record.
///
/// **Rendezvous hashing**, not `hash(token) % len`. The difference is the whole
/// point of this function, and the first version got it wrong in a way that
/// quietly disarmed the mechanism.
///
/// A token's home has to stay put, because that is the only place a retry knows
/// to look: the architecture says as much — derive it from placement and "a retry re-runs
/// placement, lands on a different host, finds no token, and launches the
/// duplicate the mechanism exists to prevent". Deriving it from the token and
/// then indexing modulo the fleet size has exactly that failure with an extra
/// step. Adding one host to the inventory changes `len`, which moves *almost
/// every* token: the retry asks a host that has never heard of it, is told it
/// won, and launches the duplicate. The design records the unreachable-home
/// case and not this one.
///
/// Rendezvous hashing scores every host for the token and takes the highest.
/// Adding a host moves only the tokens that host now scores highest for —
/// roughly one in N rather than nearly all — and removing one moves only the
/// tokens it held, which is the case the fleet sweep already covers because
/// that host is gone.
///
/// The name breaks a tie, so the answer never depends on the order the
/// configuration file happened to list its hosts in.
///
/// Returns `None` only for an empty fleet.
#[must_use]
pub fn home<'a>(token: &str, hosts: &'a [Host]) -> Option<&'a Host> {
    hosts.iter().max_by(|a, b| {
        score(token, &a.name)
            .cmp(&score(token, &b.name))
            // Highest score wins; the name breaks a tie so two hosts that
            // collide still resolve the same way on every client.
            .then_with(|| a.name.cmp(&b.name))
    })
}

/// One host's rendezvous score for a token.
///
/// The token and the host name are hashed *together*, which is what makes the
/// score independent of how many other hosts exist.
///
/// The FNV output is then run through a finalising mix, and that is not
/// decoration. FNV-1a folds bytes in sequence, so two host names sharing a
/// prefix — `h1` and `h11`, `queue1` and `queue10`, which is what a real
/// inventory looks like — produce correlated hashes, and correlated scores
/// break the property this function exists for. Measured before the mix:
/// adding one host to a fleet of ten moved a quarter of all tokens, where
/// rendezvous hashing should move one in eleven. After: one in eleven.
fn score(token: &str, host: &str) -> u64 {
    mix(hash(&format!("{token}\u{1f}{host}")))
}

/// `SplitMix64`'s finalising mix: avalanche for a hash that has little of its own.
///
/// Kept separate from [`hash`], whose exact output is pinned by a test and used
/// as a directory name on every target — changing that would orphan every live
/// token record, which is a migration rather than a bug fix.
fn mix(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// The outcome of trying to claim a token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenClaim {
    /// This caller won; nothing had used the token before.
    Won,
    /// Someone already used it, and this is what they launched.
    Lost {
        /// The job or manifest id recorded by the winner.
        owner: String,
    },
    /// The token is claimed but the winner has not recorded its id yet.
    ///
    /// Distinct from `Lost` on purpose: the caller should retry rather than
    /// conclude anything, because the winner is milliseconds away from writing
    /// the record and reporting "already submitted, id unknown" is useless.
    Pending,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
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

    #[test]
    fn a_legacy_owner_that_merely_starts_with_the_frame_version_is_a_raw_owner() {
        // A frame is `owner-v1.<len>.<payload>`; a legacy display name such as
        // `owner-v1legacy` shares the version's letters but not its delimiter
        // and must migrate as a raw owner rather than fail as a broken frame.
        let authority = TokenAuthority {
            locator: "authority".to_owned(),
            machine_id: "machine-a".to_owned(),
            namespace: "fleet-v1".to_owned(),
        };
        let claim = |digest: &str, owner: String| LegacyClaim {
            authority: "old-a".to_owned(),
            namespace: "fleet-v1".to_owned(),
            digest: digest.to_owned(),
            owner,
            fingerprint: None,
        };
        let claims = [
            claim("legacy", "owner-v1legacy".to_owned()),
            claim("framed", frame_owner("client").unwrap()),
        ];
        let plan = plan_legacy_migration(authority, &["old-a".to_owned()], &claims, true, true)
            .expect("a raw legacy owner must migrate");
        assert_eq!(
            plan.claims["legacy"],
            TokenOwner::new("owner-v1legacy", None).unwrap()
        );
        assert_eq!(
            plan.claims["framed"],
            TokenOwner::new("client", None).unwrap()
        );
    }

    #[test]
    fn the_hash_is_fixed_rather_than_whatever_the_toolchain_provides() {
        // Pinned values. If these change, every live token relocates and the
        // mechanism silently stops preventing duplicates.
        assert_eq!(hash(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(hash("a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(digest("sweep-2026-08-21").len(), 16);
    }

    #[test]
    fn a_token_lands_on_the_same_host_however_the_inventory_is_ordered() {
        // The retry that this mechanism exists for often runs on a different
        // machine, whose configuration file may list the same hosts in a
        // different order.
        let forward = vec![host("a"), host("b"), host("c"), host("d")];
        let backward = vec![host("d"), host("c"), host("b"), host("a")];
        for token in ["one", "two", "three", "a-longer-token-value"] {
            assert_eq!(
                home(token, &forward).unwrap().name,
                home(token, &backward).unwrap().name,
                "{token}"
            );
        }
    }

    #[test]
    fn adding_a_host_moves_almost_no_tokens() {
        // The property the whole function exists for. A token's home is the
        // only place a retry knows to look, so a home that moves when the
        // inventory changes hands the retry a host that has never heard of the
        // token — which answers "won", and the duplicate launches.
        //
        // `hash(token) % len` moves nearly every token when `len` changes by
        // one. Rendezvous hashing moves only those the new host now scores
        // highest for.
        let before: Vec<Host> = (1..=10).map(|i| host(&format!("h{i}"))).collect();
        let mut after = before.clone();
        after.push(host("h11"));

        let tokens: Vec<String> = (0..400).map(|i| format!("token-{i}")).collect();
        let moved = tokens
            .iter()
            .filter(|t| home(t, &before).map(|h| &h.name) != home(t, &after).map(|h| &h.name))
            .count();

        // One in eleven is the expectation; the bound is loose enough not to be
        // flaky and tight enough that `% len` — which moves roughly nine in ten
        // — could never pass it.
        assert!(
            moved < tokens.len() / 4,
            "{moved} of {} tokens changed home when one host was added",
            tokens.len()
        );

        // And every token that did *not* move must still resolve to a host that
        // exists, which is what makes the survivors safe rather than merely
        // unchanged.
        for token in &tokens {
            assert!(home(token, &after).is_some());
        }
    }

    #[test]
    fn removing_a_host_moves_only_what_it_held() {
        // The other direction, and the one the fleet sweep already covers: a
        // token homed on a host that is gone has to move, and nothing else
        // should.
        let before: Vec<Host> = (1..=8).map(|i| host(&format!("h{i}"))).collect();
        let after: Vec<Host> = before.iter().filter(|h| h.name != "h3").cloned().collect();

        for i in 0..300 {
            let token = format!("t-{i}");
            let was = home(&token, &before).map(|h| h.name.clone());
            let now = home(&token, &after).map(|h| h.name.clone());
            if was.as_deref() != Some("h3") {
                assert_eq!(was, now, "token {token} moved although its home remained");
            }
        }
    }

    #[test]
    fn different_tokens_spread_over_the_fleet() {
        // Not a uniformity guarantee, just a check that the hash is doing
        // something: all tokens landing on one host would work but would make
        // that host a single point of failure for every submit.
        let hosts: Vec<Host> = ["a", "b", "c", "d", "e", "f", "g", "h"]
            .into_iter()
            .map(host)
            .collect();
        let mut seen = std::collections::BTreeSet::new();
        for i in 0..64 {
            seen.insert(home(&format!("token-{i}"), &hosts).unwrap().name.clone());
        }
        assert!(seen.len() > 1, "every token landed on {seen:?}");
    }

    #[test]
    fn an_empty_fleet_has_no_home() {
        assert!(home("x", &[]).is_none());
    }

    #[test]
    fn one_host_is_always_the_home() {
        let hosts = vec![host("only")];
        assert_eq!(home("anything", &hosts).unwrap().name, "only");
    }

    fn pending_submission_record() -> SubmissionRecord {
        SubmissionRecord::new(
            "a".repeat(64),
            "manifest",
            crate::manifest::ManifestKind::Matrix,
            "b".repeat(64),
            1,
            SubmissionOptions {
                allow_degraded: false,
                drain_to_completion: false,
                max_parallel: 1,
                max_tenants: None,
                retention_days: 1,
                log_cap_bytes: 1,
                env_passthrough: Vec::new(),
            },
            vec![SubmissionMember::new("matrix:0", 0)],
        )
        .unwrap()
    }

    #[test]
    fn new_submission_records_use_the_coordinated_version() {
        let record = pending_submission_record();

        assert_eq!(record.schema, SUBMISSION_RECORD_VERSION);
        assert_eq!(
            record.version_classification(),
            Some(SubmissionRecordVersion::CoordinatedV4)
        );
        assert!(record.is_coordinated());
        record.validate().unwrap();
        record.validate_coordinated().unwrap();
    }

    #[test]
    fn legacy_submission_records_decode_and_round_trip_without_upgrade() {
        let mut value = serde_json::to_value(pending_submission_record()).unwrap();
        value["schema"] = serde_json::Value::String(LEGACY_SUBMISSION_RECORD_VERSION.to_owned());
        let encoded = serde_json::to_vec(&value).unwrap();

        let record = SubmissionRecord::decode(&encoded).unwrap();
        assert_eq!(
            record.version_classification(),
            Some(SubmissionRecordVersion::LegacyV3)
        );
        assert!(!record.is_coordinated());
        assert_eq!(record.schema, LEGACY_SUBMISSION_RECORD_VERSION);
        assert!(record.validate_coordinated().is_err());

        let round_tripped = SubmissionRecord::decode(&record.encode().unwrap()).unwrap();
        assert_eq!(round_tripped, record);
        assert_eq!(round_tripped.schema, LEGACY_SUBMISSION_RECORD_VERSION);
    }

    #[test]
    fn unknown_submission_record_version_is_not_classified_or_validated() {
        let mut record = pending_submission_record();
        record.schema = "spacedeck/submission-v5".to_owned();

        assert_eq!(record.version_classification(), None);
        assert!(!record.is_coordinated());
        assert!(record.validate().is_err());
    }
}
