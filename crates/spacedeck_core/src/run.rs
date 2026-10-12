//! WASM-clean identity and permit model for coordinated manifest runs.
//!
//! This module describes durable authority records. Storage, locking, snapshot
//! publication, target admission, and liveness evidence remain in system-gated
//! adapters. A permit stays counted until a caller supplies attributable
//! quiescence and advances it to its retained released tombstone.

use std::io::{self, Write};

use serde::{Deserialize, Deserializer, Serialize};
use thiserror::Error;

use crate::{
    job::JobObservation,
    manifest::ManifestKind,
    token::{
        MAX_SUBMISSION_HOSTS, MAX_SUBMISSION_MEMBERS, SubmissionCandidateHost, SubmissionMember,
        SubmissionOptions, TokenIdentity,
    },
};

/// Sidecar protocol version. This is separate from public result envelopes and
/// existing token submission records.
pub const RUN_RECORD_VERSION: &str = "spacedeck/run-v1";

/// Maximum encoded size of one coordinated run record.
pub const MAX_RUN_RECORD_BYTES: usize = 8 * 1024 * 1024;

/// Canonical opaque identity of one coordinated manifest run.
///
/// IDs are supplied by the caller or minted by the authority adapter. This
/// type validates their representation but does not choose a randomness
/// source, keeping the shared model clean for `wasm32-unknown-unknown`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct RunId(String);

impl RunId {
    /// Parses a canonical 64-character lowercase hexadecimal run ID.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for any other representation.
    pub fn parse(value: impl Into<String>) -> Result<Self, RunError> {
        let id = Self(value.into());
        id.validate()?;
        Ok(id)
    }

    /// Creates a run ID after validating its canonical representation.
    ///
    /// This is an alias for [`Self::parse`].
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for a noncanonical ID.
    pub fn new(value: impl Into<String>) -> Result<Self, RunError> {
        Self::parse(value)
    }

    /// Returns the canonical run ID text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Validates an existing run ID.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] unless the ID contains exactly 64
    /// lowercase hexadecimal bytes.
    pub fn validate(&self) -> Result<(), RunError> {
        if self.0.len() != 64
            || !self
                .0
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(RunError::Invalid {
                reason: "run id must be 64 lowercase hexadecimal characters",
            });
        }
        Ok(())
    }
}

impl std::fmt::Display for RunId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for RunId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(value).map_err(serde::de::Error::custom)
    }
}

/// Execution backend used by the pinned authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunBackend {
    /// Authority accessed over the configured SSH transport.
    Ssh,
    /// Authority accessed through the local account.
    Local,
}

/// Complete authority identity that fences authority replacement and transport
/// context changes between coordinated operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunAuthorityPin {
    /// Stable namespace shared by cooperating clients.
    pub namespace: String,
    /// Configured authority locator from the full inventory.
    pub locator: String,
    /// Effective connection endpoint selected for the authority.
    pub endpoint: String,
    /// Effective backend used to reach the authority.
    pub backend: RunBackend,
    /// Measured immutable machine identity.
    pub machine_id: String,
    /// Explicit physical state root on the authority, after path resolution.
    pub physical_state_root: String,
    /// Effective UID that owns and accesses authority state.
    pub execution_uid: u32,
    /// Digest of the transport approval identity, excluding secret material.
    pub transport_identity_digest: String,
}

impl RunAuthorityPin {
    /// Validates the authority pin before it is persisted or used.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for missing, unbounded, or malformed
    /// identity components, a non-absolute state root, or a noncanonical
    /// transport digest.
    pub fn validate(&self) -> Result<(), RunError> {
        validate_component("authority namespace", &self.namespace)?;
        validate_component("authority locator", &self.locator)?;
        validate_text("authority endpoint", &self.endpoint)?;
        validate_component("authority machine id", &self.machine_id)?;
        validate_text("authority state root", &self.physical_state_root)?;
        if !self.physical_state_root.starts_with('/') {
            return Err(RunError::Invalid {
                reason: "authority physical state root must be absolute",
            });
        }
        validate_digest("transport identity digest", &self.transport_identity_digest)?;
        Ok(())
    }
}

/// Lifecycle of one member's run-wide capacity permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunPermitState {
    /// Atomically reserved before target slot admission or launch.
    Reserved,
    /// Launch was attempted or acknowledged; uncertainty remains held.
    Submitted,
    /// Attributable quiescence was observed; retained to prevent relaunch.
    Released,
}

/// One durable member permit. The member and job IDs plus selected host are
/// fixed by the first reservation and remain in the released tombstone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunPermit {
    /// Stable member identity from the run's immutable member set.
    pub member_id: String,
    /// Stable target job identity selected for this member.
    pub job_id: String,
    /// Winning pinned candidate host.
    pub host: String,
    /// Permit state. Reserved and Submitted both consume the cap.
    pub state: RunPermitState,
}

/// Why a reserve operation did not acquire a new permit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunReserveResult {
    /// New permit acquired and pinned.
    Acquired {
        /// The newly persisted permit.
        permit: RunPermit,
    },
    /// An identical retry reuses the winning permit and pinned host.
    ExistingIdentical {
        /// The permit created by the first successful reservation.
        permit: RunPermit,
    },
    /// Caller cap or persisted run cap is currently full.
    Full {
        /// Effective cap that prevented another reservation.
        cap: usize,
    },
    /// This member already has a different stable job identity.
    Conflict,
}

/// Checked observation evidence required to release one held permit.
///
/// Fields are private so callers must derive this value from a matching
/// [`JobObservation`] through [`Self::from_observation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunReleaseEvidence {
    run_id: RunId,
    manifest_id: String,
    member_id: String,
    job_id: String,
    host: String,
}

impl RunReleaseEvidence {
    /// Builds evidence only from an exact, attributable quiescent observation.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::InvalidReleaseEvidence`] for any missing,
    /// uncertain, diagnostic, nonterminal, or mismatched observation.
    pub fn from_observation(
        run: &RunRecord,
        member_id: &str,
        observed_host: &str,
        boot_id: &str,
        observation: &JobObservation,
    ) -> Result<Self, RunError> {
        run.validate()?;
        let permit = run
            .permits
            .iter()
            .find(|permit| permit.member_id == member_id)
            .ok_or(RunError::InvalidReleaseEvidence {
                reason: "observation has no matching run permit",
            })?;
        if permit.host != observed_host
            || permit.job_id != observation.id.as_str()
            || observation.run_id.as_ref() != Some(&run.run_id)
            || observation.run_id_error.is_some()
            || observation.manifest.as_deref() != Some(run.manifest_id.as_str())
            || observation.liveness_error.is_some()
            || observation.group_alive
            || observation.supervisor_alive
        {
            return Err(RunError::InvalidReleaseEvidence {
                reason: "observation identity or liveness is uncertain or mismatched",
            });
        }
        let reconciled = observation.reconcile(boot_id);
        if !reconciled.is_terminal() || reconciled.holds_slots() {
            return Err(RunError::InvalidReleaseEvidence {
                reason: "observation does not establish quiescence",
            });
        }
        Ok(Self {
            run_id: run.run_id.clone(),
            manifest_id: run.manifest_id.clone(),
            member_id: member_id.to_owned(),
            job_id: observation.id.as_str().to_owned(),
            host: observed_host.to_owned(),
        })
    }
}

/// Durable authority sidecar for one coordinated manifest run.
///
/// The manifest bytes live in a separate immutable private snapshot named by
/// `snapshot_digest`. `SubmissionRecord` remains the owner of hook and launch
/// retry progress; this record contains only the optional stable token pointer
/// and shared permit state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunRecord {
    /// Sidecar protocol version.
    pub schema: String,
    /// Canonical ID of this run; token-backed runs use their stable submission
    /// identity as the run ID.
    pub run_id: RunId,
    /// Monotonic sidecar revision advanced on each persisted mutation.
    pub revision: u64,
    /// Manifest name used for explicit discovery and selection.
    pub manifest_id: String,
    /// Matrix or gang manifest kind.
    pub kind: ManifestKind,
    /// Effective manifest and submission fingerprint.
    pub fingerprint: String,
    /// Timestamp chosen when the run identity was first acquired.
    pub created_at_ms: u64,
    /// Effective non-secret submission options. `max_parallel` is immutable.
    pub options: SubmissionOptions,
    /// Digest of the immutable private run-scoped manifest snapshot.
    pub snapshot_digest: String,
    /// Configured authority identity and current transport pin.
    pub authority: RunAuthorityPin,
    /// Complete original candidate target identities.
    pub candidates: Vec<SubmissionCandidateHost>,
    /// Stable members in deterministic ordinal order. A member host may move
    /// from absent to its first permit's winning host, then never change.
    pub members: Vec<SubmissionMember>,
    /// Optional pointer to the existing token claim used for retry progress.
    pub token_identity: Option<TokenIdentity>,
    /// Member permits, including released tombstones.
    pub permits: Vec<RunPermit>,
}

impl RunRecord {
    /// Constructs and validates an initial run sidecar at revision zero.
    ///
    /// # Errors
    ///
    /// Returns [`RunError`] when any run identity, immutable pin, member,
    /// option, or snapshot digest is malformed or violates the sidecar
    /// invariants.
    #[allow(
        clippy::too_many_arguments,
        reason = "the constructor mirrors the immutable fields of the versioned sidecar"
    )]
    pub fn new(
        run_id: RunId,
        manifest_id: impl Into<String>,
        kind: ManifestKind,
        fingerprint: impl Into<String>,
        created_at_ms: u64,
        options: SubmissionOptions,
        snapshot_digest: impl Into<String>,
        authority: RunAuthorityPin,
        candidates: Vec<SubmissionCandidateHost>,
        members: Vec<SubmissionMember>,
        token_identity: Option<TokenIdentity>,
    ) -> Result<Self, RunError> {
        let record = Self {
            schema: RUN_RECORD_VERSION.to_owned(),
            run_id,
            revision: 0,
            manifest_id: manifest_id.into(),
            kind,
            fingerprint: fingerprint.into(),
            created_at_ms,
            options,
            snapshot_digest: snapshot_digest.into(),
            authority,
            candidates,
            members,
            token_identity,
            permits: Vec::new(),
        };
        record.validate()?;
        Ok(record)
    }

    /// Validates a decoded sidecar and all cross-field invariants.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for unsupported versions, malformed
    /// identities, oversized or duplicate sets, invalid pins, or impossible
    /// permit/member relationships.
    #[allow(
        clippy::too_many_lines,
        reason = "durable sidecar invariants are validated together"
    )]
    pub fn validate(&self) -> Result<(), RunError> {
        if self.schema != RUN_RECORD_VERSION {
            return Err(RunError::Invalid {
                reason: "unsupported run record version",
            });
        }
        self.run_id.validate()?;
        validate_component("manifest id", &self.manifest_id)?;
        validate_digest("run fingerprint", &self.fingerprint)?;
        validate_digest("snapshot digest", &self.snapshot_digest)?;
        if self.created_at_ms == 0 || self.created_at_ms > crate::token::MAX_ULID_TIMESTAMP_MS {
            return Err(RunError::Invalid {
                reason: "creation timestamp is outside the supported range",
            });
        }
        self.options.validate().map_err(|_| RunError::Invalid {
            reason: "submission options are invalid",
        })?;
        self.authority.validate()?;
        if self.token_identity.as_ref().is_some_and(|identity| {
            identity.validate().is_err() || identity.namespace != self.authority.namespace
        }) {
            return Err(RunError::Invalid {
                reason: "token identity is invalid or belongs to another namespace",
            });
        }
        if self.candidates.is_empty() || self.candidates.len() > MAX_SUBMISSION_HOSTS {
            return Err(RunError::Invalid {
                reason: "candidate list is empty or oversized",
            });
        }
        let mut candidate_names = std::collections::BTreeSet::new();
        for candidate in &self.candidates {
            candidate.validate().map_err(|_| RunError::Invalid {
                reason: "candidate identity is invalid",
            })?;
            if !candidate_names.insert(candidate.name.as_str()) {
                return Err(RunError::Invalid {
                    reason: "candidate list contains a duplicate host",
                });
            }
        }
        if self.members.is_empty() || self.members.len() > MAX_SUBMISSION_MEMBERS {
            return Err(RunError::Invalid {
                reason: "member list is empty or oversized",
            });
        }
        let mut member_ids = std::collections::BTreeSet::new();
        let mut ordinals = std::collections::BTreeSet::new();
        for member in &self.members {
            validate_component("member id", &member.id)?;
            if member.host.as_ref().is_some_and(|host| {
                validate_component("member host", host).is_err()
                    || !candidate_names.contains(host.as_str())
            }) {
                return Err(RunError::Invalid {
                    reason: "member host is invalid or outside the candidates",
                });
            }
            if !member_ids.insert(member.id.as_str()) || !ordinals.insert(member.ordinal) {
                return Err(RunError::Invalid {
                    reason: "member IDs or ordinals are duplicated",
                });
            }
        }
        if self.permits.len() > self.members.len() {
            return Err(RunError::Invalid {
                reason: "permit set exceeds the member count",
            });
        }
        if self.held_permits() > self.options.max_parallel {
            return Err(RunError::Invalid {
                reason: "held permits exceed the persisted run cap",
            });
        }
        let mut permitted_members = std::collections::BTreeSet::new();
        let mut permitted_jobs = std::collections::BTreeSet::new();
        for permit in &self.permits {
            validate_component("permit member id", &permit.member_id)?;
            validate_component("permit job id", &permit.job_id)?;
            validate_component("permit host", &permit.host)?;
            crate::job::JobId::parse(&permit.job_id).map_err(|_| RunError::Invalid {
                reason: "permit job id is malformed",
            })?;
            let Some(member) = self
                .members
                .iter()
                .find(|member| member.id == permit.member_id)
            else {
                return Err(RunError::Invalid {
                    reason: "permit references an unknown member",
                });
            };
            if !candidate_names.contains(permit.host.as_str())
                || member.host.as_deref() != Some(permit.host.as_str())
                || !permitted_members.insert(permit.member_id.as_str())
                || !permitted_jobs.insert(permit.job_id.as_str())
            {
                return Err(RunError::Invalid {
                    reason: "permit identity, host pin, or uniqueness is invalid",
                });
            }
        }
        Ok(())
    }

    /// Returns the number of permits that still consume run-wide capacity.
    #[must_use]
    pub fn held_permits(&self) -> usize {
        self.permits
            .iter()
            .filter(|permit| permit.state != RunPermitState::Released)
            .count()
    }

    /// Reserves capacity for one member, before target slot admission.
    ///
    /// An identical retry receives the first winning reservation, including
    /// its pinned host, even if its current placement proposal differs. A
    /// smaller caller cap limits this call's admission; a larger cap than the
    /// persisted run cap is rejected.
    ///
    /// # Errors
    ///
    /// Returns [`RunError`] for malformed state or an attempted cap increase.
    pub fn reserve_member(
        &mut self,
        member_id: &str,
        job_id: &str,
        proposed_host: &str,
        caller_cap: usize,
    ) -> Result<RunReserveResult, RunError> {
        self.validate()?;
        validate_component("member id", member_id)?;
        validate_component("job id", job_id)?;
        crate::job::JobId::parse(job_id).map_err(|_| RunError::Invalid {
            reason: "job id is malformed",
        })?;
        if caller_cap == 0 {
            return Err(RunError::Invalid {
                reason: "caller cap must be positive",
            });
        }
        if caller_cap > self.options.max_parallel {
            return Err(RunError::CapIncrease {
                requested: caller_cap,
                persisted: self.options.max_parallel,
            });
        }
        let Some(member_index) = self
            .members
            .iter()
            .position(|member| member.id == member_id)
        else {
            return Err(RunError::UnknownMember {
                member_id: member_id.to_owned(),
            });
        };
        if let Some(existing) = self
            .permits
            .iter()
            .find(|permit| permit.member_id == member_id)
        {
            if existing.job_id != job_id {
                return Ok(RunReserveResult::Conflict);
            }
            return Ok(RunReserveResult::ExistingIdentical {
                permit: existing.clone(),
            });
        }
        validate_component("proposed host", proposed_host)?;
        if !self
            .candidates
            .iter()
            .any(|candidate| candidate.name == proposed_host)
        {
            return Err(RunError::Invalid {
                reason: "proposed host is outside the original candidates",
            });
        }
        if self.members[member_index]
            .host
            .as_deref()
            .is_some_and(|host| host != proposed_host)
        {
            return Ok(RunReserveResult::Conflict);
        }
        if self.held_permits() >= caller_cap {
            return Ok(RunReserveResult::Full { cap: caller_cap });
        }
        let revision = next_revision(self.revision)?;
        self.members[member_index].host = Some(proposed_host.to_owned());
        let permit = RunPermit {
            member_id: member_id.to_owned(),
            job_id: job_id.to_owned(),
            host: proposed_host.to_owned(),
            state: RunPermitState::Reserved,
        };
        self.permits.push(permit.clone());
        self.revision = revision;
        self.validate()?;
        Ok(RunReserveResult::Acquired { permit })
    }

    /// Marks a reserved member as submitted. Repeating the same transition is
    /// idempotent; a released tombstone cannot be submitted again.
    ///
    /// # Errors
    ///
    /// Returns [`RunError`] for an unknown or mismatched permit, an illegal
    /// transition, or exhausted revision counter.
    pub fn mark_submitted(&mut self, member_id: &str, job_id: &str) -> Result<(), RunError> {
        self.validate()?;
        let permit_index = self.permit_index(member_id, job_id)?;
        match self.permits[permit_index].state {
            RunPermitState::Reserved => {
                let revision = next_revision(self.revision)?;
                self.permits[permit_index].state = RunPermitState::Submitted;
                self.revision = revision;
                self.validate()
            }
            RunPermitState::Submitted => Ok(()),
            RunPermitState::Released => Err(RunError::IllegalTransition {
                reason: "released permit cannot be submitted again",
            }),
        }
    }

    /// Releases a held permit only after attributable quiescence for its exact
    /// pinned member. The released permit remains as a no-relaunch tombstone.
    ///
    /// # Errors
    ///
    /// Returns [`RunError`] for mismatched identity, an unknown permit, or an
    /// exhausted revision counter.
    #[allow(
        clippy::needless_pass_by_value,
        reason = "release evidence is consumed as the capability for this state transition"
    )]
    pub fn release_member(&mut self, evidence: RunReleaseEvidence) -> Result<(), RunError> {
        self.validate()?;
        if evidence.run_id != self.run_id || evidence.manifest_id != self.manifest_id {
            return Err(RunError::InvalidReleaseEvidence {
                reason: "evidence belongs to another run or manifest",
            });
        }
        let permit_index = self.permit_index(&evidence.member_id, &evidence.job_id)?;
        if self.permits[permit_index].host != evidence.host {
            return Err(RunError::InvalidReleaseEvidence {
                reason: "evidence host differs from the permit pin",
            });
        }
        if self.permits[permit_index].state == RunPermitState::Released {
            return Ok(());
        }
        let revision = next_revision(self.revision)?;
        self.permits[permit_index].state = RunPermitState::Released;
        self.revision = revision;
        self.validate()
    }

    /// Encodes a validated run sidecar within its protocol byte ceiling.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for invalid records, serialization
    /// failure, or encoded records over [`MAX_RUN_RECORD_BYTES`].
    pub fn encode(&self) -> Result<Vec<u8>, RunError> {
        self.validate()?;
        let mut writer = BoundedRecordWriter::default();
        if serde_json::to_writer(&mut writer, self).is_err() {
            return Err(RunError::Invalid {
                reason: if writer.exceeded {
                    "run record exceeds the encoded size limit"
                } else {
                    "run record serialization failed"
                },
            });
        }
        Ok(writer.bytes)
    }

    /// Decodes a bounded and validated run sidecar.
    ///
    /// The byte ceiling is checked before JSON parsing to bound parser work.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::Invalid`] for oversized, malformed, or invalid
    /// sidecars.
    pub fn decode(bytes: &[u8]) -> Result<Self, RunError> {
        if bytes.len() > MAX_RUN_RECORD_BYTES {
            return Err(RunError::Invalid {
                reason: "run record exceeds the encoded size limit",
            });
        }
        let record: Self = serde_json::from_slice(bytes).map_err(|_| RunError::Invalid {
            reason: "run record is not valid JSON",
        })?;
        record.validate()?;
        Ok(record)
    }

    /// Validates a proposed persisted update against its prior revision.
    ///
    /// Immutable run identity, authority and options cannot change. A member's
    /// host may transition once from absent to the first permit's pinned host;
    /// permits cannot disappear, change identity, or move backwards.
    ///
    /// # Errors
    ///
    /// Returns [`RunError::InvalidUpdate`] if the proposed record is not the
    /// next monotonic revision of `previous`.
    pub fn validate_update_from(&self, previous: &Self) -> Result<(), RunError> {
        previous.validate()?;
        self.validate()?;
        if self.revision
            != previous
                .revision
                .checked_add(1)
                .ok_or(RunError::RevisionExhausted)?
        {
            return Err(RunError::InvalidUpdate {
                reason: "revision is not exactly one greater than the prior revision",
            });
        }
        if self.schema != previous.schema
            || self.run_id != previous.run_id
            || self.manifest_id != previous.manifest_id
            || self.kind != previous.kind
            || self.fingerprint != previous.fingerprint
            || self.created_at_ms != previous.created_at_ms
            || self.options != previous.options
            || self.snapshot_digest != previous.snapshot_digest
            || self.authority != previous.authority
            || self.candidates != previous.candidates
            || self.token_identity != previous.token_identity
            || self.members.len() != previous.members.len()
        {
            return Err(RunError::InvalidUpdate {
                reason: "immutable run identity changed",
            });
        }
        self.validate_member_updates(previous)?;
        self.validate_permit_updates(previous)?;
        Ok(())
    }

    fn validate_member_updates(&self, previous: &Self) -> Result<(), RunError> {
        for (prior, current) in previous.members.iter().zip(&self.members) {
            let allowed_host = prior.host.as_ref().or_else(|| {
                previous
                    .permits
                    .iter()
                    .find(|permit| permit.member_id == prior.id)
                    .map(|permit| &permit.host)
            });
            let newly_reserved_host = self
                .permits
                .iter()
                .find(|permit| {
                    permit.member_id == prior.id
                        && !previous
                            .permits
                            .iter()
                            .any(|old| old.member_id == permit.member_id)
                })
                .map(|permit| &permit.host);
            if current.id != prior.id
                || current.ordinal != prior.ordinal
                || current.local_rank != prior.local_rank
                || current.slots != prior.slots
                || allowed_host.is_some_and(|host| current.host.as_ref() != Some(host))
                || (prior.host.is_none()
                    && allowed_host.is_none()
                    && current.host.as_ref() != newly_reserved_host)
            {
                return Err(RunError::InvalidUpdate {
                    reason: "stable member identity or pinned host changed",
                });
            }
        }
        Ok(())
    }

    fn validate_permit_updates(&self, previous: &Self) -> Result<(), RunError> {
        if self.permits.len() < previous.permits.len() {
            return Err(RunError::InvalidUpdate {
                reason: "permit tombstone was removed",
            });
        }
        for (prior, current) in previous.permits.iter().zip(&self.permits) {
            if prior.member_id != current.member_id {
                return Err(RunError::InvalidUpdate {
                    reason: "existing permit order or identity changed",
                });
            }
            let allowed = current.job_id == prior.job_id
                && current.host == prior.host
                && matches!(
                    (prior.state, current.state),
                    (
                        RunPermitState::Reserved,
                        RunPermitState::Reserved
                            | RunPermitState::Submitted
                            | RunPermitState::Released
                    ) | (
                        RunPermitState::Submitted,
                        RunPermitState::Submitted | RunPermitState::Released
                    ) | (RunPermitState::Released, RunPermitState::Released)
                );
            if !allowed {
                return Err(RunError::InvalidUpdate {
                    reason: "permit identity changed or state moved backwards",
                });
            }
        }
        if self.permits.len() > previous.permits.len()
            && self
                .permits
                .iter()
                .filter(|permit| {
                    !previous
                        .permits
                        .iter()
                        .any(|old| old.member_id == permit.member_id)
                })
                .any(|permit| permit.state != RunPermitState::Reserved)
        {
            return Err(RunError::InvalidUpdate {
                reason: "new permit must begin in reserved state",
            });
        }
        Ok(())
    }

    fn permit_index(&self, member_id: &str, job_id: &str) -> Result<usize, RunError> {
        let index = self
            .permits
            .iter()
            .position(|permit| permit.member_id == member_id)
            .ok_or_else(|| RunError::UnknownMember {
                member_id: member_id.to_owned(),
            })?;
        if self.permits[index].job_id != job_id {
            return Err(RunError::IdentityConflict {
                member_id: member_id.to_owned(),
            });
        }
        Ok(index)
    }
}

/// Typed failures from run identity, sidecar validation and permit transitions.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RunError {
    /// Sidecar data or a method argument is malformed.
    #[error("invalid coordinated run: {reason}")]
    Invalid {
        /// Concise validation failure description.
        reason: &'static str,
    },
    /// A caller attempted to raise the persisted run concurrency ceiling.
    #[error("requested cap {requested} exceeds persisted run cap {persisted}")]
    CapIncrease {
        /// Cap requested by the caller.
        requested: usize,
        /// Immutable cap stored in the run record.
        persisted: usize,
    },
    /// The stable member is absent from the run.
    #[error("unknown coordinated run member {member_id:?}")]
    UnknownMember {
        /// Stable member ID that was not found.
        member_id: String,
    },
    /// A member is already associated with another stable job identity.
    #[error("coordinated run member {member_id:?} has a conflicting job identity")]
    IdentityConflict {
        /// Stable member ID whose job identity conflicts.
        member_id: String,
    },
    /// A permit transition violates its monotonic lifecycle.
    #[error("illegal coordinated run permit transition: {reason}")]
    IllegalTransition {
        /// Concise transition failure description.
        reason: &'static str,
    },
    /// The revision counter cannot advance without wrapping.
    #[error("coordinated run revision counter is exhausted")]
    RevisionExhausted,
    /// A persisted update differs from its prior immutable identity or state.
    #[error("invalid coordinated run update: {reason}")]
    InvalidUpdate {
        /// Concise immutable identity or monotonicity failure description.
        reason: &'static str,
    },
    /// Release evidence is missing, uncertain, or does not match the permit.
    #[error("invalid coordinated run release evidence: {reason}")]
    InvalidReleaseEvidence {
        /// Concise evidence validation failure description.
        reason: &'static str,
    },
}

fn validate_component(label: &'static str, value: &str) -> Result<(), RunError> {
    if value.is_empty()
        || value.len() > crate::token::MAX_AUTHORITY_COMPONENT_BYTES
        || value.bytes().any(|byte| {
            byte.is_ascii_control() || byte.is_ascii_whitespace() || b"/\\".contains(&byte)
        })
    {
        return Err(RunError::Invalid { reason: label });
    }
    Ok(())
}

fn validate_text(label: &'static str, value: &str) -> Result<(), RunError> {
    if value.is_empty()
        || value.len() > crate::token::MAX_AUTHORITY_COMPONENT_BYTES * 4
        || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err(RunError::Invalid { reason: label });
    }
    Ok(())
}

fn validate_digest(label: &'static str, value: &str) -> Result<(), RunError> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(RunError::Invalid { reason: label });
    }
    Ok(())
}

fn next_revision(revision: u64) -> Result<u64, RunError> {
    revision.checked_add(1).ok_or(RunError::RevisionExhausted)
}

#[derive(Default)]
struct BoundedRecordWriter {
    bytes: Vec<u8>,
    exceeded: bool,
}

impl Write for BoundedRecordWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(end) = self.bytes.len().checked_add(bytes.len()) else {
            return Err(io::Error::other("run record length overflowed"));
        };
        if end > MAX_RUN_RECORD_BYTES {
            self.exceeded = true;
            return Err(io::Error::other("run record exceeds the size limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::JobStatus;

    fn job_id(ordinal: u32) -> String {
        format!("sd-01J{ordinal:023}")
    }

    fn observation(run: &RunRecord, job_id: &str, status: JobStatus) -> JobObservation {
        JobObservation {
            id: crate::job::JobId::parse(job_id).unwrap(),
            status,
            pgid: None,
            group_alive: false,
            supervisor_alive: false,
            start_key: None,
            run_id: Some(run.run_id.clone()),
            run_id_error: None,
            tag: None,
            manifest: Some(run.manifest_id.clone()),
            gang: None,
            tenant: false,
            liveness_error: None,
        }
    }

    fn record(cap: usize) -> RunRecord {
        let candidates = vec![
            SubmissionCandidateHost::new("host-a", "a.example:22", "machine-a", "/state/a")
                .unwrap(),
            SubmissionCandidateHost::new("host-b", "b.example:22", "machine-b", "/state/b")
                .unwrap(),
        ];
        let authority = RunAuthorityPin {
            namespace: "fleet".to_owned(),
            locator: "authority".to_owned(),
            endpoint: "authority.example:22".to_owned(),
            backend: RunBackend::Ssh,
            machine_id: "authority-machine".to_owned(),
            physical_state_root: "/var/lib/spacedeck".to_owned(),
            execution_uid: 1000,
            transport_identity_digest: "a".repeat(64),
        };
        let options = SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: true,
            max_parallel: cap,
            max_tenants: None,
            retention_days: 7,
            log_cap_bytes: 4096,
            env_passthrough: Vec::new(),
        };
        RunRecord::new(
            RunId::parse("b".repeat(64)).unwrap(),
            "sweep",
            ManifestKind::Matrix,
            "c".repeat(64),
            1,
            options,
            "d".repeat(64),
            authority,
            candidates,
            vec![
                SubmissionMember::new("member-0", 0),
                SubmissionMember::new("member-1", 1),
            ],
            None,
        )
        .unwrap()
    }

    #[test]
    fn run_ids_reject_uppercase_and_malformed_wire_values() {
        assert!(RunId::parse("a".repeat(64)).is_ok());
        assert!(RunId::parse("A".repeat(64)).is_err());
        assert!(RunId::parse("0".repeat(63)).is_err());
        assert!(serde_json::from_str::<RunId>(&format!("\"{}\"", "A".repeat(64))).is_err());
    }

    #[test]
    fn independent_members_share_the_persisted_cap() {
        let mut run = record(1);
        let job0 = job_id(0);
        let job1 = job_id(1);
        assert!(matches!(
            run.reserve_member("member-0", &job0, "host-a", 1).unwrap(),
            RunReserveResult::Acquired { .. }
        ));
        assert_eq!(run.held_permits(), 1);
        assert_eq!(
            run.reserve_member("member-1", &job1, "host-b", 1).unwrap(),
            RunReserveResult::Full { cap: 1 }
        );
    }

    #[test]
    fn retries_converge_on_the_winning_host_and_job_identity() {
        let mut run = record(2);
        let job0 = job_id(0);
        let other_job = job_id(9);
        let first = run.reserve_member("member-0", &job0, "host-a", 2).unwrap();
        let RunReserveResult::Acquired { permit } = first else {
            panic!("first reservation must acquire");
        };
        assert_eq!(permit.host, "host-a");
        assert_eq!(
            run.reserve_member("member-0", &job0, "host-b", 2).unwrap(),
            RunReserveResult::ExistingIdentical { permit }
        );
        assert_eq!(
            run.reserve_member("member-0", &other_job, "host-b", 2)
                .unwrap(),
            RunReserveResult::Conflict
        );
        assert_eq!(run.revision, 1);
    }

    #[test]
    fn permit_transitions_are_monotonic_and_release_keeps_a_tombstone() {
        let mut run = record(1);
        let job0 = job_id(0);
        run.reserve_member("member-0", &job0, "host-a", 1).unwrap();
        let reserved = run.clone();
        run.mark_submitted("member-0", &job0).unwrap();
        assert_eq!(run.revision, 2);
        assert!(run.validate_update_from(&reserved).is_ok());
        let evidence = RunReleaseEvidence::from_observation(
            &run,
            "member-0",
            "host-a",
            "boot-id",
            &observation(&run, &job0, JobStatus::Exited(0)),
        )
        .unwrap();
        run.release_member(evidence.clone()).unwrap();
        assert_eq!(run.held_permits(), 0);
        assert_eq!(run.revision, 3);
        run.release_member(evidence).unwrap();
        assert_eq!(run.revision, 3);
        assert!(matches!(
            run.reserve_member("member-0", &job0, "host-b", 1).unwrap(),
            RunReserveResult::ExistingIdentical {
                permit: RunPermit {
                    state: RunPermitState::Released,
                    ..
                }
            }
        ));
        assert!(run.mark_submitted("member-0", &job0).is_err());
    }

    #[test]
    fn update_validation_rejects_cap_increase_and_pin_replacement() {
        let prior = record(2);
        let mut changed_cap = prior.clone();
        changed_cap.revision += 1;
        changed_cap.options.max_parallel = 3;
        assert!(changed_cap.validate_update_from(&prior).is_err());

        let mut changed_pin = prior.clone();
        changed_pin.revision += 1;
        changed_pin.authority.machine_id = "replacement".to_owned();
        assert!(changed_pin.validate_update_from(&prior).is_err());
    }

    #[test]
    fn validation_rejects_duplicate_members_and_invalid_pins() {
        let mut duplicate = record(2);
        duplicate.members[1].id = duplicate.members[0].id.clone();
        assert!(duplicate.validate().is_err());

        let mut invalid_pin = record(2);
        invalid_pin.authority.physical_state_root = "relative".to_owned();
        assert!(invalid_pin.validate().is_err());
        invalid_pin.authority.physical_state_root = "/state".to_owned();
        invalid_pin.authority.transport_identity_digest = "A".repeat(64);
        assert!(invalid_pin.validate().is_err());
    }

    #[test]
    fn release_evidence_rejects_uncertain_or_mismatched_observations() {
        let mut run = record(1);
        let job0 = job_id(0);
        run.reserve_member("member-0", &job0, "host-a", 1).unwrap();

        let mismatched_host = observation(&run, &job0, JobStatus::Exited(0));
        assert!(
            RunReleaseEvidence::from_observation(
                &run,
                "member-0",
                "host-b",
                "boot-id",
                &mismatched_host,
            )
            .is_err()
        );

        let mut diagnostic = observation(&run, &job0, JobStatus::Exited(0));
        diagnostic.liveness_error = Some("probe failed".to_owned());
        assert!(
            RunReleaseEvidence::from_observation(
                &run,
                "member-0",
                "host-a",
                "boot-id",
                &diagnostic,
            )
            .is_err()
        );

        let unkillable = observation(&run, &job0, JobStatus::Unkillable);
        assert!(
            RunReleaseEvidence::from_observation(
                &run,
                "member-0",
                "host-a",
                "boot-id",
                &unkillable,
            )
            .is_err()
        );

        let wrong_job = observation(&run, &job_id(1), JobStatus::Exited(0));
        assert!(RunReleaseEvidence::from_observation(
            &run,
            "member-0",
            "host-a",
            "boot-id",
            &wrong_job,
        )
        .is_err());
    }

    #[test]
    fn exact_quiescent_observation_releases_a_reserved_permit() {
        let mut run = record(1);
        let job0 = job_id(0);
        run.reserve_member("member-0", &job0, "host-a", 1).unwrap();
        let observation = observation(&run, &job0, JobStatus::Exited(0));
        let evidence = RunReleaseEvidence::from_observation(
            &run,
            "member-0",
            "host-a",
            "boot-id",
            &observation,
        )
        .unwrap();
        run.release_member(evidence).unwrap();
        assert_eq!(run.held_permits(), 0);
        assert_eq!(run.permits[0].state, RunPermitState::Released);
        assert_eq!(run.members[0].host.as_deref(), Some("host-a"));
    }

    #[test]
    fn validation_and_updates_reject_held_permits_over_the_persisted_cap() {
        let mut prior = record(1);
        let job0 = job_id(0);
        let job1 = job_id(1);
        prior
            .reserve_member("member-0", &job0, "host-a", 1)
            .unwrap();
        let mut over_cap = prior.clone();
        over_cap.revision += 1;
        over_cap.members[1].host = Some("host-b".to_owned());
        over_cap.permits.push(RunPermit {
            member_id: "member-1".to_owned(),
            job_id: job1,
            host: "host-b".to_owned(),
            state: RunPermitState::Reserved,
        });
        assert!(over_cap.validate().is_err());
        assert!(over_cap.validate_update_from(&prior).is_err());
    }

    #[test]
    fn run_sidecar_encoding_and_decoding_enforce_byte_ceilings() {
        let run = record(2);
        let encoded = run.encode().unwrap();
        assert_eq!(RunRecord::decode(&encoded).unwrap(), run);
        let too_large = vec![b' '; MAX_RUN_RECORD_BYTES + 1];
        assert!(RunRecord::decode(&too_large).is_err());

        let mut large = record(2);
        large.candidates.clear();
        let address = "a".repeat(crate::token::MAX_AUTHORITY_COMPONENT_BYTES * 4);
        let machine = "m".repeat(crate::token::MAX_AUTHORITY_COMPONENT_BYTES);
        let root = format!("/{}", "s".repeat(1000));
        for index in 0..MAX_SUBMISSION_HOSTS {
            large.candidates.push(
                SubmissionCandidateHost::new(
                    format!("host-{index}"),
                    address.clone(),
                    machine.clone(),
                    root.clone(),
                )
                .unwrap(),
            );
        }
        assert!(large.encode().is_err());
    }
}
