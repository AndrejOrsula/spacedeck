//! Target-side storage for coordinated manifest runs.
//!
//! The run model stays in [`crate::run`]. This adapter pins each operation to
//! the configured authority, stores an immutable manifest snapshot, and uses
//! target-side `flock` plus compare-and-swap for every mutable sidecar update.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use base64::Engine as _;
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::inventory::Host;
use crate::run::{
    RunAuthorityPin, RunBackend, RunError, RunId, RunPermitState, RunRecord, RunReleaseEvidence,
};
use crate::token::TokenAuthority;
use crate::{job::JobObservation, launch::PruneCandidate};

use super::{HostContext, JobClient, JobClientError};

/// Maximum immutable TOML manifest snapshot accepted by the authority.
pub const MAX_RUN_SNAPSHOT_BYTES: usize = 16 * 1024 * 1024;

/// Maximum committed run directories under one manifest name.
pub const MAX_RUNS_PER_MANIFEST: usize = 4096;

/// Aggregate serialized sidecar ceiling for name-based discovery.
pub const MAX_RUN_CATALOG_BYTES: usize = 8 * 1024 * 1024;

/// Aggregate decoded sidecar plus snapshot bytes admitted by one prune sweep.
const MAX_RUN_PRUNE_READ_BYTES: usize = 64 * 1024 * 1024;

const RUN_TARGET_OUTPUT_CEILING_BYTES: usize = 48 * 1024 * 1024;
const RUN_SNAPSHOT_DIGEST_DOMAIN: &[u8] = b"spacedeck/run-snapshot/v1\0";
const RUN_RECORD_DIGEST_DOMAIN: &[u8] = b"spacedeck/run-record/v1\0";
const RUN_MANIFEST_DIRECTORY_DOMAIN: &[u8] = b"spacedeck/run-manifest-directory/v1\0";
const RUN_TRANSPORT_IDENTITY_DOMAIN: &[u8] = b"spacedeck/run-transport-identity/v1\0";

/// A selected run and its exact immutable source snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatedRun {
    /// Validated durable run identity and permit state.
    pub record: RunRecord,
    /// Exact TOML bytes whose digest is bound by `record.snapshot_digest`.
    pub snapshot: Vec<u8>,
}

/// SHA-256 digest of the exact immutable manifest bytes.
///
/// The digest includes the `spacedeck/run-snapshot/v1\0` domain prefix. This
/// separates snapshot digests from fingerprints and other authority hashes.
#[must_use]
pub fn run_snapshot_digest(snapshot: &[u8]) -> String {
    digest_hex(RUN_SNAPSHOT_DIGEST_DOMAIN, snapshot)
}

/// SHA-256 digest of the canonical JSON encoding used for a run sidecar.
///
/// # Errors
///
/// Returns a model error if the record cannot be encoded within its contract.
pub fn run_record_digest(record: &RunRecord) -> Result<String, RunError> {
    record
        .encode()
        .map(|bytes| digest_hex(RUN_RECORD_DIGEST_DOMAIN, &bytes))
}

/// Stable directory component for one manifest name.
#[must_use]
pub fn run_manifest_directory_digest(manifest_id: &str) -> String {
    digest_hex(RUN_MANIFEST_DIRECTORY_DOMAIN, manifest_id.as_bytes())
}

impl JobClient<'_> {
    /// Measures the configured authority identity used by a run sidecar.
    ///
    /// Every call resolves and probes the configured authority afresh. A run
    /// coordinator requires an explicitly configured absolute `state_root`,
    /// Python 3 for locking and fsync, and the target execution UID. The
    /// transport identity is taken from the transport's approval seam, so SSH
    /// aliases that resolve to a changed endpoint produce a different pin.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::RunAuthorityRequired`] if no authority was
    /// supplied and [`JobClientError::RunSidecarUnavailable`] when any pinned
    /// authority fact cannot be measured safely.
    pub async fn measure_run_authority_pin(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
    ) -> Result<RunAuthorityPin, JobClientError> {
        let authority = authority.ok_or(JobClientError::RunAuthorityRequired)?;
        let (host, context, pin) = self.run_authority_context(authority, inventory).await?;
        let _ = (host, context);
        Ok(pin)
    }

    /// Creates an immutable run snapshot and its revision-zero sidecar.
    ///
    /// Registration takes the per-manifest target lock, stages both files in a
    /// private directory, fsyncs them, then atomically renames that directory
    /// into the catalog. An exact retry is idempotent. A different record or
    /// snapshot under the same run ID is a typed conflict. An incomplete
    /// staging directory is retained and fails closed.
    ///
    /// # Errors
    ///
    /// Returns run model/protocol errors, a typed identity conflict, or an
    /// authority availability error. It never changes an existing run.
    pub async fn create_run_with_authority(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
        record: &RunRecord,
        snapshot: &[u8],
    ) -> Result<(), JobClientError> {
        let authority = authority.ok_or(JobClientError::RunAuthorityRequired)?;
        validate_run_record(record, &record.manifest_id, &record.run_id)
            .map_err(|error| run_protocol(&authority.locator, error))?;
        if snapshot.len() > MAX_RUN_SNAPSHOT_BYTES {
            return Err(run_protocol(
                &authority.locator,
                "manifest snapshot exceeds the 16 MiB run protocol ceiling",
            ));
        }
        if run_snapshot_digest(snapshot) != record.snapshot_digest {
            return Err(run_protocol(
                &authority.locator,
                "manifest snapshot digest does not match the run sidecar",
            ));
        }
        let (host, context, pin) = self.run_authority_context(authority, inventory).await?;
        verify_run_pin(&pin, &record.authority, &host.name)?;
        let record_bytes = record.encode().map_err(|error| {
            run_protocol(&host.name, format!("could not encode run sidecar: {error}"))
        })?;
        let stdin = run_register_payload(&record_bytes, snapshot);
        let script = run_target_command(
            "register",
            context.state_root.path(),
            &run_manifest_directory_digest(&record.manifest_id),
            Some(record.run_id.as_str()),
            None,
        );
        let response = self
            .run_target_exec(
                host,
                &context,
                "run sidecar registration",
                &script,
                Some(&stdin),
            )
            .await?;
        match response.get("result").and_then(Value::as_str) {
            Some("created" | "existing") => Ok(()),
            Some("conflict") => Err(run_response_conflict(&host.name, &response, &record_bytes)?),
            Some("unavailable") => Err(run_unavailable(
                &host.name,
                response_reason(&response, "target refused durable run registration"),
            )),
            _ => Err(run_protocol(
                &host.name,
                "target returned an unknown run registration result",
            )),
        }
    }

    /// Reads one explicitly selected run and its immutable manifest snapshot.
    ///
    /// The path is derived from both the manifest ID and run ID. The stored
    /// manifest name is checked after reading; an unknown explicit ID never
    /// falls back to name lookup.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::RunNotFound`] for an absent explicit ID,
    /// [`JobClientError::RunSidecarProtocol`] for malformed data, and
    /// [`JobClientError::RunSidecarUnavailable`] for an uncertain read.
    pub async fn read_run_with_authority(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
        manifest_id: &str,
        run_id: &RunId,
    ) -> Result<CoordinatedRun, JobClientError> {
        self.read_run_with_authority_and_size(authority, inventory, manifest_id, run_id)
            .await
            .map(|(coordinated, _)| coordinated)
    }

    async fn read_run_with_authority_and_size(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
        manifest_id: &str,
        run_id: &RunId,
    ) -> Result<(CoordinatedRun, usize), JobClientError> {
        let authority = authority.ok_or(JobClientError::RunAuthorityRequired)?;
        run_id
            .validate()
            .map_err(|error| run_protocol(&authority.locator, error.to_string()))?;
        let (host, context, pin) = self.run_authority_context(authority, inventory).await?;
        let script = run_target_command(
            "read",
            context.state_root.path(),
            &run_manifest_directory_digest(manifest_id),
            Some(run_id.as_str()),
            None,
        );
        let response = self
            .run_target_exec(host, &context, "run sidecar read", &script, None)
            .await?;
        match response.get("result").and_then(Value::as_str) {
            Some("absent") => {
                return Err(JobClientError::RunNotFound {
                    manifest_id: manifest_id.to_owned(),
                    run_id: run_id.as_str().to_owned(),
                });
            }
            Some("unavailable") => {
                return Err(run_unavailable(
                    &host.name,
                    response_reason(&response, "target could not read the run sidecar"),
                ));
            }
            Some("ok") => {}
            _ => {
                return Err(run_protocol(
                    &host.name,
                    "target returned an unknown run read result",
                ));
            }
        }
        let (record, record_size) = decode_record_field(&response, "record", &host.name)?;
        validate_run_record(&record, manifest_id, run_id)
            .map_err(|error| run_protocol(&host.name, error))?;
        verify_run_pin(&pin, &record.authority, &host.name)?;
        let snapshot_text = response
            .get("snapshot")
            .and_then(Value::as_str)
            .ok_or_else(|| run_protocol(&host.name, "run response omitted snapshot bytes"))?;
        let snapshot = base64::engine::general_purpose::STANDARD
            .decode(snapshot_text)
            .map_err(|_| run_protocol(&host.name, "run snapshot is not valid base64"))?;
        if snapshot.len() > MAX_RUN_SNAPSHOT_BYTES {
            return Err(run_protocol(
                &host.name,
                "run snapshot exceeds the 16 MiB protocol ceiling",
            ));
        }
        if run_snapshot_digest(&snapshot) != record.snapshot_digest {
            return Err(run_protocol(
                &host.name,
                "stored manifest snapshot digest does not match its run sidecar",
            ));
        }
        Ok((CoordinatedRun { record, snapshot }, record_size))
    }

    /// Lists validated run sidecars for one manifest without loading snapshots.
    ///
    /// The per-manifest catalog lock makes registration and discovery observe a
    /// committed set. The scan is bounded by both run count and aggregate
    /// sidecar bytes; partial or malformed committed entries fail closed.
    ///
    /// # Errors
    ///
    /// Returns a protocol or availability error for incomplete catalogs and
    /// [`JobClientError::RunSidecarProtocol`] when a sidecar names another
    /// manifest or has an unsupported version.
    pub async fn list_runs_with_authority(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
        manifest_id: &str,
    ) -> Result<Vec<RunRecord>, JobClientError> {
        let authority = authority.ok_or(JobClientError::RunAuthorityRequired)?;
        let (host, context, pin) = self.run_authority_context(authority, inventory).await?;
        let script = run_target_command(
            "list",
            context.state_root.path(),
            &run_manifest_directory_digest(manifest_id),
            None,
            None,
        );
        let response = self
            .run_target_exec(host, &context, "run sidecar catalog read", &script, None)
            .await?;
        match response.get("result").and_then(Value::as_str) {
            Some("ok") => {}
            Some("unavailable") => {
                return Err(run_unavailable(
                    &host.name,
                    response_reason(&response, "target could not read the run catalog"),
                ));
            }
            _ => {
                return Err(run_protocol(
                    &host.name,
                    "target returned an unknown run catalog result",
                ));
            }
        }
        let encoded_records = response
            .get("records")
            .and_then(Value::as_array)
            .ok_or_else(|| run_protocol(&host.name, "run catalog omitted its records"))?;
        if encoded_records.len() > MAX_RUNS_PER_MANIFEST {
            return Err(run_protocol(
                &host.name,
                "run catalog exceeds its entry ceiling",
            ));
        }
        let mut records = Vec::with_capacity(encoded_records.len());
        let mut total_bytes = 0_usize;
        for encoded in encoded_records {
            let encoded = encoded.as_str().ok_or_else(|| {
                run_protocol(&host.name, "run catalog contains a non-string record")
            })?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|_| run_protocol(&host.name, "run catalog record is not valid base64"))?;
            total_bytes = total_bytes
                .checked_add(bytes.len())
                .ok_or_else(|| run_protocol(&host.name, "run catalog aggregate size overflowed"))?;
            if total_bytes > MAX_RUN_CATALOG_BYTES {
                return Err(run_protocol(
                    &host.name,
                    "run catalog exceeds its aggregate sidecar ceiling",
                ));
            }
            let record = RunRecord::decode(&bytes).map_err(|error| {
                run_protocol(
                    &host.name,
                    format!("run catalog sidecar is malformed: {error}"),
                )
            })?;
            validate_run_record(&record, manifest_id, &record.run_id)
                .map_err(|error| run_protocol(&host.name, error))?;
            verify_run_pin(&pin, &record.authority, &host.name)?;
            records.push(record);
        }
        Ok(records)
    }

    /// Replaces one run sidecar after exact revision+digest CAS.
    ///
    /// `next` is validated against `expected` in Rust, then the target takes
    /// the stable per-run flock and atomically compares the exact stored bytes
    /// before publishing. A competing writer receives a retryable typed
    /// [`JobClientError::RunRecordConflict`].
    ///
    /// # Errors
    ///
    /// Returns an authority error when no configured token authority is
    /// supplied, a protocol error for invalid records or target responses, an
    /// unavailable error when durable target access cannot be established, or
    /// a conflict when another writer changed the sidecar first.
    pub async fn compare_exchange_run_with_authority(
        &self,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
        manifest_id: &str,
        run_id: &RunId,
        expected: &RunRecord,
        next: &RunRecord,
    ) -> Result<(), JobClientError> {
        let authority = authority.ok_or(JobClientError::RunAuthorityRequired)?;
        validate_run_record(expected, manifest_id, run_id)
            .map_err(|error| run_protocol(&authority.locator, error))?;
        validate_run_record(next, manifest_id, run_id)
            .map_err(|error| run_protocol(&authority.locator, error))?;
        next.validate_update_from(expected)
            .map_err(|error| run_protocol(&authority.locator, error.to_string()))?;
        let expected_bytes = expected.encode().map_err(|error| {
            run_protocol(
                &authority.locator,
                format!("could not encode expected run: {error}"),
            )
        })?;
        let next_bytes = next.encode().map_err(|error| {
            run_protocol(
                &authority.locator,
                format!("could not encode updated run: {error}"),
            )
        })?;
        let expected_digest = run_record_digest_bytes(&expected_bytes);
        let (host, context, pin) = self.run_authority_context(authority, inventory).await?;
        verify_run_pin(&pin, &expected.authority, &host.name)?;
        let script = run_target_command(
            "cas",
            context.state_root.path(),
            &run_manifest_directory_digest(manifest_id),
            Some(run_id.as_str()),
            Some((expected.revision, &expected_digest)),
        );
        let stdin = run_record_payload(&next_bytes);
        let response = self
            .run_target_exec(
                host,
                &context,
                "run sidecar compare-and-swap",
                &script,
                Some(&stdin),
            )
            .await?;
        match response.get("result").and_then(Value::as_str) {
            Some("ok") => Ok(()),
            Some("conflict") => {
                let actual_revision = response
                    .get("revision")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| run_protocol(&host.name, "CAS conflict omitted revision"))?;
                let actual_digest = response
                    .get("digest")
                    .and_then(Value::as_str)
                    .filter(|value| is_lower_hex_digest(value))
                    .ok_or_else(|| run_protocol(&host.name, "CAS conflict omitted digest"))?;
                Err(JobClientError::RunRecordConflict {
                    host: host.name.clone(),
                    expected_revision: expected.revision,
                    expected_digest,
                    actual_revision,
                    actual_digest: actual_digest.to_owned(),
                })
            }
            Some("unavailable") => Err(run_unavailable(
                &host.name,
                response_reason(&response, "target refused run sidecar update"),
            )),
            _ => Err(run_protocol(
                &host.name,
                "target returned an unknown run CAS result",
            )),
        }
    }

    /// Prunes old job directories while reconciling coordinated-run permits.
    ///
    /// Without an authority this delegates to the protected legacy pruner.
    /// With an authority, every coordinated candidate must have a fresh exact
    /// quiescence observation and either an already released permit or a
    /// durably CAS-released permit before the target may delete it.
    ///
    /// # Errors
    ///
    /// Returns a typed authority, sidecar, transport, poll, or target-protocol
    /// error. An uncertain candidate aborts the host sweep before deletion.
    pub async fn prune_with_run_authority(
        &self,
        host: &Host,
        days: u32,
        authority: Option<&TokenAuthority>,
        inventory: &[Host],
    ) -> Result<usize, JobClientError> {
        if days == 0 {
            return Ok(0);
        }
        let Some(authority) = authority else {
            return self.prune(host, days).await;
        };

        self.prune_coordinated_candidates(host, days, authority, inventory)
            .await
    }

    async fn prune_coordinated_candidates(
        &self,
        host: &Host,
        days: u32,
        authority: &TokenAuthority,
        inventory: &[Host],
    ) -> Result<usize, JobClientError> {
        let candidates = self.prune_candidates(host, days).await?;
        if candidates.is_empty() {
            return Ok(0);
        }
        if candidates.len() > crate::token::MAX_SUBMISSION_MEMBERS {
            return Err(prune_protocol(
                host,
                "candidate list exceeds the bounded coordinated-member ceiling",
            ));
        }
        validate_prune_candidates(host, &candidates)?;
        self.validate_legacy_prune_candidates(host, &candidates)
            .await?;
        let has_coordinated = candidates.iter().any(|candidate| {
            matches!(
                candidate.identity,
                crate::launch::PruneIdentity::Coordinated(_)
            )
        });
        if !has_coordinated {
            let mut pruned = 0_usize;
            for batch in candidates.chunks(128) {
                let deleted = self.prune_selected_candidates(host, days, batch).await?;
                if deleted > batch.len() {
                    return Err(prune_protocol(
                        host,
                        "target pruned more entries than the selected candidate batch",
                    ));
                }
                pruned = pruned.checked_add(deleted).ok_or_else(|| {
                    prune_protocol(host, "prune count overflowed its bounded result")
                })?;
            }
            return Ok(pruned);
        }
        let target_identity = self.measure_prune_target_identity(host).await?;
        self.ensure_prune_target_unchanged(host, &target_identity)
            .await?;
        let mut coordinated = Vec::new();
        for candidate in &candidates {
            if let crate::launch::PruneIdentity::Coordinated(run_id) = &candidate.identity {
                coordinated.push((candidate.job_id.clone(), run_id.clone()));
            }
        }
        let observations = self.poll_prune_candidates(host, &coordinated).await?;
        self.release_prune_candidate_groups(
            host,
            authority,
            inventory,
            &target_identity,
            &candidates,
            &observations,
        )
        .await?;

        // Legacy candidates can be selected directly; coordinated candidates
        // reached this point only after fresh observation and durable release.
        self.ensure_prune_target_unchanged(host, &target_identity)
            .await?;
        let mut pruned = 0_usize;
        for batch in candidates.chunks(128) {
            let deleted = self.prune_selected_candidates(host, days, batch).await?;
            if deleted > batch.len() {
                return Err(prune_protocol(
                    host,
                    "target pruned more entries than the selected candidate batch",
                ));
            }
            pruned = pruned
                .checked_add(deleted)
                .ok_or_else(|| prune_protocol(host, "prune count overflowed its bounded result"))?;
        }
        Ok(pruned)
    }

    async fn release_prune_candidate_groups(
        &self,
        host: &Host,
        authority: &TokenAuthority,
        inventory: &[Host],
        target_identity: &PruneTargetIdentity,
        candidates: &[PruneCandidate],
        observations: &PrunePoll,
    ) -> Result<(), JobClientError> {
        let mut read_budget = RunPruneReadBudget::default();
        let mut groups: std::collections::BTreeMap<(String, RunId), Vec<&PruneCandidate>> =
            std::collections::BTreeMap::new();
        for candidate in candidates {
            let crate::launch::PruneIdentity::Coordinated(run_id) = &candidate.identity else {
                continue;
            };
            let observation = observations.jobs.get(&candidate.job_id).ok_or_else(|| {
                prune_job_failure(
                    host,
                    &candidate.job_id,
                    "batched poll omitted the age-eligible candidate",
                )
            })?;
            if observation.run_id.as_ref() != Some(run_id) || observation.run_id_error.is_some() {
                return Err(prune_job_failure(
                    host,
                    &candidate.job_id,
                    "fresh metadata does not match the candidate run identity",
                ));
            }
            let manifest_id = observation.manifest.as_deref().ok_or_else(|| {
                prune_job_failure(
                    host,
                    &candidate.job_id,
                    "fresh metadata omitted the manifest identity",
                )
            })?;
            groups
                .entry((manifest_id.to_owned(), run_id.clone()))
                .or_default()
                .push(candidate);
        }
        for ((manifest_id, run_id), members) in groups {
            let first_job = members
                .first()
                .map(|candidate| &candidate.job_id)
                .ok_or_else(|| prune_protocol(host, "run candidate group is unexpectedly empty"))?;
            let mut reader = PruneReadContext {
                client: self,
                authority,
                inventory,
                host,
                budget: &mut read_budget,
            };
            let mut coordinated_run =
                read_prune_run(&mut reader, &manifest_id, &run_id, first_job).await?;
            verify_prune_target_pin(host, target_identity, &coordinated_run.record)?;
            let mut release = PruneReleaseContext {
                reader,
                host,
                manifest_id: &manifest_id,
                run_id: &run_id,
                target_identity,
            };
            let mut staged = Vec::with_capacity(members.len());
            for candidate in members {
                let observation = observations.jobs.get(&candidate.job_id).ok_or_else(|| {
                    prune_job_failure(
                        host,
                        &candidate.job_id,
                        "validated candidate observation disappeared before reconciliation",
                    )
                })?;
                staged.push((candidate.job_id.clone(), Ok(observation.clone())));
            }
            release_prune_run_members(
                &mut release,
                &observations.boot_id,
                staged,
                &mut coordinated_run.record,
            )
            .await?;
        }
        Ok(())
    }

    async fn validate_legacy_prune_candidates(
        &self,
        host: &Host,
        candidates: &[PruneCandidate],
    ) -> Result<(), JobClientError> {
        // Batched like `JobClient::prune`: one exec per frame rather than per
        // candidate, with the same first failure in candidate order.
        let legacy: Vec<crate::job::JobId> = candidates
            .iter()
            .filter(|candidate| matches!(candidate.identity, crate::launch::PruneIdentity::Legacy))
            .map(|candidate| candidate.job_id.clone())
            .collect();
        self.check_meta_records(host, &legacy, |id, metadata| {
            if metadata.job_id != *id
                || metadata.schema != crate::contract::SCHEMA
                || metadata.run_id.is_some()
            {
                return Err(prune_job_failure(
                    host,
                    id,
                    "full metadata parse does not match the exact legacy job identity",
                ));
            }
            Ok(())
        })
        .await
    }

    async fn measure_prune_target_identity(
        &self,
        host: &Host,
    ) -> Result<PruneTargetIdentity, JobClientError> {
        self.forget(&host.name).await;
        let context = self.context(host).await?;
        let machine_id = context
            .capabilities
            .machine_id
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| JobClientError::NoMachineId {
                host: host.name.clone(),
            })?
            .to_owned();
        let approval = self
            .transport()
            .approval_identity(host)
            .map_err(JobClientError::Transport)?;
        let (backend, endpoint) = authority_endpoint(host, &approval)?;
        let uid_response = self
            .run_target_exec(
                host,
                &context,
                "coordinated prune target UID probe",
                "python3 -c 'import json,os; print(json.dumps({\"uid\":os.getuid()}))'",
                None,
            )
            .await?;
        let execution_uid = uid_response
            .get("uid")
            .and_then(Value::as_u64)
            .and_then(|uid| u32::try_from(uid).ok())
            .ok_or_else(|| prune_protocol(host, "target UID probe returned an invalid UID"))?;
        Ok(PruneTargetIdentity {
            address: host.addr.clone(),
            backend,
            endpoint,
            machine_id,
            state_root: context.state_root.path().to_owned(),
            execution_uid,
            local_hostname: approval
                .get("hostname")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }

    async fn ensure_prune_target_unchanged(
        &self,
        host: &Host,
        expected: &PruneTargetIdentity,
    ) -> Result<(), JobClientError> {
        let actual = self.measure_prune_target_identity(host).await?;
        if &actual == expected {
            Ok(())
        } else {
            Err(prune_unavailable(
                host,
                "target backend, endpoint, machine, state root, or execution UID changed during pruning",
            ))
        }
    }

    async fn poll_prune_candidates(
        &self,
        host: &Host,
        candidates: &[(crate::job::JobId, RunId)],
    ) -> Result<PrunePoll, JobClientError> {
        let ids: Vec<_> = candidates
            .iter()
            .map(|(job_id, _)| job_id.clone())
            .collect();
        let (boot_id, polled) =
            poll_prune_chunks(&ids, |chunk| async move { self.poll(host, &chunk).await })
                .await
                .map_err(|error| match error {
                    PrunePollError::Poll(error) => error,
                    PrunePollError::BootIdentity => prune_protocol(
                        host,
                        "candidate polls returned an invalid or changed boot identity",
                    ),
                })?;
        let mut observations = std::collections::BTreeMap::new();
        for observation in polled {
            if observations
                .insert(observation.id.clone(), observation)
                .is_some()
            {
                return Err(prune_protocol(
                    host,
                    "batched poll returned a duplicate candidate observation",
                ));
            }
        }
        Ok(PrunePoll {
            boot_id,
            jobs: observations,
        })
    }

    async fn run_authority_context<'i>(
        &self,
        authority: &TokenAuthority,
        inventory: &'i [Host],
    ) -> Result<(&'i Host, Arc<HostContext>, RunAuthorityPin), JobClientError> {
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| run_unavailable(&authority.locator, error.to_string()))?;
        let Some(configured_root) = host.state_root.as_deref() else {
            return Err(run_unavailable(
                &host.name,
                "authority host requires an explicitly configured absolute state_root",
            ));
        };
        if !configured_root.starts_with('/') {
            return Err(run_unavailable(
                &host.name,
                "authority host state_root is not absolute",
            ));
        }
        if context.capabilities.tools.get("python3") != Some(&true) {
            return Err(run_unavailable(
                &host.name,
                "target capability probe did not report has_python3=yes; run coordination requires flock and fsync",
            ));
        }
        let transport_identity = self
            .transport
            .approval_identity(host)
            .map_err(|error| run_unavailable(&host.name, error.to_string()))?;
        let transport_json = serde_json::to_vec(&transport_identity).map_err(|error| {
            run_protocol(
                &host.name,
                format!("could not encode transport identity: {error}"),
            )
        })?;
        let transport_identity_digest = digest_hex(RUN_TRANSPORT_IDENTITY_DOMAIN, &transport_json);
        let (backend, endpoint) = authority_endpoint(host, &transport_identity)?;
        let uid_out = self
            .run_target_exec(
                host,
                &context,
                "run authority UID probe",
                "python3 -c 'import json,os; print(json.dumps({\"uid\":os.getuid()}))'",
                None,
            )
            .await?;
        let execution_uid = uid_out
            .get("uid")
            .and_then(Value::as_u64)
            .and_then(|uid| u32::try_from(uid).ok())
            .ok_or_else(|| run_protocol(&host.name, "target UID probe returned an invalid UID"))?;
        let pin = RunAuthorityPin {
            namespace: authority.namespace.clone(),
            locator: authority.locator.clone(),
            endpoint,
            backend,
            machine_id: authority.machine_id.clone(),
            physical_state_root: context.state_root.path().to_owned(),
            execution_uid,
            transport_identity_digest,
        };
        pin.validate()
            .map_err(|error| run_protocol(&host.name, error.to_string()))?;
        Ok((host, context, pin))
    }

    async fn run_target_exec(
        &self,
        host: &Host,
        context: &HostContext,
        operation: &str,
        script: &str,
        stdin: Option<&[u8]>,
    ) -> Result<Value, JobClientError> {
        let outcome = self
            .transport
            .exec_with_limit(
                host,
                &context.wire.render(script),
                stdin,
                RUN_TARGET_OUTPUT_CEILING_BYTES,
            )
            .await
            .map_err(|error| run_unavailable(&host.name, error.to_string()))?;
        if outcome.truncated {
            return Err(run_unavailable(
                &host.name,
                format!("{operation} response exceeded its bounded output ceiling"),
            ));
        }
        if outcome.exit != Some(0) {
            return Err(run_unavailable(
                &host.name,
                format!(
                    "{operation} exited with {}: {}",
                    outcome.exit.unwrap_or(-1),
                    outcome.stderr.trim()
                ),
            ));
        }
        serde_json::from_str(&outcome.stdout).map_err(|error| {
            run_protocol(
                &host.name,
                format!("{operation} returned malformed JSON: {error}"),
            )
        })
    }
}

fn authority_endpoint(
    host: &Host,
    identity: &Value,
) -> Result<(RunBackend, String), JobClientError> {
    match identity.get("backend").and_then(Value::as_str) {
        Some("ssh") => {
            let hostname = identity
                .get("hostname")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| run_protocol(&host.name, "SSH identity omitted hostname"))?;
            let port = identity
                .get("port")
                .and_then(Value::as_u64)
                .and_then(|port| u16::try_from(port).ok())
                .ok_or_else(|| run_protocol(&host.name, "SSH identity omitted port"))?;
            let endpoint = if hostname.contains(':') {
                format!("[{hostname}]:{port}")
            } else {
                format!("{hostname}:{port}")
            };
            Ok((RunBackend::Ssh, endpoint))
        }
        Some("local") => Ok((RunBackend::Local, host.addr.clone())),
        Some(other) => Err(run_protocol(
            &host.name,
            format!("unsupported authority backend {other:?}"),
        )),
        None if identity.get("local").and_then(Value::as_bool) == Some(true) => {
            Ok((RunBackend::Local, host.addr.clone()))
        }
        None => Err(run_protocol(
            &host.name,
            "transport approval identity does not identify its backend",
        )),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PruneTargetIdentity {
    address: String,
    backend: RunBackend,
    endpoint: String,
    machine_id: String,
    state_root: String,
    execution_uid: u32,
    local_hostname: Option<String>,
}

struct PrunePoll {
    boot_id: String,
    jobs: std::collections::BTreeMap<crate::job::JobId, JobObservation>,
}

#[derive(Debug, Default)]
struct RunPruneReadBudget {
    consumed: usize,
}

impl RunPruneReadBudget {
    fn has_capacity(&self) -> bool {
        self.consumed < MAX_RUN_PRUNE_READ_BYTES
    }

    fn charge(&mut self, record_bytes: usize, snapshot_bytes: usize) -> bool {
        let Some(response_bytes) = record_bytes.checked_add(snapshot_bytes) else {
            return false;
        };
        let Some(total) = self.consumed.checked_add(response_bytes) else {
            return false;
        };
        if total > MAX_RUN_PRUNE_READ_BYTES {
            return false;
        }
        self.consumed = total;
        true
    }
}

struct PruneReadContext<'a, 'client> {
    client: &'a JobClient<'client>,
    authority: &'a TokenAuthority,
    inventory: &'a [Host],
    host: &'a Host,
    budget: &'a mut RunPruneReadBudget,
}

struct PruneReleaseContext<'a, 'client> {
    reader: PruneReadContext<'a, 'client>,
    host: &'a Host,
    manifest_id: &'a str,
    run_id: &'a RunId,
    target_identity: &'a PruneTargetIdentity,
}

async fn read_prune_run(
    reader: &mut PruneReadContext<'_, '_>,
    manifest_id: &str,
    run_id: &RunId,
    job_id: &crate::job::JobId,
) -> Result<CoordinatedRun, JobClientError> {
    if !reader.budget.has_capacity() {
        return Err(prune_job_failure(
            reader.host,
            job_id,
            "aggregate run-read budget is exhausted before the next sidecar read",
        ));
    }
    let (coordinated, record_size) = reader
        .client
        .read_run_with_authority_and_size(
            Some(reader.authority),
            reader.inventory,
            manifest_id,
            run_id,
        )
        .await?;
    if !reader
        .budget
        .charge(record_size, coordinated.snapshot.len())
    {
        return Err(prune_job_failure(
            reader.host,
            job_id,
            "aggregate run-record and snapshot read budget exceeded",
        ));
    }
    Ok(coordinated)
}

fn validate_prune_candidates(
    host: &Host,
    candidates: &[PruneCandidate],
) -> Result<(), JobClientError> {
    let mut seen = std::collections::BTreeSet::new();
    for candidate in candidates {
        if !seen.insert(candidate.job_id.clone()) {
            return Err(prune_protocol(
                host,
                "candidate listing contains a duplicate job identity",
            ));
        }
        if matches!(candidate.identity, crate::launch::PruneIdentity::Unknown) {
            return Err(prune_job_failure(
                host,
                &candidate.job_id,
                "metadata is missing, malformed, or uses an unsupported schema",
            ));
        }
    }
    Ok(())
}

fn verify_prune_target_pin(
    host: &Host,
    actual: &PruneTargetIdentity,
    record: &RunRecord,
) -> Result<(), JobClientError> {
    let mut matching = record
        .candidates
        .iter()
        .filter(|candidate| candidate.name == host.name);
    let Some(candidate) = matching.next() else {
        return Err(prune_unavailable(
            host,
            "run sidecar does not pin this target host",
        ));
    };
    if matching.next().is_some()
        || candidate.addr != actual.address
        || candidate.machine_id != actual.machine_id
        || candidate.state_root != actual.state_root
    {
        return Err(prune_unavailable(
            host,
            "current address, machine identity, or state root differs from the run candidate pin",
        ));
    }
    match (&candidate.local_identity, actual.backend, host.local) {
        (Some(expected), RunBackend::Local, true)
            if expected.uid == actual.execution_uid
                && Some(expected.hostname.as_str()) == actual.local_hostname.as_deref() =>
        {
            Ok(())
        }
        (None, RunBackend::Ssh, false) => Ok(()),
        _ => Err(prune_unavailable(
            host,
            "current backend or local UID/hostname differs from the run candidate pin",
        )),
    }
}

/// One coordinated member awaiting release, with the observation that must
/// prove its quiescence, or why that observation could not be had.
type StagedPruneMember = (crate::job::JobId, Result<JobObservation, JobClientError>);

/// Releases every held permit of one run's prune candidates in one sidecar
/// CAS.
///
/// Each member is still checked on its own — exact observation identity, the
/// target pin, a unique permit pinned to this host and member, and
/// attributable quiescence evidence through [`RunReleaseEvidence`] — and each
/// release is still applied through [`RunRecord::release_member`]. What
/// changes is only how many round trips publish them: the transitions are
/// staged on one copy of the record and persisted as a single revision, which
/// [`RunRecord::validate_update_from`] and the target's revision check both
/// accept because every staged transition is a legal forward step. A run with
/// many expired members used to cost one authority CAS (plus its flock and
/// fsyncs) per member.
///
/// The durable outcome of a failure matches the member-at-a-time loop it
/// replaces: members are staged in candidate order, the first one that cannot
/// be proven stops staging, the members before it are still released, and
/// that member's error is returned so the sweep retains everything. A CAS
/// conflict releases nothing; it rereads the record, re-polls every member of
/// the run in the same bounded chunks as candidate polling (one boot ID across
/// all chunks), and restages all of them from fresh evidence,
/// within the same three-attempt bound — now per run rather than per member,
/// so a run under contention gives up sooner and is retried by the next sweep.
async fn release_prune_run_members(
    release: &mut PruneReleaseContext<'_, '_>,
    initial_boot_id: &str,
    mut members: Vec<StagedPruneMember>,
    record: &mut RunRecord,
) -> Result<(), JobClientError> {
    let host = release.host;
    let manifest_id = release.manifest_id;
    let run_id = release.run_id;
    let target_identity = release.target_identity;
    let Some(first_job) = members.first().map(|(job_id, _)| job_id.clone()) else {
        return Ok(());
    };
    let mut boot_id = initial_boot_id.to_owned();
    for attempt in 0..3 {
        verify_prune_target_pin(host, target_identity, record)?;
        let (next, stopped) =
            stage_prune_batch(host, manifest_id, run_id, &boot_id, &members, record)?;
        let Some(next) = next else {
            return stopped.map_or(Ok(()), Err);
        };
        match release
            .reader
            .client
            .compare_exchange_run_with_authority(
                Some(release.reader.authority),
                release.reader.inventory,
                manifest_id,
                run_id,
                record,
                &next,
            )
            .await
        {
            Ok(()) => {
                *record = next;
                return stopped.map_or(Ok(()), Err);
            }
            Err(JobClientError::RunRecordConflict { .. }) if attempt < 2 => {
                let refreshed =
                    read_prune_run(&mut release.reader, manifest_id, run_id, &first_job).await?;
                verify_prune_target_pin(host, target_identity, &refreshed.record)?;
                *record = refreshed.record;
                let ids: Vec<_> = members.iter().map(|(job_id, _)| job_id.clone()).collect();
                let client = release.reader.client;
                let (fresh_boot_id, observations) =
                    repoll_prune_members(host, &first_job, &ids, move |chunk| async move {
                        client.poll(host, &chunk).await
                    })
                    .await?;
                boot_id = fresh_boot_id;
                let observations = PruneObservations::new(&observations);
                for (job_id, observation) in &mut members {
                    *observation = observations.unique(host, job_id);
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(prune_job_failure(
        host,
        &first_job,
        "run permit changed concurrently through the bounded CAS retry limit",
    ))
}

/// Most job IDs one prune poll request names.
///
/// The poll command carries every requested ID and its response one line per
/// job, so an unbounded request grows both without limit. Candidate polling and
/// the CAS-conflict re-poll share this bound through [`poll_prune_chunks`].
const PRUNE_POLL_CHUNK: usize = 128;

/// Why [`poll_prune_chunks`] produced no merged observation set.
enum PrunePollError {
    /// One chunk's poll failed outright.
    Poll(JobClientError),
    /// A chunk reported an invalid boot ID, or one differing from an earlier
    /// chunk's, so liveness from different boots must not be merged.
    BootIdentity,
}

/// Polls `job_ids` in [`PRUNE_POLL_CHUNK`]-sized requests and merges them.
///
/// Every chunk must report the same valid boot ID. Only observations naming an
/// ID the chunk requested are kept, so a stray row cannot shadow a member
/// polled in another chunk; duplicates within a chunk are left for the caller
/// to reject.
async fn poll_prune_chunks<F, Fut>(
    job_ids: &[crate::job::JobId],
    mut poll: F,
) -> Result<(String, Vec<JobObservation>), PrunePollError>
where
    F: FnMut(Vec<crate::job::JobId>) -> Fut,
    Fut: std::future::Future<Output = Result<crate::job::PollReport, JobClientError>>,
{
    let mut boot_id: Option<String> = None;
    let mut observations = Vec::with_capacity(job_ids.len());
    for batch in job_ids.chunks(PRUNE_POLL_CHUNK) {
        let report = poll(batch.to_vec()).await.map_err(PrunePollError::Poll)?;
        if !crate::job::valid_boot_id(&report.boot_id)
            || boot_id
                .as_ref()
                .is_some_and(|previous| previous != &report.boot_id)
        {
            return Err(PrunePollError::BootIdentity);
        }
        boot_id.get_or_insert(report.boot_id);
        observations.extend(
            report
                .jobs
                .into_iter()
                .filter(|observation| batch.contains(&observation.id)),
        );
    }
    Ok((boot_id.unwrap_or_default(), observations))
}

/// Re-polls a conflicted run's members through [`poll_prune_chunks`].
async fn repoll_prune_members<F, Fut>(
    host: &Host,
    first_job: &crate::job::JobId,
    job_ids: &[crate::job::JobId],
    poll: F,
) -> Result<(String, Vec<JobObservation>), JobClientError>
where
    F: FnMut(Vec<crate::job::JobId>) -> Fut,
    Fut: std::future::Future<Output = Result<crate::job::PollReport, JobClientError>>,
{
    poll_prune_chunks(job_ids, poll)
        .await
        .map_err(|error| match error {
            PrunePollError::Poll(error) => error,
            PrunePollError::BootIdentity => prune_job_failure(
                host,
                first_job,
                "retry polls returned an invalid or changed boot identity",
            ),
        })
}

/// Stages one run's prune members onto a copy of `record` for a single CAS.
///
/// Members are staged in order and staging stops at the first one that cannot
/// be proven; its error is returned beside the staged record, which is `None`
/// when no permit needs releasing. The staged record carries exactly one
/// revision increment over `record`, however many permits it releases.
fn stage_prune_batch(
    host: &Host,
    manifest_id: &str,
    run_id: &RunId,
    boot_id: &str,
    members: &[StagedPruneMember],
    record: &RunRecord,
) -> Result<(Option<RunRecord>, Option<JobClientError>), JobClientError> {
    let mut next = record.clone();
    let mut staged = 0_usize;
    let mut stopped = None;
    let permits = PrunePermitIndex::new(record);
    for (job_id, observation) in members {
        let step = match observation {
            Ok(observation) => stage_prune_release(
                host,
                manifest_id,
                run_id,
                job_id,
                boot_id,
                observation,
                (record, &permits),
                &mut next,
            ),
            Err(error) => Err(error.clone()),
        };
        match step {
            Ok(true) => staged += 1,
            Ok(false) => {}
            Err(error) => {
                stopped = Some(error);
                break;
            }
        }
    }
    if staged == 0 {
        return Ok((None, stopped));
    }
    // The sidecar records one persisted mutation, so it advances once.
    next.revision = record
        .revision
        .checked_add(1)
        .ok_or_else(|| prune_protocol(host, "run revision counter is exhausted"))?;
    Ok((Some(next), stopped))
}

/// Validates one member against `record` and stages its release onto `next`.
///
/// `Ok(false)` is a permit that is already a released tombstone, which still
/// had to pass every identity and evidence check to get here. The staged
/// transition does not consume a revision of its own: `next` is rewound to
/// `record`'s revision before [`RunRecord::release_member`] advances it, so
/// only an exhausted `record` refuses, and the batch increments once.
#[allow(
    clippy::too_many_arguments,
    reason = "one member's identity, evidence and staging target are distinct inputs"
)]
fn stage_prune_release(
    host: &Host,
    manifest_id: &str,
    run_id: &RunId,
    job_id: &crate::job::JobId,
    boot_id: &str,
    observation: &JobObservation,
    (record, permits): (&RunRecord, &PrunePermitIndex<'_>),
    next: &mut RunRecord,
) -> Result<bool, JobClientError> {
    validate_prune_observation(host, job_id, manifest_id, run_id, observation)?;
    let permit = permits.unique(host, job_id)?;
    let evidence = RunReleaseEvidence::from_observation(
        record,
        &permit.member_id,
        &host.name,
        boot_id,
        observation,
    )
    .map_err(|error| prune_job_failure(host, job_id, error.to_string()))?;
    if permit.state == RunPermitState::Released {
        return Ok(false);
    }
    next.revision = record.revision;
    next.release_member(evidence)
        .map_err(|error| prune_job_failure(host, job_id, error.to_string()))?;
    Ok(true)
}

fn validate_prune_observation(
    host: &Host,
    job_id: &crate::job::JobId,
    manifest_id: &str,
    run_id: &RunId,
    observation: &JobObservation,
) -> Result<(), JobClientError> {
    if observation.id != *job_id
        || observation.manifest.as_deref() != Some(manifest_id)
        || observation.run_id.as_ref() != Some(run_id)
        || observation.run_id_error.is_some()
    {
        return Err(prune_job_failure(
            host,
            job_id,
            "fresh metadata does not exactly identify this manifest run and job",
        ));
    }
    Ok(())
}

/// A run record's permits by job and members by id, built once per staged
/// batch so that each member costs a lookup rather than a scan of both lists.
struct PrunePermitIndex<'a> {
    /// The first permit naming each job, and whether another one does too.
    permits: BTreeMap<&'a str, (&'a crate::run::RunPermit, bool)>,
    /// The first member with each id, as a scan would have found it.
    members: BTreeMap<&'a str, &'a crate::token::SubmissionMember>,
}

impl<'a> PrunePermitIndex<'a> {
    fn new(record: &'a RunRecord) -> Self {
        let mut permits = BTreeMap::new();
        for permit in &record.permits {
            permits
                .entry(permit.job_id.as_str())
                .and_modify(|(_, duplicated)| *duplicated = true)
                .or_insert((permit, false));
        }
        let mut members = BTreeMap::new();
        for member in &record.members {
            members.entry(member.id.as_str()).or_insert(member);
        }
        Self { permits, members }
    }

    /// The one permit for `job_id`, pinned with its member to `host`.
    fn unique(
        &self,
        host: &Host,
        job_id: &crate::job::JobId,
    ) -> Result<&'a crate::run::RunPermit, JobClientError> {
        let Some(&(permit, duplicated)) = self.permits.get(job_id.as_str()) else {
            return Err(prune_job_failure(
                host,
                job_id,
                "run sidecar has no exact permit for this job",
            ));
        };
        if duplicated || permit.host != host.name {
            return Err(prune_job_failure(
                host,
                job_id,
                "run sidecar permit is ambiguous or pins another host",
            ));
        }
        let member = self.members.get(permit.member_id.as_str());
        if member.is_none_or(|member| member.host.as_deref() != Some(host.name.as_str())) {
            return Err(prune_job_failure(
                host,
                job_id,
                "run member does not pin the permit to this host",
            ));
        }
        Ok(permit)
    }
}

#[cfg(test)]
fn unique_prune_observation(
    host: &Host,
    job_id: &crate::job::JobId,
    observations: &[JobObservation],
) -> Result<JobObservation, JobClientError> {
    PruneObservations::new(observations).unique(host, job_id)
}

/// A re-poll's rows by job id, built once so that each member costs a lookup
/// rather than a scan of every row.
struct PruneObservations<'a>(BTreeMap<&'a crate::job::JobId, (&'a JobObservation, bool)>);

impl<'a> PruneObservations<'a> {
    fn new(observations: &'a [JobObservation]) -> Self {
        let mut rows = BTreeMap::new();
        for row in observations {
            rows.entry(&row.id)
                .and_modify(|(_, duplicated)| *duplicated = true)
                .or_insert((row, false));
        }
        Self(rows)
    }

    /// The one row for `job_id`; an omitted or repeated row is a failure.
    fn unique(
        &self,
        host: &Host,
        job_id: &crate::job::JobId,
    ) -> Result<JobObservation, JobClientError> {
        match self.0.get(job_id) {
            None => Err(prune_job_failure(
                host,
                job_id,
                "retry poll omitted the coordinated candidate",
            )),
            Some((_, true)) => Err(prune_job_failure(
                host,
                job_id,
                "retry poll returned duplicate candidate observations",
            )),
            Some((observation, false)) => Ok((*observation).clone()),
        }
    }
}

fn prune_job_failure(
    host: &Host,
    job_id: &crate::job::JobId,
    reason: impl Into<String>,
) -> JobClientError {
    JobClientError::RemoteFailed {
        operation: format!("prune job {job_id}"),
        host: host.name.clone(),
        exit: -1,
        stderr: format!("retained: {}", reason.into()),
    }
}

fn prune_protocol(host: &Host, reason: impl Into<String>) -> JobClientError {
    JobClientError::RemoteFailed {
        operation: "coordinated prune protocol".to_owned(),
        host: host.name.clone(),
        exit: -1,
        stderr: reason.into(),
    }
}

fn prune_unavailable(host: &Host, reason: impl Into<String>) -> JobClientError {
    JobClientError::RunSidecarUnavailable {
        host: host.name.clone(),
        message: reason.into(),
    }
}

fn validate_run_record(
    record: &RunRecord,
    manifest_id: &str,
    run_id: &RunId,
) -> Result<(), String> {
    record.validate().map_err(|error| error.to_string())?;
    if record.manifest_id != manifest_id || &record.run_id != run_id {
        return Err("run sidecar identity does not match its selected path".to_owned());
    }
    Ok(())
}

fn verify_run_pin(
    actual: &RunAuthorityPin,
    expected: &RunAuthorityPin,
    host: &str,
) -> Result<(), JobClientError> {
    if actual == expected {
        return Ok(());
    }
    Err(run_unavailable(
        host,
        "configured authority identity, endpoint, state root, execution UID, or transport changed",
    ))
}

fn run_target_command(
    mode: &str,
    state_root: &str,
    manifest_digest: &str,
    run_id: Option<&str>,
    expected: Option<(u64, &str)>,
) -> String {
    let helper = crate::render::sh_quote(RUN_TARGET_HELPER);
    let mut command = format!(
        "python3 -c {helper} {} {} {}",
        crate::render::sh_quote(mode),
        crate::render::sh_quote(state_root),
        crate::render::sh_quote(manifest_digest),
    );
    if let Some(run_id) = run_id {
        let _ = write!(command, " {}", crate::render::sh_quote(run_id));
    }
    if let Some((revision, digest)) = expected {
        let _ = write!(
            command,
            " {} {}",
            crate::render::sh_quote(&revision.to_string()),
            crate::render::sh_quote(digest),
        );
    }
    command
}

fn run_register_payload(record: &[u8], snapshot: &[u8]) -> Vec<u8> {
    let mut bytes = format!(
        "SPACDECK_RUN_REGISTER_V1 {} {}\n",
        record.len(),
        snapshot.len()
    )
    .into_bytes();
    bytes.extend_from_slice(record);
    bytes.extend_from_slice(snapshot);
    bytes
}

fn run_record_payload(record: &[u8]) -> Vec<u8> {
    let mut bytes = format!("SPACDECK_RUN_RECORD_V1 {}\n", record.len()).into_bytes();
    bytes.extend_from_slice(record);
    bytes
}

fn decode_record_field(
    response: &Value,
    field: &str,
    host: &str,
) -> Result<(RunRecord, usize), JobClientError> {
    let encoded = response
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| run_protocol(host, format!("run response omitted {field}")))?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| run_protocol(host, format!("run {field} is not valid base64")))?;
    let record = RunRecord::decode(&bytes)
        .map_err(|error| run_protocol(host, format!("run sidecar is malformed: {error}")))?;
    Ok((record, bytes.len()))
}

fn run_response_conflict(
    host: &str,
    response: &Value,
    expected: &[u8],
) -> Result<JobClientError, JobClientError> {
    let expected_record = RunRecord::decode(expected).map_err(|error| {
        run_protocol(host, format!("expected run sidecar is malformed: {error}"))
    })?;
    let actual_revision = response
        .get("revision")
        .and_then(Value::as_u64)
        .ok_or_else(|| run_protocol(host, "run registration conflict omitted revision"))?;
    let actual_digest = response
        .get("digest")
        .and_then(Value::as_str)
        .filter(|value| is_lower_hex_digest(value))
        .ok_or_else(|| run_protocol(host, "run registration conflict omitted digest"))?;
    Ok(JobClientError::RunRecordConflict {
        host: host.to_owned(),
        expected_revision: expected_record.revision,
        expected_digest: run_record_digest_bytes(expected),
        actual_revision,
        actual_digest: actual_digest.to_owned(),
    })
}

fn response_reason(response: &Value, fallback: &str) -> String {
    response
        .get("reason")
        .and_then(Value::as_str)
        .map_or_else(|| fallback.to_owned(), ToOwned::to_owned)
}

fn run_unavailable(host: &str, message: impl Into<String>) -> JobClientError {
    JobClientError::RunSidecarUnavailable {
        host: host.to_owned(),
        message: message.into(),
    }
}

fn run_protocol(host: &str, message: impl Into<String>) -> JobClientError {
    JobClientError::RunSidecarProtocol {
        host: host.to_owned(),
        message: message.into(),
    }
}

fn digest_hex(domain: &[u8], bytes: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(bytes);
    let mut output = String::with_capacity(64);
    for byte in digest.finalize() {
        let _ = write!(output, "{byte:02x}");
    }
    output
}

fn run_record_digest_bytes(bytes: &[u8]) -> String {
    digest_hex(RUN_RECORD_DIGEST_DOMAIN, bytes)
}

fn is_lower_hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The target helper owns no lifecycle semantics. Rust validates records and
/// transitions; Python provides UID measurement, stable flock, exact CAS,
/// private regular-file checks, atomic replacement and fsync publication.
const RUN_TARGET_HELPER: &str = r#"import base64,fcntl,hashlib,json,os,stat,sys,tempfile

MAX_RECORD=8*1024*1024
MAX_SNAPSHOT=16*1024*1024
MAX_RUNS=4096
MAX_CATALOG=8*1024*1024
SNAPSHOT_DOMAIN=b"spacedeck/run-snapshot/v1\0"
RECORD_DOMAIN=b"spacedeck/run-record/v1\0"
MANIFEST_DOMAIN=b"spacedeck/run-manifest-directory/v1\0"
UID=os.getuid()

def emit(**value):
    print(json.dumps(value,separators=(",",":"),ensure_ascii=False))

def unavailable(reason):
    emit(result="unavailable",reason=reason[:512])

def digest(domain,data):
    h=hashlib.sha256(); h.update(domain); h.update(data); return h.hexdigest()

def check_no_symlink_components(path):
    if not os.path.isabs(path) or path!=os.path.normpath(path):
        raise OSError("path must be absolute and normalized")
    current="/"
    for item in path.split("/"):
        if not item: continue
        if item=="..": raise OSError("parent traversal path component")
        current=os.path.join(current,item)
        try: info=os.lstat(current)
        except FileNotFoundError: continue
        if stat.S_ISLNK(info.st_mode): raise OSError("symlink path component")
        if not stat.S_ISDIR(info.st_mode): raise OSError("non-directory path component")
        if info.st_uid not in (0,UID): raise OSError("path component has an untrusted owner")
        mode=stat.S_IMODE(info.st_mode)
        if mode&0o022 and not info.st_mode&stat.S_ISVTX:
            raise OSError("shared writable path component lacks sticky protection")

def ensure_private_dir(path,create):
    check_no_symlink_components(path)
    if create:
        missing=[]; current=path
        while not os.path.lexists(current):
            missing.append(current); parent=os.path.dirname(current)
            if parent==current: raise OSError("missing directory ancestor")
            current=parent
        for item in reversed(missing):
            try: os.mkdir(item,0o700)
            except FileExistsError:
                # Another cooperating writer may have created this component
                # before its catalog lock existed. Revalidate every component
                # and its owner, mode, and type before adopting it.
                ensure_private_dir(item,False)
    info=os.lstat(path)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=UID or stat.S_IMODE(info.st_mode)&0o077:
        raise OSError("directory type, owner, or mode mismatch")

def safe_file(path,limit,optional=False):
    flags=os.O_RDONLY|getattr(os,"O_NOFOLLOW",0)
    try: fd=os.open(path,flags)
    except FileNotFoundError:
        if optional: return None
        raise
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=UID or stat.S_IMODE(info.st_mode)&0o077 or info.st_nlink!=1:
            raise OSError("file type, owner, link count, or mode mismatch")
        if info.st_size>limit: raise OSError("file exceeds protocol ceiling")
        data=bytearray()
        while len(data)<=limit:
            part=os.read(fd,min(1024*1024,limit+1-len(data)))
            if not part: break
            data.extend(part)
        if len(data)>limit: raise OSError("file exceeds protocol ceiling")
        return bytes(data)
    finally: os.close(fd)

def check_regular_file(fd,limit):
    info=os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=UID or stat.S_IMODE(info.st_mode)&0o077 or info.st_nlink!=1:
        raise OSError("file type, owner, link count, or mode mismatch")
    if info.st_size>limit: raise OSError("file exceeds protocol ceiling")
    return info.st_size

def safe_file_metadata(path,limit):
    fd=os.open(path,os.O_RDONLY|getattr(os,"O_NOFOLLOW",0))
    try: return check_regular_file(fd,limit)
    finally: os.close(fd)

def sync_file(path,limit):
    fd=os.open(path,os.O_RDWR|getattr(os,"O_NOFOLLOW",0))
    try:
        check_regular_file(fd,limit)
        os.fsync(fd)
    finally: os.close(fd)

def safe_lock(path,create):
    flags=os.O_RDWR|getattr(os,"O_NOFOLLOW",0)
    if create: flags|=os.O_CREAT
    fd=os.open(path,flags,0o600)
    info=os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_uid!=UID or stat.S_IMODE(info.st_mode)&0o077 or info.st_nlink!=1:
        os.close(fd); raise OSError("lock file type, owner, link count, or mode mismatch")
    fcntl.flock(fd,fcntl.LOCK_EX)
    return fd

def sync_up(path,root):
    current=path
    if not os.path.isabs(current) or current!=os.path.normpath(current):
        raise OSError("sync path must be absolute and normalized")
    if not os.path.isabs(root) or root!=os.path.normpath(root):
        raise OSError("state root must be absolute and normalized")
    while True:
        fd=os.open(current,os.O_RDONLY|getattr(os,"O_DIRECTORY",0)|getattr(os,"O_NOFOLLOW",0))
        try: os.fsync(fd)
        finally: os.close(fd)
        if current==root: return
        parent=os.path.dirname(current)
        if parent==current or not (current==root or current.startswith(root+"/")):
            raise OSError("state root is not an ancestor")
        current=parent

def write_new(path,data):
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|getattr(os,"O_NOFOLLOW",0),0o600)
    try:
        view=memoryview(data)
        while view:
            written=os.write(fd,view)
            if written<=0: raise OSError("short file write")
            view=view[written:]
        os.fsync(fd)
    finally: os.close(fd)

def atomic_write(path,data,root):
    parent=os.path.dirname(path)
    ensure_private_dir(parent,False)
    if os.path.lexists(path): safe_file(path,MAX_RECORD,False)
    fd,temp=tempfile.mkstemp(prefix=".run-tmp-",dir=parent)
    try:
        os.fchmod(fd,0o600)
        view=memoryview(data)
        while view:
            written=os.write(fd,view)
            if written<=0: raise OSError("short file write")
            view=view[written:]
        os.fsync(fd)
        os.close(fd); fd=-1
        os.replace(temp,path)
        final=os.open(path,os.O_RDWR|getattr(os,"O_NOFOLLOW",0))
        try: os.fsync(final)
        finally: os.close(final)
        sync_up(parent,root)
    finally:
        if fd>=0: os.close(fd)
        try: os.unlink(temp)
        except FileNotFoundError: pass

def ensure_state(root):
    ensure_private_dir(root,True)
    runs=os.path.join(root,"runs")
    ensure_private_dir(runs,True)
    return runs

def manifest_dir(root,mdigest,create):
    if create:
        runs=ensure_state(root)
    else:
        check_no_symlink_components(root)
        if not os.path.lexists(root): return None
        ensure_private_dir(root,False)
        runs=os.path.join(root,"runs")
    if not create and not os.path.lexists(runs): return None
    ensure_private_dir(runs,create)
    target=os.path.join(runs,mdigest)
    if not create and not os.path.lexists(target): return None
    ensure_private_dir(target,create)
    return target

def parse_record(data,manifest,id_value=None):
    value=json.loads(data.decode("utf-8"))
    if value.get("schema")!="spacedeck/run-v1" or value.get("manifest_id")!=manifest:
        raise ValueError("sidecar schema or manifest identity mismatch")
    if id_value is not None and value.get("run_id")!=id_value:
        raise ValueError("sidecar run ID does not match its directory")
    revision=value.get("revision")
    if not isinstance(revision,int) or revision<0: raise ValueError("invalid sidecar revision")
    return value

def catalog_stats(directory,mdigest,allowed_stage_name=None):
    count=0; total=0
    for name in sorted(os.listdir(directory)):
        if name==".catalog.lock": continue
        if name.startswith(".stage-"):
            if name==allowed_stage_name: continue
            raise OSError("orphan run staging directory requires reconciliation")
        if len(name)!=64 or any(ch not in "0123456789abcdef" for ch in name):
            raise OSError("unexpected catalog entry")
        path=os.path.join(directory,name); ensure_private_dir(path,False)
        lock=safe_lock(os.path.join(path,".run.lock"),False)
        try:
            data=safe_file(os.path.join(path,"run.json"),MAX_RECORD)
            value=parse_record(data,value_manifest(data),name)
            if digest(MANIFEST_DOMAIN,value["manifest_id"].encode())!=mdigest:
                raise OSError("manifest directory digest mismatch")
            safe_file_metadata(os.path.join(path,"manifest.snapshot"),MAX_SNAPSHOT)
            count+=1; total+=len(data)
            if count>MAX_RUNS: raise OSError("run catalog exceeds entry ceiling")
            if total>MAX_CATALOG: raise OSError("run catalog exceeds aggregate sidecar ceiling")
        finally: os.close(lock)
    return count,total

def read_frame(length_limit):
    header=sys.stdin.buffer.readline(160)
    pieces=header.rstrip(b"\n").split(b" ")
    if not pieces or not pieces[-1].isdigit(): raise ValueError("invalid input frame")
    length=int(pieces[-1])
    if length>length_limit: raise ValueError("input frame exceeds ceiling")
    body=sys.stdin.buffer.read(length)
    if len(body)!=length: raise ValueError("short input frame")
    return pieces,body

def register(root,mdigest,rid):
    payload=sys.stdin.buffer.readline(160).rstrip(b"\n").split(b" ")
    if len(payload)!=3 or payload[0]!=b"SPACDECK_RUN_REGISTER_V1" or not payload[1].isdigit() or not payload[2].isdigit():
        return unavailable("invalid registration frame")
    rlen=int(payload[1]); slen=int(payload[2])
    if rlen>MAX_RECORD or slen>MAX_SNAPSHOT: return unavailable("registration frame exceeds protocol ceiling")
    record=sys.stdin.buffer.read(rlen); snapshot=sys.stdin.buffer.read(slen)
    if len(record)!=rlen or len(snapshot)!=slen: return unavailable("short registration frame")
    value=parse_record(record,value_manifest(record),rid)
    manifest=value.get("manifest_id")
    if digest(b"spacedeck/run-manifest-directory/v1\0",manifest.encode())!=mdigest:
        return unavailable("manifest directory digest mismatch")
    if value.get("snapshot_digest")!=digest(SNAPSHOT_DOMAIN,snapshot):
        return unavailable("snapshot digest mismatch")
    runs=ensure_state(root)
    directory=os.path.join(runs,mdigest); ensure_private_dir(directory,True)
    lock=safe_lock(os.path.join(directory,".catalog.lock"),True)
    try:
        final=os.path.join(directory,rid)
        stage=os.path.join(directory,".stage-"+rid)
        if os.path.lexists(final):
            catalog_stats(directory,mdigest)
            ensure_private_dir(final,False)
            run_lock=safe_lock(os.path.join(final,".run.lock"),False)
            try:
                old_record=safe_file(os.path.join(final,"run.json"),MAX_RECORD)
                old_snapshot=safe_file(os.path.join(final,"manifest.snapshot"),MAX_SNAPSHOT)
                if old_record==record and old_snapshot==snapshot:
                    # A previous writer may have returned unavailable after
                    # rename but before its parent-directory fsync completed.
                    # Re-sync the run directory and every ancestor before an
                    # exact retry treats this publication as committed.
                    sync_file(os.path.join(final,"run.json"),MAX_RECORD)
                    sync_file(os.path.join(final,"manifest.snapshot"),MAX_SNAPSHOT)
                    sync_file(os.path.join(final,".run.lock"),0)
                    sync_up(final,root)
                    emit(result="existing"); return
                if old_record==record:
                    return unavailable("existing run has a different immutable manifest snapshot")
                old=parse_record(old_record,manifest,rid)
                emit(result="conflict",revision=old["revision"],digest=digest(RECORD_DOMAIN,old_record)); return
            finally: os.close(run_lock)
        count,total=catalog_stats(directory,mdigest,os.path.basename(stage) if os.path.lexists(stage) else None)
        if count+1>MAX_RUNS: return unavailable("run catalog exceeds entry ceiling")
        if total+len(record)>MAX_CATALOG: return unavailable("run catalog exceeds aggregate sidecar ceiling")
        if os.path.lexists(stage):
            ensure_private_dir(stage,False)
            names=set(os.listdir(stage))
            if names!={"run.json","manifest.snapshot",".run.lock"}:
                return unavailable("incomplete staging directory requires reconciliation")
            stage_lock=safe_lock(os.path.join(stage,".run.lock"),False)
            os.close(stage_lock)
            old_record=safe_file(os.path.join(stage,"run.json"),MAX_RECORD)
            old_snapshot=safe_file(os.path.join(stage,"manifest.snapshot"),MAX_SNAPSHOT)
            if old_record!=record or old_snapshot!=snapshot:
                return unavailable("staging directory belongs to different bytes")
        else:
            os.mkdir(stage,0o700); ensure_private_dir(stage,False)
            write_new(os.path.join(stage,"manifest.snapshot"),snapshot)
            write_new(os.path.join(stage,"run.json"),record)
            write_new(os.path.join(stage,".run.lock"),b"")
        # Re-synchronize exact staged retries too. Their prior writer may have
        # died after file creation but before making the staged directory and
        # its ancestors durable.
        sync_file(os.path.join(stage,"manifest.snapshot"),MAX_SNAPSHOT)
        sync_file(os.path.join(stage,"run.json"),MAX_RECORD)
        sync_file(os.path.join(stage,".run.lock"),0)
        sync_up(stage,root)
        if os.path.lexists(final): return unavailable("run directory appeared during registration")
        os.rename(stage,final)
        sync_up(directory,root)
        emit(result="created")
    finally: os.close(lock)

def value_manifest(record):
    value=json.loads(record.decode("utf-8"))
    name=value.get("manifest_id")
    if not isinstance(name,str) or not name: raise ValueError("missing manifest identity")
    return name

def read_run(root,mdigest,rid):
    directory=manifest_dir(root,mdigest,False)
    if directory is None: emit(result="absent"); return
    path=os.path.join(directory,rid)
    if not os.path.lexists(path): emit(result="absent"); return
    ensure_private_dir(path,False)
    lock=safe_lock(os.path.join(path,".run.lock"),False)
    try:
        record=safe_file(os.path.join(path,"run.json"),MAX_RECORD)
        value=parse_record(record,value_manifest(record),rid)
        if digest(MANIFEST_DOMAIN,value["manifest_id"].encode())!=mdigest:
            return unavailable("manifest directory digest mismatch")
        snapshot=safe_file(os.path.join(path,"manifest.snapshot"),MAX_SNAPSHOT)
        if value.get("snapshot_digest")!=digest(SNAPSHOT_DOMAIN,snapshot):
            return unavailable("stored snapshot digest mismatch")
        sync_file(os.path.join(path,"run.json"),MAX_RECORD)
        sync_file(os.path.join(path,"manifest.snapshot"),MAX_SNAPSHOT)
        sync_up(path,root)
        emit(result="ok",record=base64.b64encode(record).decode("ascii"),snapshot=base64.b64encode(snapshot).decode("ascii"))
    finally: os.close(lock)

def list_runs(root,mdigest):
    directory=manifest_dir(root,mdigest,False)
    if directory is None:
        emit(result="ok",records=[]); return
    lock=safe_lock(os.path.join(directory,".catalog.lock"),False)
    try:
        names=sorted(os.listdir(directory))
        records=[]; total=0
        for name in names:
            if name==".catalog.lock": continue
            if name.startswith(".stage-"):
                return unavailable("orphan run staging directory requires exact retry reconciliation")
            if len(name)!=64 or any(ch not in "0123456789abcdef" for ch in name):
                return unavailable("unexpected catalog entry")
            if len(records)>=MAX_RUNS: return unavailable("run catalog exceeds entry ceiling")
            path=os.path.join(directory,name); ensure_private_dir(path,False)
            run_lock=safe_lock(os.path.join(path,".run.lock"),False)
            try:
                data=safe_file(os.path.join(path,"run.json"),MAX_RECORD)
                value=parse_record(data,value_manifest(data),name)
                if digest(MANIFEST_DOMAIN,value["manifest_id"].encode())!=mdigest:
                    return unavailable("manifest directory digest mismatch")
                safe_file_metadata(os.path.join(path,"manifest.snapshot"),MAX_SNAPSHOT)
                total+=len(data)
                if total>MAX_CATALOG: return unavailable("run catalog exceeds aggregate sidecar ceiling")
                records.append(base64.b64encode(data).decode("ascii"))
            finally: os.close(run_lock)
        emit(result="ok",records=records)
    finally: os.close(lock)

def cas(root,mdigest,rid,revision,expected_digest):
    payload=sys.stdin.buffer.readline(128).rstrip(b"\n").split(b" ")
    if len(payload)!=2 or payload[0]!=b"SPACDECK_RUN_RECORD_V1" or not payload[1].isdigit():
        return unavailable("invalid sidecar update frame")
    length=int(payload[1])
    if length>MAX_RECORD: return unavailable("updated sidecar exceeds protocol ceiling")
    replacement=sys.stdin.buffer.read(length)
    if len(replacement)!=length: return unavailable("short sidecar update frame")
    directory=manifest_dir(root,mdigest,False)
    if directory is None: return unavailable("run directory is absent")
    catalog_lock=safe_lock(os.path.join(directory,".catalog.lock"),False)
    try:
        _,catalog_bytes=catalog_stats(directory,mdigest)
        path=os.path.join(directory,rid)
        if not os.path.lexists(path): return unavailable("run directory is absent")
        ensure_private_dir(path,False)
        lock=safe_lock(os.path.join(path,".run.lock"),False)
        try:
            current=safe_file(os.path.join(path,"run.json"),MAX_RECORD)
            value=parse_record(current,value_manifest(current),rid)
            if digest(MANIFEST_DOMAIN,value["manifest_id"].encode())!=mdigest:
                return unavailable("manifest directory digest mismatch")
            actual=digest(RECORD_DOMAIN,current)
            if value["revision"]!=revision or actual!=expected_digest:
                emit(result="conflict",revision=value["revision"],digest=actual); return
            updated=parse_record(replacement,value_manifest(replacement),rid)
            if digest(MANIFEST_DOMAIN,updated["manifest_id"].encode())!=mdigest:
                return unavailable("updated manifest directory digest mismatch")
            if updated.get("manifest_id")!=value.get("manifest_id") or updated.get("revision")!=revision+1:
                return unavailable("updated sidecar identity or revision is invalid")
            if catalog_bytes-len(current)+len(replacement)>MAX_CATALOG:
                return unavailable("run catalog exceeds aggregate sidecar ceiling")
            atomic_write(os.path.join(path,"run.json"),replacement,root)
            emit(result="ok")
        finally: os.close(lock)
    finally: os.close(catalog_lock)

def main():
    args=sys.argv[1:]
    mode=args[0]
    if mode=="uid":
        emit(uid=UID); return
    if mode not in ("register","read","list","cas") or len(args)<3:
        return unavailable("invalid run helper invocation")
    raw_root=args[1]
    if not os.path.isabs(raw_root):
        return unavailable("state root must be absolute")
    if ".." in raw_root.split("/"):
        return unavailable("parent traversal path component")
    root=os.path.normpath(raw_root)
    check_no_symlink_components(root)
    mdigest=args[2]
    if len(mdigest)!=64 or any(ch not in "0123456789abcdef" for ch in mdigest):
        return unavailable("invalid manifest directory digest")
    if mode=="register" and len(args)==4: return register(root,mdigest,args[3])
    if mode=="read" and len(args)==4: return read_run(root,mdigest,args[3])
    if mode=="list" and len(args)==3: return list_runs(root,mdigest)
    if mode=="cas" and len(args)==6:
        if len(args[3])!=64 or any(ch not in "0123456789abcdef" for ch in args[3]) or not args[4].isdigit() or len(args[5])!=64 or any(ch not in "0123456789abcdef" for ch in args[5]):
            return unavailable("invalid compare-and-swap identity")
        return cas(root,mdigest,args[3],int(args[4]),args[5])
    return unavailable("invalid run helper arguments")

try:
    main()
except (OSError,ValueError,UnicodeError,KeyError,TypeError,IndexError) as error:
    unavailable(str(error) or "target protocol refusal")
except Exception:
    unavailable("target helper failed unexpectedly")
"#;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::Stdio;
    use std::sync::{Arc, Barrier};

    fn private_root(root_id: u64) -> std::path::PathBuf {
        let base = spacedeck_test_support::scratch_root()
            .canonicalize()
            .expect("temporary directory must resolve without symlinks");
        let root = base.join(format!(
            "spacedeck-run-storage-test-{}-{root_id}",
            std::process::id()
        ));
        assert!(
            !root.exists(),
            "test root must be unique: {}",
            root.display()
        );
        std::fs::create_dir(&root).expect("private test root must be created");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("test root must be private");
        root
    }

    fn registration_record(manifest: &str, run_id: &str, snapshot: &[u8]) -> Vec<u8> {
        serde_json::json!({
            "schema": "spacedeck/run-v1",
            "run_id": run_id,
            "revision": 0,
            "manifest_id": manifest,
            "snapshot_digest": run_snapshot_digest(snapshot),
        })
        .to_string()
        .into_bytes()
    }

    fn invoke_registration(
        root: &std::path::Path,
        manifest: &str,
        run_id: &str,
        record: &[u8],
        snapshot: &[u8],
    ) -> Value {
        invoke_registration_with_helper(root, manifest, run_id, record, snapshot, RUN_TARGET_HELPER)
    }

    fn invoke_registration_with_helper(
        root: &std::path::Path,
        manifest: &str,
        run_id: &str,
        record: &[u8],
        snapshot: &[u8],
        helper: &str,
    ) -> Value {
        let mdigest = run_manifest_directory_digest(manifest);
        let payload = run_register_payload(record, snapshot);
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(helper)
            .arg("register")
            .arg(root)
            .arg(&mdigest)
            .arg(run_id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("python3 run-sidecar helper must start");
        child
            .stdin
            .take()
            .expect("helper stdin must be piped")
            .write_all(&payload)
            .expect("registration frame must reach helper");
        let output = child
            .wait_with_output()
            .expect("run-sidecar helper must finish");
        assert!(
            output.status.success(),
            "helper failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("helper response must be JSON")
    }

    fn invoke_helper_with_input(
        root: &std::path::Path,
        helper: &str,
        arguments: &[String],
        input: &[u8],
    ) -> Value {
        let mut command = std::process::Command::new("python3");
        command
            .arg("-c")
            .arg(helper)
            .arg(arguments.first().expect("helper mode must be present"))
            .arg(root);
        for argument in &arguments[1..] {
            command.arg(argument);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("python3 run-sidecar helper must start");
        child
            .stdin
            .take()
            .expect("helper stdin must be piped")
            .write_all(input)
            .expect("helper frame must reach helper");
        let output = child
            .wait_with_output()
            .expect("run-sidecar helper must finish");
        assert!(
            output.status.success(),
            "helper failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("helper response must be JSON")
    }

    fn inject_target_helper_before_main(injected_source: &str) -> String {
        let main = "try:\n    main()";
        assert!(RUN_TARGET_HELPER.contains(main));
        RUN_TARGET_HELPER.replace(main, &format!("{injected_source}\n{main}"))
    }

    fn seed_catalog_run(
        root: &std::path::Path,
        manifest: &str,
        run_id: &str,
        record: &[u8],
        snapshot: &[u8],
    ) {
        let directory = root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(run_id);
        std::fs::create_dir_all(&directory).expect("seed run directory must exist");
        for parent in [
            directory.parent().unwrap(),
            directory.parent().unwrap().parent().unwrap(),
            directory.as_path(),
        ] {
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                .expect("seed directories must be private");
        }
        let catalog_lock = directory.parent().unwrap().join(".catalog.lock");
        if !catalog_lock.exists() {
            std::fs::write(&catalog_lock, b"").expect("seed catalog lock must be written");
            std::fs::set_permissions(&catalog_lock, std::fs::Permissions::from_mode(0o600))
                .expect("seed catalog lock must be private");
        }
        for (name, bytes) in [
            ("run.json", record),
            ("manifest.snapshot", snapshot),
            (".run.lock", b"".as_slice()),
        ] {
            let path = directory.join(name);
            std::fs::write(&path, bytes).expect("seed sidecar file must be written");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("seed sidecar file must be private");
        }
    }

    #[test]
    fn run_digests_use_distinct_domains_and_canonical_hex() {
        let snapshot = b"kind = 'matrix'\n";
        let digest = run_snapshot_digest(snapshot);
        assert!(is_lower_hex_digest(&digest));
        assert_ne!(digest, digest_hex(RUN_RECORD_DIGEST_DOMAIN, snapshot));
        assert_eq!(
            run_manifest_directory_digest("sweep"),
            digest_hex(RUN_MANIFEST_DIRECTORY_DOMAIN, b"sweep")
        );
    }

    #[test]
    fn registration_frame_preserves_exact_record_and_snapshot_bytes() {
        let record = b"{\"schema\":\"spacedeck/run-v1\"}";
        let snapshot = b"kind = 'matrix'\n";
        let framed = run_register_payload(record, snapshot);
        let header_end = framed.iter().position(|byte| *byte == b'\n').unwrap();
        assert_eq!(
            &framed[..header_end],
            format!(
                "SPACDECK_RUN_REGISTER_V1 {} {}",
                record.len(),
                snapshot.len()
            )
            .as_bytes()
        );
        assert_eq!(
            &framed[header_end + 1..header_end + 1 + record.len()],
            record
        );
        assert_eq!(&framed[header_end + 1 + record.len()..], snapshot);
    }

    fn registration_race(ids: [&str; 2], root_id: u64) -> Vec<String> {
        let base = spacedeck_test_support::scratch_root()
            .canonicalize()
            .expect("temporary directory must resolve without symlinks");
        let root = base.join(format!(
            "spacedeck-run-registration-race-{}-{root_id}",
            std::process::id()
        ));
        assert!(
            !root.exists(),
            "test root must be unique: {}",
            root.display()
        );
        let root = root.to_string_lossy().into_owned();
        let manifest = "race-manifest";
        let mdigest = run_manifest_directory_digest(manifest);
        let snapshot = b"kind = 'matrix'\n";
        let barrier = Arc::new(Barrier::new(ids.len()));
        let handles: Vec<_> = ids
            .into_iter()
            .map(|run_id| {
                let run_id = run_id.to_owned();
                let root = root.clone();
                let mdigest = mdigest.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    let record = serde_json::json!({
                        "schema": "spacedeck/run-v1",
                        "run_id": run_id.clone(),
                        "revision": 0,
                        "manifest_id": manifest,
                        "snapshot_digest": run_snapshot_digest(snapshot),
                    })
                    .to_string()
                    .into_bytes();
                    let payload = run_register_payload(&record, snapshot);
                    let mut child = std::process::Command::new("python3")
                        .arg("-c")
                        .arg(RUN_TARGET_HELPER)
                        .arg("register")
                        .arg(&root)
                        .arg(&mdigest)
                        .arg(&run_id)
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .stderr(Stdio::piped())
                        .spawn()
                        .expect("python3 run-sidecar helper must start");
                    let mut stdin = child.stdin.take().expect("helper stdin must be piped");
                    barrier.wait();
                    stdin
                        .write_all(&payload)
                        .expect("registration frame must reach helper");
                    drop(stdin);
                    let output = child
                        .wait_with_output()
                        .expect("run-sidecar helper must finish");
                    assert!(
                        output.status.success(),
                        "helper failed: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let response: Value = serde_json::from_slice(&output.stdout)
                        .expect("helper response must be JSON");
                    response
                        .get("result")
                        .and_then(Value::as_str)
                        .expect("helper response must carry a result")
                        .to_owned()
                })
            })
            .collect();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().expect("registration worker must finish"))
            .collect();
        std::fs::remove_dir_all(&root).expect("private test root must be removed");
        results
    }

    #[test]
    fn concurrent_first_registration_converges_for_same_and_distinct_ids() {
        if std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let first_id = "a".repeat(64);
        let second_id = "b".repeat(64);
        let same = registration_race([&first_id, &first_id], 0);
        assert_eq!(same.iter().filter(|result| *result == "created").count(), 1);
        assert_eq!(
            same.iter().filter(|result| *result == "existing").count(),
            1
        );

        let distinct = registration_race([&first_id, &second_id], 1);
        assert_eq!(
            distinct
                .iter()
                .filter(|result| *result == "created")
                .count(),
            2
        );
    }

    #[test]
    fn committed_registration_publishes_lock_and_exact_retry_is_idempotent() {
        let root = private_root(9001);
        let manifest = "atomic-lock-manifest";
        let run_id = "c".repeat(64);
        let snapshot = b"kind = 'matrix'\n";
        let record = registration_record(manifest, &run_id, snapshot);

        let first = invoke_registration(&root, manifest, &run_id, &record, snapshot);
        assert_eq!(first.get("result").and_then(Value::as_str), Some("created"));
        let committed = root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&run_id);
        assert!(committed.join(".run.lock").is_file());

        let retry = invoke_registration(&root, manifest, &run_id, &record, snapshot);
        assert_eq!(
            retry.get("result").and_then(Value::as_str),
            Some("existing")
        );
        std::fs::remove_dir_all(root).expect("private test root must be removed");

        // A process killed after publishing a directory without its lock must
        // not be mistaken for a committed record on exact retry.
        let interrupted_root = private_root(9006);
        let interrupted_directory = interrupted_root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&run_id);
        std::fs::create_dir_all(&interrupted_directory)
            .expect("interrupted run directory must be created");
        for parent in [
            interrupted_directory.parent().unwrap(),
            interrupted_directory.parent().unwrap().parent().unwrap(),
            interrupted_directory.as_path(),
        ] {
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                .expect("interrupted directories must be private");
        }
        for (name, bytes) in [
            ("run.json", record.as_slice()),
            ("manifest.snapshot", snapshot),
        ] {
            let path = interrupted_directory.join(name);
            std::fs::write(&path, bytes).expect("interrupted sidecar must be written");
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("interrupted sidecar must be private");
        }
        let retry = invoke_registration(&interrupted_root, manifest, &run_id, &record, snapshot);
        assert_eq!(
            retry.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(!interrupted_directory.join(".run.lock").exists());
        std::fs::remove_dir_all(interrupted_root)
            .expect("private interrupted test root must be removed");
    }

    fn assert_exact_staging_retry(manifest: &str, snapshot: &[u8]) {
        let exact_root = private_root(9010);
        let exact_id = "a".repeat(64);
        let exact_record = registration_record(manifest, &exact_id, snapshot);
        assert_eq!(
            invoke_registration(&exact_root, manifest, &exact_id, &exact_record, snapshot)
                .get("result")
                .and_then(Value::as_str),
            Some("created")
        );
        let exact_final = exact_root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&exact_id);
        let exact_stage = exact_final
            .parent()
            .unwrap()
            .join(format!(".stage-{exact_id}"));
        std::fs::rename(&exact_final, &exact_stage)
            .expect("complete committed directory must move to retry staging name");
        assert_eq!(
            invoke_registration(&exact_root, manifest, &exact_id, &exact_record, snapshot)
                .get("result")
                .and_then(Value::as_str),
            Some("created")
        );
        assert!(exact_final.join(".run.lock").is_file());
        assert!(!exact_stage.exists());
        std::fs::remove_dir_all(exact_root).expect("private test root must be removed");
    }

    fn assert_incomplete_staging_refused(manifest: &str, snapshot: &[u8]) {
        let incomplete_root = private_root(9011);
        let incomplete_id = "b".repeat(64);
        let incomplete_record = registration_record(manifest, &incomplete_id, snapshot);
        assert_eq!(
            invoke_registration(
                &incomplete_root,
                manifest,
                &incomplete_id,
                &incomplete_record,
                snapshot,
            )
            .get("result")
            .and_then(Value::as_str),
            Some("created")
        );
        let incomplete_final = incomplete_root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&incomplete_id);
        let incomplete_stage = incomplete_final
            .parent()
            .unwrap()
            .join(format!(".stage-{incomplete_id}"));
        std::fs::rename(&incomplete_final, &incomplete_stage)
            .expect("committed directory must move to interrupted staging name");
        std::fs::remove_file(incomplete_stage.join("run.json"))
            .expect("interrupted stage must be made incomplete");
        assert_eq!(
            invoke_registration(
                &incomplete_root,
                manifest,
                &incomplete_id,
                &incomplete_record,
                snapshot,
            )
            .get("result")
            .and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(incomplete_stage.exists());
        assert!(!incomplete_final.exists());
        std::fs::remove_dir_all(incomplete_root).expect("private test root must be removed");
    }

    fn assert_unrelated_staging_refused(manifest: &str, snapshot: &[u8]) {
        let unrelated_root = private_root(9012);
        let source_id = "c".repeat(64);
        let source_record = registration_record(manifest, &source_id, snapshot);
        assert_eq!(
            invoke_registration(
                &unrelated_root,
                manifest,
                &source_id,
                &source_record,
                snapshot
            )
            .get("result")
            .and_then(Value::as_str),
            Some("created")
        );
        let source_final = unrelated_root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&source_id);
        let unrelated_stage = source_final
            .parent()
            .unwrap()
            .join(format!(".stage-{source_id}"));
        std::fs::rename(&source_final, &unrelated_stage)
            .expect("unrelated run directory must become an orphan stage");
        let target_id = "d".repeat(64);
        let target_record = registration_record(manifest, &target_id, snapshot);
        assert_eq!(
            invoke_registration(
                &unrelated_root,
                manifest,
                &target_id,
                &target_record,
                snapshot
            )
            .get("result")
            .and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(unrelated_stage.exists());
        std::fs::remove_dir_all(unrelated_root).expect("private test root must be removed");
    }

    fn assert_mismatched_staging_refused(manifest: &str, snapshot: &[u8]) {
        let mismatched_root = private_root(9013);
        let source_id = "e".repeat(64);
        let source_record = registration_record(manifest, &source_id, snapshot);
        assert_eq!(
            invoke_registration(
                &mismatched_root,
                manifest,
                &source_id,
                &source_record,
                snapshot
            )
            .get("result")
            .and_then(Value::as_str),
            Some("created")
        );
        let source_final = mismatched_root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(&source_id);
        let target_id = "f".repeat(64);
        let mismatched_stage = source_final
            .parent()
            .unwrap()
            .join(format!(".stage-{target_id}"));
        std::fs::rename(&source_final, &mismatched_stage)
            .expect("different run directory must use requested staging name");
        let target_record = registration_record(manifest, &target_id, snapshot);
        assert_eq!(
            invoke_registration(
                &mismatched_root,
                manifest,
                &target_id,
                &target_record,
                snapshot,
            )
            .get("result")
            .and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(mismatched_stage.exists());
        std::fs::remove_dir_all(mismatched_root).expect("private test root must be removed");
    }

    #[test]
    fn registration_recovers_only_its_complete_exact_staging_directory() {
        let manifest = "staged-retry-manifest";
        let snapshot = b"kind = 'matrix'\n";
        assert_exact_staging_retry(manifest, snapshot);
        assert_incomplete_staging_refused(manifest, snapshot);
        assert_unrelated_staging_refused(manifest, snapshot);
        assert_mismatched_staging_refused(manifest, snapshot);
    }

    #[test]
    fn staged_registration_retry_resyncs_files_and_ancestry_after_file_fsync_failure() {
        let root = private_root(9015);
        let manifest = "registration-file-sync-retry-manifest";
        let run_id = "8".repeat(64);
        let snapshot = b"kind = 'matrix'\n";
        let record = registration_record(manifest, &run_id, snapshot);
        let helper = inject_target_helper_before_main(
            r#"_original_fsync=os.fsync
_regular_fsyncs=0
def _injected_fsync(fd):
    global _regular_fsyncs
    info=os.fstat(fd)
    root=sys.argv[2]
    failure=os.path.join(root,".staged-file-fsync-failure")
    log=os.path.join(root,".staged-retry-fsyncs")
    if sys.argv[1]=="register" and stat.S_ISREG(info.st_mode):
        _regular_fsyncs+=1
        if _regular_fsyncs==3 and not os.path.exists(failure):
            with open(failure,"x") as marker: marker.write("failed")
            raise OSError("injected staged regular-file fsync failure")
        if os.path.exists(failure):
            with open(log,"a") as marker: marker.write("file\n")
    if sys.argv[1]=="register" and stat.S_ISDIR(info.st_mode) and os.path.exists(failure):
        with open(log,"a") as marker: marker.write("directory\n")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
        );

        let first =
            invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
        assert_eq!(
            first.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        let stage = root
            .join("runs")
            .join(run_manifest_directory_digest(manifest))
            .join(format!(".stage-{run_id}"));
        assert!(root.join(".staged-file-fsync-failure").is_file());
        assert!(stage.join("run.json").is_file());
        assert!(stage.join("manifest.snapshot").is_file());
        assert!(stage.join(".run.lock").is_file());

        let retry =
            invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
        assert_eq!(retry.get("result").and_then(Value::as_str), Some("created"));
        let observed = std::fs::read_to_string(root.join(".staged-retry-fsyncs"))
            .expect("retry fsync observations must exist");
        assert!(observed.lines().filter(|line| *line == "file").count() >= 3);
        assert!(observed.lines().filter(|line| *line == "directory").count() >= 3);
        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn registration_exact_retry_resyncs_after_post_rename_sync_failure() {
        let root = private_root(9014);
        let manifest = "registration-sync-retry-manifest";
        let run_id = "9".repeat(64);
        let mdigest = run_manifest_directory_digest(manifest);
        let snapshot = b"kind = 'matrix'\n";
        let record = registration_record(manifest, &run_id, snapshot);
        let helper = RUN_TARGET_HELPER.replace(
            "try:\n    main()",
            &format!(
                r#"_original_fsync=os.fsync
def _tracked_fsync(fd):
    info=os.fstat(fd)
    root=sys.argv[2]
    if sys.argv[1]=="register" and stat.S_ISREG(info.st_mode) and os.path.exists(os.path.join(root,".injected-fsync-failure")):
        with open(os.path.join(root,".retry-file-fsync"),"a") as marker: marker.write("file\n")
    return _original_fsync(fd)
os.fsync=_tracked_fsync
_original_sync_up=sync_up
def sync_up(path,root):
    if os.path.basename(path)=="{mdigest}" and not os.path.exists(os.path.join(root,".injected-fsync-failure")):
        with open(os.path.join(root,".injected-fsync-failure"),"x") as marker: marker.write("failed")
        raise OSError("injected parent fsync failure")
    if os.path.basename(path)=="{run_id}":
        with open(os.path.join(root,".retry-fsync-seen"),"w") as marker: marker.write("seen")
    return _original_sync_up(path,root)
try:
    main()"#
            ),
        );
        assert_ne!(
            helper, RUN_TARGET_HELPER,
            "fault injection point must exist"
        );

        let first =
            invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
        assert_eq!(
            first.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        let final_directory = root.join("runs").join(&mdigest).join(&run_id);
        assert!(final_directory.join("run.json").is_file());
        assert!(root.join(".injected-fsync-failure").is_file());
        assert!(!root.join(".retry-fsync-seen").exists());

        let retry =
            invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
        assert_eq!(
            retry.get("result").and_then(Value::as_str),
            Some("existing")
        );
        assert!(root.join(".retry-fsync-seen").is_file());
        let file_syncs = std::fs::read_to_string(root.join(".retry-file-fsync"))
            .expect("exact retry must fsync the observed run files");
        assert!(!file_syncs.lines().collect::<Vec<_>>().is_empty());
        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn run_read_reestablishes_cas_replacement_durability_before_returning() {
        let root = private_root(9016);
        let manifest = "cas-read-durability-manifest";
        let run_id = "7".repeat(64);
        let mdigest = run_manifest_directory_digest(manifest);
        let snapshot = b"kind = 'matrix'\n";
        let current = registration_record(manifest, &run_id, snapshot);
        assert_eq!(
            invoke_registration(&root, manifest, &run_id, &current, snapshot)
                .get("result")
                .and_then(Value::as_str),
            Some("created")
        );

        let mut next: Value = serde_json::from_slice(&current).unwrap();
        next["revision"] = serde_json::json!(1);
        let replacement = serde_json::to_vec(&next).unwrap();
        let cas_helper = inject_target_helper_before_main(
            r#"_original_fsync=os.fsync
_regular_fsyncs=0
def _injected_fsync(fd):
    global _regular_fsyncs
    info=os.fstat(fd)
    if sys.argv[1]=="cas" and stat.S_ISREG(info.st_mode):
        _regular_fsyncs+=1
        if _regular_fsyncs==2:
            root=sys.argv[2]
            with open(os.path.join(root,".cas-post-replace-fsync-failed"),"x") as marker: marker.write("failed")
            raise OSError("injected post-replace file fsync failure")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
        );
        let cas_args = vec![
            "cas".to_owned(),
            mdigest.clone(),
            run_id.clone(),
            "0".to_owned(),
            run_record_digest_bytes(&current),
        ];
        let cas_response = invoke_helper_with_input(
            &root,
            &cas_helper,
            &cas_args,
            &run_record_payload(&replacement),
        );
        assert_eq!(
            cas_response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(root.join(".cas-post-replace-fsync-failed").is_file());

        let fail_read_helper = inject_target_helper_before_main(
            r#"_original_fsync=os.fsync
def _injected_fsync(fd):
    if sys.argv[1]=="read":
        root=sys.argv[2]
        with open(os.path.join(root,".read-fsync-attempted"),"a") as marker: marker.write("attempt\n")
        raise OSError("injected recovery read fsync failure")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
        );
        let read_args = vec!["read".to_owned(), mdigest.clone(), run_id.clone()];
        let refused = invoke_helper_with_input(&root, &fail_read_helper, &read_args, b"");
        assert_eq!(
            refused.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(root.join(".read-fsync-attempted").is_file());

        let tracking_read_helper = inject_target_helper_before_main(
            r#"_original_fsync=os.fsync
def _tracked_fsync(fd):
    info=os.fstat(fd)
    root=sys.argv[2]
    if sys.argv[1]=="read" and stat.S_ISREG(info.st_mode):
        with open(os.path.join(root,".read-regular-fsyncs"),"a") as marker: marker.write("file\n")
    if sys.argv[1]=="read" and stat.S_ISDIR(info.st_mode):
        with open(os.path.join(root,".read-directory-fsyncs"),"a") as marker: marker.write("directory\n")
    return _original_fsync(fd)
os.fsync=_tracked_fsync"#,
        );
        let read = invoke_helper_with_input(&root, &tracking_read_helper, &read_args, b"");
        assert_eq!(read.get("result").and_then(Value::as_str), Some("ok"));
        let files = std::fs::read_to_string(root.join(".read-regular-fsyncs"))
            .expect("recovery read must fsync the observed sidecar and snapshot");
        assert!(files.lines().count() >= 2);
        let directories = std::fs::read_to_string(root.join(".read-directory-fsyncs"))
            .expect("recovery read must fsync containing and ancestor directories");
        assert!(directories.lines().count() >= 3);
        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn registration_refuses_catalog_entry_and_aggregate_byte_overflow() {
        let manifest = "bounded-catalog-manifest";
        let snapshot = b"kind = 'matrix'\n";

        let count_root = private_root(9002);
        for index in 0..MAX_RUNS_PER_MANIFEST {
            let run_id = format!("{index:064x}");
            let record = registration_record(manifest, &run_id, snapshot);
            seed_catalog_run(&count_root, manifest, &run_id, &record, snapshot);
        }
        let new_id = "f".repeat(64);
        assert!(
            !count_root
                .join("runs")
                .join(run_manifest_directory_digest(manifest))
                .join(&new_id)
                .exists()
        );
        let record = registration_record(manifest, &new_id, snapshot);
        let response = invoke_registration(&count_root, manifest, &new_id, &record, snapshot);
        assert_eq!(
            response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        std::fs::remove_dir_all(count_root).expect("private test root must be removed");

        let bytes_root = private_root(9003);
        let existing_id = "1".repeat(64);
        let mut large_record = registration_record(manifest, &existing_id, snapshot);
        assert!(large_record.len() < MAX_RUN_CATALOG_BYTES);
        large_record.resize(MAX_RUN_CATALOG_BYTES, b' ');
        seed_catalog_run(&bytes_root, manifest, &existing_id, &large_record, snapshot);
        let new_id = "2".repeat(64);
        let record = registration_record(manifest, &new_id, snapshot);
        let response = invoke_registration(&bytes_root, manifest, &new_id, &record, snapshot);
        assert_eq!(
            response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        std::fs::remove_dir_all(bytes_root).expect("private test root must be removed");

        let cas_root = private_root(9005);
        let cas_id = "3".repeat(64);
        let current = registration_record(manifest, &cas_id, snapshot);
        seed_catalog_run(&cas_root, manifest, &cas_id, &current, snapshot);
        let sibling_id = "4".repeat(64);
        let sibling = registration_record(manifest, &sibling_id, snapshot);
        seed_catalog_run(&cas_root, manifest, &sibling_id, &sibling, snapshot);
        let mut replacement: Value = serde_json::from_slice(&current).unwrap();
        replacement["revision"] = serde_json::json!(1);
        let mut replacement = serde_json::to_vec(&replacement).unwrap();
        // Equality is permitted for one sidecar. The sibling makes replacing
        // this record with an individually valid max-sized record exceed the
        // aggregate catalog ceiling.
        replacement.resize(MAX_RUN_CATALOG_BYTES, b' ');
        let payload = run_record_payload(&replacement);
        let mdigest = run_manifest_directory_digest(manifest);
        let expected_digest = run_record_digest_bytes(&current);
        let output = std::process::Command::new("python3")
            .arg("-c")
            .arg(RUN_TARGET_HELPER)
            .arg("cas")
            .arg(&cas_root)
            .arg(&mdigest)
            .arg(&cas_id)
            .arg("0")
            .arg(expected_digest)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("python3 run-sidecar helper must start");
        let mut child = output;
        child
            .stdin
            .take()
            .expect("helper stdin must be piped")
            .write_all(&payload)
            .expect("CAS frame must reach helper");
        let output = child
            .wait_with_output()
            .expect("run-sidecar helper must finish");
        assert!(
            output.status.success(),
            "helper failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        std::fs::remove_dir_all(cas_root).expect("private test root must be removed");
    }

    #[test]
    fn catalog_accounting_checks_snapshot_metadata_without_reading_bodies() {
        let root = private_root(9017);
        let manifest = "metadata-only-catalog-manifest";
        let existing_id = "5".repeat(64);
        let large_snapshot = vec![b'x'; MAX_RUN_SNAPSHOT_BYTES];
        let existing_record = registration_record(manifest, &existing_id, &large_snapshot);
        seed_catalog_run(
            &root,
            manifest,
            &existing_id,
            &existing_record,
            &large_snapshot,
        );
        let helper = inject_target_helper_before_main(
            r#"_original_safe_file=safe_file
def _reject_catalog_snapshot_read(path,limit,optional=False):
    if sys.argv[1] in ("register","list") and os.path.basename(path)=="manifest.snapshot":
        root=sys.argv[2]
        with open(os.path.join(root,".catalog-snapshot-body-read"),"x") as marker: marker.write("read")
        raise OSError("catalog accounting must not read snapshot bodies")
    return _original_safe_file(path,limit,optional)
safe_file=_reject_catalog_snapshot_read"#,
        );

        let list_args = vec!["list".to_owned(), run_manifest_directory_digest(manifest)];
        let listed = invoke_helper_with_input(&root, &helper, &list_args, b"");
        assert_eq!(listed.get("result").and_then(Value::as_str), Some("ok"));

        let new_id = "6".repeat(64);
        let small_snapshot = b"kind = 'matrix'\n";
        let new_record = registration_record(manifest, &new_id, small_snapshot);
        let created = invoke_registration_with_helper(
            &root,
            manifest,
            &new_id,
            &new_record,
            small_snapshot,
            &helper,
        );
        assert_eq!(
            created.get("result").and_then(Value::as_str),
            Some("created")
        );
        assert!(!root.join(".catalog-snapshot-body-read").exists());
        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn run_storage_refuses_untrusted_writable_ancestor() {
        let root = private_root(9004);
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777))
            .expect("test ancestor must become writable for regression");
        let target_root = root.join("state");
        let manifest = "unsafe-ancestor-manifest";
        let run_id = "d".repeat(64);
        let snapshot = b"kind = 'matrix'\n";
        let record = registration_record(manifest, &run_id, snapshot);

        let response = invoke_registration(&target_root, manifest, &run_id, &record, snapshot);
        assert_eq!(
            response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(!target_root.exists());

        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("test ancestor must be private before cleanup");
        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn run_storage_rejects_parent_traversal_before_symlink_normalization() {
        let root = private_root(9008);
        let child = root.join("child");
        std::fs::create_dir(&child).expect("symlink target parent must exist");
        std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o700))
            .expect("symlink target parent must be private");
        let nested = child.join("nested");
        std::fs::create_dir(&nested).expect("symlink target must exist");
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(0o700))
            .expect("symlink target must be private");
        let link = root.join("link");
        std::os::unix::fs::symlink(&nested, &link).expect("test symlink must be created");
        let symlink_cancelled = root.join("link").join("..").join("state");
        let ordinary_parent = root.join("child").join("..").join("ordinary-state");
        let manifest = "parent-traversal-manifest";
        let snapshot = b"kind = 'matrix'\n";

        for (target_root, run_id, escaped_state) in [
            (&symlink_cancelled, "e", child.join("state")),
            (&ordinary_parent, "f", root.join("ordinary-state")),
        ] {
            let run_id = run_id.repeat(64);
            let record = registration_record(manifest, &run_id, snapshot);
            let response = invoke_registration(target_root, manifest, &run_id, &record, snapshot);
            assert_eq!(
                response.get("result").and_then(Value::as_str),
                Some("unavailable")
            );
            assert!(!target_root.exists());
            assert!(!escaped_state.exists());
        }

        std::fs::remove_dir_all(root).expect("private test root must be removed");
    }

    #[test]
    fn prune_run_read_budget_is_aggregate_and_charges_conflict_rereads() {
        let half = MAX_RUN_PRUNE_READ_BYTES / 2;
        let mut exact = RunPruneReadBudget::default();
        assert!(exact.charge(half, 0));
        assert!(exact.charge(0, half));
        assert!(!exact.has_capacity());
        assert!(!exact.charge(1, 0));
        assert_eq!(exact.consumed, MAX_RUN_PRUNE_READ_BYTES);

        let mut rereads = RunPruneReadBudget::default();
        let one_response = 8 * 1024 * 1024 + 16 * 1024 * 1024;
        assert!(rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
        assert!(rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
        assert!(!rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
        assert_eq!(rereads.consumed, one_response * 2);
    }

    fn polled_running(id: &crate::job::JobId) -> JobObservation {
        JobObservation {
            id: id.clone(),
            status: crate::job::JobStatus::Running,
            pgid: Some(4711),
            group_alive: true,
            supervisor_alive: true,
            start_key: None,
            run_id: None,
            run_id_error: None,
            tag: None,
            manifest: None,
            gang: None,
            tenant: false,
            liveness_error: None,
        }
    }

    fn chunk_test_host() -> Host {
        Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 4,
            slots: 4,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    #[tokio::test]
    async fn prune_conflict_repoll_uses_bounded_chunks_and_merges_observations() {
        let host = chunk_test_host();
        let ids: Vec<_> = (0..2 * PRUNE_POLL_CHUNK + 44)
            .map(|_| crate::job::JobId::mint())
            .collect();
        let mut requests = Vec::new();
        let (boot_id, observations) = repoll_prune_members(&host, &ids[0], &ids, |chunk| {
            requests.push(chunk.clone());
            std::future::ready(Ok(crate::job::PollReport {
                boot_id: "boot-a".to_owned(),
                jobs: chunk.iter().map(polled_running).collect(),
            }))
        })
        .await
        .expect("a consistent chunked re-poll must succeed");

        assert_eq!(
            requests.iter().map(Vec::len).collect::<Vec<_>>(),
            [128, 128, 44],
            "the conflict re-poll must chunk like candidate polling"
        );
        assert_eq!(
            requests.concat(),
            ids,
            "every member is polled exactly once"
        );
        assert_eq!(boot_id, "boot-a");
        let observed: Vec<_> = observations.iter().map(|row| row.id.clone()).collect();
        assert_eq!(observed, ids, "chunk observations merge in member order");
        for id in &ids {
            unique_prune_observation(&host, id, &observations)
                .expect("each member keeps exactly one observation");
        }
    }

    #[tokio::test]
    async fn prune_conflict_repoll_rejects_a_boot_identity_change_between_chunks() {
        let host = chunk_test_host();
        let ids: Vec<_> = (0..=PRUNE_POLL_CHUNK)
            .map(|_| crate::job::JobId::mint())
            .collect();
        let mut calls = 0_usize;
        let error = repoll_prune_members(&host, &ids[0], &ids, |chunk| {
            calls += 1;
            let boot_id = if calls == 1 { "boot-a" } else { "boot-b" };
            std::future::ready(Ok(crate::job::PollReport {
                boot_id: boot_id.to_owned(),
                jobs: chunk.iter().map(polled_running).collect(),
            }))
        })
        .await
        .expect_err("a reboot between chunks must not merge observations");
        assert!(
            error.to_string().contains("boot identity"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn prune_conflict_repoll_drops_observations_outside_the_polled_chunk() {
        let host = chunk_test_host();
        let ids: Vec<_> = (0..PRUNE_POLL_CHUNK + 2)
            .map(|_| crate::job::JobId::mint())
            .collect();
        let stray = ids[0].clone();
        let (_, observations) = repoll_prune_members(&host, &ids[0], &ids, |chunk| {
            let mut jobs: Vec<_> = chunk.iter().map(polled_running).collect();
            // A target answering for a job it was not asked about in this
            // request must not manufacture a duplicate for a member.
            if !chunk.contains(&stray) {
                jobs.push(polled_running(&stray));
            }
            std::future::ready(Ok(crate::job::PollReport {
                boot_id: "boot-a".to_owned(),
                jobs,
            }))
        })
        .await
        .expect("a consistent chunked re-poll must succeed");
        unique_prune_observation(&host, &stray, &observations)
            .expect("only the requesting chunk's observation is kept");
    }

    /// A valid run with two held permits pinned to `host` at `revision`, and
    /// an exited observation proving each member quiescent.
    fn releasable_prune_run(host: &Host, revision: u64) -> (RunRecord, Vec<StagedPruneMember>) {
        let options = crate::token::SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: true,
            max_parallel: 2,
            max_tenants: None,
            retention_days: 7,
            log_cap_bytes: 4096,
            env_passthrough: Vec::new(),
        };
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
        let mut record = RunRecord::new(
            RunId::parse("b".repeat(64)).unwrap(),
            "sweep",
            crate::manifest::ManifestKind::Matrix,
            "c".repeat(64),
            1,
            options,
            "d".repeat(64),
            authority,
            vec![
                crate::token::SubmissionCandidateHost::new(
                    &host.name,
                    "edge:22",
                    "machine-a",
                    "/state/a",
                )
                .unwrap(),
            ],
            vec![
                crate::token::SubmissionMember::new("member-0", 0),
                crate::token::SubmissionMember::new("member-1", 1),
            ],
            None,
        )
        .unwrap();
        let mut members = Vec::new();
        for member in ["member-0", "member-1"] {
            let job_id = crate::job::JobId::mint();
            record
                .reserve_member(member, job_id.as_str(), &host.name, 2)
                .unwrap();
            record.mark_submitted(member, job_id.as_str()).unwrap();
            let observation = JobObservation {
                status: crate::job::JobStatus::Exited(0),
                pgid: None,
                group_alive: false,
                supervisor_alive: false,
                run_id: Some(record.run_id.clone()),
                manifest: Some(record.manifest_id.clone()),
                ..polled_running(&job_id)
            };
            members.push((job_id, Ok(observation)));
        }
        record.revision = revision;
        record.validate().unwrap();
        (record, members)
    }

    /// The indexes keep the scans' refusals: a job with two permits, a job
    /// with none, and a permit whose member is missing all stop staging, and
    /// a re-poll that omits or repeats a member fails that member.
    #[test]
    fn prune_staging_still_refuses_missing_and_repeated_evidence() {
        let host = chunk_test_host();
        let stage = |record: &RunRecord, members: &[StagedPruneMember]| {
            stage_prune_batch(
                &host,
                &record.manifest_id,
                &record.run_id,
                "boot-a",
                members,
                record,
            )
            .unwrap()
            .1
            .map(|error| error.to_string())
        };
        let (record, members) = releasable_prune_run(&host, 3);
        assert_eq!(stage(&record, &members), None);

        let mut doubled = record.clone();
        doubled.permits.push(doubled.permits[0].clone());
        let error = stage(&doubled, &members).expect("a doubled permit must stop staging");
        assert!(error.contains("ambiguous"), "{error}");

        let mut stray = members.clone();
        let unknown = crate::job::JobId::mint();
        stray[0].0 = unknown.clone();
        if let Ok(observation) = &mut stray[0].1 {
            observation.id = unknown;
        }
        let error = stage(&record, &stray).expect("a job with no permit must stop staging");
        assert!(error.contains("no exact permit"), "{error}");

        let mut orphan = record.clone();
        orphan
            .members
            .retain(|member| member.id != orphan.permits[0].member_id);
        let error = stage(&orphan, &members).expect("a permit with no member must stop staging");
        assert!(error.contains("does not pin"), "{error}");

        let rows: Vec<JobObservation> = members
            .iter()
            .map(|(_, observation)| observation.clone().unwrap())
            .collect();
        let first = &members[0].0;
        let second = &members[1].0;
        let index = PruneObservations::new(&rows);
        assert_eq!(&index.unique(&host, first).unwrap().id, first);
        let repeated = [rows[0].clone(), rows[0].clone(), rows[1].clone()];
        let error = PruneObservations::new(&repeated)
            .unique(&host, first)
            .unwrap_err();
        assert!(error.to_string().contains("duplicate"), "{error}");
        let omitted = [rows[0].clone()];
        let error = PruneObservations::new(&omitted)
            .unique(&host, second)
            .unwrap_err();
        assert!(error.to_string().contains("omitted"), "{error}");
    }

    #[test]
    fn prune_batch_staging_consumes_one_revision_for_all_released_permits() {
        let host = chunk_test_host();
        let (record, members) = releasable_prune_run(&host, u64::MAX - 1);
        let (next, stopped) = stage_prune_batch(
            &host,
            &record.manifest_id,
            &record.run_id,
            "boot-a",
            &members,
            &record,
        )
        .expect("a record below the ceiling must stage");
        assert!(stopped.is_none(), "unexpected stop: {stopped:?}");
        let next = next.expect("both held permits must be staged");
        assert_eq!(next.revision, u64::MAX, "the batch advances exactly once");
        assert!(
            next.permits
                .iter()
                .all(|permit| permit.state == RunPermitState::Released),
            "every member's release is staged"
        );
        next.validate_update_from(&record)
            .expect("the staged batch is one legal persisted update");

        let (exhausted, members) = releasable_prune_run(&host, u64::MAX);
        let (next, stopped) = stage_prune_batch(
            &host,
            &exhausted.manifest_id,
            &exhausted.run_id,
            "boot-a",
            &members,
            &exhausted,
        )
        .expect("an exhausted record stops staging rather than failing it");
        assert!(next.is_none(), "an exhausted record stages nothing");
        let error = stopped.expect("an exhausted record must be refused");
        assert!(
            error.to_string().contains("exhausted"),
            "unexpected error: {error}"
        );
    }
}
