//! Durable submission record reads and compare-and-swap publication.

use std::fmt::Write as _;

use super::super::{HostContext, JobClient, JobClientError};
use super::{AUTHORITY_DURABILITY_HELPER, AUTHORITY_DURABILITY_MARKER, authority_operation_error};
use crate::inventory::Host;
use crate::job::StateRoot;
use crate::token::{SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner};
use crate::{render, token};
use std::collections::BTreeMap;

impl JobClient<'_> {
    /// Publishes the complete immutable submission record below an authority
    /// claim.
    ///
    /// The token owner is checked again on the target. This keeps a retry from
    /// writing a record into a replaced or differently-owned claim directory.
    /// The record arrives as a bounded stdin frame, is atomically replaced,
    /// fsynced, and has its containing directory entries flushed by the
    /// target's measured Python helper before success is returned. A target
    /// without a fresh `has_python3=yes` probe refuses the write.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordUnavailable`] when the
    /// authority cannot provide the durable publication boundary, and
    /// [`JobClientError::SubmissionRecordProtocol`] for malformed answers.
    pub async fn store_submission_record(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        let identity = authority.token(token)?;
        self.store_submission_record_with_identity(authority, inventory, &identity, owner, record)
            .await
    }

    /// Publishes a submission record using an already persisted token identity.
    ///
    /// This supports coordinated runs whose durable authority stores the
    /// digest identity but deliberately does not retain the caller's raw token.
    /// The identity must still belong to this configured authority namespace.
    ///
    /// # Errors
    ///
    /// Returns the same authority, durability, conflict, and protocol errors
    /// as [`Self::store_submission_record`].
    pub async fn store_submission_record_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        self.store_submission_record_cas_inner(authority, inventory, identity, owner, None, record)
            .await
    }

    /// Atomically replaces a durable submission record if its target-side
    /// digest still matches `expected`.
    ///
    /// The target accepts the record only when `submission.json` still has the
    /// bytes represented by `expected`. A present record is a
    /// compare-and-swap conflict when it differs, so a retry cannot overwrite
    /// a concurrent phase transition. The initial publication boundary uses
    /// an absent expected record through [`Self::store_submission_record`].
    ///
    /// The target serializes the digest check and atomic replacement under a
    /// stable submission lock. A concurrent Existing/Pending caller therefore
    /// cannot both publish `Running` and invoke the same pre-launch hook.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordConflict`] when another
    /// writer advanced the record, [`JobClientError::SubmissionRecordUnavailable`]
    /// when the target cannot provide the durable publication boundary, and
    /// [`JobClientError::SubmissionRecordProtocol`] for malformed answers.
    pub async fn store_submission_record_cas(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
        expected: &SubmissionRecord,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        let identity = authority.token(token)?;
        self.store_submission_record_cas_with_identity(
            authority, inventory, &identity, owner, expected, record,
        )
        .await
    }

    /// Atomically replaces a record by its persisted token identity.
    ///
    /// The raw caller token is not needed because `TokenIdentity` is already
    /// the namespace-scoped, digest-only authority key.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Authority`] for an invalid authority or
    /// identity, [`JobClientError::AuthorityIdentityMismatch`] when the
    /// resolved host does not match the authority's pinned machine identity,
    /// [`JobClientError::TokenAuthorityUnavailable`] when the authority cannot
    /// be reached, [`JobClientError::SubmissionRecordProtocol`] when the
    /// identity belongs to another authority namespace or the helper returns
    /// a malformed answer, [`JobClientError::SubmissionRecordConflict`] when
    /// the stored digest differs from `expected`, and
    /// [`JobClientError::SubmissionRecordUnavailable`] when the target cannot
    /// provide the durable update.
    pub async fn store_submission_record_cas_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        expected: &SubmissionRecord,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        self.store_submission_record_cas_inner(
            authority,
            inventory,
            identity,
            owner,
            Some(expected),
            record,
        )
        .await
    }

    async fn store_submission_record_cas_inner(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        expected: Option<&SubmissionRecord>,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        super::validate_authority_token_identity(authority, identity)?;
        let bytes = record
            .encode()
            .map_err(|error| JobClientError::SubmissionRecordProtocol {
                host: authority.locator.clone(),
                message: error.to_string(),
            })?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        require_record_publication_capability(host, &context)?;
        let stdin = submission_record_stdin_payload(&bytes);
        let expected_digest = expected_record_digest(authority, expected)?;
        let out = match self
            .exec(
                host,
                &context,
                "submission record store",
                &submission_record_store_script(
                    &context.state_root,
                    identity,
                    owner,
                    expected_digest.as_deref(),
                ),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::SubmissionRecordUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_submission_record_store_response(
            &out,
            host,
            expected_digest.as_deref().unwrap_or("absent"),
        )
    }

    /// Reads the durable submission record owned by a token.
    ///
    /// `None` means the claim is valid but its record has not been published;
    /// callers must retain the claim and report reconciliation required. A
    /// malformed record is an error rather than an empty result.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordUnavailable`] when the
    /// authority cannot be read, and [`JobClientError::SubmissionRecordProtocol`]
    /// for an owner mismatch or malformed record.
    pub async fn read_submission_record(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
    ) -> Result<Option<SubmissionRecord>, JobClientError> {
        let identity = authority.token(token)?;
        self.read_submission_record_with_identity(authority, inventory, &identity, owner)
            .await
    }

    /// Reads the durable submission record using a persisted token identity.
    ///
    /// `None` means the claim is valid but its record has not been published;
    /// callers must retain the claim and report reconciliation required. A
    /// malformed record is an error rather than an empty result.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Authority`] for an invalid authority or
    /// identity, [`JobClientError::AuthorityIdentityMismatch`] when the
    /// resolved host does not match the authority's pinned machine identity,
    /// [`JobClientError::TokenAuthorityUnavailable`] when the authority cannot
    /// be reached, [`JobClientError::SubmissionRecordUnavailable`] when the
    /// record cannot be read, and [`JobClientError::SubmissionRecordProtocol`]
    /// when the identity belongs to another namespace or the response is
    /// malformed or owned by another caller.
    pub async fn read_submission_record_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
    ) -> Result<Option<SubmissionRecord>, JobClientError> {
        super::validate_authority_token_identity(authority, identity)?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        let out = match self
            .exec(
                host,
                &context,
                "submission record read",
                &submission_record_read_script(&context.state_root, identity, owner),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::SubmissionRecordUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_submission_record_read_response(&out, host)
    }
}

/// Frames one submission record for target-side persistence.
fn submission_record_stdin_payload(bytes: &[u8]) -> Vec<u8> {
    let mut payload = format!("SPACDECK_SUBMISSION_V1 {}\n", bytes.len()).into_bytes();
    payload.extend_from_slice(bytes);
    payload.extend_from_slice(format!("SPACDECK_SUBMISSION_END {}\n", bytes.len()).as_bytes());
    payload
}

/// Common target checks for the immutable authority owner file.
fn submission_record_owner_checks(
    s: &mut String,
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
) {
    let token_dir = state_root.token_dir(&identity.digest);
    let owner_file = format!("{token_dir}/owner");
    let _ = writeln!(s, "SD_T={}", render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE={}", render::sh_quote(&owner_file));
    let _ = writeln!(
        s,
        "SD_EXPECTED_OWNER={}",
        render::sh_quote(&format!("owner={}", owner.owner))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_PROTOCOL={}",
        render::sh_quote(&format!("protocol={}", identity.protocol))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST_VERSION={}",
        render::sh_quote(&format!("digest_version={}", identity.digest_version))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_NAMESPACE={}",
        render::sh_quote(&format!("namespace={}", identity.namespace))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        render::sh_quote(&format!("digest={}", identity.digest))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DURABILITY={}",
        render::sh_quote(&format!("durability={AUTHORITY_DURABILITY_MARKER}"))
    );
    let _ = writeln!(
        s,
        "sd_unavailable() {{ printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    let _ = writeln!(s, "[ -L \"$SD_T\" ] && sd_unavailable token_symlink || :");
    let _ = writeln!(s, "[ -d \"$SD_T\" ] || sd_unavailable claim_not_published");
    let _ = writeln!(
        s,
        "[ -L \"$SD_OWNER_FILE\" ] && sd_unavailable owner_symlink || :"
    );
    let _ = writeln!(
        s,
        "[ -f \"$SD_OWNER_FILE\" ] || sd_unavailable owner_not_published"
    );
    let _ = writeln!(
        s,
        "SD_OWNER_LINES=$(wc -l <\"$SD_OWNER_FILE\" 2>/dev/null | tr -d '[:space:]') || sd_unavailable owner_read"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_OWNER_LINES\" = 8 ] || sd_unavailable owner_incomplete"
    );
    let _ = writeln!(s, "exec 3<\"$SD_OWNER_FILE\"");
    let _ = writeln!(s, "IFS= read -r SD_OP <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODV <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ONS <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODG <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OO <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OF <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OC <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODU <&3 || sd_unavailable owner_read");
    let _ = writeln!(
        s,
        "SD_OWNER_EXTRA=''; if IFS= read -r SD_OWNER_EXTRA <&3 || [ -n \"$SD_OWNER_EXTRA\" ]; then sd_unavailable owner_extra; fi"
    );
    let _ = writeln!(s, "exec 3<&-");
    let _ = writeln!(
        s,
        "[ \"$SD_OP\" = \"$SD_EXPECTED_PROTOCOL\" ] || sd_unavailable owner_protocol"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODV\" = \"$SD_EXPECTED_DIGEST_VERSION\" ] || sd_unavailable owner_digest_version"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ONS\" = \"$SD_EXPECTED_NAMESPACE\" ] || sd_unavailable owner_namespace"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODG\" = \"$SD_EXPECTED_DIGEST\" ] || sd_unavailable owner_digest"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_OO\" = \"$SD_EXPECTED_OWNER\" ] || sd_unavailable owner_mismatch"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODU\" = \"$SD_EXPECTED_DURABILITY\" ] || sd_unavailable owner_durability"
    );
}

/// Builds the target script that atomically publishes one submission record.
#[allow(
    clippy::too_many_lines,
    reason = "the target record frame and durability checks are one protocol"
)]
fn submission_record_store_script(
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
    expected_digest: Option<&str>,
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    submission_record_owner_checks(&mut s, state_root, identity, owner);
    let record_file = "$SD_T/submission.json";
    let helper = render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let expected_digest = expected_digest.unwrap_or("absent");
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        render::sh_quote(expected_digest)
    );
    let _ = writeln!(s, "SD_FILE={record_file}");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_TMP_OWNED=0");
    let _ = writeln!(s, "SD_LOCK=\"$SD_T/.submission.lock\"");
    let _ = writeln!(s, "SD_LOCK_OWNED=0");
    let _ = writeln!(s, "sd_cleanup() {{");
    let _ = writeln!(s, "  trap - 0 1 2 3 15");
    let _ = writeln!(s, "  if [ \"$SD_TMP_OWNED\" -eq 1 ]; then");
    let _ = writeln!(s, "    SD_TMP_OWNED=0");
    let _ = writeln!(s, "    rm -f \"$SD_TMP\" 2>/dev/null || :");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  if [ \"$SD_LOCK_OWNED\" -eq 1 ]; then");
    let _ = writeln!(s, "    SD_LOCK_OWNED=0");
    let _ = writeln!(s, "    rmdir \"$SD_LOCK\" 2>/dev/null || :");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "sd_fail() {{ printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "sd_cas_mismatch() {{ printf 'result=cas_mismatch\\nexpected=%s\\nactual=%s\\n' \"$SD_EXPECTED_DIGEST\" \"$1\"; exit 0; }}"
    );
    let _ = writeln!(s, "trap 'sd_cleanup' 0");
    let _ = writeln!(s, "trap 'exit 129' 1");
    let _ = writeln!(s, "trap 'exit 130' 2");
    let _ = writeln!(s, "trap 'exit 131' 3");
    let _ = writeln!(s, "trap 'exit 143' 15");
    // The lock is stable across atomic replacement and is never stolen. A
    // killed target-side writer may leave it behind; callers must reconcile
    // that target rather than treating lock age as evidence that the record
    // was not published.
    // A fresh capability probe is required. A target without Python 3 cannot
    // provide file and directory fsync evidence, so it must refuse before the
    // temporary record is created.
    let _ = writeln!(
        s,
        "command -v python3 >/dev/null 2>&1 || sd_fail unsupported_flush"
    );
    let _ = writeln!(
        s,
        "SD_ANCHOR=$(python3 -c {helper} probe \"$SD_T\" 2>/dev/null) || sd_fail flush_probe"
    );
    let _ = writeln!(s, "IFS= read -r SD_HEADER || sd_fail frame_header");
    let _ = writeln!(
        s,
        "case \"$SD_HEADER\" in 'SPACDECK_SUBMISSION_V1 '*) ;; *) sd_fail frame_header ;; esac"
    );
    let _ = writeln!(s, "SD_LEN=${{SD_HEADER#SPACDECK_SUBMISSION_V1 }}");
    let _ = writeln!(
        s,
        "case \"$SD_LEN\" in ''|*[!0-9]*) sd_fail frame_length ;; esac"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_LEN\" -le {} ] 2>/dev/null || sd_fail frame_length",
        token::MAX_SUBMISSION_RECORD_BYTES
    );
    let _ = writeln!(s, "SD_TMP=\"$SD_T/.submission.json.tmp.$$\"");
    let _ = writeln!(
        s,
        "if (set -C; : >\"$SD_TMP\") 2>/dev/null; then SD_TMP_OWNED=1; else sd_fail temp_exists; fi"
    );
    let _ = writeln!(
        s,
        "dd bs=1 count=\"$SD_LEN\" 2>/dev/null >\"$SD_TMP\" || sd_fail frame_body"
    );
    let _ = writeln!(s, "SD_GOT=$(wc -c <\"$SD_TMP\" | tr -d '[:space:]')");
    let _ = writeln!(s, "[ \"$SD_GOT\" = \"$SD_LEN\" ] || sd_fail frame_short");
    let _ = writeln!(s, "IFS= read -r SD_END || sd_fail frame_end");
    let _ = writeln!(
        s,
        "[ \"$SD_END\" = \"SPACDECK_SUBMISSION_END $SD_LEN\" ] || sd_fail frame_end"
    );
    let _ = writeln!(s, "SD_EXTRA=''");
    let _ = writeln!(
        s,
        "if IFS= read -r SD_EXTRA || [ -n \"$SD_EXTRA\" ]; then sd_fail frame_extra; fi"
    );
    let _ = writeln!(s, "SD_TRIES=0");
    let _ = writeln!(s, "while ! mkdir \"$SD_LOCK\" 2>/dev/null; do");
    let _ = writeln!(s, "  SD_TRIES=$((SD_TRIES + 1))");
    let _ = writeln!(s, "  [ \"$SD_TRIES\" -lt 6 ] || sd_fail lock_timeout");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "SD_LOCK_OWNED=1");
    let _ = writeln!(s, "chmod 700 \"$SD_LOCK\" 2>/dev/null || sd_fail lock_mode");
    let _ = writeln!(s, "chmod 600 \"$SD_TMP\" 2>/dev/null || sd_fail temp_mode");
    let _ = writeln!(s, "[ -L \"$SD_FILE\" ] && sd_fail record_symlink || :");
    let _ = writeln!(
        s,
        "[ -e \"$SD_FILE\" ] && [ ! -f \"$SD_FILE\" ] && sd_fail record_type || :"
    );
    let _ = writeln!(s, "if [ -e \"$SD_FILE\" ]; then");
    let _ = writeln!(
        s,
        "  SD_CURRENT_SIZE=$(wc -c <\"$SD_FILE\" 2>/dev/null | tr -d '[:space:]') || sd_fail current_size"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_CURRENT_SIZE\" in ''|*[!0-9]*) sd_fail current_size ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_CURRENT_SIZE\" -le {} ] 2>/dev/null || sd_fail current_size",
        token::MAX_SUBMISSION_RECORD_BYTES
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if [ \"$SD_EXPECTED_DIGEST\" = absent ]; then");
    let _ = writeln!(s, "  [ -e \"$SD_FILE\" ] || :");
    let _ = writeln!(s, "  if [ -e \"$SD_FILE\" ]; then");
    let _ = writeln!(
        s,
        "    SD_CURRENT=$(python3 -c {helper} digest \"$SD_FILE\" 2>/dev/null) || sd_fail current_digest"
    );
    let _ = writeln!(s, "    sd_cas_mismatch \"$SD_CURRENT\"");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "else");
    let _ = writeln!(
        s,
        "  if [ ! -e \"$SD_FILE\" ]; then sd_cas_mismatch absent; fi"
    );
    let _ = writeln!(
        s,
        "  SD_CURRENT=$(python3 -c {helper} digest \"$SD_FILE\" 2>/dev/null) || sd_fail current_digest"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_CURRENT\" in ''|*[!0-9a-f]*) sd_fail current_digest ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"${{#SD_CURRENT}}\" -eq 64 ] || sd_fail current_digest"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_CURRENT\" = \"$SD_EXPECTED_DIGEST\" ] || sd_cas_mismatch \"$SD_CURRENT\""
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(
        s,
        "python3 -c {helper} publish \"$SD_TMP\" \"$SD_FILE\" \"$SD_ANCHOR\" >/dev/null 2>&1 || sd_fail record_durability"
    );
    let _ = writeln!(s, "SD_TMP_OWNED=0");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "printf 'result=stored\\n'");
    s
}

/// Builds the target script that reads one submission record.
fn submission_record_read_script(
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let token_dir = state_root.token_dir(&identity.digest);
    let record_file = format!("{token_dir}/submission.json");
    // Read-only absence is a valid reconciliation result. Once the claim
    // directory exists, however, owner mismatch is an authority failure.
    let _ = writeln!(
        s,
        "SD_T={}; if [ ! -e \"$SD_T\" ]; then printf 'result=absent\\n'; exit 0; fi",
        render::sh_quote(&token_dir)
    );
    submission_record_owner_checks(&mut s, state_root, identity, owner);
    let _ = writeln!(s, "SD_FILE={}", render::sh_quote(&record_file));
    let _ = writeln!(
        s,
        "[ -L \"$SD_FILE\" ] && sd_unavailable record_symlink || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_FILE\" ] || {{ printf 'result=absent\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "[ -f \"$SD_FILE\" ] || sd_unavailable record_type");
    let _ = writeln!(s, "printf 'result=stored\\nrecord='");
    let _ = writeln!(s, "cat \"$SD_FILE\" || sd_unavailable record_read");
    let _ = writeln!(s, "printf '\\n'");
    s
}

/// Refuses durable record publication on a target whose fresh probe did not
/// report `python3`.
fn require_record_publication_capability(
    host: &Host,
    context: &HostContext,
) -> Result<(), JobClientError> {
    if context.capabilities.tools.get("python3") != Some(&true) {
        return Err(JobClientError::SubmissionRecordUnavailable {
            host: host.name.clone(),
            message: "target capability probe did not report has_python3=yes; refusing durable record publication".to_owned(),
        });
    }
    Ok(())
}

/// Digests the record a compare-and-swap expects, if any.
fn expected_record_digest(
    authority: &TokenAuthority,
    expected: Option<&SubmissionRecord>,
) -> Result<Option<String>, JobClientError> {
    Ok(match expected {
        Some(expected) => Some(token::submission_record_digest(
            &expected
                .encode()
                .map_err(|error| JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })?,
        )),
        None => None,
    })
}

fn parse_submission_record_store_response(
    stdout: &str,
    host: &Host,
    expected: &str,
) -> Result<(), JobClientError> {
    let fields = read_submission_record_store_fields(stdout, host)?;
    let Some(result) = fields.get("result").copied() else {
        return Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record store response had no result".to_owned(),
        });
    };
    match result {
        "stored" if fields.len() == 1 => Ok(()),
        "unavailable"
            if fields.len() == 2
                && fields
                    .get("reason")
                    .is_some_and(|reason| !reason.is_empty()) =>
        {
            Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: fields["reason"].to_owned(),
            })
        }
        "cas_mismatch" if fields.len() == 3 => {
            Err(submission_record_cas_mismatch(&fields, host, expected))
        }
        _ => Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record store response was malformed or incomplete".to_owned(),
        }),
    }
}

/// Reads the known, unique `key=value` fields of a record store response.
fn read_submission_record_store_fields<'a>(
    stdout: &'a str,
    host: &Host,
) -> Result<BTreeMap<&'a str, &'a str>, JobClientError> {
    let mut fields = BTreeMap::<&str, &str>::new();
    for line in stdout.lines() {
        let Some((key, value)) = line.split_once('=') else {
            return Err(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "record store response had a malformed line".to_owned(),
            });
        };
        if !matches!(key, "result" | "reason" | "expected" | "actual")
            || fields.insert(key, value).is_some()
        {
            return Err(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "record store response had a duplicate or unknown field".to_owned(),
            });
        }
    }
    Ok(fields)
}

/// The error a `cas_mismatch` answer stands for: a typed conflict when both
/// digests are well formed, otherwise a protocol error.
fn submission_record_cas_mismatch(
    fields: &BTreeMap<&str, &str>,
    host: &Host,
    expected: &str,
) -> JobClientError {
    let Some(found_expected) = fields.get("expected").copied() else {
        return JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record CAS response had no expected digest".to_owned(),
        };
    };
    let Some(actual) = fields.get("actual").copied() else {
        return JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record CAS response had no actual digest".to_owned(),
        };
    };
    if found_expected != expected
        || actual != "absent"
            && (actual.len() != 64 || !actual.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record CAS response carried an invalid digest".to_owned(),
        };
    }
    JobClientError::SubmissionRecordConflict {
        host: host.name.clone(),
        expected: found_expected.to_owned(),
        actual: actual.to_owned(),
    }
}

fn parse_submission_record_read_response(
    stdout: &str,
    host: &Host,
) -> Result<Option<SubmissionRecord>, JobClientError> {
    let mut lines = stdout.lines();
    match lines.next() {
        Some("result=absent") => {
            if lines.next().is_some() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "absent record response carried extra fields".to_owned(),
                });
            }
            Ok(None)
        }
        Some("result=stored") => {
            let Some(record_line) = lines.next() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had no record".to_owned(),
                });
            };
            let Some(encoded) = record_line.strip_prefix("record=") else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had a malformed record field".to_owned(),
                });
            };
            if lines.next().is_some() || encoded.is_empty() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had trailing or empty data".to_owned(),
                });
            }
            SubmissionRecord::decode(encoded.as_bytes())
                .map(Some)
                .map_err(|error| JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: error.to_string(),
                })
        }
        Some("result=unavailable") => {
            let Some(reason) = lines.next().and_then(|line| line.strip_prefix("reason=")) else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "unavailable record response had no reason".to_owned(),
                });
            };
            if lines.next().is_some() || reason.is_empty() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "unavailable record response was malformed".to_owned(),
                });
            }
            Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: reason.to_owned(),
            })
        }
        _ => Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record read response was malformed or incomplete".to_owned(),
        }),
    }
}
