//! Idempotency tokens and durable submission records on the stable authority.

use std::fmt::Write as _;

use crate::inventory::Host;
use crate::job::StateRoot;
use crate::launch;
use crate::token::{AuthorityClaim, SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner};

use super::{HostContext, JobClient, JobClientError};

/// Marker written only after the target has completed the file and directory
/// fsync sequence below. Older authority records used a global `sync`, which
/// is not equivalent proof and must be rejected by new readers.
const AUTHORITY_DURABILITY_MARKER: &str = "python-fsync-v1";

/// Small target-side durability helper. `probe` flushes the nearest existing
/// ancestor without creating anything. `publish` fsyncs the temporary file,
/// atomically replaces the final file, fsyncs the final file, then flushes all
/// directory entries up to the filesystem root. Walking farther than the
/// state-root boundary is intentional: the shell may have created more than
/// one ancestor with `mkdir -p`, and the helper has no safe way to infer which
/// one was already present.
const AUTHORITY_DURABILITY_HELPER: &str = r#"import hashlib,os,sys

def directory_flags():
    return os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)

def sync_directory(path):
    fd = os.open(path, directory_flags())
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def nearest_existing(path):
    path = os.path.abspath(path)
    while not os.path.isdir(path):
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("no existing directory ancestor")
        path = parent
    return path

def sync_ancestors(path, anchor):
    path = os.path.abspath(os.path.dirname(path) or ".")
    anchor = os.path.abspath(anchor)
    while True:
        sync_directory(path)
        if path == anchor:
            return
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("durability anchor is not an ancestor")
        path = parent

if len(sys.argv) < 3:
    raise SystemExit(2)
try:
    mode = sys.argv[1]
    if mode == "probe":
        anchor = nearest_existing(sys.argv[2])
        sync_directory(anchor)
        print(anchor)
    elif mode == "digest" and len(sys.argv) == 3:
        digest = hashlib.sha256()
        digest.update(b"spacedeck/submission-record/v1\0")
        with open(sys.argv[2], "rb") as stream:
            while True:
                chunk = stream.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        print(digest.hexdigest())
    elif mode == "publish" and len(sys.argv) == 5:
        temporary, final, anchor = sys.argv[2:]
        parent = os.path.dirname(final) or "."
        sync_directory(parent)
        fd = os.open(temporary, os.O_WRONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temporary, final)
        fd = os.open(final, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        sync_ancestors(final, anchor)
    else:
        raise OSError("invalid durability helper invocation")
except (OSError, ValueError):
    raise SystemExit(1)
"#;

impl JobClient<'_> {
    /// Claims an idempotency token on one host.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn claim_token(
        &self,
        host: &Host,
        digest: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        validate_legacy_token_inputs(digest, owner)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token claim",
                &launch::claim_token_script(&context.state_root, digest, owner),
                None,
            )
            .await?;
        parse_legacy_token_claim(&out, host)
    }

    /// Reads a token's record on one host without claiming it.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn lookup_token(
        &self,
        host: &Host,
        digest: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        validate_legacy_digest(digest)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token lookup",
                &launch::token_lookup_script(&context.state_root, digest),
                None,
            )
            .await?;
        parse_legacy_token_claim(&out, host)
    }

    /// Claims an idempotency token on the configured stable authority.
    ///
    /// The complete inventory is required even when placement selected one
    /// worker. The authority locator is resolved from that inventory and its
    /// probed machine identity is compared with the pinned value before any
    /// target state is touched. A missing authority never falls back to a
    /// placement host or to a new rendezvous home.
    ///
    /// `fingerprint` binds the token to the effective submission. Reusing a
    /// token with changed content returns [`AuthorityClaim::Conflict`].
    ///
    /// # Errors
    ///
    /// [`JobClientError::TokenAuthorityRequired`] when this client has no
    /// configured authority, [`JobClientError::AuthorityIdentityMismatch`]
    /// when the pinned target was replaced, and
    /// [`JobClientError::TokenAuthorityUnavailable`] when the target cannot
    /// durably publish its record.
    pub async fn claim_configured_token(
        &self,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let authority = self
            .authority
            .as_ref()
            .ok_or(JobClientError::TokenAuthorityRequired)?;
        self.claim_token_with_authority(authority, inventory, token, owner, fingerprint)
            .await
    }

    /// Alias for [`Self::claim_configured_token`].
    ///
    /// # Errors
    ///
    /// Propagates the configured-authority, identity, protocol, and target
    /// durability errors from [`Self::claim_configured_token`].
    pub async fn claim_token_with_configured_authority(
        &self,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        self.claim_configured_token(inventory, token, owner, fingerprint)
            .await
    }

    /// Claims an idempotency token on an explicitly supplied stable authority.
    ///
    /// This is the shared matrix and gang protocol. The authority does not
    /// depend on candidate ordering or on the selected placement host.
    ///
    /// # Errors
    ///
    /// Returns an authority validation or identity error before target state is
    /// touched, and returns a protocol or durability error for an inconclusive
    /// target response.
    pub async fn claim_token_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let identity = authority.token(token)?;
        let owner_record = TokenOwner::new(owner, Some(fingerprint))?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        require_durable_authority_capability(host, &context)?;
        let stdin = authority_token_stdin_payload(&identity, &owner_record);
        let out = match self
            .exec(
                host,
                &context,
                "token authority claim",
                &authority_token_claim_script(&context.state_root, &identity),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                // Even an authentication or reachability failure must not be
                // rehomed opportunistically. Preserve the typed authority
                // outage result so callers cannot mistake it for a new claim.
                return Err(JobClientError::TokenAuthorityUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_authority_claim(&out, &identity, &owner_record, host)
    }

    /// Alias naming the old fleet-wide entry point while retaining the stable
    /// authority semantics.
    ///
    /// # Errors
    ///
    /// Propagates the errors from [`Self::claim_token_with_authority`].
    pub async fn claim_token_fleetwide_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        self.claim_token_with_authority(authority, inventory, token, owner, fingerprint)
            .await
    }

    /// Reads a stable authority claim without changing it.
    ///
    /// # Errors
    ///
    /// Returns an authority validation or identity error before target state is
    /// touched, and returns a protocol or durability error for an inconclusive
    /// target response.
    pub async fn lookup_token_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let identity = authority.token(token)?;
        let owner_record = TokenOwner::new("lookup", Some(fingerprint))?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        let out = match self
            .exec(
                host,
                &context,
                "token authority lookup",
                &authority_token_lookup_script(&context.state_root, &identity),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::TokenAuthorityUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_authority_claim(&out, &identity, &owner_record, host)
    }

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
        validate_authority_token_identity(authority, identity)?;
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
        if context.capabilities.tools.get("python3") != Some(&true) {
            return Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: "target capability probe did not report has_python3=yes; refusing durable record publication".to_owned(),
            });
        }
        let stdin = submission_record_stdin_payload(&bytes);
        let expected_digest = match expected {
            Some(expected) => Some(crate::token::submission_record_digest(
                &expected
                    .encode()
                    .map_err(|error| JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })?,
            )),
            None => None,
        };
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
        validate_authority_token_identity(authority, identity)?;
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

    /// Claims a token on its home host, sweeping the fleet if that host is
    /// unreachable.
    ///
    /// Returns `Won` only when nothing anywhere holds the token. An unreachable
    /// home host is deliberately *not* treated as "no token": that assumption
    /// is precisely how the duplicate this mechanism prevents gets launched.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the home host is unreachable *and*
    /// some other host reports the token held — the caller must not proceed.
    pub async fn claim_token_fleetwide(
        &self,
        hosts: &[Host],
        token: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        use crate::token::{self, TokenClaim};

        let digest = token::digest(token);
        let Some(home) = token::home(token, hosts) else {
            return Ok(TokenClaim::Won);
        };

        match self.claim_token(home, &digest, owner).await {
            Ok(TokenClaim::Pending) => {
                // The winner is mid-claim. Bounded backoff, because the gap
                // between the two `mkdir`s is one round trip at most.
                for _ in 0..5 {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    match self.lookup_token(home, &digest).await {
                        Ok(TokenClaim::Pending) => {}
                        other => return other,
                    }
                }
                Ok(TokenClaim::Pending)
            }
            Ok(claim) => Ok(claim),
            Err(home_error) => {
                // The home host is unreachable. Sweep the rest before deciding:
                // a token claimed earlier, when the fleet looked different, may
                // live elsewhere, and assuming absence launches the duplicate.
                for host in hosts {
                    if host.name == home.name {
                        continue;
                    }
                    if let Ok(TokenClaim::Lost { owner }) = self.lookup_token(host, &digest).await {
                        return Ok(TokenClaim::Lost { owner });
                    }
                }
                Err(home_error)
            }
        }
    }
}

/// Converts a failed authority probe into the explicit outage result used by
/// token callers. The locator is still useful context when the probe itself
/// never produced a host identity.
fn authority_operation_error(error: JobClientError, locator: &str) -> JobClientError {
    match error {
        JobClientError::Transport(error) => JobClientError::TokenAuthorityUnavailable {
            host: locator.to_owned(),
            message: error.to_string(),
        },
        other => other,
    }
}

/// Requires the fresh probe field used by target-side durable publication.
/// Missing means an older probe answer and is refused just like an explicit
/// `has_python3=no`: a caller must re-probe after provisioning instead of
/// silently falling back to global `sync`.
fn require_durable_authority_capability(
    host: &Host,
    context: &HostContext,
) -> Result<(), JobClientError> {
    if context.capabilities.tools.get("python3") == Some(&true) {
        return Ok(());
    }
    Err(JobClientError::TokenAuthorityUnavailable {
        host: host.name.clone(),
        message: "target capability probe did not report has_python3=yes; refusing durable authority mutation".to_owned(),
    })
}

/// Validates a digest-only token identity supplied by a coordinated run.
///
/// Persisted run records intentionally retain the identity rather than the
/// caller's raw token. The namespace must still match the configured authority
/// before any target path is derived.
fn validate_authority_token_identity(
    authority: &TokenAuthority,
    identity: &TokenIdentity,
) -> Result<(), JobClientError> {
    authority.validate()?;
    identity.validate()?;
    if identity.namespace != authority.namespace {
        return Err(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: "token identity belongs to a different authority namespace".to_owned(),
        });
    }
    Ok(())
}

/// Validates the inputs accepted by the compatibility token protocol.
///
/// The authority protocol below frames owner metadata. The legacy helper has a
/// directory-name wire format, so it must reject values that that old format
/// cannot represent safely rather than quietly retaining its path semantics.
fn validate_legacy_token_inputs(digest: &str, owner: &str) -> Result<(), JobClientError> {
    validate_legacy_digest(digest)?;
    validate_legacy_owner(owner)
}

fn validate_legacy_owner(owner: &str) -> Result<(), JobClientError> {
    if owner.is_empty()
        || owner.len() > crate::token::MAX_OWNER_BYTES
        || owner == "."
        || owner == ".."
        || !owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(
            crate::token::AuthorityError::InvalidOwner {
                reason: "legacy token owner is not a single ASCII path component",
            },
        ));
    }
    Ok(())
}

/// Validates the digest/path component accepted by the compatibility helper.
fn validate_legacy_digest(digest: &str) -> Result<(), JobClientError> {
    if digest.is_empty()
        || digest.len() > crate::token::MAX_AUTHORITY_COMPONENT_BYTES
        || digest == "."
        || digest == ".."
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(
            crate::token::AuthorityError::InvalidDigest {
                digest: digest.to_owned(),
            },
        ));
    }
    Ok(())
}

/// Parses the compatibility token response without trusting its owner field.
///
/// The stable authority protocol below has its own complete parser. Legacy
/// responses still reach scheduling callers, so a target supplied owner must
/// satisfy the old path-component grammar before it is returned to any face.
fn parse_legacy_token_claim(
    stdout: &str,
    host: &Host,
) -> Result<crate::token::TokenClaim, JobClientError> {
    use crate::token::TokenClaim;

    let mut result = None;
    let mut owner = None;
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: "legacy token response has a malformed line".to_owned(),
            });
        };
        match key {
            "result" if result.is_none() => result = Some(value),
            "owner" if owner.is_none() => owner = Some(value),
            _ => {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "legacy token response has a duplicate or unknown field".to_owned(),
                });
            }
        }
    }
    let Some(result) = result else {
        return Ok(TokenClaim::Pending);
    };
    match result {
        "won" if owner.is_none() => Ok(TokenClaim::Won),
        "lost" => {
            let Some(owner) = owner else {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "legacy lost response has no owner".to_owned(),
                });
            };
            validate_legacy_owner(owner)?;
            Ok(TokenClaim::Lost {
                owner: owner.to_owned(),
            })
        }
        "pending" | "absent" if owner.is_none() => Ok(TokenClaim::Pending),
        _ => Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "legacy token response has an invalid result or owner".to_owned(),
        }),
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
    let _ = writeln!(s, "SD_T={}", crate::render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE={}", crate::render::sh_quote(&owner_file));
    let _ = writeln!(
        s,
        "SD_EXPECTED_OWNER={}",
        crate::render::sh_quote(&format!("owner={}", owner.owner))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_PROTOCOL={}",
        crate::render::sh_quote(&format!("protocol={}", identity.protocol))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST_VERSION={}",
        crate::render::sh_quote(&format!("digest_version={}", identity.digest_version))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_NAMESPACE={}",
        crate::render::sh_quote(&format!("namespace={}", identity.namespace))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        crate::render::sh_quote(&format!("digest={}", identity.digest))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DURABILITY={}",
        crate::render::sh_quote(&format!("durability={AUTHORITY_DURABILITY_MARKER}"))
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
    let helper = crate::render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let expected_digest = expected_digest.unwrap_or("absent");
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        crate::render::sh_quote(expected_digest)
    );
    let _ = writeln!(s, "SD_FILE={record_file}");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_LOCK=\"$SD_T/.submission.lock\"");
    let _ = writeln!(
        s,
        "sd_fail() {{ rm -f \"$SD_TMP\" 2>/dev/null || :; printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "sd_cas_mismatch() {{ rm -f \"$SD_TMP\" 2>/dev/null || :; printf 'result=cas_mismatch\\nexpected=%s\\nactual=%s\\n' \"$SD_EXPECTED_DIGEST\" \"$1\"; exit 0; }}"
    );
    // The lock is stable across atomic replacement and is never stolen. A
    // killed target-side writer may leave it behind; callers must reconcile
    // that target rather than treating lock age as evidence that the record
    // was not published.
    let _ = writeln!(
        s,
        "trap 'rm -f \"$SD_TMP\" 2>/dev/null || :; rmdir \"$SD_LOCK\" 2>/dev/null || :' 0 1 2 3 15"
    );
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
        crate::token::MAX_SUBMISSION_RECORD_BYTES
    );
    let _ = writeln!(s, "SD_TMP=\"$SD_T/.submission.json.tmp.$$\"");
    let _ = writeln!(
        s,
        "(set -C; : >\"$SD_TMP\") 2>/dev/null || sd_fail temp_exists"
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
        crate::token::MAX_SUBMISSION_RECORD_BYTES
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
        crate::render::sh_quote(&token_dir)
    );
    submission_record_owner_checks(&mut s, state_root, identity, owner);
    let _ = writeln!(s, "SD_FILE={}", crate::render::sh_quote(&record_file));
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

fn parse_submission_record_store_response(
    stdout: &str,
    host: &Host,
    expected: &str,
) -> Result<(), JobClientError> {
    let mut fields = std::collections::BTreeMap::<&str, &str>::new();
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
            let Some(found_expected) = fields.get("expected").copied() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response had no expected digest".to_owned(),
                });
            };
            let Some(actual) = fields.get("actual").copied() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response had no actual digest".to_owned(),
                });
            };
            if found_expected != expected
                || actual != "absent"
                    && (actual.len() != 64 || !actual.bytes().all(|byte| byte.is_ascii_hexdigit()))
            {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response carried an invalid digest".to_owned(),
                });
            }
            Err(JobClientError::SubmissionRecordConflict {
                host: host.name.clone(),
                expected: found_expected.to_owned(),
                actual: actual.to_owned(),
            })
        }
        _ => Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record store response was malformed or incomplete".to_owned(),
        }),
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

/// Builds the framed authority request carried on stdin.
fn authority_token_stdin_payload(identity: &TokenIdentity, owner: &TokenOwner) -> Vec<u8> {
    let fingerprint = owner.fingerprint.as_deref().unwrap_or_default();
    let created_at_ms = owner
        .created_at_ms
        .map_or(String::new(), |value| value.to_string());
    format!(
        "SPACDECK_TOKEN_V3\nprotocol={}\ndigest_version={}\nnamespace={}\ndigest={}\nowner={}\nfingerprint={}\ncreated_at_ms={}\nSPACDECK_TOKEN_END\n",
        identity.protocol,
        identity.digest_version,
        identity.namespace,
        identity.digest,
        owner.owner,
        fingerprint,
        created_at_ms,
    )
    .into_bytes()
}

/// Generates the target-side token claim or lookup script.
// The shell protocol is intentionally emitted in one place so claim and lookup
// share every validation and publication guard; splitting it would risk the
// two modes accepting different record shapes.
#[allow(
    clippy::too_many_lines,
    reason = "claim and lookup must share one target-side validation/publication protocol"
)]
fn authority_token_script(state_root: &StateRoot, identity: &TokenIdentity, claim: bool) -> String {
    let mut s = String::new();
    let helper = crate::render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let token_dir = state_root.token_dir(&identity.digest);
    let token_parent = format!("{}/tokens", state_root.path());
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_TROOT={}", crate::render::sh_quote(&token_parent));
    let _ = writeln!(s, "SD_T={}", crate::render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE=\"$SD_T/owner\"");
    let _ = writeln!(s, "SD_IN_OWNER=''");
    let _ = writeln!(s, "SD_IN_FP=''");
    let _ = writeln!(s, "SD_IN_CREATED_AT=''");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_CLAIM={}", usize::from(claim));
    let _ = writeln!(
        s,
        "SD_PROTOCOL={}",
        crate::render::sh_quote(&identity.protocol)
    );
    let _ = writeln!(
        s,
        "SD_DIGEST_VERSION={}",
        crate::render::sh_quote(&identity.digest_version)
    );
    let _ = writeln!(
        s,
        "SD_NAMESPACE={}",
        crate::render::sh_quote(&identity.namespace)
    );
    let _ = writeln!(s, "SD_DIGEST={}", crate::render::sh_quote(&identity.digest));
    let _ = writeln!(
        s,
        "sd_base() {{ printf 'protocol=%s\\ndigest_version=%s\\nnamespace=%s\\ndigest=%s\\n' \"$SD_PROTOCOL\" \"$SD_DIGEST_VERSION\" \"$SD_NAMESPACE\" \"$SD_DIGEST\"; }}"
    );
    let _ = writeln!(
        s,
        "sd_fail() {{ sd_base; printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    if claim {
        // A target that cannot run the measured file and directory fsync
        // helper must refuse a new claim before creating its token directory.
        // Existing records are still read below, where the durability marker
        // is checked. Lookup remains read-only and does not need Python.
        let _ = writeln!(
            s,
            "command -v python3 >/dev/null 2>&1 || sd_fail unsupported_flush"
        );
        let _ = writeln!(
            s,
            "SD_ANCHOR=$(python3 -c {helper} probe \"$SD_TROOT\" 2>/dev/null) || sd_fail flush_probe"
        );
    }
    let _ = writeln!(s, "sd_validate_owner() {{");
    let _ = writeln!(s, "  case \"$1\" in owner-v1.*.*) ;; *) return 1 ;; esac");
    let _ = writeln!(s, "  SD_OR=${{1#owner-v1.}}");
    let _ = writeln!(s, "  SD_OL=${{SD_OR%%.*}}");
    let _ = writeln!(s, "  SD_OP=${{SD_OR#*.}}");
    let _ = writeln!(s, "  [ \"$SD_OP\" != \"$SD_OR\" ] || return 1");
    let _ = writeln!(s, "  case \"$SD_OL\" in ''|*[!0-9]*) return 1 ;; esac");
    let _ = writeln!(s, "  [ \"$SD_OL\" -gt 0 ] 2>/dev/null || return 1");
    let _ = writeln!(
        s,
        "  [ \"$SD_OL\" -le {} ] 2>/dev/null || return 1",
        crate::token::MAX_OWNER_BYTES
    );
    let _ = writeln!(
        s,
        "  case \"$SD_OP\" in ''|*[!A-Za-z0-9_-]*) return 1 ;; esac"
    );
    let _ = writeln!(
        s,
        "  SD_OP_LEN=$(printf '%s' \"$SD_OP\" | wc -c | tr -d '[:space:]')"
    );
    let _ = writeln!(s, "  SD_REM=$((SD_OL % 3))");
    let _ = writeln!(s, "  case \"$SD_REM\" in");
    let _ = writeln!(s, "    0) SD_EXPECTED=$((SD_OL / 3 * 4)) ;;");
    let _ = writeln!(s, "    1) SD_EXPECTED=$((SD_OL / 3 * 4 + 2)) ;;");
    let _ = writeln!(s, "    2) SD_EXPECTED=$((SD_OL / 3 * 4 + 3)) ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  [ \"$SD_OP_LEN\" = \"$SD_EXPECTED\" ] || return 1");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_validate_fp() {{");
    let _ = writeln!(s, "  [ \"${{#1}}\" -eq 64 ] 2>/dev/null || return 1");
    let _ = writeln!(s, "  case \"$1\" in *[!A-Fa-f0-9]*|'') return 1 ;; esac");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "sd_publish() {{ SD_TMP=\"$SD_OWNER_FILE.tmp.$$\"; (set -C; : >\"$SD_TMP\") 2>/dev/null || return 1; {{ printf 'protocol=%s\\n' \"$SD_PROTOCOL\"; printf 'digest_version=%s\\n' \"$SD_DIGEST_VERSION\"; printf 'namespace=%s\\n' \"$SD_NAMESPACE\"; printf 'digest=%s\\n' \"$SD_DIGEST\"; printf 'owner=%s\\n' \"$SD_IN_OWNER\"; printf 'fingerprint=%s\\n' \"$SD_IN_FP\"; printf 'created_at_ms=%s\\n' \"$SD_RC\"; printf 'durability=%s\\n' {marker}; }} >\"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; return 1; }}; chmod 600 \"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; return 1; }}; python3 -c {helper} publish \"$SD_TMP\" \"$SD_OWNER_FILE\" \"$SD_ANCHOR\" >/dev/null 2>&1 || return 1; SD_TMP=''; }}",
        marker = crate::render::sh_quote(AUTHORITY_DURABILITY_MARKER),
    );
    if claim {
        let _ = writeln!(
            s,
            "[ -L \"$SD_TROOT\" ] && sd_fail token_parent_symlink || :"
        );
        let _ = writeln!(
            s,
            "[ -e \"$SD_TROOT\" ] && [ ! -d \"$SD_TROOT\" ] && sd_fail token_parent_type || :"
        );
        let _ = writeln!(
            s,
            "mkdir -p \"$SD_TROOT\" 2>/dev/null || sd_fail token_parent_unavailable"
        );
        let _ = writeln!(
            s,
            "chmod 700 \"$SD_TROOT\" 2>/dev/null || sd_fail token_parent_mode"
        );
    } else {
        let _ = writeln!(
            s,
            "if [ ! -e \"$SD_TROOT\" ]; then sd_base; printf 'result=absent\\n'; exit 0; fi"
        );
        let _ = writeln!(
            s,
            "[ -L \"$SD_TROOT\" ] && sd_fail token_parent_symlink || :"
        );
        let _ = writeln!(s, "[ -d \"$SD_TROOT\" ] || sd_fail token_parent_type");
    }
    let _ = writeln!(s, "[ -L \"$SD_T\" ] && sd_fail token_symlink || :");

    if claim {
        let _ = writeln!(s, "IFS= read -r SD_HEADER || sd_fail request_header");
        let _ = writeln!(s, "IFS= read -r SD_P || sd_fail request_protocol");
        let _ = writeln!(s, "IFS= read -r SD_DV || sd_fail request_digest");
        let _ = writeln!(s, "IFS= read -r SD_NS || sd_fail request_namespace");
        let _ = writeln!(s, "IFS= read -r SD_DG || sd_fail request_identity");
        let _ = writeln!(s, "IFS= read -r SD_OWNER_LINE || sd_fail request_owner");
        let _ = writeln!(s, "IFS= read -r SD_FP_LINE || sd_fail request_fingerprint");
        let _ = writeln!(
            s,
            "IFS= read -r SD_CREATED_LINE || sd_fail request_created_at"
        );
        let _ = writeln!(s, "IFS= read -r SD_END || sd_fail request_end");
        let _ = writeln!(
            s,
            "[ \"$SD_HEADER\" = SPACDECK_TOKEN_V3 ] || sd_fail request_header"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_P\" = protocol=$SD_PROTOCOL ] || sd_fail request_protocol"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_DV\" = digest_version=$SD_DIGEST_VERSION ] || sd_fail request_digest"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_NS\" = namespace=$SD_NAMESPACE ] || sd_fail request_namespace"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_DG\" = digest=$SD_DIGEST ] || sd_fail request_identity"
        );
        let _ = writeln!(
            s,
            "case \"$SD_OWNER_LINE\" in owner=*) SD_IN_OWNER=${{SD_OWNER_LINE#owner=}} ;; *) sd_fail request_owner ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_FP_LINE\" in fingerprint=*) SD_IN_FP=${{SD_FP_LINE#fingerprint=}} ;; *) sd_fail request_fingerprint ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_CREATED_LINE\" in created_at_ms=*) SD_IN_CREATED_AT=${{SD_CREATED_LINE#created_at_ms=}} ;; *) sd_fail request_created_at ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_IN_CREATED_AT\" in '' ) ;; *[!0-9]*) sd_fail request_created_at ;; esac"
        );
        let _ = writeln!(
            s,
            "[ -z \"$SD_IN_CREATED_AT\" ] || ( [ \"$SD_IN_CREATED_AT\" -gt 0 ] 2>/dev/null && [ \"$SD_IN_CREATED_AT\" -le {} ] 2>/dev/null ) || sd_fail request_created_at",
            crate::token::MAX_ULID_TIMESTAMP_MS
        );
        let _ = writeln!(
            s,
            "[ \"$SD_END\" = SPACDECK_TOKEN_END ] || sd_fail request_end"
        );
        let _ = writeln!(
            s,
            "if IFS= read -r SD_EXTRA; then sd_fail request_extra; fi"
        );
        let _ = writeln!(
            s,
            "sd_validate_owner \"$SD_IN_OWNER\" || sd_fail owner_frame"
        );
        let _ = writeln!(s, "sd_validate_fp \"$SD_IN_FP\" || sd_fail fingerprint");
    }

    // Existing records are parsed as eight fixed lines. A duplicate or an extra
    // field therefore fails the identity checks instead of being silently
    // ignored by a first-match parser.
    let _ = writeln!(s, "if [ -e \"$SD_T\" ]; then");
    let _ = writeln!(s, "  [ -d \"$SD_T\" ] || sd_fail token_type");
    if claim {
        let _ = writeln!(s, "  chmod 700 \"$SD_T\" 2>/dev/null || sd_fail token_mode");
    }
    let _ = writeln!(
        s,
        "  [ -L \"$SD_OWNER_FILE\" ] && sd_fail owner_symlink || :"
    );
    let _ = writeln!(
        s,
        "  [ -e \"$SD_OWNER_FILE\" ] || {{ sd_base; printf 'result=pending\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "  [ -f \"$SD_OWNER_FILE\" ] || sd_fail owner_type");
    if claim {
        let _ = writeln!(
            s,
            "  chmod 600 \"$SD_OWNER_FILE\" 2>/dev/null || sd_fail owner_mode"
        );
    }
    let _ = writeln!(
        s,
        "  SD_LINES=$(wc -l <\"$SD_OWNER_FILE\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(s, "  [ \"$SD_LINES\" = 8 ] || sd_fail owner_incomplete");
    let _ = writeln!(s, "  exec 3<\"$SD_OWNER_FILE\"");
    let _ = writeln!(s, "  IFS= read -r SD_RP <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDV <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RNS <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDG <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RO <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RF <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RC <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDU <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  exec 3<&-");
    let _ = writeln!(
        s,
        "  [ \"$SD_RP\" = protocol=$SD_PROTOCOL ] || sd_fail owner_protocol"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDV\" = digest_version=$SD_DIGEST_VERSION ] || sd_fail owner_digest"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RNS\" = namespace=$SD_NAMESPACE ] || sd_fail owner_namespace"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDG\" = digest=$SD_DIGEST ] || sd_fail owner_identity"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RO\" in owner=*) SD_RO=${{SD_RO#owner=}} ;; *) sd_fail owner_owner ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RF\" in fingerprint=*) SD_RF=${{SD_RF#fingerprint=}} ;; *) sd_fail owner_fingerprint ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RC\" in created_at_ms=*) SD_RC=${{SD_RC#created_at_ms=}} ;; *) sd_fail owner_created_at ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RC\" in ''|*[!0-9]*) sd_fail owner_created_at ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RC\" -gt 0 ] 2>/dev/null && [ \"$SD_RC\" -le {} ] 2>/dev/null || sd_fail owner_created_at",
        crate::token::MAX_ULID_TIMESTAMP_MS
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDU\" = durability={AUTHORITY_DURABILITY_MARKER} ] || sd_fail owner_durability"
    );
    let _ = writeln!(s, "  sd_validate_owner \"$SD_RO\" || sd_fail owner_frame");
    let _ = writeln!(
        s,
        "  sd_validate_fp \"$SD_RF\" || sd_fail owner_fingerprint"
    );
    let _ = writeln!(s, "  sd_base");
    let _ = writeln!(
        s,
        "  if [ \"$SD_CLAIM\" -eq 1 ] && [ \"$SD_RO\" = \"$SD_IN_OWNER\" ] && [ \"$SD_RF\" = \"$SD_IN_FP\" ]; then"
    );
    let _ = writeln!(
        s,
        "    printf 'result=existing\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  elif [ \"$SD_CLAIM\" -eq 1 ]; then");
    let _ = writeln!(
        s,
        "    printf 'result=conflict\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    printf 'result=existing\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    if claim {
        let _ = writeln!(
            s,
            "mkdir \"$SD_T\" 2>/dev/null || {{ [ -d \"$SD_T\" ] && {{ sd_base; printf 'result=pending\\n'; exit 0; }} || sd_fail token_claim; }}"
        );
        let _ = writeln!(s, "chmod 700 \"$SD_T\" 2>/dev/null || sd_fail token_mode");
        // `%N` is a GNU extension and is absent on the BSD targets this
        // client supports. A real seconds value with zero millisecond digits
        // still preserves the true claim time and keeps the wire portable.
        let _ = writeln!(s, "SD_RC=$(date +%s 2>/dev/null)000 || sd_fail token_clock");
        let _ = writeln!(
            s,
            "case \"$SD_RC\" in ''|*[!0-9]*) sd_fail token_clock ;; esac"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_RC\" -gt 0 ] 2>/dev/null && [ \"$SD_RC\" -le {} ] 2>/dev/null || sd_fail token_clock",
            crate::token::MAX_ULID_TIMESTAMP_MS
        );
        let _ = writeln!(s, "sd_publish || sd_fail owner_publish");
        let _ = writeln!(
            s,
            "sd_base; printf 'result=won\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_IN_OWNER\" \"$SD_IN_FP\" \"$SD_RC\""
        );
    } else {
        let _ = writeln!(s, "sd_base; printf 'result=absent\\n'");
    }
    s
}

fn authority_token_claim_script(state_root: &StateRoot, identity: &TokenIdentity) -> String {
    authority_token_script(state_root, identity, true)
}

fn authority_token_lookup_script(state_root: &StateRoot, identity: &TokenIdentity) -> String {
    authority_token_script(state_root, identity, false)
}

/// Parses a complete, versioned authority response.
// Keep the field grammar and result-state checks together: a parser split by
// result would make duplicate/unknown fields easy to handle inconsistently.
#[allow(
    clippy::too_many_lines,
    reason = "field grammar and result-state checks must remain one strict parser"
)]
fn parse_authority_claim(
    stdout: &str,
    identity: &TokenIdentity,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    let mut fields = std::collections::BTreeMap::<&str, &str>::new();
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: "a response line has no field separator".to_owned(),
            });
        };
        if !matches!(
            key,
            "protocol"
                | "digest_version"
                | "namespace"
                | "digest"
                | "result"
                | "owner"
                | "fingerprint"
                | "created_at_ms"
                | "reason"
        ) {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("unknown response field {key:?}"),
            });
        }
        if fields.insert(key, value).is_some() {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("duplicate response field {key:?}"),
            });
        }
    }
    let required = |key: &'static str| {
        fields
            .get(key)
            .copied()
            .ok_or_else(|| JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("response is missing {key:?}"),
            })
    };
    if required("protocol")? != identity.protocol
        || required("digest_version")? != identity.digest_version
        || required("namespace")? != identity.namespace
        || required("digest")? != identity.digest
    {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "response identity does not match the requested authority token".to_owned(),
        });
    }
    let result = required("result")?;
    let fields_exact = |keys: &[&str]| {
        fields.len() == keys.len() && keys.iter().all(|key| fields.contains_key(key))
    };
    match result {
        "pending" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "pending response has an unexpected field".to_owned(),
                });
            }
            Ok(AuthorityClaim::Pending)
        }
        "absent" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "absent response has an unexpected field".to_owned(),
                });
            }
            Ok(AuthorityClaim::Absent)
        }
        "unavailable" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
                "reason",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "unavailable response has an unexpected field".to_owned(),
                });
            }
            let reason = required("reason")?;
            if reason.is_empty() {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "unavailable response has an empty reason".to_owned(),
                });
            }
            Err(JobClientError::TokenAuthorityUnavailable {
                host: host.name.clone(),
                message: reason.to_owned(),
            })
        }
        "won" | "existing" | "conflict" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
                "owner",
                "fingerprint",
                "created_at_ms",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "owner response has an unexpected field".to_owned(),
                });
            }
            let owner = required("owner")?;
            let fingerprint = required("fingerprint")?;
            let created_at_ms = required("created_at_ms")?.parse::<u64>().map_err(|_| {
                JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "owner response creation time is invalid".to_owned(),
                }
            })?;
            let record = TokenOwner::from_frame_at(owner, Some(fingerprint), Some(created_at_ms))
                .map_err(|error| JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: error.to_string(),
            })?;
            match result {
                "won" => {
                    if record.owner != requested.owner
                        || record.fingerprint != requested.fingerprint
                    {
                        return Err(JobClientError::TokenProtocol {
                            host: host.name.clone(),
                            message: "won response owner does not match the request".to_owned(),
                        });
                    }
                    Ok(AuthorityClaim::Won(record))
                }
                "existing" => Ok(AuthorityClaim::for_existing(
                    record,
                    requested.fingerprint.as_deref().unwrap_or_default(),
                )),
                "conflict" => {
                    let classified = AuthorityClaim::for_existing(
                        record,
                        requested.fingerprint.as_deref().unwrap_or_default(),
                    );
                    if matches!(&classified, AuthorityClaim::Existing(_)) {
                        return Err(JobClientError::TokenProtocol {
                            host: host.name.clone(),
                            message: "conflict response owner matches the request".to_owned(),
                        });
                    }
                    Ok(classified)
                }
                other => Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: format!("unknown owner result {other:?}"),
                }),
            }
        }
        other => Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: format!("unknown result {other:?}"),
        }),
    }
}
