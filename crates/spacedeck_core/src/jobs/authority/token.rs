//! Stable and compatibility token claim operations.

use std::fmt::Write as _;

use super::super::{HostContext, JobClient, JobClientError};
use super::{AUTHORITY_DURABILITY_HELPER, AUTHORITY_DURABILITY_MARKER};
use crate::inventory::Host;
use crate::job::StateRoot;
use crate::token::{
    AuthorityClaim, AuthorityError, TokenAuthority, TokenClaim, TokenIdentity, TokenOwner,
};
use crate::{launch, render, token};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time;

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
    ) -> Result<TokenClaim, JobClientError> {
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
    ) -> Result<TokenClaim, JobClientError> {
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
        let owner_record = TokenOwner::try_new(owner, Some(fingerprint))?;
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
        let owner_record = TokenOwner::try_new("lookup", Some(fingerprint))?;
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
}

impl JobClient<'_> {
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
    ) -> Result<TokenClaim, JobClientError> {
        use crate::token;
        use crate::token::TokenClaim;

        let digest = token::digest(token);
        let Some(home) = token::home(token, hosts) else {
            return Ok(TokenClaim::Won);
        };

        match self.claim_token(home, &digest, owner).await {
            Ok(TokenClaim::Pending) => self.await_pending_token(home, &digest).await,
            Ok(claim) => Ok(claim),
            Err(home_error) => {
                self.sweep_for_token_holder(hosts, home, &digest, home_error)
                    .await
            }
        }
    }

    /// Rereads a token whose winner is mid-claim until it settles or the
    /// bounded backoff ends.
    async fn await_pending_token(
        &self,
        home: &Host,
        digest: &str,
    ) -> Result<TokenClaim, JobClientError> {
        // The winner is mid-claim. Bounded backoff, because the gap
        // between the two `mkdir`s is one round trip at most.
        for _ in 0..5 {
            time::sleep(Duration::from_millis(200)).await;
            match self.lookup_token(home, digest).await {
                Ok(TokenClaim::Pending) => {}
                other => return other,
            }
        }
        Ok(TokenClaim::Pending)
    }

    /// Looks for the token on every host but the unreachable home before
    /// returning the home host's error.
    async fn sweep_for_token_holder(
        &self,
        hosts: &[Host],
        home: &Host,
        digest: &str,
        home_error: JobClientError,
    ) -> Result<TokenClaim, JobClientError> {
        // The home host is unreachable. Sweep the rest before deciding:
        // a token claimed earlier, when the fleet looked different, may
        // live elsewhere, and assuming absence launches the duplicate.
        for host in hosts {
            if host.name == home.name {
                continue;
            }
            if let Ok(TokenClaim::Lost { owner }) = self.lookup_token(host, digest).await {
                return Ok(TokenClaim::Lost { owner });
            }
        }
        Err(home_error)
    }
}

/// Converts a failed authority probe into the explicit outage result used by
/// token callers. The locator is still useful context when the probe itself
/// never produced a host identity.
pub(super) fn authority_operation_error(error: JobClientError, locator: &str) -> JobClientError {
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
pub(super) fn validate_authority_token_identity(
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
        || owner.len() > token::MAX_OWNER_BYTES
        || owner == "."
        || owner == ".."
        || !owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(AuthorityError::InvalidOwner {
            reason: "legacy token owner is not a single ASCII path component",
        }));
    }
    Ok(())
}

/// Validates the digest/path component accepted by the compatibility helper.
fn validate_legacy_digest(digest: &str) -> Result<(), JobClientError> {
    if digest.is_empty()
        || digest.len() > token::MAX_AUTHORITY_COMPONENT_BYTES
        || digest == "."
        || digest == ".."
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(AuthorityError::InvalidDigest {
            digest: digest.to_owned(),
        }));
    }
    Ok(())
}

/// Parses the compatibility token response without trusting its owner field.
///
/// The stable authority protocol below has its own complete parser. Legacy
/// responses still reach scheduling callers, so a target supplied owner must
/// satisfy the old path-component grammar before it is returned to any face.
fn parse_legacy_token_claim(stdout: &str, host: &Host) -> Result<TokenClaim, JobClientError> {
    let (result, owner) = read_legacy_token_fields(stdout, host)?;
    let Some(result) = result else {
        return Ok(TokenClaim::Pending);
    };
    legacy_token_claim(result, owner, host)
}

/// Reads the single `result` and `owner` fields of a compatibility token
/// response, refusing malformed, duplicate, and unknown lines.
fn read_legacy_token_fields<'a>(
    stdout: &'a str,
    host: &Host,
) -> Result<(Option<&'a str>, Option<&'a str>), JobClientError> {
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
    Ok((result, owner))
}

/// Maps a compatibility token `result` and its optional owner to a claim.
fn legacy_token_claim(
    result: &str,
    owner: Option<&str>,
    host: &Host,
) -> Result<TokenClaim, JobClientError> {
    use crate::token::TokenClaim;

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

/// Selects whether the target-side token script claims or only looks up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TokenScriptMode {
    /// Create the token record when it is absent.
    Claim,
    /// Read an existing token record without writing.
    Lookup,
}

/// Generates the target-side token claim or lookup script.
// The shell protocol is intentionally emitted in one place so claim and lookup
// share every validation and publication guard; splitting it would risk the
// two modes accepting different record shapes.
#[allow(
    clippy::too_many_lines,
    reason = "claim and lookup must share one target-side validation/publication protocol"
)]
fn authority_token_script(
    state_root: &StateRoot,
    identity: &TokenIdentity,
    mode: TokenScriptMode,
) -> String {
    let claim = matches!(mode, TokenScriptMode::Claim);
    let mut s = String::new();
    let helper = render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let token_dir = state_root.token_dir(&identity.digest);
    let token_parent = format!("{}/tokens", state_root.path());
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_TROOT={}", render::sh_quote(&token_parent));
    let _ = writeln!(s, "SD_T={}", render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE=\"$SD_T/owner\"");
    let _ = writeln!(s, "SD_IN_OWNER=''");
    let _ = writeln!(s, "SD_IN_FP=''");
    let _ = writeln!(s, "SD_IN_CREATED_AT=''");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_CLAIM={}", usize::from(claim));
    let _ = writeln!(s, "SD_PROTOCOL={}", render::sh_quote(&identity.protocol));
    let _ = writeln!(
        s,
        "SD_DIGEST_VERSION={}",
        render::sh_quote(&identity.digest_version)
    );
    let _ = writeln!(s, "SD_NAMESPACE={}", render::sh_quote(&identity.namespace));
    let _ = writeln!(s, "SD_DIGEST={}", render::sh_quote(&identity.digest));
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
        token::MAX_OWNER_BYTES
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
        marker = render::sh_quote(AUTHORITY_DURABILITY_MARKER),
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
            token::MAX_ULID_TIMESTAMP_MS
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
        token::MAX_ULID_TIMESTAMP_MS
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
            token::MAX_ULID_TIMESTAMP_MS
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
    authority_token_script(state_root, identity, TokenScriptMode::Claim)
}

fn authority_token_lookup_script(state_root: &StateRoot, identity: &TokenIdentity) -> String {
    authority_token_script(state_root, identity, TokenScriptMode::Lookup)
}

/// Parses a complete, versioned authority response.
// Keep the field grammar and result-state checks together: a parser split by
// result would make duplicate/unknown fields easy to handle inconsistently.
fn parse_authority_claim(
    stdout: &str,
    identity: &TokenIdentity,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    let fields = read_authority_claim_fields(stdout, host)?;
    verify_authority_claim_identity(&fields, identity, host)?;
    let result = authority_claim_field(&fields, "result", host)?;
    match result {
        "pending" | "absent" => parse_ownerless_authority_claim(result, &fields, host),
        "unavailable" => parse_unavailable_authority_claim(&fields, host),
        "won" | "existing" | "conflict" => {
            parse_owned_authority_claim(result, &fields, requested, host)
        }
        other => Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: format!("unknown result {other:?}"),
        }),
    }
}

/// Reads the response fields, rejecting malformed, unknown, and duplicate keys.
fn read_authority_claim_fields<'a>(
    stdout: &'a str,
    host: &Host,
) -> Result<BTreeMap<&'a str, &'a str>, JobClientError> {
    let mut fields = BTreeMap::<&str, &str>::new();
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
    Ok(fields)
}

/// Reads a mandatory field with the protocol's missing-field diagnostic.
fn authority_claim_field<'a>(
    fields: &BTreeMap<&str, &'a str>,
    key: &str,
    host: &Host,
) -> Result<&'a str, JobClientError> {
    fields
        .get(key)
        .copied()
        .ok_or_else(|| JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: format!("response is missing {key:?}"),
        })
}

/// Verifies the echoed token identity in protocol field order.
fn verify_authority_claim_identity(
    fields: &BTreeMap<&str, &str>,
    identity: &TokenIdentity,
    host: &Host,
) -> Result<(), JobClientError> {
    for (key, expected) in [
        ("protocol", identity.protocol.as_str()),
        ("digest_version", identity.digest_version.as_str()),
        ("namespace", identity.namespace.as_str()),
        ("digest", identity.digest.as_str()),
    ] {
        if authority_claim_field(fields, key, host)? != expected {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: "response identity does not match the requested authority token"
                    .to_owned(),
            });
        }
    }
    Ok(())
}

/// Checks that the response contains exactly the fields allowed for an outcome.
fn authority_claim_fields_exact(fields: &BTreeMap<&str, &str>, keys: &[&str]) -> bool {
    fields.len() == keys.len() && keys.iter().all(|key| fields.contains_key(key))
}

/// Parses a pending or absent response, which carries only the token identity.
fn parse_ownerless_authority_claim(
    result: &str,
    fields: &BTreeMap<&str, &str>,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    if !authority_claim_fields_exact(
        fields,
        &[
            "protocol",
            "digest_version",
            "namespace",
            "digest",
            "result",
        ],
    ) {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: format!("{result} response has an unexpected field"),
        });
    }
    if result == "pending" {
        Ok(AuthorityClaim::Pending)
    } else {
        Ok(AuthorityClaim::Absent)
    }
}

/// Validates and propagates an unavailable response from the authority.
fn parse_unavailable_authority_claim(
    fields: &BTreeMap<&str, &str>,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    if !authority_claim_fields_exact(
        fields,
        &[
            "protocol",
            "digest_version",
            "namespace",
            "digest",
            "result",
            "reason",
        ],
    ) {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "unavailable response has an unexpected field".to_owned(),
        });
    }
    authority_claim_field(fields, "reason", host)
        .and_then(|reason| Err(authority_unavailable_error(reason, host)))
}

/// Maps a nonempty refusal reason to the typed authority error.
fn authority_unavailable_error(reason: &str, host: &Host) -> JobClientError {
    if reason.is_empty() {
        return JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "unavailable response has an empty reason".to_owned(),
        };
    }
    JobClientError::TokenAuthorityUnavailable {
        host: host.name.clone(),
        message: reason.to_owned(),
    }
}

/// Decodes an owned response and verifies that its outcome agrees with the request.
fn parse_owned_authority_claim(
    result: &str,
    fields: &BTreeMap<&str, &str>,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    let record = parse_authority_claim_owner(fields, host)?;
    classify_authority_claim_owner(result, record, requested, host)
}

/// Decodes the persisted owner and its fingerprint and creation time.
fn parse_authority_claim_owner(
    fields: &BTreeMap<&str, &str>,
    host: &Host,
) -> Result<TokenOwner, JobClientError> {
    if !authority_claim_fields_exact(
        fields,
        &[
            "protocol",
            "digest_version",
            "namespace",
            "digest",
            "result",
            "owner",
            "fingerprint",
            "created_at_ms",
        ],
    ) {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "owner response has an unexpected field".to_owned(),
        });
    }
    let owner = authority_claim_field(fields, "owner", host)?;
    let fingerprint = authority_claim_field(fields, "fingerprint", host)?;
    let created_at_ms = authority_claim_field(fields, "created_at_ms", host)?
        .parse::<u64>()
        .map_err(|_| JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "owner response creation time is invalid".to_owned(),
        })?;
    TokenOwner::from_frame_at(owner, Some(fingerprint), Some(created_at_ms)).map_err(|error| {
        JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: error.to_string(),
        }
    })
}

/// Classifies the returned owner against the request and checks it agrees with the outcome.
fn classify_authority_claim_owner(
    result: &str,
    record: TokenOwner,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    match result {
        "won" => validate_won_authority_claim(record, requested, host),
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

/// Requires a winning claim to echo the requested owner and fingerprint.
fn validate_won_authority_claim(
    record: TokenOwner,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    if record.owner != requested.owner || record.fingerprint != requested.fingerprint {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "won response owner does not match the request".to_owned(),
        });
    }
    Ok(AuthorityClaim::Won(record))
}
