//! Read-only discovery of claims written by the legacy rendezvous protocol.
//!
//! A migration scan is deliberately separate from both token writers and the
//! migration planner. It reads the complete, explicitly supplied authority set
//! through the public [`JobClient`] context and transport seams. It does not
//! create a missing token directory, repair a partial claim, or choose an
//! authority when one cannot be read.

use std::collections::{BTreeMap, BTreeSet};

use crate::inventory::Host;
use crate::job::StateRoot;
use crate::jobs::JobClient;
use crate::render::sh_quote;
use crate::token::{LegacyClaim, LegacyScan, MAX_AUTHORITY_COMPONENT_BYTES};

/// Version of the read-only legacy scan response.
pub const LEGACY_SCAN_PROTOCOL: &str = "spacedeck/token-legacy-scan-v1";

/// Maximum number of target directory entries one authority scan will inspect.
///
/// The count includes token directories and their owner entries. A target with
/// more entries must be handled by an operator; a scan refuses rather than
/// silently narrowing the complete authority evidence.
pub const MAX_LEGACY_SCAN_ENTRIES: usize = 65_536;

/// Maximum combined number of declared authorities and retained claims.
///
/// This reuses the target-entry budget so a large declared authority set cannot
/// turn the client-side evidence vectors into an unbounded allocation.
pub const MAX_LEGACY_SCAN_ITEMS: usize = MAX_LEGACY_SCAN_ENTRIES;

const MAX_ERROR_FRAGMENT_BYTES: usize = 256;

/// A legacy scan failed before it could produce complete evidence.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LegacyScanError {
    /// No complete authority inventory was supplied.
    #[error("legacy token migration needs at least one declared authority")]
    NoAuthorities,
    /// The namespace supplied for legacy claims is unsafe or absent.
    #[error("legacy token migration namespace {namespace:?} is invalid")]
    InvalidNamespace {
        /// Namespace attached to claims discovered by this scan.
        namespace: String,
    },
    /// The explicit authority inventory names one locator more than once.
    #[error("legacy token migration declares authority {authority:?} more than once")]
    DuplicateAuthority {
        /// Repeated authority locator.
        authority: String,
    },
    /// The declared authority inventory exceeds the client-side bound.
    #[error("legacy token migration declares more than {limit} authorities")]
    AuthorityLimit {
        /// Maximum number of authorities accepted in one scan.
        limit: usize,
    },
    /// An authority locator cannot safely identify a target.
    #[error("legacy token migration authority {authority:?} is an invalid path component")]
    InvalidAuthority {
        /// Invalid locator from the declared inventory.
        authority: String,
    },
    /// Capability probing or the read-only scan could not reach an authority.
    #[error("legacy token authority {authority:?} is unavailable: {message}")]
    AuthorityUnavailable {
        /// Authority locator that could not be read.
        authority: String,
        /// Bounded transport or probe detail.
        message: String,
    },
    /// The remote scan command returned a non-zero status.
    #[error("legacy token authority {authority:?} scan failed with exit {exit:?}: {message}")]
    ReadFailed {
        /// Authority locator that ran the scan.
        authority: String,
        /// Remote status, when the transport supplied one.
        exit: Option<i32>,
        /// Bounded stderr or transport detail.
        message: String,
    },
    /// The transport cut the scan response at its output ceiling.
    #[error("legacy token authority {authority:?} scan response was truncated")]
    OutputTruncated {
        /// Authority locator whose evidence is incomplete.
        authority: String,
    },
    /// The legacy token root does not exist, so absence cannot be proven.
    #[error("legacy token authority {authority:?} has no readable token root")]
    MissingTokenRoot {
        /// Authority locator with no token root.
        authority: String,
    },
    /// The target returned a response outside the versioned scan protocol.
    #[error(
        "legacy token authority {authority:?} returned malformed scan data at line {line}: {reason}"
    )]
    MalformedResponse {
        /// Authority locator that returned the response.
        authority: String,
        /// One-based response line where parsing stopped.
        line: usize,
        /// Bounded parser detail.
        reason: String,
    },
    /// A legacy token directory has no owner entry and may still be publishing.
    #[error("legacy token authority {authority:?} has no owner for digest {digest:?}")]
    MissingOwner {
        /// Authority locator containing the incomplete claim.
        authority: String,
        /// Token directory name.
        digest: String,
    },
    /// One digest has more than one legacy owner entry on one authority.
    #[error(
        "legacy token authority {authority:?} has ambiguous owners for digest {digest:?}: {owners:?}"
    )]
    AmbiguousClaim {
        /// Authority locator containing the ambiguous claim.
        authority: String,
        /// Token directory name.
        digest: String,
        /// Owner directory names found below the digest.
        owners: Vec<String>,
    },
    /// A token directory contains the v3 owner file instead of only legacy
    /// owner directories.
    #[error(
        "legacy token authority {authority:?} has mixed token protocol evidence for digest {digest:?}: {marker:?}"
    )]
    MixedVersion {
        /// Authority locator containing mixed state.
        authority: String,
        /// Token directory name.
        digest: String,
        /// Marker that identifies the newer or mixed layout.
        marker: String,
    },
    /// A target entry cannot safely be interpreted as a legacy path component.
    #[error("legacy token authority {authority:?} has a path anomaly ({kind}) at {name:?}")]
    PathAnomaly {
        /// Authority locator containing the anomaly.
        authority: String,
        /// Bounded anomaly classification.
        kind: String,
        /// Bounded target name or marker.
        name: String,
    },
    /// The same digest was emitted twice by one authority scan.
    #[error(
        "legacy token authority {authority:?} returned duplicate evidence for digest {digest:?}"
    )]
    DuplicateClaim {
        /// Authority locator returning duplicate evidence.
        authority: String,
        /// Repeated token directory name.
        digest: String,
    },
    /// The target exceeded the bounded scan entry budget.
    #[error("legacy token authority {authority:?} exceeded the scan entry limit of {limit}")]
    EntryLimit {
        /// Authority locator whose directory was too large.
        authority: String,
        /// Maximum entries inspected.
        limit: usize,
    },
    /// The authority names and decoded claims exceed the aggregate evidence bound.
    #[error(
        "legacy token migration evidence at authority {authority:?} exceeds the aggregate limit of {limit} authorities and claims"
    )]
    EvidenceLimit {
        /// Authority whose claims crossed the aggregate bound.
        authority: String,
        /// Maximum combined number of authorities and claims retained.
        limit: usize,
    },
}

/// Scans all explicitly declared legacy authorities.
///
/// `authorities` must be the complete old authority inventory. It is consumed
/// in the supplied order and never resolved through a host set or placement.
/// `namespace` is an explicit migration input for the old claims; no namespace
/// is inferred from inventory order or generated after an outage.
///
/// Each target receives one capability probe followed by one encoded,
/// read-only directory scan. The target must report the measured `python3`
/// capability; its lazy `os.scandir` walk keeps directory enumeration bounded.
/// An authority whose token root is absent is an error, while an existing empty
/// root produces valid empty evidence. A successful return can be passed directly to
/// [`crate::token::plan_legacy_migration_from_scan`].
///
/// # Errors
///
/// Returns [`LegacyScanError`] when the declared inventory is unsafe, any
/// authority is unavailable, or any target response is incomplete, mixed,
/// ambiguous, malformed, or over budget.
pub async fn scan_legacy_authorities(
    client: &JobClient<'_>,
    authorities: &[Host],
    namespace: &str,
) -> Result<LegacyScan, LegacyScanError> {
    validate_namespace(namespace)?;
    validate_authorities(authorities)?;

    let mut claims = Vec::new();
    let mut retained_items = authorities.len();
    for authority in authorities {
        let found = scan_authority(client, authority, namespace).await?;
        if found.len() > MAX_LEGACY_SCAN_ITEMS.saturating_sub(retained_items) {
            return Err(LegacyScanError::EvidenceLimit {
                authority: authority.name.clone(),
                limit: MAX_LEGACY_SCAN_ITEMS,
            });
        }
        retained_items += found.len();
        claims.extend(found);
    }
    Ok(LegacyScan::new(
        authorities.iter().map(|host| host.name.clone()),
        claims,
    ))
}

fn validate_namespace(namespace: &str) -> Result<(), LegacyScanError> {
    if !safe_config_component(namespace) {
        return Err(LegacyScanError::InvalidNamespace {
            namespace: fragment(namespace),
        });
    }
    Ok(())
}

fn validate_authorities(authorities: &[Host]) -> Result<(), LegacyScanError> {
    if authorities.is_empty() {
        return Err(LegacyScanError::NoAuthorities);
    }
    if authorities.len() > MAX_LEGACY_SCAN_ITEMS {
        return Err(LegacyScanError::AuthorityLimit {
            limit: MAX_LEGACY_SCAN_ITEMS,
        });
    }
    let mut names = BTreeSet::new();
    for authority in authorities {
        if !safe_config_component(&authority.name) {
            return Err(LegacyScanError::InvalidAuthority {
                authority: fragment(&authority.name),
            });
        }
        if !names.insert(&authority.name) {
            return Err(LegacyScanError::DuplicateAuthority {
                authority: fragment(&authority.name),
            });
        }
    }
    Ok(())
}

async fn scan_authority(
    client: &JobClient<'_>,
    authority: &Host,
    namespace: &str,
) -> Result<Vec<LegacyClaim>, LegacyScanError> {
    let context =
        client
            .context(authority)
            .await
            .map_err(|error| LegacyScanError::AuthorityUnavailable {
                authority: authority.name.clone(),
                message: fragment(&error.to_string()),
            })?;
    if !context.capabilities.has("python3") {
        return Err(LegacyScanError::AuthorityUnavailable {
            authority: authority.name.clone(),
            message: "the host has no supported python3 scanner".to_owned(),
        });
    }
    let wire = context
        .capabilities
        .wire_command_if_supported()
        .ok_or_else(|| LegacyScanError::AuthorityUnavailable {
            authority: authority.name.clone(),
            message: "the host has no supported base64 decoder".to_owned(),
        })?;
    let wire = client
        .transport()
        .wire_command_for(authority, &wire)
        .await
        .map_err(|error| LegacyScanError::AuthorityUnavailable {
            authority: authority.name.clone(),
            message: fragment(&error.to_string()),
        })?;
    let script = legacy_scan_script(&context.state_root);
    let command = wire.render(&script);
    let outcome = client
        .transport()
        .exec(authority, &command, None)
        .await
        .map_err(|error| LegacyScanError::AuthorityUnavailable {
            authority: authority.name.clone(),
            message: fragment(&error.to_string()),
        })?;
    if outcome.truncated {
        return Err(LegacyScanError::OutputTruncated {
            authority: authority.name.clone(),
        });
    }
    if outcome.exit != Some(0) {
        return Err(LegacyScanError::ReadFailed {
            authority: authority.name.clone(),
            exit: outcome.exit,
            message: fragment(&outcome.stderr),
        });
    }
    parse_scan_response(&outcome.stdout, &authority.name, namespace)
}

fn legacy_scan_script(state_root: &StateRoot) -> String {
    use std::fmt::Write as _;

    let mut script = String::new();
    let root = format!("{}/tokens", state_root.path());
    let _ = writeln!(script, "set -u");
    let _ = writeln!(script, "SD_ROOT={}", sh_quote(&root));
    let _ = writeln!(script, "SD_LIMIT={MAX_LEGACY_SCAN_ENTRIES}");
    let _ = writeln!(script, "SD_MAX_COMPONENT={MAX_AUTHORITY_COMPONENT_BYTES}");
    let _ = writeln!(script, "export SD_LIMIT SD_MAX_COMPONENT");
    let _ = writeln!(script, "if ! command -v python3 >/dev/null 2>&1; then");
    let _ = writeln!(
        script,
        "  printf 'result=unavailable\\tkind=python3_missing\\n'; exit 0"
    );
    let _ = writeln!(script, "fi");
    let _ = writeln!(script, "python3 - \"$SD_ROOT\" <<'SPACTHOOK'");
    script.push_str(LEGACY_SCAN_PYTHON);
    let _ = writeln!(script, "SPACTHOOK");
    script
}

/// Python provides a lazy `os.scandir` iterator, unlike a shell glob which
/// materialises every path in one command's argv before a loop can enforce a
/// bound. The protocol carries only safe names or bounded hex diagnostics, so
/// a target filename cannot inject a line or escape the authority root.
const LEGACY_SCAN_PYTHON: &str = r#"import os
import stat
import sys

LIMIT = int(os.environ.get("SD_LIMIT", "65536"))
MAX_COMPONENT = int(os.environ.get("SD_MAX_COMPONENT", "256"))
PROTOCOL = "spacedeck/token-legacy-scan-v1"


class Overflow(Exception):
    pass


def emit(record, **fields):
    line = record
    for key, value in fields.items():
        line += "\t" + key + "=" + value
    sys.stdout.write(line + "\n")


def safe_name(name):
    raw = os.fsencode(name)
    return (
        bool(raw)
        and len(raw) <= MAX_COMPONENT
        and name not in (".", "..")
        and all(
            byte in b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-."
            for byte in raw
        )
    )


def display_name(name):
    encoded = os.fsencode(name).hex()
    return "hex:" + encoded[: MAX_COMPONENT * 2]


def anomaly(kind, name):
    emit("anomaly", kind=kind, name=display_name(name))


class Scanner:
    def __init__(self):
        self.seen = 0

    def step(self):
        self.seen += 1
        if self.seen > LIMIT:
            raise Overflow

    def scan_token(self, root, digest):
        token = os.path.join(root, digest)
        if not os.access(token, os.R_OK | os.X_OK):
            anomaly("token_directory_unreadable", digest)
            return 0
        owners = []
        mixed = False
        try:
            with os.scandir(token) as entries:
                for entry in entries:
                    self.step()
                    name = entry.name
                    path = entry.path
                    try:
                        mode = os.lstat(path).st_mode
                    except OSError:
                        anomaly("owner_stat", digest + "/" + display_name(name))
                        continue
                    if stat.S_ISLNK(mode):
                        anomaly("owner_symlink", digest + "/" + name)
                    elif stat.S_ISDIR(mode):
                        if not safe_name(name):
                            anomaly("opaque_owner", digest + "/" + name)
                            continue
                        if not os.access(path, os.R_OK | os.X_OK):
                            anomaly("owner_directory_unreadable", digest + "/" + name)
                            continue
                        nonempty = False
                        try:
                            with os.scandir(path) as children:
                                for _child in children:
                                    self.step()
                                    nonempty = True
                        except OSError:
                            anomaly("owner_directory_unreadable", digest + "/" + name)
                            continue
                        if nonempty:
                            anomaly("owner_directory_not_empty", digest + "/" + name)
                        owners.append(name)
                    elif name == "owner":
                        mixed = True
                    else:
                        anomaly("non_directory_owner", digest + "/" + name)
        except OSError:
            emit("unavailable", kind="token_directory_read")
            return 0
        if mixed:
            emit("mixed", digest=digest, marker="owner")
            return 0
        elif not owners:
            emit("pending", digest=digest)
            return 0
        elif len(owners) == 1:
            emit("claim", digest=digest, owner=owners[0])
            return 1
        else:
            emit("ambiguous", digest=digest, owners=",".join(owners))
            return 0

    def scan(self, root):
        print("protocol=" + PROTOCOL)
        try:
            mode = os.lstat(root).st_mode
        except FileNotFoundError:
            print("result=missing")
            return
        except OSError:
            print("result=unavailable\tkind=token_root_stat")
            return
        if stat.S_ISLNK(mode):
            print("result=anomaly\tkind=token_root_symlink\tname=tokens")
            return
        if not stat.S_ISDIR(mode):
            print("result=anomaly\tkind=token_root_type\tname=tokens")
            return
        if not os.access(root, os.R_OK | os.X_OK):
            print("result=unavailable\tkind=token_root_unreadable")
            return
        print("result=ok")
        claims = 0
        try:
            with os.scandir(root) as entries:
                for entry in entries:
                    self.step()
                    name = entry.name
                    path = entry.path
                    try:
                        mode = os.lstat(path).st_mode
                    except OSError:
                        anomaly("token_stat", name)
                        continue
                    if stat.S_ISLNK(mode):
                        anomaly("symlink", name)
                    elif not stat.S_ISDIR(mode):
                        anomaly("non_directory", name)
                    elif not safe_name(name):
                        anomaly("opaque_digest", name)
                    else:
                        claims += self.scan_token(root, name)
        except OSError:
            emit("unavailable", kind="token_root_read")
            return
        emit("complete", count=str(claims))


try:
    Scanner().scan(sys.argv[1])
except Overflow:
    emit("overflow", kind="entry_limit")
except (IndexError, OSError):
    emit("unavailable", kind="scan_error")
"#;

fn parse_scan_response(
    stdout: &str,
    authority: &str,
    namespace: &str,
) -> Result<Vec<LegacyClaim>, LegacyScanError> {
    let mut lines = stdout.lines();
    let expected_protocol = format!("protocol={LEGACY_SCAN_PROTOCOL}");
    if lines.next() != Some(expected_protocol.as_str()) {
        return Err(malformed(
            authority,
            1,
            "missing or unsupported scan protocol",
        ));
    }
    let Some(result_line) = lines.next() else {
        return Err(malformed(authority, 2, "missing scan result"));
    };
    if result_line == "result=missing" {
        return Err(LegacyScanError::MissingTokenRoot {
            authority: authority.to_owned(),
        });
    }
    if let Some(kind) = result_line.strip_prefix("result=unavailable\tkind=") {
        return Err(LegacyScanError::AuthorityUnavailable {
            authority: authority.to_owned(),
            message: fragment(kind),
        });
    }
    if let Some(fields) = result_line.strip_prefix("result=overflow\tkind=") {
        if fields == "entry_limit" {
            return Err(LegacyScanError::EntryLimit {
                authority: authority.to_owned(),
                limit: MAX_LEGACY_SCAN_ENTRIES,
            });
        }
        return Err(malformed(authority, 2, "unknown scan overflow reason"));
    }
    if let Some(fields) = result_line.strip_prefix("result=anomaly\t") {
        let parsed = parse_fields(fields, authority, 2)?;
        let Some(kind) = parsed.get("kind").copied() else {
            return Err(malformed(authority, 2, "root anomaly has no kind"));
        };
        let Some(name) = parsed.get("name").copied() else {
            return Err(malformed(authority, 2, "root anomaly has no name"));
        };
        if parsed.len() != 2 {
            return Err(malformed(authority, 2, "root anomaly has unknown fields"));
        }
        return Err(LegacyScanError::PathAnomaly {
            authority: authority.to_owned(),
            kind: fragment(kind),
            name: fragment(name),
        });
    }
    if result_line != "result=ok" {
        return Err(malformed(authority, 2, "unknown scan result"));
    }

    let mut claims = Vec::new();
    let mut seen_digests = BTreeSet::new();
    let mut completion = None;
    let mut last_line = 2;
    for (offset, line) in lines.enumerate() {
        let line_number = offset + 3;
        last_line = line_number;
        match parse_scan_record(line, authority, namespace, line_number, &mut seen_digests)? {
            ParsedScanRecord::Claim(claim) => {
                if completion.is_some() {
                    return Err(malformed(
                        authority,
                        line_number,
                        "record appears after completion marker",
                    ));
                }
                claims.push(claim);
            }
            ParsedScanRecord::Complete { count } => {
                if completion.replace((line_number, count)).is_some() {
                    return Err(malformed(
                        authority,
                        line_number,
                        "duplicate completion marker",
                    ));
                }
            }
        }
    }
    let Some((completion_line, expected_claims)) = completion else {
        return Err(malformed(
            authority,
            last_line + 1,
            "missing completion marker",
        ));
    };
    if expected_claims != claims.len() {
        return Err(malformed(
            authority,
            completion_line,
            "completion claim count does not match records",
        ));
    }
    Ok(claims)
}

enum ParsedScanRecord {
    Claim(LegacyClaim),
    Complete { count: usize },
}

fn parse_scan_record(
    line: &str,
    authority: &str,
    namespace: &str,
    line_number: usize,
    seen_digests: &mut BTreeSet<String>,
) -> Result<ParsedScanRecord, LegacyScanError> {
    let Some((kind, fields)) = line.split_once('\t') else {
        return Err(malformed(authority, line_number, "record has no fields"));
    };
    let fields = parse_fields(fields, authority, line_number)?;
    match kind {
        "claim" => parse_claim_record(&fields, authority, namespace, line_number, seen_digests),
        "pending" => {
            require_fields(&fields, &["digest"], authority, line_number)?;
            validate_path_component(authority, "opaque_digest", fields["digest"])?;
            Err(LegacyScanError::MissingOwner {
                authority: authority.to_owned(),
                digest: fragment(fields["digest"]),
            })
        }
        "ambiguous" => parse_ambiguous_record(&fields, authority, line_number),
        "mixed" => {
            require_fields(&fields, &["digest", "marker"], authority, line_number)?;
            validate_path_component(authority, "opaque_digest", fields["digest"])?;
            Err(LegacyScanError::MixedVersion {
                authority: authority.to_owned(),
                digest: fragment(fields["digest"]),
                marker: fragment(fields["marker"]),
            })
        }
        "overflow" => {
            require_fields(&fields, &["kind"], authority, line_number)?;
            if fields["kind"] == "entry_limit" {
                return Err(LegacyScanError::EntryLimit {
                    authority: authority.to_owned(),
                    limit: MAX_LEGACY_SCAN_ENTRIES,
                });
            }
            Err(malformed(
                authority,
                line_number,
                "unknown scan overflow reason",
            ))
        }
        "complete" => {
            require_fields(&fields, &["count"], authority, line_number)?;
            let count = fields["count"];
            if count.is_empty() || !count.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(malformed(
                    authority,
                    line_number,
                    "completion count is not a non-negative integer",
                ));
            }
            let count = count
                .parse::<usize>()
                .map_err(|_| malformed(authority, line_number, "completion count is too large"))?;
            if count > MAX_LEGACY_SCAN_ENTRIES {
                return Err(LegacyScanError::EntryLimit {
                    authority: authority.to_owned(),
                    limit: MAX_LEGACY_SCAN_ENTRIES,
                });
            }
            Ok(ParsedScanRecord::Complete { count })
        }
        "unavailable" => {
            require_fields(&fields, &["kind"], authority, line_number)?;
            Err(LegacyScanError::AuthorityUnavailable {
                authority: authority.to_owned(),
                message: fragment(fields["kind"]),
            })
        }
        "anomaly" => {
            require_fields(&fields, &["kind", "name"], authority, line_number)?;
            Err(LegacyScanError::PathAnomaly {
                authority: authority.to_owned(),
                kind: fragment(fields["kind"]),
                name: fragment(fields["name"]),
            })
        }
        other => Err(malformed(
            authority,
            line_number,
            &format!("unknown record kind {:?}", fragment(other)),
        )),
    }
}

fn parse_claim_record(
    fields: &BTreeMap<&str, &str>,
    authority: &str,
    namespace: &str,
    line_number: usize,
    seen_digests: &mut BTreeSet<String>,
) -> Result<ParsedScanRecord, LegacyScanError> {
    require_fields(fields, &["digest", "owner"], authority, line_number)?;
    let digest = fields["digest"];
    let owner = fields["owner"];
    validate_path_component(authority, "opaque_digest", digest)?;
    validate_path_component(authority, "opaque_owner", owner)?;
    if !seen_digests.insert(digest.to_owned()) {
        return Err(LegacyScanError::DuplicateClaim {
            authority: authority.to_owned(),
            digest: digest.to_owned(),
        });
    }
    Ok(ParsedScanRecord::Claim(LegacyClaim {
        authority: authority.to_owned(),
        namespace: namespace.to_owned(),
        digest: digest.to_owned(),
        owner: owner.to_owned(),
        fingerprint: None,
    }))
}

fn parse_ambiguous_record(
    fields: &BTreeMap<&str, &str>,
    authority: &str,
    line_number: usize,
) -> Result<ParsedScanRecord, LegacyScanError> {
    require_fields(fields, &["digest", "owners"], authority, line_number)?;
    validate_path_component(authority, "opaque_digest", fields["digest"])?;
    let owners: Vec<String> = fields["owners"]
        .split(',')
        .map(|owner| {
            validate_path_component(authority, "opaque_owner", owner).map(|()| owner.to_owned())
        })
        .collect::<Result<_, _>>()?;
    if owners.len() < 2 {
        return Err(malformed(
            authority,
            line_number,
            "ambiguous record has too few owners",
        ));
    }
    Err(LegacyScanError::AmbiguousClaim {
        authority: authority.to_owned(),
        digest: fragment(fields["digest"]),
        owners,
    })
}

fn parse_fields<'a>(
    text: &'a str,
    authority: &str,
    line: usize,
) -> Result<BTreeMap<&'a str, &'a str>, LegacyScanError> {
    let mut fields = BTreeMap::new();
    for field in text.split('\t') {
        let Some((key, value)) = field.split_once('=') else {
            return Err(malformed(authority, line, "field has no separator"));
        };
        if key.is_empty() || fields.insert(key, value).is_some() {
            return Err(malformed(authority, line, "field is empty or duplicated"));
        }
    }
    Ok(fields)
}

fn require_fields(
    fields: &BTreeMap<&str, &str>,
    expected: &[&str],
    authority: &str,
    line: usize,
) -> Result<(), LegacyScanError> {
    if fields.len() != expected.len() || fields.keys().any(|key| !expected.contains(key)) {
        return Err(malformed(
            authority,
            line,
            "record has missing or unknown fields",
        ));
    }
    Ok(())
}

fn validate_path_component(
    authority: &str,
    kind: &str,
    value: &str,
) -> Result<(), LegacyScanError> {
    if safe_path_component(value) {
        return Ok(());
    }
    Err(LegacyScanError::PathAnomaly {
        authority: authority.to_owned(),
        kind: kind.to_owned(),
        name: fragment(value),
    })
}

fn safe_config_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_AUTHORITY_COMPONENT_BYTES
        && value != "."
        && value != ".."
        && value
            .chars()
            .all(|ch| !ch.is_control() && !ch.is_whitespace() && !matches!(ch, '/' | '\\'))
}

fn safe_path_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_AUTHORITY_COMPONENT_BYTES
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn malformed(authority: &str, line: usize, reason: &str) -> LegacyScanError {
    LegacyScanError::MalformedResponse {
        authority: authority.to_owned(),
        line,
        reason: fragment(reason),
    }
}

fn fragment(value: &str) -> String {
    if value.len() <= MAX_ERROR_FRAGMENT_BYTES {
        return value.to_owned();
    }
    let mut end = MAX_ERROR_FRAGMENT_BYTES;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &value[..end])
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
mod tests {
    use super::{MAX_LEGACY_SCAN_ENTRIES, legacy_scan_script};
    use crate::job::StateRoot;

    #[test]
    fn scan_script_only_reads_with_lazy_bounded_enumeration() {
        let script = legacy_scan_script(&StateRoot::under("/tmp/state", "machine"));
        assert!(script.contains("python3"));
        assert!(script.contains("os.scandir"));
        assert!(script.contains("self.step()"));
        assert!(script.contains("emit(\"complete\", count=str(claims))"));
        assert!(!script.contains("for SD_T in"));
        assert!(!script.contains("/*"));
        assert!(script.contains(&format!("SD_LIMIT={MAX_LEGACY_SCAN_ENTRIES}")));
        assert!(script.contains("owner_directory_unreadable"));
        for forbidden in ["mkdir", "rm ", "mv ", "touch", "chmod", ">\""] {
            assert!(!script.contains(forbidden), "script contains {forbidden:?}");
        }
    }

    #[test]
    fn fragments_are_bounded_on_character_boundaries() {
        let value = "é".repeat(300);
        let fragment = super::fragment(&value);
        assert!(fragment.len() <= super::MAX_ERROR_FRAGMENT_BYTES + "…".len());
        assert!(fragment.ends_with('…'));
    }
}
