//! Host certificates, checked against `@cert-authority` lines.
//!
//! A server that proves itself with a certificate is trusted only when an
//! authority the operator already recorded for that host signed it. The
//! authorities are the `@cert-authority` lines of the host's known-hosts
//! files (`UserKnownHostsFile`, else `~/.ssh/known_hosts`). Nothing here ever
//! writes one: an authority vouches for every host its pattern covers, so it
//! is installed deliberately and never learned on first contact.

#[cfg(unix)]
use std::fs::File;
#[cfg(not(unix))]
use std::fs::{self, File};
#[cfg(not(unix))]
use std::io::ErrorKind;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use russh::keys;
use russh::keys::ssh_key::certificate::CertType;
use russh::keys::ssh_key::public::KeyData;
use russh::keys::{Algorithm, Certificate, HashAlg};
#[cfg(unix)]
use rustix::fs::{Mode, OFlags, open as open_nonblocking};
#[cfg(unix)]
use rustix::io::Errno;

/// The largest known-hosts file that is read for authorities.
pub(super) const KNOWN_HOSTS_MAX_BYTES: u64 = 1 << 20;

/// The marker of a line that names a certificate authority.
const AUTHORITY_MARKER: &str = "@cert-authority";

/// The marker of a line that names a key no longer to be trusted.
const REVOKED_MARKER: &str = "@revoked";

/// Why a host certificate was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CertificateRefusal {
    /// It is a user certificate, not a host certificate.
    NotAHostCertificate,
    /// No `@cert-authority` line covers this host.
    NoAuthority,
    /// An authority covers this host, and another one signed the certificate.
    UnknownAuthority,
    /// A `@revoked` line names the certificate's key or its authority.
    Revoked,
    /// The authority signed with SHA-1 (`ssh-rsa`).
    WeakSignature,
    /// The signature does not verify.
    BadSignature,
    /// The validity window has not begun.
    NotYetValid,
    /// The validity window has ended.
    Expired,
    /// The certificate was not issued for this host name.
    WrongPrincipal,
    /// The certificate carries critical options, which no host certificate
    /// may.
    CriticalOptions,
}

impl CertificateRefusal {
    /// Every refusal, in the order of their byte codes.
    pub(super) const ALL: [Self; 10] = [
        Self::NotAHostCertificate,
        Self::NoAuthority,
        Self::UnknownAuthority,
        Self::Revoked,
        Self::WeakSignature,
        Self::BadSignature,
        Self::NotYetValid,
        Self::Expired,
        Self::WrongPrincipal,
        Self::CriticalOptions,
    ];

    /// The refusal's byte code, for the verdict shared with the connect site.
    pub(super) const fn as_u8(self) -> u8 {
        match self {
            Self::NotAHostCertificate => 0,
            Self::NoAuthority => 1,
            Self::UnknownAuthority => 2,
            Self::Revoked => 3,
            Self::WeakSignature => 4,
            Self::BadSignature => 5,
            Self::NotYetValid => 6,
            Self::Expired => 7,
            Self::WrongPrincipal => 8,
            Self::CriticalOptions => 9,
        }
    }

    /// The refusal a byte code stands for.
    pub(super) fn from_u8(raw: u8) -> Option<Self> {
        Self::ALL.get(usize::from(raw)).copied()
    }
}

/// The keys the known-hosts files record for one host: the authorities that
/// may sign its certificate, the plain host keys recorded for it, and the keys
/// revoked for it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Authorities {
    trusted: Vec<(KeyData, Option<PathBuf>)>,
    revoked: Vec<(KeyData, Option<PathBuf>)>,
    plain: Vec<(KeyData, Option<PathBuf>)>,
    failed_file: Option<PathBuf>,
    corrupt: bool,
}

impl Authorities {
    /// Reads the lines that apply to `host` on `port` from `files`.
    ///
    /// A missing file is skipped; any existing file that cannot be read whole
    /// (unreadable, non-regular, or over the size bound) or contains a corrupt
    /// matching plain, authority, or revocation record fails closed so a
    /// revocation, authority, or host pin in that file can never be dropped.
    pub(super) fn load(files: &[PathBuf], host: &str, port: u16) -> Self {
        let mut authorities = Self::default();
        for file in files {
            match read_bounded(file) {
                Ok(Some(text)) => {
                    authorities.read_from(&text, host, port, Some(file));
                    if authorities.failed() {
                        return Self {
                            failed_file: authorities.failed_file.or_else(|| Some(file.clone())),
                            corrupt: true,
                            ..Self::default()
                        };
                    }
                }
                Ok(None) => {}
                Err(()) => {
                    return Self {
                        failed_file: Some(file.clone()),
                        ..Self::default()
                    };
                }
            }
        }
        authorities
    }

    pub(super) fn load_with_locked_first(
        first_file: &mut File,
        files: &[PathBuf],
        host: &str,
        port: u16,
    ) -> Self {
        let Some((first_path, rest)) = files.split_first() else {
            return Self::default();
        };
        let mut authorities = Self::default();
        match read_bounded_file(first_file, KNOWN_HOSTS_MAX_BYTES) {
            Ok(text) => {
                authorities.read_from(&text, host, port, Some(first_path));
                if authorities.failed() {
                    return Self {
                        failed_file: authorities.failed_file.or_else(|| Some(first_path.clone())),
                        corrupt: true,
                        ..Self::default()
                    };
                }
            }
            Err(()) => {
                return Self {
                    failed_file: Some(first_path.clone()),
                    ..Self::default()
                };
            }
        }
        for file in rest {
            match read_bounded(file) {
                Ok(Some(text)) => {
                    authorities.read_from(&text, host, port, Some(file));
                    if authorities.failed() {
                        return Self {
                            failed_file: authorities.failed_file.or_else(|| Some(file.clone())),
                            corrupt: true,
                            ..Self::default()
                        };
                    }
                }
                Ok(None) => {}
                Err(()) => {
                    return Self {
                        failed_file: Some(file.clone()),
                        ..Self::default()
                    };
                }
            }
        }
        authorities
    }

    pub(super) fn failed(&self) -> bool {
        self.corrupt || self.failed_file.is_some()
    }

    pub(super) fn failed_file(&self) -> Option<&Path> {
        self.failed_file.as_deref()
    }

    pub(super) fn authority_file(&self) -> Option<&Path> {
        self.trusted.first().and_then(|(_, path)| path.as_deref())
    }

    pub(super) fn is_revoked(&self, key: &KeyData) -> bool {
        self.revoked.iter().any(|(revoked, _)| revoked == key)
    }

    pub(super) fn revoked_file(&self, key: &KeyData) -> Option<&Path> {
        self.revoked
            .iter()
            .find(|(revoked, _)| revoked == key)
            .and_then(|(_, path)| path.as_deref())
    }

    pub(super) fn matches_plain_key(&self, key: &KeyData) -> bool {
        self.plain.iter().any(|(recorded, _)| recorded == key)
    }

    pub(super) fn has_plain_key(&self) -> bool {
        !self.plain.is_empty()
    }

    pub(super) fn plain_conflict_file(&self) -> Option<&Path> {
        self.plain.first().and_then(|(_, path)| path.as_deref())
    }

    fn mark_corrupt(&mut self, source: Option<&Path>) {
        self.corrupt = true;
        if self.failed_file.is_none() {
            self.failed_file = source.map(Path::to_owned);
        }
    }

    /// Adds the lines of one known-hosts text that apply to `host` on `port`.
    #[cfg(test)]
    pub(super) fn read(&mut self, text: &str, host: &str, port: u16) {
        self.read_from(text, host, port, None);
    }

    fn read_from(&mut self, text: &str, host: &str, port: u16, source: Option<&Path>) {
        let marker_names = lookup_names(host, port);
        let plain_name = plain_lookup_name(host, port);
        for line in text.lines() {
            let mut fields = line.split_ascii_whitespace();
            let Some(first) = fields.next() else {
                continue;
            };
            let (kind, patterns) = match first {
                AUTHORITY_MARKER => {
                    let Some(patterns) = fields.next() else {
                        self.mark_corrupt(source);
                        return;
                    };
                    (LineKind::Authority, patterns)
                }
                REVOKED_MARKER => {
                    let Some(patterns) = fields.next() else {
                        self.mark_corrupt(source);
                        return;
                    };
                    (LineKind::Revoked, patterns)
                }
                _ if first.starts_with('#') || first.starts_with('@') => continue,
                patterns => (LineKind::Plain, patterns),
            };
            let matched = match kind {
                LineKind::Authority => authority_patterns_match(patterns, &marker_names),
                LineKind::Revoked => revoked_patterns_match(patterns, &marker_names),
                LineKind::Plain => patterns_match(patterns, &plain_name) == PatternMatch::Matched,
            };
            if !matched {
                continue;
            }
            let (Some(algorithm), Some(blob)) = (fields.next(), fields.next()) else {
                self.mark_corrupt(source);
                return;
            };
            let key = if kind == LineKind::Revoked && algorithm.ends_with("-cert-v01@openssh.com") {
                let Ok(cert) = Certificate::from_openssh(&format!("{algorithm} {blob}")) else {
                    self.mark_corrupt(source);
                    return;
                };
                cert.public_key().clone()
            } else {
                let Ok(key) = keys::PublicKey::from_openssh(&format!("{algorithm} {blob}")) else {
                    self.mark_corrupt(source);
                    return;
                };
                if key.algorithm().as_str() != algorithm {
                    self.mark_corrupt(source);
                    return;
                }
                key.key_data().clone()
            };
            match kind {
                LineKind::Authority => self.trusted.push((key, source.map(Path::to_owned))),
                LineKind::Revoked => self.revoked.push((key, source.map(Path::to_owned))),
                LineKind::Plain => self.plain.push((key, source.map(Path::to_owned))),
            }
        }
    }

    /// Whether any authority covers the host, which is when a certificate is
    /// worth asking the server for.
    pub(super) fn any(&self) -> bool {
        !self.trusted.is_empty()
    }

    /// Checks a host certificate for `host` at Unix time `now`.
    ///
    /// The certificate must be a host certificate, signed by a recorded
    /// authority with a signature that verifies, inside its validity window,
    /// without critical options, and it must list `host` as a principal. A
    /// certificate without principals is refused, where OpenSSH would accept
    /// it for any host.
    ///
    /// # Errors
    ///
    /// The first check that failed.
    pub(super) fn verify(
        &self,
        certificate: &Certificate,
        host: &str,
        now: u64,
    ) -> Result<(), CertificateRefusal> {
        if certificate.cert_type() != CertType::Host {
            return Err(CertificateRefusal::NotAHostCertificate);
        }
        let authority = certificate.signature_key();
        if self.is_revoked(authority) || self.is_revoked(certificate.public_key()) {
            return Err(CertificateRefusal::Revoked);
        }
        if self.trusted.is_empty() {
            return Err(CertificateRefusal::NoAuthority);
        }
        if !self.trusted.iter().any(|(key, _)| key == authority) {
            return Err(CertificateRefusal::UnknownAuthority);
        }
        if certificate.signature().algorithm() == (Algorithm::Rsa { hash: None }) {
            return Err(CertificateRefusal::WeakSignature);
        }
        if now < certificate.valid_after() {
            return Err(CertificateRefusal::NotYetValid);
        }
        if now >= certificate.valid_before() {
            return Err(CertificateRefusal::Expired);
        }
        // The authority and the window are already settled, so what is left
        // for this call to decide is the signature.
        let fingerprint = authority.fingerprint(HashAlg::Sha256);
        if certificate.validate_at(now, &[fingerprint]).is_err() {
            return Err(CertificateRefusal::BadSignature);
        }
        if !certificate.critical_options().is_empty() {
            return Err(CertificateRefusal::CriticalOptions);
        }
        let host = host.to_ascii_lowercase();
        if !certificate
            .valid_principals()
            .iter()
            .any(|principal| principal.to_ascii_lowercase() == host)
        {
            return Err(CertificateRefusal::WrongPrincipal);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LineKind {
    Authority,
    Revoked,
    Plain,
}

fn plain_lookup_name(host: &str, port: u16) -> String {
    let host = host.to_ascii_lowercase();
    if port == 22 {
        host
    } else {
        format!("[{host}]:{port}")
    }
}

/// The names a host is looked up by, in OpenSSH's order.
///
/// A non-default port is first tried as `[host]:port`. OpenSSH then retries
/// with the bare name, which is how a line such as `*.cluster.example` covers
/// a host reached on port 3022.
fn lookup_names(host: &str, port: u16) -> Vec<String> {
    let host = host.to_ascii_lowercase();
    if port == 22 {
        vec![host]
    } else {
        vec![format!("[{host}]:{port}"), host]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PatternMatch {
    Matched,
    Negated,
    Unmatched,
}

fn authority_patterns_match(patterns: &str, marker_names: &[String]) -> bool {
    let mut matched = false;
    for name in marker_names {
        match patterns_match(patterns, name) {
            PatternMatch::Matched => matched = true,
            PatternMatch::Negated => return false,
            PatternMatch::Unmatched => {}
        }
    }
    matched
}

fn revoked_patterns_match(patterns: &str, marker_names: &[String]) -> bool {
    marker_names
        .iter()
        .any(|name| patterns_match(patterns, name) == PatternMatch::Matched)
}

/// Whether a known-hosts pattern list covers `name`.
///
/// Patterns are comma-separated, `*` and `?` are wildcards, a pattern that
/// begins with `!` excludes a name the rest of the list would cover, and
/// hashed `|1|salt|digest` hostnames match as OpenSSH checks them.
fn patterns_match(patterns: &str, name: &str) -> PatternMatch {
    let mut covered = false;
    for pattern in patterns.split(',') {
        let (negated, pattern) = pattern
            .strip_prefix('!')
            .map_or((false, pattern), |rest| (true, rest));
        if pattern.is_empty() {
            continue;
        }
        let matched = if pattern.starts_with('|') {
            hashed_name_matches(pattern, name)
        } else {
            wildcard_matches(pattern.to_ascii_lowercase().as_bytes(), name.as_bytes())
        };
        if matched {
            if negated {
                return PatternMatch::Negated;
            }
            covered = true;
        }
    }
    if covered {
        PatternMatch::Matched
    } else {
        PatternMatch::Unmatched
    }
}

fn hashed_name_matches(pattern: &str, name: &str) -> bool {
    let Some(rest) = pattern.strip_prefix("|1|") else {
        return false;
    };
    let Some((salt_b64, digest_b64)) = rest.split_once('|') else {
        return false;
    };
    if digest_b64.contains('|') {
        return false;
    }
    let (Ok(salt), Ok(expected)) = (
        BASE64_STANDARD.decode(salt_b64.as_bytes()),
        BASE64_STANDARD.decode(digest_b64.as_bytes()),
    ) else {
        return false;
    };
    salt.len() == 20
        && expected.len() == 20
        && hmac_sha1(&salt, name.as_bytes()) == expected.as_slice()
}

fn hmac_sha1(key: &[u8], message: &[u8]) -> [u8; 20] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha1(key);
        block[..20].copy_from_slice(&hashed);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + message.len());
    for byte in block {
        inner.push(byte ^ 0x36);
    }
    inner.extend_from_slice(message);
    let inner_digest = sha1(&inner);
    let mut outer = [0u8; 84];
    for (slot, byte) in outer.iter_mut().take(64).zip(block) {
        *slot = byte ^ 0x5c;
    }
    outer[64..].copy_from_slice(&inner_digest);
    sha1(&outer)
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    let bit_len = (data.len() as u64).wrapping_mul(8);
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut state: [u32; 5] = [
        0x6745_2301,
        0xefcd_ab89,
        0x98ba_dcfe,
        0x1032_5476,
        0xc3d2_e1f0,
    ];
    for chunk in padded.chunks_exact(64) {
        let mut words = [0u32; 80];
        for (index, word_bytes) in chunk.chunks_exact(4).enumerate() {
            words[index] =
                u32::from_be_bytes([word_bytes[0], word_bytes[1], word_bytes[2], word_bytes[3]]);
        }
        for index in 16..80 {
            words[index] =
                (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                    .rotate_left(1);
        }
        let [mut h0, mut h1, mut h2, mut h3, mut h4] = state;
        for (index, &word) in words.iter().enumerate() {
            let (mixed, round_const) = match index {
                0..=19 => ((h1 & h2) | ((!h1) & h3), 0x5a82_7999),
                20..=39 => (h1 ^ h2 ^ h3, 0x6ed9_eba1),
                40..=59 => ((h1 & h2) | (h1 & h3) | (h2 & h3), 0x8f1b_bcdc),
                _ => (h1 ^ h2 ^ h3, 0xca62_c1d6),
            };
            let temp = h0
                .rotate_left(5)
                .wrapping_add(mixed)
                .wrapping_add(h4)
                .wrapping_add(round_const)
                .wrapping_add(word);
            h4 = h3;
            h3 = h2;
            h2 = h1.rotate_left(30);
            h1 = h0;
            h0 = temp;
        }
        state[0] = state[0].wrapping_add(h0);
        state[1] = state[1].wrapping_add(h1);
        state[2] = state[2].wrapping_add(h2);
        state[3] = state[3].wrapping_add(h3);
        state[4] = state[4].wrapping_add(h4);
    }
    let mut out = [0u8; 20];
    for (slot, word) in out.chunks_exact_mut(4).zip(state) {
        slot.copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Matches `text` against a pattern whose only wildcards are `*` and `?`.
///
/// Brackets are literal here, unlike in an `Include` glob: `[host]:port` is
/// how known-hosts spells a non-default port.
fn wildcard_matches(pattern: &[u8], text: &[u8]) -> bool {
    let (mut pattern_index, mut text_index) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while text_index < text.len() {
        match pattern.get(pattern_index) {
            Some(b'*') => {
                backtrack = Some((pattern_index, text_index));
                pattern_index += 1;
            }
            Some(&expected) if expected == b'?' || expected == text[text_index] => {
                pattern_index += 1;
                text_index += 1;
            }
            _ => {
                let Some((star, consumed)) = backtrack else {
                    return false;
                };
                // Let the last `*` take one more character and try again.
                backtrack = Some((star, consumed + 1));
                pattern_index = star + 1;
                text_index = consumed + 1;
            }
        }
    }
    pattern[pattern_index..].iter().all(|&rest| rest == b'*')
}

pub(super) enum RegularFileRead {
    Missing,
    NonRegular,
    Unreadable,
    Text(String),
}

pub(super) fn read_regular_text_bounded(path: &Path, max_bytes: u64) -> RegularFileRead {
    match open_regular_readonly_classified(path) {
        OpenRegular::Missing => RegularFileRead::Missing,
        OpenRegular::NonRegular => RegularFileRead::NonRegular,
        OpenRegular::Error => RegularFileRead::Unreadable,
        OpenRegular::File(mut file) => match read_bounded_file(&mut file, max_bytes) {
            Ok(text) => RegularFileRead::Text(text),
            Err(()) => RegularFileRead::Unreadable,
        },
    }
}

enum OpenRegular {
    Missing,
    NonRegular,
    Error,
    File(File),
}

#[cfg(unix)]
fn open_regular_readonly_classified(path: &Path) -> OpenRegular {
    let fd = match open_nonblocking(
        path,
        OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(Errno::NOENT) => return OpenRegular::Missing,
        Err(_) => return OpenRegular::Error,
    };
    let file = File::from(fd);
    let Ok(metadata) = file.metadata() else {
        return OpenRegular::Error;
    };
    if !metadata.is_file() {
        return OpenRegular::NonRegular;
    }
    OpenRegular::File(file)
}

#[cfg(not(unix))]
fn open_regular_readonly_classified(path: &Path) -> OpenRegular {
    let pre_meta = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return OpenRegular::Missing,
        Err(_) => return OpenRegular::Error,
    };
    if !pre_meta.is_file() {
        return OpenRegular::NonRegular;
    }
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return OpenRegular::Missing,
        Err(_) => return OpenRegular::Error,
    };
    let Ok(metadata) = file.metadata() else {
        return OpenRegular::Error;
    };
    if !metadata.is_file() {
        return OpenRegular::NonRegular;
    }
    OpenRegular::File(file)
}

/// A known-hosts file as text, `Ok(None)` when absent, or `Err(())` when an
/// existing file cannot be read whole.
///
/// A file over the bound is not read in part: the lines past the cut could
/// revoke a key the lines before it trust.
fn read_bounded(path: &Path) -> Result<Option<String>, ()> {
    match open_regular_readonly_classified(path) {
        OpenRegular::Missing => Ok(None),
        OpenRegular::NonRegular | OpenRegular::Error => Err(()),
        OpenRegular::File(mut file) => {
            read_bounded_file(&mut file, KNOWN_HOSTS_MAX_BYTES).map(Some)
        }
    }
}

fn read_bounded_file(file: &mut File, max_bytes: u64) -> Result<String, ()> {
    file.seek(SeekFrom::Start(0)).map_err(|_| ())?;
    let mut bytes = Vec::new();
    file.take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ())?;
    if u64::try_from(bytes.len()).is_ok_and(|read| read > max_bytes) {
        return Err(());
    }
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}
