#![allow(clippy::unwrap_used, clippy::expect_used)]

use crate::ssh::host_ca::{Authorities, CertificateRefusal};
use russh::keys::ssh_key::certificate::{Builder, CertType};
use russh::keys::{Algorithm, Certificate, EcdsaCurve, PrivateKey, key};
use spacedeck_test_support::ScratchDir;
use std::fs;

/// The moment every certificate here is judged at.
const NOW: u64 = 1_800_000_000;

/// The host name the certificates are issued for, shaped like a Teleport node.
const HOST: &str = "node.lab.example";

fn fresh_key() -> PrivateKey {
    PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap()
}

/// What a test asks of a certificate; the default is one that passes.
struct Issue<'a> {
    cert_type: CertType,
    principals: &'a [&'a str],
    valid_after: u64,
    valid_before: u64,
    critical_option: bool,
}

impl Default for Issue<'_> {
    fn default() -> Self {
        Self {
            cert_type: CertType::Host,
            principals: &[HOST],
            valid_after: NOW - 60,
            valid_before: NOW + 60,
            critical_option: false,
        }
    }
}

fn issue(authority: &PrivateKey, subject: &PrivateKey, issue: &Issue<'_>) -> Certificate {
    let mut builder = Builder::new(
        [7_u8; 16],
        subject.public_key().key_data().clone(),
        issue.valid_after,
        issue.valid_before,
    )
    .unwrap();
    builder.cert_type(issue.cert_type).unwrap();
    builder.key_id("fixture-key-id").unwrap();
    if issue.principals.is_empty() {
        builder.all_principals_valid().unwrap();
    }
    for principal in issue.principals {
        builder.valid_principal(*principal).unwrap();
    }
    if issue.critical_option {
        builder.critical_option("force-command", "true").unwrap();
    }
    builder.sign(authority).unwrap()
}

/// A known-hosts line: `marker patterns algorithm key`.
fn line(marker: &str, patterns: &str, key: &PrivateKey) -> String {
    let public = key.public_key().to_openssh().unwrap();
    format!("{marker} {patterns} {public} type=host\n")
}

fn authorities(text: &str, port: u16) -> Authorities {
    let mut authorities = Authorities::default();
    authorities.read(text, HOST, port);
    authorities
}

fn verdict(text: &str, port: u16, certificate: &Certificate) -> Result<(), CertificateRefusal> {
    authorities(text, port).verify(certificate, HOST, NOW)
}

#[test]
fn a_certificate_from_a_recorded_authority_is_accepted_for_its_host() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    // The shape Teleport writes: its proxy, its cluster, and every node.
    let known = line(
        "@cert-authority",
        "proxy.example,lab.example,*.lab.example",
        &authority,
    );
    assert_eq!(verdict(&known, 22, &certificate), Ok(()));
    // The name is compared without regard to case, as OpenSSH lowercases it.
    assert_eq!(
        authorities(&known, 22).verify(&certificate, "Node.Lab.Example", NOW),
        Ok(())
    );
}

#[test]
fn an_ecdsa_authority_verifies_like_any_other() {
    let authority = PrivateKey::random(
        &mut key::safe_rng(),
        Algorithm::Ecdsa {
            curve: EcdsaCurve::NistP256,
        },
    )
    .unwrap();
    let certificate = issue(&authority, &fresh_key(), &Issue::default());
    let known = line("@cert-authority", "*.lab.example", &authority);
    assert!(known.contains(" ecdsa-sha2-nistp256 "), "{known}");
    assert_eq!(verdict(&known, 3022, &certificate), Ok(()));
}

/// OpenSSH looks a non-default port up as `[host]:port` and, finding
/// nothing, again by the bare name. Without the retry a wildcard line could
/// never cover a node on port 3022.
#[test]
fn a_host_on_another_port_is_looked_up_with_and_then_without_the_port() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    for patterns in [
        "*.lab.example",
        "node.lab.example",
        "[node.lab.example]:3022",
        "[*.lab.example]:3022",
        "[node.lab.example]:*",
        "other.example,[node.lab.example]:3022",
    ] {
        let known = line("@cert-authority", patterns, &authority);
        assert_eq!(verdict(&known, 3022, &certificate), Ok(()), "{patterns}");
    }
    for patterns in [
        "[node.lab.example]:2222",
        "node.lab.example:3022",
        "*.lab.example:3022",
        "[other.lab.example]:3022",
    ] {
        let known = line("@cert-authority", patterns, &authority);
        assert_eq!(
            verdict(&known, 3022, &certificate),
            Err(CertificateRefusal::NoAuthority),
            "{patterns}"
        );
    }
    // On the default port there is no bracketed form to match.
    let bracketed = line("@cert-authority", "[node.lab.example]:22", &authority);
    assert_eq!(
        verdict(&bracketed, 22, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );
}

#[test]
fn host_patterns_match_the_way_known_hosts_documents() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    let covers = |patterns: &str| {
        verdict(
            &line("@cert-authority", patterns, &authority),
            22,
            &certificate,
        )
        .is_ok()
    };
    for patterns in [
        "*",
        "node.lab.example",
        "NODE.LAB.EXAMPLE",
        "*.lab.example",
        "*.example",
        "node.*.example",
        "n?de.lab.example",
        "node.lab.exampl?",
        "*node.lab.example*",
        "n*d*e.lab.example",
        "first.example,*.lab.example",
        "*.lab.example,!other.lab.example",
    ] {
        assert!(covers(patterns), "{patterns}");
    }
    for patterns in [
        "lab.example",
        "*.lab.example.org",
        "ode.lab.example",
        "node.lab.exampl",
        "?.lab.example",
        "node.lab.example?",
        "nodes*.lab.example",
        // A negated pattern excludes the name whatever else covers it.
        "*.lab.example,!node.lab.example",
        "!node.lab.example,*",
        "!n*,*",
        // Negation alone covers nothing.
        "!other.lab.example",
        // Brackets are literal: this is not a character class.
        "[n]ode.lab.example",
        // A hashed name carries no pattern.
        "|1|c2FsdA==|aGFzaA==",
        ",",
    ] {
        assert!(!covers(patterns), "{patterns}");
    }
}

#[test]
fn only_authority_lines_that_parse_are_authorities() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    let public = authority.public_key().to_openssh().unwrap();
    let blob = public.split(' ').nth(1).unwrap();
    for known in [
        String::new(),
        "# @cert-authority * ssh-ed25519 AAAA\n".to_owned(),
        // The same key as an ordinary host key vouches for one host key, not
        // for certificates.
        format!("*.lab.example {public}\n"),
        format!("@Cert-Authority *.lab.example {public}\n"),
        "@cert-authority *.lab.example ssh-ed25519\n".to_owned(),
        "@cert-authority *.lab.example ssh-ed25519 not-base64\n".to_owned(),
        // The key is not of the type the line says it is.
        format!("@cert-authority *.lab.example ssh-rsa {blob}\n"),
        format!("@cert-authority {public}\n"),
    ] {
        let read = authorities(&known, 22);
        assert!(!read.any(), "{known}");
        assert_eq!(
            read.verify(&certificate, HOST, NOW),
            Err(CertificateRefusal::NoAuthority),
            "{known}"
        );
    }
    // Tabs separate fields as well as spaces, and a comment may follow.
    let tabbed =
        format!("@cert-authority\t*.lab.example\tssh-ed25519\t{blob}\tthe lab authority\n");
    assert_eq!(verdict(&tabbed, 22, &certificate), Ok(()));
}

#[test]
fn a_certificate_from_another_authority_is_refused() {
    let (authority, stranger, host) = (fresh_key(), fresh_key(), fresh_key());
    let known = line("@cert-authority", "*.lab.example", &authority);
    let forged = issue(&stranger, &host, &Issue::default());
    assert_eq!(
        verdict(&known, 22, &forged),
        Err(CertificateRefusal::UnknownAuthority)
    );
    // A second authority for the same hosts is one more way to pass.
    let both = format!("{known}{}", line("@cert-authority", "*", &stranger));
    assert_eq!(verdict(&both, 22, &forged), Ok(()));
    // An authority recorded for other hosts is no authority here.
    let elsewhere = line("@cert-authority", "*.other.example", &stranger);
    assert_eq!(
        verdict(&format!("{known}{elsewhere}"), 22, &forged),
        Err(CertificateRefusal::UnknownAuthority)
    );
}

#[test]
fn a_certificate_for_another_name_is_refused() {
    let (authority, host) = (fresh_key(), fresh_key());
    let known = line("@cert-authority", "*", &authority);
    for principals in [
        &["other.lab.example"][..],
        &["lab.example", "node"],
        // A wildcard principal is a literal name here.
        &["*.lab.example"],
        &["*"],
        // OpenSSH reads no principals as every host. This client does not.
        &[],
    ] {
        let certificate = issue(
            &authority,
            &host,
            &Issue {
                principals,
                ..Issue::default()
            },
        );
        assert_eq!(
            verdict(&known, 22, &certificate),
            Err(CertificateRefusal::WrongPrincipal),
            "{principals:?}"
        );
    }
    let listed = issue(
        &authority,
        &host,
        &Issue {
            principals: &["10.0.0.7", "node", HOST],
            ..Issue::default()
        },
    );
    assert_eq!(verdict(&known, 22, &listed), Ok(()));
}

#[test]
fn a_certificate_outside_its_validity_window_is_refused() {
    let (authority, host) = (fresh_key(), fresh_key());
    let known = line("@cert-authority", "*", &authority);
    let window = |valid_after, valid_before| {
        let certificate = issue(
            &authority,
            &host,
            &Issue {
                valid_after,
                valid_before,
                ..Issue::default()
            },
        );
        verdict(&known, 22, &certificate)
    };
    assert_eq!(
        window(NOW - 120, NOW - 60),
        Err(CertificateRefusal::Expired)
    );
    // `valid before` is exclusive and `valid after` inclusive.
    assert_eq!(window(NOW - 120, NOW), Err(CertificateRefusal::Expired));
    assert_eq!(window(NOW - 120, NOW + 1), Ok(()));
    assert_eq!(window(NOW, NOW + 60), Ok(()));
    assert_eq!(
        window(NOW + 1, NOW + 60),
        Err(CertificateRefusal::NotYetValid)
    );
}

#[test]
fn a_user_certificate_or_one_with_critical_options_is_not_a_host_certificate() {
    let (authority, host) = (fresh_key(), fresh_key());
    let known = line("@cert-authority", "*", &authority);
    let user = issue(
        &authority,
        &host,
        &Issue {
            cert_type: CertType::User,
            ..Issue::default()
        },
    );
    assert_eq!(
        verdict(&known, 22, &user),
        Err(CertificateRefusal::NotAHostCertificate)
    );
    let constrained = issue(
        &authority,
        &host,
        &Issue {
            critical_option: true,
            ..Issue::default()
        },
    );
    assert_eq!(
        verdict(&known, 22, &constrained),
        Err(CertificateRefusal::CriticalOptions)
    );
}

#[test]
fn a_certificate_altered_after_signing_is_refused() {
    let (authority, host) = (fresh_key(), fresh_key());
    let known = line("@cert-authority", "*", &authority);
    let certificate = issue(&authority, &host, &Issue::default());
    let mut bytes = certificate.to_bytes().unwrap();
    let at = bytes
        .windows(b"fixture-key-id".len())
        .position(|window| window == b"fixture-key-id")
        .expect("the key id is in the encoding");
    bytes[at] = b'F';
    let altered = Certificate::from_bytes(&bytes).unwrap();
    assert_eq!(altered.key_id(), "Fixture-key-id");
    assert_eq!(
        verdict(&known, 22, &altered),
        Err(CertificateRefusal::BadSignature)
    );
}

#[test]
fn a_revoked_key_or_authority_is_refused_even_where_it_is_trusted() {
    let (authority, host, other) = (fresh_key(), fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    let trusted = line("@cert-authority", "*", &authority);
    for revoked in [&authority, &host] {
        let known = format!("{trusted}{}", line("@revoked", "*", revoked));
        assert_eq!(
            verdict(&known, 22, &certificate),
            Err(CertificateRefusal::Revoked)
        );
        // The order of the lines does not matter.
        let known = format!("{}{trusted}", line("@revoked", "*.lab.example", revoked));
        assert_eq!(
            verdict(&known, 22, &certificate),
            Err(CertificateRefusal::Revoked)
        );
    }
    // A revocation of another key, or for other hosts, does not apply.
    for unrelated in [
        line("@revoked", "*", &other),
        line("@revoked", "*.other.example", &authority),
    ] {
        assert_eq!(
            verdict(&format!("{trusted}{unrelated}"), 22, &certificate),
            Ok(())
        );
    }
}

#[test]
fn authorities_are_read_from_every_file_that_can_be_read_whole() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    let dir = ScratchDir::new("ssh-host-ca");
    let (empty, known, missing, huge) = (
        dir.path().join("empty"),
        dir.path().join("known_hosts"),
        dir.path().join("missing"),
        dir.path().join("huge"),
    );
    let authority_line = line("@cert-authority", "*.lab.example", &authority);
    fs::write(&empty, "").unwrap();
    fs::write(&known, &authority_line).unwrap();
    // The authority is in the first megabyte, and a revocation could be past
    // it: a file that is not read whole is not read at all.
    fs::write(&huge, format!("{authority_line}{}", "#\n".repeat(1 << 19))).unwrap();

    let none = Authorities::load(&[], HOST, 3022);
    assert!(!none.any());
    let read = Authorities::load(&[missing.clone(), empty.clone(), known.clone()], HOST, 3022);
    assert!(read.any());
    assert_eq!(read.verify(&certificate, HOST, NOW), Ok(()));
    for files in [
        vec![missing],
        vec![empty],
        vec![huge.clone()],
        vec![known.clone(), huge],
        vec![known, dir.path().to_owned()],
        vec![dir.path().to_owned()],
    ] {
        let read = Authorities::load(&files, HOST, 3022);
        assert!(!read.any(), "{files:?}");
        assert_eq!(
            read.verify(&certificate, HOST, NOW),
            Err(CertificateRefusal::NoAuthority)
        );
    }
}

#[test]
fn each_refusal_has_its_own_byte() {
    for (index, refusal) in CertificateRefusal::ALL.into_iter().enumerate() {
        assert_eq!(usize::from(refusal.as_u8()), index);
        assert_eq!(CertificateRefusal::from_u8(refusal.as_u8()), Some(refusal));
    }
    assert_eq!(CertificateRefusal::from_u8(10), None);
    assert_eq!(CertificateRefusal::from_u8(u8::MAX), None);
}

#[test]
fn hashed_revoked_hostnames_match_for_plain_and_non_default_ports() {
    let (authority, host) = (fresh_key(), fresh_key());
    let certificate = issue(&authority, &host, &Issue::default());
    let trusted = line("@cert-authority", "*", &authority);
    let hashed_default = "|1|Fy3O83uxtNr9TIHpyiOqO+yfP7w=|fIzOWN04CElHryMokyK9Sn46oKw=";
    let hashed_port_3022 = "|1|+/b27STSx4qPZAF4sNYtXAMGeh4=|jIgJnwbxSfl0MO913BKGP9p3OC4=";
    let hashed_other = "|1|JVKG/tUWG94RoVQ6WP13jVBATX4=|rFqQWQJ3W58o4QS7rjUYqPAbKB0=";

    let revoked_default = format!("{trusted}{}", line("@revoked", hashed_default, &host));
    assert_eq!(
        verdict(&revoked_default, 22, &certificate),
        Err(CertificateRefusal::Revoked)
    );
    assert_eq!(
        verdict(&revoked_default, 3022, &certificate),
        Err(CertificateRefusal::Revoked)
    );

    let revoked_port = format!("{trusted}{}", line("@revoked", hashed_port_3022, &host));
    assert_eq!(
        verdict(&revoked_port, 3022, &certificate),
        Err(CertificateRefusal::Revoked)
    );
    assert_eq!(verdict(&revoked_port, 22, &certificate), Ok(()));

    let revoked_other = format!("{trusted}{}", line("@revoked", hashed_other, &host));
    assert_eq!(verdict(&revoked_other, 22, &certificate), Ok(()));
    assert_eq!(verdict(&revoked_other, 3022, &certificate), Ok(()));

    let hashed_authority = line("@cert-authority", hashed_default, &authority);
    assert_eq!(verdict(&hashed_authority, 22, &certificate), Ok(()));
    assert_eq!(verdict(&hashed_authority, 3022, &certificate), Ok(()));

    let hashed_port_authority = line("@cert-authority", hashed_port_3022, &authority);
    assert_eq!(verdict(&hashed_port_authority, 3022, &certificate), Ok(()));
    assert_eq!(
        verdict(&hashed_port_authority, 22, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );

    let hashed_other_authority = line("@cert-authority", hashed_other, &authority);
    assert_eq!(
        verdict(&hashed_other_authority, 22, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );
}

#[cfg(unix)]
#[test]
fn non_regular_fifo_known_hosts_fails_closed_without_blocking() {
    use std::process::Command;
    use std::slice;

    let dir = ScratchDir::new("ssh-host-ca-fifo");
    let fifo = dir.path().join("known_hosts.fifo");
    let status = Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo should be available on unix");
    assert!(status.success(), "mkfifo failed: {status}");
    let read = Authorities::load(slice::from_ref(&fifo), HOST, 22);
    assert!(read.failed());
    assert_eq!(read.failed_file(), Some(fifo.as_path()));
    assert!(!read.any());
}

#[test]
fn plain_host_keys_support_wildcards_tabs_hashes_multi_file_matches_and_exact_sources() {
    let (key_a, key_b) = (fresh_key(), fresh_key());
    let encoded_a = key_a.public_key().to_openssh().unwrap();
    let encoded_b = key_b.public_key().to_openssh().unwrap();
    let dir = ScratchDir::new("ssh-host-ca-plain");
    let first = dir.path().join("first_kh");
    let second = dir.path().join("second_kh");

    fs::write(&first, format!("*.lab.example\t{encoded_a}\n")).unwrap();
    fs::write(
        &second,
        format!("|1|Fy3O83uxtNr9TIHpyiOqO+yfP7w=|fIzOWN04CElHryMokyK9Sn46oKw= {encoded_b}\n"),
    )
    .unwrap();

    let combined = Authorities::load(&[first.clone(), second.clone()], HOST, 22);
    assert!(!combined.failed());
    assert!(combined.has_plain_key());
    assert!(combined.matches_plain_key(key_a.public_key().key_data()));
    assert!(combined.matches_plain_key(key_b.public_key().key_data()));

    let key_c = fresh_key();
    assert!(!combined.matches_plain_key(key_c.public_key().key_data()));
    assert_eq!(combined.plain_conflict_file(), Some(first.as_path()));

    let port_3022 = Authorities::load(&[first.clone(), second.clone()], HOST, 3022);
    assert!(!port_3022.has_plain_key());

    fs::write(&second, format!("@revoked * {encoded_b}\n")).unwrap();
    let revoked = Authorities::load(&[first, second.clone()], HOST, 22);
    assert!(revoked.is_revoked(key_b.public_key().key_data()));
    assert_eq!(
        revoked.revoked_file(key_b.public_key().key_data()),
        Some(second.as_path())
    );

    let cert = issue(&key_a, &key_b, &Issue::default());
    let cert_openssh = cert.to_openssh().unwrap();
    let cert_revoked_known = format!(
        "{}@revoked * {cert_openssh}\n",
        line("@cert-authority", "*", &key_a)
    );
    assert_eq!(
        verdict(&cert_revoked_known, 22, &cert),
        Err(CertificateRefusal::Revoked)
    );
    let mut plain_cert_revoked = Authorities::default();
    plain_cert_revoked.read(&cert_revoked_known, HOST, 22);
    assert!(plain_cert_revoked.is_revoked(key_b.public_key().key_data()));
}

#[test]
fn port_specific_authority_exclusions_block_bare_host_fallback() {
    let authority = fresh_key();
    let host_key = fresh_key();
    let certificate = issue(&authority, &host_key, &Issue::default());

    let port_excluded = line("@cert-authority", &format!("*,![{HOST}]:3022"), &authority);
    assert!(!authorities(&port_excluded, 3022).any());
    assert_eq!(
        verdict(&port_excluded, 3022, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );
    assert_eq!(verdict(&port_excluded, 22, &certificate), Ok(()));

    let domain_excluded = line("@cert-authority", "*,!*.lab.example", &authority);
    assert!(!authorities(&domain_excluded, 3022).any());
    assert_eq!(
        verdict(&domain_excluded, 3022, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );

    let trusted = line("@cert-authority", "*", &authority);
    let port_revoked_bare_negated = format!(
        "{trusted}{}",
        line("@revoked", &format!("[{HOST}]:3022,!{HOST}"), &host_key)
    );
    assert_eq!(
        verdict(&port_revoked_bare_negated, 3022, &certificate),
        Err(CertificateRefusal::Revoked)
    );
    assert_eq!(
        verdict(&port_revoked_bare_negated, 22, &certificate),
        Ok(())
    );

    let wild_revoked_bare_negated = format!(
        "{trusted}{}",
        line("@revoked", &format!("*,!{HOST}"), &host_key)
    );
    assert_eq!(
        verdict(&wild_revoked_bare_negated, 3022, &certificate),
        Err(CertificateRefusal::Revoked)
    );
    assert_eq!(
        verdict(&wild_revoked_bare_negated, 22, &certificate),
        Ok(())
    );

    let wild_revoked_port_negated = format!(
        "{trusted}{}",
        line("@revoked", &format!("*,![{HOST}]:3022"), &host_key)
    );
    assert_eq!(
        verdict(&wild_revoked_port_negated, 3022, &certificate),
        Err(CertificateRefusal::Revoked)
    );
    assert_eq!(
        verdict(&wild_revoked_port_negated, 22, &certificate),
        Err(CertificateRefusal::Revoked)
    );

    let short_salt_authority = line(
        "@cert-authority",
        "|1|eA==|K1g3AybEnZWk6WV12Gu8HIpRqbs=",
        &authority,
    );
    assert!(!authorities(&short_salt_authority, 22).any());
    assert_eq!(
        verdict(&short_salt_authority, 22, &certificate),
        Err(CertificateRefusal::NoAuthority)
    );
}

#[test]
fn corrupt_matching_plain_and_revoked_records_fail_closed() {
    use std::slice;

    let authority = fresh_key();
    let host_key = fresh_key();
    let blob = host_key
        .public_key()
        .to_openssh()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .to_owned();
    let dir = ScratchDir::new("ssh-host-ca-corrupt");

    for (name, content) in [
        (
            "truncated-revoked",
            format!("@revoked {HOST} ssh-ed25519\n"),
        ),
        (
            "bad-revoked-blob",
            format!("@revoked {HOST} ssh-ed25519 not-valid-base64!\n"),
        ),
        (
            "revoked-alg-mismatch",
            format!("@revoked {HOST} ssh-rsa {blob}\n"),
        ),
        (
            "bad-revoked-cert",
            format!("@revoked {HOST} ssh-ed25519-cert-v01@openssh.com not-a-cert\n"),
        ),
        ("bare-revoked", "@revoked\n".to_owned()),
        ("bare-authority", "@cert-authority\n".to_owned()),
        (
            "truncated-authority",
            format!("@cert-authority {HOST} ssh-ed25519\n"),
        ),
        (
            "bad-authority-blob",
            format!("@cert-authority {HOST} ssh-ed25519 not-valid-base64!\n"),
        ),
        (
            "authority-alg-mismatch",
            format!("@cert-authority {HOST} ssh-rsa {blob}\n"),
        ),
        ("truncated-plain", format!("{HOST} ssh-ed25519\n")),
        (
            "bad-plain-blob",
            format!("{HOST} ssh-ed25519 not-valid-base64!\n"),
        ),
        ("plain-alg-mismatch", format!("{HOST} ssh-rsa {blob}\n")),
        (
            "plain-trailing-blob-bytes",
            format!("{HOST} ssh-ed25519 {blob}AAAA\n"),
        ),
        (
            "authority-trailing-blob-bytes",
            format!("@cert-authority {HOST} ssh-ed25519 {blob}AAAA\n"),
        ),
        (
            "revoked-trailing-blob-bytes",
            format!("@revoked {HOST} ssh-ed25519 {blob}AAAA\n"),
        ),
    ] {
        let path = dir.path().join(name);
        let with_ca = format!("{}{content}", line("@cert-authority", "*", &authority));
        fs::write(&path, &with_ca).unwrap();
        let loaded = Authorities::load(slice::from_ref(&path), HOST, 22);
        assert!(loaded.failed(), "{name} must fail closed");
        assert_eq!(loaded.failed_file(), Some(path.as_path()), "{name}");
        assert!(!loaded.any(), "{name} must not expose partial authorities");

        let mut locked = fs::File::open(&path).unwrap();
        let locked_loaded =
            Authorities::load_with_locked_first(&mut locked, slice::from_ref(&path), HOST, 22);
        assert!(
            locked_loaded.failed(),
            "{name} locked load must fail closed"
        );
    }

    let unrelated = dir.path().join("unrelated-corrupt");
    fs::write(
        &unrelated,
        format!(
            "{}other.example ssh-ed25519 corrupt\n@revoked other.example ssh-ed25519\n",
            line("@cert-authority", "*", &authority)
        ),
    )
    .unwrap();
    let loaded = Authorities::load(slice::from_ref(&unrelated), HOST, 22);
    assert!(!loaded.failed());
    assert!(loaded.any());
}
