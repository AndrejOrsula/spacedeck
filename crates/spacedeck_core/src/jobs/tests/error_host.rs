//! Every host-attributed job client error names the host it happened on.

use crate::session::SessionError;

use super::super::JobClientError;

/// Each variant that carries a host reports exactly that host, and wrapped
/// failures report their source's host.
#[test]
fn every_host_attributed_error_reports_its_own_host() {
    let h = || "target".to_owned();
    let t = || "text".to_owned();
    let mut cases = protocol_errors(&h, &t);
    cases.extend([
        JobClientError::JobsDegraded {
            host: h(),
            reason: t(),
        },
        JobClientError::JobsUnsupported {
            host: h(),
            reason: t(),
        },
        JobClientError::NoMachineId { host: h() },
        JobClientError::IdentityMismatch {
            host: h(),
            field: "machine_id",
            expected: t(),
            probed: t(),
        },
        JobClientError::GangHostClosed {
            rank: 0,
            host: h(),
            reason: t(),
        },
        JobClientError::TooManyTenants {
            host: h(),
            running: 2,
            cap: 1,
        },
        JobClientError::NoCapacity {
            host: h(),
            wanted: 1,
        },
        JobClientError::TenantLeaseIndeterminate { host: h(), cap: 1 },
        JobClientError::LaunchIndeterminate {
            id: t(),
            host: h(),
            reason: t(),
        },
        JobClientError::ManifestStoreIndeterminate {
            host: h(),
            reason: t(),
        },
        JobClientError::IdempotencyConflict {
            id: t(),
            host: h(),
            reason: t(),
        },
        JobClientError::NoSuchJob {
            id: t(),
            host: h(),
            message: t(),
        },
        JobClientError::SchemaMismatch {
            id: t(),
            host: h(),
            found: t(),
            expected: "schema",
        },
        JobClientError::CorruptMetadata {
            id: t(),
            host: h(),
            message: t(),
        },
        JobClientError::PartialGangLaunch {
            submission_id: t(),
            acknowledged: Vec::new(),
            source: Box::new(JobClientError::NoMachineId { host: h() }),
        },
        JobClientError::GangCleanupUnresolved {
            submission_id: t(),
            source: Box::new(JobClientError::NoMachineId { host: h() }),
            unresolved: 1,
            first_job_id: t(),
            reason: t(),
        },
    ]);
    for error in cases {
        assert_eq!(error.host(), Some("target"), "{error:?}");
    }
}

/// Session, workflow, authority, record and sidecar errors naming `h()`.
fn protocol_errors(h: &dyn Fn() -> String, t: &dyn Fn() -> String) -> Vec<JobClientError> {
    vec![
        JobClientError::from(SessionError::NotLocal { host: h() }),
        JobClientError::from(SessionError::MalformedPeek {
            host: h(),
            reason: t(),
        }),
        JobClientError::WorkflowInvalid {
            host: h(),
            reason: t(),
        },
        JobClientError::WorkflowFenceFailed {
            host: h(),
            reason: t(),
        },
        JobClientError::AuthorityIdentityMismatch {
            host: h(),
            found: t(),
            expected: t(),
        },
        JobClientError::TokenProtocol {
            host: h(),
            message: t(),
        },
        JobClientError::TokenAuthorityUnavailable {
            host: h(),
            message: t(),
        },
        JobClientError::SubmissionRecordUnavailable {
            host: h(),
            message: t(),
        },
        JobClientError::SubmissionRecordConflict {
            host: h(),
            expected: t(),
            actual: t(),
        },
        JobClientError::SubmissionRecordProtocol {
            host: h(),
            message: t(),
        },
        JobClientError::ManifestReadProtocol {
            host: h(),
            message: t(),
        },
        JobClientError::RunSidecarUnavailable {
            host: h(),
            message: t(),
        },
        JobClientError::RunSidecarProtocol {
            host: h(),
            message: t(),
        },
        JobClientError::RunRecordConflict {
            host: h(),
            expected_revision: 1,
            expected_digest: t(),
            actual_revision: 2,
            actual_digest: t(),
        },
    ]
}

/// Failures that happen before any host is chosen name none.
#[test]
fn errors_before_any_host_name_none() {
    let cases = [
        JobClientError::from(SessionError::MalformedTarget {
            text: "x".to_owned(),
        }),
        JobClientError::TokenAuthorityRequired,
        JobClientError::LogFollowZeroBytes,
    ];
    for error in cases {
        assert_eq!(error.host(), None, "{error:?}");
    }
}
