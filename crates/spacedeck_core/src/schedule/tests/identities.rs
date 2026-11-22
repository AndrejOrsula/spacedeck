//! A submission captures each candidate's target identity from a fresh probe.

use std::sync::atomic;
use std::sync::atomic::AtomicUsize;

use crate::inventory::Host;
use crate::jobs::{JobClient, JobClientError};
use crate::schedule::error::SubmitError;
use crate::schedule::record;
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

/// Answers every request with one probe body and counts the requests.
struct Probe {
    stdout: String,
    calls: AtomicUsize,
}

impl Probe {
    fn answering(machine_id: Option<&str>) -> Self {
        let machine_id = machine_id.map_or_else(String::new, |id| format!("machine_id={id}\n"));
        Self {
            stdout: format!(
                "uname=Linux x86_64\nhost=target\nsh=yes\nsetsid=yes\nsetsid_wait=yes\n\
                 base64=-d\nsha256=sha256sum\nproc=yes\n{machine_id}\
                 boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365\nlinger=no\n\
                 kill_user_processes=false\nkill_user_conf=\ngpu=none\nnproc=8\n\
                 path=/usr/bin:/bin\nhome=/home/fixture\n"
            ),
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(atomic::Ordering::SeqCst)
    }
}

impl Transport for Probe {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let stdout = self.stdout.clone();
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

const MACHINE: &str = "0ba87995b8474f18aa3247f3398085f8";
/// The state root a host's configured base resolves to for [`MACHINE`].
const ROOT: &str = "/srv/spacedeck-state/0ba87995b8474f18aa3247f3398085f8";

fn target(name: &str, addr: &str) -> Host {
    let mut host = super::host(name, &[], 1);
    host.addr = addr.to_owned();
    host.state_root = Some("/srv/spacedeck-state".to_owned());
    host
}

fn client_error(result: Result<Vec<impl Sized>, SubmitError>) -> JobClientError {
    match result {
        Err(SubmitError::Client(error)) => error,
        Err(other) => panic!("expected a client error, got {other:?}"),
        Ok(_) => panic!("expected a refusal"),
    }
}

#[tokio::test]
async fn each_candidate_identity_comes_from_a_fresh_probe_of_that_host() {
    let probe = Probe::answering(Some("0ba87995b8474f18aa3247f3398085f8"));
    let client = JobClient::new(&probe);
    let hosts = [target("alpha", "alpha.test"), target("beta", "beta.test")];
    let identities = record::capture_submission_host_identities(&client, &hosts)
        .await
        .unwrap();
    let seen: Vec<_> = identities
        .iter()
        .map(|identity| {
            (
                identity.name.as_str(),
                identity.addr.as_str(),
                identity.machine_id.as_str(),
                identity.state_root.as_str(),
                identity.local_identity.is_none(),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [
            ("alpha", "alpha.test", MACHINE, ROOT, true),
            ("beta", "beta.test", MACHINE, ROOT, true),
        ]
    );
    let after_first = probe.calls();
    record::capture_submission_host_identities(&client, &hosts[..1])
        .await
        .unwrap();
    assert!(
        probe.calls() > after_first,
        "a cached probe was trusted at the identity boundary"
    );
}

#[tokio::test]
async fn a_candidate_without_a_usable_identity_refuses_the_capture() {
    let anonymous = Probe::answering(None);
    let client = JobClient::new(&anonymous);
    let error = client_error(
        record::capture_submission_host_identities(&client, &[target("alpha", "alpha.test")]).await,
    );
    assert!(
        matches!(&error, JobClientError::NoMachineId { host } if host == "alpha"),
        "{error:?}"
    );

    let probe = Probe::answering(Some("0ba87995b8474f18aa3247f3398085f8"));
    let client = JobClient::new(&probe);
    let error = client_error(
        record::capture_submission_host_identities(&client, &[target("alpha", "alpha\ttest")])
            .await,
    );
    assert!(
        matches!(&error, JobClientError::SubmissionRecordProtocol { host, .. } if host == "alpha"),
        "{error:?}"
    );

    let mut local = target("alpha", "alpha.test");
    local.local = true;
    let error = client_error(record::capture_submission_host_identities(&client, &[local]).await);
    assert!(
        error
            .to_string()
            .contains("local inventory host has no local transport approval identity"),
        "{error}"
    );
}
