//! Fixtures shared by the job verbs' tests.

use spacedeck::Host;

pub(super) fn test_host(name: &str) -> Host {
    Host {
        name: name.to_string(),
        addr: name.to_string(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

pub(super) const FOLLOW_JOB_ID: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";

/// A host that refuses every connection. The first exec a client makes
/// is the capability probe, so nothing gets as far as a script.
pub(super) struct RefusingTransport;

impl spacedeck::transport::Transport for RefusingTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        Box::pin(async move {
            Err(spacedeck::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "connection refused".to_owned(),
            })
        })
    }
}
