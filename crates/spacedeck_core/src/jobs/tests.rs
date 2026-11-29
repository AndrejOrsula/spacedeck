//! Job client unit tests: shared fixtures, cancel selection, contexts and submission.

use base64::Engine as _;

use crate::capability::JobSupport;
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, PollReport, StateRoot};
use crate::launch::LaunchSpec;
use crate::manifest::RenderedCommand;
use crate::render::WireCommand;
use crate::transport::{Transport, TransportError};

use super::{
    CancelError, CancelOutcome, CancelSelector, HostContext, JobClient, JobClientError, Occupancy,
    SubmitRequest,
};

use super::meta::{META_UNREADABLE_EXIT, existing_job_probe_script, state_root_walk};
use super::submit::SlotClaim;
use super::{cancel, clock, submit};
use crate::capability::Capabilities;
#[cfg(unix)]
use crate::job;
use crate::ops::ReadBounds;
use crate::render::Script;
use crate::run::RunId;
use crate::session::SessionError;
use crate::transport::{BoxFuture, ExecOutcome};
use crate::workflow::{Lease, Response};
use crate::{contract, launch, render, workflow};
use base64::engine::general_purpose;
use std::collections::BTreeMap;
#[cfg(unix)]
use std::fs::Permissions;
#[cfg(unix)]
use std::os::unix;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::Command;
#[cfg(unix)]
use std::process::Stdio;
use std::sync::atomic;
use std::sync::atomic::AtomicUsize;
#[cfg(unix)]
use std::thread;
use std::time::Duration;
use std::{fs, process, slice};

mod error_host;
mod gang_hostfile;
mod gang_validation;
mod logs;
mod meta;
mod scripted;

#[test]
fn error_host_identifies_where_the_failure_occurred() {
    let unreachable = || TransportError::Unreachable {
        host: "authority".to_owned(),
        message: "timed out".to_owned(),
    };
    let cases = [
        (JobClientError::from(unreachable()), Some("authority")),
        (
            JobClientError::from(SessionError::NoSuchSession {
                host: "target".to_owned(),
                name: "worker".to_owned(),
            }),
            Some("target"),
        ),
        (
            JobClientError::from(SessionError::Transport {
                host: "target".to_owned(),
                name: "worker".to_owned(),
                source: unreachable(),
            }),
            Some("authority"),
        ),
        (JobClientError::from(SessionError::EmptyName), None),
        (
            JobClientError::AcknowledgedRunProgress {
                run_id: RunId::parse("a".repeat(64)).unwrap(),
                member_id: "member".to_owned(),
                job_id: "job".to_owned(),
                host: "target".to_owned(),
                source: Box::new(JobClientError::from(unreachable())),
            },
            Some("authority"),
        ),
        (
            JobClientError::MemoryLimitUnavailable {
                host: "target".to_owned(),
            },
            Some("target"),
        ),
        (JobClientError::RunAuthorityRequired, None),
    ];
    for (error, expected) in cases {
        assert_eq!(error.host(), expected, "{error}");
    }
}

/// Exactly one selector, on every face. Two is as much a mistake as none:
/// a call naming both a manifest and a gang has no answer that is not a
/// guess about which the caller meant.
#[test]
fn a_cancel_names_exactly_one_thing() {
    assert_eq!(
        CancelSelector::try_from_parts(None, None, None, false).unwrap_err(),
        CancelError::Selector
    );
    assert_eq!(
        CancelSelector::try_from_parts(None, Some("sweep"), Some("gang-1"), false).unwrap_err(),
        CancelError::Selector
    );
    assert_eq!(
        CancelSelector::try_from_parts(None, Some("sweep"), None, true).unwrap_err(),
        CancelError::Selector
    );

    assert_eq!(
        CancelSelector::try_from_parts(None, Some("sweep"), None, false).unwrap(),
        CancelSelector::Manifest("sweep".to_owned())
    );
    assert_eq!(
        CancelSelector::try_from_parts(None, None, Some("g"), false).unwrap(),
        CancelSelector::Gang("g".to_owned())
    );
    assert_eq!(
        CancelSelector::try_from_parts(None, None, None, true).unwrap(),
        CancelSelector::AllMine
    );

    // A job id is parsed here, so a face refuses "sd-oops" before it polls
    // a fleet for it.
    assert!(matches!(
        CancelSelector::try_from_parts(Some("not-an-id"), None, None, false).unwrap_err(),
        CancelError::Job(_)
    ));
}

/// Every face puts this into a sentence, so each form has to read as one.
#[test]
fn a_selector_describes_itself() {
    assert_eq!(
        CancelSelector::Manifest("sweep".to_owned()).describe(),
        "manifest sweep"
    );
    assert_eq!(
        CancelSelector::Gang("g-1".to_owned()).describe(),
        "gang g-1"
    );
    assert_eq!(CancelSelector::AllMine.describe(), "every job of yours");
}

/// A poll carries labels after the target-side writer has removed control
/// characters and surrounding whitespace. Selector descriptions retain
/// the caller's spelling, while matching uses the same normalized label
/// the poll parser stores. Terminal jobs remain excluded for group
/// selectors.
#[tokio::test]
async fn cancel_manifest_and_gang_selectors_match_normalized_poll_labels() {
    let live = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let terminal = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEF").unwrap();
    let unrelated = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEG").unwrap();
    let transport = NormalizedSelectorTransport {
        calls: AtomicUsize::new(0),
        live: live.clone(),
        terminal: terminal.clone(),
        unrelated: unrelated.clone(),
    };
    let client = JobClient::new(&transport);
    let host = follow_host();
    let parsed = PollReport::parse(&format!(
        "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\njob\t{live}\tlaunching\t\tyes,yes\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365 1\tmanifest \tgang \tno\t\tliveness=ok\njob\t{terminal}\texited:0\t\tno,no\t\tmanifest \tgang \tno\t\tliveness=ok\njob\t{unrelated}\trunning\t42\tyes,yes\t\telsewhere\telsewhere\tno\t\tliveness=ok\npoll_complete\t3\n"
    ))
    .unwrap();
    assert_eq!(parsed.jobs[0].manifest.as_deref(), Some("manifest"));
    assert_eq!(parsed.jobs[0].gang.as_deref(), Some("gang"));

    let manifest = CancelSelector::Manifest("manifest ".to_owned());
    assert_eq!(manifest.describe(), "manifest manifest ");
    let resolution = super::resolve_cancel(
        &client,
        slice::from_ref(&host),
        &manifest,
        ReadBounds::new(1, Duration::ZERO),
    )
    .await;
    assert!(resolution.unreachable.is_empty());
    assert_eq!(resolution.targets.len(), 1);
    assert_eq!(resolution.targets[0].job_id, live);

    let gang = CancelSelector::Gang("gang ".to_owned());
    assert_eq!(gang.describe(), "gang gang ");
    let resolution = super::resolve_cancel(
        &client,
        slice::from_ref(&host),
        &gang,
        ReadBounds::new(1, Duration::ZERO),
    )
    .await;
    assert!(resolution.unreachable.is_empty());
    assert_eq!(resolution.targets.len(), 1);
    assert_eq!(resolution.targets[0].job_id, live);

    let resolution = super::resolve_cancel(
        &client,
        slice::from_ref(&host),
        &CancelSelector::AllMine,
        ReadBounds::new(1, Duration::ZERO),
    )
    .await;
    let job_ids: Vec<_> = resolution
        .targets
        .into_iter()
        .map(|target| target.job_id)
        .collect();
    assert_eq!(
        job_ids,
        vec![unrelated, live],
        "cancel targets have stable job order"
    );
}

/// Answers a probe, one poll naming three jobs — this manifest's, one
/// whose poll label names another manifest while its `meta.json` names
/// this one, and an unlabeled one — and one metadata batch for all three.
struct StrictManifestTransport {
    calls: AtomicUsize,
    ids: [JobId; 3],
}

impl Transport for StrictManifestTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let [ours, theirs, unlabeled] = self.ids.each_ref().map(JobId::as_str);
        let record = |id: &str, manifest: Option<&str>| {
            let mut meta: serde_json::Value = serde_json::from_str(&legacy_meta_json(id)).unwrap();
            if let Some(manifest) = manifest {
                meta["manifest_id"] = serde_json::json!(manifest);
            }
            general_purpose::STANDARD.encode(meta.to_string())
        };
        let stdout = match call {
            0 => follow_probe().stdout,
            1 => format!(
                "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\n\
                 job\t{ours}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
                 job\t{theirs}\texited:0\t\tno,no\t\tother\t\tno\t\tliveness=ok\n\
                 job\t{unlabeled}\texited:0\t\tno,no\t\t\t\tno\t\tliveness=ok\n\
                 poll_complete\t3\n"
            ),
            2 => format!(
                "meta-batch-v1\nrecord\t{ours}\tpresent\t{}\nrecord\t{theirs}\tpresent\t{}\nrecord\t{unlabeled}\tpresent\t{}\ncount\t3\ncomplete\n",
                record(ours, Some("sweep")),
                record(theirs, Some("sweep")),
                record(unlabeled, None),
            ),
            _ => panic!("unexpected manifest transport request {call}"),
        };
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

#[tokio::test]
async fn gang_approval_reads_every_record_in_one_batch_and_trusts_only_metadata() {
    let transport = StrictManifestTransport {
        calls: AtomicUsize::new(0),
        ids: [
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap(),
            JobId::parse("sd-01JTESTTESTTESTTESTTESTTEC").unwrap(),
        ],
    };
    let client = JobClient::new(&transport);
    let jobs = client
        .jobs_of_manifest_strict(&[follow_host()], "sweep", Duration::ZERO)
        .await
        .unwrap();
    // The mislabeled job is still a member: its record says so.
    let members: Vec<_> = jobs.iter().map(|job| &job.meta.job_id).collect();
    assert_eq!(members, [&transport.ids[0], &transport.ids[1]], "{jobs:?}");
    // Probe, poll, one metadata batch: no read per job.
    assert_eq!(transport.calls.load(atomic::Ordering::SeqCst), 3);
}

/// Answers a probe, a poll naming one job, a metadata batch calling that
/// job's record unreadable, and the single read that follows it.
struct UnreadableManifestTransport {
    calls: AtomicUsize,
    id: JobId,
}

impl Transport for UnreadableManifestTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let id = self.id.as_str();
        let (exit, stdout, stderr) = match call {
            0 => (Some(0), follow_probe().stdout, String::new()),
            1 => (
                Some(0),
                format!(
                    "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\n\
                     job\t{id}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
                     poll_complete\t1\n"
                ),
                String::new(),
            ),
            2 => (
                Some(0),
                format!("meta-batch-v1\nrecord\t{id}\tunreadable\ttype\ncount\t1\ncomplete\n"),
                String::new(),
            ),
            3 => (
                Some(META_UNREADABLE_EXIT),
                String::new(),
                format!("/state/jobs/{id}/meta.json is not a regular file"),
            ),
            _ => panic!("unexpected manifest transport request {call}"),
        };
        Box::pin(async move {
            Ok(ExecOutcome {
                exit,
                stdout,
                stderr,
                truncated: false,
            })
        })
    }
}

/// The batch only classifies an unreadable record; the failure gang
/// approval reports is the single read's, naming what the target saw, as
/// it was when every record was read on its own.
#[tokio::test]
async fn gang_approval_reports_an_unreadable_record_as_its_own_read_does() {
    let transport = UnreadableManifestTransport {
        calls: AtomicUsize::new(0),
        id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
    };
    let client = JobClient::new(&transport);
    let error = client
        .jobs_of_manifest_strict(&[follow_host()], "sweep", Duration::ZERO)
        .await
        .unwrap_err();
    let JobClientError::CorruptMetadata { id, message, .. } = &error else {
        panic!("expected corrupt metadata, got {error:?}");
    };
    assert_eq!(id, transport.id.as_str());
    assert_eq!(
        message,
        &format!(
            "the record exists but could not be read: /state/jobs/{}/meta.json is not a \
             regular file",
            transport.id
        )
    );
    assert_eq!(transport.calls.load(atomic::Ordering::SeqCst), 4);
}

/// Answers a probe, then each manifest read with `reply`.
struct ManifestReplyTransport {
    calls: AtomicUsize,
    reply: &'static str,
}

impl Transport for ManifestReplyTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let stdout = if call == 0 {
            follow_probe().stdout
        } else {
            self.reply.to_owned()
        };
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

/// A host that answered "found" with data that does not decode has not said
/// the manifest is absent, so the counted search names it rather than
/// answering "missing". A plain absent answer stays
/// missing.
#[tokio::test]
async fn a_manifest_read_that_does_not_decode_is_unanswered_not_missing() {
    for reply in [
        "result=found\ndata=!!not-base64!!\n",
        "result=found\n",
        "something else\n",
    ] {
        let transport = ManifestReplyTransport {
            calls: AtomicUsize::new(0),
            reply,
        };
        let client = JobClient::new(&transport);
        let search = client
            .find_manifest_counted(&[follow_host()], "sweep")
            .await;
        let super::ManifestSearch::Unanswered(unanswered) = &search else {
            panic!("{reply:?}: expected an unanswered host, got {search:?}");
        };
        assert_eq!(unanswered.len(), 1, "{reply:?}: {unanswered:?}");
        assert_eq!(unanswered[0].host, follow_host().name, "{reply:?}");
    }
    let transport = ManifestReplyTransport {
        calls: AtomicUsize::new(0),
        reply: "result=absent\n",
    };
    let client = JobClient::new(&transport);
    let search = client
        .find_manifest_counted(&[follow_host()], "sweep")
        .await;
    assert!(
        matches!(search, super::ManifestSearch::Missing),
        "{search:?}"
    );
}

struct NormalizedSelectorTransport {
    calls: AtomicUsize,
    live: JobId,
    terminal: JobId,
    unrelated: JobId,
}

struct UnknownBootMissingMetaTransport {
    calls: AtomicUsize,
    id: JobId,
}

impl Transport for UnknownBootMissingMetaTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let id = self.id.clone();
        Box::pin(async move {
            if call == 0 {
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: follow_probe().stdout,
                    stderr: String::new(),
                    truncated: false,
                });
            }
            if call == 2 {
                // The batched metadata read: the target reports the record
                // absent in its frame rather than merely answering nothing.
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: format!("meta-batch-v1\nrecord\t{id}\tabsent\ncount\t1\ncomplete\n"),
                    stderr: String::new(),
                    truncated: false,
                });
            }
            if call != 1 && call != 3 {
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: String::new(),
                    stderr: String::new(),
                    truncated: false,
                });
            }
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!(
                    "boot_id\tunknown\njob\t{id}\tlaunching\t\tno,no\tknown-boot 1234\tresume-gap\t\tno\t\tliveness=ok\npoll_complete\t1\n"
                ),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn unknown_poll_boot_keeps_missing_launch_metadata_unreadable() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let transport = UnknownBootMissingMetaTransport {
        calls: AtomicUsize::new(0),
        id: id.clone(),
    };
    let client = JobClient::new(&transport);
    let host = follow_host();

    let read = client
        .jobs_of_manifest_counted(slice::from_ref(&host), "resume-gap", 1)
        .await;
    assert!(read.unreachable.is_empty(), "{:?}", read.unreachable);
    assert!(read.jobs.is_empty(), "{:?}", read.jobs);
    assert_eq!(read.unreadable.len(), 1, "{:?}", read.unreadable);
    assert_eq!(read.unreadable[0].job_id, id);
    assert!(matches!(
        &read.unreadable[0].error,
        JobClientError::NoSuchJob { .. }
    ));
}

impl Transport for NormalizedSelectorTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::Relaxed);
        let live = self.live.clone();
        let terminal = self.terminal.clone();
        let unrelated = self.unrelated.clone();
        Box::pin(async move {
            if call == 0 {
                return Ok(follow_probe());
            }
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!(
                    "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\njob\t{live}\tlaunching\t\tyes,yes\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365 1\tmanifest \tgang \tno\t\tliveness=ok\njob\t{terminal}\texited:0\t\tno,no\t\tmanifest \tgang \tno\t\tliveness=ok\njob\t{unrelated}\trunning\t42\tyes,yes\t\telsewhere\telsewhere\tno\t\tliveness=ok\npoll_complete\t3\n"
                ),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

/// Only a failure raised before the command was started proves a
/// non-launch. A failure after the child exists must take the
/// indeterminate path that retains leases until reconciled.
#[test]
fn only_a_pre_spawn_failure_proves_the_launch_never_started() {
    let host = "h".to_owned();
    let message = "boom".to_owned();
    assert!(submit::launch_not_started(&JobClientError::Transport(
        TransportError::ExecFailed {
            host: host.clone(),
            message: message.clone(),
        }
    )));
    assert!(submit::launch_not_started(&JobClientError::Transport(
        TransportError::ChannelOpenFailed {
            host: host.clone(),
            message: message.clone(),
        }
    )));
    assert!(!submit::launch_not_started(&JobClientError::Transport(
        TransportError::PostSpawnFailed {
            host: host.clone(),
            message,
        }
    )));
    assert!(!submit::launch_not_started(&JobClientError::Transport(
        TransportError::TimedOut {
            host,
            timeout_ms: 1,
        }
    )));
}

/// A transport that answers every probe with a host that has no machine id.
struct NoIdentity {
    calls: AtomicUsize,
}

impl Transport for NoIdentity {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, atomic::Ordering::Relaxed);
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "\
uname=Linux x86_64
host=nameless
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=
boot_id=
home_fstype=nfs
home_dev=server:/exports/home
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=8
path=/usr/bin:/bin
home=/home/user
"
                .to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

/// A transport that answers a probe and counts how often it was asked.
struct CountingProbe {
    calls: AtomicUsize,
}

impl Transport for CountingProbe {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, atomic::Ordering::Relaxed);
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=32
path=/usr/bin:/bin
home=/home/user
"
                .to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

/// A probe fixture with the optional liveness tool explicitly absent.
/// Keeping the mutation at the transport boundary exercises the same
/// capability path a real submit uses, instead of only checking a warning
/// string on a hand-built capability record.
struct MissingPython3Probe {
    inner: CountingProbe,
}

impl Transport for MissingPython3Probe {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let probe = self.inner.exec(host, command, stdin);
        Box::pin(async move {
            let mut outcome = probe.await?;
            outcome.stdout.push_str("has_python3=no\n");
            Ok(outcome)
        })
    }
}

#[tokio::test]
async fn a_second_client_over_a_shared_cache_probes_nothing() {
    // What `serve` needs and did not have: a `JobClient` borrows its
    // transport, so a long-lived process builds one per request — and with
    // a cache per client, every request re-probed every host. The cache is
    // the thing that outlives the client.
    let transport = CountingProbe {
        calls: AtomicUsize::new(0),
    };
    let host = Host {
        name: "edge".to_owned(),
        addr: "edge".to_owned(),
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
    };

    let first = JobClient::new(&transport);
    first.context(&host).await.unwrap();
    let after_first = transport.calls.load(atomic::Ordering::Relaxed);
    assert_eq!(after_first, 1, "the first request has to probe");

    let second = JobClient::with_contexts(&transport, first.contexts());
    second.context(&host).await.unwrap();
    assert_eq!(
        transport.calls.load(atomic::Ordering::Relaxed),
        after_first,
        "the second request re-probed a host the first had already probed"
    );

    // And a host the cache has been told to forget is probed again, which
    // is what a changed `boot_id` triggers.
    second.forget("edge").await;
    second.context(&host).await.unwrap();
    assert_eq!(
        transport.calls.load(atomic::Ordering::Relaxed),
        after_first + 1
    );
}

#[tokio::test]
async fn a_host_with_no_machine_id_is_refused_rather_than_given_the_unknown_root() {
    // The case the design introduced the host-scoped root to prevent: this host
    // has a network `$HOME`, so a constant fallback would have put it and
    // every other id-less host on the same shared filesystem into one slot
    // tree — and each would then declare the others' jobs `lost`.
    let transport = NoIdentity {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let host = Host {
        name: "nameless".to_owned(),
        addr: "nameless".to_owned(),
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
    };
    let error = client
        .context(&host)
        .await
        .expect_err("a host with no machine id was given a state root anyway");
    assert!(
        matches!(&error, JobClientError::NoMachineId { host } if host == "nameless"),
        "{error:?}"
    );
    // And the message says what still works, because most of the tool does.
    let text = error.to_string();
    assert!(
        text.contains("Run, ping, status and sync still work"),
        "{text}"
    );
    let capabilities = client
        .capabilities(&host)
        .await
        .expect("the successful unsupported probe is cached");
    assert_eq!(capabilities.job_support(), JobSupport::Unsupported);
    assert_eq!(transport.calls.load(atomic::Ordering::Relaxed), 1);
}

#[test]
fn a_cancel_result_parses() {
    assert_eq!(
        CancelOutcome::parse("result=terminated\n"),
        CancelOutcome::Terminated
    );
    assert_eq!(
        CancelOutcome::parse("result=stale_boot\n"),
        CancelOutcome::StaleBoot
    );
    // Every path of the cancel script prints a `result=` line, a missing job
    // included (`result=no_such_job`). A blank reply is therefore not an
    // answer: reading it as "no such job" told the operator a job was gone
    // when nothing had been confirmed.
    assert_eq!(CancelOutcome::parse(""), CancelOutcome::Indeterminate);
    assert_eq!(CancelOutcome::parse("\n"), CancelOutcome::Indeterminate);
    assert_eq!(
        CancelOutcome::parse("result=no_such_job\n"),
        CancelOutcome::NoSuchJob
    );
    assert_eq!(
        CancelOutcome::parse("result=control_indeterminate\n"),
        CancelOutcome::Indeterminate
    );
    assert_eq!(
        CancelOutcome::parse("result=terminated\nresult=killed\n"),
        CancelOutcome::Indeterminate
    );
}

fn workflow_test_context(host: &str) -> workflow::Context {
    workflow::Context {
        host: host.to_owned(),
        state_base: None,
        machine_id: "machine".to_owned(),
        boot_id: "boot".to_owned(),
        lease_id: "lease".to_owned(),
        owner: "owner".to_owned(),
        operation_id: "operation".to_owned(),
        attempt_id: "attempt".to_owned(),
        source_digest: "a".repeat(64),
        parameters_digest: "b".repeat(64),
        generation: 1,
    }
}

fn workflow_test_host() -> Host {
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
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

#[tokio::test]
async fn invalid_workflow_context_is_refused_before_transport() {
    let transport = CountingProbe {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 0,
        workflow: Some(workflow_test_context("other-host")),
        workflow_stage: Some("stage".to_owned()),
        ..SubmitRequest::default()
    };

    let error = client
        .submit(&workflow_test_host(), &request)
        .await
        .expect_err("a context for another inventory host was accepted");
    assert!(matches!(error, JobClientError::WorkflowInvalid { .. }));
    assert_eq!(
        transport.calls.load(atomic::Ordering::Relaxed),
        0,
        "invalid workflow context reached the capability transport"
    );
}

#[tokio::test]
async fn submit_refuses_missing_python3_with_a_named_degradation() {
    let transport = MissingPython3Probe {
        inner: CountingProbe {
            calls: AtomicUsize::new(0),
        },
    };
    let client = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        ..SubmitRequest::default()
    };
    let error = client
        .submit(&workflow_test_host(), &request)
        .await
        .expect_err("a host without python3 needs explicit degraded consent");
    let JobClientError::JobsDegraded { reason, .. } = &error else {
        panic!("expected JobsDegraded, got {error:?}");
    };
    assert!(reason.contains("no python3"), "{reason}");
    assert!(
        error.to_string().contains("pass --allow-degraded"),
        "{error}"
    );
    assert_eq!(
        transport.inner.calls.load(atomic::Ordering::Relaxed),
        1,
        "degraded refusal must happen after the probe and before launch"
    );
}

#[tokio::test]
async fn external_work_without_workflow_context_is_refused_before_transport() {
    let transport = CountingProbe {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        workflow_external_work: true,
        ..SubmitRequest::default()
    };

    let error = client
        .submit(&workflow_test_host(), &request)
        .await
        .expect_err("external work was accepted without workflow ownership");
    assert!(matches!(
        error,
        JobClientError::WorkflowInvalid { ref reason, .. }
            if reason == "external-work policy requires a workflow context"
    ));
    assert_eq!(
        transport.calls.load(atomic::Ordering::Relaxed),
        0,
        "invalid external-work request reached the capability transport"
    );
}

/// The unsupported reason is the finding that decided the verdict.
///
/// `warnings()` lists findings in the order an operator reads them — the
/// GPU tool first — not in the order `job_support()` decides, so taking
/// its first entry named an unreadable `rocm` tool as the reason a host
/// without `setsid` could not carry jobs. The outer message already says
/// ping, status and sync still work, so the reason must not repeat it.
#[test]
fn the_unsupported_reason_names_the_deciding_finding_not_the_first_warning() {
    let context = HostContext {
        capabilities: Capabilities {
            has_setsid: false,
            has_proc: true,
            gpu_tool: Some("rocm".to_owned()),
            base64_decode_flag: Some("-d".to_owned()),
            ..Capabilities::default()
        },
        state_root: StateRoot::new("/state", "machine"),
        wire: WireCommand::default(),
    };
    assert!(
        context.capabilities.warnings()[0].contains("rocm"),
        "the fixture must put the GPU warning first to prove anything"
    );
    let error =
        JobClient::check_job_support(&workflow_test_host(), &context, &SubmitRequest::default())
            .expect_err("a host without setsid cannot carry jobs");
    let JobClientError::JobsUnsupported { reason, .. } = &error else {
        panic!("expected JobsUnsupported, got {error:?}");
    };
    assert!(reason.contains("setsid"), "{reason}");
    assert!(!reason.contains("rocm"), "{reason}");
    let message = error.to_string();
    assert_eq!(
        message.matches("ping, status and sync still work").count(),
        1,
        "{message}"
    );
}

#[test]
fn degraded_reason_names_setsid_wait_and_python3_together() {
    let mut capabilities = Capabilities {
        has_setsid: true,
        has_proc: true,
        setsid_wait: false,
        machine_id: Some("machine".to_owned()),
        base64_decode_flag: Some("-d".to_owned()),
        ..Capabilities::default()
    };
    capabilities.tools.insert("python3".to_owned(), false);
    let context = HostContext {
        capabilities,
        state_root: StateRoot::new("/state", "machine"),
        wire: WireCommand::default(),
    };
    let error =
        JobClient::check_job_support(&workflow_test_host(), &context, &SubmitRequest::default())
            .expect_err("both degraded findings need explicit consent");
    let JobClientError::JobsDegraded { reason, .. } = error else {
        panic!("expected JobsDegraded");
    };
    assert!(reason.contains("setsid cannot wait"), "{reason}");
    assert!(reason.contains("no python3"), "{reason}");
}

fn workflow_test_meta(external_work: Option<bool>) -> JobMeta {
    JobMeta {
        schema: contract::SCHEMA.to_owned(),
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        manifest_id: None,
        run_id: None,
        gang_id: None,
        rank: None,
        tag: Some("workflow:stage".to_owned()),
        host: "edge".to_owned(),
        owner: "owner".to_owned(),
        submitted_at: "2026-08-19T10:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 0,
        axes: BTreeMap::new(),
        workflow: Some(workflow_test_context("edge")),
        workflow_stage: Some("stage".to_owned()),
        workflow_external_work: external_work,
    }
}

#[test]
fn external_work_policy_is_retained_in_job_metadata() {
    let context = HostContext {
        capabilities: Capabilities {
            setsid_wait: true,
            base64_decode_flag: Some("-d".to_owned()),
            ..Capabilities::default()
        },
        state_root: StateRoot::new("/state", "machine"),
        wire: WireCommand::default(),
    };
    let host = workflow_test_host();
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 0,
        workflow: Some(workflow_test_context("edge")),
        workflow_stage: Some("stage".to_owned()),
        workflow_external_work: true,
        ..SubmitRequest::default()
    };

    let spec = JobClient::launch_spec(&context, &host, &id, &request, Vec::new());
    assert_eq!(spec.meta.workflow_external_work, Some(true));
}

#[test]
fn deterministic_replay_rejects_an_external_work_policy_change() {
    let expected = workflow_test_meta(Some(true));
    let recorded = workflow_test_meta(Some(false));

    assert!(submit::metadata_matches(&expected, &expected, 0));
    assert!(
        !submit::metadata_matches(&recorded, &expected, 0),
        "a replay with a changed external-work policy must not reuse metadata"
    );
}

#[test]
fn workflow_guard_preserves_shell_quoting_and_environment_inputs() {
    let host = workflow_test_host();
    let command = "printf '%s' \"$WF_VALUE\"".to_owned();
    let request = SubmitRequest {
        command: RenderedCommand::Shell(command.clone()),
        cwd: Some("/tmp/workflow".to_owned()),
        env: BTreeMap::from([("WF_VALUE".to_owned(), "$(printf escaped)\n".to_owned())]),
        workflow: Some(workflow_test_context("edge")),
        workflow_stage: Some("stage".to_owned()),
        slots: 0,
        ..SubmitRequest::default()
    };
    let guarded = submit::prepare_workflow_command(&host, &request)
        .unwrap()
        .expect("workflow context should produce a guarded command");
    let RenderedCommand::Argv(argv) = guarded else {
        panic!("workflow shell command was not converted to argv");
    };
    assert_eq!(&argv[..2], ["python3", "-c"]);
    assert_eq!(argv[3], "guard");
    assert!(argv.ends_with(&["sh".to_owned(), "-c".to_owned(), command]));
    assert_eq!(request.env["WF_VALUE"], "$(printf escaped)\n");
}

#[test]
fn guarded_workflow_launch_fits_script_and_wire_budgets() {
    let context = workflow_test_context("edge");
    let argv = workflow::guarded_argv(
        &context,
        "stage",
        &[
            "python3".to_owned(),
            "-c".to_owned(),
            "print('ok')".to_owned(),
        ],
    )
    .unwrap();
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let mut spec = LaunchSpec::new(
        StateRoot::new("/home/user", "machine"),
        id,
        RenderedCommand::Argv(argv),
        JobMeta {
            schema: contract::SCHEMA.to_owned(),
            job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            manifest_id: None,
            run_id: None,
            gang_id: None,
            rank: None,
            tag: Some("workflow:stage".to_owned()),
            host: "edge".to_owned(),
            owner: "owner".to_owned(),
            submitted_at: "2026-08-19T10:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 0,
            axes: BTreeMap::new(),
            workflow: Some(context),
            workflow_stage: Some("stage".to_owned()),
            workflow_external_work: Some(false),
        },
    );
    spec.log_cap_bytes = 0;
    let rendered = launch::launch(&spec).unwrap();
    assert!(
        rendered.script.len() <= render::SCRIPT_CEILING,
        "guarded launch source is {} bytes, above {}",
        rendered.script.len(),
        render::SCRIPT_CEILING
    );
    let wire = WireCommand::default()
        .render_script(&Script::from_body(rendered.script))
        .unwrap();
    assert!(
        wire.len() <= render::WIRE_ARG_CEILING,
        "guarded launch wire is {} bytes, above {}",
        wire.len(),
        render::WIRE_ARG_CEILING
    );
}

#[test]
fn an_uncertain_workflow_fence_has_no_positive_quiescence_proof() {
    let context = workflow_test_context("edge");
    let response = Response {
        schema: workflow::SCHEMA.to_owned(),
        ok: true,
        host: "edge".to_owned(),
        machine_id: "machine".to_owned(),
        boot_id: "boot".to_owned(),
        capabilities: Vec::new(),
        lease: Some(Lease {
            context,
            state: "uncertain".to_owned(),
            expires_at: 0.0,
            stages: Vec::new(),
        }),
    };
    assert!(submit::workflow_fence_confirmed(&response).is_err());
}

#[test]
fn controller_cancel_has_no_numeric_process_group_fallback() {
    let root = StateRoot::under("/state", "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let script = cancel::controller_cancel_script(&root, &id, 10);
    assert!(script.contains("SPACDECK_CONTROL_V2"), "{script}");
    assert!(script.contains("controller_ready"), "{script}");
    assert!(!script.contains("kill -"), "{script}");
    assert!(!script.contains("pgid"), "{script}");
}

#[test]
fn the_state_root_walk_names_every_directory_a_lookup_searches() {
    assert_eq!(
        state_root_walk(&StateRoot::under("/var/tmp/sd/", "m")),
        [
            "/",
            "/var",
            "/var/tmp",
            "/var/tmp/sd",
            "/var/tmp/sd/m",
            "/var/tmp/sd/m/jobs"
        ]
    );
    // A relative root resolves against the working directory, which can
    // hide it as an unsearchable ancestor would, so the walk starts there.
    assert_eq!(
        state_root_walk(&StateRoot::under("scratch/sd", "m")),
        [
            ".",
            "scratch",
            "scratch/sd",
            "scratch/sd/m",
            "scratch/sd/m/jobs"
        ]
    );
}

#[cfg(unix)]
#[test]
fn an_unsearchable_state_directory_is_not_an_absent_job() {
    use std::os::unix::fs::PermissionsExt;
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-probe-search-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let script = existing_job_probe_script(&state_root, &id);
    let probe = || {
        let output = Command::new("sh").args(["-c", &script]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    // No state root at all: a fresh host, where nothing ever launched.
    assert_eq!(probe(), "result=absent\n");
    let jobs = PathBuf::from(state_root.path()).join("jobs");
    fs::create_dir_all(&jobs).unwrap();
    assert_eq!(probe(), "result=absent\n");
    fs::create_dir(state_root.job_dir(&id)).unwrap();
    assert_eq!(probe(), "result=present\n");
    // The job is there, but its parent can no longer be searched.
    fs::set_permissions(&jobs, Permissions::from_mode(0o600)).unwrap();
    let hidden = probe();
    fs::set_permissions(&jobs, Permissions::from_mode(0o700)).unwrap();
    assert_eq!(hidden, "result=indeterminate\n");
    // A directory above the state root that can no longer be searched
    // hides the state root itself from `[ -d ]` and `[ -e ]`; the walk
    // starts at `/`, so that is indeterminate rather than a fresh host.
    fs::set_permissions(&root, Permissions::from_mode(0o600)).unwrap();
    let root_user = fs::metadata(state_root.path()).is_ok();
    let above = probe();
    fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    if !root_user {
        assert_eq!(above, "result=indeterminate\n");
    }
    assert_eq!(probe(), "result=present\n");
    // A state root replaced by a file is damage, not absence.
    fs::remove_dir_all(state_root.path()).unwrap();
    fs::write(state_root.path(), "").unwrap();
    assert_eq!(probe(), "result=indeterminate\n");
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn controller_cancel_refuses_damaged_start_keys_before_publishing_control() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-cancel-start-key-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let dir = PathBuf::from(state_root.job_dir(&id));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("lifecycle_version"), job::LIFECYCLE_PROTOCOL).unwrap();
    fs::write(dir.join("controller_ready"), "ready\n").unwrap();
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap_or_else(|_| "unknown".to_owned());
    let prefix = format!("{} 1\n", boot.trim());
    let newline_padded = format!("{prefix}{}", "\n".repeat(300)).into_bytes();
    let mut nul_padded = prefix.into_bytes();
    nul_padded.extend_from_slice(&[0; 300]);
    let script = cancel::controller_cancel_script(&state_root, &id, 0);
    for contents in [
        None,
        Some(Vec::new()),
        Some(newline_padded),
        Some(nul_padded),
    ] {
        if let Some(contents) = contents {
            fs::write(dir.join("start_key"), contents).unwrap();
        }
        let output = Command::new("sh").args(["-c", &script]).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"result=indeterminate\n");
        assert!(!dir.join("control").exists(), "control was published");
        assert!(!dir.join("status").exists(), "status was changed");
    }
    fs::remove_file(dir.join("start_key")).unwrap();
    unix::fs::symlink(dir.join("controller_ready"), dir.join("start_key")).unwrap();
    let output = Command::new("sh").args(["-c", &script]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"result=indeterminate\n");
    assert!(!dir.join("control").exists());
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
fn controller_cancel_preserves_terminal_status_before_controller_drains() {
    // The supervisor publishes the terminal status before the launch-owned
    // controller reaches `drained`. A retained job directory is still
    // cancellable by path at that point, but the terminal result is
    // authoritative and must survive the late cancel request.
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-cancel-terminal-status-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let dir = PathBuf::from(state_root.job_dir(&id));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("lifecycle_version"), job::LIFECYCLE_PROTOCOL).unwrap();
    fs::write(dir.join("controller_ready"), "ready\n").unwrap();
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap_or_else(|_| "unknown".to_owned());
    fs::write(dir.join("start_key"), format!("{} 1\n", boot.trim())).unwrap();
    fs::write(dir.join("controller_state"), "drained\n").unwrap();
    fs::write(dir.join("status"), "exited:5\n").unwrap();

    let script = cancel::controller_cancel_script(&state_root, &id, 0);
    let output = Command::new("sh").args(["-c", &script]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"result=already_gone\n");
    assert_eq!(
        fs::read_to_string(dir.join("status")).unwrap(),
        "exited:5\n",
        "a late cancel overwrote the supervisor's terminal result"
    );
    assert!(
        !dir.join("control").exists(),
        "late cancel published control"
    );
    fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[test]
#[allow(clippy::too_many_lines)]
fn controller_cancel_terminal_status_survives_disconnect_after_publish_barrier() {
    // Force the supervisor to publish and remove the active entry after
    // cancellation read the status, then stop the cancelling shell before
    // it can observe the result. A client-side status rename would leave
    // the retained record at `killing` when the client disappears here.
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-cancel-terminal-publish-barrier-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let dir = PathBuf::from(state_root.job_dir(&id));
    let active = PathBuf::from(state_root.active_entry(&id));
    fs::create_dir_all(&dir).unwrap();
    fs::create_dir_all(active.parent().unwrap()).unwrap();
    fs::write(dir.join("lifecycle_version"), job::LIFECYCLE_PROTOCOL).unwrap();
    fs::write(dir.join("controller_ready"), "ready\n").unwrap();
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .unwrap_or_else(|_| "unknown".to_owned());
    fs::write(dir.join("start_key"), format!("{} 1\n", boot.trim())).unwrap();
    fs::write(dir.join("status"), "running\n").unwrap();
    fs::write(dir.join("payload_done"), "5\n").unwrap();
    fs::write(dir.join("controller_state"), "term_sent\n").unwrap();
    fs::write(&active, "\n").unwrap();

    let barrier = root.join("cancel-status-read");
    let released = root.join("supervisor-status-written");
    let post_control = root.join("cancel-control-published");
    let supervisor_done = root.join("supervisor-status-done");
    let quote = |path: &Path| render::sh_quote(path.to_str().unwrap());
    // Each wait is fenced on this process: a test run that is killed must
    // not leave these shells polling for a marker nobody will write.
    let wait_for = |path: &Path| spacedeck_test_support::sh_wait_for(&quote(path), process::id());
    let supervisor_script = format!(
        "set -eu\n{wait_barrier}\nprintf 'exited:5\\n' >{status_tmp}\nmv {status_tmp} {status}\n: >{released}\n{wait_post_control}\nprintf 'drained\\n' >{state_tmp}\nmv {state_tmp} {state}\nrm -f {active}\n: >{supervisor_done}\n",
        wait_barrier = wait_for(&barrier),
        wait_post_control = wait_for(&post_control),
        status_tmp = quote(&dir.join("status.supervisor.tmp")),
        status = quote(&dir.join("status")),
        released = quote(&released),
        state_tmp = quote(&dir.join("controller_state.supervisor.tmp")),
        state = quote(&dir.join("controller_state")),
        active = quote(&active),
        supervisor_done = quote(&supervisor_done),
    );
    let mut supervisor = Command::new("sh")
        .args(["-c", &supervisor_script])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut script = cancel::controller_cancel_script(&state_root, &id, 0);
    let status_read = "SD_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')";
    let status_offset = script
        .rfind(status_read)
        .expect("status read in cancel script");
    let status_end = status_offset + status_read.len();
    script.insert_str(
        status_end,
        &format!(
            "\n: >{barrier}\n{wait_released}",
            barrier = quote(&barrier),
            wait_released = wait_for(&released),
        ),
    );
    let control_marker = "mv \"$SD_TMP\" \"$SD_CONTROL\"";
    let control_offset = script
        .find(control_marker)
        .expect("control publish in cancel script");
    let control_end = script[control_offset..]
        .find('\n')
        .map_or(script.len(), |offset| control_offset + offset);
    script.insert_str(
        control_end,
        &format!(
            "\n: >{post_control}\n{wait_kill_gate}",
            post_control = quote(&post_control),
            wait_kill_gate = wait_for(&root.join("cancel-killed")),
        ),
    );

    let mut cancel = Command::new("sh")
        .args(["-c", &script])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let marker_seen = |marker: &Path| {
        (0..200).any(|_| {
            if marker.exists() {
                true
            } else {
                thread::sleep(Duration::from_millis(10));
                false
            }
        })
    };
    if !marker_seen(&barrier) {
        let _ = cancel.kill();
        let _ = cancel.wait();
        let _ = supervisor.kill();
        let _ = supervisor.wait();
        panic!("cancellation did not reach the status-read barrier");
    }
    if !marker_seen(&released) {
        let _ = cancel.kill();
        let _ = cancel.wait();
        let _ = supervisor.kill();
        let _ = supervisor.wait();
        panic!("supervisor did not publish the terminal result");
    }
    if !marker_seen(&post_control) {
        let _ = cancel.kill();
        let _ = cancel.wait();
        let _ = supervisor.kill();
        let _ = supervisor.wait();
        panic!("cancellation did not publish its control frame");
    }
    if !marker_seen(&supervisor_done) {
        let _ = cancel.kill();
        let _ = cancel.wait();
        let _ = supervisor.kill();
        let _ = supervisor.wait();
        panic!("supervisor did not remove the active entry");
    }

    cancel.kill().unwrap();
    let cancel_output = cancel.wait_with_output().unwrap();
    assert!(
        !cancel_output.status.success(),
        "cancellation unexpectedly survived"
    );
    assert!(supervisor.wait_with_output().unwrap().status.success());
    assert_eq!(
        fs::read_to_string(dir.join("status")).unwrap(),
        "exited:5\n",
        "a disconnected cancellation must not overwrite terminal status"
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn malformed_slot_claim_cannot_supply_a_release_path() {
    let root = StateRoot::under("/state", "machine-a");
    assert!(
        submit::parse_slot_claim(
            "result=claimed\nslot=/state/machine-a/slots/1\n",
            &root,
            1,
            2,
        )
        .is_ok()
    );
    assert!(matches!(
        submit::parse_slot_claim("result=existing\n", &root, 1, 2),
        Ok(Some(SlotClaim::Existing))
    ));
    assert!(submit::parse_slot_claim("result=claimed\nslot=/tmp/other\n", &root, 1, 2,).is_err());
    assert!(
        submit::parse_slot_claim(
            "result=claimed\nslot=/state/machine-a/slots/01\n",
            &root,
            1,
            2,
        )
        .is_err()
    );
    assert!(submit::parse_slot_claim("result=insufficient\nheld=3\n", &root, 1, 2).is_err());
}

#[tokio::test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs setsid")]
async fn concurrent_same_id_submits_claim_one_gpu_before_launch() {
    use crate::transport::LocalTransport;

    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-same-id-submit-race-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let host = Host {
        name: "same-id".to_owned(),
        addr: "same-id".to_owned(),
        local: false,
        peer_addr: None,
        tags: vec!["gpu".to_owned()],
        gpus: 2,
        slots: 2,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(base.to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["sleep".to_owned(), "10".to_owned()]),
        slots: 1,
        log_cap_bytes: 0,
        id: Some(id.clone()),
        ..SubmitRequest::default()
    };
    let transport = LocalTransport::new();
    let first_client = JobClient::new(&transport);
    let second_client = JobClient::new(&transport);
    let (first, second) = tokio::join!(
        first_client.submit(&host, &request),
        second_client.submit(&host, &request),
    );
    let accepted = [&first, &second]
        .into_iter()
        .filter(|result| matches!(result.as_ref(), Ok(found) if found == &id))
        .count();
    let indeterminate = [&first, &second]
        .into_iter()
        .filter(|result| {
            matches!(
                result.as_ref(),
                Err(JobClientError::LaunchIndeterminate { id: found, .. }) if found == id.as_str()
            )
        })
        .count();
    assert!(accepted >= 1, "same-id results: {first:?} / {second:?}");
    assert_eq!(
        accepted + indeterminate,
        2,
        "same-id results: {first:?} / {second:?}"
    );
    assert_eq!(
        first_client.occupancy(&host).await.unwrap().held.len(),
        1,
        "the losing same-id submit acquired a second GPU lease"
    );

    let _ = first_client.cancel(&host, &id, 2).await;
    let _ = fs::remove_dir_all(&base);
}

#[tokio::test]
#[cfg_attr(not(target_os = "linux"), ignore = "needs setsid")]
async fn memory_max_without_a_bound_is_a_typed_refusal_that_returns_its_lease() {
    use crate::transport::LocalTransport;

    // The host's PATH is an empty directory: neither systemd-run nor
    // prlimit is there, and the launch probe looks on the payload's PATH.
    let base = spacedeck_test_support::scratch("memory-max-refusal");
    let tools = base.join("no-tools");
    fs::create_dir(&tools).unwrap();
    let host = Host {
        name: "memory-max".to_owned(),
        addr: "memory-max".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: true,
        strict_gpu: false,
        strict_runner: false,
        path: Some(tools.to_string_lossy().into_owned()),
        state_root: Some(base.join("state").to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 1,
        log_cap_bytes: 0,
        memory_max_bytes: Some(1 << 30),
        ..SubmitRequest::default()
    };
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let error = client.submit(&host, &request).await.unwrap_err();
    assert!(
        matches!(&error, JobClientError::MemoryLimitUnavailable { host } if host == "memory-max"),
        "{error:?}"
    );
    assert_eq!(error.host(), Some("memory-max"));
    assert!(
        client.occupancy(&host).await.unwrap().held.is_empty(),
        "the refused launch kept its slot lease"
    );
    let leftover_jobs = fs::read_dir(base.join("state"))
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|machine| fs::read_dir(machine.path().join("jobs")).ok())
        .flat_map(Iterator::flatten)
        .count();
    assert_eq!(leftover_jobs, 0, "the refused launch left a job directory");

    fs::remove_dir_all(&base).unwrap();
}

#[test]
fn free_capacity_never_underflows() {
    // A stale inventory can believe in fewer slots than are leased, and a
    // wrapping subtraction there would report billions of free slots on a
    // full machine.
    let occupancy = Occupancy {
        held: vec![0, 1, 2],
        capacity: 1,
        capacity_policy: None,
    };
    assert_eq!(occupancy.free(), 0);
}

#[test]
fn the_timestamp_is_a_real_rfc_3339_date() {
    let stamp = clock::now_rfc3339();
    assert_eq!(stamp.len(), 20, "{stamp}");
    assert!(stamp.ends_with('Z'), "{stamp}");
    assert!(stamp.starts_with("20"), "{stamp}");
    // A date library is a heavy dependency for one field; a wrong date is a
    // job table that sorts wrongly, so the arithmetic is checked instead.
    assert_eq!(clock::civil_from_days(0), (1970, 1, 1));
    assert_eq!(clock::civil_from_days(19_782), (2024, 2, 29));
    assert_eq!(clock::civil_from_days(20_673), (2026, 8, 8));
    // The two dates every hand-rolled calendar gets wrong: a leap year
    // divisible by 400, and the day after a century that is not one.
    assert_eq!(clock::civil_from_days(11_016), (2000, 2, 29));
    assert_eq!(clock::civil_from_days(47_541), (2100, 3, 1));
}

#[test]
fn releasing_a_lease_removes_the_owner_record_first() {
    let state_root = StateRoot::under("/state", "machine-a");
    let script = submit::release_script(
        &state_root,
        &["/state/slots/0".to_owned()],
        &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
    );
    let owner = script.find("rmdir '/state/slots/0'/\"$SD_JOB\"").unwrap();
    let slot = script.find("rmdir '/state/slots/0' ").unwrap();
    assert!(owner < slot, "{script}");
}

#[test]
fn a_delayed_same_id_metadata_keeps_the_winner_tenant_lease() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-tenant-release-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
    let job_dir = state_root.job_dir(&id);
    let tenant = format!("{}/tenants/{id}", state_root.path());
    fs::create_dir_all(&job_dir).unwrap();
    fs::create_dir_all(&tenant).unwrap();

    // The winner has atomically claimed the job directory and tenant slot,
    // but has not published metadata yet. A losing same-id retry must not
    // remove that reservation while reconciling the incomplete record.
    let script =
        submit::release_script(&state_root, &[submit::tenant_lease_path(&state_root)], &id);
    let status = Command::new("sh").arg("-c").arg(script).status().unwrap();
    assert!(status.success(), "{status:?}");
    assert!(Path::new(&tenant).is_dir());
    fs::remove_dir_all(root).unwrap();
}

fn follow_host() -> Host {
    Host {
        name: "edge".to_owned(),
        addr: "edge".to_owned(),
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

fn legacy_meta_json(id: &str) -> String {
    serde_json::json!({
        "schema": contract::SCHEMA,
        "job_id": id,
        "host": "edge",
        "owner": "test",
        "submitted_at": "2023-11-14T22:13:20Z",
        "log_cap_bytes": 4096
    })
    .to_string()
}

fn follow_probe() -> ExecOutcome {
    ExecOutcome {
        exit: Some(0),
        stdout: "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=8
path=/usr/bin:/bin
home=/home/user
"
        .to_owned(),
        stderr: String::new(),
        truncated: false,
    }
}

#[test]
fn a_manifest_jobs_liveness_diagnostic_is_found_by_host_and_job_id() {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
    let other = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
    let mut jobs = super::ManifestJobs::default();
    jobs.liveness_errors.insert(
        super::ManifestJobKey {
            host: "alpha".to_owned(),
            job_id: id.clone(),
        },
        "process_group_liveness_unknown".to_owned(),
    );

    assert_eq!(
        jobs.liveness_error("alpha", &id),
        Some("process_group_liveness_unknown")
    );
    // The same id on another host, and another id on the same host, are
    // different jobs.
    assert_eq!(jobs.liveness_error("beta", &id), None);
    assert_eq!(jobs.liveness_error("alpha", &other), None);
}

/// Answers the capability probe, then finishes every later exec with
/// `outcome`.
struct ProbeThen {
    calls: AtomicUsize,
    outcome: ExecOutcome,
}

impl Transport for ProbeThen {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, atomic::Ordering::SeqCst);
        let outcome = if call == 0 {
            follow_probe()
        } else {
            self.outcome.clone()
        };
        Box::pin(async move { Ok(outcome) })
    }
}

/// A poll that ended without an exit status, cut short or not, is a failed
/// poll whose exit is reported as -1, never as a status the target sent.
#[tokio::test]
async fn a_poll_without_an_exit_status_fails_with_exit_minus_one() {
    for truncated in [true, false] {
        let transport = ProbeThen {
            calls: AtomicUsize::new(0),
            outcome: ExecOutcome {
                exit: None,
                stdout: "boot_id\tboot\npoll_complete\t0\n".to_owned(),
                stderr: String::new(),
                truncated,
            },
        };
        let error = JobClient::new(&transport)
            .poll(&follow_host(), &[])
            .await
            .unwrap_err();
        assert!(
            matches!(&error, JobClientError::RemoteFailed { operation, exit: -1, .. }
                if operation == "poll"),
            "truncated={truncated}: {error:?}"
        );
        assert_eq!(transport.calls.load(atomic::Ordering::SeqCst), 2);
    }
}

/// `existing` carries no slot and no held count, and `claimed` carries no held
/// count and exactly the wanted slots; any other shape cannot name a release
/// path.
#[test]
fn a_slot_claim_answer_must_have_its_exact_shape() {
    let root = StateRoot::under("/state", "machine-a");
    let parse = |stdout: &str, wanted| submit::parse_slot_claim(stdout, &root, wanted, 2);
    for (stdout, wanted, expected) in [
        ("result=existing\nheld=1\n", 1, "unknown slot-claim result"),
        (
            "result=existing\nslot=/state/machine-a/slots/1\n",
            1,
            "unknown slot-claim result",
        ),
        (
            "result=claimed\nslot=/state/machine-a/slots/1\nheld=1\n",
            1,
            "claimed response has the wrong slot count",
        ),
        (
            "result=claimed\nslot=/state/machine-a/slots/1\n",
            2,
            "claimed response has the wrong slot count",
        ),
    ] {
        assert!(
            matches!(parse(stdout, wanted), Err(reason) if reason == expected),
            "{stdout:?}"
        );
    }
}
