//! Tests for `submit`: drain failure codes, `--on` overrides and fixture-backed replays.

#[cfg(unix)]
use super::plan_gang_submission;
use super::{GangObserver, Printer, SubmitArgs, SubmitContext, classify};
#[cfg(unix)]
use crate::Cli;
use crate::error::CliError;
use crate::job_cmds::test_support;
#[cfg(unix)]
use spacedeck::Config;
use spacedeck::contract::{ErrorCode, ExitCode};
#[cfg(unix)]
use spacedeck::inventory::{ExpectedIdentity, Limits};
use spacedeck::job::{JobId, JobStatus};
#[cfg(unix)]
use spacedeck::jobs::JobClient;
use spacedeck::jobs::{GangRankAcknowledgement, JobClientError, SubmitOrigin};
#[cfg(unix)]
use spacedeck::launch::PollScope;
#[cfg(unix)]
use spacedeck::ledger;
#[cfg(unix)]
use spacedeck::ledger::Ledger;
#[cfg(unix)]
use spacedeck::local::HostTransport;
use spacedeck::manifest::Manifest;
#[cfg(unix)]
use spacedeck::ring;
use spacedeck::run::RunId;
#[cfg(unix)]
use spacedeck::run::RunRecord;
#[cfg(unix)]
use spacedeck::schedule;
#[cfg(unix)]
use spacedeck::schedule::PreparedSubmission;
#[cfg(unix)]
use spacedeck::schedule::SubmitOptions;
#[cfg(unix)]
use spacedeck::schedule::SubmittedSubmission;
use spacedeck::schedule::{JobOutcome, PlacementScope, SubmitError};
#[cfg(unix)]
use spacedeck::ssh::SshConfigFile;
#[cfg(unix)]
use spacedeck::ssh::SshTransport;
#[cfg(unix)]
use spacedeck::sync::Direction;
#[cfg(unix)]
use spacedeck::sync::SyncProfile;
#[cfg(unix)]
use spacedeck::token::TokenAuthority;
#[cfg(unix)]
use spacedeck::transport::Transport;
use spacedeck::{Host, contract};
#[cfg(unix)]
use std::env;
#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::fs::DirBuilder;
#[cfg(unix)]
use std::fs::Permissions;
#[cfg(unix)]
use std::io::ErrorKind;
#[cfg(unix)]
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::process;
#[cfg(unix)]
use std::process::Command;
#[cfg(unix)]
use std::sync::atomic;
#[cfg(unix)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
#[cfg(unix)]
use std::time;
#[cfg(unix)]
use std::time::Duration;
#[cfg(unix)]
use std::time::Instant;
#[cfg(unix)]
use std::time::SystemTime;
#[cfg(unix)]
use tokio::time as tokio_time;

fn printer() -> Printer {
    Printer {
        json: false,
        run_id: None,
        placed: AtomicUsize::new(0),
    }
}

#[test]
fn a_drain_that_fails_before_any_placement_exits_as_its_error_says() {
    // With nothing on a host the typed error's own class stands: a fleet
    // that did not answer is 3, a refusal is 2.
    let observer = printer();
    assert_eq!(i32::from(observer.failure_code(ExitCode::TotalFailure)), 3);
    assert_eq!(i32::from(observer.failure_code(ExitCode::Usage)), 2);
}

#[test]
fn a_submit_that_fails_after_its_claim_never_exits_two() {
    // The token is claimed and the manifest stored before a drain starts,
    // so "nothing was executed" is false even with no job placed.
    let observer = printer();
    assert_eq!(i32::from(observer.after_claim(ExitCode::Usage)), 3);
    assert_eq!(i32::from(observer.after_claim(ExitCode::TotalFailure)), 3);
}

#[test]
fn a_drain_that_fails_after_a_placement_is_partial_and_never_a_usage_error() {
    use spacedeck::job::{JobId, JobStatus};
    use spacedeck::schedule::DrainObserver as _;

    let observer = printer();
    observer.placed(&JobOutcome {
        index: 0,
        id: JobId::mint(),
        host: "queue1".to_owned(),
        tag: None,
        status: JobStatus::Running,
        slots: 1,
        placed_at_unix_ms: 0,
    });
    // Something ran and runs on. Whatever went wrong next, the caller
    // must not be told that a retry costs nothing, nor that everything
    // failed.
    assert_eq!(i32::from(observer.failure_code(ExitCode::Usage)), 1);
    assert_eq!(i32::from(observer.after_claim(ExitCode::Usage)), 1);
}

#[test]
fn coordinated_prelaunch_errors_keep_claim_and_uncertainty_reporting() {
    let run_id = RunId::parse("a".repeat(64)).expect("canonical run id");
    let errors = [
        SubmitError::PreLaunchHook {
            detail: "sync_before: no sync profile \"push-code\"".to_owned(),
        },
        SubmitError::RunProgressUnknown {
            run_id,
            detail: "the durable hook completion is unknown".to_owned(),
        },
        SubmitError::TokenExecutionUnknown {
            token: "test-token".to_owned(),
            owner: "run-owner".to_owned(),
            detail: "no execution proof".to_owned(),
        },
    ];
    let cli = crate::Cli {
        config: None,
        json: false,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };

    for error in errors {
        let classified = classify::classify_submit(&error);
        let indeterminate = super::submit_error_is_indeterminate(&error);
        let body = classify::failure_summary("submit", &classified, false, indeterminate);
        assert_eq!(classified.exit, ExitCode::TotalFailure, "{error}");
        assert_eq!(
            super::report_matrix_submit_failure(&cli, &printer(), &error),
            ExitCode::TotalFailure,
            "{error}"
        );
        if matches!(
            error,
            SubmitError::PreLaunchHook { .. } | SubmitError::RunProgressUnknown { .. }
        ) {
            assert_eq!(classified.code, Some(ErrorCode::Internal), "{error}");
        }
        assert!(indeterminate, "{error}");
        assert_eq!(body["ok"], false, "{error}");
        assert_eq!(body["indeterminate"], true, "{error}");
    }
}

#[test]
fn partial_gang_failure_keeps_acknowledged_observer_count_and_is_not_retryable() {
    use spacedeck::schedule::DrainObserver as _;

    let error = JobClientError::PartialGangLaunch {
        submission_id: "submission-a".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "alpha".to_owned(),
            job_id: JobId::mint(),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(JobClientError::RemoteFailed {
            operation: "launch gang rank".to_owned(),
            host: "beta".to_owned(),
            exit: 23,
            stderr: "rank launch refused".to_owned(),
        }),
    };
    let classified = CliError::from(error.clone());
    let observer = GangObserver::default();
    observer.placed(&JobOutcome {
        index: 0,
        id: JobId::mint(),
        host: "alpha".to_owned(),
        tag: None,
        status: JobStatus::Running,
        slots: 1,
        placed_at_unix_ms: 0,
    });

    let indeterminate = classify::submission_error_is_indeterminate(&error);
    let summary = classify::failure_summary(
        "submit",
        &classified,
        observer.anything_placed(),
        indeterminate,
    );
    assert_eq!(observer.placed_count(), 1);
    assert_eq!(classified.exit, contract::ExitCode::TotalFailure);
    assert_eq!(classified.code, Some(ErrorCode::Internal));
    assert_eq!(classified.host.as_deref(), Some("beta"));
    assert_eq!(classified.retryable, Some(false));
    assert!(indeterminate);
    assert_eq!(summary["ok"], false);
    assert_eq!(summary["placed_before_failure"], true);
    assert_eq!(summary["indeterminate"], true);
    assert_eq!(summary["code"], "internal");
    assert_eq!(summary["host"], "beta");
    assert_eq!(summary["retryable"], false);
    assert!(summary["error"].as_str().unwrap().contains("submission-a"));
    assert!(
        summary["error"]
            .as_str()
            .unwrap()
            .contains("rank launch refused")
    );
}

#[cfg(unix)]
fn private_cli_fixture_root(label: &str) -> PathBuf {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    let temporary = spacedeck_test_support::scratch_root();
    assert!(temporary.is_absolute(), "temporary root must be absolute");
    for _ in 0..64 {
        let nonce = SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let sequence = NEXT.fetch_add(1, atomic::Ordering::Relaxed);
        let root = temporary.join(format!(
            "spacedeck-cli-{label}-{}-{nonce}-{sequence}",
            process::id()
        ));
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        match builder.create(&root) {
            Ok(()) => {
                fs::set_permissions(&root, Permissions::from_mode(0o700))
                    .expect("restrict exclusive fixture root");
                assert!(root.is_absolute(), "fixture root must be absolute");
                let metadata = fs::metadata(&root).expect("fixture root metadata");
                assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
                return root;
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create exclusive fixture root: {error}"),
        }
    }
    panic!("could not allocate a unique private fixture root");
}

#[cfg(unix)]
fn assert_private_fixture_dir(path: &Path) {
    use std::os::unix::fs::PermissionsExt as _;

    assert!(path.is_absolute(), "fixture state root must be absolute");
    let metadata = fs::metadata(path).expect("fixture state root metadata");
    assert!(metadata.is_dir(), "fixture state root must be a directory");
    assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
}

#[cfg(unix)]
async fn wait_for_fixture_run_member_quiescence(
    client: &JobClient<'_>,
    host: &Host,
    run: &RunRecord,
) {
    assert_eq!(run.members.len(), 1, "fixture run must have one member");
    assert_eq!(
        run.permits.len(),
        1,
        "fixture run must have one member permit"
    );
    let permit = &run.permits[0];
    assert_eq!(
        permit.member_id, run.members[0].id,
        "fixture permit must identify the complete member set"
    );
    assert_eq!(permit.host, host.name, "fixture permit host must be pinned");
    let job_id = JobId::parse(&permit.job_id).expect("fixture permit contains a canonical job id");
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        // All already enumerates retained jobs; extra IDs would duplicate
        // their rows. Filter the complete decoded report by the permit's
        // exact ID so another member cannot establish quiescence.
        let report = client
            .poll_scoped(host, &[], PollScope::All)
            .await
            .expect("poll exact fixture run member for cleanup proof");
        let members: Vec<_> = report
            .jobs
            .iter()
            .filter(|observation| observation.id == job_id)
            .collect();
        assert!(
            members.len() <= 1,
            "exact permit id has duplicate observations"
        );
        if let Some(member) = members.first()
            && member.run_id.as_ref() == Some(&run.run_id)
            && member.run_id_error.is_none()
            && member.manifest.as_deref() == Some(run.manifest_id.as_str())
            && member.liveness_error.is_none()
            && member.status.is_terminal()
            && !member.group_alive
            && !member.supervisor_alive
            && member.reconcile(&report.boot_id).is_terminal()
        {
            return;
        }
        tokio_time::sleep(Duration::from_millis(20)).await;
    }
    panic!("retain private fixture root until exact run member is terminal and diagnostic-free");
}

#[cfg(unix)]
fn local_fixture_host_transport() -> HostTransport {
    HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    ))
}

#[cfg(unix)]
fn assert_local_fixture_identity(transport: &HostTransport, host: &Host) {
    let identity =
        Transport::approval_identity(transport, host).expect("local fixture approval identity");
    assert_eq!(identity["backend"], "local");
}

/// `--on` moves placement, and the candidate list is exactly what it names.
///
/// The bug this pins: `submit --on fieldnode` against a manifest saying
/// `on = "edge"` ran the job on `edge` and printed `fieldnode` among the
/// candidates. Overriding the *host lookup* alone is not enough, because
/// `expand` copies `manifest.on` onto every planned job and the scheduler
/// filters candidates by that copy. The override has to reach the manifest
/// before expansion, which is what `submit` now does.
#[test]
fn an_on_override_moves_placement_and_the_candidate_list() {
    let text = r#"
[manifest]
name = "ontest"
on = "edge"

[job]
command = ["true"]
"#;
    let mut manifest = Manifest::from_toml(text).expect("manifest parses");
    assert_eq!(manifest.manifest.on, "edge");

    // What `submit` does with `--on fieldnode`.
    manifest.manifest.on = "fieldnode".to_string();
    let planned = manifest.expand(64).expect("expands");
    assert_eq!(planned.len(), 1);
    assert_eq!(
        planned[0].on, "fieldnode",
        "the planned job carries the override, so the scheduler's filter agrees with it"
    );

    let fieldnode = vec![test_support::test_host("fieldnode")];
    let PlacementScope {
        hosts,
        host_sets: sets,
    } = schedule::resolve_job_host_sets(&planned, &fieldnode, "fieldnode", &|expression| {
        panic!("no second resolution should be needed, got {expression}")
    })
    .expect("resolves");
    assert_eq!(
        hosts.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
        vec!["fieldnode"],
        "the candidate pool is the override's hosts, not the union with the file's"
    );
    assert_eq!(
        sets["fieldnode"].iter().collect::<Vec<_>>(),
        vec!["fieldnode"]
    );
}

/// A `[job]` block's own `on` survives the manifest-level override.
///
/// `--on` documents itself as overriding *the manifest's* host set. A job
/// that names its own machine is a narrower statement, and the candidate
/// pool is honestly the union — the job really can land there.
#[test]
fn a_job_level_on_is_not_overridden_and_widens_the_pool_honestly() {
    let text = r#"
[manifest]
name = "ontest"
on = "edge"

[job]
on = "worker01"
command = ["true"]
"#;
    let mut manifest = Manifest::from_toml(text).expect("manifest parses");
    manifest.manifest.on = "fieldnode".to_string();
    let planned = manifest.expand(64).expect("expands");
    assert_eq!(planned[0].on, "worker01");

    let fieldnode = vec![test_support::test_host("fieldnode")];
    let PlacementScope { hosts, .. } =
        schedule::resolve_job_host_sets(&planned, &fieldnode, "fieldnode", &|expression| {
            assert_eq!(expression, "worker01");
            Ok(vec![test_support::test_host("worker01")])
        })
        .expect("resolves");
    let mut names: Vec<_> = hosts.iter().map(|h| h.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["fieldnode", "worker01"]);
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
#[cfg(unix)]
fn install_executable(path: impl AsRef<Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = PathBuf::from(staging);
    fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}

/// A completed authority record is the replay boundary for the whole
/// matrix operation. The hook sits inside that boundary: it runs after the
/// first claim and before the first launch, then never runs again when the
/// same token is submitted a second time.
#[cfg(unix)]
#[allow(
    clippy::too_many_lines,
    reason = "the fixture keeps target state, hook, and replay assertions together"
)]
#[tokio::test]
async fn an_authority_matrix_replay_runs_the_hook_and_job_once() {
    let root = private_cli_fixture_root("authority-matrix-replay");
    let state_root = root.join("state");
    let source = root.join("source");
    let destination = root.join("destination");
    fs::create_dir_all(&source).expect("source directory");
    fs::create_dir_all(&destination).expect("destination directory");
    fs::write(source.join("payload"), "payload").expect("source payload");

    let hook_marker = root.join("hook-runs");
    let launch_marker = root.join("launch-runs");
    let fake_ssh = root.join("fake-ssh");
    let hook_marker_text = hook_marker.to_string_lossy();
    assert!(
        !hook_marker_text.contains('\''),
        "temporary test path must be shell-safe"
    );
    install_executable(
        &fake_ssh,
        format!(
            "#!/bin/sh\nprintf 'hook\\n' >> '{}'\nshift 2\nexec /usr/bin/rsync \"$@\"\n",
            hook_marker.display()
        ),
    );

    let mut target = test_support::test_host("authority");
    target.local = true;
    target.state_root = Some(state_root.to_string_lossy().into_owned());
    let sync_host = test_support::test_host("sync");
    let inventory = vec![target.clone(), sync_host.clone()];
    let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
        match expression {
            "authority" => Ok(vec![target.clone()]),
            "sync" => Ok(vec![sync_host.clone()]),
            _ => Err(CliError::usage(format!(
                "unknown test host set {expression:?}"
            ))),
        }
    };

    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::try_new("authority", machine_id, "cli-matrix-replay").expect("authority");
    let mut config = spacedeck::Config {
        token_authority: Some(authority.clone()),
        ..spacedeck::Config::default()
    };
    config.defaults.max_concurrent = 1;
    config.defaults.job_retention_days = 0;
    config.sync.insert(
        "push-code".to_owned(),
        SyncProfile {
            compress: None,
            direction: Direction::Push,
            sources: vec![source.to_string_lossy().into_owned()],
            to: Some(format!("sync:{}", destination.display())),
            from: None,
            into: None,
            include: Vec::new(),
            exclude: Vec::new(),
            prune_empty_dirs: false,
            mkpath: false,
            delete: false,
            verify: Vec::new(),
            rsync_args: vec![format!("--rsh={}", fake_ssh.display())],
        },
    );

    let manifest_text = format!(
        "[manifest]\nname = \"matrix-replay\"\non = \"authority\"\nsync_before = [\"push-code\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
        launch_marker.display()
    );
    let prepared = match schedule::prepare_submission(
        &manifest_text,
        None,
        None,
        &config.limits,
        &super::core_resolver(&hosts_for),
    )
    .expect("prepared matrix")
    {
        PreparedSubmission::Matrix(prepared) => prepared,
        PreparedSubmission::Gang(_) => {
            panic!("test manifest must prepare as a matrix")
        }
    };
    let cli = crate::Cli {
        config: None,
        json: false,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let args = SubmitArgs {
        manifest: PathBuf::from("matrix-replay.toml"),
        set: Vec::new(),
        drain: true,
        plan: false,
        allow_degraded: false,
        max_parallel: None,
        on: None,
        token: Some("replay-token".to_owned()),
        replay_of: None,
    };
    let context = SubmitContext {
        cli: &cli,
        args: &args,
        hosts_for: &hosts_for,
        config: &config,
        inventory: &inventory,
        ledger: Some(Ledger::at(root.join("ledger.jsonl"))),
    };
    let submission = PreparedSubmission::Matrix(prepared.clone());
    let mut options = SubmitOptions {
        token: args.token.clone(),
        run_id: None,
        allow_degraded: false,
        drain_to_completion: true,
        retention_days: 0,
        concurrency: 1,
        env_passthrough: Vec::new(),
        max_tenants: Some(config.limits.max_tenants),
        sampler: None,
        wall_clock: None,
    };
    let run_id =
        schedule::submission_run_id(&submission, &options).expect("stable coordinated run id");
    options.run_id = Some(run_id.clone());
    assert!(target.local, "authority host must use local routing");
    assert!(prepared.hosts.iter().all(|host| host.local));
    assert!(state_root.is_absolute());
    let transport = local_fixture_host_transport();
    assert_local_fixture_identity(&transport, &target);
    let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

    let first = Box::pin(super::submit_matrix(
        &context,
        &prepared,
        &submission,
        &client,
        &options,
        &authority,
        &run_id,
    ))
    .await
    .expect("first authority-backed submit");
    assert_eq!(first.0, ExitCode::Success);

    let second = Box::pin(super::submit_matrix(
        &context,
        &prepared,
        &submission,
        &client,
        &options,
        &authority,
        &run_id,
    ))
    .await
    .expect("replayed authority-backed submit");
    assert_eq!(second.0, ExitCode::Success);

    let hook_runs = fs::read_to_string(&hook_marker)
        .expect("pre-launch hook marker")
        .lines()
        .count();
    assert_eq!(hook_runs, 1, "the completed token replay reran the hook");
    assert_eq!(
        fs::read_to_string(&launch_marker).expect("job launch marker"),
        "x",
        "the completed token replay launched the matrix job again"
    );
    assert_private_fixture_dir(&state_root);
    let ledger = context.ledger.as_ref().expect("fixture ledger");
    let entries = ledger
        .read(ring::now_unix_ms(), ledger::DEFAULT_DAYS)
        .expect("recorded completion");
    assert_eq!(
        entries.len(),
        1,
        "replay must not duplicate the ledger entry"
    );

    let selected = schedule::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "matrix-replay",
        Some(&run_id),
    )
    .await
    .expect("select completed matrix fixture run");
    assert_eq!(selected.record.run_id, run_id);
    wait_for_fixture_run_member_quiescence(&client, &target, &selected.record).await;

    fs::remove_dir_all(&root).expect("remove completed matrix fixture root");
    assert!(!root.exists(), "matrix fixture root remains after cleanup");
}

/// A `sync_before` that fails runs after the claim stored the manifest,
/// so the submit exits 3 and places nothing: never 2, because a retry is
/// not free.
#[cfg(unix)]
#[allow(
    clippy::too_many_lines,
    reason = "the fixture keeps target state, hook and claim assertions together"
)]
#[tokio::test]
async fn a_matrix_whose_hook_fails_after_the_claim_exits_three_and_places_nothing() {
    let root = private_cli_fixture_root("matrix-hook-failure");
    let state_root = root.join("state");
    let source = root.join("source");
    fs::create_dir_all(&source).expect("source directory");
    fs::write(source.join("payload"), "payload").expect("source payload");
    let launch_marker = root.join("launch-runs");

    let mut target = test_support::test_host("local");
    target.local = true;
    target.state_root = Some(state_root.to_string_lossy().into_owned());
    let sync_host = test_support::test_host("sync");
    let inventory = vec![target.clone(), sync_host.clone()];
    let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
        match expression {
            "local" => Ok(vec![target.clone()]),
            "sync" => Ok(vec![sync_host.clone()]),
            _ => Err(CliError::usage(format!(
                "unknown test host set {expression:?}"
            ))),
        }
    };

    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::try_new("local", machine_id, "cli-matrix-hook-failure").expect("authority");
    let mut config = spacedeck::Config {
        token_authority: Some(authority.clone()),
        ..spacedeck::Config::default()
    };
    config.defaults.max_concurrent = 1;
    config.defaults.job_retention_days = 0;
    config.sync.insert(
        "push-code".to_owned(),
        SyncProfile {
            compress: None,
            direction: Direction::Push,
            sources: vec![source.to_string_lossy().into_owned()],
            to: Some(format!("sync:{}", root.join("destination").display())),
            from: None,
            into: None,
            include: Vec::new(),
            exclude: Vec::new(),
            prune_empty_dirs: false,
            mkpath: false,
            delete: false,
            verify: Vec::new(),
            // A remote shell that always fails: the push cannot complete.
            rsync_args: vec!["--rsh=/bin/false".to_owned()],
        },
    );

    let manifest_text = format!(
        "[manifest]\nname = \"matrix-hook-failure\"\non = \"local\"\nsync_before = [\"push-code\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
        launch_marker.display()
    );
    let prepared = match schedule::prepare_submission(
        &manifest_text,
        None,
        None,
        &config.limits,
        &super::core_resolver(&hosts_for),
    )
    .expect("prepared matrix")
    {
        PreparedSubmission::Matrix(prepared) => prepared,
        PreparedSubmission::Gang(_) => {
            panic!("test manifest must prepare as a matrix")
        }
    };
    let cli = crate::Cli {
        config: None,
        json: true,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let args = SubmitArgs {
        manifest: PathBuf::from("matrix-hook-failure.toml"),
        set: Vec::new(),
        drain: true,
        plan: false,
        allow_degraded: false,
        max_parallel: None,
        on: None,
        token: None,
        replay_of: None,
    };
    let context = SubmitContext {
        cli: &cli,
        args: &args,
        hosts_for: &hosts_for,
        config: &config,
        inventory: &inventory,
        ledger: Some(Ledger::at(root.join("ledger.jsonl"))),
    };
    let submission = PreparedSubmission::Matrix(prepared.clone());
    let mut options = super::submit_options(&config, args.token.clone(), false, true);
    let run_id =
        schedule::submission_run_id(&submission, &options).expect("independent coordinated run id");
    options.run_id = Some(run_id.clone());
    assert!(target.local, "authority host must use local routing");
    assert!(prepared.hosts.iter().all(|host| host.local));
    assert!(state_root.is_absolute());
    let transport = local_fixture_host_transport();
    assert_local_fixture_identity(&transport, &target);
    let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

    let (code, _) = Box::pin(super::submit_matrix(
        &context,
        &prepared,
        &submission,
        &client,
        &options,
        &authority,
        &run_id,
    ))
    .await
    .expect("a failed hook after run claim is reported on the stream, not returned");
    assert_eq!(code, ExitCode::TotalFailure);
    assert!(
        !launch_marker.exists(),
        "no job may be placed when its sync_before did not complete"
    );
    // The run identity was committed before the hook: it remains
    // selectable even though no target job was launched.
    let selected = schedule::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "matrix-hook-failure",
        Some(&run_id),
    )
    .await
    .expect("run sidecar survives prelaunch hook failure");
    assert_eq!(selected.record.run_id, run_id);
    assert_private_fixture_dir(&state_root);

    fs::remove_dir_all(&root).expect("remove unlaunched matrix fixture root");
    assert!(!root.exists(), "matrix fixture root remains after cleanup");
}

/// B06: the CLI gang path shares the durable submission record with the
/// server faces. The same gang manifest submitted twice with one `--token`
/// at a configured authority launches each rank exactly once, and the
/// retry comes back as the idempotent answer rather than a second launch.
#[cfg(unix)]
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_cli_gang_retry_with_one_token_launches_each_rank_once() {
    let root = private_cli_fixture_root("gang-token-retry");
    let state_root = root.join("state");
    let launch_marker = root.join("launch-runs");

    let mut target = test_support::test_host("authority");
    target.local = true;
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(state_root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let hosts_for = |expression: &str| -> Result<Vec<Host>, CliError> {
        if expression == "authority" {
            Ok(inventory.clone())
        } else {
            Err(CliError::usage(format!(
                "unknown test host set {expression:?}"
            )))
        }
    };

    let machine_id = fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::try_new("authority", machine_id, "cli-gang-retry").expect("authority");
    let mut config = spacedeck::Config {
        token_authority: Some(authority.clone()),
        ..spacedeck::Config::default()
    };
    config.defaults.max_concurrent = 1;
    config.defaults.job_retention_days = 0;

    let manifest_text = format!(
        "[manifest]\nname = \"gang-retry\"\nkind = \"gang\"\non = \"authority\"\nworkers = 1\ncoord_port = 29511\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf x >> '{}'\"]\n",
        launch_marker.display()
    );
    let prepared = match schedule::prepare_submission(
        &manifest_text,
        None,
        None,
        &config.limits,
        &super::core_resolver(&hosts_for),
    )
    .expect("prepared gang")
    {
        PreparedSubmission::Gang(prepared) => prepared,
        PreparedSubmission::Matrix(_) => {
            panic!("test manifest must prepare as a gang")
        }
    };
    let cli = crate::Cli {
        config: None,
        json: false,
        unsafe_any_host: false,
        command: None,
        implicit_tui: false,
    };
    let args = SubmitArgs {
        manifest: PathBuf::from("gang-retry.toml"),
        set: Vec::new(),
        drain: false,
        plan: false,
        allow_degraded: false,
        max_parallel: None,
        on: None,
        token: Some("gang-retry-token".to_owned()),
        replay_of: None,
    };
    let context = SubmitContext {
        cli: &cli,
        args: &args,
        hosts_for: &hosts_for,
        config: &config,
        inventory: &inventory,
        ledger: Some(Ledger::at(root.join("ledger.jsonl"))),
    };
    let submission = PreparedSubmission::Gang(prepared.clone());
    let mut options = SubmitOptions {
        token: args.token.clone(),
        run_id: None,
        allow_degraded: false,
        drain_to_completion: false,
        retention_days: 0,
        concurrency: 1,
        env_passthrough: Vec::new(),
        max_tenants: Some(config.limits.max_tenants),
        sampler: None,
        wall_clock: None,
    };
    let run_id =
        schedule::submission_run_id(&submission, &options).expect("stable coordinated run id");
    options.run_id = Some(run_id.clone());
    assert!(target.local, "authority host must use local routing");
    assert!(prepared.hosts.iter().all(|host| host.local));
    assert!(state_root.is_absolute());
    let transport = local_fixture_host_transport();
    assert_local_fixture_identity(&transport, &target);
    let client = spacedeck::jobs::JobClient::with_authority(&transport, authority.clone());

    let first = super::submit_gang_shared(
        &context,
        &prepared,
        &submission,
        &client,
        &options,
        &authority,
        &run_id,
    )
    .await
    .expect("first authority-backed gang submit");
    assert_eq!(first.0, ExitCode::Success);

    let observer = GangObserver::default();
    let second = schedule::submit_prepared_with_run_authority(
        &client,
        &submission,
        &options,
        &authority,
        &inventory,
        &observer,
    )
    .await
    .expect("replayed authority-backed gang submit");
    match second.outcome {
        SubmittedSubmission::AlreadyDone { owner } => {
            assert_eq!(owner.len(), 64, "{owner}");
            assert!(
                owner.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "{owner}"
            );
        }
        other => panic!("the token retry must answer AlreadyDone, got {other:?}"),
    }
    assert_eq!(
        observer.placed_count(),
        0,
        "the token retry placed a gang rank again"
    );

    // The rank's command appends one byte per launch; a retry that
    // launched again would leave two.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if !fs::read_to_string(&launch_marker)
            .unwrap_or_default()
            .is_empty()
        {
            break;
        }
        tokio_time::sleep(Duration::from_millis(20)).await;
    }
    tokio_time::sleep(Duration::from_millis(100)).await;
    let launches = fs::read_to_string(&launch_marker).unwrap_or_default();
    assert_eq!(
        launches, "x",
        "rank 0 must launch exactly once across the retry"
    );

    let selected = schedule::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "gang-retry",
        Some(&run_id),
    )
    .await
    .expect("select completed gang fixture run");
    assert_eq!(selected.record.run_id, run_id);
    wait_for_fixture_run_member_quiescence(&client, &target, &selected.record).await;
    assert_private_fixture_dir(&state_root);
    fs::remove_dir_all(&root).expect("remove quiescent gang fixture root");
    assert!(!root.exists(), "gang fixture root remains after cleanup");
}

/// A refused host in a multi-host set is omitted from a JSON plan without
/// contaminating stderr. Run the exercise in a child test process so stderr
/// remains observable without redirecting this process's shared descriptors.
#[cfg(unix)]
#[tokio::test]
async fn a_gang_json_plan_keeps_identity_exclusions_off_stderr() {
    const CHILD: &str = "SPACEDK_GANG_JSON_PLAN_STDERR_CHILD";
    if env::vars_os().any(|(key, _)| key == CHILD) {
        let root = private_cli_fixture_root("gang-json-plan-stderr");
        let bad_root = root.join("bad-state");
        let good_root = root.join("good-state");
        let config_path = root.join("config.toml");
        fs::create_dir_all(&bad_root).expect("bad host state root");
        fs::create_dir_all(&good_root).expect("good host state root");
        fs::write(&config_path, "[hosts.local]\nlocal = true\nslots = 1\n")
            .expect("private test inventory");

        let mut bad = test_support::test_host("bad");
        bad.local = true;
        bad.state_root = Some(bad_root.to_string_lossy().into_owned());
        bad.identity = Some(ExpectedIdentity {
            machine_id: None,
            hostname: Some("not-this-machine".to_owned()),
        });
        let mut good = test_support::test_host("good");
        good.local = true;
        good.peer_addr = Some("127.0.0.1".to_owned());
        good.state_root = Some(good_root.to_string_lossy().into_owned());
        let resolve = |expression: &str| -> Result<Vec<Host>, CliError> {
            assert_eq!(expression, "bad,good");
            Ok(vec![bad.clone(), good.clone()])
        };
        let text = "[manifest]\nname = \"json-plan\"\nkind = \"gang\"\non = \"bad,good\"\nworkers = 1\ncoord_port = 29519\n\n[job]\ncommand = [\"true\"]\n";
        let prepared = match schedule::prepare_submission(
            text,
            None,
            None,
            &Limits::default(),
            &super::core_resolver(&resolve),
        )
        .expect("prepared gang")
        {
            PreparedSubmission::Gang(prepared) => prepared,
            PreparedSubmission::Matrix(_) => {
                panic!("test manifest must prepare as a gang")
            }
        };
        let cli = Cli {
            config: Some(config_path),
            json: true,
            unsafe_any_host: false,
            command: None,
            implicit_tui: false,
        };
        let run_id = RunId::parse("a".repeat(64)).expect("run id");
        plan_gang_submission(&cli, &prepared, &Config::default(), &run_id)
            .await
            .expect("the healthy host admits the gang plan");
        fs::remove_dir_all(&root).expect("remove fixture root");
        assert!(!root.exists(), "fixture root remains after cleanup");
        return;
    }

    let output = Command::new(env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "job_cmds::submit::tests::a_gang_json_plan_keeps_identity_exclusions_off_stderr",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .expect("run isolated stderr assertion child");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("1 passed"),
        "child did not pass one test: {stdout}"
    );
    assert!(
        output.status.success(),
        "child failed: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "JSON plan wrote diagnostics to stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn set_values_are_typed_as_toml_would_type_them() {
    use spacedeck::manifest::AxisValue;

    let parsed = super::parse_axis_overrides(&[
        " seed = 3, 2.5 ,true,false, ppo,".to_owned(),
        "lr=0.1".to_owned(),
    ])
    .expect("well-formed overrides");
    assert_eq!(
        parsed,
        [
            (
                "seed".to_owned(),
                vec![
                    AxisValue::Int(3),
                    AxisValue::Float(2.5),
                    AxisValue::Bool(true),
                    AxisValue::Bool(false),
                    AxisValue::Str("ppo".to_owned()),
                ]
            ),
            ("lr".to_owned(), vec![AxisValue::Float(0.1)]),
        ]
    );

    for (raw, refusal) in [
        ("seed", "is not `axis=value`"),
        (" =1", "names no axis"),
        ("seed=, ,", "has no values"),
    ] {
        let error = super::parse_axis_overrides(&[raw.to_owned()]).expect_err(raw);
        assert!(error.contains(refusal), "{raw}: {error}");
        assert!(error.contains(&format!("{raw:?}")), "{raw}: {error}");
    }
}

#[test]
fn a_result_core_should_never_return_is_a_total_failure_in_either_face() {
    use clap::Parser as _;

    for json in [false, true] {
        let mut argv = vec!["spacedeck"];
        if json {
            argv.push("--json");
        }
        argv.extend(["submit", "sweep.toml"]);
        let cli = Cli::try_parse_from(argv).expect("submit parses");
        let mut printer = printer();
        printer.run_id = Some("a".repeat(64));
        let code = super::report_uninterpretable_result(&cli, &printer, "core said nonsense");
        assert_eq!(code, ExitCode::TotalFailure, "json: {json}");
    }
}
