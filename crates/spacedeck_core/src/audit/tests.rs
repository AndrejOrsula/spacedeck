#[cfg(feature = "system")]
use super::ACTOR;
#[cfg(feature = "system")]
use super::AUTHORISED_BY;
#[cfg(feature = "system")]
use super::AuditLog;
#[cfg(feature = "system")]
use super::AuditLookupError;
#[cfg(feature = "system")]
use super::ClientRecord;
#[cfg(feature = "system")]
use super::RunRecord;
#[cfg(feature = "system")]
use super::stamped;
use super::{AuditEntry, Face, Replay};
#[cfg(feature = "system")]
use crate::contract;
#[cfg(feature = "system")]
use crate::contract::Summary;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::io::ErrorKind;
use std::path::PathBuf;
#[cfg(feature = "system")]
use std::process;
#[cfg(feature = "system")]
use std::thread;
pub(super) fn model_entry(face: Face, action: &str) -> AuditEntry {
    serde_json::from_value(serde_json::json!({
        "schema": "spacedeck/v1",
        "id": "fixture-record",
        "at_unix_ms": 0,
        "at": "1970-01-01T00:00:00Z",
        "face": face,
        "actor": "fixture-user",
        "from": "fixture-host",
        "action": action,
        "hosts": [],
    }))
    .unwrap()
}

/// A prune keeps what it keeps exactly as it was.
#[cfg(feature = "system")]
#[test]
fn pruning_a_trail_keeps_every_newer_record_byte_for_byte() {
    let dir =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-prune-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    let log = AuditLog::at(path.clone());

    let now = 1_800_000_000_000_u64;
    let day = 86_400_000_u64;
    let mut old = AuditEntry::new(Face::Cli, "run").on("@work").argv(["true"]);
    old.at_unix_ms = now - 100 * day;
    let mut recent = AuditEntry::new(Face::Cli, "run")
        .on("@work")
        .argv(["false"]);
    recent.at_unix_ms = now - day;
    log.append(&old).unwrap();
    log.append(&recent).unwrap();
    // A line from a release this one does not know.
    fs::write(
        &path,
        format!(
            "{}{{\"schema\":\"spacedeck/v2\",\"something\":true}}\n",
            fs::read_to_string(&path).unwrap()
        ),
    )
    .unwrap();
    let before = fs::read_to_string(&path).unwrap();
    let kept_line = before
        .lines()
        .find(|line| line.contains("false"))
        .unwrap()
        .to_owned();

    // Without `--yes`: counted, and the file untouched.
    let would = log.prune(90 * day, now, true).unwrap();
    assert_eq!(would.removed, 1, "{would:?}");
    assert_eq!(fs::read_to_string(&path).unwrap(), before);

    let report = log.prune(90 * day, now, false).unwrap();
    assert_eq!(report.removed, 1, "{report:?}");
    // The unreadable line is kept and counted rather than deleted for
    // being unreadable, which is the one outcome a trail must not have.
    assert_eq!(report.unreadable, 1, "{report:?}");
    let after = fs::read_to_string(&path).unwrap();
    assert!(after.contains(&kept_line), "{after}");
    assert!(!after.contains("true\""), "{after}");
    assert!(after.contains("spacedeck/v2"), "{after}");

    // And the kept record still answers to its id.
    let found = super::find_record(&log, &recent.id, &recent.actor).unwrap();
    assert_eq!(found.id, recent.id);
    let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "system")]
#[test]
fn finding_a_missing_record_keeps_the_not_found_text_and_type() {
    let log = temp_log();
    let error = super::find_record(&log, "missing", "fixture-user").unwrap_err();
    assert!(matches!(
        &error,
        AuditLookupError::NotFound { id, path }
            if id == "missing" && path == log.path()
    ));
    assert_eq!(
        error.to_string(),
        format!("no record with id missing in {}", log.path().display())
    );
    let _ = fs::remove_dir_all(log.path().parent().unwrap());
}

#[cfg(feature = "system")]
#[test]
fn finding_an_ambiguous_record_keeps_the_ids_and_type() {
    let log = temp_log();
    let mut first = model_entry(Face::Cli, "run");
    first.id = "prefix-one".to_owned();
    let mut second = model_entry(Face::Cli, "run");
    second.id = "prefix-two".to_owned();
    log.append(&first).unwrap();
    log.append(&second).unwrap();

    let error = super::find_record(&log, "prefix", "fixture-user").unwrap_err();
    assert!(matches!(
        &error,
        AuditLookupError::Ambiguous { id, count, ids }
            if id == "prefix" && *count == 2 && ids == "prefix-one, prefix-two"
    ));
    assert_eq!(
        error.to_string(),
        "prefix names 2 records; give more of the id: prefix-one, prefix-two"
    );
    let _ = fs::remove_dir_all(log.path().parent().unwrap());
}

#[cfg(feature = "system")]
#[test]
fn an_unreadable_audit_log_keeps_the_read_error_type_and_text() {
    let log = temp_log();
    fs::create_dir_all(log.path().parent().unwrap()).unwrap();
    fs::create_dir(log.path()).unwrap();

    let error = super::find_record(&log, "anything", "fixture-user").unwrap_err();
    let AuditLookupError::Read { path, source } = &error else {
        panic!("expected a typed read error, got {error:?}");
    };
    assert_eq!(path, log.path());
    assert_eq!(source.kind(), ErrorKind::IsADirectory);
    assert_eq!(
        error.to_string(),
        format!("could not read {}: {source}", log.path().display())
    );
    let _ = fs::remove_dir_all(log.path().parent().unwrap());
}

// Replaying a record, moved here with `replay_of` from the command
// line, where it lived while the CLI was the only face that could replay.

#[test]
fn a_run_record_replays_with_everything_it_carried() {
    let entry = model_entry(Face::Cli, "run")
        .on("@work")
        .argv(["uname", "-m"])
        .cwd(Some("/tmp".to_owned()))
        .env(["TOKEN"]);
    assert_eq!(
        super::replay_of(&entry).unwrap(),
        Replay::Run {
            on: "@work".to_owned(),
            argv: vec!["uname".to_owned(), "-m".to_owned()],
            cwd: Some("/tmp".to_owned()),
            env: vec!["TOKEN".to_owned()],
            script: None,
        }
    );
}

/// A picked run replays on the one host it chose, by name, and never on
/// everything its set reaches; the flag is absent otherwise.
#[test]
fn a_picked_run_replays_on_the_host_it_chose() {
    let entry = model_entry(Face::Cli, "run")
        .on("@queues")
        .hosts(["queue7"])
        .argv(["uname", "-m"])
        .picked(true);
    let Replay::Run { on, .. } = super::replay_of(&entry).unwrap() else {
        panic!("a run replays as a run");
    };
    assert_eq!(on, "queue7");
    let json = serde_json::to_value(&entry).unwrap();
    assert_eq!(json["picked"], true);
    assert_eq!(json["on"], "@queues");

    let wide = entry.clone().hosts(["queue6", "queue7"]);
    assert!(
        super::replay_of(&wide)
            .unwrap_err()
            .contains("names 2 hosts")
    );

    let unpicked = entry.picked(false);
    let Replay::Run { on, .. } = super::replay_of(&unpicked).unwrap() else {
        panic!("a run replays as a run");
    };
    assert_eq!(on, "@queues");
    assert!(
        serde_json::to_value(&unpicked)
            .unwrap()
            .get("picked")
            .is_none()
    );
}

/// The cockpit's `run` recorded only the expression, the hosts and the
/// argv, so replaying one from `history` re-ran it in the wrong directory
/// and without the credentials it was given. `AuditEntry::for_run` names
/// every field a replay needs, so a face has to say `None` on purpose.
#[cfg(feature = "system")]
#[test]
fn a_cockpit_run_replays_with_its_directory_and_its_environment() {
    let hosts = vec!["edge".to_owned()];
    let argv = vec!["python".to_owned(), "train.py".to_owned()];
    let env = vec!["WANDB_API_KEY".to_owned()];
    let entry = AuditEntry::for_run(RunRecord {
        face: Face::Tui,
        on: "@work",
        hosts: &hosts,
        argv: &argv,
        cwd: Some("/srv/work"),
        env: &env,
        script: None,
        replay_of: None,
    });
    assert_eq!(
        super::replay_of(&entry).unwrap(),
        Replay::Run {
            on: "@work".to_owned(),
            argv,
            cwd: Some("/srv/work".to_owned()),
            env,
            script: None,
        }
    );
    // The names are recorded and the values are not: a secret never enters
    // this file.
    assert!(!serde_json::to_string(&entry).unwrap().contains("secret"));
}

#[test]
fn a_script_from_a_file_replays_by_path_and_a_body_is_refused_by_name() {
    let from_file = model_entry(Face::Cli, "run")
        .on("edge")
        .argv(["--script", "deploy.sh"])
        .script(Some("deploy.sh".to_owned()));
    match super::replay_of(&from_file).unwrap() {
        Replay::Run { argv, script, .. } => {
            assert!(argv.is_empty());
            assert_eq!(script, Some(PathBuf::from("deploy.sh")));
        }
        other @ Replay::Submit { .. } => panic!("{other:?}"),
    }
    let inline = model_entry(Face::Mcp, "run")
        .on("edge")
        .argv(["--script", "inline"]);
    let why = super::replay_of(&inline).unwrap_err();
    assert!(
        why.contains("MCP face") && why.contains("never recorded"),
        "{why}"
    );
}

#[test]
fn a_submit_needs_its_digest_and_other_verbs_do_not_replay() {
    let old = model_entry(Face::Cli, "submit")
        .on("@queues")
        .argv(["sweep.toml"]);
    assert!(
        super::replay_of(&old)
            .unwrap_err()
            .contains("predates the manifest digest")
    );
    let with = old.digest(Some("abc".to_owned()));
    assert_eq!(
        super::replay_of(&with).unwrap(),
        Replay::Submit {
            on: Some("@queues".to_owned()),
            manifest: PathBuf::from("sweep.toml"),
            digest: "abc".to_owned(),
        }
    );
    let cancel = model_entry(Face::Cli, "cancel").argv(["sd-1"]);
    assert!(
        super::replay_of(&cancel)
            .unwrap_err()
            .contains("only `run` and `submit`")
    );
    let mut unnamed = model_entry(Face::Cli, "run").on("edge").argv(["true"]);
    unnamed.id.clear();
    assert!(
        super::replay_of(&unnamed)
            .unwrap_err()
            .contains("predates record ids")
    );
}

#[cfg(feature = "system")]
fn temp_log() -> AuditLog {
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-audit-{}-{:?}",
        process::id(),
        thread::current().id()
    ));
    let _ = fs::remove_dir_all(&dir);
    AuditLog::at(dir.join("audit.jsonl"))
}

#[cfg(feature = "system")]
#[test]
fn a_record_is_one_line_of_json() {
    let log = temp_log();
    let entry = AuditEntry::new(Face::Cli, "run")
        .on("@work")
        .hosts(["edge", "queue1"])
        .argv(["uname", "-m"])
        .summary(Summary {
            total: 2,
            ok: 2,
            ..Summary::default()
        });
    log.append(&entry).unwrap();

    let text = fs::read_to_string(log.path()).unwrap();
    assert_eq!(text.lines().count(), 1);
    let parsed: AuditEntry = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(parsed.action, "run");
    assert_eq!(parsed.hosts, ["edge", "queue1"]);
    assert_eq!(parsed.argv, ["uname", "-m"]);
    assert_eq!(parsed.on.as_deref(), Some("@work"));
}

#[cfg(feature = "system")]
#[test]
fn every_record_has_an_id_and_two_in_one_millisecond_differ() {
    let a = AuditEntry::new(Face::Cli, "run");
    let b = AuditEntry::new(Face::Cli, "run");
    assert!(!a.id.is_empty());
    assert_ne!(a.id, b.id);
    // An old record without the field reads back with an empty id rather
    // than failing to parse.
    let old = r#"{"schema":"spacedeck/v1","at_unix_ms":1,"at":"x","face":"cli","actor":"a","from":"h","action":"run","hosts":[]}"#;
    let parsed: AuditEntry = serde_json::from_str(old).unwrap();
    assert!(parsed.id.is_empty());
    assert!(parsed.cwd.is_none() && parsed.env.is_empty() && parsed.replay_of.is_none());
}

#[cfg(feature = "system")]
#[test]
fn appending_never_rewrites_what_is_already_there() {
    let log = temp_log();
    for n in 0..5 {
        log.append(&AuditEntry::new(Face::Cli, format!("action{n}")))
            .unwrap();
    }
    let text = fs::read_to_string(log.path()).unwrap();
    assert_eq!(text.lines().count(), 5);
    assert!(text.contains("action0"));
    assert!(text.contains("action4"));
}

#[cfg(feature = "system")]
#[test]
fn the_argv_is_recorded_as_an_array_because_that_is_what_ran() {
    let log = temp_log();
    log.append(&AuditEntry::new(Face::Cli, "run").argv(["echo", "two words", "$(id)"]))
        .unwrap();
    let value: serde_json::Value =
        serde_json::from_str(fs::read_to_string(log.path()).unwrap().trim()).unwrap();
    assert_eq!(value["argv"][1], "two words");
    assert_eq!(value["argv"][2], "$(id)");
}

#[test]
fn a_plan_is_recorded_as_having_executed_nothing() {
    let entry = model_entry(Face::Cli, "run").plan_only();
    let value = serde_json::to_value(&entry).unwrap();
    assert_eq!(value["plan_only"], true);
}

#[test]
fn timestamps_convert_to_the_dates_they_are_known_to_mean() {
    assert_eq!(super::rfc3339_utc(0), "1970-01-01T00:00:00Z");
    assert_eq!(super::rfc3339_utc(1_000_000_000), "2001-09-09T01:46:40Z");
    // A leap day, which is where a naive conversion goes wrong.
    assert_eq!(super::rfc3339_utc(1_709_164_800), "2024-02-29T00:00:00Z");
    assert_eq!(super::rfc3339_utc(1_735_689_599), "2024-12-31T23:59:59Z");
}

#[cfg(feature = "system")]
#[test]
fn every_record_carries_the_schema_key_like_the_rest_of_the_surface() {
    let entry = AuditEntry::new(Face::Mcp, "submit");
    assert_eq!(entry.schema, contract::SCHEMA);
}

#[cfg(feature = "system")]
#[tokio::test]
async fn the_same_verb_through_three_faces_differs_only_in_the_face() {
    // "What does an audit line contain" had a different answer depending on
    // who wrote it: the server stamped the client and the token, and the
    // CLI and the cockpit — which append to the same file — stamped
    // neither. The stamping is at the one place a record is written now, so
    // a face cannot forget it.
    let client = ClientRecord {
        name: "claude-code".to_owned(),
        version: "1.0".to_owned(),
        protocol: "2026-07-28".to_owned(),
        extensions: Vec::new(),
        capabilities: Vec::new(),
    };

    // Outside any scope: nothing is invented. A person at a terminal is the
    // operator, and a client record for them would be a fact nothing
    // established.
    let bare = stamped(&AuditEntry::new(Face::Cli, "run"));
    assert!(bare.client.is_none() && bare.token.is_none());

    // Inside one: every face that appends gets the same attribution.
    let inside = ACTOR
        .scope(Some(client.clone()), async {
            AUTHORISED_BY
                .scope(Some("readonly".to_owned()), async {
                    [Face::Cli, Face::Mcp, Face::Server]
                        .map(|face| stamped(&AuditEntry::new(face, "run")))
                })
                .await
        })
        .await;
    for entry in &inside {
        assert_eq!(
            entry.client.as_ref().map(|c| c.name.as_str()),
            Some("claude-code")
        );
        assert_eq!(entry.token.as_deref(), Some("readonly"));
        assert_eq!(entry.action, "run");
    }
    assert_eq!(inside[0].face, Face::Cli);
    assert_eq!(inside[2].face, Face::Server);

    // A caller that knows better keeps what it said.
    let named = ACTOR
        .scope(Some(client), async {
            stamped(&AuditEntry::new(Face::Mcp, "run").token("full"))
        })
        .await;
    assert_eq!(named.token.as_deref(), Some("full"));
}

#[cfg(feature = "system")]
#[test]
fn finding_a_record_requires_its_schema_its_actor_and_its_id_prefix() {
    use std::io::Write as _;

    let log = temp_log();
    let entry = |id: &str, actor: &str| {
        let mut entry = model_entry(Face::Cli, "run");
        id.clone_into(&mut entry.id);
        actor.clone_into(&mut entry.actor);
        entry
    };
    log.append(&entry("wanted-1", "fixture-user")).unwrap();
    log.append(&entry("wanted-2", "someone-else")).unwrap();
    log.append(&entry("other-3", "fixture-user")).unwrap();
    let mut foreign = entry("wanted-4", "fixture-user");
    foreign.schema = "spacedeck/v0".to_owned();
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(log.path())
        .unwrap();
    writeln!(file, "{}", serde_json::to_string(&foreign).unwrap()).unwrap();
    drop(file);

    let found = super::find_record(&log, "wanted", "fixture-user").unwrap();
    assert_eq!(found.id, "wanted-1");
    assert_eq!(found.actor, "fixture-user");
    let _ = fs::remove_dir_all(log.path().parent().unwrap());
}
