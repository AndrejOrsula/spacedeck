use super::{AuditEntry, Face};
#[cfg(feature = "system")]
#[test]
fn an_entry_records_the_machine_it_was_issued_from() {
    // Shared home directories need machine-scoped job state. The audit log
    // is a single append-only file, so each entry records its source machine.
    let entry = AuditEntry::new(Face::Cli, "run");
    assert!(!entry.from.is_empty());
    assert_eq!(entry.from, super::local_hostname());
}

#[cfg(feature = "system")]
#[test]
fn the_hostname_is_read_from_the_kernel_and_never_guessed() {
    let name = super::local_hostname();
    // `unknown` rather than a guess is the failure mode: a wrong name in an
    // audit log is worse than an absent one.
    assert!(name == "unknown" || !name.contains(char::is_whitespace));
}

#[cfg(feature = "system")]
#[test]
fn the_actor_falls_back_from_user_to_logname_to_unknown_and_is_never_empty() {
    // The writer and every own-actor filter share this one answer. When
    // they differed — the writer fell back to `LOGNAME`, the filters to
    // an empty string that disables filtering — a service without `USER`
    // showed every actor's records and never matched its own.
    let some = |value: &str| Some(value.to_owned());
    assert_eq!(super::actor_from([some("ana"), some("bo")]), "ana");
    assert_eq!(super::actor_from([None, some("bo")]), "bo");
    assert_eq!(super::actor_from([some(""), some("bo")]), "bo");
    assert_eq!(super::actor_from([None, None]), "unknown");
    assert_eq!(super::actor_from([some(""), some("")]), "unknown");
    assert!(!super::current_actor().is_empty());
    assert_eq!(
        AuditEntry::new(Face::Cli, "run").actor,
        super::current_actor()
    );
}

#[test]
fn the_field_survives_the_round_trip_through_json() {
    let entry = super::tests::model_entry(Face::Mcp, "submit");
    let text = serde_json::to_string(&entry).unwrap();
    let back: AuditEntry = serde_json::from_str(&text).unwrap();
    assert_eq!(back.from, entry.from);
}
