#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{WatchSessionEvent, list, shared};
use crate::error::CliError;
use spacedeck::contract;
use spacedeck::contract::ExitCode;
use spacedeck::jobs::JobClientError;
use spacedeck::session::{Backend, Session};
use spacedeck::transport::TransportError;

/// And the `jobs` rule: only a listing that reached no host failed.
/// A host that answered with nothing is an answer, even beside one that
/// could not be asked.
#[test]
fn a_sessions_listing_fails_only_when_it_reached_no_host() {
    assert_eq!(list::sessions_exit_code(2, 2), ExitCode::TotalFailure);
    assert_eq!(list::sessions_exit_code(1, 1), ExitCode::TotalFailure);
    // One host answered "no sessions", one was down: partial, still 0,
    // with the down host counted in `summary.unreachable`.
    assert_eq!(list::sessions_exit_code(2, 1), ExitCode::Success);
    assert_eq!(list::sessions_exit_code(2, 0), ExitCode::Success);
    assert_eq!(list::sessions_exit_code(0, 0), ExitCode::Success);
}

/// The hint is optional, and a name that is not a backend is refused rather
/// than ignored: a typo that silently meant "look everywhere" would peek at
/// the wrong multiplexer and report the session missing.
#[test]
fn a_backend_hint_is_optional_and_a_typo_is_refused() {
    assert_eq!(shared::backend_hint(None).unwrap(), None);
    assert_eq!(
        shared::backend_hint(Some("tmux")).unwrap(),
        Some(Backend::Tmux)
    );
    assert_eq!(
        shared::backend_hint(Some("zellij")).unwrap(),
        Some(Backend::Zellij)
    );
    let error = shared::backend_hint(Some("screeen")).unwrap_err();
    assert!(error.contains("screeen"), "{error}");
    assert!(error.contains("not a known session backend"), "{error}");
}

#[test]
fn pane_event_preserves_the_existing_wire_fields_and_bytes_as_text() {
    let event = WatchSessionEvent::pane("edge", "dev", Backend::Zellij, b"ok\n\xff");
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(
        value,
        serde_json::json!({
            "schema": contract::SCHEMA,
            "type": "pane",
            "host": "edge",
            "session": "dev",
            "backend": "zellij",
            "text": "ok\n�",
        })
    );

    let wire = serde_json::to_string(&event).unwrap();
    assert!(!wire.contains('\n'), "pane events are one NDJSON record");
    assert_eq!(
        serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
        event
    );
}

#[test]
fn read_error_summary_preserves_error_without_a_synthetic_counts_object() {
    let event = WatchSessionEvent::error(CliError::usage("session ended".to_owned()));
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(
        value,
        serde_json::json!({
            "schema": contract::SCHEMA,
            "type": "summary",
            "ok": false,
            "error": "session ended",
        })
    );
    assert!(value.get("summary").is_none());
    let wire = serde_json::to_string(&event).unwrap();
    assert!(
        !wire.contains('\n'),
        "error summaries are one NDJSON record"
    );
    assert_eq!(
        serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
        event
    );
}

#[test]
fn read_error_summary_preserves_transport_host_and_source_retryability() {
    for (source, retryable) in [
        (
            TransportError::Unreachable {
                host: "edge".to_owned(),
                message: "offline".to_owned(),
            },
            true,
        ),
        (
            TransportError::AuthFailed {
                host: "edge".to_owned(),
                message: "refused".to_owned(),
            },
            false,
        ),
    ] {
        let message = source.to_string();
        let event = WatchSessionEvent::error(CliError::from(JobClientError::Transport(source)));
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            serde_json::json!({
                "schema": contract::SCHEMA,
                "type": "summary",
                "ok": false,
                "error": message,
                "code": "unreachable",
                "host": "edge",
                "retryable": retryable,
            })
        );
        let wire = serde_json::to_string(&event).unwrap();
        assert_eq!(
            serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
            event
        );
    }
}

#[test]
fn legacy_watch_summaries_decode_without_inventing_error_metadata() {
    for value in [
        serde_json::json!({
            "schema": contract::SCHEMA,
            "type": "summary",
            "ok": false,
            "error": "session ended",
        }),
        serde_json::json!({
            "schema": contract::SCHEMA,
            "type": "summary",
            "ok": false,
            "summary": { "total": 1, "cancelled": 1 },
        }),
    ] {
        let event = serde_json::from_value::<WatchSessionEvent>(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), value);
    }
}

#[test]
fn cancellation_summary_preserves_the_existing_counts_object() {
    let event = WatchSessionEvent::cancelled();
    let value = serde_json::to_value(&event).unwrap();
    assert_eq!(
        value,
        serde_json::json!({
            "schema": contract::SCHEMA,
            "type": "summary",
            "ok": false,
            "summary": { "total": 1, "cancelled": 1 },
        })
    );
    assert!(value.get("error").is_none());
    let wire = serde_json::to_string(&event).unwrap();
    assert!(
        !wire.contains('\n'),
        "cancellation summaries are one NDJSON record"
    );
    assert_eq!(
        serde_json::from_str::<WatchSessionEvent>(&wire).unwrap(),
        event
    );
}

/// A row says which sessions are live: an exited one is never read as busy.
#[test]
fn a_session_row_names_its_state_and_windows() {
    let session = |attached: bool, exited: bool, windows: Option<u32>| Session {
        backend: Backend::Tmux,
        name: "train".to_owned(),
        created_unix: None,
        attached,
        windows,
        exited,
    };
    assert_eq!(
        list::session_row("queue3", &session(true, false, Some(2))),
        format!("{:<32}  tmux     attached    2 window(s)", "queue3/train")
    );
    assert_eq!(
        list::session_row("queue3", &session(false, false, None)),
        format!("{:<32}  tmux     detached    - window(s)", "queue3/train")
    );
    assert!(
        list::session_row("queue3", &session(true, true, Some(1))).contains("  exited  "),
        "an exited session is exited even with a client"
    );
}

/// An empty listing names the exited sessions it hid, and the flag that
/// shows them, unless `--all` already did.
#[test]
fn an_empty_listing_names_what_it_hid() {
    assert_eq!(
        list::no_sessions_line(2, false),
        "no live sessions (2 exited; --all shows them)"
    );
    assert_eq!(list::no_sessions_line(2, true), "no sessions");
    assert_eq!(list::no_sessions_line(0, false), "no sessions");
}
