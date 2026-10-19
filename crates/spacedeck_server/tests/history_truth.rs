//! `history` tells the reader how much of the trail it could not read.
//!
//! A damaged audit log is not a short one. The answer carries the
//! count of lines nothing could parse beside the records it did parse, so a
//! cockpit or an agent reading `history` cannot mistake a half-corrupt trail
//! for a quiet fleet.

#![cfg(feature = "http")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use spacedeck::Inventory;
use spacedeck::audit::{AuditEntry, AuditLog, Face};
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck_server::Spacedeck;
use spacedeck_server::http::router;
use tower::ServiceExt as _;

const TOKEN: &str = "correct-horse-battery-staple";

const INVENTORY: &str = r#"
[hosts."h[1-2]"]
addr = "h[1-2].example"
"#;

#[tokio::test]
async fn history_counts_the_audit_lines_it_could_not_parse() {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-http-history-truth-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let audit_path = dir.join("audit.jsonl");
    let log = AuditLog::at(audit_path.clone());
    log.append(
        &AuditEntry::new(Face::Cli, "run")
            .on("h1")
            .hosts(["h1".to_owned()]),
    )
    .unwrap();
    // Two lines a reader cannot use: one that is not JSON at all, and one
    // that is JSON of a schema this reader does not know.
    {
        use std::io::Write as _;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&audit_path)
            .unwrap();
        file.write_all(b"{\"schema\":\"spacedeck/audit-v99\",\"id\":\"x\"}\n")
            .unwrap();
        file.write_all(b"not json at all\n").unwrap();
    }
    log.append(
        &AuditEntry::new(Face::Cli, "run")
            .on("h2")
            .hosts(["h2".to_owned()]),
    )
    .unwrap();

    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir.join("plans")),
        Some(log),
        None,
    );
    let request = Request::builder()
        .uri("/api/v1/history?all_actors=true")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .body(Body::empty())
        .unwrap();
    let response = router(deck, TOKEN.to_owned())
        .oneshot(request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["records"].as_array().map(Vec::len), Some(2), "{body}");
    assert_eq!(body["skipped_lines"], 2, "{body}");
    let _ = std::fs::remove_dir_all(&dir);
}
