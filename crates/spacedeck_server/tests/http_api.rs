//! The HTTP face, driven through its own router.
//!
//! Everything here stops short of the network on purpose: authorisation, the
//! error shapes, and the plan gate are all decided before a single SSH
//! connection is opened, and those are the parts a mistake in would be
//! dangerous rather than merely broken.

#![cfg(feature = "http")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck::Inventory;
use spacedeck_server::http::router;
use spacedeck_server::Spacedeck;
use tower::ServiceExt as _;

const TOKEN: &str = "correct-horse-battery-staple";

fn deck(name: &str) -> Spacedeck {
    // Six hosts, so the default autoconfirm limit of two is exceeded and the
    // plan gate is exercised.
    let text = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let dir = std::env::temp_dir().join(format!("spacedeck-http-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir),
    )
}

async fn call(deck: Spacedeck, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = router(deck, TOKEN.to_owned())
        .oneshot(request)
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, body)
}

fn get(path: &str, token: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().uri(path);
    if let Some(token) = token {
        builder = builder.header("Authorization", format!("Bearer {token}"));
    }
    builder.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn health_is_the_one_endpoint_that_needs_no_token() {
    // It reveals nothing but the fact that something is listening, which
    // whoever reached the port already knows.
    let (status, body) = call(deck("health"), get("/health", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ok"], true);
    assert_eq!(body["service"], "spacedeck");
}

#[tokio::test]
async fn every_other_endpoint_refuses_without_a_token() {
    for path in [
        "/api/v1/fleet",
        "/api/v1/jobs",
        "/api/v1/jobs/sd-01JTESTTESTTESTTESTTESTTES/logs",
    ] {
        let (status, body) = call(deck("noauth"), get(path, None)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert_eq!(body["ok"], false, "{path}");
    }
}

#[tokio::test]
async fn a_wrong_token_is_refused_and_a_prefix_of_the_right_one_is_too() {
    for offered in ["wrong", &TOKEN[..TOKEN.len() - 1], &format!("{TOKEN}x")] {
        let (status, _) = call(deck("badauth"), get("/api/v1/fleet", Some(offered))).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{offered}");
    }
}

#[tokio::test]
async fn a_host_set_outside_the_inventory_is_refused_before_any_connection() {
    // The inventory is the allowlist, and there is no HTTP equivalent of
    // `--unsafe-any-host`.
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "not-a-host", "command": ["true"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("allowlist"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["ok"], false);
    assert!(
        body["error"].as_str().unwrap().contains("not-a-host"),
        "{body}"
    );
}

#[tokio::test]
async fn a_wide_run_answers_with_a_plan_rather_than_acting() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": ["rm", "-rf", "/tmp/x"]}).to_string(),
        ))
        .unwrap();
    let (status, body) = call(deck("gate"), request).await;

    // Accepted, not OK: nothing has happened yet, and the status code should
    // say so to a client that only reads status codes.
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body["confirmation_required"], true);
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));
    // The summary has to name what will actually happen, or the confirmation
    // step is theatre.
    let summary = body["summary"].as_str().unwrap();
    assert!(summary.contains("6 host(s)"), "{summary}");
    assert!(summary.contains("rm -rf /tmp/x"), "{summary}");
}

#[tokio::test]
async fn an_empty_command_is_refused() {
    let request = Request::builder()
        .uri("/api/v1/run")
        .method("POST")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"hosts": "@work", "command": []}).to_string(),
        ))
        .unwrap();
    let (status, _) = call(deck("empty"), request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_malformed_job_id_is_refused_rather_than_becoming_a_path() {
    // The id would otherwise reach a target as a path component.
    let (status, body) = call(
        deck("traversal"),
        get("/api/v1/jobs/..%2F..%2Fetc/logs", Some(TOKEN)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap().contains("job id"), "{body}");
}

#[cfg(feature = "mcp-http")]
#[tokio::test]
async fn the_mcp_mount_needs_the_token_too() {
    // A nested service does not inherit the handlers' own authorisation. The
    // first draft of that mount put the whole tool catalog — `run` and `submit`
    // included — behind no check at all, reachable by anything that could open
    // the port.
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "probe", "version": "1"}
        }
    })
    .to_string();

    let unauthenticated = Request::builder()
        .uri("/mcp")
        .method("POST")
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .body(Body::from(body.clone()))
        .unwrap();
    let (status, _) = call(deck("mcp-noauth"), unauthenticated).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let authenticated = Request::builder()
        .uri("/mcp")
        .method("POST")
        // `oneshot` synthesises a request rather than parsing one off a socket,
        // so the Host header a real client always sends has to be added by hand
        // — and the MCP transport checks for it.
        .header("Host", "localhost")
        .header("Authorization", format!("Bearer {TOKEN}"))
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .body(Body::from(body))
        .unwrap();
    let response = router(deck("mcp-auth"), TOKEN.to_owned())
        .oneshot(authenticated)
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
}
