#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{HttpReference, QueryKey, ROUTER, Route, serde_alias};
use crate::generated_doc;
use crate::generated_doc::GeneratedDoc;
use std::fs;
use syn::Expr;

fn routes(source: &str) -> Vec<Route> {
    let file = syn::parse_file(source).unwrap();
    super::collect_routes(&file)
}

#[test]
fn collector_keeps_literal_named_routes_and_chained_methods() {
    let found = routes(
        r#"
                fn fleet() {}
                fn sync_profiles() {}
                fn run_sync() {}
                fn build() {
                    Router::new()
                        .route("/fleet", get(fleet))
                        .route("/sync", get(sync_profiles).post(run_sync));
                }
            "#,
    );
    assert_eq!(
        found,
        vec![
            Route {
                path: "/fleet".to_owned(),
                method: "get".to_owned(),
                handler: "fleet".to_owned(),
            },
            Route {
                path: "/sync".to_owned(),
                method: "get".to_owned(),
                handler: "sync_profiles".to_owned(),
            },
            Route {
                path: "/sync".to_owned(),
                method: "post".to_owned(),
                handler: "run_sync".to_owned(),
            },
        ]
    );
}

#[test]
fn collector_boundary_skips_dynamic_paths_closures_and_mounts() {
    let found = routes(
        r#"
                fn fleet() {}
                fn build(path: &str, service: Service) {
                    for _ in 0..1 {
                        Router::new().route("/loop", get(fleet));
                    }
                    Router::new()
                        .route(path, get(fleet))
                        .route("/closure", get(|| async {}))
                        .nest_service("/static", service)
                        .nest_service("/mcp", service);
                }
            "#,
    );
    assert_eq!(
        found,
        vec![Route {
            path: "/loop".to_owned(),
            method: "get".to_owned(),
            handler: "fleet".to_owned(),
        }]
    );
}

#[test]
fn query_keys_come_from_the_handler_s_query_struct_and_need_a_doc_comment() {
    let file = syn::parse_file(
        r#"
                /// Query.
                #[serde(deny_unknown_fields)]
                struct JobsQuery {
                    /// Host set.
                    #[serde(alias = "on")]
                    hosts: Option<String>,
                    /// The watch identity.
                    control_id: String,
                }
                async fn jobs(Query(query): Query<JobsQuery>) {}
                struct Bare { hosts: Option<String> }
                async fn bare(Query(query): axum::extract::Query<Bare>) {}
            "#,
    )
    .unwrap();
    assert_eq!(
        super::query_keys(&file, "jobs").unwrap(),
        vec![
            QueryKey {
                name: "hosts".to_owned(),
                alias: Some("on".to_owned()),
                required: false,
                meaning: "Host set.".to_owned(),
            },
            QueryKey {
                name: "control_id".to_owned(),
                alias: None,
                required: true,
                meaning: "The watch identity.".to_owned(),
            },
        ]
    );
    assert!(super::query_keys(&file, "bare").is_err());
}

#[test]
fn generated_page_documents_queries_refusals_and_the_event_token() {
    let rendered = HttpReference.render().unwrap();
    assert!(
        rendered.contains("| `GET` | `/api/v1/jobs` | `hosts` (or `on`) |"),
        "{rendered}"
    );
    assert!(rendered.contains("`invalid_arguments`"), "{rendered}");
    assert!(rendered.contains("first text frame"), "{rendered}");
}

#[test]
fn generated_auth_and_shell_contract_matches_the_router_boundary() {
    let source = fs::read_to_string(generated_doc::repo_root().join(ROUTER)).unwrap();
    let file = syn::parse_file(&source).unwrap();
    let shell_paths = file
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Const(constant) if constant.ident == "SHELL" => {
                let Expr::Array(array) = &*constant.expr else {
                    panic!("SHELL must remain an array of public shell assets");
                };
                Some(
                    array
                        .elems
                        .iter()
                        .filter_map(|entry| match entry {
                            Expr::Tuple(tuple) => tuple.elems.first().and_then(super::literal),
                            _ => None,
                        })
                        .collect::<Vec<_>>(),
                )
            }
            _ => None,
        })
        .expect("router must keep its compiled SHELL paths");
    assert_eq!(
        shell_paths,
        [
            "/",
            "/index.html",
            "/manifest.webmanifest",
            "/icon.svg",
            "/icon-192.png",
            "/icon-512.png",
            "/icon-maskable-512.png",
            "/apple-touch-icon.png",
        ]
    );

    let rendered = HttpReference.render().unwrap();
    for path in &shell_paths {
        assert!(
            rendered.contains(&format!("`{path}`")),
            "missing {path}: {rendered}"
        );
    }
    assert!(source.contains("\"/sw.js\""), "{source}");
    assert!(
        rendered.contains("and `/sw.js` without a token"),
        "{rendered}"
    );

    assert!(
        source.contains("if let Some(dir) = cockpit_dir"),
        "{source}"
    );
    for path in ["/cockpit.js", "/cockpit_bg.wasm"] {
        assert!(
            source.contains(&format!("\"{path}\"")),
            "missing source path {path}"
        );
        assert!(
            rendered.contains(&format!("`{path}`")),
            "missing documented path {path}"
        );
    }
    assert!(
        rendered.contains("those two paths are absent otherwise"),
        "{rendered}"
    );
    assert!(
        rendered.contains("required on registered `/api/v1` routes"),
        "{rendered}"
    );
    assert!(
            rendered.contains("unknown `/api/v1` path is not registered: it returns 404 with `not_found`, without a token challenge"),
            "{rendered}"
        );
}

#[test]
fn the_body_host_key_sentence_matches_the_router_s_bodies() {
    // The page said bodies take only `hosts`, while the sync body's key is
    // `on` with `hosts` as its alias. Pin which bodies read `on` so the
    // sentence has to change with them.
    let text = fs::read_to_string(generated_doc::repo_root().join(ROUTER)).unwrap();
    let file = syn::parse_file(&text).unwrap();
    let reads_on: Vec<String> = file
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Struct(body) if body.ident.to_string().ends_with("Body") => {
                let on = body.fields.iter().any(|field| {
                    field.ident.as_ref().is_some_and(|name| name == "on")
                        || serde_alias(&field.attrs).as_deref() == Some("on")
                });
                on.then(|| body.ident.to_string())
            }
            _ => None,
        })
        .collect();
    assert_eq!(reads_on, ["SyncBody"]);

    let rendered = HttpReference.render().unwrap();
    assert!(!rendered.contains("take only `hosts`"), "{rendered}");
    assert!(
        rendered.contains("the body of `POST /api/v1/sync`, whose key is `on`"),
        "{rendered}"
    );
}

#[test]
fn generated_scope_names_unsupported_surfaces() {
    let rendered = HttpReference.render().unwrap();
    assert!(rendered.contains("Closure handlers"), "{rendered}");
    assert!(rendered.contains("static-file mounts"), "{rendered}");
    assert!(rendered.contains("nested `/mcp` service"), "{rendered}");
}
