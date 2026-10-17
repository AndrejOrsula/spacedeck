//! The `http` generator: `docs/reference/http.md`.
//!
//! `spacedeck serve` is a wire contract — the cockpit speaks it, `tui --remote`
//! speaks it, and the frontend spec advertises it as "REST + WebSocket" — and until this
//! generator existed its routes lived only in prose, in two documents that
//! disagreed with each other and with the router. A review found
//! eight routes in the code and seven described anywhere.
//!
//! The source of truth is the `Router` itself: every `.route("<path>",
//! <method>(<handler>))` in `http.rs`, paired with the doc comment on the
//! handler it names. That pairing is the point — a route whose handler has no
//! doc comment stops the run, so a new endpoint cannot be added without saying
//! what it is for.
//!
//! The catalog intentionally covers only API routes with literal path strings
//! and named function handlers. Closure handlers, static-file mounts, and the
//! nested MCP service are separate surfaces; literal named routes inside loops
//! still belong to this table.
//!
//! This collector does not generate request or response bodies. Routes use
//! their typed server answers; the CLI schema endpoint describes CLI contracts,
//! not a complete HTTP schema. Protocol behavior is documented in the CLI spec and
//! `docs/automation.md`.

use crate::error::{Error, Result};
use crate::generated_doc::{GeneratedDoc, repo_root};
use std::fmt::Write as _;
use syn::visit::Visit;

/// This generator's name, for fail-closed error messages.
const GENERATOR: &str = "http";

/// The file whose router is the contract.
const ROUTER: &str = "crates/spacedeck_server/src/http.rs";

/// The scope printed with the generated table, so the page does not imply that
/// AST collection covers closures, static files or the nested MCP service.
const CATALOG_SCOPE: &str = "This table covers API routes registered with a literal path and a named function handler. Literal named routes inside loops are included. Closure handlers, static-file mounts, and the nested `/mcp` service are documented separately because they are outside this collector's boundary.";

/// Authentication boundary and browser files registered beside the API.
///
/// The hand-written introduction is outside this generator's marker. Keep the
/// generated contract explicit about the route-layer boundary and the exact
/// public paths so a broad statement there cannot be mistaken for router
/// behavior.
const AUTH_AND_SHELL: &str = "### Authentication and browser files\n\n\
The bearer token is required on registered `/api/v1` routes and on the `/mcp` mount when MCP-over-HTTP is enabled. An unknown `/api/v1` path is not registered: it returns 404 with `not_found`, without a token challenge. `/health` and the browser files below are public. For HTTP routes, send `Authorization: Bearer <token>`; the scheme is case-insensitive. The full token authorizes reads and mutations. If a read-only token is configured, it authorizes read routes, while a mutation returns 403 with `refused`.\n\n\
The compiled shell serves `/`, `/index.html`, `/manifest.webmanifest`, `/icon.svg`, `/icon-192.png`, `/icon-512.png`, `/icon-maskable-512.png`, `/apple-touch-icon.png` and `/sw.js` without a token. If a cockpit bundle directory is configured, `/cockpit.js` and `/cockpit_bg.wasm` are served from it; those two paths are absent otherwise. These files do not expose fleet data; API requests made by the cockpit still need a token.";

/// How every refusal on `/api/v1` is shaped, and the listener's own codes.
///
/// Prose in the generator rather than in the page's hand-written half: the page
/// outside the markers is not edited, and this is a contract the router
/// enforces (`json_refusals`, `authorised`, the body deadline), so it lives
/// beside the collector that reads that router.
const ERRORS: &str = "### Refusals\n\n\
Every refusal under `/api/v1` is a JSON body `{\"schema\", \"ok\": false, \"code\", \"error\"}`, \
whatever refused it — a handler, an extractor that could not read the body or query, or the router \
itself. `code` is one of the refusal codes in `errors.md`: `not_found` with 404 for an \
unknown `/api/v1` path, or a job, profile or record that is not there; `invalid_arguments` with 400, \
405, 413, 415 or 422 for a request this API cannot read, including an unknown query key and any \
query string at all on a route that is not a `GET` — a mutation's arguments are its JSON body, and \
`POST /api/v1/run?plan=true` is refused rather than run; `unreachable` with 503 for a read no host \
answered or a ping that never ran, with `retryable` when the transport could classify the \
failure. A failed ping keeps its row beside the `code`. Three codes belong to the listener rather than the operation: `unauthorized` (401, no \
valid bearer token), `refused` (403, the read-only token on a route that changes something) and \
`timeout` (408, the body did not arrive within the body deadline). `GET /api/v1/jobs` and \
`GET /api/v1/sessions` answer 503 with `ok: false` and `code: unreachable` when no host answered, \
keeping the listing's own fields; one host answering with nothing is a 200.";

/// How the event stream authenticates, which a route table cannot show.
const EVENTS: &str = "### The event stream's token\n\n\
`/api/v1/events` accepts `Authorization: Bearer <token>` on the upgrade. If no valid bearer token \
is supplied in the header, the client must send the raw token — not `Bearer <token>` — as its first \
text frame within five seconds. The full or configured read-only token is accepted. Nothing is \
streamed until the token is accepted; a missing, wrong or late token closes the socket with code \
1008 and a readable reason.";

/// Generates the HTTP reference page.
#[derive(Debug)]
pub struct HttpReference;

impl GeneratedDoc for HttpReference {
    fn path(&self) -> &'static str {
        "docs/reference/http.md"
    }

    fn label(&self) -> &'static str {
        "http"
    }

    fn render(&self) -> Result<String> {
        let text = std::fs::read_to_string(repo_root().join(ROUTER))
            .map_err(|io| Error::io(ROUTER, io))?;
        let parsed = syn::parse_file(&text).map_err(|error| {
            Error::unclassifiable(GENERATOR, format!("{ROUTER} does not parse: {error}"))
        })?;

        let routes = collect_routes(&parsed);
        if routes.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{ROUTER} declares no routes; the router moved and this generator did not"),
            ));
        }

        let mut out = String::new();
        let _ = writeln!(out, "{CATALOG_SCOPE}\n");
        let _ = writeln!(out, "| Method | Path | Handler | What it is for |");
        let _ = writeln!(out, "|--------|------|---------|----------------|");
        for route in &routes {
            let summary = summary_of(&parsed, &route.handler)?;
            let _ = writeln!(
                out,
                "| `{}` | `{}` | `{}` | {summary} |",
                route.method.to_uppercase(),
                route.path,
                route.handler
            );
        }

        let _ = writeln!(out, "\n{AUTH_AND_SHELL}");
        let _ = writeln!(out, "\n### Query parameters\n");
        let _ = writeln!(
            out,
            "A route reads only the keys listed for it and refuses any other with 400 and \
             `invalid_arguments`; a route with no rows here takes no query at all. `on` \
             is accepted wherever `hosts` is listed below. Where a request body takes a host \
             set its key is `hosts` and `on` is refused, except the body of \
             `POST /api/v1/sync`, whose key is `on` and which also accepts `hosts`.\n"
        );
        let _ = writeln!(out, "| Method | Path | Key | Required | Meaning |");
        let _ = writeln!(out, "|--------|------|-----|----------|---------|");
        for route in &routes {
            for key in query_keys(&parsed, &route.handler)? {
                let name = match &key.alias {
                    Some(alias) => format!("`{}` (or `{alias}`)", key.name),
                    None => format!("`{}`", key.name),
                };
                let _ = writeln!(
                    out,
                    "| `{}` | `{}` | {name} | {} | {} |",
                    route.method.to_uppercase(),
                    route.path,
                    if key.required { "yes" } else { "no" },
                    key.meaning
                );
            }
        }
        let _ = writeln!(out, "\n{ERRORS}\n\n{EVENTS}");
        Ok(out)
    }
}

/// One query-string key a route reads.
#[derive(Debug, PartialEq, Eq)]
struct QueryKey {
    /// The key, as the struct field spells it.
    name: String,
    /// A `#[serde(alias = "...")]` the key also answers to.
    alias: Option<String>,
    /// Whether the field is not an `Option`.
    required: bool,
    /// The first paragraph of the field's doc comment.
    meaning: String,
}

/// The query keys a handler reads, from the `Query<T>` in its signature.
///
/// Fail-closed like [`summary_of`]: a query struct field without a doc comment
/// stops the run, so a key cannot be added to a route without the page saying
/// what it means — the drift a review found, where no query key
/// was documented anywhere and a misspelled one was silently ignored.
fn query_keys(file: &syn::File, handler: &str) -> Result<Vec<QueryKey>> {
    let Some(function) = file.items.iter().find_map(|item| match item {
        syn::Item::Fn(function) if function.sig.ident == handler => Some(function),
        _ => None,
    }) else {
        return Ok(Vec::new());
    };
    let mut keys = Vec::new();
    for input in &function.sig.inputs {
        let syn::FnArg::Typed(typed) = input else {
            continue;
        };
        let Some(query) = query_type(&typed.ty) else {
            continue;
        };
        let Some(structure) = file.items.iter().find_map(|item| match item {
            syn::Item::Struct(structure) if structure.ident == query => Some(structure),
            _ => None,
        }) else {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("`{handler}` reads `Query<{query}>`, which is not a struct in {ROUTER}"),
            ));
        };
        for field in &structure.fields {
            let Some(ident) = &field.ident else {
                continue;
            };
            let meaning = doc_comment(&field.attrs)
                .split("\n\n")
                .next()
                .unwrap_or_default()
                .replace('\n', " ")
                .replace('|', "\\|")
                .trim()
                .to_owned();
            if meaning.is_empty() {
                return Err(Error::unclassifiable(
                    GENERATOR,
                    format!(
                        "the query key `{ident}` of `{query}` has no doc comment to describe it"
                    ),
                ));
            }
            keys.push(QueryKey {
                name: ident.to_string(),
                alias: serde_alias(&field.attrs),
                required: !is_option(&field.ty),
                meaning,
            });
        }
    }
    Ok(keys)
}

/// `T` when a type is `Query<T>`, whatever path prefix names `Query`.
fn query_type(ty: &syn::Type) -> Option<String> {
    let syn::Type::Path(path) = ty else {
        return None;
    };
    let last = path.path.segments.last()?;
    if last.ident != "Query" {
        return None;
    }
    let syn::PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return None;
    };
    match arguments.args.first()? {
        syn::GenericArgument::Type(syn::Type::Path(inner)) => {
            Some(inner.path.segments.last()?.ident.to_string())
        }
        _ => None,
    }
}

/// Whether a field's type is `Option<...>`.
fn is_option(ty: &syn::Type) -> bool {
    matches!(ty, syn::Type::Path(path)
        if path.path.segments.last().is_some_and(|segment| segment.ident == "Option"))
}

/// The value of a field's `#[serde(alias = "...")]`, when it has one.
fn serde_alias(attrs: &[syn::Attribute]) -> Option<String> {
    let mut alias = None;
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("alias") {
                let value: syn::LitStr = meta.value()?.parse()?;
                alias = Some(value.value());
            } else if meta.input.peek(syn::Token![=]) {
                let _: syn::Expr = meta.value()?.parse()?;
            }
            Ok(())
        });
    }
    alias
}

/// Collects the documented route set in the order used by the reference page.
fn collect_routes(parsed: &syn::File) -> Vec<Route> {
    let mut collector = RouteCollector::default();
    collector.visit_file(parsed);
    // Method chains are visited outermost-first. Sorting by path makes the
    // output independent of that traversal order while preserving each
    // path's method order.
    collector.routes.sort_by(|a, b| a.path.cmp(&b.path));
    collector.routes
}

/// One route as the router declares it.
#[derive(Debug, PartialEq, Eq)]
struct Route {
    /// The path, exactly as axum matches it — `{id}` braces included.
    path: String,
    /// `get`, `post`, and whatever else is added later.
    method: String,
    /// The handler function's name, which is where the prose comes from.
    handler: String,
}

/// Walks the file for `.route(path, method(handler))` calls.
///
/// A visitor rather than a scan of the top-level items, because the router is
/// built inside a function and several routes are added in a loop or behind an
/// `if`. Anything with a literal path and a named handler is a route; the two
/// closures in `http.rs` — the PWA shell and the service worker — have no
/// handler to document and are deliberately skipped by the same rule.
#[derive(Debug, Default)]
struct RouteCollector {
    routes: Vec<Route>,
}

impl Visit<'_> for RouteCollector {
    fn visit_expr_method_call(&mut self, call: &syn::ExprMethodCall) {
        if call.method == "route"
            && call.args.len() == 2
            && let Some(path) = literal(&call.args[0])
        {
            for (method, handler) in call
                .args
                .get(1)
                .map(methods_and_handlers)
                .unwrap_or_default()
            {
                self.routes.push(Route {
                    path: path.clone(),
                    method,
                    handler,
                });
            }
        }
        syn::visit::visit_expr_method_call(self, call);
    }
}

/// The string an expression is, when it is a plain string literal.
fn literal(expr: &syn::Expr) -> Option<String> {
    match expr {
        syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) => Some(text.value()),
        _ => None,
    }
}

/// Every method handler a route argument names.
///
/// One for `get(fleet)`, two for `get(sync_profiles).post(run_sync)` — the
/// chained form, which axum requires when one path answers two methods. A
/// scan that only understood the first form dropped *both* rows for such a
/// path rather than one, which is the failure this generator exists to
/// prevent: the route that vanished from the page was still in the router.
fn methods_and_handlers(expr: &syn::Expr) -> Vec<(String, String)> {
    match expr {
        syn::Expr::MethodCall(chained) => {
            let mut found = methods_and_handlers(&chained.receiver);
            if let Some(syn::Expr::Path(handler)) = chained.args.first()
                && let Some(name) = handler.path.segments.last()
            {
                found.push((chained.method.to_string(), name.ident.to_string()));
            }
            found
        }
        _ => method_and_handler(expr).into_iter().collect(),
    }
}

/// `get(fleet)` as `("get", "fleet")`.
fn method_and_handler(expr: &syn::Expr) -> Option<(String, String)> {
    let syn::Expr::Call(call) = expr else {
        return None;
    };
    let syn::Expr::Path(method) = &*call.func else {
        return None;
    };
    let method = method.path.segments.last()?.ident.to_string();
    let syn::Expr::Path(handler) = call.args.first()? else {
        return None;
    };
    Some((method, handler.path.segments.last()?.ident.to_string()))
}

/// The first sentence of a handler's doc comment.
///
/// Fail-closed: a route whose handler has no doc comment stops the run. The
/// alternative is a table row with an empty cell, which reads as "this endpoint
/// does nothing in particular" rather than as "nobody wrote this down".
fn summary_of(file: &syn::File, handler: &str) -> Result<String> {
    for item in &file.items {
        let syn::Item::Fn(function) = item else {
            continue;
        };
        if function.sig.ident != handler {
            continue;
        }
        let doc = doc_comment(&function.attrs);
        let first = doc
            .split("\n\n")
            .next()
            .unwrap_or_default()
            .replace('\n', " ")
            .replace('|', "\\|")
            .trim()
            .to_owned();
        if first.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("the handler `{handler}` is routed but has no doc comment to describe it"),
            ));
        }
        return Ok(first);
    }
    Err(Error::unclassifiable(
        GENERATOR,
        format!("the router names `{handler}`, which is not a function in {ROUTER}"),
    ))
}

/// Every `///` line of an item, joined.
fn doc_comment(attrs: &[syn::Attribute]) -> String {
    let mut out = String::new();
    for attr in attrs {
        let syn::Meta::NameValue(pair) = &attr.meta else {
            continue;
        };
        if !pair.path.is_ident("doc") {
            continue;
        }
        if let syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) = &pair.value
        {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(text.value().trim());
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn routes(source: &str) -> Vec<Route> {
        let file = syn::parse_file(source).unwrap();
        collect_routes(&file)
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
            query_keys(&file, "jobs").unwrap(),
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
        assert!(query_keys(&file, "bare").is_err());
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
        let source = std::fs::read_to_string(repo_root().join(ROUTER)).unwrap();
        let file = syn::parse_file(&source).unwrap();
        let shell_paths = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Const(constant) if constant.ident == "SHELL" => {
                    let syn::Expr::Array(array) = &*constant.expr else {
                        panic!("SHELL must remain an array of public shell assets");
                    };
                    Some(
                        array
                            .elems
                            .iter()
                            .filter_map(|entry| match entry {
                                syn::Expr::Tuple(tuple) => tuple.elems.first().and_then(literal),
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
        let text = std::fs::read_to_string(repo_root().join(ROUTER)).unwrap();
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
}
