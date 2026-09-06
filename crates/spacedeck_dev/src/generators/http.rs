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
//! What this page deliberately does not generate: the request and response
//! bodies. Those are the envelope and the stream, they are described
//! once in the CLI spec and in `docs/automation.md`, and a second machine-made copy of
//! them would be a second thing to keep true.

use crate::error::{Error, Result};
use crate::generated_doc::{repo_root, GeneratedDoc};
use std::fmt::Write as _;
use syn::visit::Visit;

/// This generator's name, for fail-closed error messages.
const GENERATOR: &str = "http";

/// The file whose router is the contract.
const ROUTER: &str = "crates/spacedeck_server/src/http.rs";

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

        let mut routes = RouteCollector::default();
        routes.visit_file(&parsed);
        // By path, because a method chain is visited outermost-first and the
        // order that produces is neither the declaration order nor anything a
        // reader would predict. Sorted, it is stable across a refactor of the
        // chain, which is what makes `--mode check` a check of the routes
        // rather than of how they happen to be written.
        routes.routes.sort_by(|a, b| a.path.cmp(&b.path));
        if routes.routes.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{ROUTER} declares no routes; the router moved and this generator did not"),
            ));
        }

        let mut out = String::new();
        let _ = writeln!(out, "| Method | Path | Handler | What it is for |");
        let _ = writeln!(out, "|--------|------|---------|----------------|");
        for route in &routes.routes {
            let summary = summary_of(&parsed, &route.handler)?;
            let _ = writeln!(
                out,
                "| `{}` | `{}` | `{}` | {summary} |",
                route.method.to_uppercase(),
                route.path,
                route.handler
            );
        }
        Ok(out)
    }
}

/// One route as the router declares it.
#[derive(Debug)]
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
        if call.method == "route" && call.args.len() == 2 {
            if let Some(path) = literal(&call.args[0]) {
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
            if let Some(syn::Expr::Path(handler)) = chained.args.first() {
                if let Some(name) = handler.path.segments.last() {
                    found.push((chained.method.to_string(), name.ident.to_string()));
                }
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
