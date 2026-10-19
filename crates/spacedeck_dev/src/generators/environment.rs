//! The `environment` generator: `docs/reference/environment.md`.
//!
//! Two sources of truth, because there are two kinds of environment variable
//! here and neither can produce the other:
//!
//! - **read** — a variable spacedeck reads out of its own environment. The truth
//!   is the `std::env::var`/`var_os` call sites, collected by walking the
//!   workspace's expressions with `syn::visit`. An `env::var` call lives inside
//!   a function body, so nothing that stops at items would see it.
//! - **set** — a variable spacedeck puts into some *other* process's
//!   environment. `SPACEDECK_SCRIPT_B64` is the wire protocol's own variable:
//!   it never appears in a `var` call because the process that reads it
//!   is the remote `sh`. Its truth is the `const` that names it, cross-checked
//!   against the file the catalog points at.
//!
//! Neither source carries prose. A call site knows the name and nothing else, so
//! the descriptions are curated in `environment.toml` — and the generator is
//! fail-closed in both directions: a variable read by the code and missing from
//! the catalog stops the run, and so does a catalog entry that nothing reads.
//! Drift can therefore only be a red build, never a quiet omission.

use crate::error::{Error, Result};
use crate::generated_doc::{GeneratedDoc, repo_root};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use syn::visit::Visit;

/// This generator's name, for fail-closed error messages.
const GENERATOR: &str = "environment";

/// The curated half of the page.
const CATALOG: &str = "crates/spacedeck_dev/environment.toml";

/// Generates the environment reference page.
#[derive(Debug)]
pub struct EnvironmentReference;

impl GeneratedDoc for EnvironmentReference {
    fn path(&self) -> &'static str {
        "docs/reference/environment.md"
    }

    fn label(&self) -> &'static str {
        "environment"
    }

    fn render(&self) -> Result<String> {
        let catalog = load_catalog()?;
        let sites = discover_read_sites()?;
        reconcile(&catalog, &sites)?;
        Ok(render_page(&catalog, &sites))
    }
}

/// Where a variable is read, and by whom it matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Scope {
    /// Part of the tool's user-facing surface.
    User,
    /// A knob for working on spacedeck itself: test gates, and nothing a user
    /// of the binary would set.
    Developer,
}

/// Which direction the variable travels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Origin {
    /// spacedeck reads it from its own environment.
    Read,
    /// spacedeck sets it in another process's environment.
    Set,
}

/// One catalog entry.
#[derive(Debug, Deserialize)]
struct Entry {
    scope: Scope,
    origin: Origin,
    summary: String,
    /// For [`Origin::Set`]: the file whose `const` declares the name. Required
    /// there, meaningless elsewhere.
    #[serde(default)]
    declared_by: Option<String>,
}

/// The curated descriptions.
#[derive(Debug, Deserialize)]
struct Catalog {
    vars: BTreeMap<String, Entry>,
}

/// Reads and parses `environment.toml`.
fn load_catalog() -> Result<Catalog> {
    let path = repo_root().join(CATALOG);
    let text = std::fs::read_to_string(&path).map_err(|io| Error::io(CATALOG, io))?;
    toml::from_str(&text).map_err(|error| {
        Error::unclassifiable(GENERATOR, format!("{CATALOG} does not parse: {error}"))
    })
}

/// Every `env::var`/`env::var_os` call site in the workspace's sources.
///
/// Returns variable name to the set of files reading it, both sorted, so two
/// runs on the same tree produce the same page.
fn discover_read_sites() -> Result<BTreeMap<String, BTreeSet<String>>> {
    let root = repo_root();
    let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for file in rust_sources(&root)? {
        let relative = file
            .strip_prefix(&root)
            .unwrap_or(&file)
            .to_string_lossy()
            .into_owned();
        let text = std::fs::read_to_string(&file).map_err(|io| Error::io(&relative, io))?;
        let sites = read_sites_in(&text, &relative)?;

        for (name, files) in sites {
            found.entry(name).or_default().extend(files);
        }
    }

    Ok(found)
}

/// The marker that exempts one function from the string-literal rule.
///
/// The rule is fail-closed on purpose: an `env::var(name)` whose argument is
/// computed names a variable this page cannot list, and a page that quietly
/// omitted one would be wrong in the way nobody notices. But there is one
/// legitimate shape it cannot express — reading names the *operator* supplied,
/// which is what `defaults.env_passthrough` is. Those names are configuration,
/// not a fixed part of the interface, so there is nothing for this page to say
/// about them beyond the key that supplies them.
///
/// A function opts out by carrying this marker in its doc comment. The marker
/// applies to that function's body and nested closures only; it does not apply
/// to sibling functions or module-level expressions. Adding one is a decision
/// about the documented interface, so it should be visible where the code is.
const DYNAMIC_MARKER: &str = "env-catalog: names come from configuration";

/// Collects read sites from Rust source text, refusing unmarked dynamic
/// reads. A marker on a function scopes only its body; closures inherit that
/// scope, while nested functions establish their own scope.
fn read_sites_in(text: &str, relative: &str) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let source = syn::parse_file(text).map_err(|error| {
        Error::unclassifiable(GENERATOR, format!("{relative} does not parse: {error}"))
    })?;
    let mut visitor = ReadSites {
        file: relative.to_owned(),
        found: BTreeMap::new(),
        unresolved: Vec::new(),
        dynamic_scope: false,
    };
    visitor.visit_file(&source);
    if let Some(line) = visitor.unresolved.first() {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!(
                "{relative}: an `env::var` call takes {line}, not a string literal, \
                 so the variable it reads cannot be determined"
            ),
        ));
    }
    Ok(visitor.found)
}

/// Every `.rs` file under a workspace member's `src/` **and `tests/`**.
///
/// `tests/` is here because a variable a test reads is part of the interface a
/// contributor has to know — `SPACEDECK_LIVE_HOST` is how the live suite is
/// turned on, and the page that documents it was assembled from a walk that
/// could not see the file reading it. A review found the page
/// therefore true by coincidence.
///
/// This crate's own sources are excluded: `spacedeck_dev` is not shipped, and
/// the string literals in *this* file would otherwise be discovered as variables
/// spacedeck reads.
fn rust_sources(root: &Path) -> Result<Vec<PathBuf>> {
    let crates = root.join("crates");
    let mut out = Vec::new();
    let entries = std::fs::read_dir(&crates).map_err(|io| Error::io("crates", io))?;
    for entry in entries {
        let entry = entry.map_err(|io| Error::io("crates", io))?;
        let name = entry.file_name();
        if name == "spacedeck_dev" {
            continue;
        }
        for dir in ["src", "tests"] {
            let dir = entry.path().join(dir);
            if dir.is_dir() {
                collect_rust(&dir, &mut out)?;
            }
        }
    }
    out.sort();
    Ok(out)
}

/// Appends every `.rs` file under `dir`, recursively.
fn collect_rust(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let entries =
        std::fs::read_dir(dir).map_err(|io| Error::io(dir.to_string_lossy().into_owned(), io))?;
    for entry in entries {
        let entry = entry.map_err(|io| Error::io(dir.to_string_lossy().into_owned(), io))?;
        let path = entry.path();
        if path.is_dir() {
            collect_rust(&path, out)?;
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
    Ok(())
}

/// Collects `env::var("…")` call sites in one file.
struct ReadSites {
    file: String,
    found: BTreeMap<String, BTreeSet<String>>,
    /// Calls whose argument is not a string literal, rendered for the message.
    unresolved: Vec<String>,
    /// Whether the innermost function explicitly marks its names dynamic.
    dynamic_scope: bool,
}

impl<'ast> Visit<'ast> for ReadSites {
    fn visit_item_fn(&mut self, function: &'ast syn::ItemFn) {
        let previous = self.dynamic_scope;
        self.dynamic_scope = has_dynamic_marker(&function.attrs);
        syn::visit::visit_item_fn(self, function);
        self.dynamic_scope = previous;
    }

    fn visit_impl_item_fn(&mut self, function: &'ast syn::ImplItemFn) {
        let previous = self.dynamic_scope;
        self.dynamic_scope = has_dynamic_marker(&function.attrs);
        syn::visit::visit_impl_item_fn(self, function);
        self.dynamic_scope = previous;
    }

    fn visit_trait_item_fn(&mut self, function: &'ast syn::TraitItemFn) {
        let previous = self.dynamic_scope;
        self.dynamic_scope = has_dynamic_marker(&function.attrs);
        syn::visit::visit_trait_item_fn(self, function);
        self.dynamic_scope = previous;
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let syn::Expr::Path(path) = &*call.func
            && is_env_read(&path.path)
        {
            match call.args.first() {
                Some(syn::Expr::Lit(syn::ExprLit {
                    lit: syn::Lit::Str(literal),
                    ..
                })) => {
                    self.found
                        .entry(literal.value())
                        .or_default()
                        .insert(self.file.clone());
                }
                Some(other) if !self.dynamic_scope => {
                    self.unresolved
                        .push(format!("a {} expression", expression_kind(other)));
                }
                None if !self.dynamic_scope => {
                    self.unresolved.push("no argument".to_owned());
                }
                Some(_) | None => {}
            }
        }
        syn::visit::visit_expr_call(self, call);
    }
}

/// Whether these attributes contain the exact dynamic-name marker.
fn has_dynamic_marker(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attribute| {
        attribute.path().is_ident("doc")
            && matches!(
                &attribute.meta,
                syn::Meta::NameValue(value)
                    if matches!(
                        &value.value,
                        syn::Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Str(marker),
                            ..
                        }) if marker.value().trim() == DYNAMIC_MARKER
                    )
            )
    })
}

/// Is this path `env::var` or `env::var_os`, however it is spelled?
///
/// Matched on the last two segments so `std::env::var`, `env::var` and a
/// `use std::env` followed by `env::var_os` all count, without this generator
/// having to resolve imports.
fn is_env_read(path: &syn::Path) -> bool {
    let mut segments = path.segments.iter().rev();
    let Some(last) = segments.next() else {
        return false;
    };
    if last.ident != "var" && last.ident != "var_os" {
        return false;
    }
    segments.next().is_some_and(|module| module.ident == "env")
}

/// A short name for an expression kind, for the fail-closed message.
fn expression_kind(expr: &syn::Expr) -> &'static str {
    match expr {
        syn::Expr::Path(_) => "variable",
        syn::Expr::MethodCall(_) | syn::Expr::Call(_) => "call",
        syn::Expr::Macro(_) => "macro",
        _ => "computed",
    }
}

/// Fails unless the catalog and the code describe the same set of variables.
fn reconcile(catalog: &Catalog, sites: &BTreeMap<String, BTreeSet<String>>) -> Result<()> {
    for (name, files) in sites {
        let Some(entry) = catalog.vars.get(name) else {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!(
                    "{name} is read by {} but is not in {CATALOG}; \
                     add an entry describing it",
                    files.iter().cloned().collect::<Vec<_>>().join(", ")
                ),
            ));
        };
        if entry.origin != Origin::Read {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{name} is catalogued as `set` but the code reads it"),
            ));
        }
    }

    for (name, entry) in &catalog.vars {
        match entry.origin {
            Origin::Read if !sites.contains_key(name) => {
                return Err(Error::unclassifiable(
                    GENERATOR,
                    format!(
                        "{CATALOG} documents {name} as read, but no `env::var` call reads it; \
                         remove the entry or fix the name"
                    ),
                ));
            }
            Origin::Set => verify_declaration(name, entry)?,
            Origin::Read => {}
        }
    }
    Ok(())
}

/// Whether an expression is exactly this variable's name as a string literal.
fn names_variable(expr: &syn::Expr, name: &str) -> bool {
    matches!(
        expr,
        syn::Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(literal), .. })
            if literal.value() == name
    )
}

/// Fails unless the file the catalog points at declares `name` as a `const`.
///
/// Without this a `set` entry would be pure prose: nothing in the code would
/// contradict it if the protocol's variable were renamed.
fn verify_declaration(name: &str, entry: &Entry) -> Result<()> {
    let Some(source) = entry.declared_by.as_deref() else {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!("{name} is catalogued as `set` but has no `declared_by` file"),
        ));
    };
    let text =
        std::fs::read_to_string(repo_root().join(source)).map_err(|io| Error::io(source, io))?;
    let parsed = syn::parse_file(&text).map_err(|error| {
        Error::unclassifiable(GENERATOR, format!("{source} does not parse: {error}"))
    })?;

    // Associated consts count, not only free ones: a variable that belongs to
    // one type — the gang's hostfile belongs to `Admission` — reads better as
    // `Admission::HOSTFILE_ENV`, and a generator that could not see it would
    // push the declaration somewhere worse for the sake of being found.
    let declared = parsed.items.iter().any(|item| match item {
        syn::Item::Const(declaration) => names_variable(&declaration.expr, name),
        syn::Item::Impl(block) => block.items.iter().any(|item| match item {
            syn::ImplItem::Const(declaration) => names_variable(&declaration.expr, name),
            _ => false,
        }),
        _ => false,
    });

    if declared {
        Ok(())
    } else {
        Err(Error::unclassifiable(
            GENERATOR,
            format!("{source} declares no `const` whose value is {name:?}"),
        ))
    }
}

/// Renders the page's generated region.
fn render_page(catalog: &Catalog, sites: &BTreeMap<String, BTreeSet<String>>) -> String {
    let mut out = String::new();

    let _ = writeln!(out, "## Read by spacedeck\n");
    let _ = writeln!(out, "| Variable | Description | Read in |");
    let _ = writeln!(out, "|----------|-------------|---------|");
    for (name, entry) in catalog
        .vars
        .iter()
        .filter(|(_, entry)| entry.origin == Origin::Read && entry.scope == Scope::User)
    {
        let _ = writeln!(out, "{}", read_row(name, entry, sites));
    }
    out.push('\n');

    let _ = writeln!(out, "## Set by spacedeck\n");
    let _ = writeln!(
        out,
        "These are put into another process's environment rather than read from \
         spacedeck's own.\n"
    );
    let _ = writeln!(out, "| Variable | Description | Declared in |");
    let _ = writeln!(out, "|----------|-------------|-------------|");
    for (name, entry) in catalog
        .vars
        .iter()
        .filter(|(_, entry)| entry.origin == Origin::Set)
    {
        let _ = writeln!(
            out,
            "| `{name}` | {} | `{}` |",
            entry.summary.trim(),
            entry.declared_by.as_deref().unwrap_or("—")
        );
    }
    out.push('\n');

    let _ = writeln!(out, "## Developer knobs\n");
    let _ = writeln!(
        out,
        "Not part of the tool's surface: these gate tests when working on \
         spacedeck itself.\n"
    );
    let _ = writeln!(out, "| Variable | Description | Read in |");
    let _ = writeln!(out, "|----------|-------------|---------|");
    for (name, entry) in catalog
        .vars
        .iter()
        .filter(|(_, entry)| entry.origin == Origin::Read && entry.scope == Scope::Developer)
    {
        let _ = writeln!(out, "{}", read_row(name, entry, sites));
    }

    out.trim_end().to_owned()
}

/// One row of a read table.
fn read_row(name: &str, entry: &Entry, sites: &BTreeMap<String, BTreeSet<String>>) -> String {
    let files = sites.get(name).map_or_else(String::new, |files| {
        files
            .iter()
            .map(|file| format!("`{file}`"))
            .collect::<Vec<_>>()
            .join(", ")
    });
    format!("| `{name}` | {} | {files} |", entry.summary.trim())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn the_catalog_and_the_code_agree() {
        // This is the generator's whole contract, and it is cheaper to see it
        // fail here than in CI's `--mode check`.
        let catalog = load_catalog().unwrap();
        let sites = discover_read_sites().unwrap();
        reconcile(&catalog, &sites).expect("the environment catalog has drifted from the code");
    }

    #[test]
    fn the_scan_finds_the_configuration_variable() {
        let sites = discover_read_sites().unwrap();
        assert!(
            sites.contains_key("SPACEDECK_CONFIG"),
            "the walk missed a variable the CLI demonstrably reads: {:?}",
            sites.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_variable_read_but_uncatalogued_stops_the_run() {
        let catalog = Catalog {
            vars: BTreeMap::new(),
        };
        let mut sites = BTreeMap::new();
        sites.insert("SPACEDECK_NEW".to_owned(), BTreeSet::new());
        let error = reconcile(&catalog, &sites).unwrap_err();
        assert!(
            error.to_string().contains("SPACEDECK_NEW"),
            "the message must name the variable: {error}"
        );
    }

    #[test]
    fn a_catalogued_variable_nothing_reads_stops_the_run() {
        let mut vars = BTreeMap::new();
        vars.insert(
            "SPACEDECK_GHOST".to_owned(),
            Entry {
                scope: Scope::User,
                origin: Origin::Read,
                summary: "nothing reads this".to_owned(),
                declared_by: None,
            },
        );
        let error = reconcile(&Catalog { vars }, &BTreeMap::new()).unwrap_err();
        assert!(
            error.to_string().contains("no `env::var` call reads it"),
            "{error}"
        );
    }

    #[test]
    fn the_walk_recognises_every_spelling_of_the_call() {
        for spelling in [
            "std::env::var",
            "env::var",
            "std::env::var_os",
            "env::var_os",
        ] {
            let path: syn::Path = syn::parse_str(spelling).unwrap();
            assert!(is_env_read(&path), "{spelling} was not recognised");
        }
        for other in ["std::fs::read", "var", "some::var"] {
            let path: syn::Path = syn::parse_str(other).unwrap();
            assert!(!is_env_read(&path), "{other} was wrongly recognised");
        }
    }

    #[test]
    fn a_non_literal_variable_name_is_refused_rather_than_skipped() {
        let source = "fn f(k: &str) { let _ = std::env::var(k); }";
        let error = read_sites_in(source, "fake.rs").unwrap_err();
        assert!(
            error.to_string().contains("a variable expression"),
            "a computed variable name must be reported, not quietly dropped: {error}"
        );
    }

    #[test]
    fn dynamic_marker_scopes_free_impl_trait_functions_and_closures() {
        let source = r"
            struct Example;
            /// env-catalog: names come from configuration
            fn free(k: &str) {
                let _ = std::env::var(k);
                let _ = || std::env::var(k);
            }
            impl Example {
                /// env-catalog: names come from configuration
                fn inherent(k: &str) { let _ = std::env::var(k); }
            }
            trait Reads {
                /// env-catalog: names come from configuration
                fn trait_read(k: &str) { let _ = std::env::var(k); }
            }
            ";
        assert!(read_sites_in(source, "fake.rs").is_ok());
    }

    #[test]
    fn module_and_parent_function_markers_do_not_exempt_sibling_or_nested_functions() {
        for source in [
            "//! env-catalog: names come from configuration\nfn f(k: &str) { let _ = std::env::var(k); }",
            "/// env-catalog: names come from configuration\nfn outer(k: &str) { fn inner(k: &str) { let _ = std::env::var(k); } }",
            "/// env-catalog: names come from configuration\nfn marked(k: &str) { let _ = std::env::var(k); }\nfn sibling(k: &str) { let _ = std::env::var(k); }",
        ] {
            assert!(
                read_sites_in(source, "fake.rs").is_err(),
                "unmarked function scope was exempted: {source}"
            );
        }
    }
}
