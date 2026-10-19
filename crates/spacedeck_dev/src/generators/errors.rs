//! The `errors` generator: `docs/reference/errors.md`.
//!
//! Two things a caller needs and cannot get from rustdoc in one place: what
//! spacedeck's process exit code means, and what each error variant says when it
//! fires. The source of truth is the enums themselves — their `thiserror`
//! messages and their doc comments.
//!
//! **Why a source parse and not reflection.** A `#[error("…")]` message is a
//! compile-time template. At runtime only its *rendered* form exists, and only
//! for a variant somebody constructed: `Display` can show the message for one
//! concrete host name, but nothing can recover the template with `{host}` still
//! in it, which is what a catalog has to print. `syn` reads the registry the
//! code already keeps.
//!
//! Fail-closed: a variant with no `#[error]` attribute, an `#[error]` that is
//! neither a string literal nor `transparent`, a variant with no doc comment,
//! and a named enum that is not in the file it is supposed to be in all stop the
//! run. The doc-comment rule is the "doc comment per variant stating when it
//! fires" made enforceable rather than aspirational.

use crate::error::{Error, Result};
use crate::generated_doc::{GeneratedDoc, repo_root};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use syn::punctuated::Punctuated;
use syn::{Attribute, Expr, ExprLit, Fields, Item, ItemEnum, Lit, Meta, Token, Variant};

/// This generator's name, for fail-closed error messages.
const GENERATOR: &str = "errors";

/// The exit-code enum, which is not an error type but is what a script reads.
const EXIT_CODES: (&str, &str) = ("crates/spacedeck_core/src/contract.rs", "ExitCode");

/// The refusal-code enum, which is what an agent branches on.
const ERROR_CODES: (&str, &str) = ("crates/spacedeck_core/src/contract.rs", "ErrorCode");

/// Every error enum on the page, in the order a reader meets them: what the
/// command line rejects first, then what the fleet model rejects, then what the
/// network does.
const ERROR_ENUMS: &[(&str, &str, &str)] = &[
    (
        "crates/spacedeck_core/src/audit.rs",
        "AuditLookupError",
        "spacedeck_core::audit",
    ),
    (
        "crates/spacedeck_core/src/ops.rs",
        "WatchModelError",
        "spacedeck_core::ops",
    ),
    (
        "crates/spacedeck_core/src/ops.rs",
        "GangWatchError",
        "spacedeck_core::ops",
    ),
    (
        "crates/spacedeck_server/src/watch.rs",
        "WatchError",
        "spacedeck_server::watch",
    ),
    (
        "crates/spacedeck_core/src/env.rs",
        "SecretEnvironmentError",
        "spacedeck_core::env",
    ),
    (
        "crates/spacedeck_core/src/ssh.rs",
        "SshConfigDiagnostic",
        "spacedeck_core::ssh",
    ),
    (
        "crates/spacedeck_core/src/ssh.rs",
        "SshConfigError",
        "spacedeck_core::ssh",
    ),
    (
        "crates/spacedeck_core/src/token.rs",
        "AuthorityError",
        "spacedeck_core::token",
    ),
    (
        "crates/spacedeck_core/src/token.rs",
        "MigrationError",
        "spacedeck_core::token",
    ),
    (
        "crates/spacedeck_core/src/token_migration.rs",
        "LegacyScanError",
        "spacedeck_core::token_migration",
    ),
    (
        "crates/spacedeck_core/src/inventory.rs",
        "InventoryError",
        "spacedeck_core::inventory",
    ),
    (
        "crates/spacedeck_core/src/alias_root.rs",
        "AliasRootError",
        "spacedeck_core::alias_root",
    ),
    (
        "crates/spacedeck_core/src/hostset.rs",
        "HostSetError",
        "spacedeck_core::hostset",
    ),
    (
        "crates/spacedeck_core/src/manifest.rs",
        "ManifestError",
        "spacedeck_core::manifest",
    ),
    (
        "crates/spacedeck_core/src/render.rs",
        "RenderError",
        "spacedeck_core::render",
    ),
    (
        "crates/spacedeck_core/src/launch.rs",
        "LaunchError",
        "spacedeck_core::launch",
    ),
    (
        "crates/spacedeck_core/src/gang.rs",
        "GangError",
        "spacedeck_core::gang",
    ),
    (
        "crates/spacedeck_core/src/wake.rs",
        "WakeError",
        "spacedeck_core::wake",
    ),
    (
        "crates/spacedeck_core/src/gang.rs",
        "AdmissionFailure",
        "spacedeck_core::gang",
    ),
    (
        "crates/spacedeck_core/src/plan.rs",
        "PlanError",
        "spacedeck_core::plan",
    ),
    (
        "crates/spacedeck_core/src/plan.rs",
        "GateError",
        "spacedeck_core::plan",
    ),
    (
        "crates/spacedeck_core/src/sync.rs",
        "SyncError",
        "spacedeck_core::sync",
    ),
    (
        "crates/spacedeck_core/src/job.rs",
        "JobError",
        "spacedeck_core::job",
    ),
    (
        "crates/spacedeck_core/src/run.rs",
        "RunError",
        "spacedeck_core::run",
    ),
    (
        "crates/spacedeck_core/src/exec.rs",
        "ExecError",
        "spacedeck_core::exec",
    ),
    (
        "crates/spacedeck_core/src/transport.rs",
        "TransportError",
        "spacedeck_core::transport",
    ),
    (
        "crates/spacedeck_core/src/jobs.rs",
        "JobClientError",
        "spacedeck_core::jobs",
    ),
    (
        "crates/spacedeck_core/src/jobs.rs",
        "CancelError",
        "spacedeck_core::jobs",
    ),
    (
        "crates/spacedeck_core/src/schedule.rs",
        "PrepareError",
        "spacedeck_core::schedule",
    ),
    (
        "crates/spacedeck_core/src/schedule.rs",
        "SubmitError",
        "spacedeck_core::schedule",
    ),
    (
        "crates/spacedeck_core/src/schedule.rs",
        "ResumeError",
        "spacedeck_core::schedule",
    ),
    (
        "crates/spacedeck_core/src/schedule.rs",
        "CoordinatedResumeError",
        "spacedeck_core::schedule",
    ),
    (
        "crates/spacedeck_core/src/session.rs",
        "SessionError",
        "spacedeck_core::session",
    ),
    (
        "crates/spacedeck_core/src/workflow.rs",
        "WorkflowError",
        "spacedeck_core::workflow",
    ),
    // `FaceError` is not here because it is a struct carrying an
    // `ErrorCode` and a sentence, and the codes are the
    // table above.
    (
        "crates/spacedeck_server/src/http.rs",
        "ServeError",
        "spacedeck_server::http",
    ),
    (
        "crates/spacedeck_server/src/mcp_sessions.rs",
        "BoundedSessionError",
        "spacedeck_server::mcp_sessions",
    ),
];

/// Where an error enum can live, for the completeness check below.
const SCANNED: [&str; 3] = [
    "crates/spacedeck_core/src",
    "crates/spacedeck_server/src",
    "crates/spacedeck_cli/src",
];

/// Fails when a `thiserror` enum exists and this page does not list it.
///
/// `ERROR_ENUMS` is a hand-maintained list on a page that says it documents
/// "every error variant", which is the shape the design calls out by name. It had
/// drifted: `JobClientError` — the one an operator meets most, carrying
/// no-such-job, jobs-unsupported and no-capacity — was absent, along with
/// `SessionError`, `FaceError` and `ServeError`. Adding them fixes today; this
/// is what stops tomorrow.
fn refuse_unlisted_enums() -> Result<()> {
    let root = crate::generated_doc::repo_root();
    let listed: std::collections::BTreeSet<&str> =
        ERROR_ENUMS.iter().map(|(_, name, _)| *name).collect();
    let mut missing = Vec::new();

    for path in rust_sources(&root)? {
        let relative = relative_path(&root, &path);
        let text = source_text(&root, &path)?;
        for name in error_enums_in(&text, &relative)? {
            if !listed.contains(name.as_str()) {
                missing.push(format!("{relative}::{name}"));
            }
        }
    }

    if missing.is_empty() {
        return Ok(());
    }
    missing.sort();
    Err(Error::unclassifiable(
        GENERATOR,
        format!(
            "these error enums are not on the page, which says it lists every one: {}",
            missing.join(", ")
        ),
    ))
}

/// Every `.rs` source below the scanned source roots, recursively.
///
/// Recursive enumeration keeps the completeness check true when a crate
/// moves a module into a directory. Every filesystem failure is returned with
/// the directory or entry that caused it; treating one as an empty directory
/// would turn a missing error enum into a successful, incomplete page.
fn rust_sources(root: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for directory in SCANNED {
        collect_rust(&root.join(directory), root, &mut files)?;
    }
    files.sort();
    Ok(files)
}

/// Appends regular Rust source files below `directory`.
fn collect_rust(directory: &Path, root: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    let relative = relative_path(root, directory);
    let entries = std::fs::read_dir(directory).map_err(|io| Error::io(&relative, io))?;
    for entry in entries {
        let entry = entry.map_err(|io| Error::io(&relative, io))?;
        let path = entry.path();
        let path_relative = relative_path(root, &path);
        let file_type = entry
            .file_type()
            .map_err(|io| Error::io(&path_relative, io))?;
        if file_type.is_dir() {
            collect_rust(&path, root, files)?;
        } else if file_type.is_file() && path.extension().is_some_and(|ext| ext == "rs") {
            files.push(path);
        }
    }
    Ok(())
}

/// Displays a source path relative to the repository root.
fn relative_path(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

/// Reads one source file with the path that failed attached to the error.
fn source_text(root: &Path, path: &Path) -> Result<String> {
    let relative = relative_path(root, path);
    std::fs::read_to_string(path).map_err(|io| Error::io(relative, io))
}

/// Every enum deriving `thiserror::Error` in one file, inline modules included.
fn error_enums_in(text: &str, path: &str) -> Result<Vec<String>> {
    let file = syn::parse_file(text).map_err(|error| {
        Error::unclassifiable(GENERATOR, format!("{path} does not parse: {error}"))
    })?;
    let mut declarations = Vec::new();
    enums_in(file.items, &mut declarations);
    Ok(declarations
        .into_iter()
        .filter(|item| {
            item.attrs.iter().any(|attr| {
                attr.path().is_ident("derive")
                    && attr
                        .meta
                        .require_list()
                        .is_ok_and(|list| list.tokens.to_string().contains("Error"))
            })
        })
        .map(|item| item.ident.to_string())
        .collect())
}

/// Every enum among `items`, descending into inline `mod` blocks.
///
/// The page says it lists every error enum, and an enum inside `mod inner {
/// … }` is as reachable as its module makes it, so the discovery walk and the
/// lookup that renders a listed enum both see it. An enum or module compiled
/// only for tests is scaffolding rather than interface and is skipped.
fn enums_in(items: Vec<Item>, out: &mut Vec<ItemEnum>) {
    for item in items {
        match item {
            Item::Enum(declaration) if !is_test_only(&declaration.attrs) => out.push(declaration),
            Item::Mod(module) if !is_test_only(&module.attrs) => {
                if let Some((_, items)) = module.content {
                    enums_in(items, out);
                }
            }
            _ => {}
        }
    }
}

/// Whether an item is compiled only for tests: a `cfg` that requires `test`,
/// alone or inside `all(…)`.
fn is_test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && attr
                .parse_args::<Meta>()
                .is_ok_and(|cfg| requires_test(&cfg))
    })
}

/// Whether a `cfg` predicate can hold only under `test`.
fn requires_test(cfg: &Meta) -> bool {
    match cfg {
        Meta::Path(path) => path.is_ident("test"),
        Meta::List(list) if list.path.is_ident("all") => list
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .is_ok_and(|predicates| predicates.iter().any(requires_test)),
        _ => false,
    }
}

/// Generates the error and exit-code reference page.
#[derive(Debug)]
pub struct ErrorCatalog;

impl GeneratedDoc for ErrorCatalog {
    fn path(&self) -> &'static str {
        "docs/reference/errors.md"
    }

    fn label(&self) -> &'static str {
        "errors"
    }

    fn render(&self) -> Result<String> {
        refuse_unlisted_enums()?;
        let mut out = String::new();
        render_exit_codes(&mut out)?;
        render_error_codes(&mut out)?;
        for (path, name, module) in ERROR_ENUMS {
            render_error_enum(&mut out, path, name, module)?;
        }
        Ok(out.trim_end().to_owned())
    }
}

/// Writes the exit-code table.
fn render_exit_codes(out: &mut String) -> Result<()> {
    let (path, name) = EXIT_CODES;
    let declaration = find_enum(path, name)?;

    let _ = writeln!(out, "## Exit codes\n");
    let _ = writeln!(
        out,
        "The exit code classifies the *fan-out*, never a remote command's own \
         status: a remote exit code is per-host data in the results. A query \
         that succeeded exits 0 whatever it found. `jobs` and `sessions` listings \
         succeed when at least one host answered; unreachable hosts remain counted \
         in the summary. They exit 3 only when no host answered.\n"
    );
    let _ = writeln!(out, "| Code | Name | Meaning |");
    let _ = writeln!(out, "|------|------|---------|");

    for variant in &declaration.variants {
        let code = match &variant.discriminant {
            Some((
                _,
                Expr::Lit(ExprLit {
                    lit: Lit::Int(n), ..
                }),
            )) => n.base10_digits().to_owned(),
            _ => {
                return Err(Error::unclassifiable(
                    GENERATOR,
                    format!(
                        "{name}::{} has no literal discriminant; the exit code cannot be \
                         determined from the source",
                        variant.ident
                    ),
                ));
            }
        };
        let meaning = doc_comment(&variant.attrs).ok_or_else(|| {
            Error::unclassifiable(
                GENERATOR,
                format!("{name}::{} has no doc comment", variant.ident),
            )
        })?;
        let _ = writeln!(
            out,
            "| `{code}` | `{}` | {} |",
            variant.ident,
            escape(&meaning)
        );
    }
    out.push('\n');
    Ok(())
}

/// Writes the refusal-code table.
///
/// The wire form is the variant name in `snake_case`, which is what
/// `#[serde(rename_all = "snake_case")]` produces and what `ErrorCode::as_str`
/// returns; a core test pins the two against each other, so computing it here
/// cannot drift from what a face actually sends.
fn render_error_codes(out: &mut String) -> Result<()> {
    let (path, name) = ERROR_CODES;
    let declaration = find_enum(path, name)?;

    let _ = writeln!(out, "## Refusal codes\n");
    if let Some(about) = doc_comment(&declaration.attrs) {
        let _ = writeln!(out, "{}\n", escape(&about));
    }
    let _ = writeln!(out, "| Code | Meaning |");
    let _ = writeln!(out, "|------|---------|");
    for variant in &declaration.variants {
        let meaning = doc_comment(&variant.attrs).ok_or_else(|| {
            Error::unclassifiable(
                GENERATOR,
                format!("{name}::{} has no doc comment", variant.ident),
            )
        })?;
        // The source comment gives exit 1 when some hosts answered. Listing
        // commands are the intentional exception: their query succeeded and
        // preserve unreachable hosts in the answer's summary instead.
        let meaning = if variant.ident == "Unreachable" {
            let clarified = meaning.replace(
                "command-line exit 3 (or 1 when some hosts answered).",
                "command-line exit 3 when no host answered (or 1 for a partial failure in other fan-outs). `jobs` and `sessions` listings exit 0 when any host answers; remaining unreachable hosts stay in `summary.unreachable`.",
            );
            if clarified == meaning {
                return Err(Error::unclassifiable(
                    GENERATOR,
                    "ErrorCode::Unreachable exit wording changed without a matching documentation update",
                ));
            }
            clarified
        } else {
            meaning
        };
        let _ = writeln!(
            out,
            "| `{}` | {} |",
            snake_case(&variant.ident.to_string()),
            escape(&meaning)
        );
    }
    out.push('\n');
    Ok(())
}

/// `UnknownHost` as `unknown_host`, the way serde renames it.
fn snake_case(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 4);
    for (index, ch) in ident.char_indices() {
        if ch.is_uppercase() {
            if index != 0 {
                out.push('_');
            }
            out.extend(ch.to_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

/// Writes one error enum's table.
fn render_error_enum(out: &mut String, path: &str, name: &str, module: &str) -> Result<()> {
    let declaration = find_enum(path, name)?;

    let _ = writeln!(out, "## `{name}`\n");
    if let Some(about) = doc_comment(&declaration.attrs) {
        let _ = writeln!(out, "{about}\n");
    }
    let _ = writeln!(out, "Declared in `{module}` (`{path}`).\n");
    let _ = writeln!(out, "| Variant | Message | When it fires |");
    let _ = writeln!(out, "|---------|---------|---------------|");

    for variant in &declaration.variants {
        let message = error_message(name, variant)?;
        let when = doc_comment(&variant.attrs).ok_or_else(|| {
            Error::unclassifiable(
                GENERATOR,
                format!(
                    "{name}::{} has no doc comment; each variant needs one stating when it fires",
                    variant.ident
                ),
            )
        })?;
        let _ = writeln!(
            out,
            "| `{}{}` | {message} | {} |",
            variant.ident,
            field_shape(&variant.fields),
            escape(&when)
        );
    }
    out.push('\n');
    Ok(())
}

/// Parses `path` and returns the enum called `name`.
fn find_enum(path: &str, name: &str) -> Result<ItemEnum> {
    let text = std::fs::read_to_string(repo_root().join(path)).map_err(|io| Error::io(path, io))?;
    find_enum_in(&text, path, name)
}

/// Parses source text and returns the named enum, including inline modules.
fn find_enum_in(text: &str, path: &str, name: &str) -> Result<ItemEnum> {
    let parsed = syn::parse_file(text).map_err(|error| {
        Error::unclassifiable(GENERATOR, format!("{path} does not parse: {error}"))
    })?;
    let mut declarations = Vec::new();
    enums_in(parsed.items, &mut declarations);
    let mut named = declarations
        .into_iter()
        .filter(|declaration| declaration.ident == name);
    let found = named.next();
    if found.is_some() && named.next().is_some() {
        // Two modules of one file each declare it: rendering whichever came
        // first would document one under the other's name.
        return Err(Error::unclassifiable(
            GENERATOR,
            format!("{path} declares more than one enum called `{name}`"),
        ));
    }
    found.ok_or_else(|| {
        Error::unclassifiable(
            GENERATOR,
            format!("{path} declares no enum called `{name}`; has it moved?"),
        )
    })
}

/// The `#[error(…)]` message template, rendered for a table cell.
fn error_message(enum_name: &str, variant: &Variant) -> Result<String> {
    let attribute = variant
        .attrs
        .iter()
        .find(|attr| attr.path().is_ident("error"))
        .ok_or_else(|| {
            Error::unclassifiable(
                GENERATOR,
                format!(
                    "{enum_name}::{} has no `#[error(…)]` message",
                    variant.ident
                ),
            )
        })?;

    // `#[error(transparent)]` — the wrapped error supplies the text, so there is
    // no template to print and saying so is the honest answer.
    if let Meta::List(list) = &attribute.meta {
        let tokens = list.tokens.to_string();
        if tokens.trim() == "transparent" {
            return Ok("*(the wrapped error's own message)*".to_owned());
        }
    }

    // `thiserror` accepts formatting arguments after the literal, including
    // shorthand such as `.field` that is not a standalone Rust expression.
    // The macro validates those arguments; the catalog only needs the template.
    let template = attribute
        .parse_args_with(|input: syn::parse::ParseStream<'_>| {
            let literal = input.parse::<syn::LitStr>()?;
            if !input.is_empty() {
                input.parse::<syn::Token![,]>()?;
                let _ = input
                    .step(|cursor| Ok((cursor.token_stream(), syn::buffer::Cursor::empty())))?;
            }
            Ok(literal.value())
        })
        .ok();

    template
        .map(|text| format!("`{}`", escape(&text)))
        .ok_or_else(|| {
            Error::unclassifiable(
                GENERATOR,
                format!(
                "{enum_name}::{}'s `#[error(…)]` is neither a string literal nor `transparent`; \
                 the message template cannot be recovered",
                variant.ident
            ),
            )
        })
}

/// How a variant carries its context, for the variant column.
fn field_shape(fields: &Fields) -> String {
    match fields {
        Fields::Unit => String::new(),
        Fields::Unnamed(unnamed) => format!("({})", vec!["…"; unnamed.unnamed.len()].join(", ")),
        Fields::Named(fields) => {
            let names: Vec<String> = fields
                .named
                .iter()
                .filter_map(|field| field.ident.as_ref().map(ToString::to_string))
                .collect();
            format!(" {{ {} }}", names.join(", "))
        }
    }
}

/// The doc comment on an item, as one paragraph-preserving string.
fn doc_comment(attrs: &[Attribute]) -> Option<String> {
    let lines: Vec<String> = attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .filter_map(|attr| match &attr.meta {
            Meta::NameValue(pair) => match &pair.value {
                Expr::Lit(ExprLit {
                    lit: Lit::Str(text),
                    ..
                }) => Some(text.value().trim().to_owned()),
                _ => None,
            },
            _ => None,
        })
        .collect();

    if lines.is_empty() {
        return None;
    }
    // A blank doc line is a paragraph break; everything else joins with a space,
    // the way rustdoc renders it.
    let joined = lines
        .join("\n")
        .split("\n\n")
        .map(|paragraph| paragraph.replace('\n', " ").trim().to_owned())
        .collect::<Vec<_>>()
        .join("\n\n");
    Some(delink(&joined)).filter(|text| !text.is_empty())
}

/// Strips rustdoc intra-doc links, which are not links anywhere but rustdoc.
///
/// ``[`HostResult`]`` renders on a Markdown page as a broken reference link, so
/// the brackets come off and the text stays. A real `[text](url)` link is left
/// alone — and so is anything inside a code span, because ``[hosts."queue[1-10]"]``
/// is a TOML table header that appears verbatim in one of these doc comments,
/// and a naive strip turns it into nonsense.
fn delink(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::new();
    let mut index = 0;
    let mut in_code = false;

    while index < chars.len() {
        let current = chars[index];
        if current == '`' {
            in_code = !in_code;
        } else if current == '['
            && !in_code
            && let Some(close) = closing_bracket(&chars, index)
            && !matches!(chars.get(close + 1), Some('(' | '['))
        {
            out.extend(&chars[index + 1..close]);
            index = close + 1;
            continue;
        }
        out.push(current);
        index += 1;
    }
    out
}

/// The index of the `]` closing the `[` at `open`, ignoring code spans.
fn closing_bracket(chars: &[char], open: usize) -> Option<usize> {
    let mut in_code = false;
    for (index, current) in chars.iter().enumerate().skip(open + 1) {
        match current {
            '`' => in_code = !in_code,
            ']' if !in_code => return Some(index),
            _ => {}
        }
    }
    None
}

/// Makes a string safe inside a Markdown table cell.
fn escape(text: &str) -> String {
    text.trim()
        .replace('|', "\\|")
        .replace("\n\n", "<br><br>")
        .replace('\n', " ")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn page() -> String {
        ErrorCatalog.render().unwrap()
    }

    #[test]
    fn every_declared_error_enum_reaches_the_page() {
        let rendered = page();
        for (_, name, _) in ERROR_ENUMS {
            assert!(
                rendered.contains(&format!("## `{name}`")),
                "{name} is missing from the generated page"
            );
        }
    }

    #[test]
    fn the_exit_code_table_carries_the_numbers_a_script_reads() {
        let rendered = page();
        for code in ["| `0` |", "| `1` |", "| `2` |", "| `3` |", "| `4` |"] {
            assert!(rendered.contains(code), "{code} is missing: {rendered}");
        }
    }

    #[test]
    fn exit_codes_explain_partial_listing_success() {
        let rendered = page();
        assert!(rendered.contains(
            "`jobs` and `sessions` listings succeed when at least one host answered; unreachable hosts remain counted in the summary. They exit 3 only when no host answered."
        ));
        let unreachable = rendered
            .lines()
            .find(|line| line.starts_with("| `unreachable` |"))
            .expect("unreachable refusal code is listed");
        assert!(
            unreachable.contains(
                "`jobs` and `sessions` listings exit 0 when any host answers; remaining unreachable hosts stay in `summary.unreachable`."
            ),
            "unreachable row does not explain successful partial listings: {unreachable}"
        );
    }

    #[test]
    fn a_message_template_keeps_its_placeholder() {
        // The whole reason this is a source parse rather than reflection: the
        // rendered form of this message would carry a host name, not `{host}`.
        assert!(
            page().contains("could not reach {host}"),
            "the template lost its placeholder, which means it was rendered rather than read"
        );
    }

    #[test]
    fn a_transparent_variant_says_so_instead_of_inventing_a_message() {
        assert!(page().contains("*(the wrapped error's own message)*"));
    }

    #[test]
    fn a_variant_without_an_error_attribute_stops_the_run() {
        let declaration: ItemEnum = syn::parse_str("enum E { /// doc\n Bare }").unwrap();
        let error = error_message("E", &declaration.variants[0]).unwrap_err();
        assert!(error.to_string().contains("has no `#[error(…)]` message"));
    }

    #[test]
    fn a_formatted_error_attribute_keeps_its_literal_template() {
        // Parse the production declaration so this covers thiserror's leading
        // `.field` shorthand instead of reproducing the attribute in a fixture.
        let declaration = find_enum("crates/spacedeck_core/src/jobs.rs", "JobClientError").unwrap();
        let variant = declaration
            .variants
            .iter()
            .find(|variant| variant.ident == "PartialGangLaunch")
            .unwrap();
        assert_eq!(
            error_message("JobClientError", variant).unwrap(),
            "`gang launch for submission {submission_id} partially failed after acknowledging {} rank(s) [{}]: {source}`"
        );
    }

    #[test]
    fn an_error_attribute_without_a_literal_template_stops_the_run() {
        let declaration: ItemEnum =
            syn::parse_str("enum E { #[error(fmt = display)] Variant }").unwrap();
        let error = error_message("E", &declaration.variants[0]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("message template cannot be recovered")
        );
    }

    #[test]
    fn a_multi_paragraph_doc_comment_keeps_its_break() {
        let declaration: ItemEnum =
            syn::parse_str("enum E { /// first\n ///\n /// second\n V }").unwrap();
        let text = doc_comment(&declaration.variants[0].attrs).unwrap();
        assert_eq!(text, "first\n\nsecond");
        assert_eq!(escape(&text), "first<br><br>second");
    }

    #[test]
    fn a_missing_enum_is_an_error_rather_than_an_empty_section() {
        let error = find_enum(EXIT_CODES.0, "NoSuchEnum").unwrap_err();
        assert!(error.to_string().contains("has it moved?"), "{error}");
    }

    #[test]
    fn an_unreadable_source_is_an_error_with_file_context() {
        let root = Path::new("/tmp/spacedeck-dev-no-such-root");
        let path = root.join("crates/spacedeck_core/src/missing.rs");
        let error = source_text(root, &path).unwrap_err();
        match error {
            Error::Io { path, .. } => assert_eq!(path, "crates/spacedeck_core/src/missing.rs"),
            other => panic!("expected source I/O error, got {other:?}"),
        }
    }

    #[test]
    fn a_source_parse_failure_is_not_treated_as_an_empty_enum_set() {
        let error = error_enums_in("enum {", "crates/spacedeck_core/src/broken.rs").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("crates/spacedeck_core/src/broken.rs does not parse"),
            "{error}"
        );
    }

    #[test]
    fn inline_error_enums_are_discovered_but_test_only_enums_are_not() {
        let source = r#"
            mod nested {
                #[derive(thiserror::Error)]
                enum NestedError {
                    #[error("nested")]
                    Variant,
                }
                #[cfg(test)]
                mod tests {
                    #[derive(thiserror::Error)]
                    enum TestOnlyError {
                        #[error("test only")]
                        Variant,
                    }
                }
                #[cfg(all(test, feature = "native"))]
                mod native_tests {
                    #[derive(thiserror::Error)]
                    enum NativeTestError {
                        #[error("native test only")]
                        Variant,
                    }
                }
            }
            #[cfg(test)]
            #[derive(thiserror::Error)]
            enum FixtureError {
                #[error("fixture")]
                Variant,
            }
            #[cfg(not(test))]
            #[derive(thiserror::Error)]
            enum ShippedError {
                #[error("shipped")]
                Variant,
            }
        "#;

        assert_eq!(
            error_enums_in(source, "fixture.rs").unwrap(),
            ["NestedError", "ShippedError"]
        );
        assert_eq!(
            find_enum_in(source, "fixture.rs", "NestedError")
                .unwrap()
                .ident,
            "NestedError"
        );
        assert!(find_enum_in(source, "fixture.rs", "TestOnlyError").is_err());
        assert!(find_enum_in(source, "fixture.rs", "NativeTestError").is_err());

        // One name in two modules is refused rather than rendered from the
        // first declaration found.
        let twice = "enum SameError { A } mod inner { enum SameError { B } }";
        let error = find_enum_in(twice, "fixture.rs", "SameError").unwrap_err();
        assert!(error.to_string().contains("more than one enum"), "{error}");
    }

    #[test]
    fn source_enumeration_reports_a_missing_directory() {
        let root = Path::new("/tmp/spacedeck-dev-no-such-root");
        let directory = root.join("crates/spacedeck_core/src");
        let mut files = Vec::new();
        let error = collect_rust(&directory, root, &mut files).unwrap_err();
        match error {
            Error::Io { path, .. } => assert_eq!(path, "crates/spacedeck_core/src"),
            other => panic!("expected directory I/O error, got {other:?}"),
        }
    }

    #[test]
    fn a_rustdoc_intra_doc_link_loses_its_brackets_but_keeps_its_text() {
        assert_eq!(
            delink("see [`HostResult`] for that"),
            "see `HostResult` for that"
        );
        assert_eq!(delink("[`crate::x::Y`]"), "`crate::x::Y`");
    }

    #[test]
    fn a_real_markdown_link_survives_delinking() {
        assert_eq!(delink("[docs](errors.md)"), "[docs](errors.md)");
    }

    #[test]
    fn a_bracket_inside_a_code_span_is_not_a_link() {
        // This exact string is in `InventoryError`'s doc comment, and the naive
        // strip turned it into `hosts."queue[1-10]"` — a TOML table header with
        // its brackets removed, which is not the syntax it is documenting.
        let source = r#"`[hosts."queue[1-10]"]` with `addr` is a typo"#;
        assert_eq!(delink(source), source);
    }

    #[test]
    fn no_intra_doc_link_survives_onto_the_page() {
        let rendered = page();
        assert!(
            !rendered.contains("[`"),
            "an intra-doc link reached the page, where it renders as a broken link"
        );
    }
}
