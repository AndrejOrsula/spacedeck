//! `docs/reference/configuration.md`: every key of `config.toml`, from the
//! types that parse it.
//!
//! The architecture's engineering baseline says reference pages are generated and "never
//! hand-written lists", and the configuration schema was the one list still
//! written by hand — in the CLI spec's worked example. That is not a small distinction
//! here: `Config` and every struct under it carry `deny_unknown_fields`, so a
//! key this page fails to mention is one an operator will only meet as a parse
//! error, and a key that was added without the page noticing is exactly what
//! happened when `job_retention_days` went in.
//!
//! # Two sources, deliberately
//!
//! The **names, types and prose** come from parsing the source, because a doc
//! comment exists only there. The **default values** come from serialising
//! `Config::default()`, because that is the actual answer rather than a
//! transcription of one: reading `#[serde(default = "default_max_concurrent")]`
//! would give the name of a function, and printing the function's name where a
//! number belongs is how a page starts lying.

use std::fmt::Write as _;

use syn::{Fields, ItemStruct};

use crate::error::{Error, Result};
use crate::generated_doc::GeneratedDoc;

/// This generator's name, for fail-closed messages.
const GENERATOR: &str = "configuration";

/// The structs the page documents, in the order an operator meets them.
///
/// Each is `(file, type name, the TOML table it parses)`. The table name is
/// what somebody types, and it is not always the type name — `Defaults` parses
/// `[defaults]`, and `HostSpec` parses `[hosts.<name>]`.
const SECTIONS: [(&str, &str, &str); 8] = [
    (
        "crates/spacedeck_core/src/inventory.rs",
        "Defaults",
        "[defaults]",
    ),
    (
        "crates/spacedeck_core/src/inventory.rs",
        "Limits",
        "[limits]",
    ),
    (
        "crates/spacedeck_core/src/inventory.rs",
        "HostSpec",
        "[hosts.<name>]",
    ),
    (
        "crates/spacedeck_core/src/sync.rs",
        "SyncProfile",
        "[sync.<name>]",
    ),
    ("crates/spacedeck_core/src/inventory.rs", "Hooks", "[hooks]"),
    ("crates/spacedeck_core/src/inventory.rs", "Tui", "[tui]"),
    ("crates/spacedeck_core/src/usage.rs", "Usage", "[usage]"),
    (
        "crates/spacedeck_core/src/inventory.rs",
        "Config",
        "(the file itself)",
    ),
];

/// The generated configuration reference.
pub struct ConfigurationReference;

impl GeneratedDoc for ConfigurationReference {
    fn path(&self) -> &'static str {
        "docs/reference/configuration.md"
    }

    fn label(&self) -> &'static str {
        "configuration"
    }

    fn render(&self) -> Result<String> {
        refuse_undocumented_sections()?;
        let mut out = String::new();

        // The defaults first: it is the shortest complete answer to "what does
        // this file look like", and everything below it is detail.
        let _ = writeln!(out, "## Every default, as spacedeck holds it\n");
        let _ = writeln!(
            out,
            "Serialised from `Config::default()`, so this is what an absent key \
             means rather than a transcription of what it is supposed to mean.\n"
        );
        let _ = writeln!(out, "```toml");
        let defaults = toml::to_string_pretty(&spacedeck::Config::default()).map_err(|e| {
            Error::unclassifiable(GENERATOR, format!("cannot serialise the defaults: {e}"))
        })?;
        out.push_str(defaults.trim_end());
        let _ = writeln!(out, "\n```\n");
        let _ = writeln!(
            out,
            "`hosts`, `groups` and `sync` are empty above because a default \
             configuration describes no fleet. Every key below is optional \
             unless its description says otherwise.\n"
        );

        for (file, name, table) in SECTIONS {
            render_struct(&mut out, file, name, table)?;
        }
        Ok(out)
    }
}

/// Where a configuration struct can live, for the completeness check.
const SCANNED: [&str; 2] = [
    "crates/spacedeck_core/src/inventory.rs",
    "crates/spacedeck_core/src/sync.rs",
];

/// Fails when a struct reachable from `Config` is not one of the [`SECTIONS`].
///
/// `SECTIONS` is a hand-maintained list on a page whose whole reason to exist
/// is that hand-maintained lists of configuration keys fall behind. The error
/// catalogue had drifted by four enums for exactly that reason; this is the
/// same guard, before the same thing happens here.
fn refuse_undocumented_sections() -> Result<()> {
    let documented: std::collections::BTreeSet<&str> =
        SECTIONS.iter().map(|(_, name, _)| *name).collect();

    // Every struct declared in the files a section can come from, so a field's
    // type can be told apart from `String` or `u32`.
    let mut declared: std::collections::BTreeMap<String, &str> = std::collections::BTreeMap::new();
    for file in SCANNED {
        for name in structs_in(file)? {
            declared.insert(name, file);
        }
    }

    let mut queue = vec!["Config".to_owned()];
    let mut seen = std::collections::BTreeSet::new();
    let mut missing = Vec::new();
    while let Some(name) = queue.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let Some(file) = declared.get(name.as_str()) else {
            continue;
        };
        if !documented.contains(name.as_str()) {
            missing.push(format!("{file}::{name}"));
        }
        let item = find_struct(file, &name)?;
        if let Fields::Named(fields) = &item.fields {
            for field in &fields.named {
                queue.extend(named_types(&field.ty));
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
            "these structs are reachable from Config and this page does not document them: {}",
            missing.join(", ")
        ),
    ))
}

/// Every `pub struct` declared in one file.
fn structs_in(path: &str) -> Result<Vec<String>> {
    let root = crate::generated_doc::repo_root();
    let text =
        std::fs::read_to_string(root.join(path)).map_err(|io| Error::io(path.to_owned(), io))?;
    let parsed = syn::parse_file(&text)
        .map_err(|e| Error::unclassifiable(GENERATOR, format!("{path} does not parse: {e}")))?;
    Ok(parsed
        .items
        .into_iter()
        .filter_map(|item| match item {
            syn::Item::Struct(s) => Some(s.ident.to_string()),
            _ => None,
        })
        .collect())
}

/// Every named type mentioned by a type expression, containers unwrapped.
fn named_types(ty: &syn::Type) -> Vec<String> {
    let syn::Type::Path(path) = ty else {
        return Vec::new();
    };
    let Some(last) = path.path.segments.last() else {
        return Vec::new();
    };
    let mut out = vec![last.ident.to_string()];
    if let syn::PathArguments::AngleBracketed(args) = &last.arguments {
        for argument in &args.args {
            if let syn::GenericArgument::Type(inner) = argument {
                out.extend(named_types(inner));
            }
        }
    }
    out
}

/// One struct as a section: its own prose, then a row per field.
fn render_struct(out: &mut String, file: &str, name: &str, table: &str) -> Result<()> {
    let item = find_struct(file, name)?;

    let _ = writeln!(out, "## `{table}`\n");
    if let Some(doc) = doc_comment(&item.attrs) {
        let _ = writeln!(out, "{}\n", delink(&doc));
    }
    let _ = writeln!(out, "Parsed by `{name}` (`{file}`).\n");
    let _ = writeln!(out, "| Key | Type | What it does |");
    let _ = writeln!(out, "|-----|------|--------------|");

    let Fields::Named(fields) = &item.fields else {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!("{name} has no named fields, so it has no keys to document"),
        ));
    };
    for field in &fields.named {
        let Some(ident) = &field.ident else {
            continue;
        };
        let doc = doc_comment(&field.attrs).map_or_else(
            || {
                // Fail-closed rather than printing an empty cell: an
                // undocumented key in a `deny_unknown_fields` schema is one a
                // reader meets as a parse error and cannot look up.
                String::new()
            },
            |d| delink(&d),
        );
        if doc.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{name}.{ident} has no doc comment, so this page cannot describe it"),
            ));
        }
        let _ = writeln!(
            out,
            "| `{ident}` | `{}` | {} |",
            escape(&type_name(&field.ty)),
            escape(&doc.replace('\n', "<br>"))
        );
    }
    out.push('\n');
    Ok(())
}

/// Finds one struct in one file.
fn find_struct(path: &str, name: &str) -> Result<ItemStruct> {
    let root = crate::generated_doc::repo_root();
    let full = root.join(path);
    let text = std::fs::read_to_string(&full).map_err(|io| Error::io(path.to_owned(), io))?;
    let parsed = syn::parse_file(&text)
        .map_err(|e| Error::unclassifiable(GENERATOR, format!("{path} does not parse: {e}")))?;

    parsed
        .items
        .into_iter()
        .find_map(|item| match item {
            syn::Item::Struct(s) if s.ident == name => Some(s),
            _ => None,
        })
        .ok_or_else(|| {
            Error::unclassifiable(GENERATOR, format!("{path} declares no struct {name}"))
        })
}

/// A field's type, as written.
///
/// `Option<T>` is unwrapped to `T`: every key here is optional in the sense
/// that leaving it out is allowed, so repeating `Option` in every row would
/// distinguish nothing.
///
/// Rendered by walking the syntax tree rather than by pulling in `quote` for
/// one call. The shapes a configuration struct actually uses are few, and an
/// unrecognised one renders as `?` rather than as something plausible.
fn type_name(ty: &syn::Type) -> String {
    let rendered = render_type(ty);
    rendered
        .strip_prefix("Option<")
        .and_then(|r| r.strip_suffix('>'))
        .map_or(rendered.clone(), str::to_owned)
}

fn render_type(ty: &syn::Type) -> String {
    let syn::Type::Path(path) = ty else {
        return "?".to_owned();
    };
    let Some(last) = path.path.segments.last() else {
        return "?".to_owned();
    };
    let name = last.ident.to_string();
    match &last.arguments {
        syn::PathArguments::None => name,
        syn::PathArguments::AngleBracketed(args) => {
            let inner: Vec<String> = args
                .args
                .iter()
                .map(|arg| match arg {
                    syn::GenericArgument::Type(t) => render_type(t),
                    _ => "?".to_owned(),
                })
                .collect();
            format!("{name}<{}>", inner.join(", "))
        }
        // `Fn(A) -> B`. No configuration key is one, and printing the bare
        // `Fn` would name a type nobody could write in TOML.
        syn::PathArguments::Parenthesized(_) => "?".to_owned(),
    }
}

/// The doc comment on an item, as one string.
fn doc_comment(attrs: &[syn::Attribute]) -> Option<String> {
    let mut lines = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        let syn::Meta::NameValue(nv) = &attr.meta else {
            continue;
        };
        let syn::Expr::Lit(syn::ExprLit {
            lit: syn::Lit::Str(text),
            ..
        }) = &nv.value
        else {
            continue;
        };
        lines.push(text.value().trim().to_owned());
    }
    if lines.is_empty() {
        return None;
    }
    // Paragraphs, not lines: a doc comment is wrapped for source width and
    // rewrapping it into a table cell should not preserve those breaks.
    let mut out = String::new();
    for line in lines {
        if line.is_empty() {
            out.push_str("\n\n");
        } else {
            if !out.is_empty() && !out.ends_with('\n') {
                out.push(' ');
            }
            out.push_str(&line);
        }
    }
    Some(out.trim().to_owned())
}

/// Strips rustdoc link syntax, which means nothing in a Markdown table.
fn delink(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '[' {
            if let Some(close) = chars[i + 1..].iter().position(|c| *c == ']') {
                let inner: String = chars[i + 1..=i + close].iter().collect();
                let inner = inner.trim_end_matches(']');
                // `[`Type`]` and `[text](url)` both become their text.
                out.push_str(inner.trim_matches('`'));
                i += close + 2;
                // A following `(…)` is a real Markdown link target; drop it.
                if chars.get(i) == Some(&'(') {
                    if let Some(end) = chars[i..].iter().position(|c| *c == ')') {
                        i += end + 1;
                    }
                }
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// Escapes what a Markdown table cell cannot hold literally.
fn escape(text: &str) -> String {
    text.replace('|', "\\|")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn every_configuration_key_is_documented() {
        // The generator is fail-closed on an undocumented field, so this both
        // renders the page and asserts that every key has prose. A key without
        // it, in a `deny_unknown_fields` schema, is one a reader meets as a
        // parse error and cannot look up.
        let rendered = ConfigurationReference.render().unwrap();
        for key in [
            "max_hosts_per_op",
            "max_tenants",
            "env_passthrough",
            "job_retention_days",
            "peer_addr",
            "strict_gpu",
            "prune_empty_dirs",
        ] {
            assert!(rendered.contains(&format!("`{key}`")), "{key} is missing");
        }
    }

    #[test]
    fn the_defaults_block_is_the_real_defaults() {
        let rendered = ConfigurationReference.render().unwrap();
        // Serialised rather than transcribed, so the numbers are the ones the
        // code uses. `max_hosts_per_op` is 64 and `job_retention_days` is 7.
        assert!(rendered.contains("max_hosts_per_op = 64"), "{rendered}");
        assert!(rendered.contains("job_retention_days = 7"), "{rendered}");
    }

    #[test]
    fn the_defaults_block_parses_back_as_configuration() {
        // The block is presented as a configuration file, so somebody will copy
        // it into one. `command_timeout = "0"` is the interesting case: the
        // duration serialises to a spelling that has to be one the parser
        // accepts, or the page hands out a file that fails to load.
        let rendered = ConfigurationReference.render().unwrap();
        let block = rendered
            .split("```toml\n")
            .nth(1)
            .and_then(|rest| rest.split("\n```").next())
            .expect("the page must carry a toml block");

        let parsed: spacedeck::Config = toml::from_str(block)
            .unwrap_or_else(|e| panic!("the defaults block is not a valid config: {e}\n{block}"));
        assert_eq!(
            toml::to_string_pretty(&parsed).unwrap().trim_end(),
            block.trim_end(),
            "the defaults block does not round-trip"
        );
    }

    #[test]
    fn a_rustdoc_link_does_not_reach_the_page() {
        assert_eq!(
            delink("see [`SyncError::VerifyOnPush`] for why"),
            "see SyncError::VerifyOnPush for why"
        );
        assert_eq!(delink("a [link](http://example.com) here"), "a link here");
        assert_eq!(delink("nothing to do"), "nothing to do");
    }

    #[test]
    fn an_option_is_unwrapped_because_every_key_is_optional() {
        let ty: syn::Type = syn::parse_str("Option<String>").unwrap();
        assert_eq!(type_name(&ty), "String");
        let ty: syn::Type = syn::parse_str("Vec<String>").unwrap();
        assert_eq!(type_name(&ty), "Vec<String>");
    }
}
