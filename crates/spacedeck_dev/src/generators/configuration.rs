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
const SECTIONS: [(&str, &str, &str); 10] = [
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
        "crates/spacedeck_core/src/inventory.rs",
        "Reservation",
        "[hosts.<name>].reserve",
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
        "crates/spacedeck_core/src/token.rs",
        "TokenAuthority",
        "[token_authority]",
    ),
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
             configuration describes no fleet. The Required column applies when \
             the containing table is present.\n"
        );

        for (file, name, table) in SECTIONS {
            render_struct(&mut out, file, name, table)?;
        }
        Ok(out)
    }
}

/// Where a configuration struct can live, for the completeness check.
const SCANNED: [&str; 4] = [
    "crates/spacedeck_core/src/inventory.rs",
    "crates/spacedeck_core/src/sync.rs",
    "crates/spacedeck_core/src/token.rs",
    "crates/spacedeck_core/src/usage.rs",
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
    let _ = writeln!(out, "| Key | Type | Required | What it does |");
    let _ = writeln!(out, "|-----|------|----------|--------------|");

    let Fields::Named(fields) = &item.fields else {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!("{name} has no named fields, so it has no keys to document"),
        ));
    };
    let mut examples = Vec::new();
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
        let (mut doc, field_examples) = split_fenced_examples(&doc);
        if doc.is_empty() && field_examples.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{name}.{ident} has no doc comment, so this page cannot describe it"),
            ));
        }
        if !field_examples.is_empty() {
            if !doc.is_empty() {
                doc.push_str("\n\n");
            }
            doc.push_str("See the example below.");
            examples.extend(field_examples.into_iter().map(|example| (ident, example)));
        }
        let _ = writeln!(
            out,
            "| `{ident}` | `{}` | {} | {} |",
            escape(&type_name(&field.ty)),
            if field_required(&item.attrs, field)? {
                "yes"
            } else {
                "no"
            },
            escape(&doc.replace('\n', "<br>"))
        );
    }
    out.push('\n');
    for (ident, example) in examples {
        let _ = writeln!(out, "### `{ident}` example\n");
        out.push_str(example.trim_end());
        out.push_str("\n\n");
    }
    out.push('\n');
    Ok(())
}

/// Whether serde requires a field when its containing object is present.
fn field_required(attrs: &[syn::Attribute], field: &syn::Field) -> Result<bool> {
    let is_option = render_type(&field.ty).starts_with("Option<");
    Ok(!is_option && !serde_default(attrs)? && !serde_default(&field.attrs)?)
}

fn serde_default(attrs: &[syn::Attribute]) -> Result<bool> {
    for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
        let items = attr
            .parse_args_with(
                syn::punctuated::Punctuated::<syn::Meta, syn::Token![,]>::parse_terminated,
            )
            .map_err(|error| {
                Error::unclassifiable(GENERATOR, format!("invalid serde metadata: {error}"))
            })?;
        if items.iter().any(|item| item.path().is_ident("default")) {
            return Ok(true);
        }
    }
    Ok(false)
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
/// `Option<T>` is unwrapped to `T`; optionality is shown in the Required
/// column, including serde defaults on non-Option fields.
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
    // rewrapping it into a table cell should not preserve those breaks. Fenced
    // examples are the exception: their line breaks are part of the syntax.
    let mut paragraphs = Vec::new();
    let mut prose = String::new();
    let mut fence = Vec::new();
    let mut in_fence = false;
    for line in lines {
        if in_fence {
            let closes = is_fence(&line);
            fence.push(line);
            if closes {
                paragraphs.push(fence.join("\n"));
                fence.clear();
                in_fence = false;
            }
        } else if is_fence(&line) {
            if !prose.is_empty() {
                paragraphs.push(std::mem::take(&mut prose));
            }
            fence.push(line);
            in_fence = true;
        } else if line.is_empty() {
            if !prose.is_empty() {
                paragraphs.push(std::mem::take(&mut prose));
            }
        } else {
            if !prose.is_empty() {
                prose.push(' ');
            }
            prose.push_str(&line);
        }
    }
    if !fence.is_empty() {
        paragraphs.push(fence.join("\n"));
    }
    if !prose.is_empty() {
        paragraphs.push(prose);
    }
    Some(paragraphs.join("\n\n").trim().to_owned())
}

/// Removes fenced examples from prose that must fit in one table cell.
///
/// The examples are returned separately so they can be emitted as real
/// Markdown blocks after the table. Keeping them in a cell would make the
/// fence an inline code span, and replacing its newlines with `<br>` would
/// leave the TOML source uncopyable.
fn split_fenced_examples(text: &str) -> (String, Vec<String>) {
    let mut prose = Vec::new();
    let mut prose_lines = Vec::new();
    let mut examples = Vec::new();
    let mut example_lines = Vec::new();
    let mut in_example = false;

    for line in text.lines() {
        if in_example {
            let closes = is_fence(line);
            example_lines.push(line);
            if closes {
                examples.push(example_lines.join("\n"));
                example_lines.clear();
                in_example = false;
            }
        } else if is_fence(line) {
            if !prose_lines.is_empty() {
                prose.push(prose_lines.join(" "));
                prose_lines.clear();
            }
            example_lines.push(line);
            in_example = true;
        } else if line.is_empty() {
            if !prose_lines.is_empty() {
                prose.push(prose_lines.join(" "));
                prose_lines.clear();
            }
        } else {
            prose_lines.push(line);
        }
    }
    if !example_lines.is_empty() {
        examples.push(example_lines.join("\n"));
    }
    if !prose_lines.is_empty() {
        prose.push(prose_lines.join(" "));
    }
    (prose.join("\n\n"), examples)
}

/// Whether a line starts a or ends a Markdown backtick fence.
fn is_fence(line: &str) -> bool {
    line.as_bytes()
        .iter()
        .take_while(|byte| **byte == b'`')
        .count()
        >= 3
}

/// Strips rustdoc link syntax, which means nothing in a Markdown table.
///
/// Backtick code spans and fenced examples are copied byte-for-byte. TOML
/// table headers such as `` `[hooks]` `` are syntax, not rustdoc links.
fn delink(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let chars: Vec<char> = text.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '`' {
            let run = chars[i..]
                .iter()
                .take_while(|character| **character == '`')
                .count();
            let close = find_backtick_run(&chars, i + run, run);
            if let Some(close) = close {
                out.extend(&chars[i..close + run]);
                i = close + run;
                continue;
            }
            out.extend(&chars[i..i + run]);
            i += run;
            if run >= 3 {
                out.extend(&chars[i..]);
                break;
            }
            continue;
        }
        if chars[i] == '['
            && let Some(close) = chars[i + 1..].iter().position(|c| *c == ']')
        {
            let inner: String = chars[i + 1..=i + close].iter().collect();
            let inner = inner.trim_end_matches(']');
            // `[`Type`]` and `[text](url)` both become their text.
            out.push_str(inner.trim_matches('`'));
            i += close + 2;
            // A following `(…)` is a real Markdown link target; drop it.
            if chars.get(i) == Some(&'(')
                && let Some(end) = chars[i..].iter().position(|c| *c == ')')
            {
                i += end + 1;
            }
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// Finds the next run of exactly `length` backticks.
fn find_backtick_run(chars: &[char], start: usize, length: usize) -> Option<usize> {
    let mut index = start;
    while index < chars.len() {
        if chars[index] != '`' {
            index += 1;
            continue;
        }
        let run = chars[index..]
            .iter()
            .take_while(|character| **character == '`')
            .count();
        if run == length {
            return Some(index);
        }
        index += run;
    }
    None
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
    fn required_fields_follow_serde_defaults_and_option_types() {
        let item: syn::ItemStruct = syn::parse_quote! {
            struct Example {
                required: String,
                optional: Option<String>,
                #[serde(default)]
                defaulted: String,
                #[serde(default = "some_default")]
                custom_default: usize,
            }
        };
        let fields: Vec<_> = item.fields.iter().collect();
        assert!(field_required(&item.attrs, fields[0]).unwrap());
        for field in &fields[1..] {
            assert!(!field_required(&item.attrs, field).unwrap());
        }
        let defaulted: syn::ItemStruct = syn::parse_quote! {
            #[serde(default, deny_unknown_fields)]
            struct Example { required: String }
        };
        assert!(
            !field_required(&defaulted.attrs, defaulted.fields.iter().next().unwrap()).unwrap()
        );
    }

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
    fn toml_table_headers_survive_delinking_in_inline_and_fenced_code() {
        assert_eq!(
            delink("set `[hooks]` and `[usage]` in config.toml"),
            "set `[hooks]` and `[usage]` in config.toml"
        );

        let item: syn::ItemStruct = syn::parse_str(
            r"
            struct Example {
                /// A TOML example.
                ///
                /// ```toml
                /// [hooks]
                /// job_done = []
                /// ```
                value: String,
            }
            ",
        )
        .unwrap();
        let field = item.fields.iter().next().unwrap();
        assert_eq!(
            doc_comment(&field.attrs).unwrap(),
            "A TOML example.\n\n```toml\n[hooks]\njob_done = []\n```"
        );
    }

    #[test]
    fn fenced_toml_examples_leave_table_cells_and_parse_as_toml() {
        let rendered = ConfigurationReference.render().unwrap();
        for (field, heading, expected) in [
            (
                "job_done",
                "### `job_done` example\n\n",
                "[hooks]\njob_done = [\"notify-send\", \"spacedeck\", \"{job_id} on {host}: {status}\"]",
            ),
            (
                "enabled",
                "### `enabled` example\n\n",
                "[usage]\nenabled = true",
            ),
        ] {
            let row = rendered
                .lines()
                .find(|line| line.starts_with(&format!("| `{field}` |")))
                .unwrap_or_else(|| panic!("missing table row for {field}"));
            assert!(row.contains("See the example below."), "{row}");
            assert!(!row.contains("```"), "fence remained in table row: {row}");

            let example = rendered
                .split_once(heading)
                .and_then(|(_, rest)| rest.strip_prefix("```toml\n"))
                .and_then(|rest| rest.split_once("\n```").map(|(body, _)| body))
                .unwrap_or_else(|| panic!("missing fenced example for {field}"));
            assert_eq!(example, expected);
            toml::from_str::<toml::Value>(example)
                .unwrap_or_else(|error| panic!("{field} example is invalid TOML: {error}"));
        }
    }

    #[test]
    fn an_option_is_unwrapped_because_every_key_is_optional() {
        let ty: syn::Type = syn::parse_str("Option<String>").unwrap();
        assert_eq!(type_name(&ty), "String");
        let ty: syn::Type = syn::parse_str("Vec<String>").unwrap();
        assert_eq!(type_name(&ty), "Vec<String>");
    }
}
