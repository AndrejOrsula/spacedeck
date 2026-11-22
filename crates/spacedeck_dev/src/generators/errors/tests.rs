#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{ERROR_ENUMS, EXIT_CODES, Error, ErrorCatalog};
use spacedeck_test_support::ScratchDir;
use std::fs;
use std::path::Path;
use syn::ItemEnum;

fn page() -> String {
    use crate::generated_doc::GeneratedDoc as _;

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
    assert!(
        unreachable.contains(
            "`jobs` also names each host it could not poll in an `unreachable` array of `host`, `error` and `retryable` rows."
        ),
        "unreachable row does not say which hosts a listing missed: {unreachable}"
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
    let error = super::error_message("E", &declaration.variants[0]).unwrap_err();
    assert!(error.to_string().contains("has no `#[error(…)]` message"));
}

#[test]
fn a_formatted_error_attribute_keeps_its_literal_template() {
    // Parse the production declaration so this covers thiserror's leading
    // `.field` shorthand instead of reproducing the attribute in a fixture.
    let declaration =
        super::find_enum("crates/spacedeck_core/src/jobs/error.rs", "JobClientError").unwrap();
    let variant = declaration
        .variants
        .iter()
        .find(|variant| variant.ident == "PartialGangLaunch")
        .unwrap();
    assert_eq!(
        super::error_message("JobClientError", variant).unwrap(),
        "`gang launch for submission {submission_id} partially failed after acknowledging {} rank(s) [{}]: {source}`"
    );
}

#[test]
fn an_error_attribute_without_a_literal_template_stops_the_run() {
    let declaration: ItemEnum =
        syn::parse_str("enum E { #[error(fmt = display)] Variant }").unwrap();
    let error = super::error_message("E", &declaration.variants[0]).unwrap_err();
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
    let text = super::doc_comment(&declaration.variants[0].attrs).unwrap();
    assert_eq!(text, "first\n\nsecond");
    assert_eq!(super::escape(&text), "first<br><br>second");
}

#[test]
fn a_missing_enum_is_an_error_rather_than_an_empty_section() {
    let error = super::find_enum(EXIT_CODES.0, "NoSuchEnum").unwrap_err();
    assert!(error.to_string().contains("has it moved?"), "{error}");
}

#[test]
fn an_unreadable_source_is_an_error_with_file_context() {
    let root = Path::new("/tmp/spacedeck-dev-no-such-root");
    let path = root.join("crates/spacedeck_core/src/missing.rs");
    let error = super::source_text(root, &path).unwrap_err();
    match error {
        Error::Io { path, .. } => assert_eq!(path, "crates/spacedeck_core/src/missing.rs"),
        other => panic!("expected source I/O error, got {other:?}"),
    }
}

#[test]
fn a_source_parse_failure_is_not_treated_as_an_empty_enum_set() {
    let error = super::error_enums_in("enum {", "crates/spacedeck_core/src/broken.rs").unwrap_err();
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
        super::error_enums_in(source, "fixture.rs").unwrap(),
        ["NestedError", "ShippedError"]
    );
    assert_eq!(
        super::find_enum_in(source, "fixture.rs", "NestedError")
            .unwrap()
            .ident,
        "NestedError"
    );
    assert!(super::find_enum_in(source, "fixture.rs", "TestOnlyError").is_err());
    assert!(super::find_enum_in(source, "fixture.rs", "NativeTestError").is_err());

    // One name in two modules is refused rather than rendered from the
    // first declaration found.
    let twice = "enum SameError { A } mod inner { enum SameError { B } }";
    let error = super::find_enum_in(twice, "fixture.rs", "SameError").unwrap_err();
    assert!(error.to_string().contains("more than one enum"), "{error}");
}

#[test]
fn source_enumeration_reports_a_missing_directory() {
    let root = Path::new("/tmp/spacedeck-dev-no-such-root");
    let directory = root.join("crates/spacedeck_core/src");
    let mut files = Vec::new();
    let error = super::collect_rust(&directory, root, &mut files).unwrap_err();
    match error {
        Error::Io { path, .. } => assert_eq!(path, "crates/spacedeck_core/src"),
        other => panic!("expected directory I/O error, got {other:?}"),
    }
}

#[test]
fn a_rustdoc_intra_doc_link_loses_its_brackets_but_keeps_its_text() {
    assert_eq!(
        super::delink("see [`HostResult`] for that"),
        "see `HostResult` for that"
    );
    assert_eq!(super::delink("[`crate::x::Y`]"), "`crate::x::Y`");
}

#[test]
fn a_real_markdown_link_survives_delinking() {
    assert_eq!(super::delink("[docs](errors.md)"), "[docs](errors.md)");
}

#[test]
fn a_bracket_inside_a_code_span_is_not_a_link() {
    // This exact string is in `InventoryError`'s doc comment, and the naive
    // strip turned it into `hosts."queue[1-10]"` — a TOML table header with
    // its brackets removed, which is not the syntax it is documenting.
    let source = r#"`[hosts."queue[1-10]"]` with `addr` is a typo"#;
    assert_eq!(super::delink(source), source);
}

#[test]
fn no_intra_doc_link_survives_onto_the_page() {
    let rendered = page();
    assert!(
        !rendered.contains("[`"),
        "an intra-doc link reached the page, where it renders as a broken link"
    );
}

#[test]
fn an_error_enum_missing_from_the_page_is_named_and_a_listed_one_is_not() {
    let scratch = ScratchDir::new("dev-unlisted-enums");
    let root = scratch.path();
    for directory in [
        "crates/spacedeck_core/src",
        "crates/spacedeck_server/src",
        "crates/spacedeck_cli/src/nested",
    ] {
        fs::create_dir_all(root.join(directory)).unwrap();
    }
    let listed = "#[derive(Debug, thiserror::Error)]\npub enum JobClientError {}\n";
    fs::write(root.join("crates/spacedeck_core/src/listed.rs"), listed).unwrap();
    super::refuse_unlisted_enums_at(root).expect("only listed enums are present");

    let unlisted = "#[derive(Debug, thiserror::Error)]\npub enum FixtureOnlyError {}\n";
    fs::write(
        root.join("crates/spacedeck_cli/src/nested/extra.rs"),
        unlisted,
    )
    .unwrap();
    let message = super::refuse_unlisted_enums_at(root)
        .unwrap_err()
        .to_string();
    assert!(
        message.contains("crates/spacedeck_cli/src/nested/extra.rs::FixtureOnlyError"),
        "{message}"
    );
    assert!(!message.contains("JobClientError"), "{message}");
}
