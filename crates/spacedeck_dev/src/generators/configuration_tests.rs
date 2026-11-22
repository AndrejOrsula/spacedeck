use super::{ConfigurationReference, SCANNED, SECTIONS};
use crate::generated_doc::GeneratedDoc;
use std::collections::BTreeSet;
use syn::ItemStruct;

#[test]
fn required_fields_follow_serde_defaults_and_option_types() {
    let item: ItemStruct = syn::parse_quote! {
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
    assert!(super::field_required(&item.attrs, fields[0]).unwrap());
    for field in &fields[1..] {
        assert!(!super::field_required(&item.attrs, field).unwrap());
    }
    let defaulted: ItemStruct = syn::parse_quote! {
        #[serde(default, deny_unknown_fields)]
        struct Example { required: String }
    };
    assert!(
        !super::field_required(&defaulted.attrs, defaulted.fields.iter().next().unwrap()).unwrap()
    );
}

#[test]
fn every_configuration_key_is_documented() {
    // The generator is fail-closed on an undocumented field, so this both
    // renders the page and asserts that every key has prose. A key without
    // it, in a `deny_unknown_fields` schema, is one a reader meets as a
    // parse error and cannot look up.
    let rendered = ConfigurationReference.render().unwrap();
    assert!(
        rendered.contains("Parsed by `SyncProfile` (`crates/spacedeck_core/src/sync/profile.rs`).")
    );
    for key in [
        "max_hosts_per_op",
        "max_tenants",
        "env_passthrough",
        "job_retention_days",
        "peer_addr",
        "strict_gpu",
        "strict_runner",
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
        super::delink("see [`SyncError::VerifyOnPush`] for why"),
        "see SyncError::VerifyOnPush for why"
    );
    assert_eq!(
        super::delink("a [link](http://example.com) here"),
        "a link here"
    );
    assert_eq!(super::delink("nothing to do"), "nothing to do");
}

#[test]
fn toml_table_headers_survive_delinking_in_inline_and_fenced_code() {
    assert_eq!(
        super::delink("set `[hooks]` and `[usage]` in config.toml"),
        "set `[hooks]` and `[usage]` in config.toml"
    );

    let item: ItemStruct = syn::parse_str(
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
        super::doc_comment(&field.attrs).unwrap(),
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
    assert_eq!(super::type_name(&ty), "String");
    let ty: syn::Type = syn::parse_str("Vec<String>").unwrap();
    assert_eq!(super::type_name(&ty), "Vec<String>");
}

#[test]
fn the_completeness_scan_reads_every_file_a_section_comes_from() {
    // `Window` is documented from `manifest.rs`, and that file was not
    // scanned: a struct nested in a window would have been reachable from
    // `Config` without the guard ever learning it was a struct.
    for (file, name, _) in SECTIONS {
        assert!(
            SCANNED.contains(&file),
            "{name} is documented from {file}, which the completeness scan does not read"
        );
    }
}

#[test]
fn a_reachable_struct_missing_from_the_sections_is_named() {
    let declared = super::declared_structs().unwrap();
    let documented = BTreeSet::from(["Config", "Limits"]);
    let missing = super::undocumented_reachable(&declared, &documented).unwrap();
    assert!(
        missing.contains(&"crates/spacedeck_core/src/inventory.rs::Defaults".to_owned()),
        "{missing:?}"
    );
    assert!(
        !missing.iter().any(|name| name.ends_with("::Limits")),
        "a documented struct was reported: {missing:?}"
    );
}
