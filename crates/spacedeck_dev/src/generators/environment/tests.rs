use super::{Catalog, Entry, Origin, Scope};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn the_catalog_and_the_code_agree() {
    // This is the generator's whole contract, and it is cheaper to see it
    // fail here than in CI's `--mode check`.
    let catalog = super::load_catalog().unwrap();
    let sites = super::discover_read_sites().unwrap();
    super::reconcile(&catalog, &sites).expect("the environment catalog has drifted from the code");
}

#[test]
fn public_read_table_omits_locations_while_developer_table_keeps_them() {
    let catalog = super::load_catalog().unwrap();
    let sites = super::discover_read_sites().unwrap();
    let rendered = super::render_page(&catalog, &sites);
    let (public, rest) = rendered.split_once("## Set by spacedeck").unwrap();
    assert!(public.contains("| `HOME` |"));
    assert!(!public.contains("crates/"));
    let (_, developer) = rest.split_once("## Developer knobs").unwrap();
    assert!(developer.contains("| Variable | Description | Read in |"));
    assert!(developer.contains("`crates/"));
}

#[test]
fn the_scan_finds_the_configuration_variable() {
    let sites = super::discover_read_sites().unwrap();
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
    let error = super::reconcile(&catalog, &sites).unwrap_err();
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
    let error = super::reconcile(&Catalog { vars }, &BTreeMap::new()).unwrap_err();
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
        assert!(super::is_env_read(&path), "{spelling} was not recognised");
    }
    for other in ["std::fs::read", "var", "some::var"] {
        let path: syn::Path = syn::parse_str(other).unwrap();
        assert!(!super::is_env_read(&path), "{other} was wrongly recognised");
    }
}

#[test]
fn a_non_literal_variable_name_is_refused_rather_than_skipped() {
    let source = "fn f(k: &str) { let _ = std::env::var(k); }";
    let error = super::read_sites_in(source, "fake.rs").unwrap_err();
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
    assert!(super::read_sites_in(source, "fake.rs").is_ok());
}

#[test]
fn module_and_parent_function_markers_do_not_exempt_sibling_or_nested_functions() {
    for source in [
        "//! env-catalog: names come from configuration\nfn f(k: &str) { let _ = std::env::var(k); }",
        "/// env-catalog: names come from configuration\nfn outer(k: &str) { fn inner(k: &str) { let _ = std::env::var(k); } }",
        "/// env-catalog: names come from configuration\nfn marked(k: &str) { let _ = std::env::var(k); }\nfn sibling(k: &str) { let _ = std::env::var(k); }",
    ] {
        assert!(
            super::read_sites_in(source, "fake.rs").is_err(),
            "unmarked function scope was exempted: {source}"
        );
    }
}

/// A `set` entry declared by `declared_by`, as a one-variable catalog.
fn set_catalog(declared_by: Option<&str>) -> Catalog {
    let mut vars = BTreeMap::new();
    vars.insert(
        "SPACEDECK_SET_BY_THE_CLI".to_owned(),
        Entry {
            scope: Scope::User,
            origin: Origin::Set,
            summary: "set for a child".to_owned(),
            declared_by: declared_by.map(ToOwned::to_owned),
        },
    );
    Catalog { vars }
}

#[test]
fn a_set_variable_without_a_declaring_const_stops_the_run() {
    let cases = [
        (None, "has no `declared_by` file"),
        (
            Some("crates/spacedeck_dev/src/main.rs"),
            "crates/spacedeck_dev/src/main.rs declares no `const` whose value is \"SPACEDECK_SET_BY_THE_CLI\"",
        ),
        (
            Some("crates/spacedeck_dev/environment.toml"),
            "crates/spacedeck_dev/environment.toml does not parse",
        ),
        (
            Some("crates/spacedeck_dev/src/no-such-file.rs"),
            "crates/spacedeck_dev/src/no-such-file.rs",
        ),
    ];
    for (declared_by, expected) in cases {
        let error = super::reconcile(&set_catalog(declared_by), &BTreeMap::new()).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "{declared_by:?}: expected {expected:?} in {error}"
        );
    }
}
