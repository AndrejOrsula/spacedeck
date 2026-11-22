//! A prepared submission reports the host sets its placement constraints use.

use std::collections::BTreeSet;

use crate::inventory::{Host, Limits};
use crate::schedule::{PreparedSubmission, prepare_submission};

use super::host;

/// Resolves `alpha` and `beta` for `@all` and only `alpha` for `alpha`.
fn hosts_for(expression: &str) -> Result<Vec<Host>, String> {
    match expression {
        "@all" => Ok(vec![host("alpha", &[], 1), host("beta", &[], 1)]),
        "alpha" => Ok(vec![host("alpha", &[], 1)]),
        other => Err(format!("unexpected expression {other:?}")),
    }
}

fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn a_prepared_matrix_reports_its_manifest_host_set() {
    let text = r#"
[manifest]
name = "sweep"
on = "@all"

[job]
command = ["true"]
"#;
    let prepared = prepare_submission(text, None, None, &Limits::default(), &hosts_for).unwrap();
    assert!(matches!(prepared, PreparedSubmission::Matrix(_)));
    assert_eq!(
        prepared.host_sets().get("@all"),
        Some(&names(&["alpha", "beta"]))
    );
}

#[test]
fn a_prepared_gang_reports_its_own_and_each_rank_host_set() {
    let text = r#"
[manifest]
name = "pair"
kind = "gang"
on = "@all"
workers = 2

[job]
command = ["true"]
slots_per_job = 0

[rank.0]
on = "alpha"
"#;
    let prepared = prepare_submission(text, None, None, &Limits::default(), &hosts_for).unwrap();
    assert!(matches!(prepared, PreparedSubmission::Gang(_)));
    let sets = prepared.host_sets();
    assert_eq!(sets.get("@all"), Some(&names(&["alpha", "beta"])));
    assert_eq!(sets.get("alpha"), Some(&names(&["alpha"])));
    assert_eq!(sets.len(), 2, "{sets:?}");
}

#[test]
fn a_prepared_matrix_keeps_an_on_override_without_axis_overrides() {
    let text = r#"
[manifest]
name = "sweep"
on = "@all"

[job]
command = ["true"]
"#;
    let prepared =
        prepare_submission(text, Some("alpha"), None, &Limits::default(), &hosts_for).unwrap();
    assert!(matches!(prepared, PreparedSubmission::Matrix(_)));
    assert_eq!(prepared.manifest().manifest.on, "alpha");
    assert_eq!(prepared.host_sets().get("alpha"), Some(&names(&["alpha"])));
    assert_eq!(prepared.host_sets().get("@all"), None);
}
