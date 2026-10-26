//! Explicit private environment values remain validated in the types-only build.

#![allow(clippy::unwrap_used)]

use spacedeck_core::env::{MAX_SECRET_ENV_BYTES, MAX_SECRET_ENV_ENTRIES, SecretEnvironment};

#[test]
fn private_wire_roundtrip_preserves_newlines_while_debug_exposes_only_names() {
    let environment = SecretEnvironment::new([
        ("TOKEN".to_owned(), "fixture-secret\n\n".to_owned()),
        ("EMPTY".to_owned(), String::new()),
    ])
    .unwrap();
    let wire = serde_json::to_string(&environment).unwrap();
    assert_eq!(
        serde_json::from_str::<SecretEnvironment>(&wire).unwrap(),
        environment
    );
    let debug = format!("{environment:?}");
    assert!(debug.contains("TOKEN"));
    assert!(!debug.contains("fixture-secret"));
    assert_eq!(
        environment
            .iter()
            .find(|(name, _)| *name == "TOKEN")
            .unwrap()
            .1,
        "fixture-secret\n\n"
    );
}

#[test]
fn duplicate_json_keys_and_unrepresentable_values_are_rejected() {
    for input in [
        r#"{"TOKEN":"one","TOKEN":"two"}"#,
        r#"{"TOKEN":"bad\u0000value"}"#,
        r#"{"NOT A NAME":"value"}"#,
        r#"{"__sd_name":"value"}"#,
    ] {
        assert!(serde_json::from_str::<SecretEnvironment>(input).is_err());
    }
}

#[test]
fn explicit_environment_input_budget_applies_to_construction_and_wire() {
    let oversized = "x".repeat(MAX_SECRET_ENV_BYTES);
    assert!(SecretEnvironment::new([("TOKEN".to_owned(), oversized.clone())]).is_err());
    let wire = serde_json::json!({"TOKEN": oversized}).to_string();
    assert!(serde_json::from_str::<SecretEnvironment>(&wire).is_err());
    let many = (0..=MAX_SECRET_ENV_ENTRIES).map(|index| (format!("V{index}"), String::new()));
    assert!(SecretEnvironment::new(many).is_err());
}

#[test]
fn malformed_private_values_are_not_echoed_by_deserialization_errors() {
    for input in [r#"{"TOKEN":987654321}"#, r#""fixture-secret""#] {
        let error = serde_json::from_str::<SecretEnvironment>(input)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("987654321"));
        assert!(!error.contains("fixture-secret"));
    }
}
