//! A small JSON Schema check, shared by the unit and integration tests that
//! validate real answers against the `outputSchema` a tool publishes.
//!
//! Enough of the vocabulary `schemars` emits — `type`, `required`,
//! `properties`, `additionalProperties`, `items`, `anyOf`/`oneOf`/`allOf`,
//! `enum`, `const`, `$ref` into `$defs` — to say whether a value could be an
//! instance, recursively through nested objects and arrays. No schema crate is
//! a dependency of this workspace, and a client that validates (the TypeScript
//! SDK does) discards a result that fails, so a mismatch here is a lost answer.

// Each includer uses a different half of this file.
#![allow(dead_code)]

use serde_json::Value;

/// Why `value` is not an instance of `schema`, or `None` when it is.
///
/// `document` is the whole published schema, which `$ref`s resolve against.
#[must_use]
pub fn mismatch(document: &Value, schema: &Value, value: &Value, at: &str) -> Option<String> {
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let name = reference.trim_start_matches("#/$defs/");
        return match document["$defs"].get(name) {
            Some(target) => mismatch(document, target, value, at),
            None => Some(format!("{at}: unresolved {reference}")),
        };
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(choices) = schema.get(key).and_then(Value::as_array) {
            if !choices
                .iter()
                .any(|choice| mismatch(document, choice, value, at).is_none())
            {
                let reasons: Vec<String> = choices
                    .iter()
                    .filter_map(|choice| mismatch(document, choice, value, at))
                    .collect();
                return Some(format!(
                    "{at}: no {key} branch matches ({})",
                    reasons.join("; ")
                ));
            }
        }
    }
    if let Some(all) = schema.get("allOf").and_then(Value::as_array) {
        if let Some(reason) = all
            .iter()
            .find_map(|part| mismatch(document, part, value, at))
        {
            return Some(reason);
        }
    }
    if schema
        .get("const")
        .is_some_and(|constant| constant != value)
    {
        return Some(format!("{at}: {value} is not the constant"));
    }
    if let Some(choices) = schema.get("enum").and_then(Value::as_array) {
        if !choices.contains(value) {
            return Some(format!("{at}: {value} is not in the enum"));
        }
    }
    if let Some(kind) = schema.get("type") {
        let kinds: Vec<&str> = match kind {
            Value::String(one) => vec![one.as_str()],
            Value::Array(many) => many.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        let matches = kinds.iter().any(|kind| match *kind {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "integer" => value.is_i64() || value.is_u64(),
            "number" => value.is_number(),
            "null" => value.is_null(),
            _ => true,
        });
        if !kinds.is_empty() && !matches {
            return Some(format!("{at}: {value} is not {kinds:?}"));
        }
    }
    if let Some(reason) = object_mismatch(document, schema, value, at) {
        return Some(reason);
    }
    if let (Some(items), Some(array)) = (schema.get("items"), value.as_array()) {
        for (index, item) in array.iter().enumerate() {
            if let Some(reason) = mismatch(document, items, item, &format!("{at}[{index}]")) {
                return Some(reason);
            }
        }
    }
    None
}

/// The object half of [`mismatch`]: required keys, declared properties and
/// what `additionalProperties` allows beside them.
fn object_mismatch(document: &Value, schema: &Value, value: &Value, at: &str) -> Option<String> {
    let object = value.as_object()?;
    if let Some(required) = schema.get("required").and_then(Value::as_array) {
        if let Some(missing) = required
            .iter()
            .filter_map(Value::as_str)
            .find(|key| !object.contains_key(*key))
        {
            return Some(format!("{at}: required property `{missing}` is missing"));
        }
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    for (key, field) in object {
        let path = format!("{at}.{key}");
        match properties.and_then(|properties| properties.get(key)) {
            Some(property) => {
                if let Some(reason) = mismatch(document, property, field, &path) {
                    return Some(reason);
                }
            }
            None => match schema.get("additionalProperties") {
                Some(Value::Bool(false)) => {
                    return Some(format!("{path}: not a declared property"));
                }
                Some(extra @ Value::Object(_)) => {
                    if let Some(reason) = mismatch(document, extra, field, &path) {
                        return Some(reason);
                    }
                }
                _ => {}
            },
        }
    }
    None
}

/// Whether `value` is an instance of `schema`.
#[must_use]
pub fn conforms(document: &Value, schema: &Value, value: &Value) -> bool {
    mismatch(document, schema, value, "$").is_none()
}
