//! A small, fail-closed JSON Schema checker shared by answer-schema tests.
//!
//! It covers the instance vocabulary emitted by the locked `schemars` types:
//! boolean schemas, local `$defs` refs, type, required/properties,
//! additionalProperties, items, enum/const, anyOf/oneOf/allOf, and basic
//! length/item/numeric bounds. Metadata annotations are ignored. Unsupported
//! assertion keywords and malformed schemas fail validation instead of making
//! a test pass vacuously.

// Each includer uses a different half of this file.
#![allow(dead_code)]

use serde_json::Value;
use std::collections::HashSet;

const MAX_SCHEMA_DEPTH: usize = 128;
const ANNOTATIONS: &[&str] = &[
    "$schema",
    "$id",
    "$comment",
    "title",
    "description",
    "default",
    "examples",
    "deprecated",
    "readOnly",
    "writeOnly",
    "format",
];
const ASSERTIONS: &[&str] = &[
    "$ref",
    "$defs",
    "type",
    "required",
    "properties",
    "additionalProperties",
    "items",
    "anyOf",
    "oneOf",
    "allOf",
    "enum",
    "const",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "uniqueItems",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
];

/// Why `value` is not an instance of `schema`, or `None` when it is.
///
/// `document` is the whole published schema, which local `$ref`s resolve
/// against. Recursive refs are rejected: the current output schemas are
/// acyclic and bounded, so no cycle needs an approximation here.
#[must_use]
pub fn mismatch(document: &Value, schema: &Value, value: &Value, at: &str) -> Option<String> {
    let mut refs = HashSet::new();
    if let Some(reason) = supported(document, schema, at, 0, &mut refs) {
        return Some(reason);
    }
    instance_mismatch(document, schema, value, at, 0)
}

/// Whether `value` is an instance of `schema`.
#[must_use]
pub fn conforms(document: &Value, schema: &Value, value: &Value) -> bool {
    mismatch(document, schema, value, "$").is_none()
}

/// Validate the schema vocabulary before evaluating it. This prevents an
/// unsupported keyword hidden in a nonmatching union branch from being
/// silently ignored when another branch happens to match.
fn supported(
    document: &Value,
    schema: &Value,
    at: &str,
    depth: usize,
    refs: &mut HashSet<String>,
) -> Option<String> {
    if depth > MAX_SCHEMA_DEPTH {
        return Some(format!("{at}: schema nesting or reference depth exceeded"));
    }
    let Some(object) = schema.as_object() else {
        return if schema.is_boolean() {
            None
        } else {
            Some(format!("{at}: schema must be an object or boolean"))
        };
    };

    for key in object.keys() {
        if !ANNOTATIONS.contains(&key.as_str()) && !ASSERTIONS.contains(&key.as_str()) {
            return Some(format!("{at}: unsupported schema keyword `{key}`"));
        }
    }
    annotation_mismatch(object, at)
        .or_else(|| reference_mismatch(document, object, at, depth, refs))
        .or_else(|| child_schema_mismatch(document, object, at, depth, refs))
        .or_else(|| keyword_shape_mismatch(object, at))
}

fn annotation_mismatch(object: &serde_json::Map<String, Value>, at: &str) -> Option<String> {
    for key in [
        "$schema",
        "$id",
        "$comment",
        "title",
        "description",
        "format",
    ] {
        if object.get(key).is_some_and(|value| !value.is_string()) {
            return Some(format!("{at}: `{key}` must be a string"));
        }
    }
    for key in ["deprecated", "readOnly", "writeOnly"] {
        if object.get(key).is_some_and(|value| !value.is_boolean()) {
            return Some(format!("{at}: `{key}` must be a boolean"));
        }
    }
    if object
        .get("examples")
        .is_some_and(|value| !value.is_array())
    {
        return Some(format!("{at}: `examples` must be an array"));
    }
    None
}

fn reference_mismatch(
    document: &Value,
    object: &serde_json::Map<String, Value>,
    at: &str,
    depth: usize,
    refs: &mut HashSet<String>,
) -> Option<String> {
    let reference = object.get("$ref")?;
    let Some(reference) = reference.as_str() else {
        return Some(format!("{at}: `$ref` must be a string"));
    };
    if !refs.insert(reference.to_owned()) {
        return Some(format!(
            "{at}: recursive reference `{reference}` is unsupported"
        ));
    }
    let Some(target) = resolve_ref(document, reference) else {
        refs.remove(reference);
        return Some(format!(
            "{at}: unresolved or unsupported reference `{reference}`"
        ));
    };
    let result = supported(document, target, at, depth + 1, refs);
    refs.remove(reference);
    result
}

fn child_schema_mismatch(
    document: &Value,
    object: &serde_json::Map<String, Value>,
    at: &str,
    depth: usize,
    refs: &mut HashSet<String>,
) -> Option<String> {
    for key in ["$defs", "properties"] {
        if let Some(children) = object.get(key) {
            let Some(children) = children.as_object() else {
                return Some(format!("{at}: `{key}` must be an object"));
            };
            for (name, child) in children {
                if let Some(reason) = supported(
                    document,
                    child,
                    &format!("{at}.{key}.{name}"),
                    depth + 1,
                    refs,
                ) {
                    return Some(reason);
                }
            }
        }
    }
    for key in ["additionalProperties", "items"] {
        if let Some(child) = object.get(key)
            && let Some(reason) =
                supported(document, child, &format!("{at}.{key}"), depth + 1, refs)
        {
            return Some(reason);
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(choices) = object.get(key) {
            let Some(choices) = choices.as_array() else {
                return Some(format!("{at}: `{key}` must be an array"));
            };
            if choices.is_empty() {
                return Some(format!("{at}: `{key}` must not be empty"));
            }
            for (index, child) in choices.iter().enumerate() {
                if let Some(reason) = supported(
                    document,
                    child,
                    &format!("{at}.{key}[{index}]"),
                    depth + 1,
                    refs,
                ) {
                    return Some(reason);
                }
            }
        }
    }
    None
}

fn keyword_shape_mismatch(object: &serde_json::Map<String, Value>, at: &str) -> Option<String> {
    if let Some(kind) = object.get("type") {
        let valid = |name: &str| {
            matches!(
                name,
                "object" | "array" | "string" | "boolean" | "integer" | "number" | "null"
            )
        };
        match kind {
            Value::String(name) if valid(name) => {}
            Value::Array(names)
                if !names.is_empty()
                    && names.iter().all(|name| name.as_str().is_some_and(valid)) => {}
            _ => return Some(format!("{at}: malformed or unsupported `type`")),
        }
    }
    if object.get("required").is_some_and(|required| {
        !required
            .as_array()
            .is_some_and(|names| names.iter().all(Value::is_string))
    }) {
        return Some(format!("{at}: `required` must be an array of strings"));
    }
    if object
        .get("enum")
        .is_some_and(|values| values.as_array().is_none_or(Vec::is_empty))
    {
        return Some(format!("{at}: `enum` must be a nonempty array"));
    }
    for key in ["minLength", "maxLength", "minItems", "maxItems"] {
        if object
            .get(key)
            .is_some_and(|bound| bound.as_u64().is_none())
        {
            return Some(format!("{at}: `{key}` must be a nonnegative integer"));
        }
    }
    if object
        .get("uniqueItems")
        .is_some_and(|unique| !unique.is_boolean())
    {
        return Some(format!("{at}: `uniqueItems` must be a boolean"));
    }
    for key in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
        if object.get(key).is_some_and(|bound| !bound.is_number()) {
            return Some(format!("{at}: `{key}` must be a number"));
        }
    }
    None
}

fn resolve_ref<'a>(document: &'a Value, reference: &str) -> Option<&'a Value> {
    let pointer = reference.strip_prefix('#')?;
    if pointer.is_empty() {
        return Some(document);
    }
    if !pointer.starts_with('/') {
        return None;
    }
    let decoded: Vec<String> = pointer[1..]
        .split('/')
        .map(|part| {
            let mut decoded = String::new();
            let mut chars = part.chars();
            while let Some(character) = chars.next() {
                if character == '~' {
                    match chars.next()? {
                        '0' => decoded.push('~'),
                        '1' => decoded.push('/'),
                        _ => return None,
                    }
                } else {
                    decoded.push(character);
                }
            }
            Some(decoded)
        })
        .collect::<Option<_>>()?;
    let mut target = document;
    for part in decoded {
        target = target.get(&part)?;
    }
    Some(target)
}

fn instance_mismatch(
    document: &Value,
    schema: &Value,
    value: &Value,
    at: &str,
    depth: usize,
) -> Option<String> {
    if depth > MAX_SCHEMA_DEPTH {
        return Some(format!("{at}: schema nesting or reference depth exceeded"));
    }
    match schema {
        Value::Bool(true) => return None,
        Value::Bool(false) => return Some(format!("{at}: rejected by false schema")),
        Value::Object(_) => {}
        _ => return Some(format!("{at}: schema must be an object or boolean")),
    }

    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let Some(target) = resolve_ref(document, reference) else {
            return Some(format!(
                "{at}: unresolved or unsupported reference `{reference}`"
            ));
        };
        if let Some(reason) = instance_mismatch(document, target, value, at, depth + 1) {
            return Some(reason);
        }
    }
    if let Some(choices) = schema.get("anyOf").and_then(Value::as_array)
        && !choices
            .iter()
            .any(|choice| instance_mismatch(document, choice, value, at, depth + 1).is_none())
    {
        return Some(format!("{at}: no `anyOf` branch matches"));
    }
    if let Some(choices) = schema.get("oneOf").and_then(Value::as_array) {
        let matching = choices
            .iter()
            .filter(|choice| instance_mismatch(document, choice, value, at, depth + 1).is_none())
            .count();
        if matching != 1 {
            return Some(format!(
                "{at}: `oneOf` matched {matching} branches, expected exactly one"
            ));
        }
    }
    if let Some(parts) = schema.get("allOf").and_then(Value::as_array)
        && let Some(reason) = parts
            .iter()
            .find_map(|part| instance_mismatch(document, part, value, at, depth + 1))
    {
        return Some(reason);
    }
    if schema
        .get("const")
        .is_some_and(|constant| constant != value)
    {
        return Some(format!("{at}: {value} is not the constant"));
    }
    if let Some(choices) = schema.get("enum").and_then(Value::as_array)
        && !choices.contains(value)
    {
        return Some(format!("{at}: {value} is not in the enum"));
    }
    if let Some(kind) = schema.get("type") {
        let kinds: Vec<&str> = match kind {
            Value::String(one) => vec![one.as_str()],
            Value::Array(many) => many.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        if !kinds.iter().any(|kind| type_matches(kind, value)) {
            return Some(format!("{at}: {value} is not {kinds:?}"));
        }
    }
    if let Some(reason) = string_mismatch(schema, value, at) {
        return Some(reason);
    }
    if let Some(reason) = number_mismatch(schema, value, at) {
        return Some(reason);
    }
    if let Some(reason) = object_mismatch(document, schema, value, at, depth) {
        return Some(reason);
    }
    if let Some(reason) = array_mismatch(document, schema, value, at, depth) {
        return Some(reason);
    }
    None
}

fn array_mismatch(
    document: &Value,
    schema: &Value,
    value: &Value,
    at: &str,
    depth: usize,
) -> Option<String> {
    let array = value.as_array()?;
    if let Some(reason) = length_mismatch(schema, "minItems", "maxItems", array.len(), at) {
        return Some(reason);
    }
    if schema.get("uniqueItems") == Some(&Value::Bool(true)) {
        for index in 0..array.len() {
            if array[..index].contains(&array[index]) {
                return Some(format!("{at}[{index}]: duplicate item"));
            }
        }
    }
    if let Some(items) = schema.get("items") {
        for (index, item) in array.iter().enumerate() {
            if let Some(reason) =
                instance_mismatch(document, items, item, &format!("{at}[{index}]"), depth + 1)
            {
                return Some(reason);
            }
        }
    }
    None
}

fn type_matches(kind: &str, value: &Value) -> bool {
    match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value.as_f64().is_some_and(|number| number.fract() == 0.0)
        }
        "number" => value.is_number(),
        "null" => value.is_null(),
        _ => false,
    }
}

fn string_mismatch(schema: &Value, value: &Value, at: &str) -> Option<String> {
    let string = value.as_str()?;
    length_mismatch(schema, "minLength", "maxLength", string.chars().count(), at)
}

fn length_mismatch(
    schema: &Value,
    min_key: &str,
    max_key: &str,
    length: usize,
    at: &str,
) -> Option<String> {
    if schema
        .get(min_key)
        .and_then(Value::as_u64)
        .is_some_and(|min| (length as u64) < min)
    {
        return Some(format!("{at}: length {length} is below `{min_key}`"));
    }
    if schema
        .get(max_key)
        .and_then(Value::as_u64)
        .is_some_and(|max| (length as u64) > max)
    {
        return Some(format!("{at}: length {length} exceeds `{max_key}`"));
    }
    None
}

fn number_mismatch(schema: &Value, value: &Value, at: &str) -> Option<String> {
    let number = value.as_f64()?;
    for key in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
        let Some(bound) = schema.get(key).and_then(Value::as_f64) else {
            continue;
        };
        let violates = match key {
            "minimum" => number < bound,
            "maximum" => number > bound,
            "exclusiveMinimum" => number <= bound,
            "exclusiveMaximum" => number >= bound,
            _ => false,
        };
        if violates {
            return Some(format!("{at}: {value} violates `{key}`"));
        }
    }
    None
}

fn object_mismatch(
    document: &Value,
    schema: &Value,
    value: &Value,
    at: &str,
    depth: usize,
) -> Option<String> {
    let object = value.as_object()?;
    if let Some(required) = schema.get("required").and_then(Value::as_array)
        && let Some(missing) = required
            .iter()
            .filter_map(Value::as_str)
            .find(|key| !object.contains_key(*key))
    {
        return Some(format!("{at}: required property `{missing}` is missing"));
    }
    let properties = schema.get("properties").and_then(Value::as_object);
    for (key, field) in object {
        let path = format!("{at}.{key}");
        match properties.and_then(|properties| properties.get(key)) {
            Some(property) => {
                if let Some(reason) = instance_mismatch(document, property, field, &path, depth + 1)
                {
                    return Some(reason);
                }
            }
            None => match schema.get("additionalProperties") {
                Some(Value::Bool(false)) => {
                    return Some(format!("{path}: not a declared property"));
                }
                Some(extra) => {
                    if let Some(reason) =
                        instance_mismatch(document, extra, field, &path, depth + 1)
                    {
                        return Some(reason);
                    }
                }
                None => {}
            },
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn local_refs_unions_and_relevant_constraints_are_enforced() {
        let schema = json!({
            "$defs": {"small": {"type": "integer", "minimum": 2, "maximum": 4}},
            "type": "object",
            "required": ["answer"],
            "properties": {
                "answer": {
                    "oneOf": [
                        {"$ref": "#/$defs/small"},
                        {"type": "string", "minLength": 2, "maxLength": 4}
                    ]
                }
            },
            "additionalProperties": false
        });
        assert!(super::conforms(&schema, &schema, &json!({"answer": 3})));
        assert!(super::conforms(&schema, &schema, &json!({"answer": "ok"})));
        assert!(!super::conforms(&schema, &schema, &json!({"answer": 1})));
        assert!(!super::conforms(&schema, &schema, &json!({"answer": "x"})));
    }

    #[test]
    fn unresolved_ambiguous_and_false_schemas_fail_closed() {
        let unresolved = json!({"$ref": "#/$defs/missing"});
        assert!(super::mismatch(&unresolved, &unresolved, &json!(1), "$").is_some());

        let ambiguous = json!({
            "oneOf": [{"type": "integer"}, {"minimum": 2}]
        });
        assert!(
            super::mismatch(&ambiguous, &ambiguous, &json!(3), "$")
                .is_some_and(|reason| reason.contains("exactly one"))
        );

        assert!(super::mismatch(&json!(false), &json!(false), &json!(null), "$").is_some());
        assert!(super::mismatch(&json!(true), &json!(true), &json!(null), "$").is_none());
    }

    #[test]
    fn unsupported_assertions_and_bad_types_do_not_pass_vacuously() {
        let pattern = json!({"type": "string", "pattern": "^ok$"});
        assert!(
            super::mismatch(&pattern, &pattern, &json!("bad"), "$")
                .is_some_and(|reason| reason.contains("unsupported schema keyword `pattern`"))
        );

        let bad_type = json!({"type": "mystery"});
        assert!(super::mismatch(&bad_type, &bad_type, &json!(null), "$").is_some());
    }
}
