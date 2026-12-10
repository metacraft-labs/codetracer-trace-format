//! The JSON schemas of `TypeKind` and `EventLogKind` describe the numbers the
//! crate writes.
//!
//! `docs/trace_json_spec.md`, "Numeric Enumerations": both enums are
//! serialized as numbers. A type's `JsonSchema` describes its JSON form
//! (schemars: a generated schema "should match how serde_json would
//! serialize/deserialize"), and schemas generated for types that hold one of
//! these embed it, so it has to say "a number from the table" too. A schema
//! that lists the variant names instead rejects every value the crate writes
//! and admits names the crate refuses to read.
//!
//! `satisfies` checks an instance against a schema for the keywords schemars
//! uses for a field-less enum. It fails on a keyword it does not implement, so
//! a schema cannot pass by using one the check would skip.

use std::fmt::Debug;

use codetracer_trace_types::{EventLogKind, TypeKind};
use num_traits::FromPrimitive;
use schemars::{JsonSchema, schema_for};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Whether `instance` validates against `schema` (JSON Schema draft 7).
fn satisfies(instance: &Value, schema: &Value) -> bool {
    let Some(keywords) = schema.as_object() else {
        return schema.as_bool().unwrap_or_else(|| panic!("not a schema: {schema}"));
    };
    keywords.iter().all(|(keyword, value)| match keyword.as_str() {
        // Annotations: they describe an instance and constrain nothing.
        "$schema" | "$id" | "title" | "description" | "default" | "deprecated" | "readOnly" | "writeOnly" | "examples" => true,
        "type" => match value {
            Value::String(name) => has_type(instance, name),
            Value::Array(names) => names.iter().any(|name| has_type(instance, name.as_str().expect("a type name"))),
            _ => panic!("not a `type`: {value}"),
        },
        "enum" => value.as_array().expect("`enum` is an array").contains(instance),
        "const" => value == instance,
        "allOf" => subschemas(value).all(|s| satisfies(instance, s)),
        "anyOf" => subschemas(value).any(|s| satisfies(instance, s)),
        "oneOf" => subschemas(value).filter(|s| satisfies(instance, s)).count() == 1,
        other => panic!("`satisfies` does not implement `{other}`, which this schema uses: {schema}"),
    })
}

fn subschemas(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().expect("a list of subschemas").iter()
}

fn has_type(instance: &Value, name: &str) -> bool {
    match name {
        "null" => instance.is_null(),
        "boolean" => instance.is_boolean(),
        "object" => instance.is_object(),
        "array" => instance.is_array(),
        "string" => instance.is_string(),
        "number" => instance.is_number(),
        // A number with a zero fractional part.
        "integer" => instance.as_f64().is_some_and(|n| n.fract() == 0.0),
        other => panic!("`{other}` is not a JSON Schema type"),
    }
}

/// Each kind's JSON form validates against the schema `K` derives, and the
/// kind's name, which the crate refuses to read, does not.
fn assert_schema_describes_what_is_written<K>(kinds: impl IntoIterator<Item = K>)
where
    K: JsonSchema + Serialize + DeserializeOwned + Debug,
{
    let schema = serde_json::to_value(schema_for!(K)).expect("a schema is JSON");
    for kind in kinds {
        let written = serde_json::to_value(&kind).expect("JSON encode");
        assert!(
            satisfies(&written, &schema),
            "{kind:?} is written as {written}, which its own JSON schema rejects: {schema}"
        );

        let name = Value::from(format!("{kind:?}"));
        assert!(serde_json::from_value::<K>(name.clone()).is_err(), "{name} reads as a kind");
        assert!(
            !satisfies(&name, &schema),
            "the JSON schema admits {name}, which does not read as a kind: {schema}"
        );
    }
}

#[test]
fn every_type_kind_is_written_as_its_json_schema_says() {
    // Where the mismatch was found: `TypeKind::Int` is written as `7`.
    assert_schema_describes_what_is_written([TypeKind::Int]);
    assert_schema_describes_what_is_written((0..=u8::MAX).filter_map(TypeKind::from_u8));
}

#[test]
fn every_event_log_kind_is_written_as_its_json_schema_says() {
    assert_schema_describes_what_is_written(EventLogKind::ALL);
}
