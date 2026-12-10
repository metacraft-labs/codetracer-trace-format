//! `decode_cbor_value_record` turns a streaming-encoder payload back into the
//! typed value the in-memory writer buffers. A leaf that `ValueRecord` has no
//! variant for still decodes to something descriptive, and a payload it cannot
//! decode becomes a hex dump of every byte, so data is never lost silently.
//!
//! Pure Rust: the payloads are built with `ciborium`.

use ciborium::value::{Integer, Value};
use codetracer_trace_types::{TypeId, ValueRecord};
use codetracer_trace_writer_nim::decode_cbor_value_record;

fn bytes(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    ciborium::ser::into_writer(value, &mut out).expect("value serialises to CBOR");
    out
}

fn text(s: &str) -> Value {
    Value::Text(s.to_string())
}

fn uint(n: u64) -> Value {
    Value::Integer(Integer::from(n))
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(entries.iter().map(|(key, value)| (text(key), value.clone())).collect())
}

fn hex(payload: &[u8]) -> String {
    payload.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn a_value_reference_decodes_to_a_raw_naming_it() {
    // Tag 256 over the referenced compound value's id, as the encoder's
    // `write_ref` emits it. The in-memory writer has no compound table to
    // resolve it against, so it keeps the reference as a descriptive Raw.
    let payload = bytes(&Value::Tag(256, Box::new(uint(7))));

    assert_eq!(
        decode_cbor_value_record(&payload),
        ValueRecord::Raw {
            r: "<ref 7>".to_string(),
            type_id: TypeId(0),
        }
    );
}

#[test]
fn an_enum_leaf_decodes_to_a_raw_holding_its_name() {
    // The encoder's Enum leaf: `{kind, name, ordinal, type_id}`.
    let payload = bytes(&map(&[
        ("kind", text("Enum")),
        ("name", text("Red")),
        ("ordinal", uint(2)),
        ("type_id", uint(6)),
    ]));

    assert_eq!(
        decode_cbor_value_record(&payload),
        ValueRecord::Raw {
            r: "Red".to_string(),
            type_id: TypeId(6),
        }
    );
}

#[test]
fn one_undecodable_element_makes_the_whole_value_opaque() {
    let good = map(&[("kind", text("Int")), ("i", uint(1)), ("type_id", uint(1))]);
    let unknown = map(&[("kind", text("Mystery")), ("type_id", uint(1))]);
    let payload = bytes(&map(&[
        ("kind", text("Sequence")),
        ("elements", Value::Array(vec![good, unknown])),
        ("is_slice", Value::Bool(false)),
        ("type_id", uint(2)),
    ]));

    // Dropping the unknown element would shorten the sequence without a trace;
    // the whole payload is kept instead.
    assert_eq!(
        decode_cbor_value_record(&payload),
        ValueRecord::Raw {
            r: hex(&payload),
            type_id: TypeId(0),
        }
    );
}

#[test]
fn an_opaque_payload_keeps_every_byte_as_two_hex_digits() {
    // Not a value map: an array of the small integers 1 and 10.
    let payload = bytes(&Value::Array(vec![uint(1), uint(10)]));
    assert_eq!(payload, [0x82, 0x01, 0x0a]);

    assert_eq!(
        decode_cbor_value_record(&payload),
        ValueRecord::Raw {
            r: "82010a".to_string(),
            type_id: TypeId(0),
        }
    );
}
