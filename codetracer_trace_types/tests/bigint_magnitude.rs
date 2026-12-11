//! `ValueRecord::BigInt`'s magnitude `b`, beyond what `src/base64.rs` pins.
//!
//! The unit tests next to the codec pin the CBOR byte string, both round
//! trips and the pre-fix container that carries base64 text inside CBOR.
//! What they leave open, and this file asserts:
//!
//! 1. JSON spells the magnitude in the STANDARD base64 alphabet, padded. The
//!    codec promises JSON consumers the text they have always had, "byte for
//!    byte", and a round trip cannot check that: the same engine decodes
//!    whatever it encoded. So the text is spelled out.
//! 2. Text that is not base64 is refused. Reading it as an empty magnitude
//!    would turn it into the number zero, a plausible wrong value.
//! 3. A magnitude carried as a CBOR array of integers, which is how a binary
//!    format without a native byte string models one, reads as those bytes.

use codetracer_trace_types::{TypeId, ValueRecord};

fn bigint(b: Vec<u8>, negative: bool) -> ValueRecord {
    ValueRecord::BigInt {
        b,
        negative,
        type_id: TypeId(4),
    }
}

#[test]
fn json_spells_the_magnitude_in_standard_padded_base64() {
    // 0xFB 0xFF encodes to "+/8=": the two characters on which the standard
    // and URL-safe alphabets differ, then one padding character.
    let record = bigint(vec![0xFB, 0xFF], true);
    let json = serde_json::to_string(&record).expect("JSON encode");
    assert!(json.contains(r#""b":"+/8=""#), "expected standard, padded base64 in {json}");

    let as_consumers_write_it = r#"{"kind":"BigInt","b":"+/8=","negative":true,"type_id":4}"#;
    assert_eq!(serde_json::from_str::<ValueRecord>(as_consumers_write_it).expect("JSON decode"), record);
}

#[test]
fn text_that_is_not_base64_is_refused() {
    for text in ["not base64!", "%%%%"] {
        let json = format!(r#"{{"kind":"BigInt","b":"{text}","negative":false,"type_id":4}}"#);
        assert!(
            serde_json::from_str::<ValueRecord>(&json).is_err(),
            "{text:?} must be refused, not read as an empty magnitude"
        );
    }
}

#[test]
fn a_magnitude_carried_as_a_cbor_array_of_integers_reads_as_those_bytes() {
    use ciborium::value::Value;

    let magnitude = [0x01, 0x00, 0xFF];
    let record = Value::Map(vec![
        (Value::Text("kind".into()), Value::Text("BigInt".into())),
        (
            Value::Text("b".into()),
            Value::Array(magnitude.iter().map(|&byte: &u8| Value::Integer(byte.into())).collect()),
        ),
        (Value::Text("negative".into()), Value::Bool(true)),
        (Value::Text("type_id".into()), Value::Integer(4.into())),
    ]);
    let mut bytes = Vec::new();
    ciborium::into_writer(&record, &mut bytes).expect("CBOR encode");

    let decoded: ValueRecord = ciborium::from_reader(&bytes[..]).expect("an array of integers must read");
    assert_eq!(decoded, bigint(magnitude.to_vec(), true));
}
