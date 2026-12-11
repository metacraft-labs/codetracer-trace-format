//! The shapes a `ValueRecord` field is read from, and the id newtypes'
//! conversions and arithmetic.
//!
//! # Value shapes
//!
//! A `Float`'s `f` is written as a CBOR float or a JSON decimal string, but a
//! reader accepts "a number, or text naming one": an integral encoding of a
//! whole-numbered float (CBOR or JSON integer), and a single-precision float,
//! are that float. A `BigInt`'s `b` is a byte string, base64 text from older
//! writers, or a sequence of integers. Each is exercised through the public
//! `ValueRecord` type.
//!
//! A borrowing CBOR decoder hands serde a BORROWED byte string and may hand it
//! an `f32`; neither JSON nor `ciborium` does, so those two shapes are fed
//! through the small borrowing map deserializer below, which plays the part of
//! such a decoder.

use codetracer_trace_types::{CallKey, EventLogKind, FunctionId, Line, NO_KEY, PathId, StepId, ThreadId, TypeId, ValueRecord, VariableId};
use serde::de::{self, IntoDeserializer, value::MapDeserializer};
use serde::forward_to_deserialize_any;

fn float(f: f64) -> ValueRecord {
    ValueRecord::Float { f, type_id: TypeId(3) }
}

fn bigint(b: &[u8]) -> ValueRecord {
    ValueRecord::BigInt {
        b: b.to_vec(),
        negative: false,
        type_id: TypeId(0),
    }
}

#[test]
fn an_integral_json_number_reads_as_that_float() {
    for (json, want) in [("2", 2.0), ("0", 0.0), ("-2", -2.0), ("9007199254740992", 9_007_199_254_740_992.0)] {
        let text = format!(r#"{{"kind":"Float","type_id":3,"f":{json}}}"#);
        let got: ValueRecord = serde_json::from_str(&text).unwrap_or_else(|e| panic!("{text}: {e}"));
        assert_eq!(got, float(want), "{text}");
    }
}

#[test]
fn an_integral_cbor_number_reads_as_that_float() {
    use ciborium::value::{Integer, Value};
    for (i, want) in [(Integer::from(7u64), 7.0), (Integer::from(-7i64), -7.0)] {
        let record = Value::Map(vec![
            (Value::Text("kind".into()), Value::Text("Float".into())),
            (Value::Text("f".into()), Value::Integer(i)),
            (Value::Text("type_id".into()), Value::Integer(3u64.into())),
        ]);
        let mut buf = Vec::new();
        ciborium::into_writer(&record, &mut buf).unwrap();
        let got: ValueRecord = ciborium::from_reader(&buf[..]).unwrap();
        assert_eq!(got, float(want));
    }
}

#[test]
fn a_bigint_magnitude_reads_from_a_sequence_of_integers() {
    let got: ValueRecord = serde_json::from_str(r#"{"kind":"BigInt","b":[1,2,255],"negative":false,"type_id":0}"#).unwrap();
    assert_eq!(got, bigint(&[1, 2, 255]));
}

/// A refusal says what the field accepts, so the reader of the diagnostic
/// knows which shape was expected.
#[test]
fn a_refused_field_names_what_it_expected() {
    let e = serde_json::from_str::<ValueRecord>(r#"{"kind":"Float","type_id":3,"f":true}"#).unwrap_err();
    assert!(e.to_string().contains("a float, or a decimal string"), "{e}");

    let e = serde_json::from_str::<ValueRecord>(r#"{"kind":"BigInt","b":true,"negative":false,"type_id":0}"#).unwrap_err();
    assert!(e.to_string().contains("a byte string, or a base64 text string"), "{e}");
}

/// One field value as a borrowing binary decoder would present it.
#[derive(Clone, Copy)]
enum Field<'de> {
    Str(&'de str),
    Bytes(&'de [u8]),
    Bool(bool),
    U64(u64),
    F32(f32),
}

impl<'de> de::Deserializer<'de> for Field<'de> {
    type Error = de::value::Error;

    fn deserialize_any<V: de::Visitor<'de>>(self, v: V) -> Result<V::Value, Self::Error> {
        match self {
            Field::Str(s) => v.visit_borrowed_str(s),
            Field::Bytes(b) => v.visit_borrowed_bytes(b),
            Field::Bool(b) => v.visit_bool(b),
            Field::U64(n) => v.visit_u64(n),
            Field::F32(f) => v.visit_f32(f),
        }
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

impl<'de> IntoDeserializer<'de, de::value::Error> for Field<'de> {
    type Deserializer = Self;
    fn into_deserializer(self) -> Self {
        self
    }
}

fn from_fields<'de>(fields: &[(&'de str, Field<'de>)]) -> Result<ValueRecord, de::value::Error> {
    de::Deserialize::deserialize(MapDeserializer::new(fields.iter().map(|(k, v)| (Field::Str(k), *v))))
}

#[test]
fn a_borrowed_byte_string_reads_as_the_magnitude() {
    let raw = [1u8, 0, 0, 0, 0, 0, 0, 0, 0, 7];
    let got = from_fields(&[
        ("kind", Field::Str("BigInt")),
        ("b", Field::Bytes(&raw)),
        ("negative", Field::Bool(true)),
        ("type_id", Field::U64(4)),
    ])
    .unwrap();
    assert_eq!(
        got,
        ValueRecord::BigInt {
            b: raw.to_vec(),
            negative: true,
            type_id: TypeId(4),
        }
    );
}

#[test]
fn a_single_precision_float_reads_as_that_float() {
    for f in [2.5f32, -0.75, 1.0e30, f32::INFINITY] {
        let got = from_fields(&[("kind", Field::Str("Float")), ("f", Field::F32(f)), ("type_id", Field::U64(3))]).unwrap();
        assert_eq!(got, float(f64::from(f)));
    }
}

#[test]
fn the_id_newtypes_convert_to_their_value() {
    assert_eq!(usize::from(CallKey(41)), 41);
    assert_eq!(usize::from(Line(17)), 17);
    assert_eq!(i64::from(Line(-3)), -3);
    assert_eq!(usize::from(PathId(5)), 5);
    assert_eq!(usize::from(StepId(1234)), 1234);
    assert_eq!(usize::from(VariableId(8)), 8);
    assert_eq!(usize::from(FunctionId(9)), 9);
    assert_eq!(u64::from(ThreadId(u64::MAX)), u64::MAX);
    assert_eq!(usize::from(TypeId(12)), 12);
}

#[test]
fn call_keys_and_step_ids_advance_by_the_offset() {
    assert_eq!(CallKey(5) + 3, CallKey(8));
    assert_eq!(NO_KEY + 1, CallKey(0));
    let mut k = CallKey(5);
    k += 3;
    assert_eq!(k, CallKey(8));
    k += 0;
    assert_eq!(k, CallKey(8));

    assert_eq!(StepId(5) + 3, StepId(8));
    assert_eq!(StepId(5) - 3, StepId(2));
    assert_eq!(StepId(5) - 1, StepId(4));
    assert_eq!(StepId(0) - 1, StepId(-1));
}

/// `NO_KEY` is the "no call" sentinel, `-1` -- also on the wire.
#[test]
fn no_key_is_minus_one() {
    assert_eq!(NO_KEY, CallKey(-1));
    assert_eq!(serde_json::to_string(&NO_KEY).unwrap(), "-1");
}

#[test]
fn every_event_log_kind_ordinal_and_name() {
    for (ordinal, kind) in EventLogKind::ALL.iter().enumerate() {
        assert_eq!(*kind as u8 as usize, ordinal, "ALL[{ordinal}] is {kind:?}");
        assert_eq!(EventLogKind::from_ordinal(ordinal as u8), Some(*kind));
        assert_eq!(kind.name(), format!("{kind:?}"));
    }
    assert_eq!(EventLogKind::from_ordinal(0), Some(EventLogKind::Write));
    assert_eq!(EventLogKind::Write.name(), "Write");
    assert_eq!(EventLogKind::from_ordinal(23), Some(EventLogKind::ChangeDir));
    assert_eq!(EventLogKind::ChangeDir.name(), "ChangeDir");
    for unassigned in 24..=u8::MAX {
        assert_eq!(EventLogKind::from_ordinal(unassigned), None, "ordinal {unassigned}");
    }
}
