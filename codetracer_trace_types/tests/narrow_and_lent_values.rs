//! Two shapes a CBOR reader hands `ValueRecord` that the codecs in the other
//! tests never produce.
//!
//! `ciborium` widens every CBOR float to an `f64` and hands every byte string
//! over as an owned buffer. `cbor4ii`, the codec this workspace's readers
//! decode with, does neither: it reads a single-precision float (`FA ...`) as
//! an `f32` (`visit_f32`), and when it decodes from a slice it lends a byte
//! string out of its input instead of copying it (`visit_borrowed_bytes`).
//! Both must read as the value they carry:
//!
//! 1. a `Float` whose `f` arrives as an `f32` reads as that number;
//! 2. a `BigInt` whose magnitude arrives lent reads as those bytes.
//!
//! The reader below is a minimal self-describing deserializer that hands each
//! field to the visitor the way such a reader does, so no other codec is
//! needed.

use codetracer_trace_types::{TypeId, ValueRecord};
use serde::Deserialize;
use serde::de::value::{Error, MapDeserializer};
use serde::de::{Deserializer, IntoDeserializer, Visitor};

/// One field's value, as the reader hands it to the visitor.
#[derive(Clone, Copy)]
enum Item {
    Text(&'static str),
    Unsigned(u64),
    Bool(bool),
    /// A single-precision float: `visit_f32`.
    Single(f32),
    /// A byte string lent out of the reader's input: `visit_borrowed_bytes`.
    LentBytes(&'static [u8]),
}

impl<'de> Deserializer<'de> for Item {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self {
            Item::Text(s) => visitor.visit_borrowed_str(s),
            Item::Unsigned(n) => visitor.visit_u64(n),
            Item::Bool(b) => visitor.visit_bool(b),
            Item::Single(f) => visitor.visit_f32(f),
            Item::LentBytes(b) => visitor.visit_borrowed_bytes(b),
        }
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

impl IntoDeserializer<'_, Error> for Item {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

/// Read a `ValueRecord` from a map whose fields arrive as `fields` says.
fn read(fields: &[(&'static str, Item)]) -> Result<ValueRecord, Error> {
    ValueRecord::deserialize(MapDeserializer::<_, Error>::new(fields.iter().copied()))
}

#[test]
fn a_float_handed_over_in_single_precision_reads_as_that_number() {
    // 0.15625 (5/32) is exact in single precision, so the only way to get it
    // wrong is to lose the f32 itself.
    let record = read(&[
        ("kind", Item::Text("Float")),
        ("f", Item::Single(0.15625)),
        ("type_id", Item::Unsigned(3)),
    ])
    .expect("a single-precision float must read");
    assert_eq!(
        record,
        ValueRecord::Float {
            f: 0.15625,
            type_id: TypeId(3)
        }
    );
}

#[test]
fn a_bigint_magnitude_lent_by_the_reader_reads_as_those_bytes() {
    let record = read(&[
        ("kind", Item::Text("BigInt")),
        ("b", Item::LentBytes(&[0x01, 0x00, 0xFF])),
        ("negative", Item::Bool(true)),
        ("type_id", Item::Unsigned(4)),
    ])
    .expect("a lent byte string must read");
    assert_eq!(
        record,
        ValueRecord::BigInt {
            b: vec![0x01, 0x00, 0xFF],
            negative: true,
            type_id: TypeId(4),
        }
    );
}
