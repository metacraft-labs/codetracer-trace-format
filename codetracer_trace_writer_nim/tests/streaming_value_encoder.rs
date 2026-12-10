//! `StreamingValueEncoder` produces the CBOR that `register_variable_cbor`,
//! `register_call_arg` and `register_return_cbor` store, so every value it
//! encodes must decode back to the value it was given. The direct write
//! methods, for recorders that walk an object graph without building a
//! `ValueRecord`, must produce the same bytes as encoding the equivalent tree.
//! No mocks: the production Nim encoder through its C ABI.

use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::{Place, TypeId, ValueRecord};
use codetracer_trace_writer_nim::{decode_cbor_value_record, StreamingValueEncoder};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn int(i: i64, type_id: usize) -> ValueRecord {
    ValueRecord::Int { i, type_id: TypeId(type_id) }
}

fn string(text: &str, type_id: usize) -> ValueRecord {
    ValueRecord::String {
        text: text.to_string(),
        type_id: TypeId(type_id),
    }
}

/// Encodes `value` on its own encoder and returns the bytes.
fn encoded(value: &ValueRecord) -> Vec<u8> {
    let mut encoder = StreamingValueEncoder::new();
    let bytes = encoder.encode(value).to_vec();
    assert_eq!(encoder.take_failure(), None, "encoding {value:?}");
    bytes
}

#[test]
fn every_value_kind_decodes_back_to_what_was_encoded() {
    let _guard = nim_lock();
    let values = vec![
        int(-5, 1),
        ValueRecord::Float { f: 2.5, type_id: TypeId(2) },
        ValueRecord::Bool { b: true, type_id: TypeId(3) },
        ValueRecord::Bool {
            b: false,
            type_id: TypeId(3),
        },
        string("text", 4),
        ValueRecord::Raw {
            r: "<opaque>".to_string(),
            type_id: TypeId(5),
        },
        ValueRecord::Error {
            msg: "boom".to_string(),
            type_id: TypeId(6),
        },
        ValueRecord::None { type_id: TypeId(7) },
        ValueRecord::Char { c: 'x', type_id: TypeId(8) },
        ValueRecord::Sequence {
            elements: vec![int(1, 1), int(2, 1)],
            is_slice: true,
            type_id: TypeId(9),
        },
        ValueRecord::Sequence {
            elements: vec![],
            is_slice: false,
            type_id: TypeId(9),
        },
        ValueRecord::Tuple {
            elements: vec![int(1, 1), string("two", 4)],
            type_id: TypeId(10),
        },
        ValueRecord::Struct {
            field_values: vec![int(3, 1)],
            type_id: TypeId(11),
        },
        ValueRecord::Variant {
            discriminator: "Some".to_string(),
            contents: Box::new(int(4, 1)),
            type_id: TypeId(12),
        },
        ValueRecord::Reference {
            dereferenced: Box::new(string("target", 4)),
            address: 0xdead_beef,
            mutable: true,
            type_id: TypeId(13),
        },
        ValueRecord::Reference {
            dereferenced: Box::new(int(5, 1)),
            address: 16,
            mutable: false,
            type_id: TypeId(13),
        },
        ValueRecord::BigInt {
            b: vec![0x01, 0x00, 0xff],
            negative: true,
            type_id: TypeId(14),
        },
        ValueRecord::BigInt {
            b: vec![0x7f],
            negative: false,
            type_id: TypeId(14),
        },
        ValueRecord::BigInt {
            b: vec![],
            negative: false,
            type_id: TypeId(14),
        },
    ];

    for value in values {
        assert_eq!(decode_cbor_value_record(&encoded(&value)), value);
    }
}

#[test]
fn a_cell_is_kept_as_a_raw_naming_its_place() {
    let _guard = nim_lock();
    // A cell has no encoder form of its own; the place survives as a Raw.
    let bytes = encoded(&ValueRecord::Cell { place: Place(5) });

    assert_eq!(
        decode_cbor_value_record(&bytes),
        ValueRecord::Raw {
            r: "place_5".to_string(),
            type_id: TypeId(0),
        }
    );
}

#[test]
fn direct_writes_match_encoding_the_tree() {
    let _guard = nim_lock();
    let tree = ValueRecord::Tuple {
        elements: vec![
            ValueRecord::Float {
                f: -1.25,
                type_id: TypeId(1),
            },
            ValueRecord::Bool { b: true, type_id: TypeId(2) },
            ValueRecord::Bool {
                b: false,
                type_id: TypeId(2),
            },
            ValueRecord::None { type_id: TypeId(3) },
            ValueRecord::Raw {
                r: "raw".to_string(),
                type_id: TypeId(4),
            },
            ValueRecord::Error {
                msg: "unreadable".to_string(),
                type_id: TypeId(5),
            },
            ValueRecord::Sequence {
                elements: vec![int(1, 6)],
                is_slice: true,
                type_id: TypeId(7),
            },
            ValueRecord::Sequence {
                elements: vec![int(2, 6)],
                is_slice: false,
                type_id: TypeId(7),
            },
        ],
        type_id: TypeId(8),
    };

    let mut streamed = StreamingValueEncoder::new();
    streamed.begin_tuple(TypeId(8), 8);
    streamed.write_float(-1.25, TypeId(1));
    streamed.write_bool(true, TypeId(2));
    streamed.write_bool(false, TypeId(2));
    streamed.write_none(TypeId(3));
    streamed.write_raw("raw", TypeId(4));
    streamed.write_error("unreadable", TypeId(5));
    streamed.begin_sequence_with_slice(TypeId(7), 1, true);
    streamed.write_int(1, TypeId(6));
    streamed.end_compound();
    streamed.begin_sequence_with_slice(TypeId(7), 1, false);
    streamed.write_int(2, TypeId(6));
    streamed.end_compound();
    streamed.end_compound();

    assert_eq!(streamed.take_failure(), None);
    assert_eq!(streamed.get_bytes_copy(), encoded(&tree));
}

#[test]
fn a_reused_encoder_returns_only_the_latest_value() {
    let _guard = nim_lock();
    let first = string("first", 1);
    let second = int(2, 2);
    let mut encoder = StreamingValueEncoder::new();

    let _ = encoder.encode(&first);
    let again = encoder.encode(&second).to_vec();

    assert_eq!(again, encoded(&second));
    assert_eq!(decode_cbor_value_record(&again), second);
}

#[test]
fn the_first_failure_is_the_one_reported() {
    let _guard = nim_lock();
    let mut encoder = StreamingValueEncoder::new();
    // First failure: closing a compound value that was never opened.
    encoder.end_compound();
    // A later, different failure: one level deeper than the encoder allows.
    for _ in 0..=32 {
        encoder.begin_tuple(TypeId(0), 1);
    }

    let failure = encoder.take_failure().expect("both misuses are failures");
    assert!(failure.contains("endCompound without matching begin"), "{failure}");
    assert!(!failure.contains("nesting too deep"), "{failure}");
    assert_eq!(encoder.take_failure(), None, "taking the failure clears it");
}
