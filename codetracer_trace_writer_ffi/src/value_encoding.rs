//! `ct_value_*` writes a value as the CBOR map its `ValueRecord` serializes
//! to: for every kind the bytes are the ones `cbor4ii` gives for the same
//! record, so integers, lengths and type ids take their shortest head, and a
//! value read back is the value written. The one addition is a bool's text.
//!
//! No mocks: each value is encoded through the exported entry points exactly
//! as a C host calls them.

use codetracer_trace_types::{TypeId, ValueRecord};

use crate::test_support::{cbor, last_error};
use crate::value_encoder::*;

/// The depth the header publishes as `MAX_NESTING_DEPTH`, and the Nim
/// encoder's `MaxNestingDepth`: a host sizes its own stack by it.
const PUBLISHED_MAX_NESTING_DEPTH: usize = 32;

/// An encoder from `ct_value_encoder_new`, freed when dropped.
struct Encoder(*mut ValueEncoder);

impl Encoder {
    fn new() -> Self {
        let h = ct_value_encoder_new();
        assert!(!h.is_null(), "{}", last_error());
        Encoder(h)
    }

    /// What `ct_value_get_bytes` answers: the bytes, or `None` for NULL.
    fn get_bytes(&self) -> Option<Vec<u8>> {
        let mut len = usize::MAX;
        let p = unsafe { ct_value_get_bytes(self.0, &mut len) };
        if p.is_null() {
            assert_eq!(len, 0, "a NULL answer has length 0");
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts(p, len) }.to_vec())
    }

    fn bytes(&self) -> Vec<u8> {
        self.get_bytes().unwrap_or_default()
    }
}

impl Drop for Encoder {
    fn drop(&mut self) {
        unsafe { ct_value_encoder_free(self.0) };
    }
}

fn int(i: i64, type_id: usize) -> ValueRecord {
    ValueRecord::Int { i, type_id: TypeId(type_id) }
}

/// The bytes one call writes on a fresh encoder; the call must succeed.
fn encoded(write: impl FnOnce(*mut ValueEncoder) -> i32) -> Vec<u8> {
    let e = Encoder::new();
    assert_eq!(write(e.0), 0, "{}", last_error());
    e.bytes()
}

/// Integers and type ids on either side of every CBOR head-size limit, both
/// signs: each is the `Int` record's own encoding, shortest head included.
#[test]
fn an_int_is_the_int_record_at_every_head_size_limit() {
    let limits: [i64; 11] = [0, 1, 23, 24, 0xff, 0x100, 0xffff, 0x1_0000, 0xffff_ffff, 0x1_0000_0000, i64::MAX];
    for v in limits {
        // `-v - 1` is the negative integer whose CBOR argument is `v`.
        for value in [v, -v - 1] {
            let got = encoded(|h| unsafe { ct_value_write_int(h, value, v as u64) });
            assert_eq!(got, cbor(&int(value, v as usize)), "Int {value} with type id {v}");
        }
    }
}

/// Every scalar kind but bool is the record it names, byte for byte.
#[test]
fn every_scalar_is_the_record_it_names() {
    let text = "a \"quoted\" text of twenty-four+".as_bytes();
    let none = |type_id| ValueRecord::None { type_id: TypeId(type_id) };
    let cases: Vec<(&str, Vec<u8>, ValueRecord)> = vec![
        (
            "float",
            encoded(|h| unsafe { ct_value_write_float(h, -2.75, 3) }),
            ValueRecord::Float {
                f: -2.75,
                type_id: TypeId(3),
            },
        ),
        (
            "string",
            encoded(|h| unsafe { ct_value_write_string(h, text.as_ptr(), text.len(), 4) }),
            ValueRecord::String {
                text: String::from_utf8(text.to_vec()).unwrap(),
                type_id: TypeId(4),
            },
        ),
        (
            "empty string",
            encoded(|h| unsafe { ct_value_write_string(h, std::ptr::null(), 0, 300) }),
            ValueRecord::String {
                text: String::new(),
                type_id: TypeId(300),
            },
        ),
        ("none", encoded(|h| unsafe { ct_value_write_none(h) }), none(0)),
        ("typed none", encoded(|h| unsafe { ct_value_write_none_typed(h, 70_000) }), none(70_000)),
        (
            "raw",
            encoded(|h| unsafe { ct_value_write_raw(h, b"0x1f".as_ptr(), 4, 5) }),
            ValueRecord::Raw {
                r: "0x1f".into(),
                type_id: TypeId(5),
            },
        ),
        (
            "error",
            encoded(|h| unsafe { ct_value_write_error(h, b"boom".as_ptr(), 4, 6) }),
            ValueRecord::Error {
                msg: "boom".into(),
                type_id: TypeId(6),
            },
        ),
        (
            "bigint",
            encoded(|h| unsafe { ct_value_write_bigint(h, [1u8, 0, 255].as_ptr(), 3, 1, 8) }),
            ValueRecord::BigInt {
                b: vec![1, 0, 255],
                negative: true,
                type_id: TypeId(8),
            },
        ),
        (
            "positive bigint",
            encoded(|h| unsafe { ct_value_write_bigint(h, [7u8].as_ptr(), 1, 0, 8) }),
            ValueRecord::BigInt {
                b: vec![7],
                negative: false,
                type_id: TypeId(8),
            },
        ),
        (
            "char",
            encoded(|h| unsafe { ct_value_write_char(h, 'z' as u32, 9) }),
            ValueRecord::Char { c: 'z', type_id: TypeId(9) },
        ),
    ];
    for (what, got, record) in cases {
        assert_eq!(got, cbor(&record), "{what}");
    }
}

/// A bool is the `Bool` record plus its text, `"true"` or `"false"`; any
/// non-zero int is true, and the untyped call writes type id 0.
#[test]
fn a_bool_carries_its_value_and_its_text() {
    for (arg, value) in [(0, false), (1, true), (2, true), (-1, true)] {
        for type_id in [None, Some(6u64)] {
            let bytes = encoded(|h| unsafe {
                match type_id {
                    None => ct_value_write_bool(h, arg),
                    Some(t) => ct_value_write_bool_typed(h, arg, t),
                }
            });
            let tid = type_id.unwrap_or(0);
            let record: ValueRecord = cbor4ii::serde::from_slice(&bytes).unwrap();
            assert_eq!(
                record,
                ValueRecord::Bool {
                    b: value,
                    type_id: TypeId(tid as usize)
                },
                "bool {arg}"
            );
            let map: serde_json::Value = cbor4ii::serde::from_slice(&bytes).unwrap();
            let expected = serde_json::json!({"kind": "Bool", "b": value, "text": value.to_string(), "type_id": tid});
            assert_eq!(map, expected, "bool {arg}");
        }
    }
}

/// A character is the low byte of its code point, as a one-byte text string:
/// the `Char` record of a one-byte character, with that byte.
#[test]
fn a_char_is_the_low_byte_of_its_code_point() {
    let template = cbor(&ValueRecord::Char { c: 'A', type_id: TypeId(9) });
    // The one-byte text string `"A"` (head 0x61) is the record's `c`.
    let at = template.windows(2).position(|w| w == [0x61, b'A']).expect("the c field") + 1;
    for (codepoint, byte) in [(0x41u32, 0x41u8), (0x141, 0x41), (0xe9, 0xe9), (0x1f600, 0x00), (0xff, 0xff)] {
        let mut expected = template.clone();
        expected[at] = byte;
        let got = encoded(|h| unsafe { ct_value_write_char(h, codepoint, 9) });
        assert_eq!(got, expected, "U+{codepoint:04X}");
    }
}

/// Compounds: a struct holding sequences (a slice and not), a tuple and a
/// variant over references (mutable and not), each closed with the fields
/// that follow its elements. A non-zero `is_slice` is a slice.
#[test]
fn compounds_are_the_records_they_name() {
    let e = Encoder::new();
    let h = e.0;
    let disc = b"Some";
    let calls: Vec<(&str, i32)> = unsafe {
        vec![
            ("struct", ct_value_begin_struct(h, 10, 4)),
            ("slice", ct_value_begin_sequence_with_slice(h, 11, 2, 2)),
            ("int", ct_value_write_int(h, 1, 7)),
            ("int", ct_value_write_int(h, 2, 7)),
            ("end slice", ct_value_end_compound(h)),
            ("sequence", ct_value_begin_sequence(h, 12, 0)),
            ("end sequence", ct_value_end_compound(h)),
            ("tuple", ct_value_begin_tuple(h, 13, 1)),
            ("none", ct_value_write_none_typed(h, 14)),
            ("end tuple", ct_value_end_compound(h)),
            ("variant", ct_value_begin_variant(h, disc.as_ptr(), disc.len(), 15)),
            ("mutable reference", ct_value_begin_reference(h, 0xdead_beef, 3, 16)),
            ("reference", ct_value_begin_reference(h, 0x10, 0, 17)),
            ("int", ct_value_write_int(h, -3, 7)),
            ("end reference", ct_value_end_compound(h)),
            ("end mutable reference", ct_value_end_compound(h)),
            ("end variant", ct_value_end_compound(h)),
            ("end struct", ct_value_end_compound(h)),
        ]
    };
    for (what, rc) in calls {
        assert_eq!(rc, 0, "{what}: {}", last_error());
    }
    let reference = |dereferenced: ValueRecord, address: u64, mutable: bool, type_id: usize| ValueRecord::Reference {
        dereferenced: Box::new(dereferenced),
        address,
        mutable,
        type_id: TypeId(type_id),
    };
    let expected = ValueRecord::Struct {
        field_values: vec![
            ValueRecord::Sequence {
                elements: vec![int(1, 7), int(2, 7)],
                is_slice: true,
                type_id: TypeId(11),
            },
            ValueRecord::Sequence {
                elements: vec![],
                is_slice: false,
                type_id: TypeId(12),
            },
            ValueRecord::Tuple {
                elements: vec![ValueRecord::None { type_id: TypeId(14) }],
                type_id: TypeId(13),
            },
            ValueRecord::Variant {
                discriminator: "Some".into(),
                contents: Box::new(reference(reference(int(-3, 7), 0x10, false, 17), 0xdead_beef, true, 16)),
                type_id: TypeId(15),
            },
        ],
        type_id: TypeId(10),
    };
    assert_eq!(e.bytes(), cbor(&expected));
}

/// Compounds nest at most 32 deep. One more begin, of any kind, is refused
/// naming the limit and writes nothing, and the value already begun still
/// closes into the record it describes.
#[test]
fn a_begin_past_the_nesting_limit_is_refused_and_writes_nothing() {
    type Begin = fn(*mut ValueEncoder) -> i32;
    let begins: [(&str, Begin); 6] = [
        ("struct", |h| unsafe { ct_value_begin_struct(h, 1, 1) }),
        ("sequence", |h| unsafe { ct_value_begin_sequence(h, 1, 1) }),
        ("slice", |h| unsafe { ct_value_begin_sequence_with_slice(h, 1, 1, 1) }),
        ("tuple", |h| unsafe { ct_value_begin_tuple(h, 1, 1) }),
        ("variant", |h| unsafe { ct_value_begin_variant(h, b"V".as_ptr(), 1, 1) }),
        ("reference", |h| unsafe { ct_value_begin_reference(h, 8, 0, 1) }),
    ];
    let mut expected = int(5, 7);
    for depth in (0..PUBLISHED_MAX_NESTING_DEPTH).rev() {
        expected = ValueRecord::Tuple {
            elements: vec![expected],
            type_id: TypeId(depth),
        };
    }
    for (kind, begin) in begins {
        let e = Encoder::new();
        for depth in 0..PUBLISHED_MAX_NESTING_DEPTH {
            assert_eq!(
                unsafe { ct_value_begin_tuple(e.0, depth as u64, 1) },
                0,
                "depth {depth}: {}",
                last_error()
            );
        }
        let before = e.bytes();
        crate::trace_writer_clear_last_error();
        assert_eq!(begin(e.0), 1, "a {kind} begun {PUBLISHED_MAX_NESTING_DEPTH} deep must be refused");
        assert!(last_error().contains("nesting too deep"), "{kind}: {}", last_error());
        assert_eq!(e.bytes(), before, "the refused {kind} begin wrote bytes");
        assert_eq!(unsafe { ct_value_write_int(e.0, 5, 7) }, 0);
        for _ in 0..PUBLISHED_MAX_NESTING_DEPTH {
            assert_eq!(unsafe { ct_value_end_compound(e.0) }, 0, "{}", last_error());
        }
        assert_eq!(e.bytes(), cbor(&expected), "after a refused {kind}");
    }
}

/// An end with nothing begun is refused; a reset discards what was begun as
/// well as what was written, so the encoder starts a new value.
#[test]
fn an_end_needs_a_begin_and_a_reset_discards_open_compounds() {
    let e = Encoder::new();
    crate::trace_writer_clear_last_error();
    assert_eq!(unsafe { ct_value_end_compound(e.0) }, 1);
    assert!(last_error().contains("without matching begin"), "{}", last_error());
    assert_eq!(unsafe { ct_value_begin_struct(e.0, 1, 1) }, 0);
    unsafe { ct_value_encoder_reset(e.0) };
    assert_eq!(e.get_bytes(), None, "a reset encoder holds no bytes");
    assert_eq!(
        unsafe { ct_value_end_compound(e.0) },
        1,
        "a struct begun before the reset was closed after it"
    );
    assert_eq!(unsafe { ct_value_write_int(e.0, 1, 2) }, 0);
    assert_eq!(e.bytes(), cbor(&int(1, 2)));
}

/// `ct_value_get_bytes` answers NULL, length 0, when nothing is encoded, and
/// the bytes once something is.
#[test]
fn get_bytes_is_null_until_something_is_encoded() {
    let e = Encoder::new();
    assert_eq!(e.get_bytes(), None, "a fresh encoder");
    assert_eq!(unsafe { ct_value_write_none(e.0) }, 0);
    assert_eq!(e.get_bytes(), Some(cbor(&ValueRecord::None { type_id: TypeId(0) })));
    unsafe { ct_value_encoder_reset(e.0) };
    assert_eq!(e.get_bytes(), None, "after a reset");
}

/// A NULL pointer with a non-zero length is refused and writes nothing; NULL
/// with length 0 is the empty string. A NULL encoder is refused.
#[test]
fn a_null_pointer_with_a_length_is_refused() {
    let e = Encoder::new();
    crate::trace_writer_clear_last_error();
    assert_eq!(unsafe { ct_value_begin_variant(e.0, std::ptr::null(), 1, 1) }, 1);
    assert!(last_error().contains("NULL discriminator"), "{}", last_error());
    assert_eq!(unsafe { ct_value_write_bigint(e.0, std::ptr::null(), 1, 0, 1) }, 1);
    assert!(last_error().contains("NULL data"), "{}", last_error());
    assert_eq!(e.get_bytes(), None, "a refused call wrote bytes");

    assert_eq!(unsafe { ct_value_begin_variant(e.0, std::ptr::null(), 0, 1) }, 0);
    assert_eq!(unsafe { ct_value_write_bigint(e.0, std::ptr::null(), 0, 0, 2) }, 0);
    assert_eq!(unsafe { ct_value_end_compound(e.0) }, 0);
    let expected = ValueRecord::Variant {
        discriminator: String::new(),
        contents: Box::new(ValueRecord::BigInt {
            b: vec![],
            negative: false,
            type_id: TypeId(2),
        }),
        type_id: TypeId(1),
    };
    assert_eq!(e.bytes(), cbor(&expected));

    crate::trace_writer_clear_last_error();
    assert_eq!(unsafe { ct_value_write_int(std::ptr::null_mut(), 1, 1) }, 1);
    assert!(last_error().contains("NULL handle"), "{}", last_error());
}
