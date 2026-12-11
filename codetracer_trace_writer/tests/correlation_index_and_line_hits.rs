//! The two close-time indexes, `corrmark.ns` and `linehits.tc`, answer what
//! their formats promise.
//!
//! Spec: `codetracer-trace-format-spec/internal-files.md` §"Correlation Index
//! (`corrmark.ns`)": a bucket's entries are "sorted by their 24 identity
//! bytes, then `geid`, and entries equal in both keep the order they were
//! declared in"; a kind 1 entry carries `key_fingerprint =
//! XXH64(seed = 2654435761, key_value)`; and "a B-tree hit is a hash hit, not
//! a match, and a reader MUST confirm it". `linehits.tc` (the `linehits`
//! module): for every position a step executed, the exec-record indices of the
//! steps that executed it, in recording order, stored as unsigned LEB128
//! varints; a position no step executed has no list at all.
//!
//! No mocks: every image is built by the real serializer and answered by the
//! real index reader.

use codetracer_ctfs::xxh64::xxh64;
use codetracer_trace_writer::corrmark::{
    CorrelationIndex, CorrelationMarker, boundary_key, decode_hex_id, key_fingerprint, serialize_corrmark, span_key,
};
use codetracer_trace_writer::linehits::{LineHits, LineHitsBuilder};

const TRACE_A: [u8; 16] = [
    0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36,
];
const SPAN_A: [u8; 8] = [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7];
const TRACE_B: [u8; 16] = [0x11; 16];
const SPAN_B: [u8; 8] = [0x22; 8];

fn index(markers: &[(u64, CorrelationMarker)]) -> CorrelationIndex {
    CorrelationIndex::open(serialize_corrmark(markers).expect("corrmark.ns serializes")).expect("corrmark.ns opens")
}

fn span_at(trace: &[u8; 16], span: &[u8; 8], geid: u64, thread_id: u64) -> CorrelationMarker {
    CorrelationMarker::span(trace, span, 1_700_000_000_000_000_000 + geid, geid * 10, geid, thread_id, false)
}

#[test]
fn a_bucket_lists_its_entries_by_geid_and_keeps_declaration_order_for_ties() {
    let key = span_key(&TRACE_A, &SPAN_A);
    // Declared out of geid order, with two entries equal in identity and geid
    // told apart only by their thread.
    let declared = [
        (key, span_at(&TRACE_A, &SPAN_A, 9, 1)),
        (key, span_at(&TRACE_A, &SPAN_A, 2, 1)),
        (key, span_at(&TRACE_A, &SPAN_A, 5, 7)),
        (key, span_at(&TRACE_A, &SPAN_A, 5, 3)),
    ];
    let idx = index(&declared);

    let found: Vec<(u64, u64)> = idx
        .lookup_span(&TRACE_A, &SPAN_A)
        .expect("lookup")
        .iter()
        .map(|m| (m.geid, m.thread_id))
        .collect();
    assert_eq!(
        found,
        vec![(2, 1), (5, 7), (5, 3), (9, 1)],
        "a bucket is ordered by identity, then geid, and entries equal in both keep their declaration order"
    );

    let all: Vec<u64> = idx.entries().expect("entries").iter().map(|(_, m)| m.geid).collect();
    assert_eq!(all, vec![2, 5, 5, 9], "entries() walks the bucket in the same order");
}

#[test]
fn a_bucket_shared_by_two_identities_is_ordered_by_identity_and_confirmed_on_lookup() {
    // A 64-bit key collides over a large corpus. Simulate the collision by
    // filing span B's entry under span A's key: the bucket then holds two
    // identities, and a lookup must answer only the identity it was asked for.
    let key = span_key(&TRACE_A, &SPAN_A);
    let idx = index(&[(key, span_at(&TRACE_A, &SPAN_A, 4, 1)), (key, span_at(&TRACE_B, &SPAN_B, 3, 1))]);

    let a = idx.lookup_span(&TRACE_A, &SPAN_A).expect("lookup A");
    assert_eq!(a.len(), 1, "the colliding entry of another span is not part of span A's answer: {a:?}");
    assert_eq!(a[0].geid, 4);
    assert_eq!(&a[0].identity[..16], &TRACE_A);
    assert_eq!(&a[0].identity[16..], &SPAN_A);

    // The identity bytes order the bucket: TRACE_B (0x11...) sorts before
    // TRACE_A (0x4b...), whatever their geids or declaration order.
    let in_bucket: Vec<[u8; 24]> = idx.entries().expect("entries").iter().map(|(_, m)| m.identity).collect();
    assert_eq!(in_bucket.len(), 2);
    assert_eq!(&in_bucket[0][..16], &TRACE_B);
    assert_eq!(&in_bucket[1][..16], &TRACE_A);

    // Span B was filed under a key that is not its own, so a lookup of span B
    // (which probes span B's key) finds nothing.
    assert!(idx.lookup_span(&TRACE_B, &SPAN_B).expect("lookup B").is_empty());
    // And a span the recording does not cover answers empty, not an error.
    assert!(idx.lookup_span(&[0u8; 16], &[1u8; 8]).expect("lookup absent").is_empty());
}

#[test]
fn a_boundary_entry_carries_the_specified_fingerprint_of_its_key_value() {
    let key_value = b"order-42";
    let m = CorrelationMarker::boundary(3, key_value, true, 17, 0);

    // `key_fingerprint` is XXH64(seed = 2654435761, key_value) -- a different
    // seed from the index key's 0, so another writer and every reader agree on
    // the 24 identity bytes.
    let expected = xxh64(key_value, 2_654_435_761);
    assert_eq!(key_fingerprint(key_value), expected);
    assert_ne!(expected, xxh64(key_value, 0), "the fingerprint seed is not the index key's");
    assert_eq!(m.fingerprint(), expected);
    assert_eq!(m.marker_id(), 3);
    assert_eq!(&m.identity[..8], &3u64.to_be_bytes(), "marker_id is stored big-endian");
    assert_eq!(&m.identity[8..16], &expected.to_be_bytes(), "the fingerprint is stored big-endian");
    assert_eq!(&m.identity[16..], &[0u8; 8], "the last eight identity bytes are reserved zero");

    // And the entry is found again by the crossing it describes, and only by it.
    let idx = index(&[(boundary_key(3, key_value), m)]);
    let hits = idx.lookup_boundary(3, key_value).expect("lookup");
    assert_eq!(hits.len(), 1);
    assert_eq!((hits[0].geid, hits[0].flags), (17, 1), "a recv crossing sets flags bit 0");
    assert!(idx.lookup_boundary(4, key_value).expect("other marker").is_empty());
    assert!(idx.lookup_boundary(3, b"order-43").expect("other key").is_empty());
}

#[test]
fn a_hex_rendered_id_parses_in_either_case() {
    assert_eq!(
        decode_hex_id("0123456789abcdefABCDEF0123456789", 16).expect("mixed case"),
        vec![
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89
        ]
    );
    assert_eq!(decode_hex_id("FFFFFFFFFFFFFFFF", 8).expect("upper case"), vec![0xff; 8]);
    assert_eq!(decode_hex_id("ffffffffffffffff", 8).expect("lower case"), vec![0xff; 8]);
    assert!(decode_hex_id("fffffffffffffffg", 8).is_err(), "a non-hex digit is refused");
    assert!(decode_hex_id("ffff", 8).is_err(), "a rendering of the wrong length is refused");
}

#[test]
fn a_position_lists_the_steps_that_executed_it_in_recording_order() {
    let mut b = LineHitsBuilder::new();
    b.record_hit(40, 0);
    b.record_hit(7, 1);
    // Step indices of two and three varint bytes: the list holds whole LEB128
    // values, not their 7-bit groups.
    b.record_hit(40, 300);
    b.record_hit(40, 129);
    b.record_hit(7, 1_000_000);

    let hits = LineHits::open(b.serialize().expect("linehits.tc serializes")).expect("linehits.tc opens");
    assert_eq!(hits.positions(), vec![7, 40], "keyed by the executed position, ascending");
    assert_eq!(hits.position_count(), 2);
    assert_eq!(hits.hits(40).expect("position 40"), Some(vec![0, 300, 129]));
    assert_eq!(hits.hits(7).expect("position 7"), Some(vec![1, 1_000_000]));
}

#[test]
fn a_position_no_step_executed_has_no_hit_list() {
    let mut b = LineHitsBuilder::new();
    b.record_hit(40, 0);
    let hits = LineHits::open(b.serialize().expect("linehits.tc serializes")).expect("linehits.tc opens");
    assert_eq!(hits.hits(41).expect("lookup of an unexecuted position"), None);
    assert_eq!(hits.hits(39).expect("lookup of an unexecuted position"), None);
}
