//! The span stream keeps every record a writer publishes, finds each chunk by
//! its own index entry, numbers crossings from 1, and refuses records the
//! format cannot carry.
//!
//! The `span_stream` module docs: `spans.idx` entries are `[offset
//! u64][cumulative_records u64]`, where `offset` is the chunk's first byte in
//! `spans.dat`, and a chunk may be short anywhere because a flush seals it
//! early; `span_id` is a varint `>= 1`; "an open record carries
//! `end_wall_ns == 0` and `end_step == 0`", and a record breaking that is
//! malformed. `CtfsTraceWriter::flush_spans` publishes the sealed chunk "so a
//! reader of the growing container sees them", and `begin_crossing` mints the
//! ids "1, 2, ... in this recording".
//!
//! No mocks: containers are produced by the real writer and read through the
//! real CTFS and span-stream readers.

use std::path::Path;

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::span_stream_reader::SpanStreamReader;
use codetracer_trace_types::Line;
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::span_stream::{SpanRecord, SpanStreamBuilder, decode_span_record, encode_span_record};
use codetracer_trace_writer::trace_writer::TraceWriter;

fn open(program: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new_in_memory(program, &[]);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(program)).expect("begin");
    w
}

/// Finish `w` and return the span records of its container, in stream order,
/// with the number of `spans.dat` chunks.
fn spans_of(mut w: CtfsTraceWriter) -> (Vec<SpanRecord>, usize) {
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    let bytes = w.take_container_bytes().expect("in-memory container");
    let dir = tempfile::tempdir().unwrap();
    let ct = dir.path().join("spans.ct");
    std::fs::write(&ct, bytes).unwrap();
    let mut reader = CtfsReader::open(&ct).expect("open");
    let spans = SpanStreamReader::open(&mut reader)
        .expect("span stream parses")
        .expect("span stream present");
    (spans.read_all_span_records().expect("every record decodes"), spans.chunk_count())
}

fn span(span_id: u64, label: &str) -> SpanRecord {
    SpanRecord {
        span_id,
        span_type: "test".to_string(),
        label: label.to_string(),
        start_wall_ns: 1_000 + span_id,
        end_wall_ns: 2_000 + span_id,
        start_step: span_id,
        end_step: span_id + 1,
        ..Default::default()
    }
}

#[test]
fn every_flushed_chunk_is_published_and_found_by_its_own_index_entry() {
    let mut w = open("flushed_spans");
    let main = Path::new("/src/main.rs");
    AbstractTraceWriter::register_step(&mut w, main, Line(1));
    for (id, label) in [(1, "first"), (2, "second"), (3, "third")] {
        w.register_span(&span(id, label)).expect("register_span");
        // A short chunk per span: three chunks, each found by its own offset.
        w.flush_spans().expect("flush_spans");
    }
    assert_eq!(w.span_count(), 3);
    let (records, chunks) = spans_of(w);
    assert_eq!(chunks, 3, "each flush seals and publishes one chunk");
    let got: Vec<(u64, String)> = records.iter().map(|r| (r.span_id, r.label.clone())).collect();
    assert_eq!(
        got,
        vec![(1, "first".to_string()), (2, "second".to_string()), (3, "third".to_string())],
        "every record reads back, from the chunk its index entry addresses"
    );
    assert_eq!(records[1], span(2, "second"), "a record reads back field for field");
}

#[test]
fn a_chunks_index_entry_addresses_its_first_byte() {
    let mut b = SpanStreamBuilder::new(1);
    let mut data_len = 0u64;
    for id in 1..=3 {
        let chunk = b.push(&span(id, "s")).expect("push").expect("a chunk size of 1 seals every record");
        let offset = u64::from_le_bytes(chunk.index_entry[..8].try_into().unwrap());
        let cumulative = u64::from_le_bytes(chunk.index_entry[8..].try_into().unwrap());
        assert_eq!(offset, data_len, "chunk {id} starts where the previous chunks end");
        assert_eq!(cumulative, id, "chunks 0..={id} hold {id} records");
        data_len += chunk.data.len() as u64;
    }
}

#[test]
fn crossings_are_numbered_from_one_and_settle_under_their_own_ids() {
    let mut w = open("crossings");
    let main = Path::new("/src/main.rs");
    AbstractTraceWriter::register_step(&mut w, main, Line(1));
    let outer = w.begin_crossing("ffi").expect("begin outer");
    AbstractTraceWriter::register_step(&mut w, main, Line(2));
    let inner = w.begin_crossing("ffi").expect("begin inner");
    AbstractTraceWriter::register_step(&mut w, main, Line(3));
    w.end_crossing(inner).expect("end inner");
    w.end_crossing(outer).expect("end outer");
    assert_eq!((outer, inner), (1, 2), "the writer mints crossing ids 1, 2, ... in this recording");

    let (records, _) = spans_of(w);
    let opened: Vec<u64> = records.iter().filter(|r| r.is_open).map(|r| r.span_id).collect();
    let settled: Vec<u64> = records.iter().filter(|r| !r.is_open).map(|r| r.span_id).collect();
    assert_eq!(opened, vec![1, 2], "each crossing publishes its open record when it begins");
    assert_eq!(settled, vec![2, 1], "and its settled record when it ends, innermost first");
}

#[test]
fn a_zero_span_id_is_refused_everywhere_a_record_is_written() {
    let zero = span(0, "zero");
    assert!(encode_span_record(&zero).is_err(), "span_id is 1-based");
    assert!(
        SpanStreamBuilder::new(4).push(&zero).is_err(),
        "the builder refuses what it cannot encode"
    );

    let mut w = open("zero_span");
    assert!(w.register_span(&zero).is_err(), "the writer refuses it too");
    assert_eq!(w.span_count(), 0, "and records nothing for it");
}

#[test]
fn an_open_record_that_carries_an_end_is_malformed() {
    // A settled, non-external record: span_id 1 and parent 0 are one varint
    // byte each, so the flags byte is the third byte of the record.
    let settled = span(1, "s");
    let mut bytes = encode_span_record(&settled).expect("encodes");
    assert_eq!(decode_span_record(&bytes).expect("decodes"), settled);
    assert_eq!(bytes[2], 0, "flags of a settled, non-external record");

    // Setting the open bit on a record whose end fields are non-zero makes a
    // record the format forbids.
    bytes[2] |= 0x01;
    let err = decode_span_record(&bytes).expect_err("an open record with an end is refused");
    assert!(err.contains("open span 1"), "the refusal names the span: {err}");

    // While an open record with a zero end decodes.
    let open_record = SpanRecord {
        is_open: true,
        end_wall_ns: 0,
        end_step: 0,
        ..span(1, "s")
    };
    let encoded = encode_span_record(&open_record).expect("an open record encodes");
    assert_eq!(decode_span_record(&encoded).expect("and decodes"), open_record);
}
