//! M23b round-trip tests for the dedicated `values.dat` parallel value stream.
//!
//! A trace is written with the `has_value_stream` flag on; the per-step value
//! records are then read back two ways and compared:
//!   1. directly from `values.dat` via the seekable `ValueStreamReader`, and
//!   2. re-derived from the unchanged `events.log` (read with the normal
//!      reader) by feeding its events through the SAME `ValueStreamBuilder` the
//!      writer used.
//!
//! The two MUST agree — proving `values.dat` is consistent with the unified
//! stream it was split from, that the parallel-index invariant holds (value
//! record N ↔ step N, empty record for value-less steps), and that seeking
//! (incl. across a chunk boundary) recovers the exact per-step records. A
//! flag-off trace is also exercised to confirm the value stream is absent.
//!
//! The combined `events.log` stream is not part of the trace format spec and is
//! no longer written, so the test asserting `events.log` stayed byte-identical
//! with and without `values.dat` was removed: it compared two bundles on a
//! stream that no longer exists.

use std::path::Path;

use codetracer_trace_types::*;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::{ValueRecordEntry, ValueStreamBuilder, ValueStreamEvent};

/// Write a trace whose steps exercise a variety of value-stream events:
///   * steps WITH variable values (StepValues),
///   * steps with NO values (the empty-record case in the parallel index),
///   * cell values / assign-cell / bind / drop events,
///
/// across enough steps to cross several small `values.dat` chunks. Returns the
/// `.ct` path.
fn write_trace(dir: &tempfile::TempDir, values_chunk_size: usize) -> std::path::PathBuf {
    let path_buf = dir.path().join("trace");
    let mut writer = CtfsTraceWriter::new("test_program", &[]).with_values_chunk_size(values_chunk_size);
    TraceWriter::begin_writing_trace_events(&mut writer, &path_buf).unwrap();

    let src = Path::new("/test/prog.rs");
    TraceWriter::start(&mut writer, src, Line(1));

    let main_fn = TraceWriter::ensure_function_id(&mut writer, "main", src, Line(1));
    let int_type = TraceWriter::ensure_type_id(&mut writer, TypeKind::Int, "Int");
    let int_value = |i: i64| ValueRecord::Int { i, type_id: int_type };

    TraceWriter::register_call(&mut writer, main_fn, vec![]);

    // A run of steps, each with one or two variable values, plus some value-less
    // steps and some cell/bind/assign activity, so the per-step records vary.
    for ln in 2..=20i64 {
        TraceWriter::register_step(&mut writer, src, Line(ln));
        if ln % 3 == 0 {
            // value-less step (exercises the empty-record path)
            continue;
        }
        TraceWriter::register_variable_with_full_value(&mut writer, "x", int_value(ln));
        if ln % 2 == 0 {
            TraceWriter::register_variable_with_full_value(&mut writer, "y", int_value(ln * 10));
        }
        if ln % 5 == 0 {
            TraceWriter::register_cell_value(&mut writer, Place(ln), int_value(ln + 1));
            TraceWriter::assign_cell(&mut writer, Place(ln), int_value(ln + 2));
        }
        if ln % 7 == 0 {
            TraceWriter::bind_variable(&mut writer, "z", Place(ln));
        }
    }

    TraceWriter::register_return(&mut writer, ValueRecord::None { type_id: NONE_TYPE_ID });
    TraceWriter::finish_writing_trace_events(&mut writer).unwrap();
    path_buf.with_extension("ct")
}

/// Re-derive the expected per-step value records straight from `events.log`
/// (read with the unchanged unified-stream reader), by replaying its events
/// through the SAME `ValueStreamBuilder` the writer uses. This is the ground
/// truth the `values.dat`-decoded records must equal.
fn expected_records_from_events(ct_path: &Path) -> Vec<ValueRecordEntry> {
    let mut reader = codetracer_trace_reader::create_trace_reader(codetracer_trace_reader::TraceEventsFileFormat::Ctfs);
    let events = reader.load_trace_events(ct_path).unwrap();
    let mut builder = ValueStreamBuilder::new();
    for ev in &events {
        builder.observe(ev);
    }
    builder.finish()
}

#[test]
fn values_dat_matches_events_log() {
    let dir = tempfile::tempdir().unwrap();
    // A small chunk size so the records span multiple chunks and the round-trip
    // exercises per-chunk independent decode.
    let ct_path = write_trace(&dir, 4);

    let mut vs = codetracer_trace_reader::value_stream_reader::open_value_stream(&ct_path)
        .expect("open_value_stream ok")
        .expect("value stream present when has_value_stream flag is set");
    let from_dat = vs.read_all().unwrap();

    let expected = expected_records_from_events(&ct_path);
    assert_eq!(
        from_dat, expected,
        "values.dat decoded per-step records must equal the events.log-derived records"
    );
    assert!(!expected.is_empty(), "the trace must have produced value records");

    // Parallel-index invariant: the value-record count equals the step count.
    let step_count = {
        let mut reader = codetracer_trace_reader::create_trace_reader(codetracer_trace_reader::TraceEventsFileFormat::Ctfs);
        let events = reader.load_trace_events(&ct_path).unwrap();
        events.iter().filter(|e| matches!(e, TraceLowLevelEvent::Step(_))).count()
    };
    assert_eq!(from_dat.len(), step_count, "value record count must equal step count (record N ↔ step N)");

    // At least one step must be the empty-record case, and at least one must
    // carry StepValues — otherwise the test is not exercising the variety.
    assert!(
        from_dat.iter().any(|r| r.events.is_empty()),
        "expected at least one value-less (empty) step record"
    );
    assert!(
        from_dat
            .iter()
            .any(|r| r.events.iter().any(|e| matches!(e, ValueStreamEvent::StepValues { .. }))),
        "expected at least one step with StepValues"
    );
}

#[test]
fn seek_to_step_values_across_chunk_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let ct_path = write_trace(&dir, 4);

    let mut vs = codetracer_trace_reader::value_stream_reader::open_value_stream(&ct_path)
        .unwrap()
        .unwrap();
    let expected = expected_records_from_events(&ct_path);
    assert_eq!(vs.count() as usize, expected.len());
    assert!(
        vs.count() > vs.chunk_size() as u64 * 2,
        "need ≥3 chunks for a meaningful cross-boundary seek"
    );

    // Seek to a record in a later chunk, then back into chunk 0.
    let target = expected.len() - 2;
    assert_eq!(vs.read(target as u64).unwrap(), expected[target]);
    assert_eq!(vs.read(0).unwrap(), expected[0]);

    // A value-less step in a non-first chunk decodes as an empty record.
    if let Some((i, _)) = expected.iter().enumerate().skip(vs.chunk_size()).find(|(_, r)| r.events.is_empty()) {
        assert_eq!(vs.read(i as u64).unwrap(), ValueRecordEntry::default());
    }

    // Out-of-range index errors, never panics.
    assert!(vs.read(vs.count() + 5).is_err());
}

#[test]
fn fetching_one_step_decompresses_only_its_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let ct_path = write_trace(&dir, 4);

    let mut vs = codetracer_trace_reader::value_stream_reader::open_value_stream(&ct_path)
        .unwrap()
        .unwrap();
    let chunk_size = vs.chunk_size();
    assert_eq!(chunk_size, 4);
    let count = vs.count();
    assert!(count > chunk_size as u64 * 2, "need at least 3 chunks to make the bound meaningful");

    // A fresh read of step N's values must leave exactly chunk N's chunk cached
    // — no other chunk inflated. Counter-proven via cached_chunk() observation.
    let target_index = count - 1; // last step → last chunk
    let expected_chunk = (target_index as usize) / chunk_size;
    let _ = vs.read(target_index).unwrap();
    assert_eq!(
        vs.cached_chunk(),
        Some(expected_chunk),
        "fetching one step's values must decompress only its own chunk"
    );

    // Reading another step in the SAME chunk reuses the cache.
    if !target_index.is_multiple_of(chunk_size as u64) {
        let sibling = target_index - 1;
        if (sibling as usize) / chunk_size == expected_chunk {
            let _ = vs.read(sibling).unwrap();
            assert_eq!(vs.cached_chunk(), Some(expected_chunk));
        }
    }

    // Reading a step in chunk 0 switches the single-chunk cache to chunk 0.
    let _ = vs.read(0).unwrap();
    assert_eq!(vs.cached_chunk(), Some(0));
}

// `legacy_trace_has_no_value_stream` WAS HERE AND IS GONE: it wrote a trace
// with the value stream switched off. Every event kind has exactly one stream
// to live in (`trace-events.md` §"Event Variants by Stream"), so a writer with
// that stream off drops every value it is given; the switch was removed with
// the mode.

/// The tag the refusal tests plant: past every tag this reader knows (0–9),
/// so it is length-prefixed and the codec frames it as
/// `ValueStreamEvent::Unknown`.
const UNKNOWN_TAG: u8 = 42;

/// Copy the container at `ct` to `name`, with `values.dat`/`values.idx`
/// re-encoded from `records` by the writer's own value-stream encoder. Every
/// other member is copied byte for byte.
fn rewrite_values(ct: &Path, name: &str, records: &[ValueRecordEntry]) -> std::path::PathBuf {
    use codetracer_ctfs::{CtfsReader, CtfsWriter};
    use codetracer_trace_writer::value_stream::encode_value_stream;

    let mut r = CtfsReader::open(ct).unwrap();
    let chunk_size = {
        let idx = r.read_file("values.idx").unwrap();
        u32::from_le_bytes(idx[..4].try_into().unwrap()) as usize
    };
    let encoded = encode_value_stream(records, chunk_size, 3).unwrap();
    let out = ct.with_file_name(name);
    let mut c = CtfsWriter::create(&out, r.block_size(), 63).unwrap();
    for member in r.list_files() {
        let bytes = match member.as_str() {
            "values.dat" => encoded.dat.clone(),
            "values.idx" => encoded.idx.clone(),
            _ => r.read_file(&member).unwrap(),
        };
        let h = c.add_file(&member).unwrap();
        c.write(h, &bytes).unwrap();
    }
    c.close().unwrap();
    out
}

/// A Rust-written trace's value records, and the index of the first record
/// holding at least two events, so an event can be planted BETWEEN two known
/// ones.
fn records_with_a_two_event_record(ct: &Path) -> (Vec<ValueRecordEntry>, usize) {
    let mut vs = codetracer_trace_reader::value_stream_reader::open_value_stream(ct).unwrap().unwrap();
    let records = vs.read_all().unwrap();
    let at = records
        .iter()
        .position(|r| r.events.len() >= 2)
        .expect("the fixture trace has a record with two or more value events");
    (records, at)
}

/// Every finalized entry point over the container at `ct`.
fn read_every_way(ct: &Path) -> [Result<String, String>; 3] {
    use codetracer_ctfs::CtfsReader;
    use codetracer_trace_reader::split_stream_reader::{read_trace_from_split_streams, read_trace_with_details};

    let loaded = codetracer_trace_reader::create_trace_reader(codetracer_trace_reader::TraceEventsFileFormat::Ctfs)
        .load_trace_events(ct)
        .map(|events| format!("{events:?}"))
        .map_err(|e| e.to_string());
    let plain = read_trace_from_split_streams(&mut CtfsReader::open(ct).unwrap()).map(|events| format!("{events:?}"));
    let detailed = read_trace_with_details(&mut CtfsReader::open(ct).unwrap()).map(|t| format!("{:?}", t.events));
    [loaded, plain, detailed]
}

/// `trace-events.md` §"Forward Compatibility and Self-Delimiting Events",
/// item 2: a value event whose tag the reader does not know refuses the trace.
/// The read returns an error naming the member, the record, the tag and the
/// versions the trace names, and no events: a trace shown without the unknown
/// event would be shown as if it were whole, and the events after it may
/// depend on it.
#[test]
fn an_unknown_value_event_tag_refuses_the_trace() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_trace(&dir, 4);
    let (mut records, at) = records_with_a_two_event_record(&ct);
    records[at].events.insert(
        1,
        ValueStreamEvent::Unknown {
            tag: UNKNOWN_TAG,
            payload: vec![0xAA, 0xBB, 0xCC],
        },
    );
    let refused = rewrite_values(&ct, "unknown-tag.ct", &records);

    for (way, result) in ["load_trace_events", "read_trace_from_split_streams", "read_trace_with_details"]
        .iter()
        .zip(read_every_way(&refused))
    {
        let err = match result {
            Ok(events) => panic!("{way}: a trace with a tag-{UNKNOWN_TAG} value event was read: {events}"),
            Err(e) => e,
        };
        for needle in [
            "values.dat".to_string(),
            format!("record {at} carries"),
            "(event 1 of the record)".to_string(),
            format!("tag {UNKNOWN_TAG}"),
            "container version 5".to_string(),
            "meta.dat version 7".to_string(),
            "newer reader".to_string(),
        ] {
            assert!(err.contains(&needle), "{way}: the refusal does not name `{needle}`: {err}");
        }
    }
}

/// The control for the refusal: the same trace, re-encoded through the same
/// path with only the tags the reader knows, reads, and reads as the trace the
/// writer wrote.
#[test]
fn a_trace_with_known_value_event_tags_only_still_reads() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_trace(&dir, 4);
    let (records, _) = records_with_a_two_event_record(&ct);
    let control = rewrite_values(&ct, "known-tags.ct", &records);

    let original = read_every_way(&ct);
    for (way, (got, want)) in ["load_trace_events", "read_trace_from_split_streams", "read_trace_with_details"]
        .iter()
        .zip(read_every_way(&control).into_iter().zip(original))
    {
        let got = got.unwrap_or_else(|e| panic!("{way}: the known-tags control was refused: {e}"));
        let want = want.unwrap_or_else(|e| panic!("{way}: the writer's own trace was refused: {e}"));
        assert_eq!(got, want, "{way}: the re-encoded control reads differently from the writer's trace");
        assert!(got.contains("Value("), "{way}: the control carries no values: {got}");
    }
}
