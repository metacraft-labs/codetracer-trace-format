//! The whole-trace entry points return a recording as it was recorded: every
//! event, in order, with every field the recorder gave it.
//!
//! * A CBOR+Zstd trace (the 8-byte `HEADERV1` header, then each event as one
//!   CBOR item inside seekable Zstd frames) is read to the end of its stream
//!   and no further, by `cbor_zstd_reader::read_trace` and by the reader that
//!   `create_trace_reader` gives for the binary format. A reader that stopped
//!   early would show part of a recording as the whole of it; one that went on
//!   decoding past the last event would refuse a recording that is whole.
//! * A `.ct` container read through `create_trace_reader` gives each
//!   assignment back with the pass-by mode it was recorded with.
//! * `unknown_value_event_tag_refusal` is, word for word, the refusal every
//!   entry point of this reader gives a container whose `values.dat` carries a
//!   value event of a tag it does not know (`trace-events.md` §"Forward
//!   Compatibility and Self-Delimiting Events"), so that another reader over
//!   the same container refuses it in the same words.
//!
//! Every recording here is written by the shipped writers. The expected events
//! are the ones the same recording leaves in an in-memory writer, so the
//! comparison is with what the recorder said rather than with another reader.
//! The one malformed container is a real recording whose value stream is
//! re-encoded, by the writer's own encoder, with one unknown event added.

use std::fs::File;
use std::path::{Path, PathBuf};

use codetracer_ctfs::{CtfsReader, CtfsWriter};
use codetracer_trace_reader::split_stream_reader::{read_trace_from_split_streams, unknown_value_event_tag_refusal};
use codetracer_trace_reader::value_stream_reader::open_value_stream;
use codetracer_trace_reader::{TraceEventsFileFormat, cbor_zstd_reader, create_trace_reader};
use codetracer_trace_types::*;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::non_streaming_trace_writer::NonStreamingTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::{ValueRecordEntry, ValueStreamEvent, encode_value_stream};

/// A small recording with every kind of event a line-only recorder emits:
/// paths, types, functions, steps, values, a call and its return, and an I/O
/// event.
fn record(w: &mut dyn TraceWriter) {
    let src = Path::new("/src/whole.py");
    TraceWriter::start(w, src, Line(1));
    let int = TraceWriter::ensure_type_id(w, TypeKind::Int, "Int");
    let helper = TraceWriter::ensure_function_id(w, "helper", src, Line(20));
    for line in 2..=6 {
        TraceWriter::register_step(w, src, Line(line));
        TraceWriter::register_variable_with_full_value(w, "x", ValueRecord::Int { i: line * 10, type_id: int });
    }
    let arg = TraceWriter::arg(w, "n", ValueRecord::Int { i: 3, type_id: int });
    TraceWriter::register_call(w, helper, vec![arg]);
    TraceWriter::register_step(w, src, Line(21));
    TraceWriter::register_special_event(w, EventLogKind::Write, "stdout", "printed by helper");
    TraceWriter::register_return(w, ValueRecord::Int { i: 7, type_id: int });
    TraceWriter::register_step(w, src, Line(7));
}

/// A recording with one assignment of each pass-by mode; the step at line 2
/// carries two value events (a variable's value, then an assignment).
fn record_assignments(w: &mut dyn TraceWriter) {
    let src = Path::new("/src/assign.py");
    TraceWriter::start(w, src, Line(1));
    let int = TraceWriter::ensure_type_id(w, TypeKind::Int, "Int");
    TraceWriter::register_step(w, src, Line(2));
    TraceWriter::register_variable_with_full_value(w, "y", ValueRecord::Int { i: 3, type_id: int });
    let y = TraceWriter::simple_rvalue(w, "y");
    TraceWriter::assign(w, "x", y.clone(), PassBy::Value);
    TraceWriter::register_step(w, src, Line(3));
    TraceWriter::assign(w, "z", y, PassBy::Reference);
    TraceWriter::register_step(w, src, Line(4));
}

/// The events `recording` hands a writer, as an in-memory writer keeps them.
fn recorded_events(recording: fn(&mut dyn TraceWriter)) -> Vec<TraceLowLevelEvent> {
    let mut w = NonStreamingTraceWriter::new("whole", &[]);
    recording(&mut w);
    w.events
}

/// `recording`, written by the shipped CTFS writer into `dir`; the `.ct` path.
fn write_ctfs(dir: &Path, recording: fn(&mut dyn TraceWriter)) -> PathBuf {
    let base = dir.join("trace");
    let mut w = CtfsTraceWriter::new("whole", &[]);
    TraceWriter::begin_writing_trace_events(&mut w, &base).unwrap();
    recording(&mut w);
    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
    base.with_extension("ct")
}

#[test]
fn a_cbor_zstd_trace_reads_back_as_every_event_recorded_into_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.bin");
    let mut w = codetracer_trace_writer::create_trace_writer("whole", &[], codetracer_trace_writer::TraceEventsFileFormat::Binary);
    TraceWriter::begin_writing_trace_events(w.as_mut(), &path).unwrap();
    record(w.as_mut());
    TraceWriter::finish_writing_trace_events(w.as_mut()).unwrap();
    let want = format!("{:?}", recorded_events(record));
    for kind in ["Path(", "Type(", "Function(", "Call(", "Step(", "Value(", "Event(", "Return("] {
        assert!(want.contains(kind), "the fixture recording has no `{kind}` event: {want}");
    }

    let direct = cbor_zstd_reader::read_trace(&mut File::open(&path).unwrap()).unwrap_or_else(|e| panic!("read_trace refused a whole trace: {e}"));
    assert_eq!(format!("{direct:?}"), want, "cbor_zstd_reader::read_trace");

    let loaded = create_trace_reader(TraceEventsFileFormat::Binary)
        .load_trace_events(&path)
        .unwrap_or_else(|e| panic!("the binary-format reader refused a whole trace: {e}"));
    assert_eq!(format!("{loaded:?}"), want, "create_trace_reader(Binary)");
}

/// The `Assignment` events of `events`, as text.
fn assignments(events: &[TraceLowLevelEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            TraceLowLevelEvent::Assignment(a) => Some(format!("{a:?}")),
            _ => None,
        })
        .collect()
}

#[test]
fn an_assignment_reads_back_with_the_pass_by_mode_it_was_recorded_with() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_ctfs(dir.path(), record_assignments);
    let want = assignments(&recorded_events(record_assignments));
    assert_eq!(want.len(), 2, "{want:?}");
    assert!(want[0].contains("pass_by: Value") && want[1].contains("pass_by: Reference"), "{want:?}");

    let loaded = create_trace_reader(TraceEventsFileFormat::Ctfs).load_trace_events(&ct).unwrap();
    assert_eq!(assignments(&loaded), want);
}

/// A tag past every value-event tag the format defines (0–9), so the codec
/// frames the event as an unknown, length-prefixed one.
const UNKNOWN_TAG: u8 = 42;

/// Copy the container at `ct` to `name` beside it, with `values.dat` and
/// `values.idx` re-encoded from `records` by the writer's own value-stream
/// encoder. Every other member is copied byte for byte.
fn rewrite_values(ct: &Path, name: &str, records: &[ValueRecordEntry]) -> PathBuf {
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

#[test]
fn the_unknown_value_event_tag_refusal_is_the_one_every_entry_point_gives() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_ctfs(dir.path(), record_assignments);
    let mut records = open_value_stream(&ct).unwrap().unwrap().read_all().unwrap();
    let record = records
        .iter()
        .position(|r| r.events.len() >= 2)
        .expect("the fixture has a step with two value events");
    // Between the record's two known events, so the refusal has to name the
    // event's place within the record.
    let event = 1;
    records[record].events.insert(
        event,
        ValueStreamEvent::Unknown {
            tag: UNKNOWN_TAG,
            payload: vec![0xAA, 0xBB],
        },
    );
    let refused = rewrite_values(&ct, "unknown-tag.ct", &records);

    let words = unknown_value_event_tag_refusal(&mut CtfsReader::open(&refused).unwrap(), record as u64, event, UNKNOWN_TAG);
    let split = read_trace_from_split_streams(&mut CtfsReader::open(&refused).unwrap()).expect_err("a trace with an unknown value event was read");
    assert_eq!(words, split, "read_trace_from_split_streams");
    let loaded = create_trace_reader(TraceEventsFileFormat::Ctfs)
        .load_trace_events(&refused)
        .expect_err("a trace with an unknown value event was loaded")
        .to_string();
    assert_eq!(words, loaded, "create_trace_reader(Ctfs)");
}
