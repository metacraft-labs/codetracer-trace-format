//! What the CTFS writer promises about the records a recorder writes beside
//! ordinary steps, and about when `meta.dat` is fixed. Each promise is
//! asserted on a container read back through the real readers.
//!
//! 1. **`meta.dat` is committed by the first record, not by an interning
//!    registration** (`ctfs-container.md` §6, "Durability", rule 1, and
//!    "Block placement", rule 4: `meta.dat` "is created and written at the
//!    recording's first record (anything other than an interning
//!    registration)"; the doc of `is_record` in `ctfs_writer.rs`). Interning a
//!    path, a type, a function or a variable name leaves the workdir, the
//!    recording id and the declarations open. The first record, even one that
//!    interns nothing, fixes them, and a later change is refused, failing the
//!    recording (`CtfsTraceWriter::set_recording_id`, `set_workdir`,
//!    `declare_source_reload`). Pinning the committed recording id again is
//!    not a change.
//! 2. **Exceptions.** A `Raise` or a `Catch` is an exec record that is not a
//!    step: record N of `steps.dat` owns record N of `values.dat`, empty for
//!    these, and `calls.dat` and `events.dat` are expressed in the same
//!    exec-record index, which every such record advances (`trace-events.md`
//!    §"Execution Stream"; `CtfsTraceWriter::register_raise`). A call that
//!    exits by `register_return_exception` carries the exception as its
//!    `raised_exception` and the VoidReturn marker as its `return_value`
//!    (`trace-events.md` §"Call Stream").
//! 3. **Correlation markers** (`internal-files.md` §"Correlation Index
//!    (`corrmark.ns`)"). A boundary label is interned once: the same label is
//!    the same id, and `markers.dat` lists each label once, in id order. A
//!    boundary crossing also writes an `events.dat` record whose JSON metadata
//!    names its direction, `recv` for `recv` or `receive` and `send` for
//!    anything else, as the `corrmark.ns` entry's exit flag does
//!    (§"The event a boundary marker writes"). A span-coverage entry carries
//!    the wall-clock and the monotonic time it was given, each in its own
//!    field.
//! 4. **A type is interned by its kind and its name**: a name shared by two
//!    kinds is two types, and `types.dat` records each kind (the doc of
//!    `CtfsTraceWriter::ensure_raw_type_id`; `internal-files.md` §"Interning
//!    Tables": a `types.dat` record is `kind`, then `lang_type`).
//!
//! No mocks: every container is written in memory by the production writer
//! and read back through the production CTFS and stream readers.

use std::path::Path;

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::call_stream_reader::CallStreamReader;
use codetracer_trace_reader::correlation_reader::{MARKER_KIND_BOUNDARY, MARKER_KIND_SPAN, marker_labels, open_correlation_index};
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_reader::io_event_stream_reader::IoEventStreamReader;
use codetracer_trace_reader::split_stream_reader::read_trace_with_details;
use codetracer_trace_reader::step_stream_reader::StepStreamReader;
use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
use codetracer_trace_types::{EventLogKind, Line, NONE_TYPE_ID, TraceLowLevelEvent, TypeKind, ValueRecord};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::call_stream::VOID_RETURN_MARKER;
use codetracer_trace_writer::corrmark::MARKER_FLAG_EXIT;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::meta_dat::{FLAG_EXT_HAS_SOURCE_RELOAD, MetaDat, decode_meta_dat};
use codetracer_trace_writer::trace_writer::TraceWriter;

const SRC: &str = "/src/app.py";
const WORKDIR: &str = "/work/app";
const RECORDING_ID: &str = "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb";
const OTHER_RECORDING_ID: &str = "01949fcc-7d92-7e9c-aaaa-cccccccccccc";

/// An in-memory writer whose trace has begun.
fn begun(name: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new_in_memory(name, &[]);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(name)).expect("begin");
    w
}

/// A column-aware in-memory writer whose trace has begun, with `SRC`
/// registered under the conventional table.
fn begun_column_aware(name: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new_in_memory(name, &[]);
    w.enable_column_aware_steps();
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(name)).expect("begin");
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(SRC), &[]).expect("register the path");
    w
}

/// Finish `w`: how the recording ended, and the container it left. An
/// in-memory writer finalizes its container even when a refused operation
/// fails the recording, so what was committed can be inspected either way.
fn finish(mut w: CtfsTraceWriter) -> (Result<(), String>, CtfsReader) {
    let result = TraceWriter::finish_writing_trace_events(&mut w).map_err(|e| e.to_string());
    let bytes = w.take_container_bytes().expect("an in-memory writer yields its container");
    (result, CtfsReader::from_bytes(bytes).expect("the container opens"))
}

fn meta(r: &mut CtfsReader) -> MetaDat {
    decode_meta_dat(&r.read_file("meta.dat").expect("meta.dat is written")).expect("meta.dat decodes")
}

/// Assert that `meta.dat` has not been written yet: a declaration it carries
/// is still accepted.
fn assert_meta_dat_still_open(w: &mut CtfsTraceWriter, after: &str) {
    assert_eq!(
        w.declare_source_reload(),
        Ok(()),
        "{after} is an interning registration, not a record: meta.dat must not be written yet"
    );
}

#[test]
fn interning_registrations_leave_meta_dat_open_until_the_first_record() {
    let mut w = begun("interned-first");
    let src = Path::new(SRC);
    AbstractTraceWriter::ensure_path_id(&mut w, src);
    assert_meta_dat_still_open(&mut w, "interning a path");
    AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Int, "int");
    assert_meta_dat_still_open(&mut w, "interning a type");
    AbstractTraceWriter::ensure_function_id(&mut w, "main", src, Line(1));
    assert_meta_dat_still_open(&mut w, "interning a function");
    AbstractTraceWriter::ensure_variable_id(&mut w, "x");
    assert_meta_dat_still_open(&mut w, "interning a variable name");
    AbstractTraceWriter::add_event(&mut w, TraceLowLevelEvent::Variable("y".to_string()));
    assert_meta_dat_still_open(&mut w, "interning a variable name through the legacy event");

    // Still before the first record: what meta.dat carries may change.
    AbstractTraceWriter::set_workdir(&mut w, Path::new(WORKDIR));
    w.set_recording_id(RECORDING_ID);
    AbstractTraceWriter::register_step(&mut w, src, Line(1));
    assert!(w.declare_source_reload().is_err(), "the step was the first record, and wrote meta.dat");

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()), "nothing was refused");
    let meta = meta(&mut r);
    assert_eq!(meta.workdir, WORKDIR, "set after the interning registrations, before the first record");
    assert_eq!(meta.recording_id, RECORDING_ID);
    assert_eq!(meta.ext_flags, FLAG_EXT_HAS_SOURCE_RELOAD, "declared before the first record");
}

#[test]
fn the_first_record_commits_meta_dat_even_when_it_interns_nothing() {
    let mut w = begun("event-first");
    AbstractTraceWriter::set_workdir(&mut w, Path::new(WORKDIR));
    // An I/O event is a record and interns nothing.
    AbstractTraceWriter::register_special_event(&mut w, EventLogKind::Write, "stdout", "hello\n");
    assert!(
        w.declare_source_reload().is_err(),
        "the I/O event was the first record: meta.dat is written and its declarations are fixed"
    );
    AbstractTraceWriter::set_workdir(&mut w, Path::new("/elsewhere"));

    let (result, mut r) = finish(w);
    let err = result.expect_err("a workdir change after the first record fails the recording");
    assert!(err.contains("workdir"), "{err}");
    assert_eq!(meta(&mut r).workdir, WORKDIR, "meta.dat keeps what the first record committed");
}

#[test]
fn pinning_the_committed_recording_id_again_is_not_a_change() {
    let mut w = begun("same-id");
    w.set_recording_id(RECORDING_ID);
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1));
    w.set_recording_id(RECORDING_ID);
    assert!(w.refusals().is_empty(), "the id meta.dat carries is not a change: {:?}", w.refusals());

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    assert_eq!(meta(&mut r).recording_id, RECORDING_ID);
}

#[test]
fn a_different_recording_id_after_the_first_record_is_refused_and_fails_the_recording() {
    let mut w = begun("changed-id");
    w.set_recording_id(RECORDING_ID);
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1));
    w.set_recording_id(OTHER_RECORDING_ID);
    assert_eq!(w.refusals().len(), 1, "the change is refused: {:?}", w.refusals());

    let (result, mut r) = finish(w);
    let err = result.expect_err("a refused set_recording_id fails the recording");
    assert!(err.contains("recording id"), "{err}");
    assert_eq!(meta(&mut r).recording_id, RECORDING_ID, "meta.dat keeps the id it was committed with");
}

/// Both writer modes write `Raise` and `Catch`, so both are checked.
#[test]
fn a_raise_and_a_catch_each_own_an_empty_value_record_and_advance_the_exec_record_index() {
    for column_aware in [false, true] {
        let label = if column_aware { "column-aware" } else { "line-only" };
        let mut w = if column_aware { begun_column_aware(label) } else { begun(label) };
        let src = Path::new(SRC);
        let int = AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Int, "int");
        let handler = AbstractTraceWriter::ensure_function_id(&mut w, "handler", src, Line(5));
        AbstractTraceWriter::register_step(&mut w, src, Line(1)); // exec record 0
        AbstractTraceWriter::register_variable_with_full_value(&mut w, "x", ValueRecord::Int { i: 1, type_id: int });
        w.register_raise(7, b"boom").expect("raise"); // exec record 1
        w.register_catch(7).expect("catch"); // exec record 2
        assert_eq!(
            w.exec_record_count(),
            3,
            "{label}: the step, the raise and the catch are three exec records"
        );
        AbstractTraceWriter::register_special_event(&mut w, EventLogKind::Write, "stdout", "caught\n");
        AbstractTraceWriter::register_call(&mut w, handler, vec![]);
        AbstractTraceWriter::register_step(&mut w, src, Line(5)); // exec record 3
        AbstractTraceWriter::register_return(&mut w, ValueRecord::None { type_id: NONE_TYPE_ID });

        let (result, mut r) = finish(w);
        assert_eq!(result, Ok(()), "{label}");
        assert_eq!(
            StepStreamReader::open(&mut r).unwrap().expect("steps.dat").count(),
            4,
            "{label}: steps.dat"
        );
        let values = ValueStreamReader::open(&mut r).unwrap().expect("values.dat").read_all().unwrap();
        let empty: Vec<bool> = values.iter().map(|v| v.events.is_empty()).collect();
        assert_eq!(
            empty,
            vec![false, true, true, true],
            "{label}: one value record per exec record; the raise and the catch own an empty one"
        );
        let io = IoEventStreamReader::open(&mut r).unwrap().expect("events.dat").read_all().unwrap();
        assert_eq!(
            io.iter().map(|e| e.step_id).collect::<Vec<_>>(),
            vec![2],
            "{label}: the I/O event belongs to the catch, the last exec record before it"
        );
        let calls = CallStreamReader::open(&mut r).unwrap().expect("calls.dat").read_all().unwrap();
        assert_eq!(
            calls.iter().map(|c| (c.first_step_id, c.last_step_id)).collect::<Vec<_>>(),
            vec![(3, 3)],
            "{label}: the call's steps are counted past the raise and the catch"
        );
    }
}

#[test]
fn a_call_that_exits_by_an_exception_carries_it_and_returns_nothing() {
    let mut w = begun("raised");
    let src = Path::new(SRC);
    AbstractTraceWriter::start(&mut w, src, Line(1)); // call 0, `<toplevel>`
    let error = AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Error, "ZeroDivisionError");
    let exception = ValueRecord::Error {
        msg: "division by zero".to_string(),
        type_id: error,
    };
    let divide = AbstractTraceWriter::ensure_function_id(&mut w, "divide", src, Line(10));
    AbstractTraceWriter::register_call(&mut w, divide, vec![]); // call 1
    AbstractTraceWriter::register_step(&mut w, src, Line(11));
    w.register_return_exception(&exception).expect("a call is open");
    AbstractTraceWriter::register_step(&mut w, src, Line(2));

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    let records = CallStreamReader::open(&mut r).unwrap().expect("calls.dat").read_all().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].return_value, vec![VOID_RETURN_MARKER], "a call that raised returned nothing");
    let trace = read_trace_with_details(&mut r).expect("split-stream read");
    let raised: Vec<(u64, Option<ValueRecord>)> = trace.details.calls.iter().map(|c| (c.call_key, c.raised_exception.clone())).collect();
    assert_eq!(
        raised,
        vec![(0, None), (1, Some(exception))],
        "the call record of `divide` carries its exception; `<toplevel>` returned normally"
    );
}

#[test]
fn a_marker_label_is_interned_once_and_keeps_its_id() {
    let mut w = begun("labels");
    let http = w.ensure_marker_id("http").expect("intern http");
    let db = w.ensure_marker_id("db").expect("intern db");
    assert_eq!((http, db), (0, 1), "a new label takes the next id");
    assert_eq!(w.ensure_marker_id("http"), Ok(http), "the same label is the same id");
    assert_eq!(w.ensure_marker_id("db"), Ok(db), "the same label is the same id");
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1));

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    assert_eq!(
        marker_labels(&mut r),
        Ok(Some(vec![b"http".to_vec(), b"db".to_vec()])),
        "markers.dat lists each label once, in id order"
    );
}

#[test]
fn a_boundary_marker_event_names_the_direction_its_index_entry_flags() {
    let mut w = begun("directions");
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1)); // exec record 0
    let declared = [("send", "req-1"), ("recv", "req-2"), ("receive", "req-3"), ("publish", "req-4")];
    for (direction, key) in declared {
        w.register_correlation_marker(direction, "http", key, "", "", "", "", None)
            .unwrap_or_else(|e| panic!("{direction}: {e}"));
    }

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    let events = IoEventStreamReader::open(&mut r).unwrap().expect("events.dat").read_all().unwrap();
    let metadata: Vec<String> = events.iter().map(|e| String::from_utf8(e.metadata.clone()).unwrap()).collect();
    assert_eq!(
        metadata,
        vec![
            r#"{"marker_id":0,"boundary_id":"http","direction":"send","key_text":"key","key_value":"req-1"}"#,
            r#"{"marker_id":0,"boundary_id":"http","direction":"recv","key_text":"key","key_value":"req-2"}"#,
            r#"{"marker_id":0,"boundary_id":"http","direction":"recv","key_text":"key","key_value":"req-3"}"#,
            r#"{"marker_id":0,"boundary_id":"http","direction":"send","key_text":"key","key_value":"req-4"}"#,
        ],
        "`recv` and `receive` are the receiving side, anything else the sending side"
    );
    assert!(
        events.iter().all(|e| e.kind == 0 && e.step_id == 0 && e.content.is_empty()),
        "kind 0, the marker's step, empty content: {events:?}"
    );

    let index = open_correlation_index(&mut r).unwrap().expect("corrmark.ns");
    for (direction, key) in declared {
        let entries = index.lookup_boundary(0, key.as_bytes()).unwrap();
        let receiving = direction == "recv" || direction == "receive";
        assert_eq!(entries.len(), 1, "{direction} {key}: {entries:?}");
        assert_eq!(entries[0].kind, MARKER_KIND_BOUNDARY);
        assert_eq!(
            entries[0].flags & MARKER_FLAG_EXIT != 0,
            receiving,
            "{direction} {key}: the entry's exit flag agrees with the event's direction"
        );
    }
}

#[test]
fn a_span_coverage_entry_carries_each_time_in_its_own_field() {
    let mut w = begun("span-coverage");
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1));
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(2)); // exec record 1
    let trace_id: [u8; 16] = std::array::from_fn(|i| 0x10 + i as u8);
    let span_id: [u8; 8] = std::array::from_fn(|i| 0xa0 + i as u8);
    const WALL_TIME_UNIX_NS: u64 = 1_765_000_000_123_456_789;
    const MONOTONIC_TIME_NS: u64 = 987_654_321;
    w.register_span_coverage(&trace_id, &span_id, WALL_TIME_UNIX_NS, MONOTONIC_TIME_NS, 3, true, None)
        .expect("span coverage");

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    let index = open_correlation_index(&mut r).unwrap().expect("corrmark.ns");
    let entries = index.lookup_span(&trace_id, &span_id).unwrap();
    assert_eq!(entries.len(), 1, "{entries:?}");
    let entry = entries[0];
    assert_eq!(
        (entry.wall_time_unix_ns, entry.monotonic_time_ns),
        (WALL_TIME_UNIX_NS, MONOTONIC_TIME_NS),
        "each time in its own field"
    );
    assert_eq!(
        (entry.kind, entry.geid, entry.thread_id, entry.flags),
        (MARKER_KIND_SPAN, 1, 3, MARKER_FLAG_EXIT),
        "a kind-0 entry at the last exec record, on its thread, on the exit side"
    );
}

#[test]
fn a_type_name_shared_by_two_kinds_is_two_types() {
    let mut w = begun("types");
    let int = AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Int, "Value");
    let record = AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Struct, "Value");
    assert_ne!(int, record, "one name, two kinds: two types");
    assert_eq!(
        AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Int, "Value"),
        int,
        "the same kind and name is the same type"
    );
    assert_eq!(AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Struct, "Value"), record);
    AbstractTraceWriter::register_step(&mut w, Path::new(SRC), Line(1));

    let (result, mut r) = finish(w);
    assert_eq!(result, Ok(()));
    let tables = InterningTablesReader::open(&mut r).unwrap().expect("interning tables");
    assert_eq!(tables.type_count(), 2, "types.dat holds both types");
    let recorded = |id: codetracer_trace_types::TypeId| {
        let t = tables.type_record(id.0 as u64).unwrap();
        (t.type_kind(), String::from_utf8(t.lang_type).unwrap())
    };
    assert_eq!(recorded(int), (Some(TypeKind::Int), "Value".to_string()));
    assert_eq!(recorded(record), (Some(TypeKind::Struct), "Value".to_string()));
}
