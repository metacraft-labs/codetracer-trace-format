//! The in-memory writer — what `create_trace_writer` returns for the `Json`
//! and `BinaryV0` formats, and what recorder unit tests inspect through
//! `events()` — must buffer exactly the records it is given: dense ids that
//! stay stable, one name event per minted id, typed values for streaming
//! encoder CBOR, and, for `Json` only, the buffered events written to the
//! events path. The `TraceWriter` defaults it inherits refuse what it cannot
//! store instead of reporting success.
//!
//! Pure Rust: nothing here reaches the Nim library.

use std::path::{Path, PathBuf};

use codetracer_trace_types::{
    CallRecord, EventLogKind, FullValueRecord, FunctionId, FunctionRecord, Line, PathId, RecordEvent, ReturnRecord, StepRecord, ThreadId,
    TraceLowLevelEvent, TypeId, TypeKind, ValueRecord, VariableId,
};
use codetracer_trace_writer_nim::non_streaming_trace_writer::NonStreamingTraceWriter;
use codetracer_trace_writer_nim::{create_trace_writer, SpanRecord, TraceEventsFileFormat, TraceWriter};

/// `TraceLowLevelEvent` has no `PartialEq`; its serde form is its identity.
fn json(events: &[TraceLowLevelEvent]) -> serde_json::Value {
    serde_json::to_value(events).expect("events serialise")
}

fn cbor(value: &ValueRecord) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(value, &mut bytes).expect("value serialises to CBOR");
    bytes
}

fn int(i: i64, type_id: usize) -> ValueRecord {
    ValueRecord::Int { i, type_id: TypeId(type_id) }
}

fn step(path_id: usize, line: i64) -> TraceLowLevelEvent {
    TraceLowLevelEvent::Step(StepRecord::new(PathId(path_id), Line(line)))
}

fn special_event(metadata: &str, content: &str) -> TraceLowLevelEvent {
    TraceLowLevelEvent::Event(RecordEvent {
        kind: EventLogKind::Write,
        metadata: metadata.to_string(),
        content: content.to_string(),
    })
}

/// Writes one event to a fresh writer of `format`, opening the events stream
/// at `<dir>/trace.json`, and returns that path.
fn write_one_event(dir: &Path, format: TraceEventsFileFormat, finish: bool) -> (Box<dyn TraceWriter>, PathBuf) {
    let events_path = dir.join("trace.json");
    let mut writer = create_trace_writer("program", &[], format);
    writer.begin_writing_trace_events(&events_path).expect("begin events");
    writer.register_special_event(EventLogKind::Write, "stdout", "hello");
    if finish {
        writer.finish_writing_trace_events().expect("finish events");
    }
    (writer, events_path)
}

#[test]
fn json_traces_are_written_to_the_events_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (writer, events_path) = write_one_event(dir.path(), TraceEventsFileFormat::Json, true);

    let text = std::fs::read_to_string(&events_path).expect("the Json format writes the events file");
    let on_disk: serde_json::Value = serde_json::from_str(&text).expect("the events file is JSON");
    assert_eq!(on_disk, json(writer.events()));
    assert_eq!(on_disk, json(&[special_event("stdout", "hello")]));
}

#[test]
fn closing_a_json_writer_writes_the_events_without_finish() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut writer, events_path) = write_one_event(dir.path(), TraceEventsFileFormat::Json, false);
    assert!(!events_path.exists(), "nothing is written before finish or close");

    writer.close().expect("close");

    let text = std::fs::read_to_string(&events_path).expect("close writes the events file");
    let on_disk: serde_json::Value = serde_json::from_str(&text).expect("the events file is JSON");
    assert_eq!(on_disk, json(&[special_event("stdout", "hello")]));
}

#[test]
fn binary_v0_keeps_its_events_in_memory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut writer, events_path) = write_one_event(dir.path(), TraceEventsFileFormat::BinaryV0, true);
    writer.close().expect("close");

    assert_eq!(json(writer.events()), json(&[special_event("stdout", "hello")]));
    assert!(!events_path.exists(), "BinaryV0 has no on-disk contract: {}", events_path.display());
    assert_eq!(
        std::fs::read_dir(dir.path()).expect("read dir").count(),
        0,
        "nothing is written for BinaryV0"
    );
}

#[test]
fn start_registers_and_calls_the_toplevel_function() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let main = Path::new("/src/main.rb");
    writer.start(main, Line(3));

    assert_eq!(
        json(writer.events()),
        json(&[
            TraceLowLevelEvent::Path(main.to_path_buf()),
            TraceLowLevelEvent::Function(FunctionRecord {
                path_id: PathId(0),
                line: Line(3),
                name: "<toplevel>".to_string(),
            }),
            TraceLowLevelEvent::Call(CallRecord {
                function_id: FunctionId(0),
                args: vec![],
            }),
        ])
    );
    // A second function is the next id and names its own path.
    let helper = Path::new("/src/helper.rb");
    assert_eq!(writer.ensure_function_id("helper", helper, Line(9)), FunctionId(1));
    assert_eq!(writer.ensure_function_id("<toplevel>", main, Line(3)), FunctionId(0));
    assert_eq!(
        json(&writer.events()[3..]),
        json(&[
            TraceLowLevelEvent::Path(helper.to_path_buf()),
            TraceLowLevelEvent::Function(FunctionRecord {
                path_id: PathId(1),
                line: Line(9),
                name: "helper".to_string(),
            }),
        ])
    );
}

#[test]
fn path_ids_are_dense_and_stable() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let (a, b) = (Path::new("/src/a.py"), Path::new("/src/b.py"));

    assert_eq!(writer.ensure_path_id(a), PathId(0));
    assert_eq!(writer.ensure_path_id(b), PathId(1));
    assert_eq!(writer.ensure_path_id(a), PathId(0));
    assert_eq!(writer.ensure_path_id(b), PathId(1));
    assert_eq!(
        json(writer.events()),
        json(&[TraceLowLevelEvent::Path(a.to_path_buf()), TraceLowLevelEvent::Path(b.to_path_buf()),]),
        "each path is announced once"
    );
}

#[test]
fn steps_name_the_path_they_happen_in() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let (a, b) = (Path::new("/src/a.py"), Path::new("/src/b.py"));
    writer.register_step(a, Line(1));
    writer.register_step(b, Line(2));
    writer.register_step(a, Line(3));

    let steps: Vec<_> = writer
        .events()
        .iter()
        .filter(|e| matches!(e, TraceLowLevelEvent::Step(_)))
        .cloned()
        .collect();
    assert_eq!(json(&steps), json(&[step(0, 1), step(1, 2), step(0, 3)]));
}

#[test]
fn type_ids_tell_kinds_apart() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let int_id = writer.ensure_type_id(TypeKind::Int, "Value");
    let string_id = writer.ensure_type_id(TypeKind::String, "Value");

    assert_ne!(int_id, string_id, "the same language name under two kinds is two types");
    assert_eq!(writer.ensure_type_id(TypeKind::Int, "Value"), int_id);
    assert_eq!(writer.ensure_type_id(TypeKind::String, "Value"), string_id);
}

#[test]
fn variable_names_are_announced_once_per_id() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    assert_eq!(writer.ensure_variable_id("a"), VariableId(0));
    assert_eq!(writer.ensure_variable_id("a"), VariableId(0));
    writer.register_variable_name("b");
    assert_eq!(writer.ensure_variable_id("b"), VariableId(1));

    assert_eq!(
        json(writer.events()),
        json(&[
            TraceLowLevelEvent::VariableName("a".to_string()),
            TraceLowLevelEvent::VariableName("b".to_string()),
        ])
    );
}

#[test]
fn call_arguments_carry_their_variables_id() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let x = writer.arg("x", int(1, 7));
    let y = writer.arg("y", int(2, 7));
    let x_again = writer.arg("x", int(3, 7));

    assert_eq!(
        (x.variable_id, y.variable_id, x_again.variable_id),
        (VariableId(0), VariableId(1), VariableId(0))
    );
    assert_eq!(y.value, int(2, 7));
}

#[test]
fn streaming_encoder_payloads_are_buffered_as_typed_values() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let text = ValueRecord::String {
        text: "hi".to_string(),
        type_id: TypeId(4),
    };
    writer.register_variable_cbor("count", &cbor(&int(42, 3)));
    writer.register_return_cbor(&cbor(&text));

    assert_eq!(
        json(writer.events()),
        json(&[
            TraceLowLevelEvent::VariableName("count".to_string()),
            TraceLowLevelEvent::Value(FullValueRecord {
                variable_id: VariableId(0),
                value: int(42, 3),
            }),
            TraceLowLevelEvent::Return(ReturnRecord { return_value: text }),
        ])
    );
}

#[test]
fn full_values_are_buffered_under_their_variable() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    writer.register_full_value(VariableId(5), int(-1, 2));

    assert_eq!(
        json(writer.events()),
        json(&[TraceLowLevelEvent::Value(FullValueRecord {
            variable_id: VariableId(5),
            value: int(-1, 2),
        })])
    );
}

#[test]
fn special_events_keep_metadata_and_content_apart() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    writer.register_special_event(EventLogKind::WriteFile, "/tmp/out.txt", "payload");

    assert_eq!(
        json(writer.events()),
        json(&[TraceLowLevelEvent::Event(RecordEvent {
            kind: EventLogKind::WriteFile,
            metadata: "/tmp/out.txt".to_string(),
            content: "payload".to_string(),
        })])
    );
}

#[test]
fn drop_last_step_removes_only_the_most_recent_step() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let a = Path::new("/src/a.py");
    writer.register_step(a, Line(1));
    writer.register_step(a, Line(2));
    writer.register_special_event(EventLogKind::Write, "stdout", "after the steps");

    writer.drop_last_step();

    assert_eq!(
        json(writer.events()),
        json(&[
            TraceLowLevelEvent::Path(a.to_path_buf()),
            step(0, 1),
            special_event("stdout", "after the steps"),
        ])
    );
}

#[test]
fn appended_events_are_moved_into_the_writer() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let mut batch = vec![step(0, 1), special_event("stdout", "x")];

    writer.append_events(&mut batch);

    assert!(batch.is_empty(), "append_events drains its input, as Vec::append does");
    assert_eq!(json(writer.events()), json(&[step(0, 1), special_event("stdout", "x")]));
}

#[test]
fn registering_a_path_announces_it_and_line_lengths_return_its_id() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    let (a, b) = (Path::new("/src/a.py"), Path::new("/src/b.py"));
    writer.register_path(a);
    assert_eq!(json(writer.events()), json(&[TraceLowLevelEvent::Path(a.to_path_buf())]));

    assert_eq!(writer.ensure_path_id(a), PathId(0));
    let b_id = writer.register_path_with_line_lengths(b, &[10, 4]).expect("the default keeps the path");
    assert_eq!(b_id, PathId(1));
    assert_eq!(b_id, writer.ensure_path_id(b), "the returned id is the path's id");
}

#[test]
fn thread_events_are_buffered_as_given() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);
    writer.register_thread_start(7);
    writer.register_thread_switch(8);
    writer.register_thread_exit(7);

    assert_eq!(
        json(writer.events()),
        json(&[
            TraceLowLevelEvent::ThreadStart(ThreadId(7)),
            TraceLowLevelEvent::ThreadSwitch(ThreadId(8)),
            TraceLowLevelEvent::ThreadExit(ThreadId(7)),
        ])
    );
}

#[test]
fn records_the_in_memory_writer_cannot_store_are_refused() {
    let mut writer = NonStreamingTraceWriter::new("program", &[]);

    let span = writer.register_span(&SpanRecord {
        span_id: 1,
        label: "GET /".to_string(),
        ..SpanRecord::default()
    });
    assert!(span.is_err(), "a span this writer cannot store must not be reported as recorded");
    assert!(
        writer.ensure_marker_id("http").is_err(),
        "a marker id this writer cannot intern must not be invented"
    );
    let entry = writer.mark_current_call_as_entry().expect_err("entry identity is not supported");
    assert!(entry.to_string().contains("entry.dat"), "{entry}");
    assert_eq!(
        writer.next_step_index(),
        0,
        "a writer that records no exec stream has no step to point at"
    );
    assert!(writer.events().is_empty());
}
