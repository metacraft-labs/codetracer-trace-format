//! `NimTraceWriter::add_event` routes every `TraceLowLevelEvent` to the entry
//! point that persists it, resolving path and variable ids against the
//! `Path` / `VariableName` events the same recorder emitted, and a record the
//! writer could not persist is counted, announced once and summarised once,
//! never dropped silently. Records the writer did persist are not counted.
//!
//! No mocks: the production Nim writer and reader through their C ABI. The
//! announcements go to stderr, so the tests that read them run this test
//! binary again as a child process and read its stderr; the child is the
//! `child_scenario` test, which does nothing unless asked to.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::{
    CallRecord, EventLogKind, FullValueRecord, FunctionRecord, Line, PassBy, PathId, Place, RValue, RecordEvent, ReturnRecord, StepRecord,
    TraceLowLevelEvent, TypeId, TypeKind, ValueRecord, VariableCellRecord, VariableId,
};
use codetracer_trace_writer_nim::{decode_cbor_value_record, NimTraceReaderHandle, NimTraceWriter, TraceEventsFileFormat, STRICT_ENV};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn writer(program: &str) -> NimTraceWriter {
    let mut writer = NimTraceWriter::new(program, &[], TraceEventsFileFormat::Ctfs);
    writer.set_strict(false);
    writer.begin_in_memory().expect("begin_in_memory");
    writer
}

fn read_back(mut writer: NimTraceWriter) -> NimTraceReaderHandle {
    writer.close().expect("close");
    assert_eq!(writer.discarded_record_total(), 0, "{:?}", writer.discarded_record_counts());
    let bytes = writer.container_bytes().expect("an in-memory writer has its container after close");
    NimTraceReaderHandle::from_bytes(&bytes).expect("the container opens")
}

fn int(i: i64, type_id: TypeId) -> ValueRecord {
    ValueRecord::Int { i, type_id }
}

fn step_at(reader: &NimTraceReaderHandle, line: u64) -> u64 {
    let found: Vec<u64> = (0..reader.step_count())
        .filter(|&n| reader.step_location(n).map(|(_, l)| l == line).unwrap_or(false))
        .collect();
    assert_eq!(found.len(), 1, "steps at line {line}: {found:?}");
    found[0]
}

fn path_of_step(reader: &NimTraceReaderHandle, n: u64) -> String {
    let (path_id, _line) = reader.step_location(n).expect("step_location");
    reader.path(path_id).expect("path")
}

fn values_on(reader: &NimTraceReaderHandle, n: u64) -> Vec<(String, ValueRecord)> {
    (0..reader.step_value_count(n))
        .map(|i| {
            let (varname_id, _type_id, data) = reader.step_value(n, i).expect("step_value");
            (reader.varname(varname_id).expect("varname"), decode_cbor_value_record(&data))
        })
        .collect()
}

fn bytes_of(json: &serde_json::Value) -> Vec<u8> {
    json.as_array()
        .expect("a byte array")
        .iter()
        .map(|b| u8::try_from(b.as_u64().expect("a byte")).expect("a byte"))
        .collect()
}

#[test]
fn add_event_resolves_ids_against_the_recorders_own_tables() {
    let _guard = nim_lock();
    let mut w = writer("dispatch");
    let main = PathBuf::from("/src/main.py");
    let lib = PathBuf::from("/src/lib.py");
    w.start(&main, Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    // The recorder's own tables: path 0 is main, path 1 is lib; variable 0 is
    // `x`, variable 1 is `legacy` (announced through the legacy alias).
    w.add_event(TraceLowLevelEvent::Path(main.clone()));
    w.add_event(TraceLowLevelEvent::Path(lib.clone()));
    w.add_event(TraceLowLevelEvent::VariableName("x".to_string()));
    w.add_event(TraceLowLevelEvent::Variable("legacy".to_string()));
    w.add_event(TraceLowLevelEvent::Function(FunctionRecord {
        path_id: PathId(1),
        line: Line(30),
        name: "g".to_string(),
    }));
    let g = w.ensure_function_id("g", &lib, Line(30));
    w.add_event(TraceLowLevelEvent::Step(StepRecord::new(PathId(1), Line(5))));
    w.add_event(TraceLowLevelEvent::Value(FullValueRecord {
        variable_id: VariableId(0),
        value: int(1, int_t),
    }));
    w.add_event(TraceLowLevelEvent::Value(FullValueRecord {
        variable_id: VariableId(1),
        value: int(2, int_t),
    }));
    w.add_event(TraceLowLevelEvent::Call(CallRecord {
        function_id: g,
        args: vec![FullValueRecord {
            variable_id: VariableId(0),
            value: int(3, int_t),
        }],
    }));
    w.add_event(TraceLowLevelEvent::Step(StepRecord::new(PathId(1), Line(31))));
    w.add_event(TraceLowLevelEvent::Return(ReturnRecord { return_value: int(4, int_t) }));
    w.add_event(TraceLowLevelEvent::Event(RecordEvent {
        kind: EventLogKind::Write,
        metadata: String::new(),
        content: "out".to_string(),
    }));
    // A path id the recorder never announced still lands, under a placeholder.
    w.add_event(TraceLowLevelEvent::Step(StepRecord::new(PathId(9), Line(6))));

    let r = read_back(w);
    let at_5 = step_at(&r, 5);
    assert_eq!(path_of_step(&r, at_5), "/src/lib.py");
    assert_eq!(
        values_on(&r, at_5),
        vec![("x".to_string(), int(1, int_t)), ("legacy".to_string(), int(2, int_t))]
    );
    assert_eq!(r.call_arg_count(1), 1);
    let (arg_name, arg_value) = r.call_arg(1, 0).expect("call_arg");
    assert_eq!(r.varname(arg_name).expect("varname"), "x");
    assert_eq!(decode_cbor_value_record(&arg_value), int(3, int_t));
    let call: serde_json::Value = serde_json::from_str(&r.call_json(1).expect("call_json")).expect("call JSON");
    assert_eq!(r.function(call["function_id"].as_u64().expect("function_id")).expect("function"), "g");
    assert_eq!(decode_cbor_value_record(&bytes_of(&call["return_value"])), int(4, int_t), "{call}");
    assert_eq!(r.event_count(), 1);
    assert_eq!(r.event_fields(0).expect("event_fields").2, b"out");
    assert_eq!(path_of_step(&r, step_at(&r, 6)), "<path_9>");
}

#[test]
fn append_events_drains_the_batch_into_the_trace() {
    let _guard = nim_lock();
    let mut w = writer("append");
    let main = Path::new("/src/main.py");
    w.start(main, Line(1));
    w.register_step(main, Line(2));
    let mut batch = vec![TraceLowLevelEvent::Event(RecordEvent {
        kind: EventLogKind::Write,
        metadata: String::new(),
        content: "batched".to_string(),
    })];

    w.append_events(&mut batch);

    assert!(batch.is_empty(), "the batch is drained so it can be reused");
    let r = read_back(w);
    assert_eq!(r.event_count(), 1);
    assert_eq!(r.event_fields(0).expect("event_fields").2, b"batched");
}

#[test]
fn place_model_drop_and_assignment_records_are_not_counted_when_accepted() {
    let _guard = nim_lock();
    let mut w = writer("accepted");
    let main = Path::new("/src/main.py");
    w.start(main, Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    w.register_step(main, Line(2));
    w.register_variable("cell", Place(1));
    w.bind_variable("x", Place(2));
    w.register_cell_value(Place(1), int(1, int_t));
    w.register_compound_value(
        Place(3),
        ValueRecord::Tuple {
            elements: vec![int(2, int_t)],
            type_id: TypeId(0),
        },
    );
    w.assign_cell(Place(1), int(3, int_t));
    w.assign_compound_item(Place(3), 0, Place(1));
    w.assign("x", RValue::Simple(VariableId(0)), PassBy::Reference);
    w.drop_variable("x");
    w.drop_variables(&["cell".to_string()]);
    w.register_step(main, Line(3));

    let r = read_back(w);
    assert_eq!(r.logical_step_count(), 3, "the step `start` records and the two after it");
}

#[test]
fn records_a_writer_that_has_not_begun_refuses_are_counted_by_kind() {
    let _guard = nim_lock();
    // Without `begin_writing_trace_events` / `begin_in_memory` the writer is
    // not ready, so the Nim side refuses each of these records.
    let mut w = NimTraceWriter::new("not_begun", &[], TraceEventsFileFormat::Ctfs);
    w.set_strict(false);
    w.register_cell_value(Place(1), int(1, TypeId(0)));
    w.bind_variable("x", Place(2));
    w.add_event(TraceLowLevelEvent::VariableCell(VariableCellRecord {
        variable_id: VariableId(0),
        place: Place(1),
    }));
    w.add_event(TraceLowLevelEvent::DropVariable(VariableId(0)));
    w.add_event(TraceLowLevelEvent::DropVariables(vec![VariableId(0)]));
    w.add_event(TraceLowLevelEvent::DropLastStep);

    let expected: BTreeMap<&'static str, u64> = [
        ("bind_variable", 1),
        ("drop_last_step", 1),
        ("drop_variable", 1),
        ("drop_variables", 1),
        ("register_cell_value", 1),
        ("register_variable", 1),
    ]
    .into_iter()
    .collect();
    assert_eq!(w.discarded_record_counts(), &expected);
}

#[test]
fn a_value_the_encoder_cannot_encode_fails_the_close_and_is_left_out() {
    let _guard = nim_lock();
    let mut w = writer("too_deep");
    let main = Path::new("/src/main.py");
    w.start(main, Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    w.register_step(main, Line(2));
    // Deeper than the encoder's nesting limit.
    let mut deep = int(0, int_t);
    for _ in 0..40 {
        deep = ValueRecord::Tuple {
            elements: vec![deep],
            type_id: TypeId(0),
        };
    }
    w.register_variable_with_full_value("deep", deep);
    w.register_variable_with_full_value("fine", int(1, int_t));
    w.register_step(main, Line(3));

    let err = w.close().expect_err("a value that was not written makes the trace incomplete");
    let message = err.to_string();
    assert!(message.contains("the trace is incomplete"), "{message}");
    assert!(message.contains("nesting too deep"), "{message}");
    let bytes = w.container_bytes().expect("the container is still finalized");
    let r = NimTraceReaderHandle::from_bytes(&bytes).expect("the container opens");
    assert_eq!(values_on(&r, step_at(&r, 2)), vec![("fine".to_string(), int(1, int_t))]);
}

// --- stderr announcements and the strict environment variable -------------

const CHILD_ENV: &str = "CODETRACER_NIM_WRITER_TEST_CHILD_SCENARIO";

/// Runs `scenario` in a child copy of this test binary and returns its output.
fn run_child(scenario: &str, strict_env: Option<&str>) -> Output {
    let exe = std::env::current_exe().expect("the test binary");
    let mut command = Command::new(exe);
    command
        .args(["--exact", "child_scenario", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, scenario)
        .env_remove(STRICT_ENV);
    if let Some(value) = strict_env {
        command.env(STRICT_ENV, value);
    }
    command.output().expect("the child runs")
}

/// Not a test of its own: the body of the child processes above.
#[test]
fn child_scenario() {
    let Ok(scenario) = std::env::var(CHILD_ENV) else {
        return;
    };
    let _guard = nim_lock();
    let mut w = NimTraceWriter::new("child", &[], TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");
    match scenario.as_str() {
        "two_discards_then_close" => {
            w.register_asm(&[]);
            w.register_asm(&[]);
            w.close().expect("close");
            drop(w);
        }
        "one_discard" => {
            w.register_asm(&[]);
            eprintln!("the discard was counted, not fatal");
        }
        other => panic!("unknown scenario {other}"),
    }
}

fn occurrences(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

#[test]
fn each_kind_of_discard_is_announced_once_and_summarised_once() {
    let output = run_child("two_discards_then_close", None);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");

    assert_eq!(occurrences(&stderr, "a `register_asm` record was NOT persisted"), 1, "{stderr}");
    assert_eq!(
        occurrences(&stderr, "this trace is INCOMPLETE"),
        1,
        "close reports it; drop does not repeat it: {stderr}"
    );
    assert!(stderr.contains("register_asm=2"), "{stderr}");
}

#[test]
fn the_strict_environment_variable_makes_a_discard_fatal() {
    let lenient = run_child("one_discard", None);
    let lenient_err = String::from_utf8_lossy(&lenient.stderr);
    assert!(lenient.status.success(), "{lenient_err}");
    assert!(lenient_err.contains("the discard was counted, not fatal"), "{lenient_err}");

    let strict = run_child("one_discard", Some("1"));
    let strict_err = String::from_utf8_lossy(&strict.stderr);
    assert!(!strict.status.success(), "{strict_err}");
    assert!(strict_err.contains("cannot persist a `register_asm` record"), "{strict_err}");
    assert!(!strict_err.contains("the discard was counted, not fatal"), "{strict_err}");
}
