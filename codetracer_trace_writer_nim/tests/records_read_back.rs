//! What a recorder hands the Nim-backed writer is what the Nim reader gives
//! back: step variables of every shape, call arguments on the call record and
//! on the callee's first step, return values, I/O events with their metadata,
//! raises, catches and exceptional returns, and the names interned on the way.
//!
//! No mocks: the production Nim writer and reader through their C ABI, with
//! the container kept in memory.

use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::{EventLogKind, Line, TypeId, TypeKind, ValueRecord, VariableId};
use codetracer_trace_writer_nim::{decode_cbor_value_record, NimTraceReaderHandle, NimTraceWriter, StreamingValueEncoder, TraceEventsFileFormat};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

const SRC: &str = "/src/app.py";

fn src() -> &'static Path {
    Path::new(SRC)
}

fn writer(program: &str) -> NimTraceWriter {
    let mut writer = NimTraceWriter::new(program, &[], TraceEventsFileFormat::Ctfs);
    writer.begin_in_memory().expect("begin_in_memory");
    writer
}

fn read_back(mut writer: NimTraceWriter) -> NimTraceReaderHandle {
    assert!(writer.container_bytes().is_none(), "no container before close");
    writer.close().expect("close");
    assert_eq!(writer.discarded_record_total(), 0, "{:?}", writer.discarded_record_counts());
    let bytes = writer.container_bytes().expect("an in-memory writer has its container after close");
    NimTraceReaderHandle::from_bytes(&bytes).expect("the container opens")
}

fn int(i: i64, type_id: TypeId) -> ValueRecord {
    ValueRecord::Int { i, type_id }
}

fn string(text: &str, type_id: TypeId) -> ValueRecord {
    ValueRecord::String {
        text: text.to_string(),
        type_id,
    }
}

fn encoded(value: &ValueRecord) -> Vec<u8> {
    let mut encoder = StreamingValueEncoder::new();
    let bytes = encoder.encode(value).to_vec();
    assert_eq!(encoder.take_failure(), None);
    bytes
}

/// The exec-record index of the step recorded at `line`; panics unless there
/// is exactly one.
fn step_at(reader: &NimTraceReaderHandle, line: u64) -> u64 {
    let found: Vec<u64> = (0..reader.step_count())
        .filter(|&n| reader.step_location(n).map(|(_, l)| l == line).unwrap_or(false))
        .collect();
    assert_eq!(found.len(), 1, "steps at line {line}: {found:?}");
    found[0]
}

/// `(name, value)` for every variable recorded on step `n`.
fn values_on(reader: &NimTraceReaderHandle, n: u64) -> Vec<(String, ValueRecord)> {
    (0..reader.step_value_count(n))
        .map(|i| {
            let (varname_id, _type_id, data) = reader.step_value(n, i).expect("step_value");
            (reader.varname(varname_id).expect("varname"), decode_cbor_value_record(&data))
        })
        .collect()
}

fn call_json(reader: &NimTraceReaderHandle, key: u64) -> serde_json::Value {
    serde_json::from_str(&reader.call_json(key).expect("call_json")).expect("call JSON")
}

fn bytes_of(json: &serde_json::Value) -> Vec<u8> {
    json.as_array()
        .expect("a byte array")
        .iter()
        .map(|b| u8::try_from(b.as_u64().expect("a byte")).expect("a byte"))
        .collect()
}

/// `(name, value)` for every argument on call `key`'s record.
fn args_of(reader: &NimTraceReaderHandle, key: u64) -> Vec<(String, ValueRecord)> {
    (0..reader.call_arg_count(key))
        .map(|i| {
            let (varname_id, data) = reader.call_arg(key, i).expect("call_arg");
            (reader.varname(varname_id).expect("varname"), decode_cbor_value_record(&data))
        })
        .collect()
}

#[test]
fn step_variables_of_every_kind_read_back() {
    let _guard = nim_lock();
    let mut w = writer("variables");
    w.start(src(), Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    let str_t = w.ensure_type_id(TypeKind::String, "str");
    let bool_t = w.ensure_type_id(TypeKind::Bool, "bool");
    let flag = ValueRecord::Bool { b: true, type_id: bool_t };
    w.register_step(src(), Line(2));
    w.register_variable_with_full_value("count", int(-7, int_t));
    w.register_variable_with_full_value("name", string("ada", str_t));
    w.register_variable_cbor("flag", &encoded(&flag));
    w.register_step(src(), Line(3));

    let r = read_back(w);
    assert_eq!(
        values_on(&r, step_at(&r, 2)),
        vec![
            ("count".to_string(), int(-7, int_t)),
            ("name".to_string(), string("ada", str_t)),
            ("flag".to_string(), flag),
        ]
    );
}

#[test]
fn return_values_reach_the_call_record() {
    let _guard = nim_lock();
    let mut w = writer("returns");
    w.start(src(), Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    let str_t = w.ensure_type_id(TypeKind::String, "str");
    let bool_t = w.ensure_type_id(TypeKind::Bool, "bool");
    let f = w.ensure_function_id("f", src(), Line(10));
    let returned = [int(42, int_t), string("done", str_t), ValueRecord::Bool { b: false, type_id: bool_t }];
    w.register_step(src(), Line(2));
    for (i, value) in returned.iter().enumerate() {
        w.register_call(f, vec![]);
        w.register_step(src(), Line(10 + i as i64));
        if i == 2 {
            w.register_return_cbor(&encoded(value));
        } else {
            w.register_return(value.clone());
        }
    }

    let r = read_back(w);
    assert_eq!(r.call_count(), 4, "the toplevel call and three calls of f");
    for (i, value) in returned.iter().enumerate() {
        let call = call_json(&r, i as u64 + 1);
        assert_eq!(decode_cbor_value_record(&bytes_of(&call["return_value"])), *value, "{call}");
    }
}

#[test]
fn call_arguments_reach_the_call_record_and_the_callees_first_step() {
    let _guard = nim_lock();
    let mut w = writer("arguments");
    w.start(src(), Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    let str_t = w.ensure_type_id(TypeKind::String, "str");
    let f = w.ensure_function_id("f", src(), Line(10));
    w.register_step(src(), Line(2)); // the caller's step
    w.arg("a", int(1, int_t));
    w.arg("b", string("two", str_t));
    w.register_call(f, vec![]);
    w.register_step(src(), Line(10)); // the callee's first step
    w.register_return(int(0, int_t));
    w.register_step(src(), Line(3));
    w.register_call(f, vec![]); // a call with no arguments
    w.register_step(src(), Line(11));
    w.register_return(int(0, int_t));
    w.register_step(src(), Line(4));
    w.register_call_arg("c", &encoded(&int(3, int_t)));
    w.register_call(f, vec![]);
    w.register_step(src(), Line(12));
    w.register_return(int(0, int_t));

    let r = read_back(w);
    let expected = vec![("a".to_string(), int(1, int_t)), ("b".to_string(), string("two", str_t))];
    assert_eq!(args_of(&r, 1), expected, "the call record carries the arguments");
    assert_eq!(values_on(&r, step_at(&r, 10)), expected, "the callee's first step shows them");
    assert_eq!(values_on(&r, step_at(&r, 2)), vec![], "the caller's step does not");
    assert_eq!(args_of(&r, 2), vec![], "arguments are not carried over to the next call");
    assert_eq!(values_on(&r, step_at(&r, 11)), vec![], "nor onto its first step");
    assert_eq!(args_of(&r, 3), vec![("c".to_string(), int(3, int_t))], "a staged CBOR argument");
}

#[test]
fn io_events_keep_their_kind_step_content_and_metadata() {
    let _guard = nim_lock();
    let mut w = writer("events");
    w.start(src(), Line(1));
    w.register_step(src(), Line(2));
    w.register_step(src(), Line(3));
    w.register_special_event(EventLogKind::WriteFile, "/tmp/out.txt", "payload");

    let r = read_back(w);
    assert_eq!(r.event_count(), 1);
    let (kind, step_id, content) = r.event_fields(0).expect("event_fields");
    assert_eq!(kind, EventLogKind::WriteFile as u8);
    assert_eq!(step_id, step_at(&r, 3), "the event happened on the step at line 3");
    assert_eq!(content, b"payload");
    assert_eq!(r.event_metadata(0).expect("event_metadata"), b"/tmp/out.txt");
}

#[test]
fn raises_catches_and_exceptional_returns_read_back() {
    let _guard = nim_lock();
    let mut w = writer("exceptions");
    w.start(src(), Line(1));
    let str_t = w.ensure_type_id(TypeKind::String, "str");
    let error_t = w.ensure_type_id(TypeKind::Raw, "ValueError");
    let f = w.ensure_function_id("f", src(), Line(10));
    let exception = string("bad input", str_t);
    w.register_step(src(), Line(2));
    w.register_call(f, vec![]);
    w.register_step(src(), Line(10));
    w.register_raise(error_t.0 as u64, b"bad input");
    w.register_return_exception(&exception);
    w.register_step(src(), Line(3));
    w.register_catch(error_t.0 as u64);
    w.register_step(src(), Line(4));

    let r = read_back(w);
    let records: Vec<serde_json::Value> = (0..r.step_count())
        .map(|n| serde_json::from_str(&r.step_json(n).expect("step_json")).expect("step JSON"))
        .collect();
    let raise = records.iter().find(|s| s["kind"] == "raise").expect("a raise record");
    assert_eq!(raise["exception_type_id"], error_t.0 as u64);
    assert_eq!(bytes_of(&raise["message"]), b"bad input");
    let catch = records.iter().find(|s| s["kind"] == "catch").expect("a catch record");
    assert_eq!(catch["exception_type_id"], error_t.0 as u64);

    let call = call_json(&r, 1);
    assert_eq!(decode_cbor_value_record(&bytes_of(&call["exception"])), exception, "{call}");
}

#[test]
fn interned_ids_name_what_was_registered() {
    let _guard = nim_lock();
    let mut w = writer("interning");
    w.set_workdir(Path::new("/home/user/project"));
    w.start(src(), Line(1));
    let other = Path::new("/src/other.py");
    let other_id = w.ensure_path_id(other);
    assert_eq!(w.current_path_id(other).expect("a registered path"), other_id);
    let var_id = w.ensure_variable_id("first");
    let second_var = w.ensure_variable_id("second");
    w.register_function("helper", other, Line(20));
    w.register_type(TypeKind::String, "Text");
    let raw_type = w.to_raw_type(TypeKind::Int, "i64");
    assert_eq!(raw_type.lang_type, "i64");
    w.register_raw_type(raw_type);
    w.register_step(src(), Line(2));

    let r = read_back(w);
    assert_eq!(r.program(), "interning");
    assert_eq!(r.workdir(), "/home/user/project");
    assert_eq!(r.path(other_id.0 as u64).expect("path"), "/src/other.py");
    assert_ne!(other_id.0, 0, "the second path registered is not the first");
    assert_eq!(r.varname(var_id.0 as u64).expect("varname"), "first");
    assert_eq!(r.varname(second_var.0 as u64).expect("varname"), "second");
    let functions: Vec<String> = (0..r.function_count()).map(|i| r.function(i).expect("function")).collect();
    assert!(functions.contains(&"helper".to_string()), "{functions:?}");
    let types: Vec<String> = (0..r.type_count()).map(|i| r.type_name(i).expect("type_name")).collect();
    assert!(types.contains(&"Text".to_string()), "{types:?}");
    assert!(types.contains(&"i64".to_string()), "{types:?}");
}

#[test]
fn a_value_for_an_unknown_variable_id_is_kept_under_a_placeholder_name() {
    let _guard = nim_lock();
    let mut w = writer("placeholder");
    w.start(src(), Line(1));
    let int_t = w.ensure_type_id(TypeKind::Int, "int");
    w.register_step(src(), Line(2));
    w.register_full_value(VariableId(99), int(5, int_t));

    let r = read_back(w);
    assert_eq!(values_on(&r, step_at(&r, 2)), vec![("var_99".to_string(), int(5, int_t))]);
}

#[test]
fn the_logical_step_count_leaves_out_non_step_records() {
    let _guard = nim_lock();
    let mut w = writer("logical");
    w.start(src(), Line(1));
    let error_t = w.ensure_type_id(TypeKind::Raw, "Error");
    w.register_step(src(), Line(2));
    w.register_thread_switch(2);
    w.register_step(src(), Line(3));
    w.register_raise(error_t.0 as u64, b"x");
    w.register_step(src(), Line(4));

    let r = read_back(w);
    assert_eq!(r.logical_step_count(), 4, "the step `start` records and the three after it");
    assert_eq!(r.step_count(), 6, "the thread switch and the raise are exec records too");
}
