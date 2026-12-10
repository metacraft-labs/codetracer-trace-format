//! `values.dat` stays parallel to the execution stream through thread records,
//! calls and returns, and an assignment keeps its pass-by mode.
//!
//! Spec: `trace-events.md` §"Recorder Integration — Staging Values", as the
//! `value_stream` module docs state it: value record N holds the values
//! visible at exec record N; "a call, a return, or an exec record that is not
//! a step closes the open step, and events that arrive while none is open are
//! staged for the next step; events still staged when the trace ends go to
//! the last step". A thread record is an exec record that is not a step: it
//! owns one value record, and that record is empty. An assignment's `pass_by`
//! is written as its stable ordinal (`Value` 0, `Reference` 1), so every
//! reader decodes the same mode.
//!
//! No mocks: containers are produced by the real writer and read through the
//! real CTFS, value-stream and trace readers.

use std::path::{Path, PathBuf};

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
use codetracer_trace_types::{Line, PassBy, ThreadId, TraceLowLevelEvent, TypeKind, ValueRecord};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::ValueStreamEvent;

fn record(dir: &Path, name: &str, drive: impl FnOnce(&mut CtfsTraceWriter)) -> PathBuf {
    let mut w = CtfsTraceWriter::new(name, &[]);
    let out = dir.join(name);
    TraceWriter::begin_writing_trace_events(&mut w, &out).expect("begin");
    drive(&mut w);
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    out.with_extension("ct")
}

fn value_records(ct: &Path) -> Vec<Vec<ValueStreamEvent>> {
    let mut r = CtfsReader::open(ct).expect("open");
    ValueStreamReader::open(&mut r)
        .expect("values.dat decodes")
        .expect("values.dat present")
        .read_all()
        .expect("read_all")
        .into_iter()
        .map(|rec| rec.events)
        .collect()
}

/// The variable-name ids each value record carries, in record order.
fn names_per_record(ct: &Path) -> Vec<Vec<u64>> {
    value_records(ct)
        .iter()
        .map(|events| {
            events
                .iter()
                .flat_map(|e| match e {
                    ValueStreamEvent::StepValues { values } => values.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                    _ => vec![],
                })
                .collect()
        })
        .collect()
}

#[test]
fn a_thread_record_closes_the_open_step_and_owns_an_empty_value_record() {
    let dir = tempfile::tempdir().unwrap();
    let main = PathBuf::from("/src/main.rs");
    let ct = record(dir.path(), "thread_closes_step", |w| {
        let int = AbstractTraceWriter::ensure_type_id(w, TypeKind::Int, "i64");
        let v = |i| ValueRecord::Int { i, type_id: int };
        let a = AbstractTraceWriter::ensure_variable_id(w, "a");
        let b = AbstractTraceWriter::ensure_variable_id(w, "b");
        let c = AbstractTraceWriter::ensure_variable_id(w, "c");
        AbstractTraceWriter::register_step(w, &main, Line(1)); // exec 0
        AbstractTraceWriter::register_full_value(w, a, v(1)); //    visible at exec 0
        AbstractTraceWriter::thread_switch(w, ThreadId(2)); //      exec 1: closes exec 0
        AbstractTraceWriter::register_full_value(w, b, v(2)); //    staged -> exec 2
        AbstractTraceWriter::register_step(w, &main, Line(2)); // exec 2
        AbstractTraceWriter::register_full_value(w, c, v(3)); //    visible at exec 2
    });
    assert_eq!(
        names_per_record(&ct),
        vec![vec![0], vec![], vec![1, 2]],
        "the thread record closes the open step, owns an empty record, and what follows it is the next step's"
    );
}

#[test]
fn a_thread_record_after_a_call_leaves_the_staged_values_staged() {
    let dir = tempfile::tempdir().unwrap();
    let main = PathBuf::from("/src/main.rs");
    let ct = record(dir.path(), "thread_after_call", |w| {
        let int = AbstractTraceWriter::ensure_type_id(w, TypeKind::Int, "i64");
        let f = AbstractTraceWriter::ensure_function_id(w, "f", &main, Line(10));
        let s = AbstractTraceWriter::ensure_variable_id(w, "staged");
        AbstractTraceWriter::register_step(w, &main, Line(1)); // exec 0
        AbstractTraceWriter::register_call(w, f, vec![]); //        closes exec 0
        AbstractTraceWriter::register_full_value(w, s, ValueRecord::Int { i: 5, type_id: int }); // staged
        AbstractTraceWriter::thread_switch(w, ThreadId(3)); //      exec 1: its own empty record
        AbstractTraceWriter::register_step(w, &main, Line(10)); // exec 2: receives the staged value
    });
    assert_eq!(
        names_per_record(&ct),
        vec![vec![], vec![], vec![0]],
        "one value record per exec record; a value staged before a thread record goes to the next step"
    );
}

#[test]
fn a_value_staged_after_the_last_return_belongs_to_the_last_step() {
    let dir = tempfile::tempdir().unwrap();
    let main = PathBuf::from("/src/main.rs");
    let ct = record(dir.path(), "terminus", |w| {
        let int = AbstractTraceWriter::ensure_type_id(w, TypeKind::Int, "i64");
        let v = |i| ValueRecord::Int { i, type_id: int };
        let f = AbstractTraceWriter::ensure_function_id(w, "f", &main, Line(1));
        let a = AbstractTraceWriter::ensure_variable_id(w, "a");
        let r = AbstractTraceWriter::ensure_variable_id(w, "result");
        AbstractTraceWriter::register_call(w, f, vec![]);
        AbstractTraceWriter::register_step(w, &main, Line(1)); // exec 0
        AbstractTraceWriter::register_full_value(w, a, v(1));
        AbstractTraceWriter::register_step(w, &main, Line(2)); // exec 1
        AbstractTraceWriter::register_return(w, v(0)); //          closes exec 1
        AbstractTraceWriter::register_full_value(w, r, v(7)); //    staged; no step follows
    });
    assert_eq!(
        names_per_record(&ct),
        vec![vec![0], vec![1]],
        "values still staged when the trace ends go to the last step"
    );
}

#[test]
fn an_assignment_keeps_its_pass_by_mode() {
    let dir = tempfile::tempdir().unwrap();
    let main = PathBuf::from("/src/main.rs");
    let ct = record(dir.path(), "pass_by", |w| {
        AbstractTraceWriter::register_step(w, &main, Line(1));
        let by_ref = TraceWriter::simple_rvalue(w, "source");
        TraceWriter::assign(w, "alias", by_ref, PassBy::Reference);
        let by_value = TraceWriter::simple_rvalue(w, "source");
        TraceWriter::assign(w, "copy", by_value, PassBy::Value);
    });

    // On disk: the stable ordinals.
    let ordinals: Vec<u8> = value_records(&ct)
        .into_iter()
        .flatten()
        .filter_map(|e| match e {
            ValueStreamEvent::Assignment { pass_by, .. } => Some(pass_by),
            _ => None,
        })
        .collect();
    assert_eq!(ordinals, vec![1, 0], "Reference is written as 1 and Value as 0");

    // Read back: the same modes.
    let mut reader = codetracer_trace_reader::create_trace_reader(codetracer_trace_reader::TraceEventsFileFormat::Ctfs);
    let modes: Vec<String> = reader
        .load_trace_events(&ct)
        .expect("the container reads back")
        .iter()
        .filter_map(|e| match e {
            TraceLowLevelEvent::Assignment(a) => Some(format!("{:?}", a.pass_by)),
            _ => None,
        })
        .collect();
    assert_eq!(modes, vec!["Reference", "Value"]);
}
