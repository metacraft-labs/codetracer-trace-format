//! A call that returns without a step drops the values staged for it.
//!
//! `trace-events.md` §"A call that returns without a step" (spec commit
//! 910bc80): values staged after `register_call` — the callee's argument
//! variables, and anything else staged while that call had no step — are
//! discarded at the return. They stay on the call record's `args`. Values
//! staged before the call (`y` in `y = f(); g(x)`) and values staged after
//! the return keep the ordinary rule and attach to the next step. A nested
//! body-less call drops only its own values. A call that does emit a step
//! still attaches its argument variables to that step.
//!
//! The pure-Rust writer has no separate held buffer: `CtfsTraceWriter` feeds
//! every event to `ValueStreamBuilder`, whose `close_step` used to treat a
//! call and a return the same. This drives that path and reads the container
//! back. No mocks.

use std::path::{Path, PathBuf};

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::call_stream_reader::open_call_stream;
use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
use codetracer_trace_types::{Line, ValueRecord, VariableId};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::ValueStreamEvent;

/// `g` emits no step; `g` emits one; `g` calls body-less `h`; `g` calls
/// body-less `h` and then emits one step.
#[derive(Clone, Copy)]
enum Shape {
    Bodyless,
    Body,
    NestedBodyless,
    NestedOuterBody,
}

fn record(dir: &Path, shape: Shape) -> (PathBuf, VariableId, VariableId, VariableId) {
    let mut w = CtfsTraceWriter::new("bodyless-call-args", &[]);
    let out = dir.join("bodyless");
    TraceWriter::begin_writing_trace_events(&mut w, &out).expect("begin");
    let src = PathBuf::from("/src/main.rs");
    let int = AbstractTraceWriter::ensure_type_id(&mut w, codetracer_trace_types::TypeKind::Int, "i64");
    let v = |i| ValueRecord::Int { i, type_id: int };
    let f = AbstractTraceWriter::ensure_function_id(&mut w, "f", &src, Line(30));
    let g = AbstractTraceWriter::ensure_function_id(&mut w, "g", &src, Line(10));
    let h = AbstractTraceWriter::ensure_function_id(&mut w, "h", &src, Line(20));
    let y = AbstractTraceWriter::ensure_variable_id(&mut w, "y");
    let x = AbstractTraceWriter::ensure_variable_id(&mut w, "x");
    let z = AbstractTraceWriter::ensure_variable_id(&mut w, "z");
    let arg = |id: VariableId, i: i64| -> (u64, Vec<u8>) { (id.0 as u64, cbor4ii::serde::to_vec(Vec::new(), &v(i)).unwrap()) };

    // `y = f()`: f has a body, and y is staged once f has returned.
    AbstractTraceWriter::register_step(&mut w, &src, Line(1));
    w.register_call_cbor(f, vec![]);
    AbstractTraceWriter::register_step(&mut w, &src, Line(31));
    AbstractTraceWriter::register_return(&mut w, v(5));
    AbstractTraceWriter::register_full_value(&mut w, y, v(5));

    // g(x): the argument is on the call record, and its step variable is
    // staged after the call, for g's first step.
    w.register_call_cbor(g, vec![arg(x, 7)]);
    AbstractTraceWriter::register_full_value(&mut w, x, v(7));
    match shape {
        Shape::Bodyless => {}
        Shape::Body => AbstractTraceWriter::register_step(&mut w, &src, Line(12)),
        Shape::NestedBodyless | Shape::NestedOuterBody => {
            w.register_call_cbor(h, vec![arg(z, 9)]);
            AbstractTraceWriter::register_full_value(&mut w, z, v(9));
            AbstractTraceWriter::register_return(&mut w, v(0));
            if matches!(shape, Shape::NestedOuterBody) {
                AbstractTraceWriter::register_step(&mut w, &src, Line(12));
            }
        }
    }
    AbstractTraceWriter::register_return(&mut w, v(0));
    AbstractTraceWriter::register_step(&mut w, &src, Line(2)); // L, the caller's next step
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    (out.with_extension("ct"), y, x, z)
}

fn value_names(ct: &Path) -> Vec<Vec<u64>> {
    let mut r = CtfsReader::open(ct).expect("open");
    ValueStreamReader::open(&mut r)
        .expect("values.dat decodes")
        .expect("values.dat present")
        .read_all()
        .expect("read_all")
        .into_iter()
        .map(|rec| {
            rec.events
                .iter()
                .flat_map(|e| match e {
                    ValueStreamEvent::StepValues { values } => values.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                    _ => vec![],
                })
                .collect()
        })
        .collect()
}

fn arg_names(ct: &Path, key: u64) -> Vec<u64> {
    open_call_stream(ct)
        .expect("calls open")
        .expect("calls.dat present")
        .read(key)
        .expect("call")
        .args
        .into_iter()
        .map(|a| a.varname_id)
        .collect()
}

#[test]
fn a_bodyless_call_drops_its_argument_values_and_keeps_the_callers() {
    let dir = tempfile::tempdir().unwrap();
    let (ct, y, x, _) = record(dir.path(), Shape::Bodyless);
    let names = value_names(&ct);
    let caller = names.last().expect("caller's step");
    assert!(
        !caller.contains(&(x.0 as u64)),
        "x was staged for g, which emitted no step, so it must not be on the caller's next step; the step has {names:?}"
    );
    assert_eq!(
        caller,
        &vec![y.0 as u64],
        "y, staged before g, must be on the caller's next step; the records are {names:?}"
    );
    assert_eq!(arg_names(&ct, 1), vec![x.0 as u64], "x stays on g's call record");
}

#[test]
fn a_call_with_a_body_step_still_attaches_its_argument_to_that_step() {
    let dir = tempfile::tempdir().unwrap();
    let (ct, y, x, _) = record(dir.path(), Shape::Body);
    let names = value_names(&ct);
    assert_eq!(names.len(), 4, "caller, f's body, g's body, caller's next step: {names:?}");
    assert_eq!(
        names[2],
        vec![y.0 as u64, x.0 as u64],
        "g emitted a step, so x attaches to it, and y with it (the gap rule); got {names:?}"
    );
    assert!(
        names[3].is_empty(),
        "the body step consumed what was staged; the caller's next step has {names:?}"
    );
    assert_eq!(arg_names(&ct, 1), vec![x.0 as u64], "x stays on g's call record");
}

#[test]
fn a_nested_bodyless_call_drops_only_its_own_values() {
    let dir = tempfile::tempdir().unwrap();
    let (ct, y, x, z) = record(dir.path(), Shape::NestedBodyless);
    let names = value_names(&ct);
    let caller = names.last().cloned().unwrap_or_default();
    assert!(
        !caller.contains(&(x.0 as u64)) && !caller.contains(&(z.0 as u64)),
        "neither argument of a body-less call reaches the caller; got {names:?}"
    );
    assert_eq!(caller, vec![y.0 as u64], "y stays; got {names:?}");
    assert_eq!(arg_names(&ct, 1), vec![x.0 as u64], "x stays on g's call record");
    assert_eq!(arg_names(&ct, 2), vec![z.0 as u64], "z stays on h's call record");

    let (ct, y, x, z) = record(dir.path(), Shape::NestedOuterBody);
    let names = value_names(&ct);
    assert_eq!(names.len(), 4, "g's body is a step: {names:?}");
    assert_eq!(
        names[2],
        vec![y.0 as u64, x.0 as u64],
        "h's return drops z and leaves x on g's step; got {names:?}"
    );
    assert!(!names[2].contains(&(z.0 as u64)));
    assert!(names[3].is_empty(), "nothing remains for the caller; got {names:?}");
}
