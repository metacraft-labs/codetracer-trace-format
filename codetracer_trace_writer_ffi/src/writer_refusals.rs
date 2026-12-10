//! What a writer refuses, and that a refusal is reported: the call names
//! what was wrong, nothing of the refused record reaches the trace, and a
//! refusal by a call that returns nothing is held so that
//! `trace_writer_close` fails naming it.
//!
//! No mocks: each case records through the exported entry points and reads
//! the container back through the exported reader.

use std::ptr::null;

use crate::reader::*;
use crate::recording_roundtrip::{Reader, int};
use crate::test_support::*;
use crate::writer::*;

const MAIN: &str = "/src/main.py";
/// `TypeKind::Int`.
const INT_KIND: i32 = 7;

/// `trace_writer_close` on `h`, which must fail: the message it left.
fn failed_close(h: *mut TraceWriterHandle) -> String {
    assert_ne!(unsafe { trace_writer_close(h) }, 0, "the close fails");
    let err = last_error();
    unsafe { trace_writer_free(h) };
    err
}

/// A type id is registered only once `trace_writer_ensure_type_id` returned
/// it: the next id is refused, and the close names it.
#[test]
fn a_type_id_that_was_never_registered_is_refused() {
    let h = in_memory_writer("prog.py");
    let (main, x) = (c(MAIN), c("x"));
    let int_t = unsafe { trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr()) };
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_variable_int_by_type_id(h, x.as_ptr(), 1, int_t + 1);
    }
    let refusal = last_error();
    assert!(refusal.contains(&format!("type id {} was never registered", int_t + 1)), "{refusal}");
    assert!(failed_close(h).contains("was never registered"));
}

/// A pass-by that is not a `PassBy` ordinal (0 or 1) is refused.
#[test]
fn an_assignment_pass_by_must_be_a_pass_by_ordinal() {
    let h = in_memory_writer("prog.py");
    let (main, x) = (c(MAIN), c("x"));
    let int_t = unsafe { trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr()) };
    let value = int(5, int_t as u64);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        for pass_by in [0, 1] {
            assert_eq!(
                trace_writer_register_assignment(h, x.as_ptr(), pass_by, value.as_ptr(), value.len()),
                0,
                "{}",
                last_error()
            );
        }
        assert_eq!(trace_writer_register_assignment(h, x.as_ptr(), 2, value.as_ptr(), value.len()), 1);
    }
    assert!(last_error().contains("pass_by 2 is not a PassBy ordinal"), "{}", last_error());
}

/// A raise with a NULL message and a non-zero length is refused, and
/// nothing is recorded for it.
#[test]
fn a_raise_with_a_null_message_and_a_length_is_refused() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_raise(h, 0, null(), 1);
    }
    assert!(last_error().contains("NULL message with length 1"), "{}", last_error());
    assert_eq!(
        unsafe { trace_writer_next_step_index(h) },
        2,
        "nothing was recorded for the refused raise"
    );
    assert!(failed_close(h).contains("NULL message with length 1"));
}

/// A raise with a message is recorded after the step buffered before it.
#[test]
fn a_raise_is_recorded_after_the_buffered_step() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    let message = b"boom";
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_raise(h, 3, message.as_ptr(), message.len());
    }
    let container = close_to_bytes(h);
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_step_count(r.0) }, 3);
    assert_eq!(
        r.json(ct_reader_step, 2),
        serde_json::json!({"kind": "raise", "exception_type_id": 3, "message": message})
    );
}

/// Values staged before any step has a position to attach to fail the
/// close, which says so.
#[test]
fn values_with_no_step_to_attach_to_fail_the_close() {
    let h = in_memory_writer("prog.py");
    let x = c("x");
    unsafe {
        let int_t = trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr());
        trace_writer_register_variable_int_by_type_id(h, x.as_ptr(), 1, int_t);
    }
    assert!(failed_close(h).contains("no step was ever recorded"));
}

/// Under the line-count table every path is registered with its line count:
/// a path registered without one is refused, one registered with one is
/// found again.
#[test]
fn under_the_line_count_table_a_path_needs_its_line_count() {
    let h = in_memory_writer("prog.py");
    let (main, other) = (c(MAIN), c("/src/other.py"));
    unsafe {
        assert_eq!(trace_writer_enable_line_count_table(h), 0, "{}", last_error());
        assert_eq!(trace_writer_register_path_with_line_count(h, main.as_ptr(), 50), 0, "{}", last_error());
        assert_eq!(trace_writer_register_path(h, main.as_ptr()), 0);
        assert_eq!(trace_writer_register_path(h, other.as_ptr()), u64::MAX);
    }
    assert!(last_error().contains("has no recorded line count"), "{}", last_error());
    unsafe { trace_writer_start(h, main.as_ptr(), 1) };
    let container = close_to_bytes(h);
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_path_count(r.0) }, 1, "the refused path was not registered");
    assert_eq!(unsafe { ct_reader_path_table_kind(r.0, 0) }, 1, "the line-count table");
    assert_eq!(unsafe { ct_reader_line_count_raw(r.0, 0) }, 0, "no per-line table");
}

/// A column delta is refused on a writer that did not opt into column-aware
/// steps, and the close names the opt-in.
#[test]
fn a_column_needs_the_column_aware_opt_in() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_delta_column(h, 3);
    }
    assert!(failed_close(h).contains("has not opted into column-aware mode"));
}
