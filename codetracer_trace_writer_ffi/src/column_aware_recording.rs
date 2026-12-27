//! A column-aware recording: a step's column is the sum of the column deltas
//! registered for it, plus one; each path keeps the per-line table it was
//! registered with, or the conventional one; and the reader reports exactly
//! the column capabilities the writer declared.
//!
//! No mocks: recorded through the exported writer, read back through the
//! exported reader.

use crate::reader::*;
use crate::recording_roundtrip::Reader;
use crate::test_support::*;
use crate::writer::*;

const MAIN: &str = "/src/main.py";
const OTHER: &str = "/src/other.py";

/// Steps at line 1, at line 2 column 5 (deltas 3 and 1) and at line 3 of
/// `MAIN`, which has a per-line table, and at line 1 of `OTHER`, which has
/// none; column breakpoints are declared, column motions are not.
fn record() -> Vec<u8> {
    let h = in_memory_writer("prog.py");
    let (main, other) = (c(MAIN), c(OTHER));
    let lengths = [10u32, 20, 5];
    unsafe {
        trace_writer_enable_column_aware_steps(h);
        trace_writer_enable_column_breakpoints_support(h);
        assert_eq!(
            trace_writer_register_path_with_line_lengths(h, main.as_ptr(), lengths.len() as i32, lengths.as_ptr()),
            0,
            "{}",
            last_error()
        );
        assert_eq!(trace_writer_register_path(h, other.as_ptr()), 1, "{}", last_error());
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_delta_column(h, 3);
        trace_writer_register_delta_column(h, 1);
        trace_writer_register_step(h, main.as_ptr(), 3);
        trace_writer_register_step(h, other.as_ptr(), 1);
    }
    close_to_bytes(h)
}

#[test]
fn a_column_is_the_sum_of_its_deltas_plus_one() {
    let container = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_has_column_aware_steps(r.0) }, 1);
    let (filled, rows) = r.locations(0, 4);
    assert_eq!(filled, 4);
    assert_eq!(rows, [(0, 1, 1), (0, 2, 5), (0, 3, 1), (1, 1, 1)]);
}

#[test]
fn each_path_keeps_the_line_table_it_was_registered_with() {
    let container = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_path_table_kind(r.0, 0) }, 2, "a per-line table");
    assert_eq!(unsafe { ct_reader_path_table_kind(r.0, 1) }, 3, "the conventional table");
    assert_eq!(unsafe { ct_reader_path_table_kind(r.0, 2) }, -1, "no such path");
    assert_eq!(unsafe { ct_reader_line_count_raw(r.0, 0) }, 3);
    let mut len = 0u32;
    assert_eq!(unsafe { ct_reader_line_length(r.0, 0, 1, &mut len) }, 0);
    assert_eq!(len, 20);
    assert_ne!(unsafe { ct_reader_line_length(r.0, 0, 3, &mut len) }, 0, "past the last line");
}

#[test]
fn the_reader_reports_the_column_capabilities_declared() {
    let container = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_supports_column_breakpoints(r.0) }, 1);
    assert_eq!(unsafe { ct_reader_supports_column_motions(r.0) }, 0);
}
