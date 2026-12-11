//! The Nim reader handle's contract, checked against traces the Nim writer
//! produced: opening and refreshing refuse what is not a trace and keep the
//! image they have; the bulk step readers fill buffers of exactly `count`
//! entries and clamp at the end of the trace; `paths.dat` reports each kind of
//! size record; call records name their entry and exit steps and children; a
//! recorded entry is reported only when one was marked; and a column lands on
//! its step whichever column opt-in the recorder used.
//!
//! No mocks: the production Nim writer and reader through their C ABI.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::Line;
use codetracer_trace_writer_nim::{MetaDatReader, NimTraceReaderHandle, NimTraceWriter, PathTableKind, TraceEventsFileFormat};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

const SRC: &str = "/src/app.py";

fn src() -> &'static Path {
    Path::new(SRC)
}

/// Builds a trace in memory with `build` and returns the container bytes.
fn container(program: &str, build: impl FnOnce(&mut NimTraceWriter)) -> Vec<u8> {
    let mut w = NimTraceWriter::new(program, &[], TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");
    build(&mut w);
    w.close().expect("close");
    assert_eq!(w.discarded_record_total(), 0, "{:?}", w.discarded_record_counts());
    w.container_bytes().expect("an in-memory writer has its container after close")
}

fn read(bytes: &[u8]) -> NimTraceReaderHandle {
    NimTraceReaderHandle::from_bytes(bytes).expect("the container opens")
}

fn three_steps(w: &mut NimTraceWriter) {
    w.register_step(src(), Line(2));
    w.register_step(src(), Line(3));
    w.register_step(src(), Line(4));
}

/// Writes `bytes` to `<dir>/<name>` and returns the path.
fn file_with(dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, bytes).expect("write");
    path
}

#[test]
fn a_trace_opens_from_a_file_or_bytes_and_anything_else_is_refused() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let bytes = container("open", three_steps);
    let ct = file_with(dir.path(), "open.ct", &bytes);
    let missing = dir.path().join("missing.ct");
    let garbage = file_with(dir.path(), "garbage.ct", b"this is not a CTFS container at all");

    let from_file = NimTraceReaderHandle::open(ct.to_str().expect("utf-8 path")).expect("a trace file opens");
    assert_eq!(from_file.logical_step_count(), 3);
    assert!(NimTraceReaderHandle::open(missing.to_str().expect("utf-8 path")).is_err());
    assert!(NimTraceReaderHandle::open(garbage.to_str().expect("utf-8 path")).is_err());

    assert_eq!(read(&bytes).logical_step_count(), 3);
    assert!(NimTraceReaderHandle::from_bytes(b"this is not a CTFS container at all").is_err());
    assert!(MetaDatReader::parse(b"not a meta.dat blob").is_err());
}

#[test]
fn a_refresh_replaces_the_image_only_with_a_trace() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let short = container("refresh", |w| w.register_step(src(), Line(2)));
    let long = container("refresh", three_steps);

    let mut reader = read(&short);
    assert!(reader.refresh_from_bytes(b"garbage").is_err());
    assert_eq!(reader.logical_step_count(), 1, "a refused refresh keeps the image");
    reader.refresh_from_bytes(&long).expect("a refresh with a trace");
    assert_eq!(reader.logical_step_count(), 3);

    let ct = file_with(dir.path(), "refresh.ct", &long);
    let mut from_file = NimTraceReaderHandle::open(ct.to_str().expect("utf-8 path")).expect("open");
    from_file
        .refresh(ct.to_str().expect("utf-8 path"))
        .expect("refreshing an unchanged trace file");
    assert_eq!(from_file.logical_step_count(), 3);
}

#[test]
fn bulk_step_reads_fill_exactly_sized_buffers_and_clamp_at_the_end() {
    let _guard = nim_lock();
    let r = read(&container("bulk", three_steps));

    let (mut paths, mut lines) = ([u64::MAX; 3], [u64::MAX; 3]);
    assert_eq!(r.step_locations(0, 3, &mut paths, &mut lines).expect("step_locations"), 3);
    assert_eq!((paths, lines), ([0, 0, 0], [2, 3, 4]));

    let (mut paths, mut lines) = ([u64::MAX; 5], [u64::MAX; 5]);
    assert_eq!(
        r.step_locations(1, 5, &mut paths, &mut lines).expect("step_locations"),
        2,
        "clamped at the end"
    );
    assert_eq!(lines[..2], [3, 4]);
    assert_eq!(r.step_locations(3, 0, &mut [], &mut []).expect("an empty read"), 0);
    assert!(r.step_locations(0, 3, &mut [0; 2], &mut [0; 3]).is_err(), "a buffer shorter than count");

    let (mut paths, mut lines, mut columns) = ([u64::MAX; 3], [u64::MAX; 3], [u64::MAX; 3]);
    let written = r
        .step_locations_with_columns(0, 3, &mut paths, &mut lines, &mut columns)
        .expect("with columns");
    assert_eq!((written, lines), (3, [2, 3, 4]));

    let mut indices = [u64::MAX; 3];
    assert_eq!(r.step_global_line_indices(0, 3, &mut indices).expect("global line indices"), 3);
    assert_eq!(indices, [1, 2, 3], "line L of the first file is global line index L - 1");
}

#[test]
fn each_kind_of_path_size_record_reads_back() {
    let _guard = nim_lock();
    let bare = read(&container("bare", three_steps));
    assert_eq!(bare.path_table_kind(0), Some(PathTableKind::Bare));
    assert_eq!(bare.line_count_raw(0), 0);
    assert_eq!(bare.line_length_raw(0, 0), None);
    assert_eq!(bare.path_table_kind(7), None, "no such path");

    let counted = read(&container("counted", |w| {
        w.enable_line_count_table().expect("enable_line_count_table");
        w.register_path_with_line_count(src(), 50).expect("register_path_with_line_count");
        three_steps(w);
    }));
    assert_eq!(counted.path_table_kind(0), Some(PathTableKind::LineCount));

    let lines = read(&container("lines", |w| {
        w.enable_column_aware_steps();
        w.register_path_with_line_lengths(src(), &[10, 20, 30, 40]).expect("line lengths");
        three_steps(w);
    }));
    assert_eq!(lines.path_table_kind(0), Some(PathTableKind::Lines));
    assert_eq!(lines.line_count_raw(0), 4);
    assert_eq!(lines.line_length_raw(0, 1), Some(20));

    let conventional = read(&container("conventional", |w| {
        w.enable_column_aware_steps();
        w.register_path_with_line_lengths(src(), &[]).expect("no line lengths");
        three_steps(w);
    }));
    assert_eq!(conventional.path_table_kind(0), Some(PathTableKind::Conventional));
    assert_eq!(conventional.line_count_raw(0), 100_000);
}

#[test]
fn call_records_name_their_steps_and_children() {
    let _guard = nim_lock();
    let mut f_id = 0;
    let r = read(&container("calls", |w| {
        w.start(src(), Line(1));
        let f = w.ensure_function_id("f", src(), Line(10));
        f_id = f.0 as u64;
        w.register_step(src(), Line(2));
        w.register_call(f, vec![]);
        w.register_step(src(), Line(10));
        w.register_step(src(), Line(11));
        w.register_step(src(), Line(12));
        w.register_return(codetracer_trace_types::NONE_VALUE);
        w.register_step(src(), Line(3));
    }));

    let (function_id, parent, entry, exit, depth, children) = r.call_fields(1).expect("call_fields");
    let first_inside = r.step_location(entry).expect("entry step").1;
    assert_eq!((function_id, parent, depth, children), (f_id, 0, 1, 0));
    assert_eq!(first_inside, 10, "the call is entered at its first step");
    assert!(exit > entry, "it is left at a later step: entry {entry}, exit {exit}");
    assert_eq!(r.call_child(0, 0).expect("the toplevel call's first child"), 1);
    assert!(r.call_child(0, 1).is_err(), "the toplevel call has one child");
    assert_eq!(r.recorded_entry().expect("recorded_entry"), None, "no entry was marked");
}

#[test]
fn a_marked_entry_call_is_reported() {
    let _guard = nim_lock();
    let mut f_id = 0;
    let r = read(&container("entry", |w| {
        w.start(src(), Line(1));
        let f = w.ensure_function_id("main", src(), Line(10));
        f_id = f.0 as u64;
        w.register_step(src(), Line(2));
        w.register_call(f, vec![]);
        w.register_step(src(), Line(10));
        w.mark_current_call_as_entry().expect("the active call can be marked");
        w.register_step(src(), Line(11));
    }));

    let (key, function_id, entry_step) = r.recorded_entry().expect("recorded_entry").expect("an entry was marked");
    assert_eq!((key, function_id), (1, f_id));
    assert_eq!(r.step_location(entry_step).expect("entry step").1, 10);
}

#[test]
fn column_capabilities_read_back_separately() {
    let _guard = nim_lock();
    let motions = read(&container("motions", |w| {
        w.enable_column_motions_support();
        three_steps(w);
    }));
    assert!(motions.supports_column_motions());
    assert!(!motions.supports_column_breakpoints());

    let breakpoints = read(&container("breakpoints", |w| {
        w.enable_column_breakpoints_support();
        three_steps(w);
    }));
    assert!(breakpoints.supports_column_breakpoints());
    assert!(!breakpoints.supports_column_motions());
}

#[test]
fn a_column_lands_on_its_step_whichever_opt_in_was_used() {
    let _guard = nim_lock();
    type OptIn = fn(&mut NimTraceWriter);
    let opt_ins: [(&str, OptIn); 3] = [
        ("column_aware", |w| w.enable_column_aware_steps()),
        ("breakpoints", |w| w.enable_column_breakpoints_support()),
        ("motions", |w| w.enable_column_motions_support()),
    ];
    for (name, opt_in) in opt_ins {
        let r = read(&container(name, |w| {
            opt_in(w);
            w.register_path_with_line_lengths(src(), &[80; 8]).expect("line lengths");
            w.register_step_with_column(src(), Line(2), Some(Line(5)));
            w.register_step_with_column(src(), Line(3), Some(Line(2)));
            w.register_step_with_column(src(), Line(4), Some(Line(1)));
        }));
        assert_eq!(r.step_count(), 3, "{name}: one exec record per step");
        let (mut paths, mut lines, mut columns) = ([0; 3], [0; 3], [0; 3]);
        r.step_locations_with_columns(0, 3, &mut paths, &mut lines, &mut columns)
            .expect("with columns");
        assert_eq!((lines, columns), ([2, 3, 4], [5, 2, 1]), "{name}");
    }
}
