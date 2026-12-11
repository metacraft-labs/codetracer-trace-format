//! Per-file line counts, path versions, source reload markers and alternate
//! source views, as the Rust writer records them and the real readers read
//! them back.
//!
//! 1. **A table enabled after the trace opens still records every count.**
//!    `CtfsTraceWriter::enable_line_count_table` records every file's line
//!    count in `paths.dat` (`meta.dat` bit 14) and need only precede the first
//!    path. The record is `path_len`, the path bytes, `line_count`
//!    (`internal-files.md` §"`paths.dat` line-count table").
//! 2. **Steps are addressed from the recorded counts.** A file's base is the
//!    sum of the sizes of the files before it, and under bit 14 a line-only
//!    file's size is its `line_count` (`trace-events.md` §"Per-File Contiguous
//!    Integer Ranges"), so a step in a later file is addressed from the counts
//!    of the files before it, not from the conventional stride.
//! 3. **A version's line count is never zero.** A version is its own
//!    `paths.dat` record with its own `line_count` (`internal-files.md`
//!    §"`paths.dat` path versions"), and "`line_count` MUST NOT be zero"
//!    (§"`paths.dat` line-count table").
//! 4. **`register_step_at` keeps a step on a file's last line.** It applies
//!    `register_step`'s refusals, and the spec refuses only a step "whose line
//!    exceeds the file's recorded `line_count`".
//! 5. **A reload marker names registered paths, and is counted.**
//!    `trace-events.md` §"Source Reload Marker (Tag 0x08)": each change names
//!    two path ids "both registered before the marker", and `reload_ordinal`
//!    is 1 for the first marker and grows by one per marker;
//!    `CtfsTraceWriter::source_reload_count` is how many were written.
//! 6. **A source view names a registered path.** A `srcviews.dat` record's
//!    `path_id` is an index into `paths.dat` (`internal-files.md`
//!    §"Alternate Source Views"), and `register_source_view` refuses one that
//!    is out of range.
//!
//! No mocks: every container is written to memory by the real writer and read
//! back through the real CTFS, interning-table and stream readers.

use std::path::Path;

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_reader::split_stream_reader::{read_trace_from_split_streams, read_trace_with_details};
use codetracer_trace_reader::step_stream_reader::StepStreamReader;
use codetracer_trace_types::{Line, StepRecord, TraceLowLevelEvent};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::ctfs_writer::{CtfsOutput, CtfsTraceWriter};
use codetracer_trace_writer::meta_dat::{FLAG_HAS_LINE_COUNT_TABLE, decode_meta_dat};
use codetracer_trace_writer::step_stream::{SourceReloadChange, StepStreamRecord};
use codetracer_trace_writer::trace_writer::TraceWriter;

/// An in-memory writer, opened.
fn open(program: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new(program, &[]).with_output(CtfsOutput::Memory);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(program)).expect("begin");
    w
}

/// An in-memory writer with the line-count table, whose recorder declared,
/// before its first record, that reloads may occur.
fn open_reloading(program: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new(program, &[]).with_output(CtfsOutput::Memory);
    w.declare_source_reload().expect("declared before the trace opens");
    w.enable_line_count_table().expect("table");
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(program)).expect("begin");
    w
}

/// Finish a recording that must succeed, and open its container.
fn finish(mut w: CtfsTraceWriter) -> CtfsReader {
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    container(&mut w)
}

/// The finished in-memory container.
fn container(w: &mut CtfsTraceWriter) -> CtfsReader {
    CtfsReader::from_bytes(w.take_container_bytes().expect("in-memory container")).expect("the container opens")
}

/// The `(path id, line)` of every `Step` event the split-stream reader
/// reconstructs, in order.
fn steps_read_back(r: &mut CtfsReader) -> Vec<(usize, i64)> {
    read_trace_from_split_streams(r)
        .expect("the trace reads back")
        .into_iter()
        .filter_map(|e| match e {
            TraceLowLevelEvent::Step(StepRecord { path_id, line }) => Some((path_id.0, line.0)),
            _ => None,
        })
        .collect()
}

/// The `global_line_index` of every step record in `steps.dat`, in order.
fn step_addresses(r: &mut CtfsReader) -> Vec<u64> {
    StepStreamReader::open(r)
        .expect("steps.dat decodes")
        .expect("steps.dat present")
        .read_all()
        .expect("steps.dat reads")
        .into_iter()
        .filter_map(|rec| match rec {
            StepStreamRecord::Step { global_line_index } => Some(global_line_index),
            _ => None,
        })
        .collect()
}

/// The table is declared by `meta.dat`, which the first record writes, so it
/// may be enabled after `begin_writing_trace_events`; every record then
/// carries its file's count, in the layout `meta.dat` declares.
#[test]
fn a_table_enabled_after_the_trace_opens_records_every_files_line_count() {
    let mut w = open("late_table");
    w.enable_line_count_table().expect("no path is registered yet");
    assert!(w.line_count_table_enabled());
    w.register_path_with_line_count(Path::new("/a"), 5).unwrap();
    w.register_path_with_line_count(Path::new("/b"), 3).unwrap();
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(5));
    AbstractTraceWriter::register_step(&mut w, Path::new("/b"), Line(3));
    let mut r = finish(w);

    let meta = decode_meta_dat(&r.read_file("meta.dat").unwrap()).expect("meta.dat decodes");
    assert_ne!(meta.flags & FLAG_HAS_LINE_COUNT_TABLE, 0, "meta.dat declares the table");
    assert_eq!(
        r.read_file("paths.dat").unwrap(),
        [2, b'/', b'a', 5, 2, b'/', b'b', 3],
        "each record is path_len, the path bytes, line_count"
    );
    let tables = InterningTablesReader::open(&mut r).expect("the tables open").expect("paths.dat present");
    assert_eq!(tables.line_counts(), [5, 3]);
    assert_eq!(steps_read_back(&mut r), [(0, 5), (1, 3)]);
}

/// File `k`'s base is the sum of the sizes of the files before it, and a
/// line-count-table trace sizes each file from its recorded count: `/b`
/// starts at 5 and `/c` at 8. The reader, which sizes the files from
/// `paths.dat`, reads every step back at the line it was recorded at.
#[test]
fn a_step_in_a_later_file_is_addressed_from_the_recorded_counts_before_it() {
    let mut w = CtfsTraceWriter::new("sized", &[]).with_output(CtfsOutput::Memory);
    w.enable_line_count_table().expect("table");
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("sized")).expect("begin");
    for (path, count) in [("/a", 5), ("/b", 3), ("/c", 4)] {
        w.register_path_with_line_count(Path::new(path), count).unwrap();
    }
    for (path, line) in [("/a", 2), ("/b", 1), ("/b", 3), ("/c", 4), ("/a", 5)] {
        AbstractTraceWriter::register_step(&mut w, Path::new(path), Line(line));
    }
    let mut r = finish(w);
    assert_eq!(step_addresses(&mut r), [1, 5, 7, 11, 4], "base + line - 1, with bases 0, 5 and 8");
    assert_eq!(steps_read_back(&mut r), [(0, 2), (1, 1), (1, 3), (2, 4), (0, 5)]);
}

/// A version sized 0 would share its base with the next file. It is refused
/// by name, it does not become the version a bare path resolves to, and no
/// record is written for it.
#[test]
fn a_path_version_with_zero_lines_is_refused_by_name() {
    let mut w = open("zero_version");
    w.enable_line_count_table().expect("table");
    let a = w.register_path_with_line_count(Path::new("/a"), 5).unwrap();
    let err = w
        .register_path_version(Path::new("/a"), 0)
        .expect_err("a version sized 0 must be refused");
    assert!(
        err.contains("line_count 0") && err.contains("/a"),
        "the refusal names the count and the path: {err}"
    );
    assert_eq!(
        w.current_path_id(Path::new("/a")),
        Some(a),
        "a refused version is not the one a bare path resolves to"
    );
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(5));
    let mut r = finish(w);
    let tables = InterningTablesReader::open(&mut r).expect("the tables open").expect("paths.dat present");
    assert_eq!(tables.line_counts(), [5], "no record is written for the refused version");
}

/// `register_step_at` refuses what `register_step` refuses: a step past the
/// file's recorded count, whose address would fall inside the next file. A
/// step on the file's last line is inside the file and is written.
#[test]
fn register_step_at_keeps_a_step_on_a_files_last_line_and_refuses_the_next() {
    let mut w = open("step_at");
    w.enable_line_count_table().expect("table");
    let a = w.register_path_with_line_count(Path::new("/a"), 5).unwrap();
    let b = w.register_path_with_line_count(Path::new("/b"), 3).unwrap();
    w.register_step_at(a, Line(5), None);
    w.register_step_at(b, Line(3), None);
    assert!(w.refusals().is_empty(), "a file's last line is inside the file: {:?}", w.refusals());
    w.register_step_at(b, Line(4), None);
    assert_eq!(w.refusals().len(), 1, "{:?}", w.refusals());
    assert!(
        w.refusals()[0].contains("line 4") && w.refusals()[0].contains("/b"),
        "the refusal names the line and the path: {:?}",
        w.refusals()
    );
    let err = TraceWriter::finish_writing_trace_events(&mut w).expect_err("a recording with a refused step must not finish as a success");
    assert!(err.to_string().contains("1 operation(s) were refused"), "got: {err}");
    let mut r = container(&mut w);
    assert_eq!(
        steps_read_back(&mut r),
        [(0, 5), (1, 3)],
        "both last-line steps are written, the refused one is not"
    );
}

/// With two `paths.dat` records the registered ids are 0 and 1; id 2 is the
/// first that names no path, as the new side of a change or the old one.
#[test]
fn a_reload_naming_the_id_after_the_last_registered_path_is_refused() {
    let mut w = open_reloading("one_past");
    w.register_path_with_line_count(Path::new("/a"), 5).unwrap();
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(1));
    let v = w.register_path_version(Path::new("/a"), 7).unwrap().0 as u64;
    assert_eq!(v, 1, "the version is the second record");
    let ch = |old_path_id, new_path_id| SourceReloadChange {
        old_path_id,
        new_path_id,
        generation: 2,
    };
    for (change, side) in [(ch(0, 2), "new_path_id"), (ch(2, v), "old_path_id")] {
        let err = w.register_source_reload(&[change], 0).expect_err(side);
        assert!(
            err.contains(side) && err.contains("not a registered path"),
            "the refusal names the {side}: {err}"
        );
    }
    assert_eq!(w.source_reload_count(), 0, "a refused marker is not written");
    assert_eq!(
        w.register_source_reload(&[ch(0, v)], 0),
        Ok(1),
        "the last registered id is a registered path"
    );
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(7));
    let mut r = finish(w);
    let t = read_trace_with_details(&mut r).expect("the trace reads back");
    let changed: Vec<Vec<SourceReloadChange>> = t.details.source_reloads.iter().map(|m| m.changed.clone()).collect();
    assert_eq!(changed, [vec![ch(0, v)]], "only the accepted marker is in the container");
}

/// Each accepted reload returns the next `reload_ordinal`, and
/// `source_reload_count` is how many markers the writer has written: the
/// container holds exactly that many, and a refused reload is not counted.
#[test]
fn source_reload_count_is_the_number_of_markers_written() {
    let mut w = open_reloading("counted");
    w.register_path_with_line_count(Path::new("/a"), 5).unwrap();
    assert_eq!(w.source_reload_count(), 0);
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(1));

    let v2 = w.register_path_version(Path::new("/a"), 7).unwrap().0 as u64;
    let first = SourceReloadChange {
        old_path_id: 0,
        new_path_id: v2,
        generation: 2,
    };
    assert_eq!(w.register_source_reload(&[first], 0), Ok(1));
    assert_eq!(w.source_reload_count(), 1);
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(7));

    let v3 = w.register_path_version(Path::new("/a"), 9).unwrap().0 as u64;
    let second = SourceReloadChange {
        old_path_id: v2,
        new_path_id: v3,
        generation: 3,
    };
    assert_eq!(w.register_source_reload(&[second], 1), Ok(2));
    assert_eq!(w.source_reload_count(), 2);
    assert!(w.register_source_reload(&[], 0).is_err(), "a marker with no change is refused");
    assert_eq!(w.source_reload_count(), 2, "a refused marker is not counted");
    AbstractTraceWriter::register_step(&mut w, Path::new("/a"), Line(9));

    let mut r = finish(w);
    let t = read_trace_with_details(&mut r).expect("the trace reads back");
    let markers: Vec<(u64, Vec<SourceReloadChange>)> = t.details.source_reloads.iter().map(|m| (m.reload_ordinal, m.changed.clone())).collect();
    assert_eq!(
        markers,
        [(1, vec![first]), (2, vec![second])],
        "the container holds the markers the writer counted"
    );
}

/// With no path registered there is no id a view can name; with two, id 2 is
/// the first that names none. The last registered id is accepted, and its
/// record is written at finish: `path_id`, `view_kind`, then the name, the
/// content and the map, each length-prefixed.
#[test]
fn a_source_view_of_an_unregistered_path_id_is_refused() {
    let mut w = open("views");
    let err = w
        .register_source_view(0, 1, b"a.fmt.js", b"a();\n", b"")
        .expect_err("no path is registered");
    assert!(err.contains("out of range"), "{err}");
    AbstractTraceWriter::ensure_path_id(&mut w, Path::new("/a.js"));
    let b = AbstractTraceWriter::ensure_path_id(&mut w, Path::new("/b.js")).0 as u64;
    assert_eq!(b, 1);
    let err = w.register_source_view(2, 1, b"c.fmt.js", b"c();\n", b"").expect_err("id 2 names no path");
    assert!(err.contains("path_id 2") && err.contains("out of range"), "{err}");
    assert_eq!(
        w.register_source_view(b, 1, b"b.fmt.js", b"b();\n", b"{}"),
        Ok(0),
        "the first view's index is 0"
    );
    AbstractTraceWriter::register_step(&mut w, Path::new("/b.js"), Line(1));
    let mut r = finish(w);
    let mut record = vec![1, 1, 8];
    record.extend_from_slice(b"b.fmt.js");
    record.push(5);
    record.extend_from_slice(b"b();\n");
    record.push(2);
    record.extend_from_slice(b"{}");
    assert_eq!(r.read_file("srcviews.dat").unwrap(), record, "only the accepted view is written");
}
