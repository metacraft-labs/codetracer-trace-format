//! Interning-table records (`internal-files.md` §"Interning Tables") are
//! decoded whole, or refused by name for the field that does not decode.
//!
//! * A `paths.dat` record's varints may take several bytes: a path longer than
//!   127 bytes and a line count of 128 or more read back exactly.
//! * A Layout A record (`meta.dat` bit 4) states its file's per-line column
//!   table, which the reader hands back; the record of `line_count = 0` is
//!   the conventional table, and a trace that is not column-aware has none.
//! * A Layout A record whose line lengths add up to a negative length is
//!   refused, also when the length goes negative through a delta of -2 or
//!   less.
//! * A `funcs.dat` or `types.dat` record cut short is refused, naming what
//!   the record lacks: a name or `lang_type` that runs past the record, or a
//!   `types.dat` record that ends before its `specific_info`.
//!
//! A varint read short, or a record read past its end, would hand back a
//! path, a file size, a name or a type the trace never recorded; a refusal
//! that names the field says what is wrong with the trace instead.
//!
//! Every container is a real recording written by the shipped writer. A
//! malformed record is one more record appended to the recording's own table,
//! since no writer produces one, so the recording's other records are the
//! control.

use std::path::{Path, PathBuf};

use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_types::{Line, NONE_TYPE_ID, TypeKind, ValueRecord};
use codetracer_trace_writer::column_aware::{FileTable, conventional_line_lengths};
use codetracer_trace_writer::ctfs_writer::{CtfsOutput, CtfsTraceWriter};
use codetracer_trace_writer::interning_tables::{encode_func_record, encode_type_record};
use codetracer_trace_writer::trace_writer::TraceWriter;

fn finished(mut w: CtfsTraceWriter) -> Vec<u8> {
    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
    assert!(w.refusals().is_empty(), "{:?}", w.refusals());
    w.take_container_bytes().unwrap()
}

/// A line-only recording with a call, a typed variable and two steps.
fn line_only() -> Vec<u8> {
    let mut w = CtfsTraceWriter::new("tables", &[]).with_output(CtfsOutput::Memory);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("tables")).unwrap();
    let src = PathBuf::from("/src/main.py");
    TraceWriter::start(&mut w, &src, Line(1));
    let int = TraceWriter::ensure_type_id(&mut w, TypeKind::Int, "Int");
    let helper = TraceWriter::ensure_function_id(&mut w, "helper", &src, Line(5));
    TraceWriter::register_call(&mut w, helper, vec![]);
    TraceWriter::register_step(&mut w, &src, Line(6));
    TraceWriter::register_variable_with_full_value(&mut w, "x", ValueRecord::Int { i: 7, type_id: int });
    TraceWriter::register_return(&mut w, ValueRecord::None { type_id: NONE_TYPE_ID });
    TraceWriter::register_step(&mut w, &src, Line(2));
    finished(w)
}

/// A recording under the line-count table (`meta.dat` bit 14) whose paths
/// are registered, in order, with the given line counts.
fn line_counted(paths: &[(&str, u64)]) -> Vec<u8> {
    let mut w = CtfsTraceWriter::new("counted", &[]).with_output(CtfsOutput::Memory);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("counted")).unwrap();
    w.enable_line_count_table().unwrap();
    for (path, lines) in paths {
        w.register_path_with_line_count(Path::new(path), *lines).unwrap();
    }
    TraceWriter::start(&mut w, Path::new(paths[0].0), Line(1));
    for (path, lines) in paths {
        TraceWriter::register_step(&mut w, Path::new(path), Line(*lines as i64));
    }
    finished(w)
}

/// A column-aware recording (`meta.dat` bit 4) whose paths are registered, in
/// order, with the given per-line column tables.
fn column_aware(paths: &[(&str, &[u32])]) -> Vec<u8> {
    let mut w = CtfsTraceWriter::new("columns", &[]).with_output(CtfsOutput::Memory);
    w.enable_column_aware_steps();
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("columns")).unwrap();
    for (path, line_lengths) in paths {
        w.register_path_with_line_lengths(Path::new(path), line_lengths);
    }
    TraceWriter::start(&mut w, Path::new(paths[0].0), Line(1));
    for (path, _) in paths {
        TraceWriter::register_step_with_column(&mut w, Path::new(path), Line(1), Some(Line(1)));
    }
    assert!(w.column_aware_steps_enabled() && !w.dropped_column_awareness());
    finished(w)
}

fn open(bytes: Vec<u8>) -> InterningTablesReader {
    let mut reader = CtfsReader::from_bytes(bytes).unwrap();
    InterningTablesReader::open(&mut reader)
        .unwrap()
        .expect("a recording carries the interning tables")
}

/// `bytes` with one more record, `record`, at the end of the `table` table
/// (`paths`, `funcs`, `types` or `varnames`), and that record's id.
fn with_extra_record(bytes: Vec<u8>, table: &str, record: &[u8]) -> (Vec<u8>, u64) {
    let (dat_name, off_name) = (format!("{table}.dat"), format!("{table}.off"));
    let mut reader = CtfsReader::from_bytes(bytes).unwrap();
    let mut out = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
    let mut id = None;
    for (member, mut data) in reader.members().unwrap() {
        if member == dat_name {
            data.extend_from_slice(record);
        } else if member == off_name {
            let end = u64::from_le_bytes(data[data.len() - 8..].try_into().unwrap());
            id = Some(data.len() as u64 / 8 - 1);
            data.extend_from_slice(&(end + record.len() as u64).to_le_bytes());
        }
        let h = out.add_file(&member).unwrap();
        out.write(h, &data).unwrap();
    }
    (out.finish_to_bytes().unwrap(), id.expect("the recording carries the table"))
}

fn put(v: u64, out: &mut Vec<u8>) {
    let mut v = v;
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// The record framing's varints are read whole: a 200-byte path takes a
/// two-byte `payload_len`, and the line counts 300 and 100000 take two and
/// three bytes.
#[test]
fn line_counts_and_paths_past_one_varint_byte_are_decoded_whole() {
    let long = format!("/src/{}main.rb", "nested/".repeat(27));
    assert!(long.len() >= 128, "the path's length must take two varint bytes");
    let paths = [(long.as_str(), 100_000), ("/src/util.rb", 300), ("/src/x.rb", 9)];
    let it = open(line_counted(&paths));
    assert_eq!(it.path_count(), 3);
    for (id, (path, lines)) in paths.iter().enumerate() {
        assert_eq!(it.path_str(id as u64).unwrap(), *path, "path {id}");
        assert_eq!(it.line_count(id as u64), Some(*lines), "path {id}");
    }
    assert_eq!(it.line_counts(), &[100_000, 300, 9]);
}

/// A Layout A record states its file's addressable columns per line, and the
/// reader hands that table back: as given, or the conventional one for a
/// record of `line_count = 0`, spelled out as 100000 lines of 1024 by
/// `path_line_lengths` and named by `path_file_table`. A trace that is not
/// column-aware states no table for any path.
#[test]
fn a_layout_a_record_hands_back_the_per_line_table_it_states() {
    let (given, none): (&[u32], &[u32]) = (&[4, 200, 1, 30], &[]);
    let it = open(column_aware(&[("/src/a.js", given), ("/src/b.js", none)]));
    assert!(it.is_column_aware());
    assert_eq!(it.path_str(0).unwrap(), "/src/a.js");
    assert_eq!(it.path_str(1).unwrap(), "/src/b.js");
    assert_eq!(it.path_line_lengths(0).unwrap(), given);
    assert_eq!(it.path_file_table(0).unwrap(), Some(FileTable::Lines(given.to_vec())));
    assert_eq!(it.path_line_lengths(1).unwrap(), conventional_line_lengths());
    assert_eq!(it.path_file_table(1).unwrap(), Some(FileTable::Conventional));

    let it = open(line_only());
    assert!(!it.is_column_aware());
    assert_eq!(it.path_str(0).unwrap(), "/src/main.py");
    assert_eq!(it.path_line_lengths(0).unwrap(), Vec::<u32>::new());
    assert_eq!(it.path_file_table(0).unwrap(), None);
}

/// Layout A line lengths are zigzag deltas from the previous line's length.
/// A record whose lengths are 1 and then 1 - 2 = -1 is refused, naming the
/// record and the line, by every accessor that reads it; the recording's own
/// paths still resolve.
#[test]
fn a_layout_a_line_length_that_decodes_negative_is_refused() {
    let path = b"/src/c.js";
    let mut record = Vec::new();
    put(path.len() as u64, &mut record);
    record.extend_from_slice(path);
    put(2, &mut record);
    put(zigzag(1), &mut record);
    put(zigzag(-2), &mut record);
    let table: &[u32] = &[4, 12];
    let (bytes, id) = with_extra_record(column_aware(&[("/src/a.js", table)]), "paths", &record);
    let it = open(bytes);
    assert_eq!(it.path_count() as u64, id + 1);
    assert_eq!(it.path_str(0).unwrap(), "/src/a.js", "control");

    let err = it.path(id).expect_err("line 2's length decodes to -1");
    assert!(
        err.contains(&format!("record {id}")) && err.contains("line_lengths[1]") && err.contains("negative"),
        "{err}"
    );
    assert!(it.path_str(id).is_err());
    assert!(it.path_file_table(id).is_err());
    assert!(it.path_line_lengths(id).is_err());
}

/// A `funcs.dat` record whose name runs past the record is refused, saying
/// how many bytes the name declares and how many are left — not read past
/// its end.
#[test]
fn a_funcs_dat_record_whose_name_runs_past_the_record_is_refused() {
    let mut record = Vec::new();
    encode_func_record(42, b"helper", &mut record);
    record.pop();
    let (bytes, id) = with_extra_record(line_only(), "funcs", &record);
    let it = open(bytes);
    assert!((0..id).all(|f| it.func(f).is_ok()), "control: the recording's own functions decode");

    let err = it.func(id).expect_err("the name lacks its last byte");
    assert!(err.contains("truncated") && err.contains("6-byte name with only 5 bytes left"), "{err}");
}

/// A `types.dat` record is `kind, lang_type_len, lang_type, specific_info`.
/// One whose `lang_type` runs past the record is refused as truncated, and
/// one that ends right after a whole `lang_type` is refused for its missing
/// `specific_info` — its `lang_type` is not truncated.
#[test]
fn a_types_dat_record_cut_short_is_refused_for_the_field_it_lacks() {
    let mut whole = Vec::new();
    encode_type_record(TypeKind::Int as u8, b"Int", &[], &mut whole);
    let cut_in_lang_type = whole[..whole.len() - 1].to_vec();

    let (bytes, id) = with_extra_record(line_only(), "types", &cut_in_lang_type);
    let it = open(bytes);
    assert!((0..id).all(|t| it.type_record(t).is_ok()), "control: the recording's own types decode");
    let err = it.type_record(id).expect_err("the lang_type lacks its last byte");
    assert!(
        err.contains("truncated") && err.contains("3-byte lang_type with only 2 bytes left"),
        "{err}"
    );

    let (bytes, id) = with_extra_record(line_only(), "types", &whole);
    let err = open(bytes).type_record(id).expect_err("the record has no specific_info");
    assert!(err.contains("specific_info") && !err.contains("lang_type"), "{err}");
}
