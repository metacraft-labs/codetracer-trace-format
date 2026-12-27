//! The C ABI value readers refuse a trace whose `values.dat` carries a value
//! event with a tag they do not know, exactly as the Rust split-stream reader
//! does: `trace-events.md` §"Forward Compatibility and Self-Delimiting
//! Events", item 2, holds for every reader.
//!
//! A real trace is written by the Rust writer, and one of its value records is
//! re-encoded by the writer's own value-stream encoder with a tag-42 event
//! planted between two known events. The accessors are driven through the
//! exported entry points exactly as a C host calls them, and the refusal is
//! read from `trace_writer_last_error`. The expected text is the one the Rust
//! reader gives for the same container, so the two cannot drift apart.

use std::ffi::{CStr, CString};
use std::path::{Path, PathBuf};

use codetracer_ctfs::{CtfsReader, CtfsWriter};
use codetracer_trace_types::*;
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::{ValueRecordEntry, ValueStreamEvent, encode_value_stream};

use crate::meta::ct_free_buffer;
use crate::reader::*;

/// Past every tag the readers know (0–9), so it is length-prefixed and the
/// codec frames it as `ValueStreamEvent::Unknown`.
const UNKNOWN_TAG: u8 = 42;

fn last_error() -> String {
    unsafe { CStr::from_ptr(crate::trace_writer_last_error()) }.to_string_lossy().into_owned()
}

/// A short Rust-written trace whose value records vary: steps with values,
/// value-less steps, and steps that also carry cell events, across several
/// small `values.dat` chunks.
fn write_trace(dir: &tempfile::TempDir) -> PathBuf {
    let base = dir.path().join("trace");
    let mut writer = CtfsTraceWriter::new("unknown_tag", &[]).with_values_chunk_size(4);
    TraceWriter::begin_writing_trace_events(&mut writer, &base).unwrap();
    let src = Path::new("/test/prog.rs");
    TraceWriter::start(&mut writer, src, Line(1));
    let main_fn = TraceWriter::ensure_function_id(&mut writer, "main", src, Line(1));
    let int_type = TraceWriter::ensure_type_id(&mut writer, TypeKind::Int, "Int");
    let int_value = |i: i64| ValueRecord::Int { i, type_id: int_type };
    TraceWriter::register_call(&mut writer, main_fn, vec![]);
    for ln in 2..=12i64 {
        TraceWriter::register_step(&mut writer, src, Line(ln));
        if ln % 3 == 0 {
            continue;
        }
        TraceWriter::register_variable_with_full_value(&mut writer, "x", int_value(ln));
        if ln % 5 == 0 {
            TraceWriter::register_cell_value(&mut writer, Place(ln), int_value(ln + 1));
            TraceWriter::assign_cell(&mut writer, Place(ln), int_value(ln + 2));
        }
    }
    TraceWriter::register_return(&mut writer, ValueRecord::None { type_id: NONE_TYPE_ID });
    TraceWriter::finish_writing_trace_events(&mut writer).unwrap();
    base.with_extension("ct")
}

/// The trace's value records, and the index of the first record that holds a
/// `StepValues` event and at least one more event, so an event can be planted
/// between two known ones in a step that has values to return.
fn records_with_values_and_more(ct: &Path) -> (Vec<ValueRecordEntry>, u64) {
    let mut vs = codetracer_trace_reader::value_stream_reader::open_value_stream(ct).unwrap().unwrap();
    let records = vs.read_all().unwrap();
    let at = records
        .iter()
        .position(|r| r.events.len() >= 2 && matches!(r.events.first(), Some(ValueStreamEvent::StepValues { values }) if !values.is_empty()))
        .expect("the fixture trace has a record with step values and another event");
    (records, at as u64)
}

/// Copy the container at `ct` to `name`, with `values.dat`/`values.idx`
/// re-encoded from `records` by the writer's own encoder; every other member
/// is copied byte for byte.
fn rewrite_values(ct: &Path, name: &str, records: &[ValueRecordEntry]) -> PathBuf {
    let mut r = CtfsReader::open(ct).unwrap();
    let chunk_size = {
        let idx = r.read_file("values.idx").unwrap();
        u32::from_le_bytes(idx[..4].try_into().unwrap()) as usize
    };
    let encoded = encode_value_stream(records, chunk_size, 3).unwrap();
    let out = ct.with_file_name(name);
    let mut c = CtfsWriter::create(&out, r.block_size(), 63).unwrap();
    for member in r.list_files() {
        let bytes = match member.as_str() {
            "values.dat" => encoded.dat.clone(),
            "values.idx" => encoded.idx.clone(),
            _ => r.read_file(&member).unwrap(),
        };
        let h = c.add_file(&member).unwrap();
        c.write(h, &bytes).unwrap();
    }
    c.close().unwrap();
    out
}

fn open(ct: &Path) -> *mut TraceReader {
    let path = CString::new(ct.to_str().unwrap()).unwrap();
    let h = unsafe { ct_reader_open(path.as_ptr()) };
    assert!(!h.is_null(), "ct_reader_open: {}", last_error());
    h
}

/// What each C ABI value reader gives for step `n`: `Ok` with what it
/// returned, or `Err` with the error it reported.
fn read_step_every_way(h: *mut TraceReader, n: u64) -> [(&'static str, Result<String, String>); 3] {
    crate::trace_writer_clear_last_error();
    let mut len = 0usize;
    let json = unsafe { ct_reader_values(h, n, &mut len) };
    let values = if json.is_null() {
        Err(last_error())
    } else {
        let text = String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(json, len) }).into_owned();
        unsafe { ct_free_buffer(json) };
        Ok(text)
    };

    // The count's failure value, 0, is also a valid count: the error buffer,
    // cleared first, tells them apart.
    crate::trace_writer_clear_last_error();
    let count = unsafe { ct_reader_step_value_count(h, n) };
    let counted = match last_error() {
        e if e.is_empty() => Ok(count.to_string()),
        e => Err(e),
    };

    crate::trace_writer_clear_last_error();
    let (mut name, mut tid, mut data, mut data_len) = (0u64, 0u64, std::ptr::null_mut::<u8>(), 0usize);
    let first = match unsafe { ct_reader_step_value(h, n, 0, &mut name, &mut tid, &mut data, &mut data_len) } {
        0 => {
            let bytes = unsafe { std::slice::from_raw_parts(data, data_len) }.to_vec();
            unsafe { ct_free_buffer(data) };
            Ok(format!("varname {name}, type {tid}, {bytes:02x?}"))
        }
        _ => Err(last_error()),
    };

    [
        ("ct_reader_values", values),
        ("ct_reader_step_value_count", counted),
        ("ct_reader_step_value", first),
    ]
}

/// A step whose value record carries a tag-42 event is refused by every C ABI
/// value reader, through `trace_writer_last_error`, with the text the Rust
/// reader refuses the same trace with: the stream, the record, the event, the
/// tag and the versions the trace names. Nothing of the step is returned.
#[test]
fn an_unknown_value_event_tag_is_refused_by_the_c_abi_value_readers() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_trace(&dir);
    let (mut records, at) = records_with_values_and_more(&ct);
    records[at as usize].events.insert(
        1,
        ValueStreamEvent::Unknown {
            tag: UNKNOWN_TAG,
            payload: vec![0xAA, 0xBB, 0xCC],
        },
    );
    let refused = rewrite_values(&ct, "unknown-tag.ct", &records);

    let rust_refusal = match codetracer_trace_reader::split_stream_reader::read_trace_from_split_streams(&mut CtfsReader::open(&refused).unwrap()) {
        Ok(events) => panic!("the Rust reader read a trace with a tag-{UNKNOWN_TAG} value event: {events:?}"),
        Err(e) => e,
    };
    assert!(
        rust_refusal.contains(&format!("record {at} carries")) && rust_refusal.contains(&format!("tag {UNKNOWN_TAG}")),
        "the Rust reader refused the trace for another reason: {rust_refusal}"
    );

    let h = open(&refused);
    for (entry, result) in read_step_every_way(h, at) {
        match result {
            Ok(got) => panic!("{entry}: step {at}, whose value record carries a tag-{UNKNOWN_TAG} event, was read: {got}"),
            Err(e) => assert_eq!(e, rust_refusal, "{entry}: the refusal differs from the Rust reader's"),
        }
    }
    unsafe { ct_reader_close(h) };
}

/// The control: the same trace re-encoded through the same path with known
/// tags only reads over the C ABI, and gives the values of the writer's own
/// trace.
#[test]
fn a_trace_with_known_value_event_tags_only_still_reads_over_the_c_abi() {
    let dir = tempfile::tempdir().unwrap();
    let ct = write_trace(&dir);
    let (records, at) = records_with_values_and_more(&ct);
    let control = rewrite_values(&ct, "known-tags.ct", &records);

    let (original, reencoded) = (open(&ct), open(&control));
    for ((entry, got), (_, want)) in read_step_every_way(reencoded, at).into_iter().zip(read_step_every_way(original, at)) {
        let got = got.unwrap_or_else(|e| panic!("{entry}: the known-tags control was refused: {e}"));
        let want = want.unwrap_or_else(|e| panic!("{entry}: the writer's own trace was refused: {e}"));
        assert_eq!(got, want, "{entry}: the re-encoded control reads differently from the writer's trace");
        assert_ne!(got, "[]", "{entry}: step {at} of the control has no values");
        assert_ne!(got, "0", "{entry}: step {at} of the control has no values");
    }
    unsafe { ct_reader_close(original) };
    unsafe { ct_reader_close(reencoded) };
}
