//! The annotation documents a host reads from a container on disk: the span
//! stream (settled or every record), the line-hit index, the correlation
//! index and its lookups, and the marker labels. Each is the JSON the
//! records it was written from describe, any text escaped so that it parses
//! back to the text written, and a member the container lacks is reported as
//! absent, not as an empty document.
//!
//! No mocks: recorded through the exported writer, written to a temporary
//! file, read through the exported document calls.

use std::ffi::CString;
use std::ptr::{null, null_mut};

use serde_json::{Value, json};

use crate::annotations::*;
use crate::test_support::*;
use crate::writer::*;

const MAIN: &str = "/src/main.py";
/// `SPAN_FLAG_OPEN`.
const OPEN: u8 = 0x01;
/// `SPAN_STATUS_ERROR`, the last status.
const ERROR: u8 = 2;
/// The structural bit `shares_timeline`.
const SHARES_TIMELINE: u8 = 0x02;
/// A label with a quote, a backslash and an ASCII control character.
const LABEL: &str = "say \"hi\"\\ \u{1f}end";

/// A container written to a file, removed with its directory.
struct OnDisk {
    _dir: tempfile::TempDir,
    path: CString,
}

fn on_disk(container: &[u8]) -> OnDisk {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("trace.ct");
    std::fs::write(&p, container).unwrap();
    OnDisk {
        path: c(p.to_str().unwrap()),
        _dir: dir,
    }
}

/// A document read: its return code, and the document when there is one.
fn document(read: impl FnOnce(*mut *mut u8, *mut usize) -> i32) -> (i32, Option<Value>) {
    let (mut buf, mut len) = (null_mut(), usize::MAX);
    let rc = read(&mut buf, &mut len);
    if rc != 0 {
        assert!(buf.is_null() && len == 0, "no document with rc {rc}");
        return (rc, None);
    }
    (rc, Some(take_json(buf, len)))
}

fn spans(c: &OnDisk, settled: i32) -> Value {
    let mut len = 0usize;
    let p = unsafe { ct_spans_json(c.path.as_ptr(), settled, &mut len) };
    take_json(p, len)
}

fn register_span(h: *mut TraceWriterHandle, span_id: u64, flags: u8, status: u8, label: &str, structural: u8) -> i32 {
    let (span_type, label) = (c("http"), CString::new(label).unwrap());
    // An open span has no end yet.
    let (end_wall_ns, end_step) = if flags & OPEN != 0 { (0, 0) } else { (200, 1) };
    unsafe {
        trace_writer_register_span(
            h,
            span_id,
            0,
            flags,
            status,
            100,
            end_wall_ns,
            0,
            0,
            0,
            end_step,
            null(),
            null(),
            span_type.as_ptr(),
            label.as_ptr(),
            structural,
            null(),
            null(),
            0,
        )
    }
}

/// A recording with a span recorded open and then settled with an error,
/// and two steps.
fn with_spans() -> Vec<u8> {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
    }
    assert_eq!(register_span(h, 1, OPEN, 0, LABEL, SHARES_TIMELINE), 0, "{}", last_error());
    assert_eq!(
        register_span(h, 1, 0, ERROR, LABEL, SHARES_TIMELINE),
        0,
        "the error status: {}",
        last_error()
    );
    assert_eq!(register_span(h, 2, 0, ERROR + 1, "bad", 0), 1);
    assert!(last_error().contains("invalid status 3"), "{}", last_error());
    close_to_bytes(h)
}

#[test]
fn every_span_record_reads_back_in_append_order_and_settled_last_wins() {
    let c = on_disk(&with_spans());
    let all = spans(&c, 0);
    let all = all.as_array().unwrap();
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(
        (&all[0]["is_open"], &all[0]["is_external"], &all[0]["status"]),
        (&json!(true), &json!(false), &json!(0))
    );
    assert_eq!((&all[1]["is_open"], &all[1]["status"]), (&json!(false), &json!(ERROR)));
    let settled = spans(&c, 1);
    let settled = settled.as_array().unwrap();
    assert_eq!(settled.len(), 1, "{settled:?}");
    let span = &settled[0];
    assert_eq!(
        (&span["span_id"], &span["is_open"], &span["status"]),
        (&json!(1), &json!(false), &json!(ERROR))
    );
    assert_eq!(span["label"], LABEL, "the label parses back to the text written");
    assert_eq!(
        (
            &span["contiguous_on_one_thread"],
            &span["shares_timeline"],
            &span["concurrent_with_siblings"]
        ),
        (&json!(false), &json!(true), &json!(false))
    );
}

/// Markers on a recording that keeps no line-hit index: `label` interned,
/// then a boundary crossing declared while step 1 is buffered and another
/// after the return that wrote step 2, then a span covered at step 2.
fn with_markers(label: &[u8]) -> (Vec<u8>, u64) {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    let mut id = u64::MAX;
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        assert_eq!(trace_writer_ensure_marker_id(h, label.as_ptr(), label.len(), &mut id), 0);
    }
    let mark = |key: &[u8]| unsafe {
        let (boundary, direction) = (b"http", b"send");
        trace_writer_mark_correlation_by_id(
            h,
            id,
            boundary.as_ptr(),
            boundary.len(),
            direction.as_ptr(),
            direction.len(),
            key.as_ptr(),
            key.len(),
            null(),
            0,
            null(),
            0,
            null(),
            0,
            null(),
            0,
        )
    };
    unsafe { trace_writer_register_step(h, main.as_ptr(), 2) };
    assert_eq!(mark(b"key-1"), 0, "{}", last_error());
    unsafe {
        trace_writer_register_step(h, main.as_ptr(), 3);
        trace_writer_register_return(h);
    }
    assert_eq!(mark(b"key-2"), 0, "{}", last_error());
    let (trace_id, span_id) = ([7u8; 16], [9u8; 8]);
    let rc = unsafe { trace_writer_mark_span_coverage(h, trace_id.as_ptr(), 16, span_id.as_ptr(), 8, 1_000, 2_000) };
    assert_eq!(rc, 0, "{}", last_error());
    (close_to_bytes(h), id)
}

/// Each correlation entry carries the step it was declared at as its geid
/// (the buffered step, else the last one written) and thread 0.
#[test]
fn a_correlation_entry_is_at_the_step_it_was_declared_at() {
    let (container, _) = with_markers(b"m");
    let c = on_disk(&container);
    let (rc, doc) = document(|b, l| unsafe { ct_correlation_index_json(c.path.as_ptr(), b, l) });
    assert_eq!(rc, 0, "{}", last_error());
    let doc = doc.unwrap();
    let mut entries: Vec<(u64, u64, u64)> = doc
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["kind"].as_u64().unwrap(), e["geid"].as_u64().unwrap(), e["thread_id"].as_u64().unwrap()))
        .collect();
    entries.sort();
    assert_eq!(entries, [(0, 2, 0), (1, 1, 0), (1, 2, 0)], "{doc}");
}

/// A boundary lookup finds the crossing for its key; a span lookup finds the
/// covered span, and refuses ids that are not 16 and 8 bytes.
#[test]
fn the_correlation_lookups_find_what_was_declared() {
    let (container, id) = with_markers(b"m");
    let c = on_disk(&container);
    let key = b"key-1";
    let (rc, hits) = document(|b, l| unsafe { ct_correlation_lookup_boundary(c.path.as_ptr(), id, key.as_ptr(), key.len(), b, l) });
    assert_eq!(rc, 0, "{}", last_error());
    let hits = hits.unwrap();
    assert_eq!(hits.as_array().unwrap().len(), 1, "{hits}");
    assert_eq!((&hits[0]["kind"], &hits[0]["geid"]), (&json!(1), &json!(1)));

    let (trace_id, span_id) = ([7u8; 16], [9u8; 8]);
    let lookup = |trace_len: usize, span_len: usize| {
        document(|b, l| unsafe { ct_correlation_lookup_span(c.path.as_ptr(), trace_id.as_ptr(), trace_len, span_id.as_ptr(), span_len, b, l) })
    };
    let (rc, hits) = lookup(16, 8);
    assert_eq!(rc, 0, "{}", last_error());
    let hits = hits.unwrap();
    assert_eq!(hits.as_array().unwrap().len(), 1, "{hits}");
    assert_eq!(
        (&hits[0]["kind"], &hits[0]["geid"], &hits[0]["wall_time_unix_ns"]),
        (&json!(0), &json!(2), &json!(1_000))
    );
    for (trace_len, span_len) in [(16, 7), (15, 8)] {
        assert_eq!(lookup(trace_len, span_len).0, -1, "ids of {trace_len} and {span_len} bytes");
        assert!(last_error().contains("trace_id must be 16 bytes and span_id 8"), "{}", last_error());
    }
}

/// A marker label reads back as the lowercase hex of its bytes, two digits
/// a byte.
#[test]
fn a_marker_label_is_the_hex_of_its_bytes() {
    let (container, _) = with_markers(&[0x01, 0xab, 0x00, 0x7f]);
    let c = on_disk(&container);
    let (rc, labels) = document(|b, l| unsafe { ct_marker_labels_json(c.path.as_ptr(), b, l) });
    assert_eq!(rc, 0, "{}", last_error());
    assert_eq!(labels.unwrap(), json!(["01ab007f"]));
}

/// A container that keeps no line-hit index, no correlation index and no
/// marker reports each as absent (1), with no document.
#[test]
fn a_member_the_container_lacks_is_absent() {
    let c = on_disk(&with_spans());
    for (what, read) in [
        (
            "linehits",
            ct_linehits_json as unsafe extern "C" fn(*const std::os::raw::c_char, *mut *mut u8, *mut usize) -> i32,
        ),
        ("correlation index", ct_correlation_index_json),
        ("marker labels", ct_marker_labels_json),
    ] {
        assert_eq!(document(|b, l| unsafe { read(c.path.as_ptr(), b, l) }), (1, None), "{what}");
    }
}

/// With the line-hit index kept, each position lists the steps at it.
#[test]
fn the_line_hit_index_lists_the_steps_at_each_position() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        assert_eq!(trace_writer_enable_linehits(h), 0, "{}", last_error());
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 3);
        trace_writer_register_step(h, main.as_ptr(), 1);
    }
    let c = on_disk(&close_to_bytes(h));
    let (rc, hits) = document(|b, l| unsafe { ct_linehits_json(c.path.as_ptr(), b, l) });
    assert_eq!(rc, 0, "{}", last_error());
    assert_eq!(hits.unwrap(), json!([{"position": 0, "steps": [0, 2]}, {"position": 2, "steps": [1]}]));
}
