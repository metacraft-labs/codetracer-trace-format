//! The members a recording may carry beside its streams to answer lookups
//! without scanning them -- `linehits.tc`, `corrmark.ns` and the marker
//! labels `markers.dat` / `markers.off` -- as `correlation_reader` opens them:
//! `Ok(None)` when the container has no such member (for the correlation
//! index, "not indexed", which a consumer must not report as "covers
//! nothing"), what the writer recorded when it is there, and an error naming
//! the member when it is there but malformed.
//!
//! Every container is a real recording by the shipped `CtfsTraceWriter`. A
//! malformed member is made by replacing that member's bytes, and nothing
//! else, in a copy of the recording.

use std::path::{Path, PathBuf};

use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};
use codetracer_trace_reader::correlation_reader::{
    CORRMARK_FILE_NAME, CorrelationMarker, LINEHITS_FILE_NAME, marker_labels, open_correlation_index, open_line_hits,
};
use codetracer_trace_types::Line;
use codetracer_trace_writer::ctfs_writer::{CtfsOutput, CtfsTraceWriter};
use codetracer_trace_writer::trace_writer::TraceWriter;

const TRACE: [u8; 16] = *b"trace-id-0123456";
const SPAN: [u8; 8] = *b"span-id1";

/// A short recording: the entry step on line 1, then steps on lines 2, 3, 2
/// and 2 of one file, with `declare` called on the writer after them. Its
/// line-hit index is kept when `line_hits` is set.
fn recording(line_hits: bool, declare: impl FnOnce(&mut CtfsTraceWriter)) -> Vec<u8> {
    let mut w = CtfsTraceWriter::new("correlation", &[]).with_output(CtfsOutput::Memory);
    if line_hits {
        w.enable_line_hits();
    }
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("correlation")).unwrap();
    let src = PathBuf::from("/src/correlation.py");
    TraceWriter::start(&mut w, &src, Line(1));
    for line in [2, 3, 2, 2] {
        TraceWriter::register_step(&mut w, &src, Line(line));
    }
    declare(&mut w);
    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
    w.take_container_bytes().unwrap()
}

/// Three labels, the second one empty, and the first one asked for again:
/// `markers.dat` is `alphagamma` and `markers.off` is `0, 5, 5, 10`.
fn declare_labels(w: &mut CtfsTraceWriter) {
    assert_eq!(w.ensure_marker_id("alpha").unwrap(), 0);
    assert_eq!(w.ensure_marker_id("").unwrap(), 1);
    assert_eq!(w.ensure_marker_id("gamma").unwrap(), 2);
    assert_eq!(w.ensure_marker_id("alpha").unwrap(), 0, "a label is interned once");
}

fn labelled() -> Vec<u8> {
    recording(false, declare_labels)
}

fn container(bytes: Vec<u8>) -> CtfsReader {
    CtfsReader::from_bytes(bytes).unwrap()
}

/// `bytes` with member `name` holding `content` instead, or without the
/// member when `content` is `None`. Every other member is copied as it is.
fn with_member_replaced(bytes: Vec<u8>, name: &str, content: Option<&[u8]>) -> Vec<u8> {
    let members = container(bytes).members().unwrap();
    assert!(members.iter().any(|(member, _)| member == name), "the recording carries {name}");
    let mut out = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
    for (member, data) in members {
        let data = match (member == name, content) {
            (false, _) => data,
            (true, Some(replacement)) => replacement.to_vec(),
            (true, None) => continue,
        };
        let h = out.add_file(&member).unwrap();
        out.write(h, &data).unwrap();
    }
    out.finish_to_bytes().unwrap()
}

/// `markers.off` spelling `offsets`.
fn offsets(offsets: &[u64]) -> Vec<u8> {
    offsets.iter().flat_map(|o| o.to_le_bytes()).collect()
}

/// The labels of `labelled()` with `markers.off` replaced by `off`.
fn labels_with_off(off: &[u8]) -> Result<Option<Vec<Vec<u8>>>, String> {
    marker_labels(&mut container(with_member_replaced(labelled(), "markers.off", Some(off))))
}

fn assert_refused_naming(result: Result<Option<Vec<Vec<u8>>>, String>, member: &str, what: &str) {
    match result {
        Ok(labels) => panic!("{what} was read: {labels:?}"),
        Err(e) => assert!(e.contains(member), "{what} was refused without naming {member}: {e}"),
    }
}

#[test]
fn a_recording_that_kept_no_index_and_declared_no_marker_has_none_of_them() {
    let mut c = container(recording(false, |_| {}));
    assert!(!c.list_files().is_empty(), "the recording has its streams");
    assert!(open_line_hits(&mut c).unwrap().is_none());
    assert!(open_correlation_index(&mut c).unwrap().is_none(), "not indexed");
    assert!(marker_labels(&mut c).unwrap().is_none());
}

#[test]
fn marker_labels_come_back_in_id_order_as_the_bytes_declared() {
    let labels = marker_labels(&mut container(labelled())).unwrap().expect("labels were declared");
    assert_eq!(labels, [b"alpha".to_vec(), Vec::new(), b"gamma".to_vec()]);
}

#[test]
fn a_label_table_whose_offsets_are_consistent_is_read_as_they_say() {
    // Control for the refusals below: a hand-written `markers.off` that ends
    // at the data's length is read like the writer's.
    assert_eq!(
        labels_with_off(&offsets(&[0, 3, 10])).unwrap().unwrap(),
        [b"alp".to_vec(), b"hagamma".to_vec()]
    );
    assert_eq!(labels_with_off(&offsets(&[0, 10])).unwrap().unwrap(), [b"alphagamma".to_vec()]);
}

#[test]
fn marker_labels_without_markers_off_are_refused() {
    let bytes = with_member_replaced(labelled(), "markers.off", None);
    assert_refused_naming(marker_labels(&mut container(bytes)), "markers.off", "markers.dat without markers.off");
}

#[test]
fn a_markers_off_that_is_not_whole_offsets_is_refused() {
    // Whole offsets that would read as the writer's, and three bytes more.
    let mut off = offsets(&[0, 5, 5, 10]);
    off.extend_from_slice(&[0, 0, 0]);
    assert_refused_naming(labels_with_off(&off), "markers.off", "a 35-byte markers.off");
    assert_refused_naming(labels_with_off(&off[..7]), "markers.off", "a 7-byte markers.off");
}

#[test]
fn an_empty_markers_off_is_refused() {
    assert_refused_naming(labels_with_off(&[]), "markers.off", "an empty markers.off");
}

#[test]
fn a_markers_off_that_does_not_start_at_zero_is_refused() {
    assert_refused_naming(labels_with_off(&offsets(&[1, 5, 5, 10])), "markers.off", "a first offset of 1");
}

#[test]
fn a_markers_off_whose_offsets_go_backwards_is_refused() {
    assert_refused_naming(labels_with_off(&offsets(&[0, 5, 3, 10])), "markers.off", "offsets 5 then 3");
}

#[test]
fn a_markers_off_offset_past_the_data_is_refused() {
    assert_refused_naming(labels_with_off(&offsets(&[0, 5, 11, 10])), "markers.off", "an offset of 11 into 10 bytes");
    assert_refused_naming(labels_with_off(&offsets(&[0, 5, 5, 11])), "markers.off", "a last offset of 11");
}

#[test]
fn a_markers_off_that_does_not_end_at_the_data_length_is_refused() {
    assert_refused_naming(labels_with_off(&offsets(&[0, 5, 5, 9])), "markers.off", "a last offset of 9");
    assert_refused_naming(labels_with_off(&offsets(&[0])), "markers.off", "no label for 10 bytes");
    let longer = with_member_replaced(labelled(), "markers.dat", Some(b"alphagamma!"));
    assert_refused_naming(marker_labels(&mut container(longer)), "markers.off", "a byte past the last label");
}

#[test]
fn line_hits_list_the_steps_that_executed_each_position_in_recording_order() {
    let mut c = container(recording(true, |_| {}));
    let hits = open_line_hits(&mut c).unwrap().expect("the index was kept");
    // Lines 1, 2 and 3 of one file, in line order.
    let positions = hits.positions();
    assert_eq!(positions.len(), 3);
    assert_eq!(hits.position_count(), 3);
    let lists: Vec<Vec<u64>> = positions.iter().map(|&p| hits.hits(p).unwrap().expect("a hit position")).collect();
    let (line1, line2, line3) = (&lists[0], &lists[1], &lists[2]);
    assert_eq!((line1.len(), line2.len(), line3.len()), (1, 3, 1));
    // Steps on lines 1, 2, 3, 2, 2.
    assert!(
        line1[0] < line2[0] && line2[0] < line3[0] && line3[0] < line2[1] && line2[1] < line2[2],
        "{lists:?}"
    );
    assert_eq!(hits.hits(positions[2] + 1).unwrap(), None, "no step executed line 4");
}

#[test]
fn the_correlation_index_confirms_each_covered_span_and_boundary_crossing() {
    let mut boundary = None;
    let bytes = recording(false, |w| {
        w.register_span_coverage(&TRACE, &SPAN, 111, 222, 9, false, Some(1)).unwrap();
        w.register_span_coverage(&TRACE, &SPAN, 333, 444, 9, true, Some(3)).unwrap();
        w.register_correlation_marker("send", "http.request", "req-42", "", "", "", "", Some(2))
            .unwrap();
        boundary = Some(w.ensure_marker_id("http.request").unwrap());
    });
    let marker_id = boundary.unwrap();
    let mut c = container(bytes);
    let index = open_correlation_index(&mut c).unwrap().expect("indexed");

    assert_eq!(
        index.lookup_span(&TRACE, &SPAN).unwrap(),
        [
            CorrelationMarker::span(&TRACE, &SPAN, 111, 222, 1, 9, false),
            CorrelationMarker::span(&TRACE, &SPAN, 333, 444, 3, 9, true),
        ]
    );
    assert!(
        index.lookup_span(&TRACE, b"span-id2").unwrap().is_empty(),
        "indexed, and covers no other span"
    );
    assert_eq!(
        index.lookup_boundary(marker_id, b"req-42").unwrap(),
        [CorrelationMarker::boundary(marker_id, b"req-42", false, 2, 0)]
    );
    assert!(index.lookup_boundary(marker_id, b"req-43").unwrap().is_empty());
    assert_eq!(index.entries().unwrap().len(), 3);
    assert_eq!(marker_labels(&mut c).unwrap().expect("the crossing's label"), [b"http.request".to_vec()]);
}

#[test]
fn a_malformed_line_hit_index_is_refused_naming_it() {
    let bytes = with_member_replaced(recording(true, |_| {}), LINEHITS_FILE_NAME, Some(b"not a namespace"));
    let err = open_line_hits(&mut container(bytes)).unwrap_err();
    assert!(err.contains(LINEHITS_FILE_NAME), "{err}");
}

#[test]
fn a_malformed_correlation_index_is_refused_naming_it() {
    let declare = |w: &mut CtfsTraceWriter| w.register_span_coverage(&TRACE, &SPAN, 1, 2, 3, false, None).unwrap();
    let bytes = with_member_replaced(recording(false, declare), CORRMARK_FILE_NAME, Some(b"not a namespace"));
    let err = open_correlation_index(&mut container(bytes)).unwrap_err();
    assert!(err.contains(CORRMARK_FILE_NAME), "{err}");
}
