//! The container members a recorder writes through the Nim-backed writer read
//! back through the library's own member readers: line hits only when they
//! were enabled, correlation markers by boundary key and by span coverage,
//! span flags and structure bits, crossings that settle when they end, and
//! containers created and appended to directly. The `meta.dat` blocks are
//! accepted until the first record and refused after it, path versions and
//! source reloads get their ids and ordinals, and the recorded argv and the
//! compact profile reach the container.
//!
//! No mocks: the production Nim writer and readers through their C ABI.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::{Line, PathId};
use codetracer_trace_writer_nim::{
    container_append_files, container_create, lookup_correlation_boundary_json, lookup_correlation_span_json, read_correlation_index_json,
    read_line_hits_json, read_marker_labels_json, read_span_stream_json, read_span_types_json, MemberAnswer, NimMcrFields, NimTraceReaderHandle,
    NimTraceWriter, SourceReloadChange, SpanRecord, TraceEventsFileFormat, SPAN_STATUS_OK,
};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

const SRC: &str = "/src/app.py";

fn src() -> &'static Path {
    Path::new(SRC)
}

fn three_steps(w: &mut NimTraceWriter) {
    w.register_step(src(), Line(2));
    w.register_step(src(), Line(3));
    w.register_step(src(), Line(4));
}

/// Writes a trace with `build` to `<dir>/<program>.ct` and returns that path.
fn trace_file(dir: &Path, program: &str, build: impl FnOnce(&mut NimTraceWriter)) -> PathBuf {
    let mut w = NimTraceWriter::new(program, &[], TraceEventsFileFormat::Ctfs);
    w.begin_writing_trace_events(&dir.join("trace.json")).expect("begin events");
    build(&mut w);
    w.close().expect("close");
    assert_eq!(w.discarded_record_total(), 0, "{:?}", w.discarded_record_counts());
    let ct = dir.join(format!("{program}.ct"));
    assert!(ct.exists(), "{}", ct.display());
    ct
}

/// Builds a trace in memory with `build` and returns the container bytes.
fn container(program: &str, args: &[String], build: impl FnOnce(&mut NimTraceWriter)) -> Vec<u8> {
    let mut w = NimTraceWriter::new(program, args, TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");
    build(&mut w);
    w.close().expect("close");
    w.container_bytes().expect("an in-memory writer has its container after close")
}

fn document(answer: MemberAnswer) -> serde_json::Value {
    match answer {
        MemberAnswer::Document(json) => serde_json::from_str(&json).expect("the member reader answers JSON"),
        other => panic!("expected a document, got {other:?}"),
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|window| window == needle)
}

#[test]
fn line_hits_are_kept_only_when_enabled() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let with_hits = trace_file(dir.path(), "with_hits", |w| {
        w.enable_line_hits().expect("enable_line_hits");
        three_steps(w);
    });
    let without_hits = trace_file(dir.path(), "without_hits", three_steps);

    let hits = document(read_line_hits_json(&with_hits));
    let steps: usize = hits
        .as_array()
        .expect("an array of positions")
        .iter()
        .map(|position| position["steps"].as_array().expect("steps").len())
        .sum();
    assert_eq!(steps, 3, "{hits}");
    assert_eq!(read_line_hits_json(&without_hits), MemberAnswer::Absent);
}

#[test]
fn a_created_container_takes_appended_members() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let ct = dir.path().join("made.ct");

    container_create(&ct, 0).expect("container_create");
    assert!(ct.exists());
    assert_eq!(read_line_hits_json(&ct), MemberAnswer::Absent, "a new container has no members");

    container_append_files(&ct, &[("linehits.tc", b"not really a line-hit index")]).expect("append");
    assert_ne!(read_line_hits_json(&ct), MemberAnswer::Absent, "the appended member is there");

    let err = container_append_files(&ct, &[("bad\0name", b"x")]).expect_err("a NUL cannot cross the C ABI");
    assert!(err.to_string().contains("NUL"), "{err}");
}

#[test]
fn correlation_markers_are_recorded_and_found_by_key() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let mut ids = (0, 0);
    let ct = trace_file(dir.path(), "markers", |w| {
        w.register_step(src(), Line(2));
        let http = w.ensure_marker_id("http").expect("ensure_marker_id");
        let grpc = w.ensure_marker_id("grpc").expect("ensure_marker_id");
        assert_eq!(w.ensure_marker_id("http").expect("ensure_marker_id"), http, "interning is stable");
        assert_ne!(http, grpc);
        w.mark_correlation_by_id(http, "http", "recv", "req-42", "GET /", "incoming request", "request_id", "route")
            .expect("mark_correlation_by_id");
        w.mark_correlation("send", "grpc", "call-7", "", "", "", "").expect("mark_correlation");
        w.register_step(src(), Line(3));
        ids = (http, grpc);
    });
    let (http, grpc) = ids;

    let r = NimTraceReaderHandle::open(ct.to_str().expect("utf-8 path")).expect("open");
    assert_eq!(r.event_count(), 2, "each crossing is an event");
    let by_id: serde_json::Value = serde_json::from_slice(&r.event_metadata(0).expect("metadata")).expect("JSON");
    assert_eq!(by_id["marker_id"], http);
    assert_eq!(by_id["direction"], "recv");
    assert_eq!(by_id["key_value"], "req-42");
    assert_eq!(by_id["show_value"], "GET /");
    let by_label: serde_json::Value = serde_json::from_slice(&r.event_metadata(1).expect("metadata")).expect("JSON");
    assert_eq!(by_label["marker_id"], grpc, "the label was interned to the id ensure_marker_id returned");
    assert_eq!(by_label["key_value"], "call-7");

    let hits = document(lookup_correlation_boundary_json(&ct, http, b"req-42"));
    assert_eq!(hits.as_array().expect("hits").len(), 1, "{hits}");
    let misses = document(lookup_correlation_boundary_json(&ct, http, b"GET /"));
    assert_eq!(misses.as_array().expect("hits").len(), 0, "the shown value is not the key: {misses}");
    let labels = document(read_marker_labels_json(&ct));
    assert_eq!(labels, serde_json::json!(["68747470", "67727063"]), "the labels, as hex");
}

#[test]
fn span_coverage_is_found_by_its_wire_ids() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let trace_id = [0x11; 16];
    let span_id = [0x22; 8];
    let hex_trace_id: [u8; 16] = [
        0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36,
    ];
    let hex_span_id: [u8; 8] = [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7];
    let ct = trace_file(dir.path(), "coverage", |w| {
        w.register_step(src(), Line(2));
        w.mark_span_coverage(&trace_id, &span_id, 1_700_000_000_000_000_000, 5)
            .expect("mark_span_coverage");
        w.mark_span_coverage_hex("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7", 1_700_000_000_000_000_001, 6)
            .expect("mark_span_coverage_hex");
        w.register_step(src(), Line(3));
    });

    let index = document(read_correlation_index_json(&ct));
    assert_eq!(index.as_array().expect("entries").len(), 2, "{index}");
    for (trace, span) in [(trace_id, span_id), (hex_trace_id, hex_span_id)] {
        let hits = document(lookup_correlation_span_json(&ct, &trace, &span));
        assert_eq!(hits.as_array().expect("hits").len(), 1, "{hits}");
    }
}

fn span(span_id: u64, span_type: &str, label: &str) -> SpanRecord {
    SpanRecord {
        span_id,
        status: SPAN_STATUS_OK,
        start_wall_ns: 1_000,
        end_wall_ns: 2_000,
        start_step: 0,
        end_step: 2,
        span_type: span_type.to_string(),
        label: label.to_string(),
        ..SpanRecord::default()
    }
}

#[test]
fn span_flags_and_structure_bits_read_back() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let ct = trace_file(dir.path(), "spans", |w| {
        three_steps(w);
        w.register_span(&SpanRecord {
            is_external: true,
            external_recording: "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb".to_string(),
            external_path: "child.ct".to_string(),
            contiguous_on_one_thread: true,
            shares_timeline: true,
            ..span(1, "process", "child")
        })
        .expect("register_span");
        w.register_span(&SpanRecord {
            concurrent_with_siblings: true,
            ..span(2, "web-request", "GET /")
        })
        .expect("register_span");
    });

    let spans = serde_json::from_str::<serde_json::Value>(&read_span_stream_json(&ct, true).expect("spans")).expect("JSON");
    let spans = spans.as_array().expect("an array of spans");
    assert_eq!(spans.len(), 2);
    let bits = |s: &serde_json::Value| {
        (
            s["is_external"].as_bool(),
            s["contiguous_on_one_thread"].as_bool(),
            s["shares_timeline"].as_bool(),
            s["concurrent_with_siblings"].as_bool(),
        )
    };
    assert_eq!(bits(&spans[0]), (Some(true), Some(true), Some(true), Some(false)), "{}", spans[0]);
    assert_eq!(spans[0]["external_recording"], "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb");
    assert_eq!(spans[0]["external_path"], "child.ct");
    assert_eq!(bits(&spans[1]), (Some(false), Some(false), Some(false), Some(true)), "{}", spans[1]);

    let types = serde_json::from_str::<serde_json::Value>(&read_span_types_json(&ct).expect("span types")).expect("JSON");
    let names: Vec<_> = types
        .as_array()
        .expect("types")
        .iter()
        .map(|t| (t["name"].clone(), t["span_ids"].clone()))
        .collect();
    assert_eq!(
        names,
        vec![
            (serde_json::json!("process"), serde_json::json!([1])),
            (serde_json::json!("web-request"), serde_json::json!([2])),
        ]
    );
}

#[test]
fn a_crossing_settles_when_it_ends() {
    let _guard = nim_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let ct = trace_file(dir.path(), "crossing", |w| {
        w.register_step(src(), Line(2));
        let id = w.begin_crossing("ffi").expect("begin_crossing");
        w.register_step(src(), Line(3));
        w.register_step(src(), Line(4));
        w.end_crossing(id).expect("end_crossing");
    });

    let spans = serde_json::from_str::<serde_json::Value>(&read_span_stream_json(&ct, true).expect("spans")).expect("JSON");
    let spans = spans.as_array().expect("an array of spans");
    assert_eq!(spans.len(), 1, "{spans:?}");
    assert_eq!(spans[0]["span_type"], "ffi");
    assert_eq!(spans[0]["is_open"], false, "{}", spans[0]);
}

fn mcr_fields(platform: &str) -> NimMcrFields<'_> {
    NimMcrFields {
        tick_source: 0,
        total_threads: 1,
        atomic_mode: 0,
        total_events: 3,
        total_checkpoints: 0,
        start_time_unix_us: 1_700_000_000_000_000,
        platform,
        tick_granularity: "ns",
        tick_source_str: "tsc",
        atomic_mode_str: "none",
        start_time_str: "2023-11-14T22:13:20Z",
        hook_profile: "default",
        hook_strategies: &[],
    }
}

#[test]
fn meta_dat_blocks_are_accepted_before_the_first_record_and_refused_after() {
    let _guard = nim_lock();
    let mut w = NimTraceWriter::new("meta_blocks", &[], TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");
    w.add_filter_provenance("builtin-default.toml", &[7; 32]).expect("add_filter_provenance");
    w.record_empty_filter_provenance().expect("record_empty_filter_provenance");
    w.set_mcr_fields(&mcr_fields("linux-x86_64")).expect("set_mcr_fields");
    w.set_replay_launch_fields(true).expect("set_replay_launch_fields");
    w.set_layout_snapshot(0xfeed, b"fingerprint").expect("set_layout_snapshot");
    w.declare_source_reload().expect("declare_source_reload");
    w.write_meta_dat("codetracer-test-recorder").expect("write_meta_dat");

    w.start(src(), Line(1)); // the first record writes meta.dat

    let refusals = [
        ("add_filter_provenance", w.add_filter_provenance("late.toml", &[1; 32]).err()),
        ("record_empty_filter_provenance", w.record_empty_filter_provenance().err()),
        ("set_mcr_fields", w.set_mcr_fields(&mcr_fields("linux-x86_64")).err()),
        ("set_replay_launch_fields", w.set_replay_launch_fields(false).err()),
        ("set_layout_snapshot", w.set_layout_snapshot(1, b"late").err()),
        ("declare_source_reload", w.declare_source_reload().err()),
    ];
    for (call, refusal) in refusals {
        let err = refusal.unwrap_or_else(|| panic!("{call} after the first record must be refused"));
        assert!(err.to_string().contains("meta.dat"), "{call}: {err}");
    }
}

#[test]
fn an_mcr_field_holding_a_nul_is_refused() {
    let _guard = nim_lock();
    let mut w = NimTraceWriter::new("mcr_nul", &[], TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");

    let err = w.set_mcr_fields(&mcr_fields("linux\0x86_64")).expect_err("a NUL cannot cross the C ABI");
    assert!(err.to_string().contains("MCR field"), "{err}");
}

#[test]
fn path_versions_and_source_reloads_get_their_ids_and_ordinals() {
    let _guard = nim_lock();
    let bytes = container("reload", &[], |w| {
        w.enable_line_count_table().expect("enable_line_count_table");
        w.declare_source_reload().expect("declare_source_reload");
        w.register_path_with_line_count(src(), 10).expect("register_path_with_line_count");
        w.start(src(), Line(1));
        w.register_step(src(), Line(2));
        let first = w.current_path_id(src()).expect("current_path_id");
        let second = w.register_path_version(src(), 12).expect("register_path_version");
        assert_ne!(second, first);
        assert_eq!(w.current_path_id(src()).expect("current_path_id"), second, "the newest version");
        let change = SourceReloadChange {
            old_path_id: first.0 as u64,
            new_path_id: second.0 as u64,
            generation: 2,
        };
        assert_eq!(w.register_source_reload(&[change], 0).expect("register_source_reload"), 1);
        w.register_step(src(), Line(3));
    });

    let r = NimTraceReaderHandle::from_bytes(&bytes).expect("the container opens");
    let reloads: Vec<serde_json::Value> = (0..r.step_count())
        .map(|n| serde_json::from_str::<serde_json::Value>(&r.step_json(n).expect("step_json")).expect("JSON"))
        .filter(|s| s["kind"] == "source_reload")
        .collect();
    assert_eq!(reloads.len(), 1);
    assert_eq!(reloads[0]["reload_ordinal"], 1);
}

#[test]
fn source_views_are_numbered_from_zero_per_trace() {
    let _guard = nim_lock();
    let _ = container("views", &[], |w| {
        w.register_path(src());
        three_steps(w);
        assert_eq!(
            w.register_source_view(PathId(0), 2, "black", b"formatted = 1\n", b"")
                .expect("first view"),
            0
        );
        assert_eq!(w.register_source_view(PathId(0), 1, "prettier", b"x", b"{}").expect("second view"), 1);
        assert!(w.register_source_view(PathId(9), 2, "black", b"x", b"").is_err(), "no such path");
    });
}

#[test]
fn the_recorded_argv_reaches_the_container() {
    let _guard = nim_lock();
    let args = ["--argv-probe-alpha".to_string(), "argv probe beta".to_string()];
    let bytes = container("argv", &args, |w| {
        w.start(src(), Line(1));
        w.register_step(src(), Line(2));
    });

    for arg in &args {
        assert!(contains(&bytes, arg.as_bytes()), "{arg:?} is not in the container");
    }
}

#[test]
fn a_compact_threshold_writes_the_smaller_compact_profile() {
    let _guard = nim_lock();
    let full = container("profile", &[], |w| {
        w.set_compact_threshold(0).expect("set_compact_threshold");
        three_steps(w);
    });
    let compact = container("profile", &[], |w| {
        w.set_compact_threshold(u64::MAX).expect("set_compact_threshold");
        three_steps(w);
    });

    assert!(compact.len() < full.len(), "compact {} bytes, full {} bytes", compact.len(), full.len());
    for bytes in [&full, &compact] {
        let r = NimTraceReaderHandle::from_bytes(bytes).expect("both profiles open");
        assert_eq!(r.logical_step_count(), 3);
    }
}
