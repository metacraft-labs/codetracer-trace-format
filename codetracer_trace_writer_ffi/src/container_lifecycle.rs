//! A writer's container from `trace_writer_new` to `trace_writer_free`: where
//! a file-backed container goes and what it is called, that freeing a writer
//! that was never closed still finishes it, which begin calls a writer takes
//! in which mode, what the in-memory container reads as before the close, and
//! what must be set before the writer begins.
//!
//! No mocks: real writers, real files in a temporary directory, and the
//! container read back through the exported reader.

use std::ffi::CString;
use std::ptr::null;

use codetracer_trace_writer::meta_dat::TickSource;

use crate::reader::*;
use crate::test_support::*;
use crate::writer::*;

const MAIN: &str = "/src/main.py";

fn path_c(p: &std::path::Path) -> CString {
    c(p.to_str().unwrap())
}

/// A file-backed container is `<directory of the events path>/<program
/// stem>.ct`, and freeing the writer without closing it finishes it.
#[test]
fn a_file_container_is_named_for_the_program_and_finished_by_free() {
    let dir = tempfile::tempdir().unwrap();
    let program = c("/opt/app/prog.py");
    let h = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    assert!(!h.is_null(), "{}", last_error());
    let events = path_c(&dir.path().join("trace_events.bin"));
    let main = c(MAIN);
    unsafe {
        assert_eq!(trace_writer_begin_events(h, events.as_ptr()), 0, "{}", last_error());
        assert_eq!(
            trace_writer_begin_events(h, events.as_ptr()),
            0,
            "a second begin leaves the open file as it is"
        );
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_free(h);
    }
    let names: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["prog.ct"]);
    let ct = path_c(&dir.path().join("prog.ct"));
    let r = unsafe { ct_reader_open(ct.as_ptr()) };
    assert!(!r.is_null(), "the freed writer's container opens: {}", last_error());
    assert_eq!(unsafe { ct_reader_step_count(r) }, 2);
    unsafe { ct_reader_close(r) };
}

/// A program with no file stem (NULL, empty, or the root) still names its
/// container `<directory of the events path>/<program stem>.ct`: with the
/// stem empty that is `.ct`, the name the Nim library gives it, and not
/// `.ct.ct`.
#[test]
fn a_program_with_no_file_stem_names_the_container_dot_ct() {
    for program in [None, Some(""), Some("/")] {
        let dir = tempfile::tempdir().unwrap();
        let program_c = program.map(c);
        let h = unsafe { trace_writer_new(program_c.as_ref().map_or(null(), |p| p.as_ptr()), BINARY) };
        assert!(!h.is_null(), "program {program:?}: {}", last_error());
        let events = path_c(&dir.path().join("trace_events.bin"));
        let main = c(MAIN);
        unsafe {
            assert_eq!(trace_writer_begin_events(h, events.as_ptr()), 0, "program {program:?}: {}", last_error());
            trace_writer_start(h, main.as_ptr(), 1);
            trace_writer_register_step(h, main.as_ptr(), 2);
            assert_eq!(trace_writer_close(h), 0, "program {program:?}: {}", last_error());
            trace_writer_free(h);
        }
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names, [".ct"], "program {program:?}");
        let ct = path_c(&dir.path().join(".ct"));
        let r = unsafe { ct_reader_open(ct.as_ptr()) };
        assert!(!r.is_null(), "program {program:?}: the container opens: {}", last_error());
        assert_eq!(unsafe { ct_reader_step_count(r) }, 2, "program {program:?}");
        unsafe { ct_reader_close(r) };
    }
}

/// A writer open on a file refuses in-memory mode, one open in memory
/// refuses a file, and repeating the begin a writer was opened with is
/// accepted.
#[test]
fn a_writer_keeps_the_mode_it_began_in() {
    let dir = tempfile::tempdir().unwrap();
    let events = path_c(&dir.path().join("trace_events.bin"));
    let program = c("prog.py");

    let on_file = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    assert_eq!(unsafe { trace_writer_begin_events(on_file, events.as_ptr()) }, 0, "{}", last_error());
    assert_eq!(unsafe { trace_writer_begin_in_memory(on_file) }, 1);
    assert!(last_error().contains("already open on a file"), "{}", last_error());
    unsafe { trace_writer_free(on_file) };

    let in_memory = in_memory_writer("prog.py");
    assert_eq!(unsafe { trace_writer_begin_in_memory(in_memory) }, 0, "{}", last_error());
    assert_eq!(unsafe { trace_writer_begin_events(in_memory, events.as_ptr()) }, 1);
    assert!(last_error().contains("already open in memory"), "{}", last_error());
    let main = c(MAIN);
    unsafe { trace_writer_start(in_memory, main.as_ptr(), 1) };
    let container = close_to_bytes(in_memory);
    assert!(!container.is_empty());
}

/// Before the close an in-memory container has no bytes: its pointer is
/// NULL, its length 0, and it is not ready.
#[test]
fn an_in_memory_container_is_empty_until_closed() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        assert!(trace_writer_container_ptr(h).is_null());
        assert_eq!(trace_writer_container_len(h), 0);
        assert_eq!(trace_writer_container_ready(h), 0);
    }
    let container = close_to_bytes(h);
    assert!(!container.is_empty());
}

/// The recording id is part of what a writer is begun with: set before the
/// begin it is recorded, set after it is refused and the first one kept.
#[test]
fn the_recording_id_is_set_before_the_writer_begins() {
    let first = c("0190d6b2-3c4e-7a1b-bc2d-0123456789ab");
    let second = c("0190d6b2-3c4e-7a1b-8c2d-ba9876543210");
    let program = c("prog.py");
    let h = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    unsafe {
        assert_eq!(trace_writer_set_recording_id(h, first.as_ptr()), 0, "{}", last_error());
        assert_eq!(trace_writer_begin_in_memory(h), 0, "{}", last_error());
        assert_eq!(trace_writer_set_recording_id(h, second.as_ptr()), 1);
    }
    assert!(last_error().contains("must be set before the writer is begun"), "{}", last_error());
    let main = c(MAIN);
    unsafe { trace_writer_start(h, main.as_ptr(), 1) };
    let container = close_to_bytes(h);
    assert_eq!(meta_dat(&container).recording_id, "0190d6b2-3c4e-7a1b-bc2d-0123456789ab");
}

/// `trace_writer_set_mcr_fields` takes the tick source by its `TickSource`
/// ordinal and refuses one that is not.
#[test]
fn the_mcr_tick_source_is_taken_by_its_ordinal() {
    let platform = c("linux-x86_64");
    let empty = c("");
    for (ordinal, want) in [
        (0, Some(TickSource::Rdtsc)),
        (1, Some(TickSource::Monotonic)),
        (2, Some(TickSource::PerfCounter)),
        (3, None),
    ] {
        let h = in_memory_writer("prog.py");
        let rc = unsafe {
            trace_writer_set_mcr_fields(
                h,
                ordinal,
                4,
                0,
                1000,
                2,
                1_700_000_000_000_000,
                platform.as_ptr(),
                empty.as_ptr(),
                empty.as_ptr(),
                empty.as_ptr(),
                empty.as_ptr(),
                empty.as_ptr(),
                null(),
                0,
            )
        };
        let main = c(MAIN);
        unsafe { trace_writer_start(h, main.as_ptr(), 1) };
        match want {
            Some(tick) => {
                assert_eq!(rc, 0, "tick source {ordinal}: {}", last_error());
                let mcr = meta_dat(&close_to_bytes(h)).blocks.mcr.expect("an MCR block");
                assert_eq!(mcr.tick_source, tick, "tick source {ordinal}");
                assert_eq!((mcr.total_threads, mcr.total_events, mcr.platform.as_str()), (4, 1000, "linux-x86_64"));
            }
            None => {
                assert_eq!(rc, 1, "tick source {ordinal}");
                assert!(last_error().contains("not a TickSource ordinal"), "{}", last_error());
                unsafe { trace_writer_free(h) };
            }
        }
    }
}
