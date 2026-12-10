//! The per-thread error buffer as a C host reads it: a failure leaves its
//! message there until the host clears it, a notice is reported without
//! failing the call, a NULL handle is refused rather than dereferenced, and a
//! message survives the trip into a NUL-terminated string whole.
//!
//! No mocks: each case drives the exported entry points; the one panic is
//! driven through the guard every entry point runs its body in, as
//! `failures_reach_the_caller` does, because no input makes the writer panic.

use std::ffi::CStr;
use std::ptr::null_mut;

use crate::test_support::*;
use crate::writer::*;

/// A failure stays in the buffer through later successful calls, and
/// `trace_writer_clear_last_error` empties it.
#[test]
fn an_error_stays_until_it_is_cleared() {
    crate::trace_writer_clear_last_error();
    assert_eq!(last_error(), "");
    let program = c("prog");
    assert!(unsafe { trace_writer_new(program.as_ptr(), 0) }.is_null());
    let refusal = last_error();
    assert!(!refusal.is_empty());
    let h = in_memory_writer("prog");
    assert_eq!(last_error(), refusal, "a success does not clear the buffer");
    unsafe { trace_writer_free(h) };
    crate::trace_writer_clear_last_error();
    assert_eq!(last_error(), "");
    assert_eq!(unsafe { CStr::from_ptr(crate::trace_writer_last_error()) }.to_bytes(), b"");
}

/// A return with no call open is reported as a notice: the buffer says so,
/// but nothing fails, so the recording still closes.
#[test]
fn a_return_with_no_call_open_is_a_notice_not_a_failure() {
    let h = in_memory_writer("prog");
    let main = c("/src/main.py");
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_return(h);
        crate::trace_writer_clear_last_error();
        trace_writer_register_return(h);
    }
    let notice = last_error();
    assert!(notice.contains("call stack underflow"), "{notice}");
    let container = close_to_bytes(h);
    let r = crate::recording_roundtrip::Reader::new(&container);
    assert_eq!(
        unsafe { crate::reader::ct_reader_call_count(r.0) },
        1,
        "the unmatched return records nothing"
    );
}

/// A call given a NULL handle fails with a message naming the call, and the
/// failure is not held anywhere: there is no handle to hold it on.
#[test]
fn a_null_handle_is_refused_with_a_message() {
    let name = c("x");
    assert_eq!(unsafe { trace_writer_bind_variable(null_mut(), name.as_ptr(), 1) }, 1);
    assert_eq!(last_error(), "trace_writer_bind_variable: NULL handle");
    assert_eq!(unsafe { trace_writer_register_variable_cell(null_mut(), name.as_ptr(), 1) }, 1);
    assert_eq!(last_error(), "trace_writer_register_variable_cell: NULL handle");
    assert_eq!(unsafe { trace_writer_close(null_mut()) }, 1);
    assert_eq!(last_error(), "NULL handle");
}

/// A message with a NUL in it is kept whole, the NUL spelled out, rather
/// than lost: the buffer is a NUL-terminated string.
#[test]
fn a_message_with_a_nul_reaches_the_caller_whole() {
    crate::trace_writer_clear_last_error();
    let r = crate::guarded("trace_writer_example", None, 7, || -> i32 { panic!("before\0after") });
    assert_eq!(r, 7);
    assert_eq!(last_error(), "trace_writer_example: internal error: before\\0after");
}

/// `trace_writer_build_config` is `key:value` pairs joined by `;`, naming
/// this implementation and whether it was built for release.
#[test]
fn the_build_config_names_the_implementation_and_the_build() {
    let config = unsafe { CStr::from_ptr(crate::trace_writer_build_config()) }.to_str().unwrap();
    let pairs: Vec<(&str, &str)> = config.split(';').map(|kv| kv.split_once(':').expect(kv)).collect();
    let keys: Vec<&str> = pairs.iter().map(|(k, _)| *k).collect();
    assert_eq!(keys, ["impl", "app", "threads", "release", "processLock"]);
    let get = |key: &str| pairs.iter().find(|(k, _)| *k == key).unwrap().1;
    assert_eq!(get("impl"), "rust");
    assert_eq!(get("release"), if cfg!(debug_assertions) { "off" } else { "on" });
    assert_eq!(crate::trace_writer_build_config(), crate::trace_writer_build_config(), "static");
}
