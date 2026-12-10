//! What the C ABI tests share: the error buffer as a C host reads it, the
//! buffers and containers this library hands out, and a writer begun the way
//! a host begins one.

use std::ffi::{CStr, CString};

use codetracer_trace_types::ValueRecord;

use crate::writer::*;

/// `FFI_TRACE_FORMAT_BINARY`.
pub(crate) const BINARY: i32 = 2;

/// This thread's last error, as `trace_writer_last_error` gives it.
pub(crate) fn last_error() -> String {
    unsafe { CStr::from_ptr(crate::trace_writer_last_error()) }.to_string_lossy().into_owned()
}

pub(crate) fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

/// A buffer this library handed out, copied, then released with
/// `ct_free_buffer`.
pub(crate) fn take_buffer(ptr: *mut u8, len: usize) -> Vec<u8> {
    assert!(!ptr.is_null(), "no buffer: {}", last_error());
    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    unsafe { crate::meta::ct_free_buffer(ptr) };
    bytes
}

/// A JSON document this library handed out, parsed.
pub(crate) fn take_json(ptr: *mut u8, len: usize) -> serde_json::Value {
    let bytes = take_buffer(ptr, len);
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("not JSON ({e}): {}", String::from_utf8_lossy(&bytes)))
}

/// A writer for `program`, begun in memory.
pub(crate) fn in_memory_writer(program: &str) -> *mut TraceWriterHandle {
    let program = c(program);
    let h = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    assert!(!h.is_null(), "{}", last_error());
    assert_eq!(unsafe { trace_writer_begin_in_memory(h) }, 0, "{}", last_error());
    h
}

/// Close `h`, which must succeed, and free it: the container's bytes.
pub(crate) fn close_to_bytes(h: *mut TraceWriterHandle) -> Vec<u8> {
    assert_eq!(unsafe { trace_writer_close(h) }, 0, "{}", last_error());
    assert_eq!(unsafe { trace_writer_container_ready(h) }, 1);
    let len = unsafe { trace_writer_container_len(h) };
    let ptr = unsafe { trace_writer_container_ptr(h) };
    assert!(!ptr.is_null() && len > 0, "a closed container has bytes");
    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    unsafe { trace_writer_free(h) };
    bytes
}

/// The `meta.dat` member of a container, raw.
pub(crate) fn meta_dat_bytes(container: &[u8]) -> Vec<u8> {
    let mut r = codetracer_ctfs::CtfsReader::from_bytes(container.to_vec()).unwrap();
    r.read_file("meta.dat").unwrap()
}

/// The `meta.dat` member of a container, decoded by the writer's own decoder.
pub(crate) fn meta_dat(container: &[u8]) -> codetracer_trace_writer::meta_dat::MetaDat {
    codetracer_trace_writer::meta_dat::decode_meta_dat(&meta_dat_bytes(container)).unwrap()
}

/// What `record` serializes to: the bytes a value of that record is stored as.
pub(crate) fn cbor(record: &ValueRecord) -> Vec<u8> {
    cbor4ii::serde::to_vec(Vec::new(), record).unwrap()
}
