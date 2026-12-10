//! `MetaDatReader::recorder_id` returns the recorder identifier string, and
//! for a `meta.dat` whose `recorder_id` is empty that string is `""`.
//!
//! An empty `recorder_id` is a well-formed `meta.dat`: the field is a varint
//! length and that many UTF-8 bytes, with no minimum
//! (`internal-files.md` §"Metadata (meta.dat)"). The C ABI answers an empty
//! field with NULL and a length of 0, and a slice may not be built from NULL
//! even when it is empty, so reading such an id was undefined behaviour and
//! aborted a debug build.
//!
//! No mocks: the real Nim reader through its C ABI.

use codetracer_trace_writer_nim::MetaDatReader;

/// A version 7 `meta.dat` with no flags and no arguments, laid out as
/// `internal-files.md` §"Metadata (meta.dat)" gives it.
fn meta_dat(recorder_id: &str) -> Vec<u8> {
    let mut out = b"CTMD".to_vec();
    out.extend_from_slice(&7u16.to_le_bytes()); // version
    out.extend_from_slice(&0u16.to_le_bytes()); // flags
    out.extend_from_slice(&0u32.to_le_bytes()); // flags_ext
    push_str(&mut out, "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb"); // recording_id
    push_str(&mut out, "/bin/prog"); // program
    out.push(0); // args_count
    push_str(&mut out, "/work"); // workdir
    push_str(&mut out, recorder_id);
    out
}

/// A string as `meta.dat` stores it: its length as an unsigned LEB128
/// varint, then its bytes.
fn push_str(out: &mut Vec<u8>, s: &str) {
    let mut n = s.len();
    while n >= 0x80 {
        out.push((n & 0x7f) as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
    out.extend_from_slice(s.as_bytes());
}

#[test]
fn an_empty_recorder_id_reads_back_as_an_empty_string() {
    let reader = MetaDatReader::parse(&meta_dat("")).expect("a meta.dat with an empty recorder_id parses");
    assert_eq!(reader.recorder_id(), "");
}

#[test]
fn a_recorder_id_reads_back_unchanged() {
    let reader = MetaDatReader::parse(&meta_dat("codetracer-test-recorder")).expect("a meta.dat with a recorder_id parses");
    assert_eq!(reader.recorder_id(), "codetracer-test-recorder");
}
