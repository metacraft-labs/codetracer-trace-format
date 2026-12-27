//! `meta.dat` over the C ABI: written to a buffer with
//! `ct_write_meta_dat_to_buffer`, read back with `ct_read_meta_dat` and the
//! `ct_meta_dat_*` accessors, and the recording id every writer of it
//! validates (a canonical UUIDv7 in its 36-character lowercase form).

use std::ptr::{null, null_mut};

use crate::meta::*;
use crate::test_support::*;
use crate::writer::*;

/// A canonical UUIDv7: version nibble `7` at position 14, variant nibble `b`
/// at position 19.
const V7: &str = "0190d6b2-3c4e-7a1b-bc2d-0123456789ab";

/// What the buffer writer was asked for.
struct Fields<'a> {
    program: &'a [u8],
    workdir: &'a [u8],
    args: &'a [&'a [u8]],
    recorder_id: &'a [u8],
    /// `None` is a NULL pointer.
    recording_id: Option<&'a [u8]>,
}

const FIELDS: Fields<'static> = Fields {
    program: b"/bin/prog",
    workdir: b"/home/u/work",
    args: &[b"--flag", b"", b"value with spaces"],
    recorder_id: b"recorder-x",
    recording_id: Some(V7.as_bytes()),
};

/// `ct_write_meta_dat_to_buffer`: the encoded bytes, or the error it reported.
fn write_buffer(f: &Fields) -> Result<Vec<u8>, String> {
    let arg_ptrs: Vec<*const u8> = f.args.iter().map(|a| a.as_ptr()).collect();
    let arg_lens: Vec<usize> = f.args.iter().map(|a| a.len()).collect();
    let (rid, rid_len) = f.recording_id.map_or((null(), 0), |r| (r.as_ptr(), r.len()));
    let (mut buf, mut len) = (null_mut(), 0usize);
    crate::trace_writer_clear_last_error();
    let rc = unsafe {
        ct_write_meta_dat_to_buffer(
            f.program.as_ptr(),
            f.program.len(),
            f.workdir.as_ptr(),
            f.workdir.len(),
            arg_ptrs.as_ptr(),
            arg_lens.as_ptr(),
            f.args.len(),
            f.recorder_id.as_ptr(),
            f.recorder_id.len(),
            rid,
            rid_len,
            &mut buf,
            &mut len,
        )
    };
    match rc {
        0 => Ok(take_buffer(buf, len)),
        _ => Err(last_error()),
    }
}

/// A `meta.dat` reader over `bytes`, freed when dropped.
struct Reader(*mut MetaDatReader);

impl Reader {
    fn new(bytes: &[u8]) -> Self {
        let h = unsafe { ct_read_meta_dat(bytes.as_ptr(), bytes.len()) };
        assert!(!h.is_null(), "ct_read_meta_dat: {}", last_error());
        Reader(h)
    }

    fn text(&self, get: unsafe extern "C" fn(*mut MetaDatReader, *mut usize) -> *const u8) -> Vec<u8> {
        let mut len = usize::MAX;
        let p = unsafe { get(self.0, &mut len) };
        if p.is_null() {
            assert_eq!(len, 0);
            return vec![];
        }
        unsafe { std::slice::from_raw_parts(p, len) }.to_vec()
    }

    fn args(&self) -> Vec<Vec<u8>> {
        let n = unsafe { ct_meta_dat_args_count(self.0) };
        (0..n)
            .map(|i| {
                let mut len = usize::MAX;
                let p = unsafe { ct_meta_dat_arg(self.0, i, &mut len) };
                if p.is_null() {
                    assert_eq!(len, 0, "arg {i}");
                    return vec![];
                }
                unsafe { std::slice::from_raw_parts(p, len) }.to_vec()
            })
            .collect()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        unsafe { ct_meta_dat_free(self.0) };
    }
}

/// Every field written to the buffer reads back as itself, each in its own
/// place: program, working directory, recorder id, recording id and the
/// arguments in order.
#[test]
fn a_meta_dat_buffer_reads_back_field_for_field() {
    let bytes = write_buffer(&FIELDS).unwrap();
    let r = Reader::new(&bytes);
    assert_eq!(r.text(ct_meta_dat_program), FIELDS.program);
    assert_eq!(r.text(ct_meta_dat_workdir), FIELDS.workdir);
    assert_eq!(r.text(ct_meta_dat_recorder_id), FIELDS.recorder_id);
    assert_eq!(r.text(ct_meta_dat_recording_id), V7.as_bytes());
    let want: Vec<Vec<u8>> = FIELDS.args.iter().map(|a| a.to_vec()).collect();
    assert_eq!(r.args(), want);
}

/// An argument index past the last argument answers NULL with length 0, and
/// is not an internal error.
#[test]
fn an_argument_index_past_the_end_is_null() {
    let r = Reader::new(&write_buffer(&FIELDS).unwrap());
    let count = unsafe { ct_meta_dat_args_count(r.0) };
    assert_eq!(count, 3);
    for idx in [count, count + 1] {
        crate::trace_writer_clear_last_error();
        let mut len = 77usize;
        assert!(unsafe { ct_meta_dat_arg(r.0, idx, &mut len) }.is_null(), "arg {idx}");
        assert!(!last_error().contains("internal error"), "arg {idx}: {}", last_error());
    }
}

/// A NULL or empty recording id mints a canonical UUIDv7.
#[test]
fn a_null_or_empty_recording_id_mints_a_uuid_v7() {
    for recording_id in [None, Some(&b""[..]), Some(&V7.as_bytes()[..0])] {
        let bytes = write_buffer(&Fields { recording_id, ..FIELDS }).unwrap_or_else(|e| panic!("{recording_id:?}: {e}"));
        let minted = String::from_utf8(Reader::new(&bytes).text(ct_meta_dat_recording_id)).unwrap();
        assert_eq!(validate_recording_id(&minted), Ok(()), "{minted:?}");
    }
}

/// The recording id is a canonical UUIDv7: 36 characters, hyphens at 8, 13,
/// 18 and 23, lowercase hex elsewhere, version nibble 7 and variant nibble
/// 8, 9, a or b. Anything else is refused, naming the reason, by the buffer
/// writer and by `trace_writer_set_recording_id` alike.
#[test]
fn only_a_canonical_uuid_v7_is_a_recording_id() {
    let accepted = [
        V7,
        "0190d6b2-3c4e-7a1b-8c2d-0123456789ab",
        "0190d6b2-3c4e-7a1b-9c2d-0123456789ab",
        "0190d6b2-3c4e-7a1b-ac2d-0123456789ab",
        "ffffffff-ffff-7fff-bfff-ffffffffffff",
    ];
    let refused = [
        ("version 4", "0190d6b2-3c4e-4a1b-bc2d-0123456789ab"),
        ("variant c", "0190d6b2-3c4e-7a1b-cc2d-0123456789ab"),
        ("uppercase hex digits", "0190D6B2-3C4E-7A1B-bC2D-0123456789AB"),
        ("one character short", "0190d6b2-3c4e-7a1b-bc2d-0123456789a"),
        ("one character long", "0190d6b2-3c4e-7a1b-bc2d-0123456789abc"),
        ("no hyphen at 23", "0190d6b2-3c4e-7a1b-bc2d00123456789ab"),
        ("a hyphen moved", "0190d6b-23c4e-7a1b-bc2d-0123456789ab"),
        ("not hex", "0190d6b2-3c4e-7a1b-bc2d-0123456789ag"),
    ];
    for id in accepted {
        let bytes = write_buffer(&Fields {
            recording_id: Some(id.as_bytes()),
            ..FIELDS
        })
        .unwrap_or_else(|e| panic!("{id} refused: {e}"));
        assert_eq!(Reader::new(&bytes).text(ct_meta_dat_recording_id), id.as_bytes());
        let h = new_writer();
        let cid = c(id);
        assert_eq!(unsafe { trace_writer_set_recording_id(h, cid.as_ptr()) }, 0, "{id}: {}", last_error());
        unsafe { trace_writer_free(h) };
    }
    for (why, id) in refused {
        let err = write_buffer(&Fields {
            recording_id: Some(id.as_bytes()),
            ..FIELDS
        })
        .expect_err(why);
        assert!(err.contains("UUIDv7"), "{why}: {err}");
        let h = new_writer();
        let cid = c(id);
        crate::trace_writer_clear_last_error();
        assert_eq!(unsafe { trace_writer_set_recording_id(h, cid.as_ptr()) }, 1, "{why}");
        assert!(last_error().contains("UUIDv7"), "{why}: {}", last_error());
        unsafe { trace_writer_free(h) };
    }
}

fn new_writer() -> *mut TraceWriterHandle {
    let program = c("p");
    let h = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    assert!(!h.is_null(), "{}", last_error());
    h
}

/// meta.dat's text is UTF-8: an argument, the program, the working directory
/// or the recorder id that is not is refused, naming the field.
#[test]
fn text_that_is_not_utf8_is_refused_naming_the_field() {
    let bad: &[u8] = b"caf\xe9";
    let cases = [
        (
            "an argument",
            Fields {
                args: &[b"ok", bad],
                ..FIELDS
            },
        ),
        ("program", Fields { program: bad, ..FIELDS }),
        ("workdir", Fields { workdir: bad, ..FIELDS }),
        ("recorder_id", Fields { recorder_id: bad, ..FIELDS }),
    ];
    for (what, fields) in cases {
        let err = write_buffer(&fields).expect_err(what);
        assert!(err.contains(what) && err.contains("not UTF-8"), "{what}: {err}");
    }
}

/// The filter-provenance block a writer records reads back through the
/// `meta.dat` reader entry by entry, digest included; a recording that
/// records none has no block.
#[test]
fn filter_provenance_reads_back_through_the_meta_dat_reader() {
    let digest: [u8; 32] = std::array::from_fn(|i| (i as u8).wrapping_mul(37).wrapping_add(1));
    let h = in_memory_writer("filtered");
    for path in ["filters/a.toml", "filters/b.toml"] {
        let rc = unsafe { trace_writer_add_filter_provenance(h, path.as_ptr(), path.len(), digest.as_ptr(), digest.len()) };
        assert_eq!(rc, 0, "{}", last_error());
    }
    let container = close_to_bytes(h);
    let r = Reader::new(&meta_dat_bytes(&container));
    assert_eq!(unsafe { ct_meta_dat_has_filter_provenance(r.0) }, 1);
    assert_eq!(unsafe { ct_meta_dat_filter_provenance_count(r.0) }, 2);
    for (i, path) in ["filters/a.toml", "filters/b.toml"].iter().enumerate() {
        let mut len = 0usize;
        let p = unsafe { ct_meta_dat_filter_provenance_path(r.0, i, &mut len) };
        assert_eq!(unsafe { std::slice::from_raw_parts(p, len) }, path.as_bytes());
        let mut out = [0u8; 32];
        assert_eq!(unsafe { ct_meta_dat_filter_provenance_sha256(r.0, i, out.as_mut_ptr()) }, 0);
        assert_eq!(out, digest, "entry {i}");
    }
    let mut out = [0u8; 32];
    assert_eq!(
        unsafe { ct_meta_dat_filter_provenance_sha256(r.0, 2, out.as_mut_ptr()) },
        1,
        "past the last entry"
    );

    let plain = Reader::new(&write_buffer(&FIELDS).unwrap());
    assert_eq!(unsafe { ct_meta_dat_has_filter_provenance(plain.0) }, 0);
    assert_eq!(unsafe { ct_meta_dat_filter_provenance_count(plain.0) }, 0);

    let h = in_memory_writer("empty-chain");
    assert_eq!(unsafe { trace_writer_record_empty_filter_provenance(h) }, 0, "{}", last_error());
    let empty = Reader::new(&meta_dat_bytes(&close_to_bytes(h)));
    assert_eq!(
        unsafe { ct_meta_dat_has_filter_provenance(empty.0) },
        1,
        "an empty chain is still a block"
    );
    assert_eq!(unsafe { ct_meta_dat_filter_provenance_count(empty.0) }, 0);
}
