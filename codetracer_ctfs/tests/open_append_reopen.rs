//! `CtfsWriter::open_append` reopens each member where its bytes end, and
//! claims new blocks only after every block the container already holds:
//!
//! * a root entry whose data cannot be located -- a size with a null
//!   `MapBlock`, or a null single data block -- is refused by name, and the
//!   file is left as it was, instead of the member being continued in block 0,
//!   the root directory;
//! * a container whose length is not a whole number of blocks (its last block
//!   cut short) keeps that last block for the member that owns it: blocks
//!   claimed after the reopen come after it, so neither member's bytes are
//!   written over.
//!
//! The containers are written by the production `CtfsWriter`; the damaged
//! ones are that output with one root entry changed, or with bytes cut from
//! the end. No mocks.

use std::path::Path;

use codetracer_ctfs::file_entry::CTFS_DIRECT;
use codetracer_ctfs::{ConcurrentCtfsReader, CtfsReader, CtfsWriter};

const BS: usize = 1024;

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

fn write_one(path: &Path, name: &str, data: &[u8]) {
    let mut w = CtfsWriter::create(path, BS as u32, 4).unwrap();
    let h = w.add_file(name).unwrap();
    w.write(h, data).unwrap();
    w.close().unwrap();
}

/// `open_append`'s refusal of `small.dat` with root entry 0 set to
/// `(size, map_block)`; the file is left as it was.
fn reopen_refusal(dir: &Path, size: u64, map_block: u64) -> String {
    let path = dir.join(format!("d{size}-{map_block:x}.ct"));
    write_one(&path, "small.dat", &bytes(3, 100));
    let mut c = std::fs::read(&path).unwrap();
    c[16..24].copy_from_slice(&size.to_le_bytes());
    c[24..32].copy_from_slice(&map_block.to_le_bytes());
    std::fs::write(&path, &c).unwrap();
    let err = match CtfsWriter::open_append(&path) {
        Ok(_) => panic!("open_append continued a member at ({size}, {map_block:#x})"),
        Err(e) => e.to_string(),
    };
    assert_eq!(std::fs::read(&path).unwrap(), c, "a refused reopen changes nothing");
    err
}

#[test]
fn a_size_with_a_null_map_block_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let err = reopen_refusal(dir.path(), 100, 0);
    assert!(err.contains("small.dat") && err.contains("null MapBlock"), "{err}");
}

#[test]
fn a_null_single_data_block_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let err = reopen_refusal(dir.path(), 100, CTFS_DIRECT);
    assert!(err.contains("small.dat") && err.contains("a null block"), "{err}");
}

#[test]
fn a_last_block_cut_short_still_belongs_to_its_member() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cut.ct");
    // Mapping block 1, data blocks 2 and 3; block 3 holds the last 100 bytes.
    let a = bytes(1, BS + 100);
    write_one(&path, "a.dat", &a);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 4 * BS as u64);
    // Cut inside block 3, past the member's bytes.
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(3 * BS as u64 + 512).unwrap();
    drop(file);

    let (more, b) = (bytes(2, 10), bytes(3, 50));
    let mut w = CtfsWriter::open_append(&path).unwrap();
    let ha = w.find_file("a.dat").unwrap();
    let hb = w.add_file("b.dat").unwrap();
    w.write(hb, &b).unwrap();
    w.append(ha, &more).unwrap();
    w.close().unwrap();

    let mut want = a;
    want.extend_from_slice(&more);
    let mut r = CtfsReader::open(&path).unwrap();
    assert_eq!(r.read_file("a.dat").unwrap(), want);
    assert_eq!(r.read_file("b.dat").unwrap(), b);
    let cr = ConcurrentCtfsReader::open(&path).unwrap();
    assert_eq!(cr.read_file("a.dat").unwrap(), want);
    assert_eq!(cr.read_file("b.dat").unwrap(), b);
}
