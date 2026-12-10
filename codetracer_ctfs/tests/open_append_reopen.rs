//! `CtfsWriter::open_append` reopens each member where its bytes end. A root
//! entry whose data cannot be located -- a size with a null `MapBlock`, or a
//! null single data block -- is refused by name, and the file is left as it
//! was, instead of the member being continued in block 0, the root
//! directory.
//!
//! The containers are written by the production `CtfsWriter`; the damaged
//! ones are that output with one root entry changed. No mocks.

use std::path::Path;

use codetracer_ctfs::file_entry::CTFS_DIRECT;
use codetracer_ctfs::CtfsWriter;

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
