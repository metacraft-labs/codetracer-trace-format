//! `ConcurrentCtfsWriter`'s root directory and member forms: `add_file` writes
//! the member's name at once and claims no block, so a reader that opens the
//! container before the member's first flush already lists it, empty; the
//! writer refuses a member past the root directory's slots, as `CtfsWriter`
//! does; and a member of at most one block is that one data block, tagged
//! direct in its root entry, with no mapping block.
//!
//! The containers are written by the production writer and read by both
//! production readers, from real files in a temporary directory. No mocks.

use std::sync::Arc;

use codetracer_ctfs::file_entry::CTFS_DIRECT;
use codetracer_ctfs::{ConcurrentCtfsReader, ConcurrentCtfsWriter, CtfsError, CtfsReader};

const BS: usize = 4096;

fn close(w: Arc<ConcurrentCtfsWriter>) {
    Arc::try_unwrap(w).expect("the writer is no longer shared").close().unwrap();
}

/// `(Size, MapBlock)` of root entry `i`.
fn entry(c: &[u8], i: usize) -> (u64, u64) {
    let at = 16 + 24 * i;
    let word = |o: usize| u64::from_le_bytes(c[at + o..at + o + 8].try_into().unwrap());
    (word(0), word(8))
}

#[test]
fn a_member_is_listed_before_its_first_flush() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.ct");
    let w = ConcurrentCtfsWriter::create(&path, BS as u32, 8).unwrap();
    let mut fw = w.add_file("steps.dat").unwrap();

    let live = ConcurrentCtfsReader::open(&path).unwrap();
    assert_eq!(live.list_files(), vec!["steps.dat"]);
    assert_eq!(live.file_size("steps.dat"), Some(0));
    assert_eq!(live.read_file("steps.dat").unwrap(), Vec::<u8>::new());
    let mut r = CtfsReader::open(&path).unwrap();
    assert_eq!(r.list_files(), vec!["steps.dat"]);
    assert_eq!(r.read_file("steps.dat").unwrap(), Vec::<u8>::new());

    fw.write(&w, b"abc").unwrap();
    fw.flush(&w).unwrap();
    drop(fw);
    close(w);
    assert_eq!(CtfsReader::open(&path).unwrap().read_file("steps.dat").unwrap(), b"abc");
}

#[test]
fn a_member_past_the_root_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.ct");
    let w = ConcurrentCtfsWriter::create(&path, BS as u32, 3).unwrap();
    for i in 0..3 {
        w.add_file(&format!("m{i}")).unwrap();
    }
    assert!(matches!(w.add_file("m3"), Err(CtfsError::TooManyFiles)));
    close(w);
    let r = CtfsReader::open(&path).unwrap();
    assert_eq!(r.max_entries(), 3);
    assert_eq!(r.list_files(), vec!["m0", "m1", "m2"]);
}

#[test]
fn a_member_of_at_most_one_block_is_one_tagged_data_block() {
    for size in [1, 100, BS - 1, BS] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.ct");
        let data: Vec<u8> = (0..size).map(|i| (i as u8).wrapping_mul(7).wrapping_add(1)).collect();
        let w = ConcurrentCtfsWriter::create(&path, BS as u32, 8).unwrap();
        let mut fw = w.add_file("small.dat").unwrap();
        fw.write(&w, &data).unwrap();
        fw.flush(&w).unwrap();
        drop(fw);
        close(w);

        let c = std::fs::read(&path).unwrap();
        assert_eq!(entry(&c, 0), (size as u64, CTFS_DIRECT | 1), "size {size}: direct data block 1");
        assert_eq!(c.len(), 2 * BS, "size {size}: block 0 plus one data block, no mapping block");
        assert_eq!(&c[BS..BS + size], &data[..]);
        assert_eq!(CtfsReader::open(&path).unwrap().read_file("small.dat").unwrap(), data);
        assert_eq!(ConcurrentCtfsReader::open(&path).unwrap().read_file("small.dat").unwrap(), data);
    }
}
