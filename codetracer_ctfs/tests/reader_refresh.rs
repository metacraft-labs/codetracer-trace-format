//! `CtfsReader::refresh` re-reads the root directory of a container that is
//! being written: members that grew read at their new sizes and members added
//! since read too. A member never shrinks and an entry never changes its name,
//! and the block size and the root directory's size never change: a directory
//! in which any of that happened is refused, naming the member, and the reader
//! keeps the directory it had. A version-6 container, whose header is 24
//! bytes, is followed the same way.
//!
//! The containers are written by the production `CtfsWriter` and followed by
//! the production reader from the same file; the refused directories are that
//! file with one root-directory field changed. No mocks.

use std::path::Path;

use codetracer_ctfs::base40::base40_encode;
use codetracer_ctfs::{CtfsReader, CtfsWriter};

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(17).wrapping_add(seed)).collect()
}

#[test]
fn refresh_follows_a_member_that_grows_and_a_member_added_after_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.ct");
    let mut w = CtfsWriter::create(&path, 4096, 8).unwrap();
    let steps = w.add_file("steps.dat").unwrap();
    let a = bytes(1, 5000);
    w.write(steps, &a).unwrap();
    w.sync_entry(steps).unwrap();

    let mut r = CtfsReader::open(&path).unwrap();
    assert_eq!(r.list_files(), vec!["steps.dat"]);
    assert_eq!(r.read_file("steps.dat").unwrap(), a);

    let b = bytes(2, 3000);
    w.write(steps, &b).unwrap();
    w.sync_entry(steps).unwrap();
    let calls = w.add_file("calls.dat").unwrap();
    let c = bytes(3, 700);
    w.write(calls, &c).unwrap();
    w.sync_entry(calls).unwrap();

    r.refresh().unwrap();
    let mut grown = a.clone();
    grown.extend_from_slice(&b);
    assert_eq!(r.list_files(), vec!["steps.dat", "calls.dat"]);
    assert_eq!(r.file_size("steps.dat"), Some(grown.len() as u64));
    assert_eq!(r.read_file("steps.dat").unwrap(), grown);
    assert_eq!(r.read_file("calls.dat").unwrap(), c);
    w.close().unwrap();
}

/// A closed container of two members, `steps.dat` (100 bytes) and
/// `calls.dat` (200 bytes), open in a reader.
fn followed(path: &Path) -> CtfsReader {
    let mut w = CtfsWriter::create(path, 4096, 4).unwrap();
    for (name, n) in [("steps.dat", 100), ("calls.dat", 200)] {
        let h = w.add_file(name).unwrap();
        w.write(h, &bytes(4, n)).unwrap();
    }
    w.close().unwrap();
    CtfsReader::open(path).unwrap()
}

/// Rewrite bytes `at..at + 8` of the file.
fn poke_u64(path: &Path, at: usize, v: u64) {
    let mut c = std::fs::read(path).unwrap();
    c[at..at + 8].copy_from_slice(&v.to_le_bytes());
    std::fs::write(path, c).unwrap();
}

fn poke_u32(path: &Path, at: usize, v: u32) {
    let mut c = std::fs::read(path).unwrap();
    c[at..at + 4].copy_from_slice(&v.to_le_bytes());
    std::fs::write(path, c).unwrap();
}

/// The reader still answers from the directory it had before the refusal.
fn kept(r: &mut CtfsReader) {
    assert_eq!(r.list_files(), vec!["steps.dat", "calls.dat"]);
    assert_eq!(r.file_size("steps.dat"), Some(100));
    assert_eq!(r.read_file("calls.dat").unwrap(), bytes(4, 200));
}

#[test]
fn a_member_that_shrank_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.ct");
    let mut r = followed(&path);
    poke_u64(&path, 16, 99); // Size of entry 0
    let err = r.refresh().expect_err("a member shrank").to_string();
    assert!(err.contains("steps.dat") && err.contains("shrank"), "{err}");
    kept(&mut r);
}

#[test]
fn a_renamed_member_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("n.ct");
    let mut r = followed(&path);
    poke_u64(&path, 16 + 24 + 16, base40_encode("other.dat").unwrap()); // name of entry 1
    let err = r.refresh().expect_err("a member was renamed").to_string();
    assert!(err.contains("calls.dat") && err.contains("other.dat"), "{err}");
    kept(&mut r);
}

#[test]
fn a_changed_block_size_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.ct");
    let mut r = followed(&path);
    poke_u32(&path, 8, 2048);
    let err = r.refresh().expect_err("the block size changed").to_string();
    assert!(err.contains("block size"), "{err}");
    kept(&mut r);
}

#[test]
fn a_root_directory_that_shrank_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r.ct");
    let mut r = followed(&path);
    assert_eq!(r.max_entries(), 4);
    poke_u32(&path, 12, 3);
    let err = r.refresh().expect_err("the root directory changed").to_string();
    assert!(err.contains("root directory"), "{err}");
    kept(&mut r);
    assert_eq!(r.max_entries(), 4);
}

/// `path`'s version-5 container rewritten in place as version 6, full
/// profile, uncompressed: the 24-byte header moves the `slots` root entries
/// 8 bytes along, and every block keeps its number.
fn as_version_6(path: &Path, slots: usize) {
    let v5 = std::fs::read(path).unwrap();
    let mut v6 = v5.clone();
    v6[5] = 6;
    v6[16..24].fill(0);
    v6[24..24 + slots * 24].copy_from_slice(&v5[16..16 + slots * 24]);
    std::fs::write(path, v6).unwrap();
}

#[test]
fn refresh_follows_a_version_6_container() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v6.ct");
    drop(followed(&path));
    as_version_6(&path, 4);
    let mut r = CtfsReader::open(&path).unwrap();
    kept(&mut r);

    // `steps.dat` grows inside its data block: the Size word of slot 0.
    poke_u64(&path, 24, 150);
    r.refresh().unwrap();
    assert_eq!(r.list_files(), vec!["steps.dat", "calls.dat"]);
    assert_eq!(r.file_size("steps.dat"), Some(150));
    let mut grown = bytes(4, 100);
    grown.resize(150, 0);
    assert_eq!(r.read_file("steps.dat").unwrap(), grown);
    assert_eq!(r.read_file("calls.dat").unwrap(), bytes(4, 200));
}
