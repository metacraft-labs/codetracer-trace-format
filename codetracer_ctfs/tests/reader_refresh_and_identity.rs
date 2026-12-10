//! `CtfsReader` on a container that changes under it, and the facts it
//! reports about the container it holds.
//!
//! `refresh` re-reads the root directory of a file the reader holds open
//! (`ctfs-container.md` §6, "Reader Protocol"): members that grew read at their
//! new size, members that were added appear, and a directory in which a member
//! shrank or was renamed -- or whose header changed, which §1 forbids -- is
//! refused, leaving the reader with the directory it had.
//!
//! The file is changed in place (same inode, so the reader's open handle sees
//! the new bytes) by writing over it a container the production `CtfsWriter`
//! produced. No mocks.

use codetracer_ctfs::compact::{compress_image, encode_compact_container, Profile, WholeFileCompression};
use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

/// A full-profile version-5 container holding `members` in slot order.
fn container(block_size: u32, members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut w = CtfsWriter::create_in_memory(block_size, 31, CompressionMethod::None).unwrap();
    for (name, content) in members {
        let h = w.add_file(name).unwrap();
        w.write(h, content).unwrap();
    }
    w.finish_to_bytes().unwrap()
}

fn open_on(members: &[(&str, &[u8])]) -> (tempfile::TempDir, std::path::PathBuf, CtfsReader) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.ct");
    std::fs::write(&path, container(4096, members)).unwrap();
    let r = CtfsReader::open(&path).unwrap();
    (dir, path, r)
}

/// Overwrite the container in place, keeping the inode the reader holds.
fn rewrite(path: &std::path::Path, bytes: &[u8]) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new().write(true).truncate(true).open(path).unwrap();
    f.write_all(bytes).unwrap();
    f.sync_all().unwrap();
}

fn assert_invalid_data_naming(e: codetracer_ctfs::CtfsError, words: &[&str]) {
    let msg = e.to_string();
    match &e {
        codetracer_ctfs::CtfsError::Io(io) => assert_eq!(io.kind(), std::io::ErrorKind::InvalidData, "{msg}"),
        other => panic!("expected an InvalidData refusal, got {other:?}"),
    }
    for w in words {
        assert!(msg.contains(w), "the refusal does not mention {w:?}: {msg}");
    }
}

#[test]
fn refresh_reads_grown_and_added_members() {
    let small = bytes(1, 100);
    let (_dir, path, mut r) = open_on(&[("grow.dat", &small)]);
    assert_eq!(r.file_size("grow.dat"), Some(100));
    assert_eq!(r.list_files(), ["grow.dat"]);

    // The member grows past one block (direct -> mapped) and another appears.
    let mut grown = small.clone();
    grown.extend(bytes(2, 9000));
    let added = bytes(3, 50);
    rewrite(&path, &container(4096, &[("grow.dat", &grown), ("added.dat", &added)]));

    r.refresh().unwrap();
    assert_eq!(r.file_size("grow.dat"), Some(grown.len() as u64));
    assert_eq!(r.read_file("grow.dat").unwrap(), grown);
    assert_eq!(r.list_files(), ["grow.dat", "added.dat"]);
    assert_eq!(r.read_file("added.dat").unwrap(), added);
}

#[test]
fn refresh_refuses_a_member_that_shrank_and_keeps_the_old_directory() {
    let full = bytes(4, 6000);
    let (_dir, path, mut r) = open_on(&[("grow.dat", &full)]);

    rewrite(&path, &container(4096, &[("grow.dat", &full[..10])]));
    let e = r.refresh().expect_err("a member that shrank was accepted");
    assert_invalid_data_naming(e, &["grow.dat", "shrank", "6000", "10"]);
    assert_eq!(
        r.file_size("grow.dat"),
        Some(6000),
        "the refused directory replaced the one the reader had"
    );
}

#[test]
fn refresh_accepts_a_member_of_unchanged_size() {
    let content = bytes(5, 3000);
    let (_dir, path, mut r) = open_on(&[("same.dat", &content)]);
    rewrite(&path, &container(4096, &[("same.dat", &content), ("new.dat", b"x")]));
    r.refresh().unwrap();
    assert_eq!(r.read_file("same.dat").unwrap(), content);
    assert_eq!(r.read_file("new.dat").unwrap(), b"x");
}

#[test]
fn refresh_refuses_a_renamed_member() {
    let (_dir, path, mut r) = open_on(&[("old.dat", b"abc")]);
    rewrite(&path, &container(4096, &[("new.dat", b"abcdef")]));
    let e = r.refresh().expect_err("a renamed member was accepted");
    assert_invalid_data_naming(e, &["old.dat", "new.dat", "renamed"]);
    assert_eq!(r.list_files(), ["old.dat"]);
    assert_eq!(r.file_size("old.dat"), Some(3));
}

/// The header is written once (§1, "The Root Directory Is Fixed At
/// Creation"); a block size that changed under a follower is refused, not
/// adopted.
#[test]
fn refresh_refuses_a_changed_block_size() {
    let (_dir, path, mut r) = open_on(&[("a.dat", b"abc")]);
    assert_eq!(r.block_size(), 4096);
    rewrite(&path, &container(2048, &[("a.dat", b"abcdef")]));
    let e = r.refresh().expect_err("a changed block size was accepted");
    assert_invalid_data_naming(e, &["block size"]);
    assert_eq!(r.block_size(), 4096);
    assert_eq!(r.file_size("a.dat"), Some(3));
}

/// A reader opened on a file serves bytes that can still change; one built
/// from bytes, and a snapshot of either, serves an owned image.
#[test]
fn owned_image_is_reported_by_source() {
    let content = bytes(6, 5000);
    let (_dir, path, mut file_reader) = open_on(&[("m.dat", &content)]);
    assert!(!file_reader.is_owned_image(), "a reader opened on a file reported an owned image");

    let mut snap = file_reader.snapshot_owned().unwrap();
    assert!(snap.is_owned_image());
    assert_eq!(snap.read_file("m.dat").unwrap(), content);

    let mut from_bytes = CtfsReader::from_bytes(std::fs::read(&path).unwrap()).unwrap();
    assert!(from_bytes.is_owned_image());
    assert_eq!(from_bytes.read_file("m.dat").unwrap(), content);
    assert!(from_bytes.snapshot_owned().unwrap().is_owned_image());
}

/// `version()` is the header's version byte: 5 for a full container this
/// writer produces, 6 for a compact one.
#[test]
fn version_is_the_header_version() {
    let (_dir, _path, file_reader) = open_on(&[("m.dat", b"v")]);
    assert_eq!(file_reader.version(), 5);
    assert_eq!(file_reader.profile(), Profile::Full);
    assert_eq!(CtfsReader::from_bytes(container(1024, &[("m.dat", b"v")])).unwrap().version(), 5);

    for compression in [WholeFileCompression::None, WholeFileCompression::Zstd] {
        let mut compact = encode_compact_container(&[("m.dat", b"v")], compression).unwrap();
        if compression == WholeFileCompression::Zstd {
            compact = compress_image(&compact, 3).unwrap();
        }
        let mut r = CtfsReader::from_bytes(compact).unwrap();
        assert_eq!(r.version(), 6);
        assert_eq!(r.profile(), Profile::Compact);
        assert_eq!(r.whole_file_compression(), compression);
        assert_eq!(r.read_file("m.dat").unwrap(), b"v");
    }
}
