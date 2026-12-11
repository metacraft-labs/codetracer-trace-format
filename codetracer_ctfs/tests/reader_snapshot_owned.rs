//! `CtfsReader::snapshot_owned`: an immutable owned image of the container a
//! reader holds. From a file-backed reader it copies the whole container out
//! of the file the reader already has open -- so a snapshot taken before the
//! file is cut short still serves every member -- and from a reader that
//! already serves an owned image (a compact container is always one) it shares
//! that image.
//!
//! The containers are written by the production `CtfsWriter` and
//! `compact::encode_compact_container`, with members interleaved so their
//! blocks are not contiguous, and read back through the real reader. No mocks.

use codetracer_ctfs::compact::{encode_compact_container, Profile, WholeFileCompression};
use codetracer_ctfs::{CtfsReader, CtfsWriter};

fn bytes(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// Members of several blocks each, written a slice at a time in turn.
fn members() -> Vec<(&'static str, Vec<u8>)> {
    vec![("calls.dat", bytes(1, 9000)), ("values.dat", bytes(2, 5000)), ("meta.json", bytes(3, 30))]
}

fn full_container(path: &std::path::Path) -> Vec<(&'static str, Vec<u8>)> {
    let members = members();
    let mut w = CtfsWriter::create(path, 1024, 8).unwrap();
    let handles: Vec<_> = members.iter().map(|(name, _)| w.add_file(name).unwrap()).collect();
    for start in (0..9000).step_by(700) {
        for (h, (_, data)) in handles.iter().zip(&members) {
            if start < data.len() {
                w.write(*h, &data[start..(start + 700).min(data.len())]).unwrap();
            }
        }
    }
    w.close().unwrap();
    members
}

fn assert_serves(reader: &mut CtfsReader, members: &[(&str, Vec<u8>)]) {
    assert_eq!(reader.list_files(), members.iter().map(|(n, _)| n.to_string()).collect::<Vec<_>>());
    for (name, data) in members {
        assert_eq!(reader.read_file(name).unwrap(), *data, "{name}");
        assert_eq!(reader.read_member(name).unwrap().to_vec().unwrap(), *data, "{name}");
    }
}

#[test]
fn a_snapshot_of_a_file_backed_reader_holds_the_whole_container() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.ct");
    let members = full_container(&path);
    let mut reader = CtfsReader::open(&path).unwrap();
    assert!(!reader.is_owned_image());

    let mut snapshot = reader.snapshot_owned().unwrap();
    assert!(snapshot.is_owned_image());
    assert_eq!(snapshot.block_size(), 1024);
    assert_serves(&mut snapshot, &members);

    // Cut the file short: the snapshot is unaffected, the file-backed
    // reader is not.
    std::fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(1024).unwrap();
    assert_serves(&mut snapshot, &members);
    assert!(reader.read_file("calls.dat").is_err());
}

#[test]
fn a_snapshot_of_an_owned_image_serves_the_same_members() {
    let members = members();
    let borrowed: Vec<(&str, &[u8])> = members.iter().map(|(n, d)| (*n, d.as_slice())).collect();
    let image = encode_compact_container(&borrowed, WholeFileCompression::None).unwrap();
    let mut reader = CtfsReader::from_bytes(image).unwrap();
    assert_eq!(reader.profile(), Profile::Compact);

    let mut snapshot = reader.snapshot_owned().unwrap();
    assert!(snapshot.is_owned_image());
    assert_eq!(snapshot.profile(), Profile::Compact);
    assert_eq!(snapshot.version(), reader.version());
    assert_serves(&mut snapshot, &members);
    assert_serves(&mut reader, &members);
}
