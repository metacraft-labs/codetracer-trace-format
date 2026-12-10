//! Every reader refuses a member whose block mapping holds a null pointer
//! past level 1, naming the pointer, instead of resolving it to block 0 --
//! the root directory -- and serving that block's bytes as the member's. The
//! pointers are the chain pointer to level 2 (slot N-1 of the mapping root)
//! and a level-2 child pointer.
//!
//! The container is written by the production `CtfsWriter` with 1024-byte
//! blocks, so a 140-block member reaches level 2 (127 data pointers per
//! mapping block); each damaged container is that output with one pointer
//! changed. Every reader and every read path is asked: `CtfsReader` from the
//! file and from bytes (`read_file`, `read_at`, `read_member`) and
//! `ConcurrentCtfsReader` (`read_file`, `read_at`). No mocks.

use std::path::Path;

use codetracer_ctfs::{ConcurrentCtfsReader, CtfsReader, CtfsWriter};

const BS: usize = 1024;
/// Data pointers per mapping block: N - 1 of its N = 1024 / 8 slots.
const USABLE: usize = BS / 8 - 1;
const BLOCKS: usize = 140;

fn data() -> Vec<u8> {
    (0..BLOCKS * BS).map(|i| (i % 253) as u8).collect()
}

fn u64_at(c: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(c[at..at + 8].try_into().unwrap())
}

/// Slot `i` of mapping block `b`.
fn slot(b: u64, i: usize) -> usize {
    b as usize * BS + i * 8
}

/// A container holding `deep.dat`, `BLOCKS` blocks long, and its mapping
/// root (the untagged `MapBlock` of entry 0).
fn container(path: &Path) -> (Vec<u8>, u64) {
    let mut w = CtfsWriter::create(path, BS as u32, 4).unwrap();
    let h = w.add_file("deep.dat").unwrap();
    w.write(h, &data()).unwrap();
    w.close().unwrap();
    let c = std::fs::read(path).unwrap();
    let root = u64_at(&c, 16 + 8);
    assert!(root != 0 && root >> 63 == 0, "a {BLOCKS}-block member is mapped");
    (c, root)
}

/// Every reader's answer for `deep.dat` when reading logical block `block`,
/// as error text; panics if any of them serves the block.
fn refusals(path: &Path, block: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 16];
    let offset = (block * BS + 3) as u64;
    let bytes = std::fs::read(path).unwrap();
    for (what, mut r) in [
        ("CtfsReader::open", CtfsReader::open(path).unwrap()),
        ("CtfsReader::from_bytes", CtfsReader::from_bytes(bytes).unwrap()),
    ] {
        match r.read_file("deep.dat") {
            Ok(_) => panic!("{what}: read_file served a damaged member"),
            Err(e) => out.push(e.to_string()),
        }
        match r.read_at("deep.dat", offset, &mut buf) {
            Ok(n) => panic!("{what}: read_at served {n} bytes of a damaged block"),
            Err(e) => out.push(e.to_string()),
        }
        match r.read_member("deep.dat") {
            Ok(_) => panic!("{what}: read_member served a damaged member"),
            Err(e) => out.push(e.to_string()),
        }
    }
    let r = ConcurrentCtfsReader::open(path).unwrap();
    match r.read_file("deep.dat") {
        Ok(_) => panic!("ConcurrentCtfsReader: read_file served a damaged member"),
        Err(e) => out.push(e.to_string()),
    }
    match r.read_at("deep.dat", offset, &mut buf) {
        Ok(n) => panic!("ConcurrentCtfsReader: read_at served {n} bytes of a damaged block"),
        Err(e) => out.push(e.to_string()),
    }
    out
}

fn damaged(path: &Path, c: &[u8], at: usize, value: u64) {
    let mut c = c.to_vec();
    c[at..at + 8].copy_from_slice(&value.to_le_bytes());
    std::fs::write(path, c).unwrap();
}

#[test]
fn a_null_chain_pointer_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.ct");
    let (c, root) = container(&path);
    damaged(&path, &c, slot(root, USABLE), 0);
    for e in refusals(&path, USABLE + 2) {
        assert!(e.contains("null chain pointer"), "{e}");
    }
}

#[test]
fn a_null_level_2_child_pointer_is_refused_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("n.ct");
    let (c, root) = container(&path);
    let level2 = u64_at(&c, slot(root, USABLE));
    damaged(&path, &c, slot(level2, 0), 0);
    for e in refusals(&path, USABLE + 2) {
        assert!(e.contains("null mapping pointer"), "{e}");
    }
}
