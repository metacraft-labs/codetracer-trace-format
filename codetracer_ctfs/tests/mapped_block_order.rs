//! A mapped member's bytes are the data blocks its mapping names, in slot
//! order (`ctfs-container.md` §4), whatever their physical order in the
//! container.
//!
//! The production writer allocates a member's data blocks in ascending order,
//! so a reader that read "blocks it believes are consecutive" as one range
//! would pass every round trip of the writer's own output. These containers
//! are written by the production `CtfsWriter` and then have one mapping block
//! rewritten so its slots name the blocks in another order; `read_at`, which
//! resolves and reads one block at a time, is the oracle for `read_file` and
//! `read_member`, in both the file-backed and the in-memory reader.

use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};

const BS: usize = 1024;
/// Offset of the first `FileEntry` in a version-5 container (§1, §2).
const ENTRY0: usize = 16;

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

fn put_u64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

/// A container whose only member, `m.dat`, is two full blocks of distinct
/// bytes, and the member's mapping block and its two data blocks.
fn two_block_member() -> (Vec<u8>, usize, [u64; 2]) {
    let mut w = CtfsWriter::create_in_memory(BS as u32, 31, CompressionMethod::None).unwrap();
    let h = w.add_file("m.dat").unwrap();
    let content: Vec<u8> = (0..2 * BS).map(|i| if i < BS { 0xA0 } else { 0xB0 } ^ (i as u8)).collect();
    w.write(h, &content).unwrap();
    let c = w.finish_to_bytes().unwrap();

    assert_eq!(u64_at(&c, ENTRY0), 2 * BS as u64, "size of m.dat");
    let map_block = u64_at(&c, ENTRY0 + 8);
    assert_eq!(map_block >> 63, 0, "a two-block member is mapped, not direct");
    let map_at = map_block as usize * BS;
    let data = [u64_at(&c, map_at), u64_at(&c, map_at + 8)];
    assert_eq!(&c[data[0] as usize * BS..][..BS], &content[..BS]);
    assert_eq!(&c[data[1] as usize * BS..][..BS], &content[BS..]);
    (c, map_at, data)
}

fn block(c: &[u8], b: u64) -> &[u8] {
    &c[b as usize * BS..][..BS]
}

/// Read `m.dat` every way the reader offers, from a file and from bytes, and
/// check each against `want`.
fn assert_reads_as(c: &[u8], want: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("order.ct");
    std::fs::write(&path, c).unwrap();
    for (how, mut r) in [
        ("file", CtfsReader::open(&path).unwrap()),
        ("bytes", CtfsReader::from_bytes(c.to_vec()).unwrap()),
    ] {
        let mut per_block = vec![0u8; want.len()];
        assert_eq!(r.read_at("m.dat", 0, &mut per_block).unwrap(), want.len());
        assert!(per_block == want, "{how}: read_at differs from the mapping");
        assert!(r.read_file("m.dat").unwrap() == want, "{how}: read_file differs from the mapping");
        let member = r.read_member("m.dat").unwrap();
        assert_eq!(member.len(), want.len());
        assert!(member.to_vec().unwrap() == want, "{how}: read_member differs from the mapping");
        // A range that spans the two blocks.
        let mid = BS - 3..BS + 5;
        assert!(
            *member.get(mid.start, mid.end).unwrap() == want[mid],
            "{how}: read_member range across blocks"
        );
    }
}

/// Slots naming two physically adjacent blocks in DESCENDING order: the
/// second block of the member is the one physically before the first.
#[test]
fn descending_adjacent_blocks_read_in_slot_order() {
    let (mut c, map_at, [d0, d1]) = two_block_member();
    assert_eq!(d1, d0 + 1, "the writer allocated the two data blocks adjacently");
    put_u64(&mut c, map_at, d1);
    put_u64(&mut c, map_at + 8, d0);
    let want: Vec<u8> = [block(&c, d1), block(&c, d0)].concat();
    assert_reads_as(&c, &want);
}

/// Both slots naming the same data block: the member is that block twice.
#[test]
fn a_block_named_twice_reads_twice() {
    let (mut c, map_at, [d0, _]) = two_block_member();
    put_u64(&mut c, map_at + 8, d0);
    let want: Vec<u8> = [block(&c, d0), block(&c, d0)].concat();
    assert_reads_as(&c, &want);
}
