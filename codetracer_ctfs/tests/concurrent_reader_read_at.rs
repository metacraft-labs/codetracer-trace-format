//! `ConcurrentCtfsReader::read_at` reads a member's bytes from any offset,
//! across the ends of its data blocks, whether or not those blocks are
//! adjacent in the container, and agrees with `CtfsReader::read_at`.
//!
//! The two members here are written in alternation, so each one's data blocks
//! lie between the other's: a read that ran past the end of a data block
//! would return the other member's bytes. The container is written by the
//! production `CtfsWriter`. No mocks.

use codetracer_ctfs::{ConcurrentCtfsReader, CtfsReader, CtfsWriter};

const BS: usize = 1024;

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(13).wrapping_add(seed) ^ (i / BS) as u8).collect()
}

#[test]
fn a_read_spanning_data_blocks_returns_the_members_own_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.ct");
    let (a, b) = (bytes(1, 6 * BS + 100), bytes(2, 6 * BS + 100));
    let mut w = CtfsWriter::create(&path, BS as u32, 4).unwrap();
    let (ha, hb) = (w.add_file("a.dat").unwrap(), w.add_file("b.dat").unwrap());
    for (ca, cb) in a.chunks(BS).zip(b.chunks(BS)) {
        w.write(ha, ca).unwrap();
        w.write(hb, cb).unwrap();
    }
    w.close().unwrap();

    let concurrent = ConcurrentCtfsReader::open(&path).unwrap();
    let mut reader = CtfsReader::open(&path).unwrap();
    for (name, data) in [("a.dat", &a), ("b.dat", &b)] {
        for (offset, len) in [(BS - 10, 20), (1, 3 * BS), (2 * BS - 1, 2), (0, a.len()), (5 * BS + 7, 2 * BS)] {
            let want = &data[offset..(offset + len).min(data.len())];
            let mut buf = vec![0u8; len];
            let n = concurrent.read_at(name, offset as u64, &mut buf).unwrap();
            assert_eq!(&buf[..n], want, "{name} at {offset}, {len} bytes: ConcurrentCtfsReader");
            let mut buf = vec![0u8; len];
            let n = reader.read_at(name, offset as u64, &mut buf).unwrap();
            assert_eq!(&buf[..n], want, "{name} at {offset}, {len} bytes: CtfsReader");
        }
    }
}
