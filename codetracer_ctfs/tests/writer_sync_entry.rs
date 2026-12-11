//! `CtfsWriter::sync_entry` makes everything written to a member so far
//! readable while the writer is still open, including the partial last block
//! that is still in the write buffer; and its two halves, `write_pending` then
//! `publish_entry`, do the same for several members published together.
//!
//! The readers here open the container file the writer is still writing. The
//! container is written by the production `CtfsWriter`. No mocks.

use codetracer_ctfs::{CtfsReader, CtfsWriter};

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(29).wrapping_add(seed)).collect()
}

#[test]
fn a_synced_member_reads_back_while_the_writer_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.ct");
    let mut w = CtfsWriter::create(&path, 4096, 4).unwrap();
    let h = w.add_file("events.log").unwrap();

    // A partial direct block.
    let mut want = bytes(1, 100);
    w.write(h, &want).unwrap();
    w.sync_entry(h).unwrap();
    assert_eq!(CtfsReader::open(&path).unwrap().read_file("events.log").unwrap(), want);

    // Whole blocks and a partial one, through a mapping block.
    let more = bytes(2, 9000);
    w.write(h, &more).unwrap();
    want.extend_from_slice(&more);
    w.sync_entry(h).unwrap();
    assert_eq!(CtfsReader::open(&path).unwrap().read_file("events.log").unwrap(), want);

    w.close().unwrap();
    assert_eq!(CtfsReader::open(&path).unwrap().read_file("events.log").unwrap(), want);
}

#[test]
fn members_published_together_read_back_while_the_writer_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.ct");
    let mut w = CtfsWriter::create(&path, 1024, 4).unwrap();
    let a = w.add_file("calls.dat").unwrap();
    let b = w.add_file("values.dat").unwrap();
    let (data_a, data_b) = (bytes(3, 700), bytes(4, 2500));
    w.write(a, &data_a).unwrap();
    w.write(b, &data_b).unwrap();

    w.write_pending(a).unwrap();
    w.write_pending(b).unwrap();
    w.publish_entry(a).unwrap();
    w.publish_entry(b).unwrap();
    w.flush().unwrap();

    let mut reader = CtfsReader::open(&path).unwrap();
    assert_eq!(reader.read_file("calls.dat").unwrap(), data_a);
    assert_eq!(reader.read_file("values.dat").unwrap(), data_b);
    w.close().unwrap();
}
