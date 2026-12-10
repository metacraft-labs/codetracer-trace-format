//! `MemberBytes::get` on a member of an in-memory container borrows a range
//! that lies in one physically contiguous run of the member -- including a
//! range that starts exactly where a run starts -- and assembles only a range
//! that straddles two runs.
//!
//! The member's blocks interleave with another member's, so each of its data
//! blocks is a run of its own. The container is written by the production
//! `CtfsWriter` and read by the production `CtfsReader`. No mocks.

use std::borrow::Cow;

use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};

const BS: usize = 1024;

fn bytes(seed: u8, n: usize) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(11).wrapping_add(seed) ^ (i / BS) as u8).collect()
}

#[test]
fn a_range_inside_one_run_is_borrowed_and_one_across_runs_is_assembled() {
    let (a, b) = (bytes(1, 4 * BS), bytes(2, 4 * BS));
    let mut w = CtfsWriter::create_in_memory(BS as u32, 4, CompressionMethod::None).unwrap();
    let (ha, hb) = (w.add_file("a.dat").unwrap(), w.add_file("b.dat").unwrap());
    for (ca, cb) in a.chunks(BS).zip(b.chunks(BS)) {
        w.write(ha, ca).unwrap();
        w.write(hb, cb).unwrap();
    }
    let mut reader = CtfsReader::from_bytes(w.finish_to_bytes().unwrap()).unwrap();
    let member = reader.read_member("a.dat").unwrap();
    assert_eq!(member.len(), a.len());

    for block in 0..4 {
        let start = block * BS;
        for (from, to) in [(start, start + 10), (start, start + BS), (start + 5, start + BS)] {
            let got = member.get(from, to).unwrap();
            assert_eq!(&got[..], &a[from..to]);
            assert!(matches!(got, Cow::Borrowed(_)), "bytes {from}..{to} lie in one run and are borrowed");
        }
    }
    for block in 1..4 {
        let (from, to) = (block * BS - 3, block * BS + 3);
        let got = member.get(from, to).unwrap();
        assert_eq!(&got[..], &a[from..to]);
        assert!(matches!(got, Cow::Owned(_)), "bytes {from}..{to} straddle two runs and are assembled");
    }
}
