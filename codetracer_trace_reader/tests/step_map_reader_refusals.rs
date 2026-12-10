//! What the `step-map.ns` version 2 reader (`internal-files.md`
//! §"`step-map.ns`") reports about a map besides its lists, and the 64-bit
//! bounds it holds every varint and every step id to.
//!
//! * The header's counts are reported as the header states them, and a
//!   loaded map that has lines is not empty.
//! * A varint carries at most 64 bits: a tenth byte above 1, or an eleventh
//!   byte, is refused by name rather than read as a smaller number.
//! * A run whose last id passes `u64::MAX` is refused by name also when its
//!   `gap` and its `repeat` are both 2^32 or more, so that their product
//!   alone overflows.
//! * A lookup inflates only the chunk that can hold its line, so a chunk
//!   whose frame is missing refuses the reads that reach it, and only those.
//! * A chunk's table key is the key of its first record, so a chunk that
//!   holds no record is refused by name, by the full load and by a lookup
//!   alike, rather than read as a chunk with no lines, which would have a
//!   lookup answer that no step ran on a line the full load gives steps.
//!
//! A varint read as the bits that fit, or a run whose ids wrap past 2^64,
//! would answer a breakpoint with steps the trace never recorded; refusing the
//! map by name says what is wrong with it instead.
//!
//! Well-formed maps come from the production writer (`StepMapBuilder`).
//! Malformed ones are assembled by hand from raw chunk contents, because no
//! writer produces them; their frames are compressed exactly as a writer's
//! are.

use codetracer_ctfs::MemberBytes;
use codetracer_trace_reader::ChunkForm;
use codetracer_trace_reader::step_map_reader::StepMapReader;
use codetracer_trace_writer::step_map::{STEP_MAP_FILE_NAME, STEP_MAP_MAGIC, STEP_MAP_VERSION, STEP_MAP_ZSTD_LEVEL, StepMapBuilder};

fn put(v: u64, out: &mut Vec<u8>) {
    let mut v = v;
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// One raw line record: path delta, line field, count, then `(gap, repeat)`
/// runs.
fn rec(path_delta: u64, line: u64, count: u64, runs: &[(u64, u64)]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in [path_delta, line, count] {
        put(v, &mut out);
    }
    for &(gap, repeat) in runs {
        put(gap, &mut out);
        put(repeat, &mut out);
    }
    out
}

/// A member from its header counts `(paths, lines, steps)`, its chunk table
/// as `(frame offset, first key)` entries, and the bytes after the table.
fn assemble(counts: (u32, u32, u64), table: &[(u64, (u64, u32))], frames: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&STEP_MAP_MAGIC.to_le_bytes());
    out.extend_from_slice(&STEP_MAP_VERSION.to_le_bytes());
    out.extend_from_slice(&(table.len() as u32).to_le_bytes());
    out.extend_from_slice(&counts.0.to_le_bytes());
    out.extend_from_slice(&counts.1.to_le_bytes());
    out.extend_from_slice(&counts.2.to_le_bytes());
    for &(offset, (path, line)) in table {
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&path.to_le_bytes());
        out.extend_from_slice(&line.to_le_bytes());
    }
    out.extend_from_slice(frames);
    out
}

fn frame(content: &[u8]) -> Vec<u8> {
    codetracer_ctfs::compress_pledged(content, STEP_MAP_ZSTD_LEVEL, STEP_MAP_FILE_NAME).unwrap()
}

/// A member whose chunks hold `chunks`' contents, each with its table key,
/// their frames back to back.
fn member(counts: (u32, u32, u64), chunks: &[((u64, u32), Vec<u8>)]) -> Vec<u8> {
    let mut table = Vec::new();
    let mut frames = Vec::new();
    for (key, content) in chunks {
        table.push((frames.len() as u64, *key));
        frames.extend_from_slice(&frame(content));
    }
    assemble(counts, &table, &frames)
}

#[test]
fn the_header_counts_are_reported_as_the_header_states_them() {
    // Two paths, three lines, five steps; the step registered at line 0 is
    // filed under line 1.
    let mut b = StepMapBuilder::new();
    for (path, line, step) in [(0, 3, 0), (0, 9, 1), (2, 0, 2), (2, 1, 3), (0, 3, 4)] {
        b.record_step(path, line, step);
    }
    let r = StepMapReader::from_bytes(b.serialize().unwrap()).unwrap();
    assert_eq!((r.path_count(), r.line_count(), r.step_count(), r.chunk_count()), (2, 3, 5, 1));
    let all = r.load_all().unwrap();
    assert!(!all.is_empty(), "a map with three lines is not empty");
    assert_eq!((all.len(), all.step_count()), (3, 5));
    assert_eq!(all.get(&(2, 1)), Some(&[2, 3][..]));

    // The counts are the header's own, read before any chunk is: a header
    // that disagrees with its chunks reports what it states, and the full
    // load refuses it.
    let r = StepMapReader::from_bytes(member((7, 9, 11), &[((0, 5), rec(0, 5, 1, &[(1, 1)]))])).unwrap();
    assert_eq!((r.path_count(), r.line_count(), r.step_count(), r.chunk_count()), (7, 9, 11, 1));
    let err = r.load_all().expect_err("the chunks hold one path, one line and one step");
    assert!(err.contains("header"), "{err}");
}

/// A varint carries at most 64 bits: nine bytes give 63, so a tenth byte may
/// add bit 63 and nothing else. A tenth byte above 1 sets bit 64 or higher,
/// and a tenth byte with its continuation bit set promises an eleventh; each
/// is refused by name, by the full load and by a lookup alike, rather than
/// read as the number left once the excess bits are dropped.
#[test]
fn a_varint_wider_than_64_bits_is_refused_by_name() {
    // A line whose only run has the gap `gap`, given as raw varint bytes.
    let one_line = |gap: &[u8]| [rec(0, 5, 1, &[]), gap.to_vec(), vec![1]].concat();
    let nine_ff = [0xffu8; 9];

    // Control: nine bytes of 0xff and a tenth of 1 are u64::MAX, the widest
    // value there is. The line's one id is the gap less 1.
    let widest = [&nine_ff[..], &[0x01]].concat();
    let bytes = member((1, 1, 1), &[((0, 5), one_line(&widest))]);
    let mut r = StepMapReader::from_bytes(bytes).unwrap();
    assert_eq!(r.load_all().unwrap().get(&(0, 5)), Some(&[u64::MAX - 1][..]), "control");
    assert_eq!(r.lookup(0, 5).unwrap(), Some(vec![u64::MAX - 1]), "control");

    for (gap, what) in [
        ([&nine_ff[..], &[0x02]].concat(), "a tenth byte of 2 is bit 64"),
        ([&nine_ff[..], &[0x7f]].concat(), "a tenth byte of 0x7f is bits 63 to 69"),
        ([&[0x81][..], &[0x80; 9], &[0x00]].concat(), "an eleventh byte"),
    ] {
        let bytes = member((1, 1, 1), &[((0, 5), one_line(&gap))]);
        let err = StepMapReader::from_bytes(bytes.clone()).unwrap().load_all().expect_err(what);
        assert!(err.contains("varint wider than 64 bits") && err.contains("chunk 0"), "{what}: {err}");
        let err = StepMapReader::from_bytes(bytes).unwrap().lookup(0, 5).expect_err(what);
        assert!(err.contains("varint wider than 64 bits") && err.contains("chunk 0"), "{what}: {err}");
    }
}

/// A run's ids are `first + gap * k`; its last one is checked to fit in 64
/// bits. With `gap` and `repeat - 1` both 2^32, the product alone is 2^64,
/// and the run is refused by name — as a lookup of another line of the same
/// chunk checks it, without building any of its ids.
#[test]
fn a_run_whose_gap_and_repeat_reach_2_pow_32_is_refused_when_its_ids_pass_64_bits() {
    const TWO_POW_32: u64 = 1 << 32;
    let chunk = |repeat: u64| [rec(0, 5, 1, &[(1, 1)]), rec(0, 2, repeat, &[(TWO_POW_32, repeat)])].concat();

    // Ids 2^32 - 1, 2^33 - 1, …, the last 2^32 - 1 + 2^32 × 2^32.
    let mut r = StepMapReader::from_bytes(member((1, 2, u64::MAX), &[((0, 5), chunk(TWO_POW_32 + 1))])).unwrap();
    let err = r.lookup(0, 5).expect_err("the chunk's second line runs past 2^64");
    assert!(err.contains("overflow 64 bits") && err.contains("(0, 7)"), "{err}");

    // Control: 2^31 + 1 repeats end on 2^32 - 1 + 2^63, inside 64 bits. Only
    // the first line is looked up; the second is checked, not built.
    let mut r = StepMapReader::from_bytes(member((1, 2, u64::MAX), &[((0, 5), chunk((1 << 31) + 1))])).unwrap();
    assert_eq!(r.lookup(0, 5).unwrap(), Some(vec![0]), "control");
}

/// Two chunks whose table entries share a frame offset leave the first with
/// an empty frame, which declares no content size. Parsing the table inflates
/// no frame, and a lookup inflates only the chunk that can hold its line: the
/// second chunk's lines are answered, and the first chunk's frame is refused
/// by every read that reaches it — a lookup of one of its lines, and the full
/// load.
#[test]
fn a_lookup_inflates_only_the_chunk_that_can_hold_its_line() {
    let second = rec(0, 9, 2, &[(4, 2)]);
    let bytes = assemble((1, 2, 3), &[(0, (0, 5)), (0, (0, 9))], &frame(&second));
    let mut r = StepMapReader::from_bytes(bytes).expect("the table is parsed without inflating a frame");
    assert_eq!(r.chunk_count(), 2);
    assert_eq!(r.lookup(0, 9).unwrap(), Some(vec![3, 7]), "the second chunk is whole");
    assert_eq!(r.lookup(0, 12).unwrap(), None, "a line of the second chunk that never ran");
    let err = r.lookup(0, 5).expect_err("the first chunk's frame is empty");
    assert!(err.contains("chunk 0") && err.contains("declare"), "{err}");
    let err = r.load_all().expect_err("the full load inflates every chunk");
    assert!(err.contains("chunk 0") && err.contains("declare"), "{err}");
}

/// A chunk's table key is the key of its first record, so a chunk that holds
/// no record — a frame that inflates to nothing or, in a compact container, a
/// chunk of no bytes whose table entry shares the next one's offset — is
/// refused by name, by the full load and by a lookup alike. Read as a chunk
/// with no lines, it would split the two: the table sends a lookup of line 20
/// to the empty chunk 1, which would answer that no step ran there, while the
/// full load gives line 20 the id chunk 0 holds for it.
#[test]
fn a_chunk_that_holds_no_record_is_refused_by_the_full_load_and_a_lookup_alike() {
    // Chunk 0, keyed (0, 5), holds (0, 5) and (0, 20); chunk 1, keyed
    // (0, 10), holds nothing; chunk 2, keyed (0, 30), holds (0, 30).
    let first = [rec(0, 5, 1, &[(1, 1)]), rec(0, 15, 1, &[(2, 1)])].concat();
    let last = rec(0, 30, 1, &[(3, 1)]);
    let at = first.len() as u64;
    let stored = [&first[..], &last[..]].concat();
    for (form, whole, holed) in [
        (
            ChunkForm::Framed,
            member((1, 3, 3), &[((0, 5), first.clone()), ((0, 30), last.clone())]),
            member((1, 3, 3), &[((0, 5), first.clone()), ((0, 10), Vec::new()), ((0, 30), last.clone())]),
        ),
        (
            ChunkForm::Stored,
            assemble((1, 3, 3), &[(0, (0, 5)), (at, (0, 30))], &stored),
            assemble((1, 3, 3), &[(0, (0, 5)), (at, (0, 10)), (at, (0, 30))], &stored),
        ),
    ] {
        // What the full load and a lookup each answer for line 20.
        let answers = |bytes: &[u8]| {
            let open = || StepMapReader::from_member_as(MemberBytes::from(bytes.to_vec()), form);
            let full = open().and_then(|r| r.load_all()).map(|all| all.get(&(0, 20)).map(<[u64]>::to_vec));
            (full, open().and_then(|mut r| r.lookup(0, 20)))
        };
        let control = (Ok(Some(vec![1])), Ok(Some(vec![1])));
        assert_eq!(answers(&whole), control, "{form:?}: without chunk 1, both give line 20 its id");
        let (full, looked_up) = answers(&holed);
        for (way, answer) in [("the full load", &full), ("a lookup", &looked_up)] {
            let refused = answer
                .as_ref()
                .is_err_and(|err| err.contains("chunk 1") && err.contains("table key") && err.contains("(0, 10)"));
            assert!(
                refused,
                "{form:?}: {way} must refuse chunk 1 by name; the full load answers {full:?}, a lookup {looked_up:?}"
            );
        }
    }
}
