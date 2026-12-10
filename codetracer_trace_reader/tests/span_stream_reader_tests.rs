//! The span stream (`spans.dat`, `spans.idx`) and the span-type index
//! (`spantype.ns`), read back as `span_stream_reader` documents:
//!
//! * a record is located through the index's cumulative column, never by
//!   `index / chunk_size`, so a chunk may be short anywhere, even empty;
//! * the index is checked when the reader is made, before any chunk is
//!   decoded: a header or an entry that could mis-address a record is refused,
//!   naming `spans.idx`;
//! * a chunk is decoded only when one of its records is asked for, and the
//!   last chunk decoded is kept;
//! * the last indexed chunk ends where its zstd frame ends, since a container
//!   still being written may already hold the start of the next chunk;
//! * a consumer following a recording remembers `chunk_count()` and asks a
//!   reader of the grown container for the spans sealed since.
//!
//! Streams are laid out by the shipped writer: `SpanStreamBuilder` for a
//! stream on its own, `CtfsTraceWriter` for a container. Bytes are crafted
//! only to damage an index or a chunk, or to show a container mid-write.

use std::path::{Path, PathBuf};

use codetracer_ctfs::CtfsReader;
use codetracer_ctfs::compact::Profile;
use codetracer_trace_reader::ChunkForm;
use codetracer_trace_reader::span_stream_reader::{SpanStreamReader, read_span_type_namespace};
use codetracer_trace_types::Line;
use codetracer_trace_writer::compact_profile::DEFAULT_RAW_BYTE_THRESHOLD;
use codetracer_trace_writer::ctfs_writer::{CtfsOutput, CtfsTraceWriter};
use codetracer_trace_writer::span_stream::{
    SPAN_STATUS_ERROR, SPAN_STATUS_OK, SPAN_STATUS_UNKNOWN, SPANS_INDEX_ENTRY_SIZE, SPANS_INDEX_HEADER_SIZE, SpanRecord, SpanStreamBuilder,
    SpanTypeEntry,
};
use codetracer_trace_writer::trace_writer::TraceWriter;

/// The settled record of span `id`, of type `span_type`. Every field depends
/// on `id`, so no two spans read back alike.
fn settled(id: u64, span_type: &str) -> SpanRecord {
    SpanRecord {
        span_id: id,
        parent_span_id: id - 1,
        status: if id.is_multiple_of(2) { SPAN_STATUS_OK } else { SPAN_STATUS_ERROR },
        start_wall_ns: 1_000 * id,
        end_wall_ns: 1_000 * id + 500,
        thread_id: 7,
        start_step: 10 * id,
        end_step: 10 * id + 9,
        span_type: span_type.to_string(),
        label: format!("span {id}"),
        contiguous_on_one_thread: true,
        metadata: vec![("n".to_string(), id.to_string())],
        ..SpanRecord::default()
    }
}

/// The open record of span `id`: appended when it starts, before its end is
/// known.
fn opened(id: u64, span_type: &str) -> SpanRecord {
    SpanRecord {
        is_open: true,
        status: SPAN_STATUS_UNKNOWN,
        end_wall_ns: 0,
        end_step: 0,
        ..settled(id, span_type)
    }
}

/// `spans.dat` and `spans.idx` as the writer lays them out, one chunk per
/// group of `chunks`: each group is pushed and then sealed, so its chunk is
/// short unless the group holds `chunk_size` records, when the last push
/// seals it.
fn framed_stream(chunk_size: usize, chunks: &[Vec<SpanRecord>]) -> (Vec<u8>, Vec<u8>) {
    let mut builder = SpanStreamBuilder::new(chunk_size);
    let mut dat = Vec::new();
    let mut idx = builder.index_header().to_vec();
    for group in chunks {
        let mut sealed = Vec::new();
        for record in group {
            sealed.extend(builder.push(record).unwrap());
        }
        sealed.extend(builder.seal().unwrap());
        assert_eq!(sealed.len(), 1, "each group is exactly one chunk");
        dat.extend_from_slice(&sealed[0].data);
        idx.extend_from_slice(&sealed[0].index_entry);
    }
    (dat, idx)
}

/// Ten settled spans in chunks of 3, 1, 4 and 2 records under a seal-at
/// threshold of 4: short chunks before and after a full one.
fn short_chunks() -> (Vec<u8>, Vec<u8>, Vec<SpanRecord>) {
    let records: Vec<SpanRecord> = (1..=10).map(|id| settled(id, "request")).collect();
    let groups = [
        records[0..3].to_vec(),
        records[3..4].to_vec(),
        records[4..8].to_vec(),
        records[8..10].to_vec(),
    ];
    let (dat, idx) = framed_stream(4, &groups);
    (dat, idx, records)
}

fn reader_of(dat: &[u8], idx: &[u8]) -> SpanStreamReader {
    SpanStreamReader::from_members(dat.to_vec(), idx, ChunkForm::Framed).unwrap()
}

/// Entry `i` of `idx`: `(offset, cumulative_records)`.
fn entry(idx: &[u8], i: usize) -> (u64, u64) {
    let at = SPANS_INDEX_HEADER_SIZE + i * SPANS_INDEX_ENTRY_SIZE;
    let u64_at = |o: usize| u64::from_le_bytes(idx[o..o + 8].try_into().unwrap());
    (u64_at(at), u64_at(at + 8))
}

/// `idx` with entry `i` replaced by `(offset, cumulative)`.
fn with_entry(idx: &[u8], i: usize, offset: u64, cumulative: u64) -> Vec<u8> {
    let mut idx = idx.to_vec();
    let at = SPANS_INDEX_HEADER_SIZE + i * SPANS_INDEX_ENTRY_SIZE;
    idx[at..at + 8].copy_from_slice(&offset.to_le_bytes());
    idx[at + 8..at + 16].copy_from_slice(&cumulative.to_le_bytes());
    idx
}

/// `idx`'s header followed by `entries`.
fn index_with(idx: &[u8], entries: &[(u64, u64)]) -> Vec<u8> {
    let mut out = idx[..SPANS_INDEX_HEADER_SIZE].to_vec();
    for (offset, cumulative) in entries {
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&cumulative.to_le_bytes());
    }
    out
}

/// The refusal of `spans.idx` by `from_members`, which must name the member.
fn refusal(dat: &[u8], idx: &[u8]) -> String {
    let err = SpanStreamReader::from_members(dat.to_vec(), idx, ChunkForm::Framed).unwrap_err();
    assert!(err.contains("spans.idx"), "the refusal names spans.idx: {err}");
    err
}

#[test]
fn records_are_located_through_the_cumulative_column_when_chunks_are_short() {
    let (dat, idx, records) = short_chunks();
    let mut reader = reader_of(&dat, &idx);
    assert_eq!(reader.count(), 10);
    assert_eq!(reader.chunk_count(), 4);
    assert_eq!(reader.chunk_size_records(), 4, "the seal-at threshold, as the header gives it");

    let firsts: Vec<u64> = (0..4).map(|c| reader.first_record_of_chunk(c)).collect();
    assert_eq!(firsts, [0, 3, 4, 8]);
    let held: Vec<u64> = (0..4).map(|c| reader.records_in_chunk(c)).collect();
    assert_eq!(held, [3, 1, 4, 2]);
    // Past the last chunk: no records, and the next one would start at the count.
    for c in [4, 5, 100] {
        assert_eq!(reader.first_record_of_chunk(c), 10, "chunk {c}");
        assert_eq!(reader.records_in_chunk(c), 0, "chunk {c}");
    }

    // Record 3 is chunk 1's only record, though 3 / chunk_size is chunk 0;
    // record 8 is in chunk 3, though 8 / chunk_size is chunk 2.
    for index in (0..10).rev() {
        assert_eq!(reader.read_span(index).unwrap(), records[index as usize], "record {index}");
    }
}

#[test]
fn a_record_past_the_count_is_refused() {
    let (dat, idx, _) = short_chunks();
    let mut reader = reader_of(&dat, &idx);
    for index in [10, 11, u64::MAX] {
        let err = reader.read_span(index).unwrap_err();
        assert!(err.contains("out of range"), "record {index}: {err}");
    }
}

#[test]
fn opening_decodes_nothing_and_only_the_last_decoded_chunk_is_kept() {
    let (dat, idx, records) = short_chunks();
    let mut reader = reader_of(&dat, &idx);
    assert_eq!(reader.decodes(), 0, "the counts come from the index");
    assert_eq!(reader.count(), 10);
    assert_eq!(reader.decodes(), 0);

    assert_eq!(reader.read_span(5).unwrap(), records[5]);
    assert_eq!(reader.decodes(), 1);
    // Chunk 2 holds records 4..8: it is kept, so these decode nothing.
    assert_eq!(reader.read_span(7).unwrap(), records[7]);
    assert_eq!(reader.read_span(4).unwrap(), records[4]);
    assert_eq!(reader.decodes(), 1);

    assert_eq!(reader.read_span(3).unwrap(), records[3]);
    assert_eq!(reader.decodes(), 2, "chunk 1 is decoded");
    assert_eq!(reader.read_span(6).unwrap(), records[6]);
    assert_eq!(reader.decodes(), 3, "chunk 2 was let go when chunk 1 was decoded");
}

#[test]
fn chunk_ranges_are_read_in_append_order_and_out_of_range_ones_are_refused() {
    let (dat, idx, records) = short_chunks();
    let reader = reader_of(&dat, &idx);
    assert_eq!(reader.read_all_span_records().unwrap(), records);
    assert_eq!(reader.read_spans_in_chunks(0, 4).unwrap(), records);
    assert_eq!(reader.read_spans_in_chunks(1, 3).unwrap(), records[3..8]);
    assert_eq!(reader.read_spans_in_chunks(3, 4).unwrap(), records[8..10]);
    assert!(reader.read_spans_in_chunks(2, 2).unwrap().is_empty());
    assert!(reader.read_spans_in_chunks(4, 4).unwrap().is_empty());

    for (from, to) in [(0, 5), (3, 2), (5, 5), (5, 4)] {
        let err = reader.read_spans_in_chunks(from, to).unwrap_err();
        assert!(err.contains("out of range"), "[{from}, {to}): {err}");
    }
}

#[test]
fn the_spans_sealed_since_a_known_chunk_count_are_the_later_chunks() {
    let (dat, idx, records) = short_chunks();
    let reader = reader_of(&dat, &idx);
    assert_eq!(reader.read_spans_since(0).unwrap(), records);
    assert_eq!(reader.read_spans_since(2).unwrap(), records[4..10]);
    assert_eq!(reader.read_spans_since(3).unwrap(), records[8..10]);
    assert!(reader.read_spans_since(4).unwrap().is_empty(), "nothing sealed since");

    let err = reader.read_spans_since(5).unwrap_err();
    assert!(err.contains("cannot shrink"), "{err}");
}

#[test]
fn settled_spans_keep_the_last_record_of_each_span_in_span_id_order() {
    let (dat, idx) = framed_stream(
        64,
        &[
            vec![opened(2, "process"), opened(1, "process")],
            vec![settled(2, "process"), opened(3, "test")],
            vec![settled(1, "process")],
        ],
    );
    let reader = reader_of(&dat, &idx);
    assert_eq!(reader.count(), 5, "an open record and its settled one count as two");
    assert_eq!(
        reader.settled_spans().unwrap(),
        [settled(1, "process"), settled(2, "process"), opened(3, "test")]
    );
}

#[test]
fn a_page_starts_at_a_span_id_and_a_zero_limit_means_no_limit() {
    let (dat, idx) = framed_stream(
        2,
        &[
            vec![opened(4, "test"), opened(1, "test")],
            vec![settled(3, "test"), settled(4, "test")],
            vec![settled(2, "test")],
        ],
    );
    let reader = reader_of(&dat, &idx);
    let all = [settled(2, "test"), settled(3, "test"), settled(4, "test")];
    assert_eq!(reader.page_spans(2, 0).unwrap(), all);
    assert_eq!(reader.page_spans(2, 2).unwrap(), all[..2]);
    assert_eq!(reader.page_spans(3, 1).unwrap(), all[1..2]);
    assert_eq!(reader.page_spans(3, 10).unwrap(), all[1..]);
    assert_eq!(reader.page_spans(0, 1).unwrap(), [opened(1, "test")]);
    assert!(reader.page_spans(5, 0).unwrap().is_empty());
}

#[test]
fn a_stream_with_no_chunk_has_no_records() {
    let (_, idx, _) = short_chunks();
    let mut reader = reader_of(&[], &idx[..SPANS_INDEX_HEADER_SIZE]);
    assert_eq!((reader.count(), reader.chunk_count()), (0, 0));
    assert_eq!(reader.chunk_size_records(), 4);
    assert!(reader.read_all_span_records().unwrap().is_empty());
    assert!(reader.settled_spans().unwrap().is_empty());
    assert!(reader.read_spans_since(0).unwrap().is_empty());
    assert!(reader.read_span(0).is_err());
}

#[test]
fn an_index_entry_naming_no_bytes_is_an_empty_chunk() {
    // Offsets and counts need only not decrease: an entry with the offset and
    // the count of the one before it names a chunk of no bytes and no record,
    // in the middle of the stream or at the very end of `spans.dat`.
    let records = [settled(1, "request"), settled(2, "request"), settled(3, "request")];
    let (dat, idx) = framed_stream(64, &[records[..2].to_vec(), records[2..].to_vec()]);
    let second = entry(&idx, 1).0;
    let end = dat.len() as u64;
    let idx = index_with(&idx, &[(0, 2), (second, 2), (second, 3), (end, 3)]);

    let mut reader = reader_of(&dat, &idx);
    assert_eq!((reader.count(), reader.chunk_count()), (3, 4));
    let held: Vec<u64> = (0..4).map(|c| reader.records_in_chunk(c)).collect();
    assert_eq!(held, [2, 0, 1, 0]);
    assert_eq!(reader.read_all_span_records().unwrap(), records);
    assert!(reader.read_spans_in_chunks(1, 2).unwrap().is_empty());
    assert!(reader.read_spans_in_chunks(3, 4).unwrap().is_empty());
    assert!(reader.read_spans_since(3).unwrap().is_empty());
    assert_eq!(reader.read_spans_in_chunks(2, 3).unwrap(), records[2..]);
    assert_eq!(reader.read_span(2).unwrap(), records[2], "record 2 is chunk 2's, not the empty chunk 1's");
}

#[test]
fn the_last_indexed_chunk_ends_where_its_zstd_frame_ends() {
    // A reader racing the writer: `spans.dat` already holds the first bytes
    // of a third chunk whose index entry is not written yet.
    let records: Vec<SpanRecord> = (1..=5).map(|id| settled(id, "request")).collect();
    let (dat, idx) = framed_stream(64, &[records[..2].to_vec(), records[2..4].to_vec(), records[4..].to_vec()]);
    let third = entry(&idx, 2).0 as usize;
    let partial = dat[..third + (dat.len() - third) / 2].to_vec();
    let indexed = &idx[..SPANS_INDEX_HEADER_SIZE + 2 * SPANS_INDEX_ENTRY_SIZE];

    let mut reader = reader_of(&partial, indexed);
    assert_eq!((reader.count(), reader.chunk_count()), (4, 2));
    assert_eq!(reader.read_all_span_records().unwrap(), records[..4]);
    assert_eq!(reader.read_span(3).unwrap(), records[3]);
}

#[test]
fn a_framed_chunk_that_is_not_exactly_one_zstd_frame_is_refused() {
    // Chunk 0 is indexed as the bytes of two frames.
    let records: Vec<SpanRecord> = (1..=5).map(|id| settled(id, "request")).collect();
    let (dat, idx) = framed_stream(64, &[records[..2].to_vec(), records[2..4].to_vec(), records[4..].to_vec()]);
    let idx = index_with(&idx, &[(0, 4), (entry(&idx, 2).0, 5)]);

    let mut reader = reader_of(&dat, &idx);
    let err = reader.read_span(0).unwrap_err();
    assert!(err.contains("not exactly one zstd frame"), "{err}");
    assert!(reader.read_all_span_records().is_err());
    // The next chunk is one frame and still reads.
    assert_eq!(reader.read_span(4).unwrap(), records[4]);
}

#[test]
fn a_framed_chunk_that_does_not_declare_its_content_size_is_refused() {
    let (dat, idx) = framed_stream(64, &[vec![settled(1, "request"), settled(2, "request")]]);
    let content = zstd::stream::decode_all(&dat[..]).unwrap();
    // The same content as one raw block in a frame whose header carries no
    // content size: a valid frame, but one whose size is not declared.
    let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x00];
    frame.extend_from_slice(&(((content.len() as u32) << 3) | 1).to_le_bytes()[..3]);
    frame.extend_from_slice(&content);
    assert_eq!(zstd::stream::decode_all(&frame[..]).unwrap(), content);
    assert_eq!(codetracer_ctfs::declared_content_size(&frame), None);

    let mut reader = reader_of(&frame, &idx);
    assert_eq!(reader.count(), 2);
    let err = reader.read_span(0).unwrap_err();
    assert!(err.contains("decompressed size"), "{err}");
    assert!(reader.read_all_span_records().is_err());
}

#[test]
fn an_index_too_small_for_its_header_is_refused() {
    let (dat, idx, _) = short_chunks();
    for len in [0, 4, SPANS_INDEX_HEADER_SIZE - 1] {
        let err = refusal(&dat, &idx[..len]);
        assert!(err.contains("too small"), "{len} bytes: {err}");
    }
}

#[test]
fn an_index_with_a_zero_chunk_size_is_refused() {
    let (dat, mut idx, _) = short_chunks();
    idx[..4].copy_from_slice(&0u32.to_le_bytes());
    assert!(refusal(&dat, &idx).contains("chunkSize"));
}

#[test]
fn an_index_of_another_version_is_refused() {
    let (dat, mut idx, _) = short_chunks();
    for version in [0u16, 1, 3] {
        idx[4..6].copy_from_slice(&version.to_le_bytes());
        let err = refusal(&dat, &idx);
        assert!(err.contains(&format!("unsupported index version {version}")), "{err}");
    }
}

#[test]
fn either_reserved_header_byte_that_is_not_zero_is_refused() {
    let (dat, idx, _) = short_chunks();
    for at in [6, 7] {
        let mut damaged = idx.clone();
        damaged[at] = 1;
        assert!(refusal(&dat, &damaged).contains("reserved"), "byte {at}");
    }
}

#[test]
fn trailing_bytes_after_the_last_index_entry_are_refused() {
    let (dat, idx, _) = short_chunks();
    for extra in [1, 8, SPANS_INDEX_ENTRY_SIZE - 1] {
        let mut damaged = idx.clone();
        damaged.resize(idx.len() + extra, 0);
        assert!(refusal(&dat, &damaged).contains("trailing bytes"), "{extra} bytes");
    }
}

#[test]
fn a_chunk_offset_past_the_end_of_spans_dat_is_refused_at_open() {
    let (dat, idx, _) = short_chunks();
    let end = dat.len() as u64;
    let err = refusal(&dat, &with_entry(&idx, 3, end + 1, 10));
    assert!(err.contains("chunk 3 offset is past the end of spans.dat"), "{err}");
    // The same index over a `spans.dat` cut short of the last chunk's start.
    let cut = entry(&idx, 3).0 as usize - 1;
    assert!(refusal(&dat[..cut], &idx).contains("past the end"));
}

#[test]
fn chunk_offsets_that_go_backwards_are_refused_at_open() {
    let (dat, idx, _) = short_chunks();
    // Chunk 2 is moved to start one byte before chunk 1 does.
    let (_, cumulative) = entry(&idx, 2);
    let err = refusal(&dat, &with_entry(&idx, 2, entry(&idx, 1).0 - 1, cumulative));
    assert!(err.contains("offsets are not monotonic at entry 2"), "{err}");
}

#[test]
fn cumulative_counts_that_go_backwards_are_refused_at_open() {
    let (dat, idx, _) = short_chunks();
    let (offset, _) = entry(&idx, 2);
    let err = refusal(&dat, &with_entry(&idx, 2, offset, entry(&idx, 1).1 - 1));
    assert!(err.contains("cumulative record counts are not monotonic at entry 2"), "{err}");
}

/// The container bytes of a short recording by `writer` whose spans are
/// `chunks`, each group flushed as one chunk.
fn recording(writer: CtfsTraceWriter, chunks: &[Vec<SpanRecord>]) -> Vec<u8> {
    let mut w = writer.with_output(CtfsOutput::Memory);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("spans")).unwrap();
    let src = PathBuf::from("/src/spans.py");
    TraceWriter::start(&mut w, &src, Line(1));
    TraceWriter::register_step(&mut w, &src, Line(2));
    for group in chunks {
        for span in group {
            w.register_span(span).unwrap();
        }
        w.flush_spans().unwrap();
    }
    TraceWriter::register_step(&mut w, &src, Line(3));
    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
    w.take_container_bytes().unwrap()
}

fn recorded_chunks() -> Vec<Vec<SpanRecord>> {
    vec![
        vec![opened(1, "process"), opened(2, "request")],
        vec![settled(2, "request"), settled(3, "test")],
        vec![settled(1, "process")],
    ]
}

#[test]
fn a_recorded_span_stream_and_its_type_index_are_read_from_the_container() {
    let chunks = recorded_chunks();
    let bytes = recording(CtfsTraceWriter::new("spans", &[]), &chunks);
    let mut container = CtfsReader::from_bytes(bytes).unwrap();
    let mut reader = SpanStreamReader::open(&mut container).unwrap().expect("the recording has spans");
    assert_eq!(reader.chunk_count(), 3);
    assert_eq!(reader.read_all_span_records().unwrap(), chunks.concat());
    assert_eq!(reader.read_span(2).unwrap(), settled(2, "request"));
    assert_eq!(
        reader.settled_spans().unwrap(),
        [settled(1, "process"), settled(2, "request"), settled(3, "test")]
    );

    let types = read_span_type_namespace(&mut container)
        .unwrap()
        .expect("the recording has a span-type index");
    let type_entry = |type_id: u32, name: &str, span_ids: Vec<u64>| SpanTypeEntry {
        type_id,
        name: name.to_string(),
        span_ids,
    };
    assert_eq!(
        types,
        [
            type_entry(0, "process", vec![1]),
            type_entry(1, "request", vec![2]),
            type_entry(2, "test", vec![3])
        ]
    );
}

#[test]
fn a_container_without_spans_has_neither_a_span_stream_nor_a_type_index() {
    let mut container = CtfsReader::from_bytes(recording(CtfsTraceWriter::new("spans", &[]), &[])).unwrap();
    assert!(!container.list_files().is_empty(), "the recording has its other members");
    assert!(SpanStreamReader::open(&mut container).unwrap().is_none());
    assert!(read_span_type_namespace(&mut container).unwrap().is_none());
}

#[test]
fn a_compact_container_stores_each_span_chunk_as_its_content() {
    let chunks = recorded_chunks();
    let compact = recording(
        CtfsTraceWriter::new("spans", &[]).with_compact_threshold(DEFAULT_RAW_BYTE_THRESHOLD),
        &chunks,
    );
    let mut container = CtfsReader::from_bytes(compact).unwrap();
    assert_eq!(container.profile(), Profile::Compact);
    let dat = container.read_file("spans.dat").unwrap();
    let idx = container.read_file("spans.idx").unwrap();

    let mut reader = SpanStreamReader::open(&mut container).unwrap().expect("the recording has spans");
    assert_eq!(reader.chunk_count(), 3);
    assert_eq!(reader.read_all_span_records().unwrap(), chunks.concat());
    assert_eq!(reader.read_span(4).unwrap(), settled(1, "process"));

    // Control: the same members taken as frames do not read.
    let as_frames = SpanStreamReader::from_members(dat, &idx, ChunkForm::Framed).unwrap();
    assert!(as_frames.read_all_span_records().is_err(), "the content is not zstd frames");
}

#[test]
fn a_reader_of_the_grown_container_reads_the_spans_sealed_since_it_last_looked() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("followed");
    let path = base.with_extension("ct");
    let mut w = CtfsTraceWriter::new("followed", &[]);
    TraceWriter::begin_writing_trace_events(&mut w, &base).unwrap();
    let src = PathBuf::from("/src/followed.py");
    TraceWriter::start(&mut w, &src, Line(1));
    let open_now = || SpanStreamReader::open(&mut CtfsReader::open(&path).unwrap()).unwrap();
    assert!(open_now().is_none(), "the first span creates the stream");

    w.register_span(&opened(1, "process")).unwrap();
    w.flush_spans().unwrap();
    let first = open_now().expect("published by the flush");
    assert_eq!(first.read_all_span_records().unwrap(), [opened(1, "process")]);
    let known = first.chunk_count();

    w.register_span(&opened(2, "request")).unwrap();
    w.register_span(&settled(2, "request")).unwrap();
    w.flush_spans().unwrap();
    w.register_span(&settled(1, "process")).unwrap();
    w.flush_spans().unwrap();
    let grown = open_now().expect("still there");
    assert_eq!(grown.chunk_count(), known + 2);
    assert_eq!(
        grown.read_spans_since(known).unwrap(),
        [opened(2, "request"), settled(2, "request"), settled(1, "process")]
    );
    assert!(grown.read_spans_since(grown.chunk_count()).unwrap().is_empty());
    assert!(grown.read_spans_since(grown.chunk_count() + 1).is_err());

    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
}
