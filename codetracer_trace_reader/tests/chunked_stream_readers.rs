//! The four chunked stream readers -- `calls.dat`, `steps.dat`, `values.dat`
//! and `events.dat` -- share one shape (`seekable-zstd.md`; `internal-files.md`
//! §"Chunking and compression of the runtime streams"): a companion index
//! `[chunk_size: u32 LE][offset: u64 LE]...` locates each chunk; every chunk
//! but the last holds `chunk_size` records and the last as many as it carries;
//! a record of `calls.dat`, `values.dat` and `events.dat` is framed by a varint
//! length; and a reader keeps the one chunk it inflated last. This file pins
//! what the readers promise about that shape:
//!
//! * a record's length is a varint of any width: a record of 128 bytes or
//!   more, whose length takes two bytes, is read whole, and a length cut short
//!   by the end of its chunk is refused, naming the stream;
//! * an index with no chunk entry is an empty stream, and an index shorter
//!   than its `chunk_size` header, or declaring chunks of no records, is
//!   refused, naming the index;
//! * a last chunk is refused, naming the index, when it starts past the end of
//!   its data, and not when it starts exactly there: a compact container's
//!   chunk is its content, and empty content holds no records;
//! * `chunk_size()`, `cached_chunk()` and `inflations()` report the index's
//!   chunk size, the chunk held, and how many chunks were inflated: the last
//!   one once at open, to count its records, then one for each read outside
//!   the chunk held and none for a read inside it;
//! * the public whole-chunk decoders return exactly the records written, and
//!   their refusals name the stream and the record;
//! * `logical_step_count` counts the step records, not every exec record.
//!
//! The streams are encoded by the writer's own stream encoders; bytes are
//! crafted by hand only where the input must be malformed.

use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter, MemberBytes};
use codetracer_trace_reader::ChunkForm;
use codetracer_trace_reader::call_stream_reader::{self, CallStreamReader};
use codetracer_trace_reader::io_event_stream_reader::IoEventStreamReader;
use codetracer_trace_reader::step_stream_reader::StepStreamReader;
use codetracer_trace_reader::value_stream_reader::{self, ValueStreamReader};
use codetracer_trace_types::EventLogKind;
use codetracer_trace_writer::call_stream::{CallStreamRecord, encode_call_stream};
use codetracer_trace_writer::compact_profile::encode_compact;
use codetracer_trace_writer::event_stream::{IoEventRecord, encode_io_event_stream};
use codetracer_trace_writer::step_stream::{StepStream, StepStreamRecord, encode_step_stream};
use codetracer_trace_writer::value_stream::{ValueRecordEntry, ValueStreamEvent, encode_value_stream};

/// The zstd level the writer compresses its chunks at.
const LEVEL: i32 = 3;

/// The streams, by the stem of their `.dat`/`.idx` members.
const STREAMS: [&str; 4] = ["calls", "steps", "values", "events"];

// --- the records ---------------------------------------------------------

fn call_bytes(record: &CallStreamRecord) -> Vec<u8> {
    let mut out = Vec::new();
    record.encode(&mut out);
    out
}

/// Call `call_key`, whose encoding is `len` bytes: its return value fills
/// what its other fields leave.
fn call(call_key: u64, len: usize) -> CallStreamRecord {
    (0..len)
        .map(|n| CallStreamRecord {
            call_key,
            function_id: 3,
            parent_key: -1,
            first_step_id: call_key,
            last_step_id: call_key,
            depth: 0,
            args: Vec::new(),
            return_value: vec![0xf6; n],
            raised_exception: Vec::new(),
            children: Vec::new(),
        })
        .find(|r| call_bytes(r).len() == len)
        .unwrap_or_else(|| panic!("no call record encodes in {len} bytes"))
}

fn value_bytes(record: &ValueRecordEntry) -> Vec<u8> {
    let mut out = Vec::new();
    record.encode(&mut out);
    out
}

/// A value record of one `CellValue` event, whose encoding is `len` bytes.
fn value(len: usize) -> ValueRecordEntry {
    (0..len)
        .map(|n| ValueRecordEntry {
            events: vec![ValueStreamEvent::CellValue {
                place: 3,
                value: vec![b'v'; n],
            }],
        })
        .find(|r| value_bytes(r).len() == len)
        .unwrap_or_else(|| panic!("no value record encodes in {len} bytes"))
}

fn event_bytes(record: &IoEventRecord) -> Vec<u8> {
    let mut out = Vec::new();
    record.encode(&mut out);
    out
}

/// A write to stdout at step `step_id`, whose encoding is `len` bytes.
fn event(step_id: u64, len: usize) -> IoEventRecord {
    (0..len)
        .map(|n| IoEventRecord {
            kind: EventLogKind::Write as u8,
            step_id,
            metadata: b"stdout".to_vec(),
            content: vec![b'e'; n],
        })
        .find(|r| event_bytes(r).len() == len)
        .unwrap_or_else(|| panic!("no event record encodes in {len} bytes"))
}

/// `n` steps, three positions apart.
fn steps(n: u64) -> Vec<StepStreamRecord> {
    (0..n)
        .map(|i| StepStreamRecord::Step {
            global_line_index: 1000 + 3 * i,
        })
        .collect()
}

// --- the bytes -----------------------------------------------------------

/// An index of chunks of `chunk_size` records at `offsets`.
fn index(chunk_size: u32, offsets: &[u64]) -> Vec<u8> {
    let mut idx = chunk_size.to_le_bytes().to_vec();
    for offset in offsets {
        idx.extend_from_slice(&offset.to_le_bytes());
    }
    idx
}

/// Each chunk of a `.dat` member, as its index locates it.
fn chunks(dat: &[u8], idx: &[u8]) -> Vec<Vec<u8>> {
    let at: Vec<usize> = idx[4..]
        .chunks_exact(8)
        .map(|b| u64::from_le_bytes(b.try_into().unwrap()) as usize)
        .collect();
    (0..at.len())
        .map(|k| dat[at[k]..at.get(k + 1).copied().unwrap_or(dat.len())].to_vec())
        .collect()
}

/// A stream as a compact container stores it: each chunk replaced by its
/// content, and each index entry moved to that content.
fn stored(dat: &[u8], idx: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let mut content = Vec::new();
    let mut offsets = Vec::new();
    for chunk in chunks(dat, idx) {
        offsets.push(content.len() as u64);
        content.extend(zstd::decode_all(chunk.as_slice()).unwrap());
    }
    (content, index(u32::from_le_bytes(idx[..4].try_into().unwrap()), &offsets))
}

/// `record_len` then the record, for each record: the content of one chunk.
fn framed(records: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for record in records {
        let mut len = record.len() as u64;
        while len >= 0x80 {
            out.push(len as u8 | 0x80);
            len >>= 7;
        }
        out.push(len as u8);
        out.extend_from_slice(record);
    }
    out
}

/// One chunk holding `content`, compressed as a writer compresses one, and the
/// index locating it.
fn one_chunk(stream: &str, content: &[u8]) -> (Vec<u8>, Vec<u8>) {
    (codetracer_ctfs::compress_pledged(content, LEVEL, stream).unwrap(), index(64, &[0]))
}

/// The writer's encoding of stream `stem` holding `n` records, in chunks of
/// two.
fn written(stem: &str, n: u64) -> (Vec<u8>, Vec<u8>) {
    match stem {
        "calls" => {
            let e = encode_call_stream(&(0..n).map(|k| call(k, 20)).collect::<Vec<_>>(), 2, LEVEL).unwrap();
            (e.dat, e.idx)
        }
        "steps" => {
            let e = encode_step_stream(&StepStream { records: steps(n) }, 2, LEVEL).unwrap();
            (e.dat, e.idx)
        }
        "values" => {
            let e = encode_value_stream(&(0..n).map(|k| value(10 + k as usize)).collect::<Vec<_>>(), 2, LEVEL).unwrap();
            (e.dat, e.idx)
        }
        "events" => {
            let e = encode_io_event_stream(&(0..n).map(|k| event(k, 20)).collect::<Vec<_>>(), 2, LEVEL).unwrap();
            (e.dat, e.idx)
        }
        _ => unreachable!("{stem}"),
    }
}

// --- the readers ---------------------------------------------------------

/// What every chunked reader answers about its records and the chunks it
/// decodes.
trait Chunked {
    fn read_record(&mut self, i: u64) -> Result<(), String>;
    fn records(&self) -> u64;
    fn records_per_chunk(&self) -> usize;
    fn held(&self) -> Option<usize>;
    fn inflated(&self) -> u64;
}

macro_rules! chunked {
    ($reader:ty) => {
        impl Chunked for $reader {
            fn read_record(&mut self, i: u64) -> Result<(), String> {
                self.read(i).map(|_| ())
            }
            fn records(&self) -> u64 {
                self.count()
            }
            fn records_per_chunk(&self) -> usize {
                self.chunk_size()
            }
            fn held(&self) -> Option<usize> {
                self.cached_chunk()
            }
            fn inflated(&self) -> u64 {
                self.inflations()
            }
        }
    };
}

chunked!(CallStreamReader);
chunked!(StepStreamReader);
chunked!(ValueStreamReader);
chunked!(IoEventStreamReader);

/// The reader of stream `stem` over `dat` and `idx`, whose chunks are stored in
/// `form`. The `events.dat` reader opens only a container, so it gets one: a
/// full-profile container for framed chunks, a compact one for stored chunks.
fn open(stem: &str, form: ChunkForm, dat: Vec<u8>, idx: Vec<u8>) -> Result<Box<dyn Chunked>, String> {
    fn boxed<R: Chunked + 'static>(reader: Option<R>) -> Box<dyn Chunked> {
        Box::new(reader.expect("the stream is present"))
    }
    match stem {
        "calls" => CallStreamReader::from_member_as(&[], MemberBytes::from(dat), &idx, form).map(boxed),
        "steps" => StepStreamReader::from_member_as(&[], MemberBytes::from(dat), &idx, form).map(boxed),
        "values" => ValueStreamReader::from_member_as(&[], MemberBytes::from(dat), &idx, form).map(boxed),
        "events" => {
            let members = [("events.dat".to_string(), dat), ("events.idx".to_string(), idx)];
            let bytes = match form {
                ChunkForm::Framed => {
                    let mut w = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
                    for (name, content) in &members {
                        let h = w.add_file(name).unwrap();
                        w.write(h, content).unwrap();
                    }
                    w.finish_to_bytes().unwrap()
                }
                ChunkForm::Stored => encode_compact(&members).unwrap(),
            };
            let mut container = CtfsReader::from_bytes(bytes).unwrap();
            assert_eq!(ChunkForm::of(&container), form);
            IoEventStreamReader::open(&mut container).map(boxed)
        }
        _ => unreachable!("{stem}"),
    }
}

// --- record framing ------------------------------------------------------

/// Record lengths whose varint is one byte (127), two bytes of which the first
/// is a bare continuation byte (128 is `80 01`), and two bytes that both carry
/// bits (129 is `81 01`, 300 is `AC 02`); then a short record, alone in the
/// last chunk of a stream of four records per chunk.
const LENGTHS: [usize; 5] = [127, 128, 129, 300, 20];

#[test]
fn a_call_record_of_128_bytes_or_more_is_framed_by_a_two_byte_length() {
    let records: Vec<CallStreamRecord> = LENGTHS.iter().zip(0..).map(|(&len, key)| call(key, len)).collect();
    let e = encode_call_stream(&records, 4, LEVEL).unwrap();
    let mut reader = CallStreamReader::from_files(&[], e.dat, e.idx).unwrap().expect("present");
    assert_eq!(reader.count(), 5);
    for (key, record) in records.iter().enumerate() {
        assert_eq!(&reader.read(key as u64).unwrap(), record, "call {key}, a {}-byte record", LENGTHS[key]);
    }
    assert_eq!(reader.read_all().unwrap(), records);
}

#[test]
fn a_value_record_of_128_bytes_or_more_is_framed_by_a_two_byte_length() {
    let records: Vec<ValueRecordEntry> = LENGTHS.iter().map(|&len| value(len)).collect();
    let e = encode_value_stream(&records, 4, LEVEL).unwrap();
    let mut reader = ValueStreamReader::from_files(&[], e.dat, e.idx).unwrap().expect("present");
    assert_eq!(reader.count(), 5);
    for (i, record) in records.iter().enumerate() {
        assert_eq!(&reader.read(i as u64).unwrap(), record, "value record {i}, of {} bytes", LENGTHS[i]);
    }
}

#[test]
fn an_event_record_of_128_bytes_or_more_is_framed_by_a_two_byte_length() {
    let records: Vec<IoEventRecord> = LENGTHS.iter().zip(0..).map(|(&len, step)| event(step, len)).collect();
    let e = encode_io_event_stream(&records, 4, LEVEL).unwrap();
    let mut container = {
        let mut w = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
        for (name, content) in [("events.dat", &e.dat), ("events.idx", &e.idx)] {
            let h = w.add_file(name).unwrap();
            w.write(h, content).unwrap();
        }
        CtfsReader::from_bytes(w.finish_to_bytes().unwrap()).unwrap()
    };
    let mut reader = IoEventStreamReader::open(&mut container).unwrap().expect("present");
    assert_eq!(reader.count(), 5);
    for (i, record) in records.iter().enumerate() {
        assert_eq!(&reader.read(i as u64).unwrap(), record, "event {i}, of {} bytes", LENGTHS[i]);
    }
    assert_eq!(reader.read_page(0, 5).unwrap(), records);
}

#[test]
fn a_call_record_length_cut_short_by_the_end_of_its_chunk_is_refused() {
    // One whole record, then the first byte of a two-byte length and nothing
    // after it.
    let mut content = framed(&[call_bytes(&call(0, 20))]);
    content.push(0x80);
    let (dat, idx) = one_chunk("calls.dat", &content);
    let err = CallStreamReader::from_files(&[], dat, idx).err().expect("a cut length is refused");
    assert!(err.contains("calls.dat") && err.contains("truncated"), "{err}");
}

// --- the index -----------------------------------------------------------

#[test]
fn an_index_with_no_chunk_entry_is_an_empty_stream() {
    for stem in STREAMS {
        let mut reader = open(stem, ChunkForm::Framed, Vec::new(), index(2, &[])).unwrap_or_else(|e| panic!("{stem}: {e}"));
        assert_eq!(reader.records(), 0, "{stem}");
        assert_eq!(reader.records_per_chunk(), 2, "{stem}");
        assert_eq!(reader.inflated(), 0, "{stem}: an empty stream has no chunk to inflate");
        assert!(reader.read_record(0).is_err(), "{stem}: record 0 of an empty stream is out of range");
        assert_eq!(reader.held(), None, "{stem}");
    }
}

#[test]
fn an_index_that_cannot_locate_a_record_is_refused_naming_it() {
    for stem in STREAMS {
        let (dat, idx) = written(stem, 5);
        for (what, bad) in [
            ("shorter than its header", idx[..3].to_vec()),
            ("of chunks of no records", {
                let mut zero = idx.clone();
                zero[..4].copy_from_slice(&0u32.to_le_bytes());
                zero
            }),
        ] {
            let err = open(stem, ChunkForm::Framed, dat.clone(), bad)
                .err()
                .unwrap_or_else(|| panic!("{stem}: an index {what} was read"));
            assert!(
                err.contains(&format!("{stem}.idx")),
                "{stem}: an index {what} is refused without naming it: {err}"
            );
        }
    }
}

#[test]
fn a_last_chunk_is_refused_only_when_it_starts_past_the_end_of_its_data() {
    for stem in STREAMS {
        // Chunks 0 and 1 hold two records each, stored as their content.
        let (dat, idx) = written(stem, 4);
        let (dat, idx) = stored(&dat, &idx);
        let with_last_chunk_at = |offset: usize| {
            let mut idx = idx.clone();
            idx.extend_from_slice(&(offset as u64).to_le_bytes());
            idx
        };

        // A third chunk that starts where the data ends is empty content: it
        // holds no records, and the stream the records of the two before it.
        let mut reader = open(stem, ChunkForm::Stored, dat.clone(), with_last_chunk_at(dat.len())).unwrap_or_else(|e| panic!("{stem}: {e}"));
        assert_eq!(reader.records(), 4, "{stem}");
        for i in 0..4 {
            reader.read_record(i).unwrap_or_else(|e| panic!("{stem}: record {i}: {e}"));
        }
        assert!(reader.read_record(4).is_err(), "{stem}: record 4 is out of range");

        // One byte further, it starts past the data.
        let err = open(stem, ChunkForm::Stored, dat.clone(), with_last_chunk_at(dat.len() + 1))
            .err()
            .unwrap_or_else(|| panic!("{stem}: a last chunk past the end of the data was read"));
        assert!(err.contains(&format!("{stem}.idx")) && err.contains("past"), "{stem}: {err}");
    }
}

// --- the one-chunk cache -------------------------------------------------

#[test]
fn a_reader_inflates_the_last_chunk_at_open_and_each_chunk_it_reads_outside_the_one_it_holds() {
    for stem in STREAMS {
        let (dat, idx) = written(stem, 5);
        let mut reader = open(stem, ChunkForm::Framed, dat, idx).unwrap_or_else(|e| panic!("{stem}: {e}"));
        assert_eq!((reader.records(), reader.records_per_chunk()), (5, 2), "{stem}");
        assert_eq!(
            (reader.held(), reader.inflated()),
            (None, 1),
            "{stem}: opening inflates the last chunk, to count its records, and holds no chunk"
        );
        // (record read, chunk then held, chunks inflated so far)
        for (i, held, inflated) in [(0, 0, 2), (1, 0, 2), (0, 0, 2), (3, 1, 3), (2, 1, 3), (4, 2, 4), (2, 1, 5), (1, 0, 6)] {
            reader.read_record(i).unwrap_or_else(|e| panic!("{stem}: record {i}: {e}"));
            assert_eq!(
                (reader.held(), reader.inflated()),
                (Some(held), inflated),
                "{stem}: after reading record {i}"
            );
        }
        assert!(reader.read_record(5).is_err(), "{stem}: record 5 is out of range");
        assert_eq!(
            (reader.held(), reader.inflated()),
            (Some(0), 6),
            "{stem}: a read out of range inflates nothing"
        );
    }
}

// --- the whole-chunk decoders --------------------------------------------

#[test]
fn the_call_chunk_decoder_returns_each_record_as_written() {
    let records: Vec<CallStreamRecord> = [20, 140, 9, 300, 60].iter().zip(0..).map(|(&len, key)| call(key, len)).collect();
    let e = encode_call_stream(&records, 2, LEVEL).unwrap();
    let mut decoded = Vec::new();
    for chunk in chunks(&e.dat, &e.idx) {
        for raw in call_stream_reader::decode_chunk_records(&chunk).unwrap() {
            decoded.push(CallStreamRecord::decode(decoded.len() as u64, &raw).unwrap());
        }
    }
    assert_eq!(decoded, records);

    let err = call_stream_reader::decode_chunk_records(b"not a zstd frame").expect_err("refused");
    assert!(err.contains("calls.dat"), "{err}");
}

/// Value records of a few events each, as a writer frames them.
fn some_values() -> Vec<ValueRecordEntry> {
    vec![
        ValueRecordEntry {
            events: vec![ValueStreamEvent::BindVariable { variable_id: 2, place: -5 }],
        },
        ValueRecordEntry {
            events: vec![
                ValueStreamEvent::DropVariable { variable_id: 3 },
                ValueStreamEvent::BindVariable { variable_id: 4, place: 6 },
            ],
        },
        value(23),
        ValueRecordEntry {
            events: vec![ValueStreamEvent::VariableCell { variable_id: 5, place: 7 }],
        },
        value(40),
        ValueRecordEntry {
            events: vec![ValueStreamEvent::DropVariables { variable_ids: vec![1, 2, 3] }],
        },
    ]
}

#[test]
fn the_value_chunk_decoders_return_each_record_as_written() {
    let records = some_values();
    let e = encode_value_stream(&records, 4, LEVEL).unwrap();
    let mut plain = Vec::new();
    let mut named = Vec::new();
    for (k, chunk) in chunks(&e.dat, &e.idx).iter().enumerate() {
        plain.extend(value_stream_reader::decode_chunk_records(chunk).unwrap());
        named.extend(value_stream_reader::decode_chunk_records_at(chunk, k, 4).unwrap());
    }
    assert_eq!(plain, records);
    assert_eq!(named, records);
}

#[test]
fn the_value_chunk_decoder_names_the_record_whose_frame_runs_past_its_chunk() {
    // Record 1 of chunk 3, of a stream of four records per chunk, claims 50
    // bytes; two follow. It is the stream's record 13.
    let content = [framed(&[value_bytes(&some_values()[0])]), vec![50, 1, 2]].concat();
    let chunk = codetracer_ctfs::compress_pledged(&content, LEVEL, "values.dat").unwrap();
    let err = value_stream_reader::decode_chunk_records_at(&chunk, 3, 4).expect_err("refused");
    assert!(err.contains("values.dat record 13 (record 1 of chunk 3)"), "{err}");
    // Without the chunk's number, the record is named by its place in the chunk.
    let err = value_stream_reader::decode_chunk_records(&chunk).expect_err("refused");
    assert!(err.contains("values.dat record 1 of its chunk"), "{err}");
}

// --- the step count ------------------------------------------------------

#[test]
fn the_logical_step_count_counts_the_step_records_only() {
    let records = vec![
        StepStreamRecord::Step { global_line_index: 100 },
        StepStreamRecord::Raise {
            exception_type_id: 4,
            message: b"boom".to_vec(),
        },
        StepStreamRecord::Step { global_line_index: 101 },
        StepStreamRecord::Catch { exception_type_id: 4 },
        StepStreamRecord::ThreadSwitch { thread_id: 2 },
        StepStreamRecord::Step { global_line_index: 140 },
    ];
    let e = encode_step_stream(&StepStream { records: records.clone() }, 4, LEVEL).unwrap();
    let mut reader = StepStreamReader::from_files(&[], e.dat, e.idx).unwrap().expect("present");
    assert_eq!(reader.count(), 6, "count() is every exec record");
    assert_eq!(reader.logical_step_count().unwrap(), 3);
    assert_eq!(reader.read_all().unwrap(), records);
}
