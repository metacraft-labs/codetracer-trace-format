//! Promises of the writers that keep the traits' default behaviour, and of the
//! container helpers every CTFS writer is built from.
//!
//! * **Path ids are dense, 0-based and first-come.** The default interning
//!   (`NonStreamingTraceWriter` behind `Json`/`BinaryV0`, the CBOR + Zstandard
//!   writer behind `Binary`) gives the k-th registered path the id k, so a
//!   `Step`'s `path_id` indexes the `Path` events and `trace_paths.json`
//!   (`internal-files.md` §"Interning Tables": "Records are referenced by
//!   0-based index").
//! * **`drop_variables` names the variables it drops** (`DropVariables` in
//!   `codetracer_trace_types`: "dropping variables e.g. in the end of scope").
//! * **`trace_metadata.json` records the directory given to `set_workdir`**
//!   (`AbstractTraceWriter::set_workdir`: "Override the working directory
//!   stored in the trace metadata").
//! * **A writer with nowhere to record an entry identity refuses to mark one**
//!   (`recorded-entry-identity.md` §"Writer": the identity lives in the
//!   container's `entry.dat`, which these writers do not have).
//! * **The default `register_variable_cbor` wraps the bytes as their hex
//!   string** (its doc on `TraceWriter`).
//! * **`TraceWriter::events` returns what a buffering writer accumulated** (its
//!   doc on `TraceWriter`, naming `NonStreamingTraceWriter`).
//! * **`StreamingTraceWriter`'s offset index maps each event to its
//!   decompressed byte position** (the module doc, `EventOffset`, and
//!   `event_offsets`, which points at the reader's `read_events_at_offset`).
//! * **A `Binary` trace is the 8-byte CBOR + Zstandard header, then the
//!   stream** (the format the reader detects by that header).
//! * **An `entry.dat` varint above `u64::MAX` is refused naming `entry.dat`**
//!   (`recorded-entry-identity.md` §"Binary member": "at most ten bytes with no
//!   overflow ... overlong/overflow varint ... MUST be refused naming
//!   `entry.dat`").
//! * **In a compact container each index entry locates its chunk's content**
//!   (`ctfs-container.md` §1f), so the compact container reads back as its
//!   full container does.
//! * **A chunked table frames each record by its length, an unsigned LEB128
//!   varint** (`trace-events.md` §"Call Stream": "Each record is framed by its
//!   length"; `ctfs-container.md` §7; `chunk_sink`'s module doc).
//!
//! No mocks: the writers, the readers and the containers are the production
//! ones, and the files are real files in a temporary directory.

use std::fs;
use std::path::{Path, PathBuf};

use codetracer_ctfs::CtfsReader;
use codetracer_ctfs::compact::Profile;
use codetracer_ctfs::zstd_compat::decode_all;
use codetracer_trace_reader::TraceEventsFileFormat as ReadFormat;
use codetracer_trace_reader::create_trace_reader;
use codetracer_trace_types::{EventLogKind, Line, PathId, RecordEvent, StepRecord, TraceLowLevelEvent, TraceMetadata, TypeKind, ValueRecord};
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::non_streaming_trace_writer::NonStreamingTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::{TraceEventsFileFormat, create_trace_writer};

/// A pinned id, so two containers of the same recording agree byte for byte.
const RECORDING_ID: &str = "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb";

/// The paths the step recording registers, in registration order.
fn paths() -> [PathBuf; 3] {
    [
        PathBuf::from("/src/main.rb"),
        PathBuf::from("/src/lib/util.rb"),
        PathBuf::from("/src/lib/io.rb"),
    ]
}

/// The steps the recorder emits after `start(paths()[0], 1)`, as (index into
/// `paths()`, line). The second and third paths are first seen here.
const STEPS: [(usize, i64); 6] = [(1, 10), (0, 2), (2, 30), (1, 11), (2, 31), (0, 3)];

fn record_steps(w: &mut dyn TraceWriter) {
    let p = paths();
    TraceWriter::start(w, &p[0], Line(1));
    for (i, line) in STEPS {
        TraceWriter::register_step(w, &p[i], Line(line));
    }
}

/// The (path, line) of every step the recording holds: the entry step, then
/// the steps the recorder emitted.
fn expected_steps() -> Vec<(PathBuf, i64)> {
    let p = paths();
    std::iter::once((p[0].clone(), 1))
        .chain(STEPS.iter().map(|&(i, line)| (p[i].clone(), line)))
        .collect()
}

/// Each step's position as its `path_id` names it: the `path_id`-th `Path`
/// event of the stream.
fn steps_resolved(events: &[TraceLowLevelEvent]) -> Vec<(PathBuf, i64)> {
    let mut path_events: Vec<PathBuf> = Vec::new();
    let mut steps = Vec::new();
    for event in events {
        match event {
            TraceLowLevelEvent::Path(path) => path_events.push(path.clone()),
            TraceLowLevelEvent::Step(step) => {
                let path = path_events.get(step.path_id.0).unwrap_or_else(|| {
                    panic!(
                        "a step names path id {} but only {} Path events precede it: {path_events:?}",
                        step.path_id.0,
                        path_events.len()
                    )
                });
                steps.push((path.clone(), step.line.0));
            }
            _ => {}
        }
    }
    steps
}

fn debug(events: &[TraceLowLevelEvent]) -> Vec<String> {
    events.iter().map(|e| format!("{e:?}")).collect()
}

/// The chunk offsets of a §7 index: the `u64`s after the `chunk_size: u32` header.
fn index_offsets(idx: &[u8]) -> Vec<usize> {
    assert!(
        idx.len() >= 4 && (idx.len() - 4).is_multiple_of(8),
        "an index is a 4-byte header and 8-byte entries, not {} bytes",
        idx.len()
    );
    idx[4..]
        .chunks_exact(8)
        .map(|entry| usize::try_from(u64::from_le_bytes(entry.try_into().unwrap())).unwrap())
        .collect()
}

/// The chunks of a `.dat` as its index locates them: chunk C spans
/// `[offset_C, offset_{C+1})`, the last one ending at the end of the `.dat`.
fn chunks<'a>(dat: &'a [u8], idx: &[u8]) -> Vec<&'a [u8]> {
    let offsets = index_offsets(idx);
    offsets
        .iter()
        .enumerate()
        .map(|(c, &start)| &dat[start..offsets.get(c + 1).copied().unwrap_or(dat.len())])
        .collect()
}

#[test]
fn path_ids_are_dense_first_come_indices_into_the_registered_paths() {
    let p = paths();

    let mut w = NonStreamingTraceWriter::new("paths", &[]);
    record_steps(&mut w);
    for (k, path) in p.iter().enumerate() {
        assert_eq!(
            TraceWriter::ensure_path_id(&mut w, path),
            PathId(k),
            "{} is the path registered at position {k}, so its id is {k}",
            path.display()
        );
    }
    assert_eq!(steps_resolved(&w.events), expected_steps(), "in memory");

    for (format, read_format, file) in [
        (TraceEventsFileFormat::Json, ReadFormat::Json, "trace.json"),
        (TraceEventsFileFormat::Binary, ReadFormat::Binary, "trace.bin"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join(file);
        let paths_path = dir.path().join("trace_paths.json");
        let mut w = create_trace_writer("paths", &[], format);
        TraceWriter::begin_writing_trace_events(&mut *w, &events_path).unwrap();
        TraceWriter::begin_writing_trace_paths(&mut *w, &paths_path).unwrap();
        record_steps(&mut *w);
        TraceWriter::finish_writing_trace_events(&mut *w).unwrap();
        TraceWriter::finish_writing_trace_paths(&mut *w).unwrap();

        let events = create_trace_reader(read_format).load_trace_events(&events_path).unwrap();
        assert_eq!(
            steps_resolved(&events),
            expected_steps(),
            "{format:?}: every step's path id must name the path it was registered at"
        );
        let listed: Vec<PathBuf> = serde_json::from_str(&fs::read_to_string(&paths_path).unwrap()).unwrap();
        assert_eq!(listed, p, "{format:?}: trace_paths.json lists the paths in id order");
    }
}

#[test]
fn drop_variables_names_every_variable_it_drops() {
    let mut w = NonStreamingTraceWriter::new("drops", &[]);
    TraceWriter::start(&mut w, Path::new("/src/main.rb"), Line(1));
    let int = TraceWriter::ensure_type_id(&mut w, TypeKind::Int, "Int");
    for (name, i) in [("a", 1), ("b", 2), ("c", 3)] {
        TraceWriter::register_variable_with_full_value(&mut w, name, ValueRecord::Int { i, type_id: int });
    }

    TraceWriter::drop_variables(&mut w, &["c".to_string(), "a".to_string()]);

    let expected = vec![TraceWriter::ensure_variable_id(&mut w, "c"), TraceWriter::ensure_variable_id(&mut w, "a")];
    match w.events.last() {
        Some(TraceLowLevelEvent::DropVariables(dropped)) => {
            assert_eq!(dropped, &expected, "the event names the dropped variables, in the order given")
        }
        other => panic!("drop_variables must end the stream with a DropVariables event, not {other:?}"),
    }
}

#[test]
fn trace_metadata_json_records_the_workdir_given_to_set_workdir() {
    for format in [TraceEventsFileFormat::Json, TraceEventsFileFormat::Binary] {
        let dir = tempfile::tempdir().unwrap();
        let workdir = dir.path().join("recorded-project");
        let metadata_path = dir.path().join("trace_metadata.json");

        let mut w = create_trace_writer("prog", &["--flag".to_string()], format);
        TraceWriter::set_workdir(&mut *w, &workdir);
        TraceWriter::begin_writing_trace_metadata(&mut *w, &metadata_path).unwrap();
        TraceWriter::finish_writing_trace_metadata(&mut *w).unwrap();

        let metadata: TraceMetadata = serde_json::from_str(&fs::read_to_string(&metadata_path).unwrap()).unwrap();
        assert_eq!(metadata.workdir, workdir, "{format:?}: the workdir set_workdir was given");
        assert_eq!(metadata.program, "prog", "{format:?}");
        assert_eq!(metadata.args, ["--flag"], "{format:?}");
    }
}

#[test]
fn writers_without_an_entry_member_refuse_to_mark_an_entry() {
    for format in [
        TraceEventsFileFormat::Json,
        TraceEventsFileFormat::BinaryV0,
        TraceEventsFileFormat::Binary,
    ] {
        let mut w = create_trace_writer("entry", &[], format);
        // `start` opens the root call, so there IS a current call: the refusal
        // is about the writer, not about the recording.
        TraceWriter::start(&mut *w, Path::new("/src/main.rb"), Line(1));
        let refusal = TraceWriter::mark_current_call_as_entry(&mut *w)
            .expect_err("a writer that cannot record entry.dat must not report the entry as recorded");
        assert!(
            refusal.to_string().contains("unsupported"),
            "{format:?}: the refusal must say the identity is unsupported, not {refusal}"
        );
    }
}

fn hex_decode(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

#[test]
fn the_default_cbor_registrations_wrap_the_bytes_as_their_hex_string() {
    // Bytes below 0x10 are the ones a hex string must still give two digits.
    let cbor = [0x00u8, 0x0a, 0x7f, 0x80, 0xff, 0x05];
    let mut w = NonStreamingTraceWriter::new("cbor", &[]);
    TraceWriter::start(&mut w, Path::new("/src/main.rb"), Line(1));

    TraceWriter::register_variable_cbor(&mut w, "v", &cbor);
    let raw = match w.events.last() {
        Some(TraceLowLevelEvent::Value(full)) => match &full.value {
            ValueRecord::Raw { r, .. } => r.clone(),
            other => panic!("register_variable_cbor must record a Raw value, not {other:?}"),
        },
        other => panic!("register_variable_cbor must record a Value event, not {other:?}"),
    };
    assert_eq!(raw, "000a7f80ff05");
    assert_eq!(hex_decode(&raw), Some(cbor.to_vec()), "the hex string decodes back to the CBOR bytes");

    TraceWriter::register_return_cbor(&mut w, &cbor);
    match w.events.last() {
        Some(TraceLowLevelEvent::Return(ret)) => match &ret.return_value {
            ValueRecord::Raw { r, .. } => assert_eq!(hex_decode(r), Some(cbor.to_vec())),
            other => panic!("register_return_cbor must record a Raw value, not {other:?}"),
        },
        other => panic!("register_return_cbor must record a Return event, not {other:?}"),
    }
}

#[test]
fn a_buffering_writer_hands_out_its_events_through_the_trait() {
    let mut w = NonStreamingTraceWriter::new("buffered", &[]);
    record_steps(&mut w);
    assert_eq!(debug(TraceWriter::events(&w)), debug(&w.events));

    // Behind the factory the trait is the only way in.
    let mut boxed = create_trace_writer("buffered", &[], TraceEventsFileFormat::Json);
    record_steps(&mut *boxed);
    assert_eq!(
        steps_resolved(TraceWriter::events(&*boxed)),
        expected_steps(),
        "the Json writer's buffered events are the recording"
    );
}

#[test]
fn each_event_offset_locates_its_event_in_the_decompressed_stream() {
    use codetracer_trace_reader::seekable_reader::read_events_at_offset;
    use codetracer_trace_writer::streaming_writer::StreamingTraceWriter;

    // Events of varied sizes, some larger than a frame, so that seeking has to
    // cross frame boundaries.
    let events: Vec<TraceLowLevelEvent> = (0..40usize)
        .map(|i| {
            if i % 3 == 0 {
                TraceLowLevelEvent::Event(RecordEvent {
                    kind: EventLogKind::Write,
                    metadata: String::new(),
                    content: "x".repeat(i * 7),
                })
            } else {
                TraceLowLevelEvent::Step(StepRecord {
                    path_id: PathId(i % 4),
                    line: Line(i as i64),
                })
            }
        })
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.bin");
    let mut w = StreamingTraceWriter::with_frame_size(256);
    w.begin(&path).unwrap();
    for event in &events {
        w.write_event(event).unwrap();
    }
    w.finish().unwrap();

    let offsets = w.event_offsets().to_vec();
    let end = w.current_decompressed_offset();
    assert_eq!(offsets.len(), events.len());
    let mut file = fs::File::open(&path).unwrap();
    for (i, entry) in offsets.iter().enumerate() {
        assert_eq!(entry.event_index, i);
        let stop = offsets.get(i + 1).map_or(end, |next| next.decompressed_offset);
        let read = read_events_at_offset(&mut file, entry.decompressed_offset, stop).unwrap();
        assert_eq!(
            debug(&read),
            [format!("{:?}", events[i])],
            "event {i}, at decompressed bytes {}..{stop}",
            entry.decompressed_offset
        );
    }
    let all = read_events_at_offset(&mut file, 0, end).unwrap();
    assert_eq!(debug(&all), debug(&events), "the offset after the last event is the end of the stream");
}

#[test]
fn a_binary_trace_is_the_cbor_zstd_header_then_the_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trace.bin");
    let mut w = create_trace_writer("binary", &[], TraceEventsFileFormat::Binary);
    TraceWriter::begin_writing_trace_events(&mut *w, &path).unwrap();
    record_steps(&mut *w);
    TraceWriter::finish_writing_trace_events(&mut *w).unwrap();

    let bytes = fs::read(&path).unwrap();
    assert_eq!(
        &bytes[..8],
        codetracer_trace_format_cbor_zstd::HEADERV1,
        "the file starts with the header"
    );

    let mut reference = NonStreamingTraceWriter::new("binary", &[]);
    record_steps(&mut reference);
    let read = codetracer_trace_reader::cbor_zstd_reader::read_trace(&mut fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(debug(&read), debug(&reference.events), "the file reads back as the recorded events");
}

#[test]
fn an_entry_varint_that_overflows_u64_is_refused_naming_entry_dat() {
    use codetracer_trace_writer::recorded_entry_identity::decode_entry_identity;

    let header = b"CTEI\x01\x00\x00\x00";
    // Nine continuation bytes carry bits 0..=62; the tenth may carry bit 63
    // and nothing above it.
    for low in [0x80u8, 0xff] {
        for last in [0x02u8, 0x03, 0x40, 0x7f] {
            let overflowing: Vec<u8> = std::iter::repeat_n(low, 9).chain([last]).collect();
            for field in 0..3 {
                let mut bytes = header.to_vec();
                for f in 0..3 {
                    if f == field {
                        bytes.extend_from_slice(&overflowing);
                    } else {
                        bytes.push(0);
                    }
                }
                let refusal = decode_entry_identity(&bytes).expect_err(&format!(
                    "field {field}: the varint {overflowing:02x?} is above u64::MAX and must be refused"
                ));
                assert!(refusal.contains("entry.dat"), "the refusal must name entry.dat: {refusal}");
            }
        }
    }

    // Control: the largest ten-byte varint, u64::MAX, is a function id the wire allows.
    let mut bytes = header.to_vec();
    bytes.push(0);
    bytes.extend(std::iter::repeat_n(0xffu8, 9).chain([0x01]));
    bytes.push(0);
    assert_eq!(decode_entry_identity(&bytes).unwrap().function_id, u64::MAX);
}

/// A recording whose `calls`, `values` and `events` tables span several
/// chunks, as a container whose profile is chosen at close with `threshold`.
fn chunked_container(threshold: u64) -> Vec<u8> {
    let mut w = CtfsTraceWriter::new_in_memory("chunks", &[])
        .with_compact_threshold(threshold)
        .with_calls_chunk_size(2)
        .with_values_chunk_size(2)
        .with_events_chunk_size(2)
        .with_steps_chunk_size(3);
    w.set_recording_id(RECORDING_ID);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("ignored")).unwrap();
    let path = PathBuf::from("/src/chunks.rb");
    TraceWriter::start(&mut w, &path, Line(1));
    let function_id = TraceWriter::ensure_function_id(&mut w, "step_once", &path, Line(10));
    let int = TraceWriter::ensure_type_id(&mut w, TypeKind::Int, "Int");
    for i in 0..12 {
        let args = vec![TraceWriter::arg(&mut w, "i", ValueRecord::Int { i, type_id: int })];
        TraceWriter::register_call(&mut w, function_id, args);
        TraceWriter::register_step(&mut w, &path, Line(11));
        TraceWriter::register_variable_with_full_value(&mut w, "acc", ValueRecord::Int { i: i * i, type_id: int });
        TraceWriter::register_special_event(&mut w, EventLogKind::Write, "", &format!("line {i}\n"));
        TraceWriter::register_return(&mut w, ValueRecord::Int { i, type_id: int });
    }
    TraceWriter::finish_writing_trace_events(&mut w).unwrap();
    w.take_container_bytes().expect("an in-memory writer yields its container")
}

#[test]
fn in_a_compact_container_each_index_entry_locates_its_chunks_content() {
    let mut full = CtfsReader::from_bytes(chunked_container(0)).unwrap();
    let mut compact = CtfsReader::from_bytes(chunked_container(u64::MAX)).unwrap();
    assert_eq!(full.profile(), Profile::Full);
    assert_eq!(compact.profile(), Profile::Compact);

    for stem in ["calls", "values", "events"] {
        let (dat, idx) = (
            full.read_file(&format!("{stem}.dat")).unwrap(),
            full.read_file(&format!("{stem}.idx")).unwrap(),
        );
        let contents: Vec<Vec<u8>> = chunks(&dat, &idx).iter().map(|frame| decode_all(frame).unwrap()).collect();
        assert!(
            contents.len() >= 3,
            "{stem}: the recording must span several chunks, not {}",
            contents.len()
        );

        let (compact_dat, compact_idx) = (
            compact.read_file(&format!("{stem}.dat")).unwrap(),
            compact.read_file(&format!("{stem}.idx")).unwrap(),
        );
        let content_offsets: Vec<usize> = contents
            .iter()
            .scan(0, |at, content| {
                let start = *at;
                *at += content.len();
                Some(start)
            })
            .collect();
        assert_eq!(compact_idx[..4], idx[..4], "{stem}.idx keeps its chunk_size header");
        assert_eq!(
            index_offsets(&compact_idx),
            content_offsets,
            "{stem}.idx: each entry is its chunk's content's first byte in {stem}.dat"
        );
        assert_eq!(compact_dat, contents.concat(), "{stem}.dat is the chunks' contents back to back");
    }
}

#[test]
fn a_compact_container_reads_back_as_its_full_container_does() {
    let dir = tempfile::tempdir().unwrap();
    let read = |name: &str, threshold: u64| {
        let path = dir.path().join(name);
        fs::write(&path, chunked_container(threshold)).unwrap();
        create_trace_reader(ReadFormat::Ctfs).load_trace_events(&path).unwrap()
    };
    let full = read("full.ct", 0);
    let compact = read("compact.ct", u64::MAX);

    let calls = full.iter().filter(|e| matches!(e, TraceLowLevelEvent::Call(_))).count();
    assert_eq!(calls, 13, "the root call and the twelve recorded ones");
    assert_eq!(debug(&compact), debug(&full));
}

#[test]
fn a_chunked_table_frames_each_record_by_its_leb128_length() {
    use codetracer_trace_reader::call_stream_reader::decode_chunk_records;
    use codetracer_trace_writer::chunk_sink::encode_table;

    // The lengths on either side of each varint byte boundary.
    let lengths = [0usize, 1, 127, 128, 129, 255, 16_383, 16_384];
    let records: Vec<Vec<u8>> = lengths.iter().map(|&n| (0..n).map(|k| (k % 200) as u8 + 0x21).collect()).collect();

    let (dat, idx) = encode_table("calls.dat", records.iter().map(Vec::as_slice), 2, 3).unwrap();
    let frames = chunks(&dat, &idx);
    assert_eq!(frames.len(), 4, "eight records in chunks of two");

    let decoded: Vec<Vec<u8>> = frames.iter().flat_map(|frame| decode_chunk_records(frame).unwrap()).collect();
    assert_eq!(decoded, records, "every record comes back whole, whatever its length");

    // Chunk 1 holds the 127- and the 128-byte record: 127 is one varint byte,
    // 128 the two bytes 0x80 0x01.
    let content = decode_all(frames[1]).unwrap();
    assert_eq!(content[0], 0x7f);
    assert_eq!(content[128..130], [0x80, 0x01], "128 as an unsigned LEB128 varint");
    assert_eq!(content.len(), 1 + 127 + 2 + 128);
}
