//! Following a container while it is written (`ctfs-container.md` §6, "Live
//! progress: per-stream following"). A follower opened on a recording in
//! progress, and refreshed as the writer publishes sealed chunks, answers
//! after each refresh what a fresh open of the container answers at that
//! moment, decoding only the new last chunk of each stream that grew. A
//! container that changed in a way a writer never changes one is refused,
//! naming the stream, and what was read before stays as it was read.
//!
//! The recordings are real: the shipped writer writes them to a file, in
//! chunks of four records, so a short recording seals several chunks of each
//! stream. The states a writer leaves a container in only for an instant --
//! a data member already holding a chunk that no index entry names yet, a
//! root directory read between two of the writer's updates to it -- and the
//! containers no writer produces are made by rewriting the root directory or
//! the members of such a recording.
//!
//! A compact container is written at close and not followed, but where the
//! last chunk of one of its streams ends is decided as it is for a growing
//! one: there the chunk is its content, up to the end of its data member,
//! whatever that content spells.

use std::fmt::Debug;
use std::path::{Path, PathBuf};

use codetracer_ctfs::compact::Profile;
use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};
use codetracer_trace_reader::call_stream_reader::CallStreamReader;
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_reader::io_event_stream_reader::IoEventStreamReader;
use codetracer_trace_reader::span_stream_reader::SpanStreamReader;
use codetracer_trace_reader::step_map_reader::StepMapReader;
use codetracer_trace_reader::step_stream_reader::StepStreamReader;
use codetracer_trace_reader::trace_follower::TraceFollower;
use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
use codetracer_trace_types::{EventLogKind, Line, TypeKind, ValueRecord};
use codetracer_trace_writer::call_stream::{CallStreamRecord, encode_call_stream};
use codetracer_trace_writer::compact_profile::{compact_members_of, encode_compact};
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::event_stream::IoEventRecord;
use codetracer_trace_writer::span_stream::{SPAN_STATUS_OK, SpanRecord};
use codetracer_trace_writer::step_stream::StepStreamRecord;
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::ValueRecordEntry;

/// Records per chunk of each chunked stream the recordings write.
const CHUNK: usize = 4;

/// A recording in progress, written to a file by the shipped writer.
struct Recording {
    path: PathBuf,
    writer: CtfsTraceWriter,
    steps: i64,
    spans: u64,
    _dir: tempfile::TempDir,
}

impl Recording {
    fn begin() -> Recording {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("followed");
        let mut writer = CtfsTraceWriter::new("followed", &[])
            .with_steps_chunk_size(CHUNK)
            .with_values_chunk_size(CHUNK)
            .with_calls_chunk_size(CHUNK)
            .with_events_chunk_size(CHUNK);
        TraceWriter::begin_writing_trace_events(&mut writer, &base).unwrap();
        Recording {
            path: base.with_extension("ct"),
            writer,
            steps: 0,
            spans: 0,
            _dir: dir,
        }
    }

    /// `n` more steps, each in a call of its own that returns, with a value
    /// and an I/O event: a record of each chunked stream per step.
    fn record(&mut self, n: i64) {
        let w = &mut self.writer;
        let src = Path::new("/src/followed.py");
        let int = TraceWriter::ensure_type_id(w, TypeKind::Int, "int");
        let tick = TraceWriter::ensure_function_id(w, "tick", src, Line(1));
        for i in self.steps..self.steps + n {
            TraceWriter::register_call(w, tick, vec![]);
            TraceWriter::register_step(w, src, Line(i + 2));
            TraceWriter::register_variable_with_full_value(w, "i", ValueRecord::Int { i, type_id: int });
            TraceWriter::register_special_event(w, EventLogKind::Write, "stdout", &format!("tick {i}\n"));
            TraceWriter::register_return(w, ValueRecord::Int { i, type_id: int });
        }
        self.steps += n;
    }

    /// `n` more spans, published at once as one chunk.
    fn record_spans(&mut self, n: u64) {
        for id in self.spans + 1..=self.spans + n {
            let span = SpanRecord {
                span_id: id,
                status: SPAN_STATUS_OK,
                start_wall_ns: 1_000 * id,
                end_wall_ns: 1_000 * id + 500,
                start_step: id,
                end_step: id,
                span_type: "tick".to_string(),
                label: format!("span {id}"),
                ..SpanRecord::default()
            };
            self.writer.register_span(&span).unwrap();
        }
        self.spans += n;
        self.writer.flush_spans().unwrap();
    }

    fn finish(&mut self) {
        TraceWriter::finish_writing_trace_events(&mut self.writer).unwrap();
    }

    /// The container as the writer has published it so far.
    fn bytes(&self) -> Vec<u8> {
        std::fs::read(&self.path).unwrap()
    }
}

/// Everything a reader of a container answers, read whole.
#[derive(Debug, PartialEq)]
struct Answers {
    steps: Option<Vec<StepStreamRecord>>,
    values: Option<Vec<ValueRecordEntry>>,
    calls: Option<Vec<CallStreamRecord>>,
    events: Option<Vec<IoEventRecord>>,
    spans: Option<Vec<SpanRecord>>,
    /// How many paths, functions, types and variable names are interned.
    interned: Option<[usize; 4]>,
    step_map: bool,
}

fn interned(tables: Option<InterningTablesReader>) -> Option<[usize; 4]> {
    tables.map(|t| [t.path_count(), t.func_count(), t.type_count(), t.varname_count()])
}

/// What `follower` answers now.
fn followed(follower: &mut TraceFollower) -> Answers {
    Answers {
        steps: follower.steps().map(|s| s.read_all().unwrap()),
        values: follower.values().map(|s| s.read_all().unwrap()),
        calls: follower.calls().map(|s| s.read_all().unwrap()),
        events: follower.events().map(|s| s.read_all().unwrap()),
        spans: follower.spans().map(|s| s.read_all_span_records().unwrap()),
        interned: interned(follower.interning_tables().unwrap()),
        step_map: follower.step_map().unwrap().is_some(),
    }
}

/// What a fresh open of the container at `path` answers now.
fn fresh(path: &Path) -> Answers {
    let mut r = CtfsReader::open(path).unwrap();
    Answers {
        steps: StepStreamReader::open(&mut r).unwrap().map(|mut s| s.read_all().unwrap()),
        values: ValueStreamReader::open(&mut r).unwrap().map(|mut s| s.read_all().unwrap()),
        calls: CallStreamReader::open(&mut r).unwrap().map(|mut s| s.read_all().unwrap()),
        events: IoEventStreamReader::open(&mut r).unwrap().map(|mut s| s.read_all().unwrap()),
        spans: SpanStreamReader::open(&mut r).unwrap().map(|s| s.read_all_span_records().unwrap()),
        interned: interned(InterningTablesReader::open(&mut r).unwrap()),
        step_map: StepMapReader::open(&mut r).unwrap().is_some(),
    }
}

fn len<T>(records: &Option<Vec<T>>) -> usize {
    records.as_ref().map_or(0, Vec::len)
}

/// How many chunks the follower's step, value, call and I/O event stream
/// readers have inflated.
fn inflations(follower: &mut TraceFollower) -> [u64; 4] {
    [
        follower.steps().unwrap().inflations(),
        follower.values().unwrap().inflations(),
        follower.calls().unwrap().inflations(),
        follower.events().unwrap().inflations(),
    ]
}

/// The chunk each of those readers holds.
fn held(follower: &mut TraceFollower) -> [Option<usize>; 4] {
    [
        follower.steps().unwrap().cached_chunk(),
        follower.values().unwrap().cached_chunk(),
        follower.calls().unwrap().cached_chunk(),
        follower.events().unwrap().cached_chunk(),
    ]
}

#[test]
fn a_follower_answers_what_a_fresh_open_answers_after_every_refresh() {
    let mut rec = Recording::begin();
    let mut follower = TraceFollower::open(&rec.path).unwrap();
    let opened = followed(&mut follower);
    assert_eq!(opened, fresh(&rec.path), "opened before the first record");

    // Until it refreshes, a follower answers what it read; a refresh opens
    // the streams that have appeared since.
    rec.record(8);
    assert_eq!(followed(&mut follower), opened);
    follower.refresh().unwrap();
    let first = followed(&mut follower);
    assert_eq!(first, fresh(&rec.path));
    let records = [len(&first.steps), len(&first.values), len(&first.calls), len(&first.events)];
    assert!(records.iter().all(|&n| n > 0), "every chunked stream has sealed a chunk: {records:?}");
    assert!(first.interned.is_some_and(|n| n.iter().all(|&n| n > 0)), "{:?}", first.interned);

    // A refresh decodes one chunk of each stream that grew -- its new last
    // chunk, to count its records -- however many chunks it grew by, and the
    // chunk each reader holds stays held.
    rec.record(8);
    rec.record_spans(3);
    let (inflated, chunks_held) = (inflations(&mut follower), held(&mut follower));
    follower.refresh().unwrap();
    assert_eq!(inflations(&mut follower), inflated.map(|n| n + 1));
    assert_eq!(held(&mut follower), chunks_held);
    let second = followed(&mut follower);
    assert_eq!(second, fresh(&rec.path));
    let grown = [len(&second.steps), len(&second.values), len(&second.calls), len(&second.events)];
    assert!(
        grown.iter().zip(&records).all(|(after, before)| after > before),
        "{records:?} -> {grown:?}"
    );
    assert_eq!(len(&second.spans), 3);

    // Spans alone: the chunked streams did not grow and decode nothing, and
    // the span stream decodes nothing either, its counts being its index's.
    rec.record_spans(2);
    let (inflated, decoded) = (inflations(&mut follower), follower.spans().unwrap().decodes());
    follower.refresh().unwrap();
    assert_eq!(inflations(&mut follower), inflated);
    assert_eq!(follower.spans().unwrap().decodes(), decoded);
    let third = followed(&mut follower);
    assert_eq!(third, fresh(&rec.path));
    assert_eq!(len(&third.spans), 5);

    // Nothing published since: nothing changes.
    let inflated = inflations(&mut follower);
    follower.refresh().unwrap();
    assert_eq!(inflations(&mut follower), inflated);
    assert_eq!(followed(&mut follower), third);

    // `step-map.ns` is added at close, and read from the refresh after it.
    rec.finish();
    assert_eq!(followed(&mut follower), third);
    follower.refresh().unwrap();
    let closed = followed(&mut follower);
    assert!(closed.step_map, "the close-time step map is read once published");
    assert_eq!(closed, fresh(&rec.path));
}

/// The same recording as published twice while it was written: after eight
/// steps and one chunk of spans, and after eight more steps and two more
/// chunks of spans.
fn early_and_late() -> (Vec<u8>, Vec<u8>) {
    let mut rec = Recording::begin();
    rec.record(8);
    rec.record_spans(2);
    let early = rec.bytes();
    rec.record(8);
    rec.record_spans(2);
    rec.record_spans(2);
    (early, rec.bytes())
}

/// Member `name` of `container`.
fn member(container: &[u8], name: &str) -> Vec<u8> {
    CtfsReader::from_bytes(container.to_vec()).unwrap().read_file(name).unwrap()
}

/// The chunk offsets `<stem>.idx` lists: after its `chunk_size: u32`, one
/// `offset: u64` per chunk.
fn chunk_offsets(idx: &[u8]) -> Vec<u64> {
    idx[4..].chunks_exact(8).map(|o| u64::from_le_bytes(o.try_into().unwrap())).collect()
}

/// The chunk offsets `spans.idx` lists: after its 8-byte header, an
/// `offset: u64` and a `records through this chunk: u64` per chunk.
fn span_chunk_offsets(idx: &[u8]) -> Vec<u64> {
    idx[8..]
        .chunks_exact(16)
        .map(|e| u64::from_le_bytes(e[..8].try_into().unwrap()))
        .collect()
}

/// `container` with member `name` rewritten by `edit`, the other members
/// copied as they are.
fn with_member(container: &[u8], name: &str, edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut reader = CtfsReader::from_bytes(container.to_vec()).unwrap();
    let mut out = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
    let mut edit = Some(edit);
    for (member, mut data) in reader.members().unwrap() {
        if member == name {
            (edit.take().unwrap())(&mut data);
        }
        let h = out.add_file(&member).unwrap();
        out.write(h, &data).unwrap();
    }
    assert!(edit.is_none(), "{name} is not a member");
    out.finish_to_bytes().unwrap()
}

/// `container` with the `Size` its root directory records for member `name`
/// set to `size`, every block left as it was. Set below the member's size, it
/// is the root directory as a reader can see it while the writer publishes:
/// `name`'s entry read before the writer's update to it, the other entries
/// after theirs.
fn with_size(container: &[u8], name: &str, size: u64) -> Vec<u8> {
    use codetracer_ctfs::file_entry::FILE_ENTRY_SIZE;
    use codetracer_ctfs::header::{EXTENDED_HEADER_SIZE, HEADER_SIZE};
    let key = codetracer_ctfs::base40_encode(name).unwrap().to_le_bytes();
    let slots = CtfsReader::from_bytes(container.to_vec()).unwrap().max_entries() as usize;
    // A root entry is its `Size`, its `MapBlock`, then its name, eight bytes each.
    let entry = (0..slots)
        .map(|i| HEADER_SIZE + EXTENDED_HEADER_SIZE + i * FILE_ENTRY_SIZE)
        .find(|&e| container[e + 16..e + 24] == key)
        .unwrap_or_else(|| panic!("{name} has no root entry"));
    let mut out = container.to_vec();
    out[entry..entry + 8].copy_from_slice(&size.to_le_bytes());
    out
}

/// A reader that read the root directory of a container as `read` shows it,
/// of a file that holds `now` from then on: what the writer published after
/// the root directory was read lands before anything else is read.
fn read_while_published(read: &[u8], now: &[u8]) -> (tempfile::TempDir, CtfsReader) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("published.ct");
    std::fs::write(&path, read).unwrap();
    let reader = CtfsReader::open(&path).unwrap();
    std::fs::write(&path, now).unwrap();
    (dir, reader)
}

/// What a follower needs of the reader of each chunked record stream.
trait Chunked: Sized {
    type Record: PartialEq + Debug;
    /// `<STEM>.dat` holds the stream's chunks and `<STEM>.idx` locates them.
    const STEM: &'static str;
    fn open(reader: &mut CtfsReader) -> Result<Option<Self>, String>;
    fn refresh(&mut self, reader: &mut CtfsReader) -> Result<(), String>;
    fn count(&self) -> u64;
    fn inflations(&self) -> u64;
    fn read_all(&mut self) -> Result<Vec<Self::Record>, String>;
}

macro_rules! chunked {
    ($reader:ident, $record:ty, $stem:literal) => {
        impl Chunked for $reader {
            type Record = $record;
            const STEM: &'static str = $stem;
            fn open(reader: &mut CtfsReader) -> Result<Option<Self>, String> {
                $reader::open(reader)
            }
            fn refresh(&mut self, reader: &mut CtfsReader) -> Result<(), String> {
                $reader::refresh(self, reader)
            }
            fn count(&self) -> u64 {
                $reader::count(self)
            }
            fn inflations(&self) -> u64 {
                $reader::inflations(self)
            }
            fn read_all(&mut self) -> Result<Vec<$record>, String> {
                $reader::read_all(self)
            }
        }
    };
}

chunked!(StepStreamReader, StepStreamRecord, "steps");
chunked!(ValueStreamReader, ValueRecordEntry, "values");
chunked!(CallStreamReader, CallStreamRecord, "calls");
chunked!(IoEventStreamReader, IoEventRecord, "events");

/// Stream `S` of `container`.
fn open<S: Chunked>(container: &[u8]) -> S {
    S::open(&mut CtfsReader::from_bytes(container.to_vec()).unwrap())
        .unwrap()
        .unwrap_or_else(|| panic!("no {}.dat", S::STEM))
}

/// Follow `stream` into `container`.
fn refreshed<S: Chunked>(stream: &mut S, container: &[u8]) -> Result<(), String> {
    stream.refresh(&mut CtfsReader::from_bytes(container.to_vec()).unwrap())
}

/// The chunk `<stem>.dat` holds past the last one `<stem>.idx` names -- its
/// bytes are published before its index entry -- is not read until the entry
/// is: the last chunk the index names ends where its zstd frame does.
fn reads_only_the_chunks_its_index_names<S: Chunked>(early: &[u8], late: &[u8]) {
    let idx = format!("{}.idx", S::STEM);
    let named = chunk_offsets(&member(late, &idx)).len() - 1;
    let between = with_size(late, &idx, (4 + 8 * named) as u64);
    let all = open::<S>(late).read_all().unwrap();
    let mut stream = open::<S>(early);
    assert!(stream.count() < (named * CHUNK) as u64, "{idx}: the index grows past what was read");

    let inflated = stream.inflations();
    refreshed(&mut stream, &between).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.inflations(), inflated + 1, "{idx}: one decode, of the new last chunk");
    // Every chunk sealed while recording holds `CHUNK` records.
    assert_eq!(stream.count(), (named * CHUNK) as u64, "{idx}");
    assert_eq!(stream.read_all().unwrap().as_slice(), &all[..named * CHUNK], "{idx}");

    let inflated = stream.inflations();
    refreshed(&mut stream, late).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.inflations(), inflated + 1, "{idx}");
    assert_eq!(stream.read_all().unwrap(), all, "{idx}");
}

#[test]
fn a_chunk_published_before_its_index_entry_is_not_read_until_the_entry_is() {
    let (early, late) = early_and_late();
    reads_only_the_chunks_its_index_names::<StepStreamReader>(&early, &late);
    reads_only_the_chunks_its_index_names::<ValueStreamReader>(&early, &late);
    reads_only_the_chunks_its_index_names::<CallStreamReader>(&early, &late);
    reads_only_the_chunks_its_index_names::<IoEventStreamReader>(&early, &late);
}

/// An index read in the same pass over the root directory as a `<stem>.dat`
/// entry the writer had not updated yet names chunks that member does not
/// hold; it is read again once the root directory is, and the refresh
/// answers what the container as published holds.
fn reads_its_index_again_after_the_root_directory<S: Chunked>(early: &[u8], late: &[u8]) {
    let (idx, dat) = (format!("{}.idx", S::STEM), format!("{}.dat", S::STEM));
    let published = chunk_offsets(&member(late, &idx));
    // `<stem>.dat` as it was two chunks ago.
    let torn = with_size(late, &dat, published[published.len() - 2]);
    let (_dir, mut reader) = read_while_published(&torn, late);
    let mut stream = open::<S>(early);
    stream.refresh(&mut reader).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.read_all().unwrap(), open::<S>(late).read_all().unwrap(), "{idx}");
}

#[test]
fn an_index_naming_chunks_its_data_member_was_read_without_is_read_again() {
    let (early, late) = early_and_late();
    reads_its_index_again_after_the_root_directory::<StepStreamReader>(&early, &late);
    reads_its_index_again_after_the_root_directory::<ValueStreamReader>(&early, &late);
    reads_its_index_again_after_the_root_directory::<CallStreamReader>(&early, &late);
    reads_its_index_again_after_the_root_directory::<IoEventStreamReader>(&early, &late);
}

#[test]
fn a_span_index_naming_chunks_its_data_member_was_read_without_is_read_again() {
    let (early, late) = early_and_late();
    let published = span_chunk_offsets(&member(&late, "spans.idx"));
    assert_eq!(published.len(), 3);
    let torn = with_size(&late, "spans.dat", published[1]);
    let (_dir, mut reader) = read_while_published(&torn, &late);
    let mut spans = SpanStreamReader::open(&mut CtfsReader::from_bytes(early).unwrap()).unwrap().unwrap();
    spans.refresh(&mut reader).unwrap();
    let whole = SpanStreamReader::open(&mut CtfsReader::from_bytes(late).unwrap()).unwrap().unwrap();
    assert_eq!((spans.chunk_count(), spans.count()), (3, 6));
    assert_eq!(spans.read_all_span_records().unwrap(), whole.read_all_span_records().unwrap());
}

/// The writer publishes a chunk's `<stem>.dat` root entry before its
/// `<stem>.idx` one, so a pass over the root directory can read the data
/// member as it was before the last chunk together with the index that names
/// that chunk. The index's last entry then starts exactly where the data
/// member read ends: it names a chunk none of whose bytes were read, not an
/// empty one, since a chunk of a growing container is a zstd frame. The index
/// is read again once the root directory is, and the refresh answers what a
/// fresh open of the container as published answers.
fn reads_its_index_again_when_its_last_chunk_starts_where_its_data_member_ends<S: Chunked>(early: &[u8], late: &[u8]) {
    let (idx, dat) = (format!("{}.idx", S::STEM), format!("{}.dat", S::STEM));
    let last = *chunk_offsets(&member(late, &idx)).last().unwrap();
    // `<stem>.dat` as it was one chunk ago.
    let torn = with_size(late, &dat, last);
    assert_eq!(member(&torn, &dat).len() as u64, last, "{dat} is read up to where its last chunk starts");
    let (_dir, mut reader) = read_while_published(&torn, late);
    let mut stream = open::<S>(early);
    stream.refresh(&mut reader).unwrap_or_else(|e| panic!("{idx}: {e}"));
    let mut whole = open::<S>(late);
    assert_eq!(stream.count(), whole.count(), "{idx}");
    assert_eq!(stream.read_all().unwrap(), whole.read_all().unwrap(), "{idx}");
}

#[test]
fn an_index_whose_last_chunk_starts_where_its_data_member_was_read_to_end_is_read_again() {
    let (early, late) = early_and_late();
    reads_its_index_again_when_its_last_chunk_starts_where_its_data_member_ends::<StepStreamReader>(&early, &late);
    reads_its_index_again_when_its_last_chunk_starts_where_its_data_member_ends::<ValueStreamReader>(&early, &late);
    reads_its_index_again_when_its_last_chunk_starts_where_its_data_member_ends::<CallStreamReader>(&early, &late);
    reads_its_index_again_when_its_last_chunk_starts_where_its_data_member_ends::<IoEventStreamReader>(&early, &late);
}

/// Every record of `spans`, read one at a time, each through the chunk that
/// holds it, which the reader keeps.
fn spans_one_by_one(spans: &mut SpanStreamReader) -> Vec<SpanRecord> {
    (0..spans.count())
        .map(|i| spans.read_span(i).unwrap_or_else(|e| panic!("span record {i}: {e}")))
        .collect()
}

/// The same pass for the span stream: `spans.idx` names a last chunk that
/// starts where the `spans.dat` read ends. It is read again, so no record of
/// that chunk is lost, and none is lost once the root directory is read again
/// either.
#[test]
fn a_span_index_whose_last_chunk_starts_where_spans_dat_was_read_to_end_is_read_again() {
    let (early, late) = early_and_late();
    let published = span_chunk_offsets(&member(&late, "spans.idx"));
    assert_eq!(published.len(), 3);
    // `spans.dat` as it was one chunk ago.
    let torn = with_size(&late, "spans.dat", published[2]);
    let (_dir, mut reader) = read_while_published(&torn, &late);
    let mut spans = SpanStreamReader::open(&mut CtfsReader::from_bytes(early).unwrap()).unwrap().unwrap();
    spans.refresh(&mut reader).unwrap();
    let mut whole = SpanStreamReader::open(&mut CtfsReader::from_bytes(late).unwrap()).unwrap().unwrap();
    assert_eq!((spans.chunk_count(), spans.count()), (3, 6));
    assert_eq!(spans.read_all_span_records().unwrap(), whole.read_all_span_records().unwrap());
    let read = spans_one_by_one(&mut whole);
    assert_eq!(spans_one_by_one(&mut spans), read);

    reader.refresh().unwrap();
    spans.refresh(&mut reader).unwrap();
    assert_eq!(spans_one_by_one(&mut spans), read);
}

/// A refresh of `S` answers the root directory as its reader last read it:
/// what the writer published since is read once the reader reads the root
/// directory again.
fn answers_the_root_directory_as_read<S: Chunked>(early: &[u8], late: &[u8]) {
    let idx = format!("{}.idx", S::STEM);
    let (_dir, mut reader) = read_while_published(early, late);
    let mut stream = open::<S>(early);
    let read = stream.read_all().unwrap();
    stream.refresh(&mut reader).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.read_all().unwrap(), read, "{idx}");
    reader.refresh().unwrap();
    stream.refresh(&mut reader).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.read_all().unwrap(), open::<S>(late).read_all().unwrap(), "{idx}");
}

/// The streams refreshed from one reader of the container, as a follower
/// refreshes its streams, all answer the moment that reader last read the
/// root directory.
#[test]
fn a_stream_answers_the_root_directory_as_its_reader_last_read_it() {
    let (early, late) = early_and_late();
    answers_the_root_directory_as_read::<StepStreamReader>(&early, &late);
    answers_the_root_directory_as_read::<ValueStreamReader>(&early, &late);
    answers_the_root_directory_as_read::<CallStreamReader>(&early, &late);
    answers_the_root_directory_as_read::<IoEventStreamReader>(&early, &late);

    let (_dir, mut reader) = read_while_published(&early, &late);
    let mut spans = SpanStreamReader::open(&mut CtfsReader::from_bytes(early).unwrap()).unwrap().unwrap();
    spans.refresh(&mut reader).unwrap();
    assert_eq!((spans.chunk_count(), spans.count()), (1, 2));
    reader.refresh().unwrap();
    spans.refresh(&mut reader).unwrap();
    assert_eq!((spans.chunk_count(), spans.count()), (3, 6));
}

/// `S` refuses an index that does not extend the one it read, naming it,
/// and answers afterwards what it read before.
fn refuses_an_index_that_does_not_extend<S: Chunked>(early: &[u8], late: &[u8]) {
    let (idx, dat) = (format!("{}.idx", S::STEM), format!("{}.dat", S::STEM));
    let read = chunk_offsets(&member(early, &idx)).len();
    let published = chunk_offsets(&member(late, &idx));
    let n = published.len();
    assert!(read > 0 && n >= read + 2, "{idx}: {read} chunks, then {published:?}");
    let entry = |k: usize| 4 + 8 * k;
    let refusals = [
        (
            format!("chunk_size changed from {CHUNK} to {}", CHUNK + 1),
            with_member(late, &idx, |i| i[..4].copy_from_slice(&(CHUNK as u32 + 1).to_le_bytes())),
        ),
        // A chunk the reader has read is somewhere else.
        (
            format!(
                "published chunk {} moved from offset {} to {}",
                read - 1,
                published[read - 1],
                published[read - 1] ^ 1
            ),
            with_member(late, &idx, |i| i[entry(read - 1)] ^= 1),
        ),
        // The last two chunks swapped in the index.
        (
            format!("chunk {} starts before chunk {}", n - 1, n - 2),
            with_member(late, &idx, |i| {
                let last_two = i.split_off(entry(n - 2));
                i.extend_from_slice(&last_two[8..]);
                i.extend_from_slice(&last_two[..8]);
            }),
        ),
        // Still past the data member when read again.
        (
            format!(
                "its last chunk starts at offset {}, past the {} bytes",
                published[n - 1],
                published[n - 2]
            ),
            with_size(late, &dat, published[n - 2]),
        ),
    ];
    let mut stream = open::<S>(early);
    let before = stream.read_all().unwrap();
    for (refusal, container) in refusals {
        let err = refreshed(&mut stream, &container)
            .err()
            .unwrap_or_else(|| panic!("{idx}: not refused: {refusal}"));
        assert!(err.contains(&idx) && err.contains(&refusal), "{idx}: expected \"{refusal}\": {err}");
        assert_eq!(stream.count(), before.len() as u64, "{idx}: {refusal}");
        assert_eq!(stream.read_all().unwrap(), before, "{idx}: {refusal}");
    }

    let mut ahead = open::<S>(late);
    let err = refreshed(&mut ahead, early)
        .err()
        .unwrap_or_else(|| panic!("{idx}: not refused: disappeared"));
    let disappeared = format!("{} published chunk(s) disappeared", n - read);
    assert!(
        err.contains(&idx) && err.contains(&disappeared),
        "{idx}: expected \"{disappeared}\": {err}"
    );

    refreshed(&mut stream, late).unwrap_or_else(|e| panic!("{idx}: {e}"));
    assert_eq!(stream.read_all().unwrap(), open::<S>(late).read_all().unwrap(), "{idx}");
}

#[test]
fn an_index_that_does_not_extend_the_one_read_is_refused_by_name() {
    let (early, late) = early_and_late();
    refuses_an_index_that_does_not_extend::<StepStreamReader>(&early, &late);
    refuses_an_index_that_does_not_extend::<ValueStreamReader>(&early, &late);
    refuses_an_index_that_does_not_extend::<CallStreamReader>(&early, &late);
    refuses_an_index_that_does_not_extend::<IoEventStreamReader>(&early, &late);
}

#[test]
fn a_span_index_that_does_not_extend_the_one_read_is_refused_by_name() {
    let (early, late) = early_and_late();
    let open_spans = |container: &[u8]| {
        SpanStreamReader::open(&mut CtfsReader::from_bytes(container.to_vec()).unwrap())
            .unwrap()
            .unwrap()
    };
    let refreshed_spans = |spans: &mut SpanStreamReader, container: &[u8]| spans.refresh(&mut CtfsReader::from_bytes(container.to_vec()).unwrap());
    let idx = member(&late, "spans.idx");
    let published = span_chunk_offsets(&idx);
    let chunk_size = u32::from_le_bytes(idx[..4].try_into().unwrap());
    let refusals = [
        (
            format!("chunk_size changed from {chunk_size} to {}", chunk_size + 1),
            with_member(&late, "spans.idx", |i| i[..4].copy_from_slice(&(chunk_size + 1).to_le_bytes())),
        ),
        // Chunk 0, which the reader has read, now holds another record count.
        ("published chunk 0 changed".to_string(), with_member(&late, "spans.idx", |i| i[16] ^= 1)),
        // Still past the data member when read again.
        (
            "chunk 2 offset is past the end of spans.dat".to_string(),
            with_size(&late, "spans.dat", published[1]),
        ),
    ];
    let mut spans = open_spans(&early);
    let before = spans.read_all_span_records().unwrap();
    assert_eq!(spans.chunk_count(), 1);
    for (refusal, container) in refusals {
        let err = refreshed_spans(&mut spans, &container).expect_err(&refusal);
        assert!(err.contains("spans.idx") && err.contains(&refusal), "expected \"{refusal}\": {err}");
        assert_eq!((spans.chunk_count(), spans.count()), (1, before.len() as u64), "{refusal}");
        assert_eq!(spans.read_all_span_records().unwrap(), before, "{refusal}");
    }

    let mut ahead = open_spans(&late);
    let err = refreshed_spans(&mut ahead, &early).expect_err("published chunks disappeared");
    assert!(err.contains("spans.idx: 2 published chunk(s) disappeared"), "{err}");

    refreshed_spans(&mut spans, &late).unwrap();
    assert_eq!(spans.read_all_span_records().unwrap(), open_spans(&late).read_all_span_records().unwrap());
}

#[test]
fn a_span_stream_that_holds_no_span_is_followed() {
    let mut rec = Recording::begin();
    rec.record(8);
    // A span refused for its text creates the span stream all the same; no
    // chunk of it is sealed, and it is published at close.
    rec.writer.refuse_span_text("label").unwrap_err();
    let mut follower = TraceFollower::open(&rec.path).unwrap();
    rec.finish();
    let chunks_and_spans = |follower: &mut TraceFollower| {
        let spans = follower.spans().expect("the span stream is published at close");
        (spans.chunk_count(), spans.count())
    };
    // The refresh after close opens the span stream; the next, with nothing
    // published since, follows it as it is.
    follower.refresh().unwrap();
    assert_eq!(chunks_and_spans(&mut follower), (0, 0));
    follower.refresh().unwrap();
    assert_eq!(chunks_and_spans(&mut follower), (0, 0));
    assert_eq!(followed(&mut follower), fresh(&rec.path));
}

#[test]
fn a_member_that_shrank_is_refused_by_name_and_what_was_read_stays_read() {
    let mut rec = Recording::begin();
    rec.record(8);
    let published = rec.bytes();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("followed.ct");
    std::fs::write(&path, &published).unwrap();
    let mut follower = TraceFollower::open(&path).unwrap();
    let read = followed(&mut follower);
    assert!(len(&read.steps) > 0);

    let steps = member(&published, "steps.dat").len() as u64;
    std::fs::write(&path, with_size(&published, "steps.dat", steps - 1)).unwrap();
    let err = follower.refresh().expect_err("a member that shrank is refused");
    assert!(err.contains("steps.dat"), "the refusal names the member: {err}");
    assert_eq!(followed(&mut follower), read);

    // As published again, the container is followed again.
    std::fs::write(&path, &published).unwrap();
    follower.refresh().unwrap();
    assert_eq!(followed(&mut follower), read);
}

/// A call record whose chunk content -- its length, then the record -- spells
/// a whole zstd frame of 10 bytes: the magic number `28 B5 2F FD` (the length
/// 40, `function_id` 6069 and the first byte of `parent_key` -127), a frame
/// header descriptor `01` (the rest of `parent_key`) that takes
/// `first_step_id` and `last_step_id` for its window and dictionary bytes,
/// and `01 00 00`, the header of an empty last block (`depth` 1, no argument,
/// no return value).
fn spells_a_zstd_frame(call_key: u64) -> CallStreamRecord {
    CallStreamRecord {
        call_key,
        function_id: 6069,
        parent_key: -127,
        first_step_id: 0,
        last_step_id: 0,
        depth: 1,
        args: Vec::new(),
        return_value: Vec::new(),
        // 11 bytes of other fields and 29 of exception: a 40-byte record.
        raised_exception: vec![0xf6; 29],
        children: Vec::new(),
    }
}

/// The last chunk of a compact container's stream is its content up to the
/// end of the data member (`ctfs-container.md` §1f): it is never measured as
/// a zstd frame, even where its content spells one that ends sooner.
#[test]
fn a_compact_last_chunk_ends_with_its_member_even_where_it_spells_a_shorter_zstd_frame() {
    let records: Vec<CallStreamRecord> = (0..3).map(spells_a_zstd_frame).collect();
    let calls = encode_call_stream(&records, 2, 3).unwrap();
    let mut full = CtfsWriter::create_in_memory(4096, 31, CompressionMethod::None).unwrap();
    for (name, bytes) in [("calls.dat", &calls.dat), ("calls.idx", &calls.idx)] {
        let h = full.add_file(name).unwrap();
        full.write(h, bytes).unwrap();
    }
    let full = full.finish_to_bytes().unwrap();
    let compact = encode_compact(&compact_members_of(&full).unwrap()).unwrap();
    assert_eq!(CtfsReader::from_bytes(compact.clone()).unwrap().profile(), Profile::Compact);

    let dat = member(&compact, "calls.dat");
    let last = *chunk_offsets(&member(&compact, "calls.idx")).last().unwrap() as usize;
    assert_eq!(dat.len() - last, 41, "the last chunk is one record and its length");
    assert_eq!(
        codetracer_ctfs::frame_compressed_size(&dat[last..]),
        Ok(10),
        "the last chunk must spell a shorter zstd frame, or this test proves nothing"
    );
    assert_eq!(open::<CallStreamReader>(&compact).read_all().unwrap(), records);
    assert_eq!(open::<CallStreamReader>(&full).read_all().unwrap(), records);
}
