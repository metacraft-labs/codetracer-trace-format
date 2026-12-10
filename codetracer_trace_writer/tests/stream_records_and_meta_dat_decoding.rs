//! Record-level promises of the split streams, the interning tables and
//! `meta.dat`, each asserted through the crate's public API and, where the
//! promise is about what a recording holds, on a container read back through
//! the production readers.
//!
//! 1. **A file id that is not registered has no base and no address.**
//!    `LinePositionSpace::file_base` answers "the first address of file
//!    `file_id`, or `None` when it is not registered", and `global_index_of`
//!    is its read-only sibling — `None` for an unregistered id. The id one
//!    past the last registered file is the edge: its would-be base is the top
//!    of the space, which is no file's address (`internal-files.md`
//!    §"Global Line Index").
//! 2. **A `DeltaStep` before its chunk's first `AbsoluteStep` is refused.**
//!    `trace-events.md` §"Encoding Rules", "Reading": such a delta "has
//!    nothing to be relative to"; a reader MUST refuse it and MUST NOT resolve
//!    it against `0`.
//! 3. **`meta.dat` begins with the magic `"CTMD"`**, and a buffer that does
//!    not is not a `meta.dat` (`internal-files.md` §"Metadata (meta.dat)",
//!    the module layout of `meta_dat.rs`).
//! 4. **`MetaDat::trailing` holds whatever bytes follow the last block**,
//!    which a well-formed header has none of — so a header with leftover
//!    bytes does not decode equal to the well-formed one.
//! 5. **A `types.dat` record is `kind: u8, lang_type_len: varint, lang_type,
//!    specific_info`** (`internal-files.md`, the interning-table record
//!    layouts), `specific_info` being the CBOR of a `TypeSpecificInfo` (the
//!    record layout in `interning_tables.rs`), whichever builder entry
//!    produces it.
//! 6. **A call record's fields consume exactly its frame**, and a refusal
//!    names the record (`trace-events.md` §"Call Stream", "Each record is
//!    framed by its length").
//! 7. **A call record's `depth` is its call-stack depth**, 0 for a root call
//!    (`CallStreamRecord::depth`; `trace-events.md` §"Call Stream Records").
//! 8. **`first_step_id` / `last_step_id` are the first and last step in the
//!    call.** A call with a body starts at its first body step; a call that
//!    emits no step of its own still covers one step, its call site, rather
//!    than an empty range (`CallStreamBuilder`'s doc and its leaf clamp).
//! 9. **`call_key` is the record's position in `calls.dat`, and
//!    `parent_key` / `children_keys` name records by it**, however many
//!    completed records the writer has already handed to the stream
//!    (`CallStreamRecord::call_key`; `trace-events.md` §"Call Stream").
//! 10. **An `events.dat` record with an unassigned kind (24-255) is refused,
//!     naming the value** (`trace-events.md` §"EventLogKind (u8 enum)": "a
//!     reader MUST refuse a record that carries one").
//! 11. **An I/O event is stored under its `EventLogKind` ordinal from the
//!     spec's table** ("A kind round-trips exactly. A writer MUST store the
//!     ordinal its recorder gave").
//!
//! No mocks: recordings are made by the real `CtfsTraceWriter` into an
//! in-memory container and read back through the real CTFS and stream readers.

use std::path::Path;

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::call_stream_reader::CallStreamReader;
use codetracer_trace_reader::io_event_stream_reader::IoEventStreamReader;
use codetracer_trace_types::{EventLogKind, FieldTypeRecord, Line, NONE_VALUE, TraceLowLevelEvent, TypeId, TypeKind, TypeRecord, TypeSpecificInfo};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::call_stream::{CallArg, CallStreamRecord, VOID_RETURN_MARKER};
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::event_stream::IoEventRecord;
use codetracer_trace_writer::interning_tables::InterningTablesBuilder;
use codetracer_trace_writer::line_position::LinePositionSpace;
use codetracer_trace_writer::meta_dat::{
    FLAG_HAS_CALL_STREAM, LayoutSnapshot, MetaDatBlocks, ReplayLaunchFields, decode_meta_dat, encode_meta_dat, encode_meta_dat_with_blocks,
    meta_dat_has_call_stream, read_meta_dat_ext_flags, read_meta_dat_flags, read_meta_dat_program,
};
use codetracer_trace_writer::step_stream::{
    StepStreamRecord, TAG_ABSOLUTE_STEP, TAG_DELTA_STEP, TAG_THREAD_SWITCH, decode_record, decode_record_declared,
};
use codetracer_trace_writer::trace_writer::TraceWriter;

const RECORDING_ID: &str = "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb";

/// Record a trace with the real writer into memory and open the container.
fn record_in_memory(drive: impl FnOnce(&mut CtfsTraceWriter)) -> CtfsReader {
    let mut w = CtfsTraceWriter::new_in_memory("records", &[]);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("in-memory")).expect("begin");
    drive(&mut w);
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    CtfsReader::from_bytes(w.take_container_bytes().expect("an in-memory writer yields its container")).expect("container opens")
}

/// Every record of the container's `calls.dat`, in `call_key` order.
fn call_records(r: &mut CtfsReader) -> Vec<CallStreamRecord> {
    CallStreamReader::open(r)
        .expect("calls.dat decodes")
        .expect("calls.dat present")
        .read_all()
        .expect("every call record decodes")
}

fn step(w: &mut CtfsTraceWriter, path: &Path, line: i64) {
    AbstractTraceWriter::register_step(w, path, Line(line));
}

fn call(w: &mut CtfsTraceWriter, function_id: codetracer_trace_types::FunctionId) {
    AbstractTraceWriter::register_call(w, function_id, vec![]);
}

fn ret(w: &mut CtfsTraceWriter) {
    AbstractTraceWriter::register_return(w, NONE_VALUE);
}

/// An unsigned LEB128 varint at `*pos`.
fn read_varint(data: &[u8], pos: &mut usize) -> u64 {
    let mut value = 0u64;
    let mut shift = 0;
    loop {
        let byte = data[*pos];
        *pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

// --- 1. LinePositionSpace ---------------------------------------------------

#[test]
fn a_file_id_one_past_the_last_registered_file_has_no_base_and_no_address() {
    for space in [
        LinePositionSpace::uniform(3),
        LinePositionSpace::from_line_counts(&[10, 20, 30]),
        LinePositionSpace::from_line_counts(&[10, 20, 100_000]),
    ] {
        let n = space.file_count();
        assert_eq!(n, 3);
        assert!(space.file_base(n - 1).is_some(), "the last registered file has a base");
        assert_eq!(
            space.file_base(n),
            None,
            "file id {n} is not registered in {space:?}, so it has no base (the top of the space, {}, is no file's)",
            space.total_lines()
        );
        assert_eq!(space.global_index_of(n, 1), None, "an unregistered file id has no address");
        assert_eq!(space.global_index_of(n + 1, 1), None);
        assert_eq!(space.file_count(), n, "asking about an unregistered id does not register it");
    }
    assert_eq!(LinePositionSpace::new().file_base(0), None, "an empty space registers no file 0");
    assert_eq!(LinePositionSpace::new().global_index_of(0, 1), None);
}

// --- 2. steps.dat: an unanchored delta ------------------------------------

#[test]
fn a_delta_step_before_its_chunks_first_absolute_step_is_refused_not_resolved_against_zero() {
    // zigzag(+5) = 10.
    let delta_first = [TAG_DELTA_STEP, 10];
    let mut pos = 0;
    let err = decode_record(&delta_first, &mut pos, None).expect_err("a chunk that opens with a DeltaStep has nothing to resolve it against");
    assert!(err.contains("AbsoluteStep"), "the refusal says what the delta lacks: {err}");
    let mut pos = 0;
    decode_record_declared(&delta_first, &mut pos, None, true).expect_err("declaring source reloads does not anchor a delta");

    // Records that are not positions leave the chunk unanchored.
    let after_thread_switch = [TAG_THREAD_SWITCH, 1, TAG_DELTA_STEP, 10];
    let mut pos = 0;
    let (record, cursor) = decode_record(&after_thread_switch, &mut pos, None).expect("a ThreadSwitch needs no cursor");
    assert_eq!(record, StepStreamRecord::ThreadSwitch { thread_id: 1 });
    assert_eq!(cursor, None, "a ThreadSwitch is not a position");
    decode_record(&after_thread_switch, &mut pos, cursor).expect_err("a DeltaStep after a ThreadSwitch is still unanchored");

    // Control: after an AbsoluteStep the same delta resolves against it.
    let anchored = [TAG_ABSOLUTE_STEP, 7, TAG_DELTA_STEP, 10];
    let mut pos = 0;
    let (_, cursor) = decode_record(&anchored, &mut pos, None).expect("AbsoluteStep");
    let (record, _) = decode_record(&anchored, &mut pos, cursor).expect("an anchored DeltaStep");
    assert_eq!(record, StepStreamRecord::Step { global_line_index: 12 });
}

// --- 3, 4. meta.dat --------------------------------------------------------

fn sample_meta_dat() -> Vec<u8> {
    encode_meta_dat(RECORDING_ID, "prog", &["--flag".to_string()], "/work", "recorder", FLAG_HAS_CALL_STREAM)
}

#[test]
fn a_meta_dat_that_does_not_start_with_the_ctmd_magic_is_refused() {
    let good = sample_meta_dat();
    assert_eq!(&good[..4], b"CTMD");
    assert!(read_meta_dat_flags(&good).is_ok(), "control: the well-formed header reads");
    assert!(meta_dat_has_call_stream(&good), "control: the flag reads as set");

    for magic in [b"XTMD", b"CTMd", b"\0\0\0\0"] {
        let mut bad = good.clone();
        bad[..4].copy_from_slice(magic);
        let err = read_meta_dat_flags(&bad).expect_err("a buffer without the CTMD magic is not a meta.dat");
        assert!(err.contains("magic"), "the refusal names the magic: {err}");
        assert!(read_meta_dat_ext_flags(&bad).is_err());
        assert!(decode_meta_dat(&bad).is_err(), "decode_meta_dat refuses it too");
        assert!(read_meta_dat_program(&bad).is_err());
        assert!(!meta_dat_has_call_stream(&bad), "an unreadable header answers no flag");
    }
}

#[test]
fn bytes_left_after_the_last_meta_dat_block_are_reported_as_trailing() {
    // A stale version-5 style path list: count 1, then "/src/main.rs".
    let mut leftover = vec![1u8, 12];
    leftover.extend_from_slice(b"/src/main.rs");

    let blocks = MetaDatBlocks {
        replay_launch: Some(ReplayLaunchFields { aslr_disabled: true }),
        layout_snapshot: Some(LayoutSnapshot {
            layout_hash: 0x0123_4567_89ab_cdef,
            layout_fingerprint: b"fingerprint".to_vec(),
        }),
        ..MetaDatBlocks::default()
    };
    let with_blocks = encode_meta_dat_with_blocks(RECORDING_ID, "prog", &[], "/work", "recorder", 0, 0, &blocks);

    for well_formed in [sample_meta_dat(), with_blocks] {
        let clean = decode_meta_dat(&well_formed).expect("well-formed header");
        assert!(clean.trailing.is_empty(), "a well-formed header has no trailing bytes");

        let mut padded = well_formed.clone();
        padded.extend_from_slice(&leftover);
        let decoded = decode_meta_dat(&padded).expect("the fields before the leftover still decode");
        assert_eq!(decoded.trailing, leftover, "trailing holds exactly the bytes after the last block");
        assert_eq!(decoded.blocks, clean.blocks);
        assert_eq!(decoded.recorder_id, clean.recorder_id);
        assert_ne!(
            decoded, clean,
            "a header with leftover bytes does not decode equal to the well-formed one"
        );
    }
}

// --- 5. types.dat ----------------------------------------------------------

/// Split a `types.dat` record by the spec layout: `kind: u8`,
/// `lang_type_len: varint`, `lang_type`, then the rest, `specific_info`.
fn split_type_record(rec: &[u8]) -> (u8, &[u8], &[u8]) {
    let kind = rec[0];
    let mut pos = 1;
    let len = read_varint(rec, &mut pos) as usize;
    let lang_type = rec.get(pos..pos + len).expect("lang_type within the record");
    (kind, lang_type, &rec[pos + len..])
}

fn off_entry(off: &[u8], i: usize) -> usize {
    u64::from_le_bytes(off[i * 8..i * 8 + 8].try_into().unwrap()) as usize
}

#[test]
fn a_types_dat_record_is_kind_then_the_length_prefixed_lang_type_then_the_specific_info() {
    let types = vec![
        TypeRecord {
            kind: TypeKind::Int,
            lang_type: "i64".to_string(),
            specific_info: TypeSpecificInfo::None,
        },
        TypeRecord {
            kind: TypeKind::Struct,
            lang_type: "Point".to_string(),
            specific_info: TypeSpecificInfo::Struct {
                fields: vec![
                    FieldTypeRecord {
                        name: "x".to_string(),
                        type_id: TypeId(0),
                    },
                    FieldTypeRecord {
                        name: "y".to_string(),
                        type_id: TypeId(0),
                    },
                ],
            },
        },
        TypeRecord {
            kind: TypeKind::Pointer,
            lang_type: "*Point".to_string(),
            specific_info: TypeSpecificInfo::Pointer {
                dereference_type_id: TypeId(1),
            },
        },
    ];
    let mut builder = InterningTablesBuilder::new();
    for t in &types {
        builder.observe(&TraceLowLevelEvent::Type(t.clone()));
    }
    let by_id: Vec<Vec<u8>> = (0..types.len()).map(|id| builder.type_record(id)).collect();
    let tables = builder.finish();

    assert_eq!(tables.types_off.len(), (types.len() + 1) * 8, "N + 1 offsets");
    for (id, t) in types.iter().enumerate() {
        let rec = &tables.types_dat[off_entry(&tables.types_off, id)..off_entry(&tables.types_off, id + 1)];
        assert_eq!(rec, &by_id[id][..], "type_record({id}) is the record finish() writes");
        let (kind, lang_type, specific_info) = split_type_record(rec);
        assert_eq!(kind, t.kind as u8, "type {id}: kind");
        assert_eq!(
            lang_type,
            t.lang_type.as_bytes(),
            "type {id}: lang_type follows the kind, length-prefixed"
        );
        let info: TypeSpecificInfo = cbor4ii::serde::from_slice(specific_info).expect("specific_info is the CBOR of a TypeSpecificInfo");
        assert_eq!(info, t.specific_info, "type {id}: specific_info follows lang_type");
    }
}

// --- 6. calls.dat: the frame -----------------------------------------------

#[test]
fn a_call_record_whose_fields_do_not_fill_its_frame_exactly_is_refused_naming_the_record() {
    let rec = CallStreamRecord {
        call_key: 7,
        function_id: 2,
        parent_key: 3,
        first_step_id: 10,
        last_step_id: 12,
        depth: 1,
        args: vec![CallArg {
            varname_id: 4,
            value: vec![0x01],
        }],
        return_value: vec![VOID_RETURN_MARKER],
        raised_exception: vec![],
        children: vec![8, 9],
    };
    let mut frame = Vec::new();
    rec.encode(&mut frame);
    assert_eq!(CallStreamRecord::decode(7, &frame).expect("a record that fills its frame decodes"), rec);

    for extra in [&[0x00][..], &[0x05, 0x06][..]] {
        let mut longer = frame.clone();
        longer.extend_from_slice(extra);
        let err = CallStreamRecord::decode(7, &longer).expect_err("bytes past the record's fields are refused, not ignored");
        assert!(err.contains("calls.dat record 7"), "the refusal names the stream and the record: {err}");
    }
    let err = CallStreamRecord::decode(7, &frame[..frame.len() - 1]).expect_err("a frame shorter than the record is refused");
    assert!(err.contains("calls.dat record 7"), "{err}");
}

// --- 7, 8, 9. calls.dat from a recording ------------------------------------

#[test]
fn every_call_record_carries_its_call_stack_depth() {
    let src = Path::new("/src/nest.rs");
    let mut r = record_in_memory(|w| {
        let f = AbstractTraceWriter::ensure_function_id(w, "f", src, Line(1));
        step(w, src, 1);
        call(w, f); //       key 0, root
        step(w, src, 2);
        call(w, f); //       key 1, under 0
        step(w, src, 3);
        call(w, f); //       key 2, under 1
        step(w, src, 4);
        ret(w);
        call(w, f); //       key 3, under 1 (a sibling of 2)
        step(w, src, 5);
        ret(w);
        ret(w);
        step(w, src, 6);
        ret(w);
        call(w, f); //       key 4, a second root
        step(w, src, 7);
        ret(w);
    });
    let calls = call_records(&mut r);
    let shape: Vec<(u64, i64, u64)> = calls.iter().map(|c| (c.call_key, c.parent_key, c.depth)).collect();
    assert_eq!(
        shape,
        vec![(0, -1, 0), (1, 0, 1), (2, 1, 2), (3, 1, 2), (4, -1, 0)],
        "(call_key, parent_key, depth): a root call is at depth 0 and a callee one deeper than its caller"
    );
}

#[test]
fn a_call_covers_its_own_steps_and_a_call_with_no_step_of_its_own_covers_its_call_site() {
    let src = Path::new("/src/leaf.rs");
    let mut r = record_in_memory(|w| {
        let f = AbstractTraceWriter::ensure_function_id(w, "f", src, Line(10));
        let leaf = AbstractTraceWriter::ensure_function_id(w, "leaf", src, Line(20));
        step(w, src, 1); //  exec 0: f's call site
        call(w, f); //       key 0
        step(w, src, 10); // exec 1: f's first step
        step(w, src, 11); // exec 2: the leaf's call site
        call(w, leaf); //    key 1: emits no step
        ret(w);
        step(w, src, 12); // exec 3: f's last step
        ret(w);
        step(w, src, 2); //  exec 4
    });
    let calls = call_records(&mut r);
    let ranges: Vec<(u64, u64)> = calls.iter().map(|c| (c.first_step_id, c.last_step_id)).collect();
    assert_eq!(
        ranges,
        vec![(1, 3), (2, 2)],
        "(first_step_id, last_step_id): f spans its own steps 1..=3; the leaf call covers its call-site step \
         rather than the empty range [3, 2]"
    );
    for c in &calls {
        assert!(c.first_step_id <= c.last_step_id, "call {} covers at least one step", c.call_key);
    }
}

#[test]
fn parent_and_child_keys_name_record_positions_after_completed_records_are_written_out() {
    const ROUNDS: u64 = 4;
    let src = Path::new("/src/keys.rs");
    let mut r = record_in_memory(|w| {
        let outer = AbstractTraceWriter::ensure_function_id(w, "outer", src, Line(1));
        let inner = AbstractTraceWriter::ensure_function_id(w, "inner", src, Line(5));
        // Each round's records are complete when its outer call returns, and
        // the writer hands them to calls.dat before the next round begins.
        for _ in 0..ROUNDS {
            step(w, src, 20);
            call(w, outer); // key 3k
            step(w, src, 1);
            call(w, inner); // key 3k + 1
            step(w, src, 5);
            ret(w);
            call(w, inner); // key 3k + 2
            step(w, src, 6);
            ret(w);
            ret(w);
        }
    });
    let calls = call_records(&mut r);
    let shape: Vec<(i64, Vec<u64>)> = calls.iter().map(|c| (c.parent_key, c.children.clone())).collect();
    let expected: Vec<(i64, Vec<u64>)> = (0..ROUNDS)
        .flat_map(|round| {
            let key = 3 * round;
            [(-1, vec![key + 1, key + 2]), (key as i64, vec![]), (key as i64, vec![])]
        })
        .collect();
    assert_eq!(shape, expected, "(parent_key, children_keys) per record, keys being calls.dat positions");
    for c in &calls {
        for &child in &c.children {
            assert_eq!(
                calls[child as usize].parent_key, c.call_key as i64,
                "call {} lists {child} as a child, which names it back as its parent",
                c.call_key
            );
        }
    }
}

// --- 10, 11. events.dat ----------------------------------------------------

/// `trace-events.md` §"EventLogKind (u8 enum)", value by value.
const SPEC_KIND_TABLE: [(EventLogKind, u8); 24] = [
    (EventLogKind::Write, 0),
    (EventLogKind::WriteFile, 1),
    (EventLogKind::WriteOther, 2),
    (EventLogKind::Read, 3),
    (EventLogKind::ReadFile, 4),
    (EventLogKind::ReadOther, 5),
    (EventLogKind::ReadDir, 6),
    (EventLogKind::OpenDir, 7),
    (EventLogKind::CloseDir, 8),
    (EventLogKind::Socket, 9),
    (EventLogKind::Open, 10),
    (EventLogKind::Error, 11),
    (EventLogKind::TraceLogEvent, 12),
    (EventLogKind::EvmEvent, 13),
    (EventLogKind::WriteStderr, 14),
    (EventLogKind::Exec, 15),
    (EventLogKind::ReadEnv, 16),
    (EventLogKind::WriteEnv, 17),
    (EventLogKind::Stat, 18),
    (EventLogKind::CreateDir, 19),
    (EventLogKind::RemoveDir, 20),
    (EventLogKind::RemoveFile, 21),
    (EventLogKind::Rename, 22),
    (EventLogKind::ChangeDir, 23),
];

#[test]
fn an_events_dat_record_whose_kind_is_unassigned_is_refused_naming_the_value() {
    let encode = |kind: u8| {
        let mut bytes = Vec::new();
        IoEventRecord {
            kind,
            step_id: 3,
            metadata: b"meta".to_vec(),
            content: b"content".to_vec(),
        }
        .encode(&mut bytes);
        bytes
    };
    assert_eq!(
        IoEventRecord::decode(&encode(23)).expect("23 is ChangeDir, the last assigned kind").kind,
        23
    );

    for kind in [24u8, 99, 200, 255] {
        let bytes = encode(kind);
        let err = IoEventRecord::decode(&bytes).expect_err("an unassigned kind is refused, not passed through");
        assert!(err.contains(&kind.to_string()), "the refusal names the value {kind}: {err}");
        let mut pos = 0;
        let err = IoEventRecord::decode_at(&bytes, &mut pos).expect_err("decode_at refuses it too");
        assert!(err.contains(&kind.to_string()), "the refusal names the value {kind}: {err}");
    }
}

#[test]
fn every_io_event_is_stored_under_its_ordinal_in_the_spec_kind_table() {
    let src = Path::new("/src/io.rs");
    let mut r = record_in_memory(|w| {
        step(w, src, 1);
        for (kind, _) in SPEC_KIND_TABLE {
            AbstractTraceWriter::register_special_event(w, kind, "", &format!("{kind:?}"));
        }
    });
    let records = IoEventStreamReader::open(&mut r)
        .expect("events.dat decodes")
        .expect("events.dat present")
        .read_all()
        .expect("every events.dat record decodes");
    let stored: Vec<(String, u8)> = records
        .iter()
        .map(|rec| (String::from_utf8(rec.content.clone()).expect("content"), rec.kind))
        .collect();
    let expected: Vec<(String, u8)> = SPEC_KIND_TABLE.iter().map(|(kind, ordinal)| (format!("{kind:?}"), *ordinal)).collect();
    assert_eq!(stored, expected, "(kind, stored kind byte) for each I/O event, in recording order");
}
