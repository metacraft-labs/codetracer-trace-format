//! The split binary event encoding round-trips every event kind, and its lazy
//! offset index finds every event where the encoder put it.
//!
//! `split_binary`'s module docs: each event is a 1-byte tag, its fixed fields
//! in little-endian, strings as a 4-byte length and their bytes, and dynamic
//! payloads as a 4-byte CBOR length and the CBOR. `scan_event_offsets` builds
//! the offset index of a decompressed chunk without decoding it, so it must
//! size every tag exactly as `encode_event` wrote it — an index that is off by
//! one byte after some event kind addresses every later event wrongly.
//!
//! No mocks: the real encoder, decoder and offset scan.

use codetracer_trace_types::*;
use codetracer_trace_writer::split_binary::{decode_events, encode_events, scan_event_offsets};

/// One event of every kind the encoding carries, with distinct field values
/// so a field read into the wrong slot shows.
fn every_event_kind() -> Vec<TraceLowLevelEvent> {
    let int = TypeId(3);
    let v = |i| ValueRecord::Int { i, type_id: int };
    vec![
        TraceLowLevelEvent::Path("/src/main.rs".into()),
        TraceLowLevelEvent::VariableName("total".to_string()),
        TraceLowLevelEvent::Variable("legacy".to_string()),
        TraceLowLevelEvent::Type(TypeRecord {
            kind: TypeKind::Int,
            lang_type: "i64".to_string(),
            specific_info: TypeSpecificInfo::None,
        }),
        TraceLowLevelEvent::Value(FullValueRecord {
            variable_id: VariableId(4),
            value: v(42),
        }),
        TraceLowLevelEvent::Function(FunctionRecord {
            path_id: PathId(0),
            line: Line(12),
            name: "compute".to_string(),
        }),
        TraceLowLevelEvent::Call(CallRecord {
            function_id: FunctionId(1),
            args: vec![FullValueRecord {
                variable_id: VariableId(2),
                value: v(-7),
            }],
        }),
        TraceLowLevelEvent::Step(StepRecord {
            path_id: PathId(0),
            line: Line(13),
        }),
        TraceLowLevelEvent::Event(RecordEvent {
            kind: EventLogKind::Write,
            metadata: "fd=1".to_string(),
            content: "hello, world\n".to_string(),
        }),
        TraceLowLevelEvent::BindVariable(BindVariableRecord {
            variable_id: VariableId(5),
            place: Place(9),
        }),
        TraceLowLevelEvent::Assignment(AssignmentRecord {
            to: VariableId(5),
            pass_by: PassBy::Reference,
            from: RValue::Simple(VariableId(4)),
        }),
        TraceLowLevelEvent::DropVariables(vec![VariableId(4), VariableId(5)]),
        TraceLowLevelEvent::CompoundValue(CompoundValueRecord {
            place: Place(1),
            value: v(1),
        }),
        TraceLowLevelEvent::CellValue(CellValueRecord {
            place: Place(2),
            value: v(2),
        }),
        TraceLowLevelEvent::AssignCompoundItem(AssignCompoundItemRecord {
            place: Place(1),
            index: 3,
            item_place: Place(2),
        }),
        TraceLowLevelEvent::AssignCell(AssignCellRecord {
            place: Place(2),
            new_value: v(5),
        }),
        TraceLowLevelEvent::VariableCell(VariableCellRecord {
            variable_id: VariableId(6),
            place: Place(7),
        }),
        TraceLowLevelEvent::DropVariable(VariableId(6)),
        TraceLowLevelEvent::ThreadStart(ThreadId(2)),
        TraceLowLevelEvent::ThreadSwitch(ThreadId(2)),
        TraceLowLevelEvent::ThreadExit(ThreadId(2)),
        TraceLowLevelEvent::Return(ReturnRecord { return_value: v(99) }),
        TraceLowLevelEvent::DropLastStep,
    ]
}

#[test]
fn every_event_kind_decodes_to_what_was_encoded() {
    let events = every_event_kind();
    let (buf, sizes) = encode_events(&events);
    assert_eq!(sizes.len(), events.len());
    let decoded = decode_events(&buf);
    assert_eq!(decoded.len(), events.len(), "every event decodes");
    for (sent, got) in events.iter().zip(&decoded) {
        assert_eq!(format!("{sent:?}"), format!("{got:?}"), "an event does not survive its encoding");
    }
}

#[test]
fn the_offset_scan_finds_every_event_where_the_encoder_put_it() {
    let events = every_event_kind();
    let (buf, sizes) = encode_events(&events);
    let expected: Vec<u32> = sizes
        .iter()
        .scan(0usize, |at, size| {
            let start = *at;
            *at += size;
            Some(start as u32)
        })
        .collect();
    assert_eq!(
        scan_event_offsets(&buf),
        expected,
        "the offset of each event is the sum of the encoded sizes before it"
    );

    // And each offset decodes to its own event.
    for (i, offset) in expected.iter().enumerate() {
        let one = decode_events(&buf[*offset as usize..*offset as usize + sizes[i]]);
        assert_eq!(one.len(), 1);
        assert_eq!(format!("{:?}", one[0]), format!("{:?}", events[i]));
    }
}
