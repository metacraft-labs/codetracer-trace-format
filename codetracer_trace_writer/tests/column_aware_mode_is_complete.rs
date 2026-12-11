//! Column-aware mode is complete: everything the mode changes changes with
//! it, whichever way a caller reaches it.
//!
//! The promises pinned here, and where they are stated:
//!
//! 1. **An opt-in made after `begin_writing_trace_events` but before the first
//!    record or path makes the whole trace column-aware.** `meta.dat` bit 4,
//!    `paths.dat` Layout A and `(line, column)` addressing change together
//!    (`CtfsTraceWriter::enable_column_aware_steps` and the writer's notes on
//!    the mode; `internal-files.md` §"`paths.dat` Layout A", "Bit 4 describes
//!    every record, so it is chosen before the first one").
//! 2. **Each capability bit is declared by its own opt-in and read back on its
//!    own.** `enable_column_breakpoints_support` declares bit 6 and
//!    `enable_column_motions_support` bit 7, each implying bit 4;
//!    `meta_dat_supports_column_breakpoints` answers from bit 6 and
//!    `meta_dat_supports_column_motions` from bit 7 (their docs;
//!    `internal-files.md` §"Column-Aware Capability Flags").
//! 3. **The inherent `register_path_with_line_lengths` refuses a different
//!    table for an interned path the way the trait method does**: it returns
//!    `INVALID_PATH_ID`, holds the refusal in `refusals`, and the recording
//!    fails naming the path (its doc; `trace-events.md` §"Recorder
//!    Integration — A Failed Call Fails the Recording").
//! 4. **A column step owns a value record**, so `values.dat` stays
//!    parallel-indexed to `steps.dat` and a value registered after a column
//!    move is read back at that move (`register_column_step`;
//!    `trace-events.md` §"1. Execution Stream": record N of `steps.dat`,
//!    whatever its tag, owns record N of `values.dat`).
//! 5. **A registered per-line table is what `paths.dat` records**, so a reader
//!    that knows only the container resolves every step to the `(line,
//!    column)` it was recorded at (`register_path_with_line_lengths`;
//!    `internal-files.md` §"`paths.dat` Layout A"; `trace-events.md`
//!    §"Per-File Contiguous Integer Ranges").
//! 6. **The `TraceWriter` column family reaches the real implementation**: a
//!    caller holding the writer as `dyn TraceWriter` gets what the inherent
//!    methods give, not the trait's accept-and-ignore defaults (the forwarding
//!    overrides in `ctfs_writer.rs`).
//! 7. **A file interned after a step was addressed gets its own range**: the
//!    position space lays out a path whenever one is added, not only before
//!    its first lookup (`column_aware::PositionSpace`; `trace-events.md`
//!    §"Per-File Contiguous Integer Ranges").
//!
//! No mocks: every container is written to memory by the real writer and read
//! back through the real CTFS and trace readers.

use std::path::Path;

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_reader::split_stream_reader::read_trace_with_details;
use codetracer_trace_reader::step_stream_reader::StepStreamReader;
use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
use codetracer_trace_types::{Line, TraceLowLevelEvent, TypeKind, ValueRecord};
use codetracer_trace_writer::abstract_trace_writer::AbstractTraceWriter;
use codetracer_trace_writer::column_aware::{FileTable, PositionSpace};
use codetracer_trace_writer::ctfs_writer::{CtfsTraceWriter, INVALID_PATH_ID};
use codetracer_trace_writer::meta_dat::{
    FLAG_HAS_COLUMN_AWARE_STEPS, FLAG_SUPPORTS_COLUMN_BREAKPOINTS, FLAG_SUPPORTS_COLUMN_MOTIONS, meta_dat_has_column_aware_steps,
    meta_dat_supports_column_breakpoints, meta_dat_supports_column_motions, read_meta_dat_flags,
};
use codetracer_trace_writer::trace_writer::TraceWriter;
use codetracer_trace_writer::value_stream::ValueStreamEvent;

const P: &str = "/src/app.py";
const Q: &str = "/src/lib.py";
const R: &str = "/src/unread.py";

/// An in-memory writer opted into column-aware mode before the trace begins.
fn column_aware(program: &str) -> CtfsTraceWriter {
    let mut w = CtfsTraceWriter::new_in_memory(program, &[]);
    w.enable_column_aware_steps();
    TraceWriter::begin_writing_trace_events(&mut w, Path::new(program)).expect("begin");
    w
}

fn finish(mut w: CtfsTraceWriter) -> Vec<u8> {
    TraceWriter::finish_writing_trace_events(&mut w).expect("finish");
    w.take_container_bytes().expect("in-memory container")
}

fn open(bytes: &[u8]) -> CtfsReader {
    CtfsReader::from_bytes(bytes.to_vec()).expect("the container opens")
}

fn meta_dat(bytes: &[u8]) -> Vec<u8> {
    open(bytes).read_file("meta.dat").expect("meta.dat")
}

/// `(path id, line, column)` of every step, as the trace reader resolves it
/// from the container alone: its `paths.dat` tables and its `steps.dat`.
fn steps_read_back(bytes: &[u8]) -> Vec<(usize, i64, Option<u64>)> {
    let trace = read_trace_with_details(&mut open(bytes)).expect("the container reads back");
    let column_of = |event: usize| trace.details.step_columns.iter().find(|c| c.event_index == event).map(|c| c.column);
    trace
        .events
        .iter()
        .enumerate()
        .filter_map(|(i, e)| match e {
            TraceLowLevelEvent::Step(s) => Some((s.path_id.0, s.line.0, column_of(i))),
            _ => None,
        })
        .collect()
}

/// The variable-name ids each `values.dat` record carries, in record order.
fn value_names_per_record(bytes: &[u8]) -> Vec<Vec<u64>> {
    ValueStreamReader::open(&mut open(bytes))
        .expect("values.dat decodes")
        .expect("values.dat present")
        .read_all()
        .expect("read_all")
        .into_iter()
        .map(|record| {
            record
                .events
                .iter()
                .flat_map(|e| match e {
                    ValueStreamEvent::StepValues { values } => values.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                    _ => vec![],
                })
                .collect()
        })
        .collect()
}

#[test]
fn an_opt_in_after_begin_but_before_the_first_record_makes_the_whole_trace_column_aware() {
    let mut w = CtfsTraceWriter::new_in_memory("late_opt_in", &[]);
    TraceWriter::begin_writing_trace_events(&mut w, Path::new("late_opt_in")).expect("begin");
    w.enable_column_aware_steps();
    assert!(w.column_aware_steps_enabled(), "nothing is recorded yet, so the opt-in is honoured");
    assert!(!w.dropped_column_awareness());
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 4]).expect("registered");
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(P), Line(2), Some(Line(3)));
    w.register_column_step(1).expect("a column-aware trace takes a column move");
    let bytes = finish(w);

    assert!(meta_dat_has_column_aware_steps(&meta_dat(&bytes)), "meta.dat must declare bit 4");
    // `path_len, path, line_count, line_lengths` with the lengths zigzag-delta
    // encoded: 3 is zigzag 6, and 4 - 3 = 1 is zigzag 2.
    let mut layout_a = vec![P.len() as u8];
    layout_a.extend_from_slice(P.as_bytes());
    layout_a.extend_from_slice(&[2, 6, 2]);
    assert_eq!(
        open(&bytes).read_file("paths.dat").expect("paths.dat"),
        layout_a,
        "bit 4 describes every paths.dat record, so the first one must be Layout A"
    );
    assert_eq!(steps_read_back(&bytes), vec![(0, 2, Some(3)), (0, 2, Some(4))]);
}

#[test]
fn each_column_capability_bit_is_declared_and_read_back_on_its_own() {
    assert_eq!(FLAG_SUPPORTS_COLUMN_BREAKPOINTS, 1 << 6);
    assert_eq!(FLAG_SUPPORTS_COLUMN_MOTIONS, 1 << 7);
    for (name, breakpoints, motions) in [
        ("neither", false, false),
        ("breakpoints", true, false),
        ("motions", false, true),
        ("both", true, true),
    ] {
        let mut w = CtfsTraceWriter::new_in_memory(name, &[]);
        // A capability opt-in implies column-aware steps; only the trace with
        // neither capability asks for them itself.
        if breakpoints {
            w.enable_column_breakpoints_support();
        }
        if motions {
            w.enable_column_motions_support();
        }
        if !breakpoints && !motions {
            w.enable_column_aware_steps();
        }
        TraceWriter::begin_writing_trace_events(&mut w, Path::new(name)).expect("begin");
        AbstractTraceWriter::register_step(&mut w, Path::new(P), Line(1));
        let meta = meta_dat(&finish(w));

        let flags = read_meta_dat_flags(&meta).expect("meta.dat parses");
        assert_ne!(flags & FLAG_HAS_COLUMN_AWARE_STEPS, 0, "{name}: bit 4");
        assert_eq!(flags & FLAG_SUPPORTS_COLUMN_BREAKPOINTS != 0, breakpoints, "{name}: bit 6");
        assert_eq!(flags & FLAG_SUPPORTS_COLUMN_MOTIONS != 0, motions, "{name}: bit 7");
        assert_eq!(meta_dat_supports_column_breakpoints(&meta), breakpoints, "{name}: column breakpoints");
        assert_eq!(meta_dat_supports_column_motions(&meta), motions, "{name}: column motions");
    }
}

#[test]
fn a_different_table_refused_by_the_inherent_registration_fails_the_recording() {
    let mut w = column_aware("inherent_refusal");
    let id = CtfsTraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 4]);
    assert_ne!(id, INVALID_PATH_ID);
    assert_eq!(
        CtfsTraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 4]),
        id,
        "the same table again"
    );
    assert_eq!(
        CtfsTraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[]),
        id,
        "no table"
    );
    assert!(w.refusals().is_empty(), "{:?}", w.refusals());

    assert_eq!(
        CtfsTraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 5]),
        INVALID_PATH_ID,
        "a different table for an interned path is refused"
    );
    assert!(
        w.refusals().iter().any(|r| r.contains(P)),
        "the refusal is held, naming the path: {:?}",
        w.refusals()
    );
    let err = TraceWriter::finish_writing_trace_events(&mut w)
        .expect_err("the refusal must fail the recording")
        .to_string();
    assert!(err.contains(P), "{err}");
}

#[test]
fn a_column_step_owns_the_value_record_parallel_to_it() {
    let mut w = column_aware("column_step_values");
    let int = AbstractTraceWriter::ensure_type_id(&mut w, TypeKind::Int, "i64");
    let value = |i| ValueRecord::Int { i, type_id: int };
    let at_line = AbstractTraceWriter::ensure_variable_id(&mut w, "at_the_line");
    let at_column = AbstractTraceWriter::ensure_variable_id(&mut w, "at_the_column");
    let at_next_line = AbstractTraceWriter::ensure_variable_id(&mut w, "at_the_next_line");
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[10, 10]).expect("registered");
    AbstractTraceWriter::register_step(&mut w, Path::new(P), Line(1)); // exec record 0
    AbstractTraceWriter::register_full_value(&mut w, at_line, value(1));
    w.register_column_step(4).expect("a column move"); // exec record 1
    AbstractTraceWriter::register_full_value(&mut w, at_column, value(2));
    AbstractTraceWriter::register_step(&mut w, Path::new(P), Line(2)); // exec record 2
    AbstractTraceWriter::register_full_value(&mut w, at_next_line, value(3));
    let bytes = finish(w);

    assert_eq!(steps_read_back(&bytes), vec![(0, 1, Some(1)), (0, 1, Some(5)), (0, 2, Some(1))]);
    let exec_records = StepStreamReader::open(&mut open(&bytes))
        .expect("steps.dat decodes")
        .expect("steps.dat present")
        .count();
    let names = value_names_per_record(&bytes);
    assert_eq!(names.len() as u64, exec_records, "one values.dat record per steps.dat record");
    assert_eq!(
        names,
        vec![vec![at_line.0 as u64], vec![at_column.0 as u64], vec![at_next_line.0 as u64]],
        "value record N holds the values registered at exec record N, the column move's included"
    );
}

#[test]
fn every_registered_table_reaches_paths_dat_and_a_reader_resolves_steps_by_it() {
    let mut w = column_aware("tables_reach_paths_dat");
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 4]).expect("P");
    // A table whose lines hold nothing gives its first line a position.
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(Q), &[0]).expect("Q");
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(P), Line(2), Some(Line(4)));
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(Q), Line(1), Some(Line(1)));
    // First mentioned by a step, so it has the conventional table.
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(R), Line(5), Some(Line(9)));
    let bytes = finish(w);

    let tables = InterningTablesReader::open(&mut open(&bytes))
        .expect("the interning tables decode")
        .expect("the interning tables are present");
    let recorded: Vec<_> = (0..3).map(|id| tables.path_file_table(id).expect("a Layout A record")).collect();
    assert_eq!(
        recorded,
        vec![
            Some(FileTable::Lines(vec![3, 4])),
            Some(FileTable::Lines(vec![1])),
            Some(FileTable::Conventional)
        ]
    );
    assert_eq!(
        steps_read_back(&bytes),
        vec![(0, 2, Some(4)), (1, 1, Some(1)), (2, 5, Some(9))],
        "a reader resolves each step through the tables paths.dat records"
    );
}

#[test]
fn the_trait_column_family_reaches_the_real_implementation() {
    type OptIn = fn(&mut dyn TraceWriter);
    let cases: [(&str, OptIn, bool, bool); 3] = [
        ("columns", |w| TraceWriter::enable_column_aware_steps(w), false, false),
        ("breakpoints", |w| TraceWriter::enable_column_breakpoints_support(w), true, false),
        ("motions", |w| TraceWriter::enable_column_motions_support(w), false, true),
    ];
    for (name, opt_in, breakpoints, motions) in cases {
        let mut writer = CtfsTraceWriter::new_in_memory(name, &[]);
        {
            let w: &mut dyn TraceWriter = &mut writer;
            opt_in(w);
            TraceWriter::begin_writing_trace_events(w, Path::new(name)).expect("begin");
            TraceWriter::register_path_with_line_lengths(w, Path::new(P), &[3, 4]).expect("registered");
            TraceWriter::register_step_with_column(w, Path::new(P), Line(1), Some(Line(2)));
            TraceWriter::write_delta_column(w, 1);
            TraceWriter::register_step_with_column(w, Path::new(P), Line(2), Some(Line(4)));
            TraceWriter::finish_writing_trace_events(w).expect("finish");
        }
        assert!(writer.column_aware_steps_enabled(), "{name}: the opt-in must reach the writer");
        assert!(!writer.dropped_column_awareness(), "{name}");
        let bytes = writer.take_container_bytes().expect("in-memory container");
        let meta = meta_dat(&bytes);
        assert!(meta_dat_has_column_aware_steps(&meta), "{name}: bit 4");
        assert_eq!(meta_dat_supports_column_breakpoints(&meta), breakpoints, "{name}: bit 6");
        assert_eq!(meta_dat_supports_column_motions(&meta), motions, "{name}: bit 7");
        assert_eq!(
            steps_read_back(&bytes),
            vec![(0, 1, Some(2)), (0, 1, Some(3)), (0, 2, Some(4))],
            "{name}: every column must survive"
        );
    }
}

#[test]
fn a_file_interned_after_a_step_is_addressed_in_its_own_range() {
    let mut w = column_aware("file_after_a_step");
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(P), &[3, 4]).expect("P");
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(P), Line(2), Some(Line(2)));
    TraceWriter::register_path_with_line_lengths(&mut w, Path::new(Q), &[5, 6]).expect("Q");
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(Q), Line(2), Some(Line(4)));
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(R), Line(3), Some(Line(7)));
    AbstractTraceWriter::register_step_with_column(&mut w, Path::new(P), Line(1), Some(Line(3)));
    let bytes = finish(w);
    assert_eq!(
        steps_read_back(&bytes),
        vec![(0, 2, Some(2)), (1, 2, Some(4)), (2, 3, Some(7)), (0, 1, Some(3))],
        "a file interned after the trace's first step is still laid out after the files before it"
    );
}

#[test]
fn a_position_space_lays_out_a_path_pushed_after_a_lookup() {
    let mut space = PositionSpace::new(true);
    assert_eq!(space.push_path(&[3, 4]), 0);
    assert_eq!(space.position_of(0, 2), 3);
    assert_eq!(space.push_path(&[5, 6]), 1);
    assert_eq!(space.position_of(1, 1), 7, "the second file starts where the first ends");
    assert_eq!(space.resolve(7), Some((1, 1, Some(1))));
    assert_eq!(space.resolve(15), Some((1, 2, Some(4))));
    assert_eq!(space.resolve(6), Some((0, 2, Some(4))), "the first file keeps its range");
}
