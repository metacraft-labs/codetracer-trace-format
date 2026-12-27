//! A recording written through `trace_writer_*` reads back through
//! `ct_reader_*` as it was recorded: the interning tables, the step a value,
//! an event or a thread switch belongs to, the calls with their arguments,
//! returns and children, and every step's location.
//!
//! No mocks: both sides are the exported entry points, driven exactly as a C
//! host drives them, over a container written in memory.

use std::ptr::null_mut;

use codetracer_trace_types::{TypeId, ValueRecord};
use serde_json::json;

use crate::reader::*;
use crate::test_support::*;
use crate::writer::*;

/// A reader over container bytes, closed when dropped.
pub(crate) struct Reader(pub(crate) *mut TraceReader);

type NameFn = unsafe extern "C" fn(*mut TraceReader, u64, *mut usize) -> *mut u8;

impl Reader {
    pub(crate) fn new(container: &[u8]) -> Self {
        let h = unsafe { ct_reader_open_bytes(container.as_ptr(), container.len()) };
        assert!(!h.is_null(), "ct_reader_open_bytes: {}", last_error());
        Reader(h)
    }

    /// A name-returning accessor: the name, or the error it reported.
    pub(crate) fn name(&self, get: NameFn, id: u64) -> Result<String, String> {
        crate::trace_writer_clear_last_error();
        let mut len = 0usize;
        let p = unsafe { get(self.0, id, &mut len) };
        if p.is_null() {
            return Err(last_error());
        }
        Ok(String::from_utf8(take_buffer(p, len)).unwrap())
    }

    /// A JSON accessor's document, parsed.
    pub(crate) fn json(&self, get: NameFn, n: u64) -> serde_json::Value {
        let mut len = 0usize;
        let p = unsafe { get(self.0, n, &mut len) };
        take_json(p, len)
    }

    /// `ct_reader_step_locations_with_columns` over `[start, start + count)`:
    /// how many it filled, and those `(path, line, column)`s.
    pub(crate) fn locations(&self, start: u64, count: u64) -> (u64, Vec<(u64, u64, u64)>) {
        let n = count as usize;
        let (mut paths, mut lines, mut columns) = (vec![u64::MAX; n], vec![u64::MAX; n], vec![u64::MAX; n]);
        let filled =
            unsafe { ct_reader_step_locations_with_columns(self.0, start, count, paths.as_mut_ptr(), lines.as_mut_ptr(), columns.as_mut_ptr()) };
        assert_ne!(filled, u64::MAX, "{}", last_error());
        let rows = (0..filled as usize).map(|i| (paths[i], lines[i], columns[i])).collect();
        (filled, rows)
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        unsafe { ct_reader_close(self.0) };
    }
}

pub(crate) fn int(i: i64, type_id: u64) -> Vec<u8> {
    cbor(&ValueRecord::Int {
        i,
        type_id: TypeId(type_id as usize),
    })
}

fn raw(r: &str, type_id: u64) -> Vec<u8> {
    cbor(&ValueRecord::Raw {
        r: r.into(),
        type_id: TypeId(type_id as usize),
    })
}

/// The ids a recording registered, to check the reader against.
struct Recorded {
    int_t: u64,
    str_t: u64,
    helper: u64,
    x: u64,
    s: u64,
    arg: u64,
    after: u64,
}

const MAIN: &str = "/src/main.py";
/// `EventLogKind::Read`.
const READ: i32 = 3;
/// `TypeKind::Int` and `TypeKind::String`.
const INT_KIND: i32 = 7;
const STRING_KIND: i32 = 9;

/// A line-only recording with two calls of `helper`, values, an I/O event, a
/// thread switch and a value registered after the last step.
///
/// Exec records: 0 line 1 (`<toplevel>`), 1 line 10 and 2 line 12 (the
/// first `helper`), 3 the thread switch, 4 line 2, 5 line 11 (the second
/// `helper`).
fn record() -> (Vec<u8>, Recorded) {
    let program = c("prog.py");
    let h = unsafe { trace_writer_new(program.as_ptr(), BINARY) };
    assert!(!h.is_null(), "{}", last_error());
    let main = c(MAIN);
    let workdir = c("/work/dir");
    let args: [&[u8]; 2] = [b"one", b"two"];
    let (arg_ptrs, arg_lens): (Vec<*const u8>, Vec<usize>) = args.iter().map(|a| (a.as_ptr(), a.len())).unzip();
    let id = c("0190d6b2-3c4e-7a1b-bc2d-0123456789ab");
    let (x, s, arg, after) = (c("x"), c("s"), c("arg"), c("after"));
    unsafe {
        trace_writer_set_workdir(h, workdir.as_ptr());
        trace_writer_set_args(h, arg_ptrs.as_ptr(), arg_lens.as_ptr(), args.len());
        assert_eq!(trace_writer_set_recording_id(h, id.as_ptr()), 0, "{}", last_error());
        assert_eq!(trace_writer_begin_in_memory(h), 0, "{}", last_error());
        assert_eq!(trace_writer_next_step_index(h), 0, "nothing recorded yet");
        assert_eq!(trace_writer_register_path(h, main.as_ptr()), 0);

        trace_writer_start(h, main.as_ptr(), 1);
        assert_eq!(trace_writer_next_step_index(h), 1, "the buffered entry step is index 0");
        let int_t = trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr());
        let str_t = trace_writer_ensure_type_id(h, STRING_KIND, c("str").as_ptr());
        assert_ne!(str_t, int_t);
        trace_writer_register_variable_int_by_type_id(h, x.as_ptr(), 300, int_t);
        trace_writer_register_variable_raw_by_type_id(h, s.as_ptr(), c("'hi'").as_ptr(), str_t);
        let helper = trace_writer_ensure_function_id(h, c("helper").as_ptr(), main.as_ptr(), 10);
        let seven = int(7, int_t as u64);
        trace_writer_register_call_arg(h, arg.as_ptr(), seven.as_ptr(), seven.len());
        trace_writer_register_call(h, helper);
        trace_writer_register_step(h, main.as_ptr(), 10);
        trace_writer_register_step(h, main.as_ptr(), 12);
        let (meta, content) = (c("fd=0"), c("input"));
        trace_writer_register_special_event(h, READ, meta.as_ptr(), content.as_ptr());
        trace_writer_register_thread_switch(h, 4);
        trace_writer_register_return_int_by_type_id(h, 9, int_t);
        trace_writer_register_step(h, main.as_ptr(), 2);
        trace_writer_register_call(h, helper);
        trace_writer_register_step(h, main.as_ptr(), 11);
        assert_eq!(trace_writer_next_step_index(h), 6);
        trace_writer_register_return(h);
        trace_writer_register_variable_int_by_type_id(h, after.as_ptr(), 1, int_t);
        let ids = Recorded {
            int_t: int_t as u64,
            str_t: str_t as u64,
            helper: helper as u64,
            x: trace_writer_register_variable_name(h, x.as_ptr()),
            s: trace_writer_register_variable_name(h, s.as_ptr()),
            arg: trace_writer_register_variable_name(h, arg.as_ptr()),
            after: trace_writer_register_variable_name(h, after.as_ptr()),
        };
        (close_to_bytes(h), ids)
    }
}

/// The interning tables answer what was registered, and an id past the end
/// of a table is out of range, not an internal error.
#[test]
fn the_interning_tables_read_back_by_id() {
    let (container, ids) = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_path_count(r.0) }, 1);
    assert_eq!(unsafe { ct_reader_function_count(r.0) }, 2);
    assert_eq!(unsafe { ct_reader_type_count(r.0) }, 2);
    assert_eq!(unsafe { ct_reader_varname_count(r.0) }, 4);
    assert_eq!(r.name(ct_reader_path, 0).unwrap(), MAIN);
    assert_eq!(r.name(ct_reader_function, 0).unwrap(), "<toplevel>");
    assert_eq!(r.name(ct_reader_function, ids.helper).unwrap(), "helper");
    assert_eq!(r.name(ct_reader_type_name, ids.int_t).unwrap(), "int");
    assert_eq!(r.name(ct_reader_type_name, ids.str_t).unwrap(), "str");
    for (id, want) in [(ids.x, "x"), (ids.s, "s"), (ids.arg, "arg"), (ids.after, "after")] {
        assert_eq!(r.name(ct_reader_varname, id).unwrap(), want);
    }
    let tables: [(&str, u64, NameFn); 4] = [
        ("path", unsafe { ct_reader_path_count(r.0) }, ct_reader_path),
        ("function", unsafe { ct_reader_function_count(r.0) }, ct_reader_function),
        ("type", unsafe { ct_reader_type_count(r.0) }, ct_reader_type_name),
        ("varname", unsafe { ct_reader_varname_count(r.0) }, ct_reader_varname),
    ];
    for (what, count, get) in tables {
        assert!(r.name(get, count - 1).is_ok(), "the last {what} reads");
        let err = r.name(get, count).expect_err(what);
        assert!(err.contains("out of range") && !err.contains("internal error"), "{what} {count}: {err}");
    }
}

/// meta.dat carries the program, the working directory and the arguments set
/// before the writer began, and the recording id it was given.
#[test]
fn the_identity_set_before_begin_is_recorded() {
    let (container, _) = record();
    let r = Reader::new(&container);
    let text = |get: unsafe extern "C" fn(*mut TraceReader, *mut usize) -> *mut u8| {
        let mut len = 0usize;
        let p = unsafe { get(r.0, &mut len) };
        String::from_utf8(take_buffer(p, len)).unwrap()
    };
    assert_eq!(text(ct_reader_program), "prog.py");
    assert_eq!(text(ct_reader_workdir), "/work/dir");
    let meta = meta_dat(&container);
    assert_eq!(meta.args, ["one", "two"]);
    assert_eq!(meta.recording_id, "0190d6b2-3c4e-7a1b-bc2d-0123456789ab");
}

/// Every exec record's location, steps by line and the thread switch at the
/// line of the step before it; a range longer than the stream fills what
/// exists and says how many.
#[test]
fn every_step_reads_back_at_its_line() {
    let (container, _) = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_step_count(r.0) }, 6);
    assert_eq!(unsafe { ct_reader_logical_step_count(r.0) }, 5, "the thread switch is not a step");
    let lines = [1u64, 10, 12, 12, 2, 11];
    let (filled, rows) = r.locations(0, 100);
    assert_eq!(filled, 6);
    assert_eq!(
        rows,
        lines.iter().map(|&l| (0, l, 0)).collect::<Vec<_>>(),
        "a line-only trace has no columns"
    );
    let (mut paths, mut ls) = (vec![u64::MAX; 8], vec![u64::MAX; 8]);
    assert_eq!(unsafe { ct_reader_step_locations(r.0, 2, 8, paths.as_mut_ptr(), ls.as_mut_ptr()) }, 4);
    assert_eq!(&ls[..4], &lines[2..]);
    assert_eq!(unsafe { ct_reader_step_locations(r.0, 0, 0, paths.as_mut_ptr(), ls.as_mut_ptr()) }, 0);
    for (n, &line) in lines.iter().enumerate() {
        let (mut path, mut l) = (u64::MAX, u64::MAX);
        assert_eq!(
            unsafe { ct_reader_step_location(r.0, n as u64, &mut path, &mut l) },
            0,
            "{}",
            last_error()
        );
        assert_eq!((path, l), (0, line), "step {n}");
    }
    let mut glis = vec![u64::MAX; 6];
    assert_eq!(unsafe { ct_reader_step_global_line_indices(r.0, 0, 6, glis.as_mut_ptr()) }, 6);
    assert_eq!(glis, lines.iter().map(|l| l - 1).collect::<Vec<_>>(), "file 0's line L is position L - 1");
}

/// The exec records are written in the order the host made them: a thread
/// switch after a buffered step follows that step.
#[test]
fn a_thread_switch_follows_the_step_buffered_before_it() {
    let (container, _) = record();
    let r = Reader::new(&container);
    let kinds: Vec<serde_json::Value> = (0..6).map(|n| r.json(ct_reader_step, n)["kind"].clone()).collect();
    for (n, kind) in kinds.iter().enumerate().filter(|&(n, _)| n != 3) {
        assert!(kind == "absolute_step" || kind == "delta_step", "record {n} is a step: {kind}");
    }
    assert_eq!(r.json(ct_reader_step, 3), json!({"kind": "thread_switch", "thread_id": 4}));
}

/// Values land in the step they were registered for, with the type id they
/// were encoded with; a value registered after the last step joins it.
#[test]
fn values_read_back_in_their_step_with_their_type_id() {
    let (container, ids) = record();
    let r = Reader::new(&container);
    let x = int(300, ids.int_t);
    let s = raw("'hi'", ids.str_t);
    assert_eq!(
        r.json(ct_reader_values, 0),
        json!([
            {"varname_id": ids.x, "type_id": ids.int_t, "data": x},
            {"varname_id": ids.s, "type_id": ids.str_t, "data": s},
        ])
    );
    assert_eq!(unsafe { ct_reader_step_value_count(r.0, 0) }, 2);
    let (mut name, mut tid, mut data, mut len) = (0u64, 0u64, null_mut(), 0usize);
    assert_eq!(unsafe { ct_reader_step_value(r.0, 0, 1, &mut name, &mut tid, &mut data, &mut len) }, 0);
    assert_eq!((name, tid, take_buffer(data, len)), (ids.s, ids.str_t, s));
    assert_eq!(r.json(ct_reader_values, 1), json!([]));
    let after = int(1, ids.int_t);
    assert_eq!(
        r.json(ct_reader_values, 5),
        json!([{"varname_id": ids.after, "type_id": ids.int_t, "data": after}])
    );
}

/// The calls: `<toplevel>` with the two `helper` calls as children, the
/// first with its argument and return value and the second with neither,
/// each spanning the steps recorded inside it.
#[test]
fn calls_read_back_with_their_arguments_returns_and_steps() {
    let (container, ids) = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_call_count(r.0) }, 3);
    let first = r.json(ct_reader_call, 1);
    assert_eq!(first["function_id"], ids.helper);
    assert_eq!(first["parent_call_key"], 0);
    assert_eq!(first["depth"], 1);
    assert_eq!((&first["entry_step"], &first["exit_step"]), (&json!(1), &json!(3)));
    assert_eq!(first["args"], json!([{"varname_id": ids.arg, "value": int(7, ids.int_t)}]));
    assert_eq!(first["return_value"], json!(int(9, ids.int_t)));
    let second = r.json(ct_reader_call, 2);
    assert_eq!((&second["entry_step"], &second["exit_step"]), (&json!(5), &json!(5)));
    assert_eq!(second["args"], json!([]), "the first call's argument was consumed by it");

    let fields = |key: u64| {
        let (mut f, mut parent, mut entry, mut exit, mut depth, mut children) = (0u64, 0i64, 0u64, 0u64, 0u32, 0u64);
        let rc = unsafe { ct_reader_call_fields(r.0, key, &mut f, &mut parent, &mut entry, &mut exit, &mut depth, &mut children) };
        assert_eq!(rc, 0, "{}", last_error());
        (f, parent, entry, exit, depth, children)
    };
    assert_eq!(fields(1), (ids.helper, 0, 1, 3, 1, 0));
    let (_, _, _, _, depth, children) = fields(0);
    assert_eq!((depth, children), (0, 2));
    let kids: Vec<u64> = (0..3).map(|i| unsafe { ct_reader_call_child(r.0, 0, i) }).collect();
    assert_eq!(kids, [1, 2, u64::MAX]);
    assert_eq!(unsafe { ct_reader_call_arg_count(r.0, 1) }, 1);
    let (mut name, mut data, mut len) = (0u64, null_mut(), 0usize);
    assert_eq!(unsafe { ct_reader_call_arg(r.0, 1, 0, &mut name, &mut data, &mut len) }, 0);
    assert_eq!((name, take_buffer(data, len)), (ids.arg, int(7, ids.int_t)));
}

/// The innermost call enclosing a step, at the first and the last step of a
/// call as well as inside it.
#[test]
fn the_call_for_a_step_is_the_innermost_one_enclosing_it() {
    let (container, ids) = record();
    let r = Reader::new(&container);
    for (step, function, entry) in [
        (0, 0, 0),
        (1, ids.helper, 1),
        (2, ids.helper, 1),
        (3, ids.helper, 1),
        (4, 0, 0),
        (5, ids.helper, 5),
    ] {
        let call = r.json(ct_reader_call_for_step, step);
        assert_eq!(
            (&call["function_id"], &call["entry_step"]),
            (&json!(function), &json!(entry)),
            "step {step}"
        );
    }
}

/// An I/O event belongs to the step buffered when it was registered, and
/// keeps its kind, metadata and content.
#[test]
fn an_event_belongs_to_the_step_buffered_when_it_was_registered() {
    let (container, _) = record();
    let r = Reader::new(&container);
    assert_eq!(unsafe { ct_reader_event_count(r.0) }, 1);
    let (mut kind, mut step, mut data, mut len) = (0u8, 0u64, null_mut(), 0usize);
    assert_eq!(unsafe { ct_reader_event_fields(r.0, 0, &mut kind, &mut step, &mut data, &mut len) }, 0);
    assert_eq!((kind, step, take_buffer(data, len)), (READ as u8, 2, b"input".to_vec()));
    assert_eq!(unsafe { ct_reader_event_metadata(r.0, 0, &mut data, &mut len) }, 0);
    assert_eq!(take_buffer(data, len), b"fd=0");
    assert_eq!(r.json(ct_reader_event, 0), json!({"kind": "Read", "step_id": 2, "data": b"input"}));
}

/// In a line-only trace every file is given `DEFAULT_LINES_PER_FILE`
/// (100 000) addresses. A step at line 100 001 of the last file has an
/// address past the trace's address space: its location is refused, naming
/// the address, rather than resolved to a line of that file.
#[test]
fn a_position_past_the_address_space_is_not_resolved() {
    let h = in_memory_writer("prog.py");
    let main = c(MAIN);
    unsafe {
        trace_writer_start(h, main.as_ptr(), 1);
        trace_writer_register_step(h, main.as_ptr(), 100_000);
        trace_writer_register_step(h, main.as_ptr(), 100_001);
    }
    let container = close_to_bytes(h);
    let r = Reader::new(&container);
    let (mut path, mut line) = (u64::MAX, u64::MAX);
    assert_eq!(unsafe { ct_reader_step_location(r.0, 1, &mut path, &mut line) }, 0, "{}", last_error());
    assert_eq!((path, line), (0, 100_000), "the last line of the file's range");
    assert_ne!(unsafe { ct_reader_step_location(r.0, 2, &mut path, &mut line) }, 0);
    let err = last_error();
    assert!(
        err.contains("global_position_index 100000 is outside this trace's address space"),
        "{err}"
    );
    let (mut paths, mut lines) = ([0u64; 3], [0u64; 3]);
    assert_eq!(
        unsafe { ct_reader_step_locations(r.0, 0, 3, paths.as_mut_ptr(), lines.as_mut_ptr()) },
        u64::MAX
    );
}
