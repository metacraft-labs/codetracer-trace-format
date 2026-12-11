//! Every string the Nim adapter hands out is UTF-8, and bytes that are not
//! are an error: never replaced, never handed out as text.
//!
//! `meta.dat`'s program, workdir, arguments and recorder_id are UTF-8
//! (`internal-files.md` §"Metadata (meta.dat)"), and so are the names in the
//! interning tables (§"Interning Tables"). The C ABI answers raw bytes, so the
//! adapter checks them: `MetaDatReader::parse` refuses a blob with a field
//! that is not UTF-8, naming the field; `NimTraceReaderHandle` refuses at open
//! a trace whose program or workdir is not UTF-8; and a name lookup that meets
//! bytes that are not UTF-8 returns `Err`.
//!
//! The Nim `meta.dat` parser refuses most such bytes itself, but its check
//! accepts an encoded surrogate (`ED A0 80`). That is the sequence the
//! `meta.dat` tests use to reach the adapter's own check, the one that names
//! the field. The interning tables are not checked on the Nim side, so those
//! tests try every sequence.
//!
//! The containers are real. The Nim writer records a trace with ASCII names of
//! a known length, then the single occurrence of a name in the image is
//! overwritten with bytes of the same length that are not UTF-8. `meta.dat`
//! and the interning tables are stored in the container as they were written,
//! so the overwrite lands on the field it targets.
//!
//! Every check on a string that may not be UTF-8 is made on its bytes or on
//! the `Result`; a value that should have been refused is never printed.
//!
//! No mocks: the real Nim writer and reader through their C ABI.

use std::error::Error;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use codetracer_trace_types::{Line, TypeKind};
use codetracer_trace_writer_nim::{MetaDatReader, NimTraceReaderHandle, NimTraceWriter, TraceEventsFileFormat};

/// The Nim runtime is not thread-safe, so the tests in this binary take turns.
static NIM_TEST_LOCK: Mutex<()> = Mutex::new(());

fn nim_lock() -> MutexGuard<'static, ()> {
    NIM_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Standard byte sequences that are not UTF-8, each with whether it goes at
/// the end of the name it is written into (otherwise after the first four
/// bytes).
const NOT_UTF8: [(&str, &[u8], bool); 5] = [
    ("a lone continuation byte", &[0x80], false),
    ("an overlong encoding", &[0xC0, 0xAF], false),
    ("an encoded surrogate", &[0xED, 0xA0, 0x80], false),
    ("a truncated four-byte sequence", &[0xF0, 0x9F, 0x98], true),
    ("a lone lead byte as the last byte", &[0xF0], true),
];

/// U+D800 encoded as if it were a scalar value: not UTF-8, yet accepted by the
/// Nim `meta.dat` parser's own check, so it reaches the adapter's.
const SURROGATE: &[u8] = &[0xED, 0xA0, 0x80];

/// `name`'s bytes with `bad` written over them, at the end when `last` and
/// after the first four bytes otherwise. As long as `name`, and not UTF-8.
fn spoiled(name: &str, bad: &[u8], last: bool) -> Vec<u8> {
    let mut bytes = name.as_bytes().to_vec();
    assert!(bytes.len() >= 4 + bad.len(), "{name} is too short to overwrite");
    let at = if last { bytes.len() - bad.len() } else { 4 };
    bytes[at..at + bad.len()].copy_from_slice(bad);
    assert!(std::str::from_utf8(&bytes).is_err(), "overwriting {name} left it UTF-8");
    bytes
}

/// The error in `result`, as text. A value that should have been refused is
/// not printed: it may hold bytes that are not UTF-8.
fn refused<T>(result: Result<T, Box<dyn Error>>, what: &str) -> String {
    match result {
        Ok(_) => panic!("{what} was accepted"),
        Err(e) => e.to_string(),
    }
}

// ---------------------------------------------------------------------------
// MetaDatReader, over hand-built meta.dat blobs
// ---------------------------------------------------------------------------

/// A version 7 `meta.dat` with no flags, laid out as `internal-files.md`
/// §"Metadata (meta.dat)" gives it.
fn meta_dat(program: &[u8], args: &[&[u8]], workdir: &[u8], recorder_id: &[u8]) -> Vec<u8> {
    let mut out = b"CTMD".to_vec();
    out.extend_from_slice(&7u16.to_le_bytes()); // version
    out.extend_from_slice(&0u16.to_le_bytes()); // flags
    out.extend_from_slice(&0u32.to_le_bytes()); // flags_ext
    push_str(&mut out, b"01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb"); // recording_id
    push_str(&mut out, program);
    push_varint(&mut out, args.len()); // args_count
    for arg in args {
        push_str(&mut out, arg);
    }
    push_str(&mut out, workdir);
    push_str(&mut out, recorder_id);
    out
}

/// An unsigned LEB128 varint.
fn push_varint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push((n & 0x7f) as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// A string as `meta.dat` stores it: its length as a varint, then its bytes.
fn push_str(out: &mut Vec<u8>, s: &[u8]) {
    push_varint(out, s.len());
    out.extend_from_slice(s);
}

fn meta_dat_refusal(blob: &[u8]) -> String {
    refused(MetaDatReader::parse(blob), "a meta.dat with a field that is not UTF-8")
}

#[test]
fn a_meta_dat_whose_program_is_not_utf8_is_refused_naming_the_program() {
    let _guard = nim_lock();
    let program = spoiled("/bin/probe", SURROGATE, false);
    let err = meta_dat_refusal(&meta_dat(&program, &[b"-v".as_slice()], b"/work", b"recorder"));
    assert!(err.contains("meta.dat: program not UTF-8"), "{err}");
}

#[test]
fn a_meta_dat_whose_workdir_is_not_utf8_is_refused_naming_the_workdir() {
    let _guard = nim_lock();
    let workdir = spoiled("/home/probe", SURROGATE, false);
    let err = meta_dat_refusal(&meta_dat(b"/bin/prog", &[b"-v".as_slice()], &workdir, b"recorder"));
    assert!(err.contains("meta.dat: workdir not UTF-8"), "{err}");
}

#[test]
fn a_meta_dat_with_an_argument_that_is_not_utf8_is_refused_naming_the_argument() {
    let _guard = nim_lock();
    let arg = spoiled("--probe=1", SURROGATE, false);
    let err = meta_dat_refusal(&meta_dat(b"/bin/prog", &[b"-v".as_slice(), arg.as_slice()], b"/work", b"recorder"));
    assert!(err.contains("meta.dat: arg 1 not UTF-8"), "{err}");
}

#[test]
fn a_meta_dat_whose_recorder_id_is_not_utf8_is_refused_naming_the_recorder_id() {
    let _guard = nim_lock();
    let recorder_id = spoiled("probe-recorder", SURROGATE, false);
    let err = meta_dat_refusal(&meta_dat(b"/bin/prog", &[b"-v".as_slice()], b"/work", &recorder_id));
    assert!(err.contains("meta.dat: recorder_id not UTF-8"), "{err}");
}

#[test]
fn every_standard_sequence_that_is_not_utf8_is_refused_in_a_meta_dat() {
    let _guard = nim_lock();
    for (what, bad, last) in NOT_UTF8 {
        let program = spoiled("/bin/probe", bad, last);
        let err = meta_dat_refusal(&meta_dat(&program, &[], b"/work", b"recorder"));
        // Every refusal but the surrogate's is the Nim parser's, which names
        // the byte position rather than the field.
        assert!(err.contains("not UTF-8"), "{what}: {err}");
    }
}

#[test]
fn an_empty_program_workdir_and_argument_read_back_empty() {
    let _guard = nim_lock();
    let reader = MetaDatReader::parse(&meta_dat(b"", &[b"".as_slice()], b"", b"recorder")).expect("a meta.dat with empty strings parses");
    assert_eq!(reader.program(), "");
    assert_eq!(reader.workdir(), "");
    assert_eq!(reader.args_count(), 1);
    assert_eq!(reader.arg(0), Some(""), "an empty argument is present, not missing");
    assert_eq!(reader.arg(1), None, "out of range");
}

#[test]
fn multi_byte_utf8_reads_back_unchanged_from_every_meta_dat_getter() {
    let _guard = nim_lock();
    let (program, workdir, recorder_id) = ("/bin/prøgram-😀", "/home/wörk/目录", "récorder-ид");
    let args = ["ärg-ü", "🦀", "-x"];
    let reader = MetaDatReader::parse(&meta_dat(
        program.as_bytes(),
        &args.map(str::as_bytes),
        workdir.as_bytes(),
        recorder_id.as_bytes(),
    ))
    .expect("a meta.dat in multi-byte UTF-8 parses");
    assert_eq!(reader.program(), program);
    assert_eq!(reader.workdir(), workdir);
    assert_eq!(reader.recorder_id(), recorder_id);
    assert_eq!(reader.args_count(), args.len());
    for (i, arg) in args.iter().enumerate() {
        assert_eq!(reader.arg(i), Some(*arg), "argument {i}");
    }
    assert_eq!(reader.arg(args.len()), None, "out of range");
}

// ---------------------------------------------------------------------------
// NimTraceReaderHandle, over containers the Nim writer recorded
// ---------------------------------------------------------------------------

/// The strings one recording carries.
struct Names {
    program: &'static str,
    workdir: &'static str,
    path: &'static str,
    function: &'static str,
    type_name: &'static str,
    varname: &'static str,
}

/// ASCII names, each distinct enough to occur once in a container.
const ASCII: Names = Names {
    program: "utf8-probe-program",
    workdir: "/home/utf8-probe-workdir",
    path: "/src/utf8-probe-path.py",
    function: "utf8_probe_function",
    type_name: "Utf8ProbeType",
    varname: "utf8_probe_varname",
};

/// Names in multi-byte UTF-8, two- to four-byte sequences among them.
const MULTI_BYTE: Names = Names {
    program: "prøgram-😀",
    workdir: "/home/wörk/目录",
    path: "/src/ünïcødé/路径😀.py",
    function: "函数_ƒ_😀",
    type_name: "Тип<λ>",
    varname: "변수_π",
};

/// A finished container and the ids its names were interned under.
struct Recorded {
    image: Vec<u8>,
    path: u64,
    function: u64,
    type_name: u64,
    varname: u64,
}

const SRC: &str = "/src/app.py";

fn src() -> &'static Path {
    Path::new(SRC)
}

/// Records a trace in memory carrying `names`.
fn record(names: &Names) -> Recorded {
    let mut w = NimTraceWriter::new(names.program, &[], TraceEventsFileFormat::Ctfs);
    w.begin_in_memory().expect("begin_in_memory");
    w.set_workdir(Path::new(names.workdir));
    w.start(src(), Line(1));
    let path = w.ensure_path_id(Path::new(names.path)).0 as u64;
    let function = w.ensure_function_id(names.function, src(), Line(10)).0 as u64;
    let type_name = w.ensure_type_id(TypeKind::Int, names.type_name).0 as u64;
    let varname = w.ensure_variable_id(names.varname).0 as u64;
    w.register_step(src(), Line(2));
    w.close().expect("close");
    assert_eq!(w.discarded_record_total(), 0, "{:?}", w.discarded_record_counts());
    let image = w.container_bytes().expect("an in-memory writer has its container after close");
    Recorded {
        image,
        path,
        function,
        type_name,
        varname,
    }
}

/// `image` with the single occurrence of `name` overwritten by `with`, which
/// is as long.
fn overwritten(image: &[u8], name: &str, with: &[u8]) -> Vec<u8> {
    let needle = name.as_bytes();
    assert_eq!(needle.len(), with.len(), "an overwrite keeps the length");
    let at: Vec<usize> = image
        .windows(needle.len())
        .enumerate()
        .filter(|(_, window)| *window == needle)
        .map(|(i, _)| i)
        .collect();
    assert_eq!(at.len(), 1, "{name} occurs once in the container, found at {at:?}");
    let mut out = image.to_vec();
    out[at[0]..at[0] + needle.len()].copy_from_slice(with);
    out
}

/// One of the four interned names a reader looks up by id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Name {
    Path,
    Function,
    TypeName,
    Varname,
}

impl Name {
    const ALL: [Name; 4] = [Name::Path, Name::Function, Name::TypeName, Name::Varname];

    fn of(self, names: &Names) -> &'static str {
        match self {
            Name::Path => names.path,
            Name::Function => names.function,
            Name::TypeName => names.type_name,
            Name::Varname => names.varname,
        }
    }

    fn look_up(self, reader: &NimTraceReaderHandle, ids: &Recorded) -> Result<String, Box<dyn Error>> {
        match self {
            Name::Path => reader.path(ids.path),
            Name::Function => reader.function(ids.function),
            Name::TypeName => reader.type_name(ids.type_name),
            Name::Varname => reader.varname(ids.varname),
        }
    }
}

/// With `name` overwritten by each sequence that is not UTF-8 in turn, the
/// trace still opens, the lookup of `name` is an error saying so, and the
/// other three names still read back.
fn check_lookup_is_refused(name: Name) {
    let _guard = nim_lock();
    let recorded = record(&ASCII);
    let original = name.of(&ASCII);
    for (what, bad, last) in NOT_UTF8 {
        let image = overwritten(&recorded.image, original, &spoiled(original, bad, last));
        let reader = NimTraceReaderHandle::from_bytes(&image).expect("a trace with a name that is not UTF-8 opens");
        let err = refused(name.look_up(&reader, &recorded), &format!("a {name:?} holding {what}"));
        assert!(err.contains("not UTF-8"), "{name:?} holding {what}: {err}");
        for other in Name::ALL.into_iter().filter(|&other| other != name) {
            let text = other.look_up(&reader, &recorded).expect("a name that was not overwritten");
            assert_eq!(text, other.of(&ASCII), "{other:?}, beside a {name:?} holding {what}");
        }
    }
}

#[test]
fn a_path_that_is_not_utf8_is_an_error() {
    check_lookup_is_refused(Name::Path);
}

#[test]
fn a_function_name_that_is_not_utf8_is_an_error() {
    check_lookup_is_refused(Name::Function);
}

#[test]
fn a_type_name_that_is_not_utf8_is_an_error() {
    check_lookup_is_refused(Name::TypeName);
}

#[test]
fn a_variable_name_that_is_not_utf8_is_an_error() {
    check_lookup_is_refused(Name::Varname);
}

#[test]
fn multi_byte_names_program_and_workdir_read_back_unchanged() {
    let _guard = nim_lock();
    let recorded = record(&MULTI_BYTE);
    let reader = NimTraceReaderHandle::from_bytes(&recorded.image).expect("the container opens");
    assert_eq!(reader.program(), MULTI_BYTE.program);
    assert_eq!(reader.workdir(), MULTI_BYTE.workdir);
    for name in Name::ALL {
        let text = name.look_up(&reader, &recorded).expect("a name in UTF-8");
        assert_eq!(text, name.of(&MULTI_BYTE), "{name:?}");
    }
}

/// With `meta.dat`'s `field` (`ASCII`'s program or workdir, called
/// `field_name`) overwritten, opening the trace from bytes or from a file is
/// refused.
fn check_open_is_refused(field: &str, field_name: &str) {
    let _guard = nim_lock();
    let recorded = record(&ASCII);
    let dir = tempfile::tempdir().expect("tempdir");
    let ct = dir.path().join("spoiled.ct");
    let ct_path = ct.to_str().expect("a UTF-8 temporary path");
    for (what, bad, last) in NOT_UTF8 {
        let image = overwritten(&recorded.image, field, &spoiled(field, bad, last));
        let what = format!("a trace whose {field_name} holds {what}");
        let err = refused(NimTraceReaderHandle::from_bytes(&image), &what);
        assert!(err.contains("not UTF-8"), "{what}, from bytes: {err}");
        std::fs::write(&ct, &image).expect("write the trace file");
        let err = refused(NimTraceReaderHandle::open(ct_path), &what);
        assert!(err.contains("not UTF-8"), "{what}, from a file: {err}");
    }
    // The Nim parser refuses every sequence above but the surrogate, naming a
    // byte position. The surrogate reaches the adapter's check, which names
    // the field.
    let image = overwritten(&recorded.image, field, &spoiled(field, SURROGATE, false));
    let err = refused(NimTraceReaderHandle::from_bytes(&image), "a trace holding a surrogate");
    assert!(err.contains(&format!("meta.dat: {field_name}")), "{err}");
}

#[test]
fn a_trace_whose_program_is_not_utf8_is_refused_at_open() {
    check_open_is_refused(ASCII.program, "program");
}

#[test]
fn a_trace_whose_workdir_is_not_utf8_is_refused_at_open() {
    check_open_is_refused(ASCII.workdir, "workdir");
}

#[test]
fn a_refresh_to_a_program_that_is_not_utf8_is_an_error_and_keeps_the_values_read_before() {
    let _guard = nim_lock();
    let first = record(&MULTI_BYTE);
    let second = record(&ASCII);
    let spoiled_second = overwritten(&second.image, ASCII.program, &spoiled(ASCII.program, SURROGATE, false));

    let mut reader = NimTraceReaderHandle::from_bytes(&first.image).expect("the container opens");
    let err = refused(reader.refresh_from_bytes(&spoiled_second), "a refresh to a program that is not UTF-8");
    assert!(err.contains("meta.dat: program") && err.contains("not UTF-8"), "{err}");
    assert_eq!(reader.program(), MULTI_BYTE.program, "the program read before is kept");
    assert_eq!(reader.workdir(), MULTI_BYTE.workdir, "the workdir read before is kept");
    let path = reader.path(first.path).expect("the first image's path still reads");
    assert_eq!(
        path, MULTI_BYTE.path,
        "the handle still reads the image it had before the refused refresh"
    );

    reader.refresh_from_bytes(&second.image).expect("a refresh to a trace in UTF-8");
    assert_eq!(reader.program(), ASCII.program);
    assert_eq!(reader.workdir(), ASCII.workdir);
}
