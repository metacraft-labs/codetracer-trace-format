//! Names in a trace are UTF-8. Two byte strings that are not, `b"a\x80"` and
//! `b"a\x81"`, are different names; a lossy decode turns both into `"a\u{FFFD}"`
//! and the readers disagree with the Nim adapter, which refuses them.
//!
//! `path_str`, `varname_str` and the split-stream conversion return `Err` and
//! name the field. [`InterningTablesReader::path`] and
//! [`InterningTablesReader::varname`] keep returning the raw bytes, for a
//! caller that has to show such a name. A name that is UTF-8, including
//! multi-byte text, reads back unchanged.
//!
//! The container is a real one. The writer records the names; a name that is
//! not UTF-8 is registered as raw bytes, the same way the C ABI records one.
//! The split-stream assembly checks paths, then variable names, then
//! `lang_type`, then function names, so a later field is observed on a trace
//! whose earlier names are UTF-8.

use std::path::{Path, PathBuf};

use codetracer_ctfs::CtfsReader;
use codetracer_trace_reader::interning_tables_reader::InterningTablesReader;
use codetracer_trace_reader::split_stream_reader::read_trace_from_split_streams;
use codetracer_trace_types::{Line, TraceLowLevelEvent, TypeKind};
use codetracer_trace_writer::ctfs_writer::CtfsTraceWriter;
use codetracer_trace_writer::trace_writer::TraceWriter;

const VALID_PATH: &str = "/src/ünïcødé.rs";
const VALID_FUNCTION: &str = "函数_ƒ";
const VALID_LANG_TYPE: &str = "Тип<λ>";
const VALID_VARNAME: &str = "변수_π";

/// The two sequences the lossy decode collapses onto one string.
const BAD_PATH: &[u8] = b"a\x80";
const BAD_VARNAME: &[u8] = b"a\x81";
const BAD_FUNCTION: &[u8] = b"a\x80";
const BAD_LANG_TYPE: &[u8] = b"a\x81";

/// Which interned names of this trace are bytes that are not UTF-8.
#[derive(Clone, Copy)]
struct Spoil {
    path: bool,
    varname: bool,
    function: bool,
    lang_type: bool,
}

impl Spoil {
    const ALL: Spoil = Spoil {
        path: true,
        varname: true,
        function: true,
        lang_type: true,
    };
    const NONE: Spoil = Spoil {
        path: false,
        varname: false,
        function: false,
        lang_type: false,
    };
}

/// Ids of the names this trace interned, valid and (when spoiled) not.
struct Recorded {
    bytes: Vec<u8>,
    valid_path: u64,
    bad_path: Option<u64>,
    valid_varname: u64,
    bad_varname: Option<u64>,
    valid_function: u64,
    bad_function: Option<u64>,
    valid_lang_type: u64,
    bad_lang_type: Option<u64>,
}

fn record(spoil: Spoil) -> Recorded {
    let mut writer = CtfsTraceWriter::new_in_memory("utf8-probe", &[]);
    TraceWriter::begin_writing_trace_events(&mut writer, Path::new("trace")).expect("begin");

    let valid_path = PathBuf::from(VALID_PATH);
    TraceWriter::start(&mut writer, &valid_path, Line(1));
    let valid_path_id = TraceWriter::ensure_path_id(&mut writer, &valid_path).0 as u64;

    let bad_path = spoil.path.then(|| {
        let key = PathBuf::from("\0raw-path");
        writer.register_raw_path(key.clone(), BAD_PATH.to_vec());
        TraceWriter::ensure_path_id(&mut writer, &key).0 as u64
    });

    let bad_function = spoil.function.then(|| {
        let key = "\0raw-function";
        writer.register_raw_name(key.to_string(), BAD_FUNCTION.to_vec());
        TraceWriter::ensure_function_id(&mut writer, key, &valid_path, Line(2)).0 as u64
    });
    let valid_function = TraceWriter::ensure_function_id(&mut writer, VALID_FUNCTION, &valid_path, Line(3)).0 as u64;

    let bad_lang_type = spoil.lang_type.then(|| {
        let key = "\0raw-lang-type";
        writer.register_raw_name(key.to_string(), BAD_LANG_TYPE.to_vec());
        TraceWriter::ensure_type_id(&mut writer, TypeKind::Int, key).0 as u64
    });
    let valid_lang_type = TraceWriter::ensure_type_id(&mut writer, TypeKind::Seq, VALID_LANG_TYPE).0 as u64;

    let bad_varname = spoil.varname.then(|| {
        let key = "\0raw-varname";
        writer.register_raw_name(key.to_string(), BAD_VARNAME.to_vec());
        TraceWriter::ensure_variable_id(&mut writer, key).0 as u64
    });
    let valid_varname = TraceWriter::ensure_variable_id(&mut writer, VALID_VARNAME).0 as u64;

    TraceWriter::finish_writing_trace_events(&mut writer).expect("finish");
    let bytes = writer.take_container_bytes().expect("the in-memory container");
    Recorded {
        bytes,
        valid_path: valid_path_id,
        bad_path,
        valid_varname,
        bad_varname,
        valid_function,
        bad_function,
        valid_lang_type,
        bad_lang_type,
    }
}

fn tables(bytes: &[u8]) -> InterningTablesReader {
    let mut reader = CtfsReader::from_bytes(bytes.to_vec()).expect("the container opens");
    InterningTablesReader::open(&mut reader)
        .expect("interning tables open")
        .expect("the container has interning tables")
}

fn split_stream(bytes: &[u8]) -> Result<Vec<TraceLowLevelEvent>, String> {
    let mut reader = CtfsReader::from_bytes(bytes.to_vec()).expect("the container opens");
    read_trace_from_split_streams(&mut reader)
}

/// `result` refused the name. The error names `field` and is not the lossy
/// replacement the two byte strings would share.
fn refused(result: Result<String, String>, field: &str) -> String {
    match result {
        Ok(text) => panic!("{field} bytes that are not UTF-8 were read as text: {text:?}"),
        Err(err) => {
            assert!(err.contains(field), "{field} was not named: {err}");
            assert!(err.contains("not UTF-8"), "{field}: {err}");
            assert!(!err.contains('\u{FFFD}'), "{field} was replaced: {err}");
            err
        }
    }
}

#[test]
fn names_that_are_not_utf8_are_refused_naming_the_field() {
    let recorded = record(Spoil::ALL);
    let tables = tables(&recorded.bytes);

    let bad_path = recorded.bad_path.expect("a spoiled path");
    refused(tables.path_str(bad_path), "path");
    assert_eq!(tables.path(bad_path).expect("raw path"), BAD_PATH, "path() returns the recorded bytes");
    assert_eq!(tables.path_str(recorded.valid_path).expect("a path in UTF-8"), VALID_PATH);
    assert_eq!(tables.path(recorded.valid_path).expect("raw valid path"), VALID_PATH.as_bytes());

    let bad_varname = recorded.bad_varname.expect("a spoiled variable name");
    refused(tables.varname_str(bad_varname), "varname");
    assert_eq!(
        tables.varname(bad_varname).expect("raw varname"),
        BAD_VARNAME,
        "varname() returns the recorded bytes"
    );
    assert_eq!(
        tables.varname_str(recorded.valid_varname).expect("a variable name in UTF-8"),
        VALID_VARNAME
    );
    assert_eq!(
        tables.varname(recorded.valid_varname).expect("raw valid varname"),
        VALID_VARNAME.as_bytes()
    );

    let bad_function = recorded.bad_function.expect("a spoiled function");
    assert_eq!(
        tables.func(bad_function).expect("raw function").name,
        BAD_FUNCTION,
        "the function record keeps the recorded name bytes"
    );
    assert_eq!(
        tables.func(recorded.valid_function).expect("a function in UTF-8").name,
        VALID_FUNCTION.as_bytes()
    );
    let bad_lang_type = recorded.bad_lang_type.expect("a spoiled lang_type");
    assert_eq!(
        tables.type_record(bad_lang_type).expect("raw type").lang_type,
        BAD_LANG_TYPE,
        "the type record keeps the recorded lang_type bytes"
    );
    assert_eq!(
        tables.type_record(recorded.valid_lang_type).expect("a lang_type in UTF-8").lang_type,
        VALID_LANG_TYPE.as_bytes()
    );

    // Paths are assembled first, so this trace is refused on its path.
    match split_stream(&recorded.bytes) {
        Ok(events) => panic!("split-stream read names that are not UTF-8: {events:?}"),
        Err(err) => {
            assert!(err.contains("path") && err.contains("not UTF-8"), "{err}");
            assert!(!err.contains('\u{FFFD}'), "{err}");
        }
    }

    // A later field is reached only when the names before it are UTF-8.
    let varname_only = record(Spoil {
        varname: true,
        ..Spoil::NONE
    });
    match split_stream(&varname_only.bytes) {
        Ok(events) => panic!("split-stream read a variable name that is not UTF-8: {events:?}"),
        Err(err) => {
            assert!(err.contains("varname") && err.contains("not UTF-8"), "{err}");
            assert!(!err.contains('\u{FFFD}'), "{err}");
        }
    }

    let lang_type_only = record(Spoil {
        lang_type: true,
        ..Spoil::NONE
    });
    match split_stream(&lang_type_only.bytes) {
        Ok(events) => panic!("split-stream read a lang_type that is not UTF-8: {events:?}"),
        Err(err) => {
            assert!(err.contains("lang_type") && err.contains("not UTF-8"), "{err}");
            assert!(!err.contains('\u{FFFD}'), "{err}");
        }
    }

    let function_only = record(Spoil {
        function: true,
        ..Spoil::NONE
    });
    match split_stream(&function_only.bytes) {
        Ok(events) => panic!("split-stream read a function name that is not UTF-8: {events:?}"),
        Err(err) => {
            assert!(err.contains("function") && err.contains("name") && err.contains("not UTF-8"), "{err}");
            assert!(!err.contains('\u{FFFD}'), "{err}");
        }
    }
}

#[test]
fn valid_utf8_names_read_back_unchanged_from_the_split_stream() {
    let recorded = record(Spoil::NONE);
    let events = split_stream(&recorded.bytes).expect("a trace whose names are UTF-8");

    let paths: Vec<String> = events
        .iter()
        .filter_map(|event| match event {
            TraceLowLevelEvent::Path(path) => Some(path.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    assert_eq!(paths, vec![VALID_PATH.to_string()]);

    let varnames: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            TraceLowLevelEvent::VariableName(name) => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(varnames, vec![VALID_VARNAME]);

    let functions: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            TraceLowLevelEvent::Function(function) => Some(function.name.as_str()),
            _ => None,
        })
        .collect();
    assert!(functions.contains(&"<toplevel>"), "{functions:?}");
    assert!(functions.contains(&VALID_FUNCTION), "{functions:?}");

    let lang_types: Vec<&str> = events
        .iter()
        .filter_map(|event| match event {
            TraceLowLevelEvent::Type(typ) => Some(typ.lang_type.as_str()),
            _ => None,
        })
        .collect();
    assert!(lang_types.contains(&"None"), "{lang_types:?}");
    assert!(lang_types.contains(&VALID_LANG_TYPE), "{lang_types:?}");
}
