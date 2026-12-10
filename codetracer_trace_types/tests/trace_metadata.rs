//! `TraceMetadata`: what its constructors keep, and which field a reader may
//! find missing.
//!
//! The unit tests in `src/lib.rs` pin the minted `recording_id` and refuse a
//! sidecar without one. These pin the rest:
//!
//! 1. `with_recording_id` keeps the id it is given, and every other field.
//!    The import flow, reproducible test containers and a browser host that
//!    mints the id itself all rely on the id coming through unchanged.
//! 2. `new` keeps the program, its arguments and the working directory.
//! 3. `workdir` is optional: metadata without it reads with an empty path.

use std::path::PathBuf;

use codetracer_trace_types::TraceMetadata;

const ID: &str = "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb";

#[test]
fn with_recording_id_keeps_the_id_and_every_other_field() {
    let m = TraceMetadata::with_recording_id(ID, "prog", vec!["-v".into(), "in.txt".into()], PathBuf::from("/work"));
    assert_eq!(m.recording_id, ID);
    assert_eq!(m.program, "prog");
    assert_eq!(m.args, ["-v", "in.txt"]);
    assert_eq!(m.workdir, PathBuf::from("/work"));
}

#[test]
fn new_keeps_the_program_its_arguments_and_the_workdir() {
    let m = TraceMetadata::new("prog", vec!["-v".into(), "in.txt".into()], PathBuf::from("/work"));
    assert_eq!(m.program, "prog");
    assert_eq!(m.args, ["-v", "in.txt"]);
    assert_eq!(m.workdir, PathBuf::from("/work"));
}

#[test]
fn metadata_without_a_workdir_reads_with_an_empty_one() {
    let json = format!(r#"{{"recording_id":"{ID}","program":"prog","args":["-v"]}}"#);
    let m: TraceMetadata = serde_json::from_str(&json).expect("workdir may be omitted");
    assert_eq!(m.workdir, PathBuf::new());
    assert_eq!(m.recording_id, ID);
    assert_eq!(m.program, "prog");
    assert_eq!(m.args, ["-v"]);
}
