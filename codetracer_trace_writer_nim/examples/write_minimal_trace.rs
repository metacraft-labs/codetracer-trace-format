//! Writes a small CTFS recording through the Nim-backed writer into the
//! directory named by its one argument: a source path and three steps.
//!
//! `tests/cross_aarch64.sh` runs it on another CPU (under qemu-user) and reads
//! the result with a native `ct-print`, so a library compiled for the wrong CPU
//! or with the wrong type sizes shows up as a recording that cannot be read,
//! not only as a failed link.

use std::path::{Path, PathBuf};

use codetracer_trace_types::Line;
use codetracer_trace_writer_nim::{NimTraceWriter, TraceEventsFileFormat};

/// The program name the recording carries; the check looks for it.
const PROGRAM: &str = "cross_minimal_trace";
/// The source path the recording carries; the check looks for it.
const SOURCE: &str = "/cross/minimal.py";

fn main() {
    let dir = PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| {
        eprintln!("usage: write_minimal_trace <empty output directory>");
        std::process::exit(2);
    }));
    std::fs::create_dir_all(&dir).expect("create the output directory");
    let mut writer = NimTraceWriter::new(PROGRAM, &[], TraceEventsFileFormat::Ctfs);
    writer.begin_writing_trace_events(&dir.join("trace.json")).expect("begin events");
    writer
        .begin_writing_trace_metadata(&dir.join("trace_metadata.json"))
        .expect("begin metadata");
    writer.begin_writing_trace_paths(&dir.join("trace_paths.json")).expect("begin paths");
    let source = Path::new(SOURCE);
    writer.register_path_with_line_lengths(source, &[10, 20, 30]).expect("register the path");
    for line in 1..=3 {
        writer.register_step_with_column(source, Line(line), None);
    }
    writer.finish_writing_trace_events().expect("finish events");
    writer.finish_writing_trace_metadata().expect("finish metadata");
    writer.finish_writing_trace_paths().expect("finish paths");
    writer.close().expect("close");
    println!("wrote {} into {}", PROGRAM, dir.display());
}
