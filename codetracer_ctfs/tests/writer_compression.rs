//! `CtfsWriter::compression` reports the compression method the writer was
//! created with, for a file-backed and an in-memory container alike, and
//! `CompressionMethod::None` for one created without a method. No mocks.

use codetracer_ctfs::{CompressionMethod, CtfsWriter};

#[test]
fn a_writer_reports_the_compression_method_it_was_created_with() {
    let dir = tempfile::tempdir().unwrap();
    for (i, method) in [CompressionMethod::None, CompressionMethod::Zstd, CompressionMethod::Lz4]
        .into_iter()
        .enumerate()
    {
        let w = CtfsWriter::create_with_compression(&dir.path().join(format!("{i}.ct")), 4096, 4, method).unwrap();
        assert_eq!(w.compression(), method, "file-backed");
        w.close().unwrap();
        let w = CtfsWriter::create_in_memory(4096, 4, method).unwrap();
        assert_eq!(w.compression(), method, "in memory");
    }
    let w = CtfsWriter::create(&dir.path().join("default.ct"), 4096, 4).unwrap();
    assert_eq!(w.compression(), CompressionMethod::None);
}
