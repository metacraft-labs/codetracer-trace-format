//! The chunked event stream (`ChunkedWriter` / `ChunkedReader`): each chunk is
//! a 16-byte inline header -- compressed size, event count, first GEID, all
//! little-endian -- and one zstd frame compressed at the writer's level.
//!
//! Streams are written by the production `ChunkedWriter` and read back by the
//! production `ChunkedReader`. No mocks.

use codetracer_ctfs::{ChunkedReader, ChunkedWriter, CompressionMethod};

/// `count` events of `size` bytes each, GEIDs from `first`, compressible
/// enough that libzstd's levels disagree on them.
fn events(count: usize, size: usize, first: u64) -> (Vec<u8>, Vec<usize>, Vec<u64>) {
    let raw = (0..count * size).map(|i| ((i / 7) % 251) as u8).collect();
    (raw, vec![size; count], (0..count as u64).map(|i| first + i).collect())
}

#[cfg(not(feature = "pure-rust-zstd"))]
#[test]
fn the_writer_compresses_each_chunk_at_its_level() {
    let (raw, sizes, geids) = events(64, 4096, 0);
    let fast = ChunkedWriter::new(CompressionMethod::Zstd, 16)
        .with_level(1)
        .write_chunked(&raw, &sizes, &geids)
        .unwrap();
    let slow = ChunkedWriter::new(CompressionMethod::Zstd, 16)
        .with_level(19)
        .write_chunked(&raw, &sizes, &geids)
        .unwrap();
    let default = ChunkedWriter::new(CompressionMethod::Zstd, 16)
        .write_chunked(&raw, &sizes, &geids)
        .unwrap();
    let level3 = ChunkedWriter::new(CompressionMethod::Zstd, 16)
        .with_level(3)
        .write_chunked(&raw, &sizes, &geids)
        .unwrap();
    assert_ne!(fast.len(), slow.len(), "levels 1 and 19 wrote the same {} bytes", fast.len());
    assert_eq!(default, level3, "the default level is 3");
    for stream in [&fast, &slow, &default] {
        assert_eq!(ChunkedReader::decompress_all(stream).unwrap(), raw);
    }
}

#[test]
fn a_chunk_cut_short_is_refused_not_read_past() {
    let (raw, sizes, geids) = events(8, 300, 0);
    let stream = ChunkedWriter::new(CompressionMethod::Zstd, 4)
        .write_chunked(&raw, &sizes, &geids)
        .unwrap();
    for cut in [1, 2, 10] {
        let short = &stream[..stream.len() - cut];
        assert!(ChunkedReader::decompress_all(short).is_err(), "cut {cut}");
        assert!(ChunkedReader::seek_to_geid(short, 7).is_err(), "cut {cut}");
        assert_eq!(
            ChunkedReader::scan_headers(short).len(),
            1,
            "cut {cut}: only the whole first chunk is listed"
        );
    }
}
