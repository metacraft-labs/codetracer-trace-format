//! The container header's fields: byte 6 is the encryption method and byte 7
//! the maximum shard count, and the extended header's block size is one of
//! 1024, 2048 or 4096 -- for a reader as for a writer.
//!
//! The headers are written by the production `Header::write_to` and by
//! `CtfsWriter`, and read back by `Header::read_from` and by both readers.
//! No mocks.

use codetracer_ctfs::compact::{encode_compact_container, WholeFileCompression};
use codetracer_ctfs::header::{ExtendedHeader, Header, MAGIC, VERSION};
use codetracer_ctfs::{ConcurrentCtfsReader, CtfsError, CtfsReader, CtfsWriter, EncryptionMethod};

#[test]
fn bytes_6_and_7_are_the_encryption_method_and_the_shard_count() {
    let header = Header {
        encryption: EncryptionMethod::Aes256Gcm,
        max_shards: 7,
        ..Header::new()
    };
    let mut bytes = Vec::new();
    header.write_to(&mut bytes).unwrap();
    assert_eq!(bytes[..5], MAGIC);
    assert_eq!(bytes[5..], [VERSION, 1, 7]);

    let back = Header::read_from(&mut bytes.as_slice()).unwrap();
    assert_eq!(back.encryption, EncryptionMethod::Aes256Gcm);
    assert_eq!(back.max_shards, 7);
}

#[test]
fn the_encryption_byte_reads_back_by_value() {
    assert_eq!(EncryptionMethod::from_byte(0), EncryptionMethod::None);
    assert_eq!(EncryptionMethod::from_byte(1), EncryptionMethod::Aes256Gcm);
}

/// A one-member version-5 container, as `CtfsWriter` lays it out.
fn container(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("c.ct");
    let mut w = CtfsWriter::create(&path, 4096, 4).unwrap();
    let h = w.add_file("meta.json").unwrap();
    w.write(h, b"{}").unwrap();
    w.close().unwrap();
    path
}

#[test]
fn a_reader_reports_the_encryption_method_its_header_declares() {
    let dir = tempfile::tempdir().unwrap();
    let path = container(dir.path());
    assert_eq!(CtfsReader::open(&path).unwrap().encryption(), EncryptionMethod::None);

    let mut bytes = std::fs::read(&path).unwrap();
    bytes[6] = EncryptionMethod::Aes256Gcm as u8;
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(CtfsReader::open(&path).unwrap().encryption(), EncryptionMethod::Aes256Gcm);
    assert_eq!(CtfsReader::from_bytes(bytes).unwrap().encryption(), EncryptionMethod::Aes256Gcm);

    // A version-6 compact container keeps the same byte 6.
    let mut compact = encode_compact_container(&[("meta.json", b"{}")], WholeFileCompression::None).unwrap();
    assert_eq!(CtfsReader::from_bytes(compact.clone()).unwrap().encryption(), EncryptionMethod::None);
    compact[6] = EncryptionMethod::Aes256Gcm as u8;
    let mut r = CtfsReader::from_bytes(compact).unwrap();
    assert_eq!(r.encryption(), EncryptionMethod::Aes256Gcm);
    assert_eq!(r.read_file("meta.json").unwrap(), b"{}");
}

#[test]
fn every_block_size_a_container_may_declare_reads_back_in_every_reader() {
    let dir = tempfile::tempdir().unwrap();
    for block_size in [1024u32, 2048, 4096] {
        let path = dir.path().join(format!("b{block_size}.ct"));
        // Two blocks and a bit, so the member is mapped, not direct.
        let data: Vec<u8> = (0..2 * block_size + 5).map(|i| (i % 251) as u8).collect();
        let mut w = CtfsWriter::create(&path, block_size, 2).unwrap();
        let h = w.add_file("events.log").unwrap();
        w.write(h, &data).unwrap();
        w.close().unwrap();

        let mut r = CtfsReader::open(&path).unwrap();
        assert_eq!(r.block_size(), block_size);
        assert_eq!(r.read_file("events.log").unwrap(), data);
        let mut r = CtfsReader::from_bytes(std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(r.read_file("events.log").unwrap(), data);
        let r = ConcurrentCtfsReader::open(&path).unwrap_or_else(|e| panic!("block size {block_size}: {e}"));
        assert_eq!(r.read_file("events.log").unwrap(), data);
    }
}

#[test]
fn readers_refuse_a_block_size_a_container_may_not_declare() {
    let dir = tempfile::tempdir().unwrap();
    let path = container(dir.path());
    let good = std::fs::read(&path).unwrap();
    for bad in [0u32, 512, 1000, 3072, 8192, 65536] {
        let mut bytes = good.clone();
        bytes[8..12].copy_from_slice(&bad.to_le_bytes());
        assert!(
            matches!(ExtendedHeader::read_from(&mut &bytes[8..16]), Err(CtfsError::InvalidBlockSize(b)) if b == bad),
            "ExtendedHeader::read_from accepted block size {bad}"
        );
        std::fs::write(&path, &bytes).unwrap();
        assert!(
            matches!(CtfsReader::open(&path), Err(CtfsError::InvalidBlockSize(b)) if b == bad),
            "CtfsReader::open accepted block size {bad}"
        );
        assert!(
            matches!(CtfsReader::from_bytes(bytes.clone()), Err(CtfsError::InvalidBlockSize(b)) if b == bad),
            "CtfsReader::from_bytes accepted block size {bad}"
        );
        assert!(
            matches!(ConcurrentCtfsReader::open(&path), Err(CtfsError::InvalidBlockSize(b)) if b == bad),
            "ConcurrentCtfsReader::open accepted block size {bad}"
        );
    }
}
