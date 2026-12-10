//! The container header's fields: byte 6 is the encryption method, and the
//! extended header's block size is one of 1024, 2048 or 4096 -- for a reader
//! as for a writer. Only unencrypted containers are opened:
//! `ctfs-container.md` §1 says a reader without an encryption scheme's
//! envelope refuses that scheme's byte 6, and this crate implements none.
//!
//! The containers are written by `CtfsWriter` and
//! `compact::encode_compact_container` and read back by both readers. No
//! mocks.

use codetracer_ctfs::compact::{encode_compact_container, WholeFileCompression};
use codetracer_ctfs::header::ExtendedHeader;
use codetracer_ctfs::{ConcurrentCtfsReader, CtfsError, CtfsReader, CtfsWriter, EncryptionMethod};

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
fn a_reader_reports_an_unencrypted_header_as_unencrypted() {
    let dir = tempfile::tempdir().unwrap();
    let path = container(dir.path());
    assert_eq!(CtfsReader::open(&path).unwrap().encryption(), EncryptionMethod::None);
    assert_eq!(
        CtfsReader::from_bytes(std::fs::read(&path).unwrap()).unwrap().encryption(),
        EncryptionMethod::None
    );

    // A version-6 compact container keeps the same byte 6.
    let compact = encode_compact_container(&[("meta.json", b"{}")], WholeFileCompression::None).unwrap();
    assert_eq!(compact[6], EncryptionMethod::None as u8);
    let mut r = CtfsReader::from_bytes(compact).unwrap();
    assert_eq!(r.encryption(), EncryptionMethod::None);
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
