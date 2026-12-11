//! The container header's fields (`ctfs-container.md` §1): what a header that
//! is written reads back as, which block sizes a reader admits, and what the
//! two method enums decode a byte to.
//!
//! The containers are written by the production `CtfsWriter` and read back
//! through the real reader and the public header parsers. No mocks.

use codetracer_ctfs::header::{ExtendedHeader, Header, MAGIC, VERSION};
use codetracer_ctfs::{CompressionMethod, CtfsError, CtfsReader, CtfsWriter, EncryptionMethod};

/// Byte offset of `BlockSize` in the container header (§1).
const BLOCK_SIZE_AT: usize = 8;

fn container(block_size: u32) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("h.ct");
    let mut w = CtfsWriter::create(&path, block_size, 31).unwrap();
    let h = w.add_file("meta.dat").unwrap();
    w.write(h, b"header fields").unwrap();
    w.close().unwrap();
    std::fs::read(&path).unwrap()
}

/// Every block size §1 allows -- 1024, 2048 and 4096 -- is admitted by the
/// reader, and a container written at it reads its member back.
#[test]
fn every_allowed_block_size_is_read_back() {
    for bs in [1024u32, 2048, 4096] {
        let bytes = container(bs);
        assert_eq!(u32::from_le_bytes(bytes[BLOCK_SIZE_AT..BLOCK_SIZE_AT + 4].try_into().unwrap()), bs);
        let mut r = CtfsReader::from_bytes(bytes).unwrap_or_else(|e| panic!("block size {bs} refused: {e}"));
        assert_eq!(r.block_size(), bs);
        assert_eq!(r.read_file("meta.dat").unwrap(), b"header fields");

        let ext = ExtendedHeader::read_from(&mut &bs.to_le_bytes().into_iter().chain([0; 4]).collect::<Vec<u8>>()[..])
            .unwrap_or_else(|e| panic!("ExtendedHeader::read_from refused block size {bs}: {e}"));
        assert_eq!(ext.block_size, bs);
    }
}

/// A block size outside the closed set is refused by value, before any entry
/// is resolved -- both by the reader and by the extended-header parser.
#[test]
fn a_block_size_outside_the_closed_set_is_refused() {
    for bad in [0u32, 1, 512, 1000, 1023, 1025, 2047, 2049, 3072, 4095, 4097, 8192, u32::MAX] {
        let mut bytes = container(4096);
        bytes[BLOCK_SIZE_AT..BLOCK_SIZE_AT + 4].copy_from_slice(&bad.to_le_bytes());
        match CtfsReader::from_bytes(bytes) {
            Err(CtfsError::InvalidBlockSize(s)) => assert_eq!(s, bad),
            Err(e) => panic!("block size {bad}: refused, but not as InvalidBlockSize: {e}"),
            Ok(_) => panic!("block size {bad}: the reader opened the container"),
        }

        let raw: Vec<u8> = bad.to_le_bytes().into_iter().chain(31u32.to_le_bytes()).collect();
        assert!(
            matches!(ExtendedHeader::read_from(&mut &raw[..]), Err(CtfsError::InvalidBlockSize(s)) if s == bad),
            "ExtendedHeader::read_from admitted block size {bad}"
        );
        assert!(
            matches!(ExtendedHeader::new(bad, 31), Err(CtfsError::InvalidBlockSize(s)) if s == bad),
            "ExtendedHeader::new admitted block size {bad}"
        );
    }
}

/// The 8-byte header round-trips: magic, version, encryption (byte 6) and
/// max shards (byte 7) read back as they were written. Only an unencrypted
/// header is read back: `ctfs-container.md` §1 says a reader without an
/// encryption scheme's envelope refuses that scheme's byte 6, and this crate
/// implements none, so a header that declares AES-256-GCM is written but
/// not read back here.
#[test]
fn a_header_round_trips_its_encryption_and_shard_bytes() {
    for encryption in [EncryptionMethod::None, EncryptionMethod::Aes256Gcm] {
        for max_shards in [0u8, 1, 7, 255] {
            let header = Header {
                encryption,
                max_shards,
                ..Header::new()
            };
            let mut buf = Vec::new();
            header.write_to(&mut buf).unwrap();
            assert_eq!(buf.len(), 8);
            assert_eq!(buf[..5], MAGIC);
            assert_eq!(buf[5], VERSION);
            assert_eq!(buf[6], encryption as u8);
            assert_eq!(buf[7], max_shards);

            if encryption != EncryptionMethod::None {
                continue;
            }
            let back = Header::read_from(&mut &buf[..]).unwrap();
            assert_eq!(back.id, MAGIC);
            assert_eq!(back.version, VERSION);
            assert_eq!(back.encryption, encryption, "byte 6 = {} read back as {:?}", buf[6], back.encryption);
            assert_eq!(back.max_shards, max_shards);
        }
    }
}

/// `from_byte` decodes each assigned value to the variant whose discriminant
/// it is, for both method enums.
#[test]
fn each_method_byte_decodes_to_its_own_variant() {
    for m in [CompressionMethod::None, CompressionMethod::Zstd, CompressionMethod::Lz4] {
        assert_eq!(CompressionMethod::from_byte(m as u8), m);
    }
    for m in [EncryptionMethod::None, EncryptionMethod::Aes256Gcm] {
        assert_eq!(EncryptionMethod::from_byte(m as u8), m);
    }
}

/// `Header::with_compression` carries the method it was given, and is
/// otherwise the default version-5 header.
#[test]
fn with_compression_keeps_the_method_it_was_given() {
    for m in [CompressionMethod::None, CompressionMethod::Zstd, CompressionMethod::Lz4] {
        let h = Header::with_compression(m);
        assert_eq!(h.compression, m);
        assert_eq!(h.id, MAGIC);
        assert_eq!(h.version, VERSION);
        assert_eq!(h.encryption, EncryptionMethod::None);
        assert_eq!(h.max_shards, 0);
    }
}
