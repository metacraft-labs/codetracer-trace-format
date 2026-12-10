//! The version-6 header and the compact directory at their edges: a container
//! too short for the header its version declares, or for a compact container's
//! member count, is refused rather than read past; the profile and the
//! whole-file scheme are closed sets, so every value outside them is refused
//! by value; a member that runs past the end of the container is refused
//! naming that member; and only an image that declares the zstd scheme is
//! stored compressed.
//!
//! The containers are made by the production `CtfsWriter` and
//! `compact::encode_compact_container`, and read by the production
//! `CtfsReader` and `compact` functions. No mocks.

use codetracer_ctfs::compact::{self, compress_image, encode_compact_container, reconstruct_image, WholeFileCompression};
use codetracer_ctfs::{CompressionMethod, CtfsReader, CtfsWriter};

fn compact_image(compression: WholeFileCompression) -> Vec<u8> {
    encode_compact_container(&[("meta.json", b"{}"), ("events.log", &[7u8; 300])], compression).unwrap()
}

fn v5_image() -> Vec<u8> {
    let mut w = CtfsWriter::create_in_memory(1024, 2, CompressionMethod::None).unwrap();
    let h = w.add_file("meta.json").unwrap();
    w.write(h, b"{}").unwrap();
    w.finish_to_bytes().unwrap()
}

fn refusal(data: Vec<u8>) -> String {
    match CtfsReader::from_bytes(data) {
        Ok(_) => panic!("a container that must be refused was opened"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn a_prefix_too_short_for_its_header_is_refused_not_read_past() {
    for image in [compact_image(WholeFileCompression::None), v5_image()] {
        for n in 0..24 {
            if n < 6 || image[5] == compact::VERSION_6 {
                assert!(compact::read_v6_header(&image[..n]).is_err(), "a {n}-byte header was read");
            }
            refusal(image[..n].to_vec());
        }
    }
    let err = refusal(compact_image(WholeFileCompression::None)[..5].to_vec());
    assert!(err.contains("too short"), "{err}");
}

#[test]
fn a_compact_container_too_short_for_its_member_count_is_refused() {
    let empty = encode_compact_container(&[], WholeFileCompression::None).unwrap();
    assert_eq!(empty.len(), 28);
    assert!(compact::read_compact_directory(&empty, false).unwrap().is_empty());
    for n in 24..28 {
        let err = compact::read_compact_directory(&empty[..n], false)
            .expect_err("no member count")
            .to_string();
        assert!(err.contains(&format!("{n} bytes")), "{err}");
        refusal(empty[..n].to_vec());
    }
}

#[test]
fn every_profile_and_scheme_outside_the_closed_sets_is_refused_by_value() {
    let image = compact_image(WholeFileCompression::None);
    for v in 2..=u8::MAX {
        let mut b = image.clone();
        b[compact::PROFILE_OFFSET] = v;
        let err = refusal(b);
        assert!(err.contains(&format!("profile {v}")), "{err}");

        let mut b = image.clone();
        b[compact::COMPRESSION_OFFSET] = v;
        let err = refusal(b);
        assert!(err.contains(&format!("scheme {v}")), "{err}");
    }
}

#[test]
fn only_an_image_that_declares_zstd_is_compressed() {
    for image in [v5_image(), compact_image(WholeFileCompression::None)] {
        let err = compress_image(&image, 3).expect_err("an image that does not declare zstd").to_string();
        assert!(err.contains("zstd"), "{err}");
    }
    let image = compact_image(WholeFileCompression::Zstd);
    let stored = compress_image(&image, 3).unwrap();
    assert_eq!(stored[..compact::V6_HEADER_SIZE], image[..compact::V6_HEADER_SIZE]);
    assert_eq!(reconstruct_image(stored).unwrap(), image);
}

#[test]
fn a_member_running_past_the_end_is_refused_naming_it() {
    let image = compact_image(WholeFileCompression::None);
    let size = image.len() as u64;
    // Entry 1 (`events.log`): name, offset, length.
    let at = compact::COMPACT_DIRECTORY_OFFSET + compact::COMPACT_ENTRY_SIZE;
    let offset = u64::from_le_bytes(image[at + 8..at + 16].try_into().unwrap());
    assert_eq!(offset + 300, size, "events.log is the last member");
    for length in [301, 302, size] {
        let mut damaged = image.clone();
        damaged[at + 16..at + 24].copy_from_slice(&length.to_le_bytes());
        let err = compact::read_compact_directory(&damaged, false).unwrap_err().to_string();
        let want = format!("compact directory entry 1 ('events.log'): {length} bytes at {offset}, past {size}");
        assert!(err.contains(&want), "{err}");
        assert!(refusal(damaged).contains(&want));
    }
}
