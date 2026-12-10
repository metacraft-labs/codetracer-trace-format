//! `zstd_frame::frame_compressed_size` measures a frame from its headers
//! alone, as RFC 8878 §3.1 lays one out: a skippable frame (any of its sixteen
//! magic numbers) is its 8-byte header plus the size it declares, and must
//! lie inside the input; a Zstandard frame counts its dictionary ID at the
//! width its descriptor gives, one byte of content for an RLE block, and the
//! 4-byte checksum when its descriptor says there is one; the reserved block
//! type is refused. `zstd_frame::pledge_frame_content_size` inserts the
//! content size after the dictionary ID, at the width its descriptor gives.
//! And `zstd_compat::decode_into` does not size its output by a pledge no
//! frame of that length could keep: such a frame is refused, as `decode_all`
//! refuses it, instead of being allocated for.
//!
//! The frames are written byte by byte from the RFC's layout; each one that
//! a decoder can read without a dictionary is also decoded by the production
//! `zstd_compat::decode_all`, so the bytes measured are a real frame, and a
//! pledged header is also read by libzstd's `ZSTD_getFrameContentSize`.

use codetracer_ctfs::xxh64::xxh64;
use codetracer_ctfs::zstd_compat::decode_all;
use codetracer_ctfs::zstd_frame::{declared_content_size, frame_compressed_size, pledge_frame_content_size};

const MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// A 3-byte block header: last-block flag, block type, block size.
fn block_header(last: bool, kind: u32, size: u32) -> [u8; 3] {
    let bh = u32::from(last) | (kind << 1) | (size << 3);
    [bh as u8, (bh >> 8) as u8, (bh >> 16) as u8]
}

/// A single-segment frame of one raw block holding `content`, with a 1-byte
/// content size, the given dictionary-ID flag and ID bytes, and a checksum
/// when `checksum` is set.
fn raw_frame(content: &[u8], dict_flag: u8, dict_id: &[u8], checksum: bool) -> Vec<u8> {
    let mut f = MAGIC.to_vec();
    f.push(0x20 | if checksum { 0x04 } else { 0 } | dict_flag);
    f.extend_from_slice(dict_id);
    f.push(content.len() as u8);
    f.extend_from_slice(&block_header(true, 0, content.len() as u32));
    f.extend_from_slice(content);
    if checksum {
        f.extend_from_slice(&(xxh64(content, 0) as u32).to_le_bytes());
    }
    f
}

#[test]
fn a_frame_with_a_checksum_ends_after_it() {
    let frame = raw_frame(b"hello", 0, &[], true);
    assert_eq!(decode_all(&frame).unwrap(), b"hello");
    assert_eq!(frame_compressed_size(&frame), Ok(frame.len()));
    let mut followed = frame.clone();
    followed.extend_from_slice(&MAGIC);
    assert_eq!(frame_compressed_size(&followed), Ok(frame.len()));
    assert!(
        frame_compressed_size(&frame[..frame.len() - 1]).is_err(),
        "a frame cut inside its checksum"
    );
}

#[test]
fn a_two_byte_dictionary_id_is_two_bytes() {
    let frame = raw_frame(b"hello", 2, &[0x34, 0x12], false);
    assert_eq!(frame.len(), 4 + 1 + 2 + 1 + 3 + 5);
    assert_eq!(declared_content_size(&frame), Some(5));
    assert_eq!(frame_compressed_size(&frame), Ok(frame.len()));

    // A frame that pledges no content size is given one after its dictionary
    // ID. Its Single_Segment_flag is clear, so a Window_Descriptor comes first.
    let mut unpledged = MAGIC.to_vec();
    unpledged.extend_from_slice(&[0x02, 0x00, 0x34, 0x12]);
    unpledged.extend_from_slice(&block_header(true, 0, 5));
    unpledged.extend_from_slice(b"hello");
    assert_eq!(declared_content_size(&unpledged), None);
    let pledged = pledge_frame_content_size(unpledged, 5).unwrap();
    let mut expected = MAGIC.to_vec();
    expected.extend_from_slice(&[0xc2, 0x00, 0x34, 0x12]);
    expected.extend_from_slice(&5u64.to_le_bytes());
    expected.extend_from_slice(&block_header(true, 0, 5));
    expected.extend_from_slice(b"hello");
    assert_eq!(pledged, expected);
    assert_eq!(declared_content_size(&pledged), Some(5));
    assert_eq!(zstd::zstd_safe::get_frame_content_size(&pledged).expect("a valid frame header"), Some(5));
    assert_eq!(frame_compressed_size(&pledged), Ok(pledged.len()));
}

#[test]
fn an_rle_block_holds_one_byte_of_content() {
    // 1000 copies of 0x61: a 2-byte content size (minus 256) and one RLE block.
    let mut frame = MAGIC.to_vec();
    frame.push(0x60);
    frame.extend_from_slice(&(1000u16 - 256).to_le_bytes());
    frame.extend_from_slice(&block_header(true, 1, 1000));
    frame.push(0x61);
    assert_eq!(decode_all(&frame).unwrap(), vec![0x61; 1000]);
    assert_eq!(frame_compressed_size(&frame), Ok(frame.len()));
}

#[test]
fn the_reserved_block_type_is_refused() {
    let mut frame = MAGIC.to_vec();
    frame.push(0x20);
    frame.push(5);
    frame.extend_from_slice(&block_header(true, 3, 5));
    frame.extend_from_slice(b"hello");
    assert_eq!(frame_compressed_size(&frame), Err("zstd frame uses the reserved block type".to_string()));
}

#[test]
fn every_skippable_magic_is_a_skippable_frame_that_must_fit() {
    for nibble in 0..16u32 {
        let mut frame = (0x184D_2A50 + nibble).to_le_bytes().to_vec();
        frame.extend_from_slice(&3u32.to_le_bytes());
        frame.extend_from_slice(b"abc");
        assert_eq!(frame_compressed_size(&frame), Ok(11), "magic {nibble:#x}");
        frame.extend_from_slice(&MAGIC);
        assert_eq!(frame_compressed_size(&frame), Ok(11), "magic {nibble:#x}, followed");
        assert_eq!(
            frame_compressed_size(&frame[..10]),
            Err("zstd frame runs past the end of its input".to_string()),
            "magic {nibble:#x}, cut short"
        );
    }
}

#[cfg(not(feature = "pure-rust-zstd"))]
#[test]
fn a_pledge_no_frame_of_its_length_could_keep_is_not_allocated_for() {
    use codetracer_ctfs::zstd_compat::decode_into;

    // One raw block of 5 bytes under an 8-byte content size of 2^63. Reserving
    // that pledge would fail the test (capacity overflow), so an error here
    // also shows nothing was reserved: the pledge is far past what 21 input
    // bytes could decode to, so decode_into falls back to decode_all, which
    // libzstd refuses (a single-segment frame's window is its content size,
    // past the decoder's window limit).
    let mut frame = MAGIC.to_vec();
    frame.push(0xe0);
    frame.extend_from_slice(&(1u64 << 63).to_le_bytes());
    frame.extend_from_slice(&block_header(true, 0, 5));
    frame.extend_from_slice(b"hello");
    assert_eq!(declared_content_size(&frame), Some(1 << 63));
    assert_eq!(frame_compressed_size(&frame), Ok(frame.len()));
    assert!(decode_all(&frame).is_err());
    let mut out = b"previous".to_vec();
    assert!(decode_into(&frame, &mut out).is_err());

    // The same block under its true pledge decodes.
    decode_into(&raw_frame(b"hello", 0, &[], false), &mut out).unwrap();
    assert_eq!(out, b"hello");
}
