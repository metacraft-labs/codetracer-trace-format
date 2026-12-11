//! A root-directory slot (`FileEntry`): 24 bytes, `Size`, then `MapBlock`,
//! then the base40 name. A slot is unused only when all 24 bytes are zero; a
//! member that was created and never written is `(0, 0, name)` and is a
//! member. `MapBlock` alone decides the member's layout.
//!
//! The slots are the production `FileEntry`, written and read back with its
//! own `write_to` / `read_from`. No mocks.

use codetracer_ctfs::file_entry::{FileEntry, MemberLayout, CTFS_DIRECT, FILE_ENTRY_SIZE};

#[test]
fn a_slot_is_unused_only_when_all_24_bytes_are_zero() {
    assert!(FileEntry::empty().is_empty());
    for (size, map_block, name) in [(1, 0, 0), (0, 1, 0), (0, 0, 1), (4096, 0, 0), (0, CTFS_DIRECT | 3, 0)] {
        let entry = FileEntry { size, map_block, name };
        assert!(!entry.is_empty(), "({size}, {map_block}, {name}) is not an unused slot");
    }
}

#[test]
fn a_slot_round_trips_through_its_24_bytes() {
    let entry = FileEntry {
        size: 0x0102_0304_0506_0708,
        map_block: CTFS_DIRECT | 9,
        name: 0x1112_1314_1516_1718,
    };
    let mut bytes = Vec::new();
    entry.write_to(&mut bytes).unwrap();
    assert_eq!(bytes.len(), FILE_ENTRY_SIZE);
    assert_eq!(bytes[..8], entry.size.to_le_bytes());
    assert_eq!(bytes[8..16], entry.map_block.to_le_bytes());
    assert_eq!(bytes[16..], entry.name.to_le_bytes());
    let back = FileEntry::read_from(&mut bytes.as_slice()).unwrap();
    assert_eq!((back.size, back.map_block, back.name), (entry.size, entry.map_block, entry.name));
    assert_eq!(back.layout(), MemberLayout::Direct(9));
}

#[test]
fn map_block_alone_decides_the_layout() {
    for (map_block, layout) in [
        (0, MemberLayout::Empty),
        (CTFS_DIRECT | 1, MemberLayout::Direct(1)),
        (CTFS_DIRECT | 12345, MemberLayout::Direct(12345)),
        (1, MemberLayout::Mapped(1)),
        (CTFS_DIRECT - 1, MemberLayout::Mapped(CTFS_DIRECT - 1)),
    ] {
        assert_eq!(MemberLayout::from_map_block(map_block), layout, "MapBlock {map_block:#x}");
        assert_eq!(layout.map_block(), map_block);
        for size in [0, 1, 1 << 40] {
            assert_eq!(FileEntry { size, map_block, name: 1 }.layout(), layout);
        }
    }
}
