//! The portable-trace metadata files -- `filemap.bin` (`FMAP`), `mmap.bin`
//! (`MMAP`) and `platform.bin` (`PLAT`) -- are refused, never read past, when
//! they are cut short anywhere, and are refused when their magic or their
//! version is not the one they declare: every byte of `MMAP` is checked, and
//! a filemap is version 1 (0 is not a version).
//!
//! Each file is serialized by the production `serialize` and cut or changed
//! in one place; `deserialize` must answer with an error, not a panic. No
//! mocks.

use codetracer_ctfs::filemap::{Filemap, FilemapEntry, FilemapEntryType};
use codetracer_ctfs::mmap_info::{MmapEntry, MmapTable};
use codetracer_ctfs::platform_info::{PlatformArch, PlatformInfo, PlatformOs};

fn filemap() -> Filemap {
    Filemap {
        version: 1,
        entries: vec![
            FilemapEntry {
                ctfs_name: 11,
                entry_type: FilemapEntryType::Binary,
                flags: 1,
                build_id: vec![0xab; 20],
                real_path: "/usr/bin/checkout-api".to_string(),
                ..FilemapEntry::default()
            },
            FilemapEntry {
                ctfs_name: 12,
                entry_type: FilemapEntryType::DebugSymbol,
                real_path: "/usr/lib/debug/checkout-api.debug".to_string(),
                binary_ref: 11,
                ..FilemapEntry::default()
            },
            FilemapEntry {
                ctfs_name: 13,
                entry_type: FilemapEntryType::SourceFile,
                real_path: "src/main.rs".to_string(),
                compilation_dir: "/home/build/checkout-api".to_string(),
                ..FilemapEntry::default()
            },
        ],
    }
}

fn mmap_table() -> MmapTable {
    MmapTable {
        entries: vec![
            MmapEntry {
                address: 0x5555_0000_0000,
                size: 0x2_1000,
                binary_ref: 11,
                file_offset: 0,
                permissions: 5,
            },
            MmapEntry {
                address: 0x7fff_f7dd_0000,
                size: 0x1000,
                binary_ref: 0,
                file_offset: 0x1000,
                permissions: 3,
            },
        ],
    }
}

fn platform() -> PlatformInfo {
    PlatformInfo {
        os: PlatformOs::Linux,
        arch: PlatformArch::X86_64,
        pointer_size: 8,
        endianness: 0,
        page_size: 4096,
        kernel_major: 6,
        kernel_minor: 8,
        kernel_patch: 12,
        libc_name: "glibc".to_string(),
        kernel_version: "6.8.12-generic".to_string(),
    }
}

#[test]
fn a_filemap_cut_short_anywhere_is_refused() {
    let data = filemap().serialize();
    assert_eq!(Filemap::deserialize(&data).unwrap(), filemap());
    for n in 0..data.len() {
        assert!(
            Filemap::deserialize(&data[..n]).is_err(),
            "a {n}-byte prefix of a {}-byte filemap was read",
            data.len()
        );
    }
    for n in 0..8 {
        assert_eq!(Filemap::deserialize(&data[..n]).unwrap_err(), "filemap data too short for header");
    }
}

#[test]
fn a_filemap_is_version_1() {
    let data = filemap().serialize();
    assert_eq!(&data[4..6], &1u16.to_le_bytes());
    for version in [0u16, 2, u16::MAX] {
        let mut data = data.clone();
        data[4..6].copy_from_slice(&version.to_le_bytes());
        assert_eq!(
            Filemap::deserialize(&data).unwrap_err(),
            format!("unsupported filemap version: {version}")
        );
    }
}

#[test]
fn an_mmap_table_cut_short_or_with_any_other_magic_is_refused() {
    let data = mmap_table().serialize();
    assert_eq!(MmapTable::deserialize(&data).unwrap(), mmap_table());
    for n in 0..data.len() {
        assert!(
            MmapTable::deserialize(&data[..n]).is_err(),
            "a {n}-byte prefix of a {}-byte table was read",
            data.len()
        );
    }
    for i in 0..4 {
        let mut data = data.clone();
        data[i] ^= 0x20;
        assert_eq!(MmapTable::deserialize(&data).unwrap_err(), "invalid mmap magic", "magic byte {i}");
    }
}

#[test]
fn a_platform_file_cut_short_anywhere_is_refused() {
    let data = platform().serialize();
    assert_eq!(PlatformInfo::deserialize(&data).unwrap(), platform());
    for n in 0..data.len() {
        assert!(
            PlatformInfo::deserialize(&data[..n]).is_err(),
            "a {n}-byte prefix of a {}-byte file was read",
            data.len()
        );
    }
}
