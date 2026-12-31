//! build.rs's check that every object of the Nim archive is for Cargo's target,
//! on small made-up archives. The real archives are checked by every build, and
//! by the cross builds of `tests/cross_aarch64.sh` and `tests/cross_macos_x86_64.sh`.
#[path = "../archive_target.rs"]
mod archive_target;

use archive_target::{check, Target};

const fn target(triple: &'static str, arch: &'static str, os: &'static str) -> Target<'static> {
    Target {
        triple,
        arch,
        os,
        pointer_width: "64",
        endian: "little",
    }
}
const LINUX_X64: Target = target("x86_64-unknown-linux-gnu", "x86_64", "linux");
const LINUX_ARM: Target = target("aarch64-unknown-linux-gnu", "aarch64", "linux");
const MAC_X64: Target = target("x86_64-apple-darwin", "x86_64", "macos");
const MAC_ARM: Target = target("aarch64-apple-darwin", "aarch64", "macos");
const WINDOWS_X64: Target = target("x86_64-pc-windows-msvc", "x86_64", "windows");
const WINDOWS_ARM: Target = target("aarch64-pc-windows-msvc", "aarch64", "windows");

fn elf(machine: u16) -> Vec<u8> {
    let mut object = b"\x7fELF\x02\x01\x01\0\0\0\0\0\0\0\0\0\x01\0".to_vec();
    object.extend(machine.to_le_bytes());
    object.extend([0; 44]);
    object
}
fn mach_o(cpu: u32) -> Vec<u8> {
    let mut object = vec![0xcf, 0xfa, 0xed, 0xfe];
    object.extend(cpu.to_le_bytes());
    object.extend([0; 24]);
    object
}
fn coff(machine: u16) -> Vec<u8> {
    let mut object = machine.to_le_bytes().to_vec();
    object.extend([0; 18]);
    object
}
fn big_coff(machine: u16) -> Vec<u8> {
    let mut object = vec![0, 0, 0xff, 0xff, 2, 0];
    object.extend(machine.to_le_bytes());
    object.extend([0; 48]);
    object
}
const X64: u32 = 0x0100_0007;
const ARM64: u32 = 0x0100_000c;

/// An archive of these members, each name as it stands in the header.
fn archive(members: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut bytes = b"!<arch>\n".to_vec();
    for (name, data) in members {
        bytes.extend(format!("{name:<16}{:<12}{:<6}{:<6}{:<8}{:<10}`\n", 0, 0, 0, 644, data.len()).bytes());
        bytes.extend(data);
        if data.len() % 2 == 1 {
            bytes.push(b'\n');
        }
    }
    bytes
}
/// A member with a BSD long name, padded with zero bytes as macOS writes it.
fn bsd(name: &str, object: Vec<u8>) -> (String, Vec<u8>) {
    let length = name.len().next_multiple_of(8);
    let mut data = name.as_bytes().to_vec();
    data.resize(length, 0);
    data.extend(object);
    (format!("#1/{length}"), data)
}
fn refused(bytes: &[u8], target: &Target, parts: &[&str]) {
    let message = check(bytes, target).unwrap_err();
    for part in parts {
        assert!(message.contains(part), "`{message}` lacks `{part}`");
    }
}

#[test]
fn an_archive_for_the_target_passes_and_every_object_is_counted() {
    let gnu = |machine| {
        archive(&[
            ("/", vec![0; 5]),
            ("//", b"a_long_member_name.c.o/\n".to_vec()),
            ("/0", elf(machine)),
            ("b.o/", elf(machine)),
        ])
    };
    assert_eq!(check(&gnu(62), &LINUX_X64), Ok(2));
    assert_eq!(check(&gnu(183), &LINUX_ARM), Ok(2));

    let (index, one, two) = (
        bsd("__.SYMDEF SORTED", vec![0; 8]),
        bsd("a_long_member_name.c.o", mach_o(X64)),
        bsd("b.o", mach_o(X64)),
    );
    let mac = [(index.0.as_str(), index.1), (&one.0, one.1), (&two.0, two.1), ("c.o", mach_o(X64))];
    assert_eq!(check(&archive(&mac), &MAC_X64), Ok(3));

    let msvc = [
        ("/", vec![0; 4]),
        ("/", vec![0; 4]),
        ("//", b"nimcache\\long.obj\0".to_vec()),
        ("/0", coff(0x8664)),
        ("b.obj/", big_coff(0x8664)),
    ];
    assert_eq!(check(&archive(&msvc), &WINDOWS_X64), Ok(2));
}

#[test]
fn the_first_object_for_another_processor_is_named() {
    let bytes = archive(&[
        ("//", b"a_long_member_name.c.o/\n".to_vec()),
        ("ok.o/", elf(183)),
        ("/0", elf(62)),
        ("c.o/", elf(40)),
    ]);
    refused(
        &bytes,
        &LINUX_ARM,
        &[
            "`a_long_member_name.c.o` is ELF for x86_64",
            "aarch64-unknown-linux-gnu needs ELF for aarch64",
        ],
    );

    let (name, data) = bsd("nim_module.nim.c.o", mach_o(ARM64));
    let bytes = archive(&[("ok.o", mach_o(X64)), (&name, data)]);
    refused(
        &bytes,
        &MAC_X64,
        &[
            "`nim_module.nim.c.o` is Mach-O for aarch64",
            "x86_64-apple-darwin needs Mach-O for x86_64",
        ],
    );

    refused(
        &archive(&[("a.obj/", coff(0x8664))]),
        &WINDOWS_ARM,
        &["`a.obj` is COFF for x86_64", "needs COFF for aarch64"],
    );
    refused(&archive(&[("a.obj/", big_coff(0x14c))]), &WINDOWS_X64, &["`a.obj` is COFF for x86 "]);
    refused(
        &archive(&[("a.o/", elf(999))]),
        &LINUX_X64,
        &["`a.o` is ELF for an unknown processor (machine 0x3e7"],
    );
}

#[test]
fn the_same_processor_in_another_format_class_or_byte_order_is_refused() {
    refused(
        &archive(&[("a.o/", elf(183))]),
        &MAC_ARM,
        &["`a.o` is ELF for aarch64", "needs Mach-O for aarch64"],
    );
    refused(
        &archive(&[("a.o", mach_o(ARM64))]),
        &LINUX_ARM,
        &["`a.o` is Mach-O for aarch64", "needs ELF for aarch64"],
    );
    let (mut narrow, mut big) = (elf(62), elf(0));
    narrow[4] = 1;
    refused(&archive(&[("a.o/", narrow)]), &LINUX_X64, &["32-bit", "64-bit"]);
    big[5] = 2;
    big[19] = 183;
    refused(&archive(&[("a.o/", big)]), &LINUX_ARM, &["big-endian", "little-endian"]);
}

#[test]
fn what_cannot_be_read_is_an_error() {
    refused(
        &archive(&[("a.o/", elf(62)), ("bitcode.o/", b"BC\xc0\xde\x35\x14\0\0".to_vec())]),
        &LINUX_X64,
        &["`bitcode.o` is in no known object format"],
    );
    refused(
        &archive(&[("a.o/", elf(62)[..19].to_vec())]),
        &LINUX_X64,
        &["`a.o` is in no known object format"],
    );
    refused(&archive(&[("empty.o/", vec![])]), &LINUX_X64, &["`empty.o` is in no known object format"]);
    refused(&archive(&[("/", vec![0; 4])]), &LINUX_X64, &["it holds no object"]);
    // A universal file, and a thin archive, whose objects are elsewhere.
    refused(
        &[0xca, 0xfe, 0xba, 0xbe, 0, 0, 0, 2],
        &MAC_X64,
        &["not a static library for one processor", "ca, fe, ba, be"],
    );
    refused(b"!<thin>\n", &LINUX_X64, &["not a static library"]);
    refused(
        &archive(&[("a.o/", elf(62))]),
        &target("wasm32-unknown-unknown", "wasm32", "unknown"),
        &["no object format known for target wasm32"],
    );
}

#[test]
fn an_archive_cut_short_anywhere_is_an_error() {
    let (name, data) = bsd("a_long_member_name.c.o", mach_o(X64));
    let first = 8 + 60 + data.len();
    let whole = archive(&[(&name, data), ("b.o", mach_o(X64))]);
    assert_eq!(check(&whole, &MAC_X64), Ok(2));
    refused(
        &whole[..whole.len() - 1],
        &MAC_X64,
        &["cut short", "`b.o` should have 32 bytes and has 31", "after 1 object"],
    );
    for length in 0..whole.len() {
        // Between two members nothing is missing that the archive itself tells.
        assert_eq!(check(&whole[..length], &MAC_X64).is_ok(), length == first, "cut to {length} bytes");
    }
    // A long name outside its member or outside the name table.
    refused(&archive(&[("#1/99", mach_o(X64))]), &MAC_X64, &["a long name longer than its member"]);
    refused(&archive(&[("/7", elf(62))]), &LINUX_X64, &["a long name outside the name table"]);
}
