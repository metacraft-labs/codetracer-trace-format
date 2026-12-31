//! Is every object in a static library for Cargo's target?
//!
//! A release cross-builds wheels it cannot run, so an archive made for the
//! building machine would show up only at a user's. build.rs therefore reads
//! the header of every object in the archive it is about to link, built here or
//! prebuilt, and stops the build when one is for another processor or in another
//! object format. What this module cannot read is an error too, never a pass.
//!
//! Formats: `ar` archives with GNU, BSD (macOS `libtool`) or MSVC member names,
//! holding ELF, Mach-O or COFF objects.
//!
//! Pure, so `tests/archive_target.rs` checks it with small made-up archives.

use std::fmt;

/// The target as Cargo's `CARGO_CFG_TARGET_*` variables name it.
pub struct Target<'a> {
    /// `TARGET`, for the messages
    pub triple: &'a str,
    pub arch: &'a str,
    pub os: &'a str,
    /// `32` or `64`
    pub pointer_width: &'a str,
    /// `little` or `big`
    pub endian: &'a str,
}

/// Cargo's `target_arch`, and that processor's number in ELF (`e_machine`),
/// Mach-O (`cputype`) and COFF (`Machine`); 0 where the format has none here.
const PROCESSORS: &[(&str, u32, u32, u32)] = &[
    ("x86_64", 62, 0x0100_0007, 0x8664),
    ("x86", 3, 7, 0x014c),
    ("aarch64", 183, 0x0100_000c, 0xaa64),
    ("arm", 40, 12, 0x01c4),
    ("riscv64", 243, 0, 0),
    ("riscv32", 243, 0, 0),
    ("loongarch64", 258, 0, 0),
    ("powerpc64", 21, 0, 0),
    ("powerpc", 20, 0, 0),
    ("s390x", 22, 0, 0),
    ("mips", 8, 0, 0),
    ("mips64", 8, 0, 0),
    ("sparc64", 43, 0, 0),
];

/// What an object's header says it is, or what the target needs.
#[derive(PartialEq, Clone, Copy)]
enum Kind {
    Elf { machine: u32, bits: u8, big_endian: bool },
    MachO { machine: u32 },
    Coff { machine: u32 },
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let (format, machine, found) = match *self {
            Kind::Elf { machine, .. } => ("ELF", machine, PROCESSORS.iter().find(|p| p.1 == machine)),
            Kind::MachO { machine } => ("Mach-O", machine, PROCESSORS.iter().find(|p| p.2 == machine)),
            Kind::Coff { machine } => ("COFF", machine, PROCESSORS.iter().find(|p| p.3 == machine)),
        };
        match found {
            Some(processor) => write!(f, "{format} for {}", processor.0)?,
            None => write!(f, "{format} for an unknown processor")?,
        }
        write!(f, " (machine {machine:#x}")?;
        if let Kind::Elf { bits, big_endian, .. } = *self {
            write!(f, ", {bits}-bit, {}-endian", if big_endian { "big" } else { "little" })?;
        }
        write!(f, ")")
    }
}

/// The object kind `target` links.
fn wanted(target: &Target) -> Result<Kind, String> {
    let unknown = || format!("no object format known for target {} ({}, {})", target.triple, target.arch, target.os);
    let &(_, elf, mach_o, coff) = PROCESSORS.iter().find(|p| p.0 == target.arch).ok_or_else(unknown)?;
    let kind = match target.os {
        "windows" => Kind::Coff { machine: coff },
        "macos" | "ios" | "tvos" | "watchos" | "visionos" => Kind::MachO { machine: mach_o },
        _ => Kind::Elf {
            machine: elf,
            bits: if target.pointer_width == "64" { 64 } else { 32 },
            big_endian: target.endian == "big",
        },
    };
    match kind {
        Kind::Coff { machine: 0 } | Kind::MachO { machine: 0 } => Err(unknown()),
        kind => Ok(kind),
    }
}

/// Reads an object's header. `None`: too short, or in no format known here.
fn kind_of(object: &[u8]) -> Option<Kind> {
    let half = |at: usize, big: bool| -> Option<u32> {
        let b: [u8; 2] = object.get(at..at + 2)?.try_into().ok()?;
        Some(u32::from(if big { u16::from_be_bytes(b) } else { u16::from_le_bytes(b) }))
    };
    match object.get(..4)? {
        // e_ident: class at 4, byte order at 5; e_machine at 18.
        [0x7f, b'E', b'L', b'F'] => {
            let bits = match object.get(4)? {
                1 => 32,
                2 => 64,
                _ => return None,
            };
            let big_endian = match object.get(5)? {
                1 => false,
                2 => true,
                _ => return None,
            };
            Some(Kind::Elf {
                machine: half(18, big_endian)?,
                bits,
                big_endian,
            })
        }
        // MH_MAGIC and MH_MAGIC_64, little-endian (every current Apple target); cputype at 4.
        [0xce | 0xcf, 0xfa, 0xed, 0xfe] => Some(Kind::MachO {
            machine: half(4, false)? | (half(6, false)? << 16),
        }),
        // COFF with an extended header (/bigobj, /GL, import objects): Machine at 6.
        [0, 0, 0xff, 0xff] => Some(Kind::Coff { machine: half(6, false)? }),
        // Plain COFF has no magic, only Machine at 0 of a 20-byte header.
        _ => {
            let machine = half(0, false)?;
            (object.len() >= 20 && PROCESSORS.iter().any(|p| p.3 != 0 && p.3 == machine)).then_some(Kind::Coff { machine })
        }
    }
}

/// Members that hold the archive's index or its long names, not an object.
fn is_index(name: &str) -> bool {
    matches!(name, "/" | "//" | "/SYM64/" | "/<ECSYMBOLS>/" | "/<XFGHASHMAP>/")
        || matches!(name, "__.SYMDEF" | "__.SYMDEF SORTED" | "__.SYMDEF_64" | "__.SYMDEF_64 SORTED")
}

/// Checks every object of `archive` (a static library's bytes) against `target`.
/// Returns how many it checked, or a message naming the first that is wrong.
pub fn check(archive: &[u8], target: &Target) -> Result<usize, String> {
    const MAGIC: &[u8] = b"!<arch>\n";
    const HEADER: usize = 60;
    let wanted = wanted(target)?;
    if !archive.starts_with(MAGIC) {
        let start = &archive[..archive.len().min(8)];
        return Err(format!(
            "not a static library for one processor (an `ar` archive): it starts with {start:02x?}"
        ));
    }
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).trim_end_matches(['\0', ' ']).to_string();
    let mut long_names: &[u8] = &[];
    let mut objects = 0;
    let mut at = MAGIC.len();
    while at < archive.len() {
        let cut = |what: &str| format!("damaged or cut short: {what} at byte {at}, after {objects} object(s)");
        // Name 0..16, size 48..58, then the two bytes "`\n".
        let header = archive
            .get(at..at + HEADER)
            .filter(|h| h.ends_with(b"`\n"))
            .ok_or_else(|| cut("no whole member header"))?;
        let mut name = text(&header[..16]);
        let size: usize = text(&header[48..58]).parse().map_err(|_| cut("no member size"))?;
        let start = at + HEADER;
        let mut data = start
            .checked_add(size)
            .and_then(|end| archive.get(start..end))
            .ok_or_else(|| cut(&format!("member `{name}` should have {size} bytes and has {}", archive.len() - start)))?;
        if let Some(length) = name.strip_prefix("#1/") {
            // BSD: the name is the first bytes of the data.
            let length: usize = length.parse().map_err(|_| cut("no length of a long name"))?;
            name = text(data.get(..length).ok_or_else(|| cut("a long name longer than its member"))?);
            data = &data[length..];
        } else if let Some(offset) = name.strip_prefix('/').and_then(|n| n.parse::<usize>().ok()) {
            // GNU and MSVC: the name is in the `//` member, ended by "/\n" or a zero byte.
            let rest = long_names.get(offset..).ok_or_else(|| cut("a long name outside the name table"))?;
            name = text(rest.split(|b| matches!(b, b'\n' | 0)).next().unwrap_or_default());
        }
        if name == "//" {
            long_names = data;
        } else if !is_index(&name) {
            objects += 1;
            let name = name.trim_end_matches('/');
            let found = kind_of(data).ok_or_else(|| {
                let start = &data[..data.len().min(8)];
                format!(
                    "object `{name}` is in no known object format (it starts with {start:02x?}); {} needs {wanted}",
                    target.triple
                )
            })?;
            if found != wanted {
                return Err(format!("object `{name}` is {found}; {} needs {wanted}", target.triple));
            }
        }
        // Members start at even bytes.
        at = start + size + size % 2;
    }
    if objects == 0 {
        return Err("it holds no object".to_string());
    }
    Ok(objects)
}
