//! The CPU, operating system and C compiler the Nim archive is compiled for.
//!
//! `build_ffi.nims --target:` names the ABI family (posix, msvc, mingw), not a
//! CPU, and Nim compiles for the host CPU with the host C compiler unless it is
//! told otherwise. When the target has the host's CPU and operating system,
//! that is right, and this module adds nothing, so such a build is exactly what
//! it was. That includes targets that differ from `HOST` only in their ABI or C
//! library: `x86_64-pc-windows-gnu` built on an MSVC host (the Ruby recorder's
//! Windows build, which `--target:mingw` already serves) or
//! `x86_64-unknown-linux-musl` on a glibc host. When the CPU or the OS differs
//! (`maturin --zig --target aarch64-unknown-linux-gnu` on x86_64, or
//! `x86_64-apple-darwin` on an ARM Mac), the archive must be compiled for the
//! target, or the link fails on objects of the host's CPU: Nim is given the target
//! CPU and OS (`--cpu:`, `--os:`,
//! https://nim-lang.org/docs/nimc.html#crossminuscompilation) and the target's
//! C compiler, found under the names Cargo build scripts conventionally read
//! (`CC_<target>`, `CC_<target with underscores>`, `TARGET_CC`; the cc crate,
//! https://docs.rs/cc/latest/cc/#external-configuration-via-environment-variables).
//! The host's plain `CC` is NOT used for a cross build: it compiles for the host,
//! which is the failure this module exists to prevent. On macOS the system
//! clang targets either CPU, so when no compiler is named it is used with
//! `-arch`.
//!
//! Everything comes in as arguments (only a compiler path with a space is looked
//! up on disk), so `tests/nim_target.rs` checks every case, and what the real Nim
//! does with the arguments.

use std::path::Path;

/// What Cargo says about the build, from the build script's environment.
pub struct Build<'a> {
    /// `HOST`
    pub host: &'a str,
    /// `TARGET`
    pub target: &'a str,
    /// `CARGO_CFG_TARGET_ARCH`
    pub arch: &'a str,
    /// `CARGO_CFG_TARGET_OS`
    pub os: &'a str,
}

/// The environment variables, in the order they are read, that name the C
/// compiler for `target`.
pub fn compiler_variables(target: &str) -> [String; 3] {
    [
        format!("CC_{target}"),
        format!("CC_{}", target.replace('-', "_")),
        "TARGET_CC".to_string(),
    ]
}

/// The C compiler named for `target`: the first of `compiler_variables` that is
/// not blank, so an empty `CC_<target>` does not hide `TARGET_CC`.
pub fn target_compiler(target: &str, read: impl Fn(&str) -> Option<String>) -> Option<String> {
    let values = compiler_variables(target).into_iter().filter_map(|name| read(&name));
    values.map(|value| value.trim().to_string()).find(|value| !value.is_empty())
}

/// Nim's name for Cargo's `target_arch`. (Not `powerpc64`: Cargo uses that one
/// name for both byte orders, and Nim's names differ.)
fn nim_cpu(arch: &str) -> Option<&'static str> {
    Some(match arch {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "i386",
        "arm" => "arm",
        "riscv64" => "riscv64",
        "loongarch64" => "loongarch64",
        _ => return None,
    })
}

/// The CPU and OS of a target triple, in Cargo's `target_arch` / `target_os`
/// spelling, for comparing `HOST` with the target. Only the parts that decide
/// what code Nim must generate: an `i686` host is `x86`, an `arm64` spelling is
/// `aarch64`, any `-apple-darwin` is `macos`.
pub fn triple_arch_os(triple: &str) -> (String, String) {
    let arch = match triple.split('-').next().unwrap_or_default() {
        "i386" | "i586" | "i686" => "x86".to_string(),
        "arm64" => "aarch64".to_string(),
        a if a.starts_with("armv") || a.starts_with("thumbv") => "arm".to_string(),
        a => a.to_string(),
    };
    let os = if triple.contains("-apple-darwin") {
        "macos"
    } else if triple.contains("-windows") {
        "windows"
    } else if triple.contains("-android") {
        "android"
    } else if triple.contains("-linux") {
        "linux"
    } else if triple.contains("-freebsd") {
        "freebsd"
    } else {
        "unknown"
    };
    (arch, os.to_string())
}

/// Nim's name for Cargo's `target_os` (only the POSIX ones: a Windows target
/// is built through `--target:msvc|mingw`, which this module does not cross).
fn nim_os(os: &str) -> Option<&'static str> {
    Some(match os {
        "linux" => "linux",
        "macos" => "macosx",
        "android" => "android",
        "freebsd" => "freebsd",
        _ => return None,
    })
}

/// Clang's `-arch` name, for a macOS target.
fn darwin_arch(arch: &str) -> Option<&'static str> {
    Some(match arch {
        "x86_64" => "x86_64",
        "aarch64" => "arm64",
        _ => return None,
    })
}

/// The arguments to hand `nim c` (after `build_ffi.nims`'s `--`) so the
/// archive is compiled for the target, given its `target_compiler`. Empty when
/// the target has the host's CPU and OS.
pub fn nim_arguments(build: &Build, compiler: Option<&str>) -> Result<Vec<String>, String> {
    // The triples' own CPU names too: a CPU whose name there is not Cargo's
    // target_arch (riscv64gc, powerpc64le, mips64el) is still the host's.
    let (host_arch, host_os) = triple_arch_os(build.host);
    let same_cpu = host_arch == build.arch || build.host.split('-').next() == build.target.split('-').next();
    if build.host == build.target || (same_cpu && host_os == build.os) {
        return Ok(Vec::new());
    }
    let unsupported = |what: &str| {
        format!(
            "codetracer_trace_writer_nim cannot cross-compile its Nim archive for {} ({what}); \
             build it on a {} host, or link one built there with CODETRACER_TRACE_WRITER_NIM_PREBUILT",
            build.target, build.target
        )
    };
    let cpu = nim_cpu(build.arch).ok_or_else(|| unsupported(&format!("no Nim CPU for target_arch {}", build.arch)))?;
    let os = nim_os(build.os).ok_or_else(|| unsupported(&format!("no Nim OS for target_os {}", build.os)))?;
    let mut args = vec![format!("--cpu:{cpu}"), format!("--os:{os}")];
    let macos = build.os == "macos";
    let compiler = compiler.map(str::trim).filter(|c| !c.is_empty());
    match compiler {
        Some(command) => {
            // One program, no arguments: Nim puts its options straight after the
            // program (`<exe> -c <options> <file>`), so `zig cc -target ...` or
            // `ccache gcc` would become `zig -c ... cc`. A wrapper script is the
            // way to pass a command (what `maturin --zig` sets). A file whose
            // path has a space is one program.
            if command.contains(char::is_whitespace) && !Path::new(command).is_file() {
                return Err(format!(
                    "codetracer_trace_writer_nim: the C compiler for {} is `{command}`. That is no \
                     existing file, so it is read as a command with arguments, and Nim needs one program \
                     here. Correct the path, or put the command in a wrapper script and name the script.",
                    build.target
                ));
            }
            let family = if macos { "clang" } else { "gcc" };
            // Nim's nim.cfg sets `<cpu>.<os>.<cc>.exe` for some targets
            // (`arm64.linux.gcc.exe = "aarch64-linux-gnu-gcc"`), and for a cross
            // build Nim reads that before `<cc>.exe`, so the long name is set.
            args.push(format!("--cc:{family}"));
            args.push(format!("--{cpu}.{os}.{family}.exe:{command}"));
            args.push(format!("--{cpu}.{os}.{family}.linkerexe:{command}"));
        }
        None if macos => args.push("--cc:clang".to_string()),
        None => {
            let [a, b, c] = compiler_variables(build.target);
            return Err(format!(
                "codetracer_trace_writer_nim: cross-compiling for {} needs the target's C compiler: \
                 set {a}, {b} or {c} (as cc-rs reads them; `maturin --zig` sets them). The host's CC \
                 is not used, because it compiles for {}",
                build.target, build.host
            ));
        }
    }
    if macos {
        let arch = darwin_arch(build.arch).ok_or_else(|| unsupported(&format!("no clang -arch for {}", build.arch)))?;
        args.push(format!("--passC:-arch {arch}"));
        args.push(format!("--passL:-arch {arch}"));
    }
    Ok(args)
}
