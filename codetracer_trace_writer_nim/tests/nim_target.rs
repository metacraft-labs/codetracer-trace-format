//! What build.rs hands Nim for each kind of build, and which C compiler the real
//! Nim then calls (with stubs in the compilers' place).
//! The cross build itself, compiled and RUN on another CPU, is
//! `tests/cross_aarch64.sh`.
#[path = "../nim_target.rs"]
mod nim_target;

use nim_target::{compiler_variables, nim_arguments, target_compiler, Build};

const LINUX_X64: &str = "x86_64-unknown-linux-gnu";
const LINUX_ARM: &str = "aarch64-unknown-linux-gnu";
const MAC_ARM: &str = "aarch64-apple-darwin";
const MAC_X64: &str = "x86_64-apple-darwin";

fn build<'a>(host: &'a str, target: &'a str, arch: &'a str, os: &'a str) -> Build<'a> {
    Build { host, target, arch, os }
}

#[test]
fn a_target_with_the_hosts_cpu_and_os_passes_nothing_even_with_another_abi() {
    // The Ruby recorder's Windows build: windows-gnu on an MSVC host, served by --target:mingw.
    assert_eq!(
        nim_arguments(&build("x86_64-pc-windows-msvc", "x86_64-pc-windows-gnu", "x86_64", "windows"), None),
        Ok(vec![])
    );
    // musl on a glibc host of the same CPU.
    assert_eq!(
        nim_arguments(&build(LINUX_X64, "x86_64-unknown-linux-musl", "x86_64", "linux"), None),
        Ok(vec![])
    );
    // The same where the triple's CPU name is not Cargo's target_arch.
    for (cpu, arch) in [("riscv64gc", "riscv64"), ("powerpc64le", "powerpc64")] {
        let (host, target) = (format!("{cpu}-unknown-linux-gnu"), format!("{cpu}-unknown-linux-musl"));
        assert_eq!(nim_arguments(&build(&host, &target, arch, "linux"), None), Ok(vec![]), "{target}");
    }
    // The other byte order is another CPU, though Cargo's target_arch is the same.
    let other = build("powerpc64le-unknown-linux-gnu", "powerpc64-unknown-linux-gnu", "powerpc64", "linux");
    assert!(nim_arguments(&other, None).is_err());
}

#[test]
fn an_empty_compiler_variable_does_not_hide_a_later_one() {
    let read = |name: &str| match name {
        "CC_aarch64_unknown_linux_gnu" => Some(" ".to_string()),
        "TARGET_CC" => Some("/w/bin/zigcc".to_string()),
        _ => None,
    };
    assert_eq!(target_compiler(LINUX_ARM, read).as_deref(), Some("/w/bin/zigcc"));
    assert_eq!(target_compiler(LINUX_ARM, |_| Some(String::new())), None);
}

#[test]
fn host_triples_are_read_as_cpu_and_os() {
    use nim_target::triple_arch_os;
    for (triple, arch, os) in [
        (LINUX_X64, "x86_64", "linux"),
        (MAC_ARM, "aarch64", "macos"),
        ("i686-pc-windows-msvc", "x86", "windows"),
        ("armv7-unknown-linux-gnueabihf", "arm", "linux"),
        ("aarch64-linux-android", "aarch64", "android"),
    ] {
        assert_eq!(triple_arch_os(triple), (arch.to_string(), os.to_string()), "{triple}");
    }
}

#[test]
fn a_native_build_passes_nothing_whatever_the_environment_says() {
    for (t, arch, os) in [
        (LINUX_X64, "x86_64", "linux"),
        (MAC_ARM, "aarch64", "macos"),
        ("x86_64-pc-windows-msvc", "x86_64", "windows"),
        // Triples whose CPU part is not Cargo's target_arch spelling.
        ("riscv64gc-unknown-linux-gnu", "riscv64", "linux"),
        ("powerpc64le-unknown-linux-gnu", "powerpc64", "linux"),
    ] {
        assert_eq!(nim_arguments(&build(t, t, arch, os), None), Ok(vec![]));
        assert_eq!(nim_arguments(&build(t, t, arch, os), Some("/x/zigcc")), Ok(vec![]));
    }
}

#[test]
fn linux_aarch64_from_x64_gets_the_target_cpu_os_and_compiler() {
    let args = nim_arguments(&build(LINUX_X64, LINUX_ARM, "aarch64", "linux"), Some("/w/bin/zigcc")).unwrap();
    assert_eq!(
        args,
        [
            "--cpu:arm64",
            "--os:linux",
            "--cc:gcc",
            "--arm64.linux.gcc.exe:/w/bin/zigcc",
            "--arm64.linux.gcc.linkerexe:/w/bin/zigcc"
        ]
    );
}

#[test]
fn a_compiler_command_with_arguments_is_refused_since_nim_needs_one_program() {
    // Nim runs `<exe> -c <options> <file>`: `zig cc ...` would become `zig -c ... cc ...`.
    for command in ["zig cc -target aarch64-linux-gnu", "ccache gcc", "/no such folder/cc"] {
        let err = nim_arguments(&build(LINUX_X64, LINUX_ARM, "aarch64", "linux"), Some(command)).unwrap_err();
        assert!(
            err.contains("no existing file") && err.contains("wrapper script") && err.contains(command),
            "{err}"
        );
    }
}

#[test]
fn a_linux_cross_build_without_a_target_compiler_is_refused_by_name() {
    let err = nim_arguments(&build(LINUX_X64, LINUX_ARM, "aarch64", "linux"), None).unwrap_err();
    for name in compiler_variables(LINUX_ARM) {
        assert!(err.contains(&name), "{err} should name {name}");
    }
    assert!(err.contains("CC_aarch64_unknown_linux_gnu"), "{err}");
    // A blank variable is no compiler either.
    assert!(nim_arguments(&build(LINUX_X64, LINUX_ARM, "aarch64", "linux"), Some("  ")).is_err());
}

#[test]
fn macos_x64_from_an_arm_mac_uses_clang_with_the_target_arch() {
    assert_eq!(
        nim_arguments(&build(MAC_ARM, MAC_X64, "x86_64", "macos"), None).unwrap(),
        ["--cpu:amd64", "--os:macosx", "--cc:clang", "--passC:-arch x86_64", "--passL:-arch x86_64"]
    );
    assert_eq!(
        nim_arguments(&build(MAC_X64, MAC_ARM, "aarch64", "macos"), Some("/usr/bin/clang")).unwrap(),
        [
            "--cpu:arm64",
            "--os:macosx",
            "--cc:clang",
            "--arm64.macosx.clang.exe:/usr/bin/clang",
            "--arm64.macosx.clang.linkerexe:/usr/bin/clang",
            "--passC:-arch arm64",
            "--passL:-arch arm64"
        ]
    );
}

#[test]
fn targets_this_cannot_cross_are_refused_with_the_way_out() {
    for (target, arch, os) in [
        ("aarch64-pc-windows-msvc", "aarch64", "windows"),
        ("wasm32-unknown-unknown", "wasm32", "unknown"),
        ("s390x-unknown-linux-gnu", "s390x", "linux"),
        // Cargo says powerpc64 for both byte orders; Nim's names differ.
        ("powerpc64le-unknown-linux-gnu", "powerpc64", "linux"),
    ] {
        let err = nim_arguments(&build(LINUX_X64, target, arch, os), Some("cc")).unwrap_err();
        assert!(err.contains(target) && err.contains("CODETRACER_TRACE_WRITER_NIM_PREBUILT"), "{err}");
    }
}

#[test]
fn the_compiler_variables_are_read_in_the_cc_crate_order() {
    assert_eq!(
        compiler_variables(LINUX_ARM),
        ["CC_aarch64-unknown-linux-gnu", "CC_aarch64_unknown_linux_gnu", "TARGET_CC"]
    );
}

/// Comparing arguments cannot show what Nim does with them: `--gcc.exe:` looked
/// right and was ignored, because Nim's own nim.cfg names a compiler for
/// arm64.linux. So run the real Nim, with stubs that note who was called.
#[cfg(unix)]
#[test]
fn the_real_nim_calls_the_target_compiler_it_was_given() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;
    use std::{env, fs};

    // Nim's host, not this test's: under qemu-user or Rosetta they differ.
    let version = Command::new("nim").arg("--version").output().expect("this test needs `nim` on PATH");
    let version = String::from_utf8_lossy(&version.stdout).into_owned();
    let hosts = [
        ("Linux: amd64", LINUX_X64),
        ("Linux: arm64", LINUX_ARM),
        ("MacOSX: arm64", MAC_ARM),
        ("MacOSX: amd64", MAC_X64),
    ];
    let host = hosts
        .iter()
        .find(|(name, _)| version.contains(name))
        .unwrap_or_else(|| panic!("unknown Nim host: {version}"))
        .1;

    let dir = tempfile::tempdir().unwrap();
    // With a space, as in "/Users/x/My Tools/cc".
    let bin = dir.path().join("my bin");
    fs::create_dir(&bin).unwrap();
    // Each stub notes its name and arguments and writes an empty output file.
    let stub = "#!/bin/sh\necho \"${0##*/} $*\" >>\"$STUB_LOG\"\nfor a; do [ \"$o\" = -o ] && : >\"$a\"; o=$a; done\nexit 0\n";
    let named = ["gcc", "cc", "clang", "aarch64-linux-gnu-gcc", "riscv64-linux-gnu-gcc", "ar", "llvm-ar"];
    for name in named.into_iter().chain(["the-target-cc"]) {
        fs::write(bin.join(name), stub).unwrap();
        fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = env::join_paths([bin.clone()].into_iter().chain(env::split_paths(&env::var_os("PATH").unwrap()))).unwrap();
    fs::write(dir.path().join("m.nim"), "echo 1\n").unwrap();

    let given = bin.join("the-target-cc").display().to_string();
    let cases = [
        // nim.cfg names a compiler of its own for these two.
        (LINUX_ARM, "aarch64", "linux", Some(given.as_str()), "the-target-cc", ""),
        (
            "riscv64gc-unknown-linux-gnu",
            "riscv64",
            "linux",
            Some(given.as_str()),
            "the-target-cc",
            "",
        ),
        (LINUX_X64, "x86_64", "linux", Some(given.as_str()), "the-target-cc", ""),
        (MAC_X64, "x86_64", "macos", Some(given.as_str()), "the-target-cc", "-arch x86_64"),
        (MAC_X64, "x86_64", "macos", None, "clang", "-arch x86_64"),
        (MAC_ARM, "aarch64", "macos", Some(given.as_str()), "the-target-cc", "-arch arm64"),
        (MAC_ARM, "aarch64", "macos", None, "clang", "-arch arm64"),
    ];
    let mut foreign = 0;
    for (number, (target, arch, os, compiler, called, option)) in cases.into_iter().enumerate() {
        let args = nim_arguments(&build(host, target, arch, os), compiler).unwrap();
        if args.is_empty() {
            continue; // the host's own CPU and OS
        }
        foreign += 1;
        let log = dir.path().join(format!("{number}.log"));
        let run = Command::new("nim")
            .args(["c", "--app:staticlib", "--hints:off"])
            .arg(format!("--nimcache:{}", dir.path().join(format!("cache{number}")).display()))
            .args(&args)
            .arg(format!("-o:{}", dir.path().join(format!("{number}.a")).display()))
            .arg(dir.path().join("m.nim"))
            .env("PATH", &path)
            .env("STUB_LOG", &log)
            .output()
            .unwrap();
        assert!(
            run.status.success(),
            "{target}: {}{}",
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr)
        );
        let log = fs::read_to_string(&log).unwrap();
        let compiles: Vec<&str> = log.lines().filter(|line| line.contains(" -c ")).collect();
        assert!(!compiles.is_empty(), "{target}: Nim called no compiler:\n{log}");
        for line in &compiles {
            assert!(
                line.starts_with(&format!("{called} ")) && line.contains(option),
                "{target}: expected {called} {option}, got: {line}"
            );
        }
        println!("{target} with {compiler:?}: {called} called {} times", compiles.len());
    }
    assert!(foreign >= 4, "only {foreign} foreign targets checked from {host}");
}
