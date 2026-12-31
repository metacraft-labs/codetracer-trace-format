//! Builds the Nim `codetracer-trace-format-nim` static library and links it.
//!
//! The Nim FFI library (`codetracer_trace_writer_ffi.nim`) is compiled to a
//! native static library at build time -- it is **not** a committed
//! artifact. The compile is the Nim repository's own: `build_ffi.nims`, the
//! script its nimble tasks and its `trace-writer-ffi` Nix package run too.
//! This crate passes only what is particular to this build (output path,
//! nimcache, target ABI, dependency `--path:`s, the `zstd.h` directory) and
//! never the flags that decide how the library behaves -- a copy of those
//! drifts, and every recorder links this archive. The archive reports its
//! configuration (`build_config()`), which `tests/the_archive_is_the_librarys_own_build.rs`
//! checks.
//!
//! `CODETRACER_TRACE_WRITER_NIM_PREBUILT=<prefix>` links an archive built
//! elsewhere instead -- a Nix consumer's `trace-writer-ffi` package output,
//! laid out `<prefix>/lib/libcodetracer_trace_writer.a` (or
//! `codetracer_trace_writer.lib` for MSVC) and
//! `<prefix>/include/codetracer_trace_writer.h`. Nothing is compiled and no
//! Nim toolchain is needed.
//!
//! A cross build (Cargo's `TARGET` is not its `HOST`, as in `maturin --zig
//! --target aarch64-unknown-linux-gnu`) compiles the archive for the target:
//! Nim gets the target's CPU and OS and the target's C compiler from
//! `CC_<target>` / `CC_<target_with_underscores>` / `TARGET_CC` (on macOS the
//! system clang with `-arch` when none is set). Without them Nim would compile
//! for the host and the link would fail on the host's objects; a Linux cross
//! build with none of those set is refused by name. A build whose target has
//! the host's CPU and OS (a native build, but also windows-gnu on an MSVC host
//! or musl on a glibc host) passes Nim nothing more than before. A prebuilt
//! archive needs none of this. `nim_target.rs` holds the rule.
//!
//! Whichever way the archive came, every object in it must be for Cargo's
//! target, or the build stops and names the first that is not
//! (`archive_target.rs`). A recorder's release cross-builds wheels it cannot
//! run, so nothing later would notice.
//!
//! For macOS the Nim objects get the deployment target Rust uses (asked of
//! rustc, which honours `MACOSX_DEPLOYMENT_TARGET`). Otherwise clang takes the
//! SDK's version, and the archive needs a newer macOS than the crate says.
//!
//! libzstd (which the Nim CTFS code links) is supplied by the `zstd-sys`
//! crate dependency: it builds libzstd from source with the active
//! toolchain (MSVC-clean on Windows) and exposes `DEP_ZSTD_ROOT`, where the
//! matching `zstd.h` lives.

use std::collections::hash_map::DefaultHasher;
use std::env;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::process::Command;

mod archive_target;
mod msvc_runtime;
mod nim_target;
mod nimcache_path;

/// Recursively collect the Nim source files under `dir` (`.nim` / `.nims` /
/// `.cfg` / `.nimble`, and the `.c` / `.h` files they `{.compile.}`), skipping VCS and build-output directories. Used to make
/// this crate rebuild when the SIBLING `codetracer-trace-format-nim` sources
/// change — see the call site for why Cargo would otherwise miss them.
fn collect_nim_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            // Never descend into VCS metadata or Nim/Cargo build output — those
            // change on every build and would defeat the cache key below.
            if name == ".git" || name == "nimcache" || name == "target" {
                continue;
            }
            collect_nim_sources(&path, out);
        } else if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
            if matches!(ext, "nim" | "nims" | "cfg" | "nimble" | "c" | "h") {
                out.push(path);
            }
        }
    }
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR is set by Cargo"));
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR is set by Cargo"));
    let windows = env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows");
    // `msvc` vs `gnu` on Windows: the Nim objects must match the ABI of the
    // consuming Rust crate. The MSVC target needs `--cc:vcc` and a `.lib`;
    // the `x86_64-pc-windows-gnu` target (used by e.g. the Ruby recorder to
    // match MSYS2 Ruby) needs MinGW gcc and a `.a`.
    let msvc = windows && env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc");
    // Cargo's CRT choice is part of the foreign-host ABI, not a change to
    // the producer's heap/thread policy or its standalone defaults.
    let runtime_argument = msvc_runtime::compiler_argument(msvc, &env::var("CARGO_CFG_TARGET_FEATURE").unwrap_or_default());
    println!("cargo:rerun-if-changed=msvc_runtime.rs");
    let lib_name = if msvc {
        "codetracer_trace_writer.lib"
    } else {
        "libcodetracer_trace_writer.a"
    };

    println!("cargo:rerun-if-env-changed=CODETRACER_TRACE_WRITER_NIM_PREBUILT");
    if let Some(prefix) = env::var_os("CODETRACER_TRACE_WRITER_NIM_PREBUILT") {
        let prefix = PathBuf::from(prefix);
        let lib_dir = prefix.join("lib");
        let archive = lib_dir.join(lib_name);
        let header = prefix.join("include").join("codetracer_trace_writer.h");
        assert!(
            archive.is_file() && header.is_file(),
            "CODETRACER_TRACE_WRITER_NIM_PREBUILT={} must hold lib/{} and \
             include/codetracer_trace_writer.h (the layout of the Nim repository's \
             `trace-writer-ffi` package)",
            prefix.display(),
            lib_name,
        );
        assert_is_for_the_target(&archive);
        assert_reports_its_build(&archive);
        println!("cargo:rerun-if-changed=build.rs");
        println!("cargo:rerun-if-changed={}", archive.display());
        println!("cargo:rerun-if-changed={}", header.display());
        println!("cargo:rustc-link-search=native={}", lib_dir.display());
        emit_link_libs(msvc);
        return;
    }

    // --- locate the Nim sources ------------------------------------------
    // Default: the `codetracer-trace-format-nim` sibling repo. Override with
    // CODETRACER_TRACE_FORMAT_NIM_DIR for non-standard checkouts.
    let nim_repo = env::var("CODETRACER_TRACE_FORMAT_NIM_DIR").map(PathBuf::from).unwrap_or_else(|_| {
        manifest_dir
            .parent() // codetracer-trace-format
            .and_then(|p| p.parent()) // workspace root
            .map(|p| p.join("codetracer-trace-format-nim"))
            .unwrap_or_else(|| PathBuf::from("../../codetracer-trace-format-nim"))
    });
    let nim_src = nim_repo.join("src");
    let ffi_entry = nim_src.join("codetracer_trace_writer_ffi.nim");
    assert!(
        ffi_entry.is_file(),
        "Nim FFI entry point not found at {} -- is the codetracer-trace-format-nim \
         repo checked out as a sibling? (override with CODETRACER_TRACE_FORMAT_NIM_DIR)",
        ffi_entry.display(),
    );

    // --- track the Nim sources so a change on that side forces a rebuild --
    // `nim_src` lives in the SIBLING `codetracer-trace-format-nim` repo, which
    // Cargo does not track: it fingerprints only this crate's own files. So
    // when only the Nim sources advance (e.g. the meta.dat writer moving from
    // schema v3 to v4) but nothing in this crate changes, Cargo would consider
    // the build script fresh, SKIP it, and relink the statically-cached Nim
    // library compiled from the OLD sources — a recorder would then keep
    // emitting the old format against a decoder that has moved on. Emit
    // `rerun-if-changed` for every Nim source file so any such change re-runs
    // this script, and fold a content hash of those sources into the nimcache
    // key below so a stale nimcache is never reused across a source change.
    println!("cargo:rerun-if-env-changed=CODETRACER_TRACE_FORMAT_NIM_DIR");
    let mut nim_sources = Vec::new();
    collect_nim_sources(&nim_src, &mut nim_sources);
    nim_sources.sort();
    nim_sources.dedup();
    let mut nim_src_hasher = DefaultHasher::new();
    for src in &nim_sources {
        println!("cargo:rerun-if-changed={}", src.display());
        src.to_string_lossy().hash(&mut nim_src_hasher);
        if let Ok(bytes) = fs::read(src) {
            bytes.hash(&mut nim_src_hasher);
        }
    }
    // The build script decides the flags, so a change to it is a change to
    // the objects too.
    if let Ok(bytes) = fs::read(nim_repo.join("build_ffi.nims")) {
        bytes.hash(&mut nim_src_hasher);
    }
    // The target's CPU, OS and C compiler (empty unless the target's CPU or OS
    // is not the host's; see nim_target.rs). Computed here, on the compile path
    // only, so a prebuilt archive needs no target compiler, and folded into the
    // nimcache key: objects from another target compiler are never reused.
    let host = env::var("HOST").expect("HOST is set by Cargo");
    let target_triple = env::var("TARGET").expect("TARGET is set by Cargo");
    for name in nim_target::compiler_variables(&target_triple) {
        println!("cargo:rerun-if-env-changed={name}");
    }
    let compiler = nim_target::target_compiler(&target_triple, |name| env::var(name).ok());
    let target_arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let build = nim_target::Build {
        host: &host,
        target: &target_triple,
        arch: &target_arch,
        os: &target_os,
    };
    let cross_arguments = nim_target::nim_arguments(&build, compiler.as_deref()).unwrap_or_else(|message| panic!("{message}"));
    // Only a cross build changes the key, so a native build keeps its nimcache.
    if !cross_arguments.is_empty() {
        cross_arguments.hash(&mut nim_src_hasher);
    }
    // clang reads it from the environment, where Nim does not see a change, so
    // it is part of the nimcache key too.
    println!("cargo:rerun-if-env-changed=MACOSX_DEPLOYMENT_TARGET");
    let macos_version = (target_os == "macos").then(|| macos_deployment_target(&target_triple));
    if let Some(version) = &macos_version {
        version.hash(&mut nim_src_hasher);
    }
    let nim_src_hash = nim_src_hasher.finish();

    // --- choose a short nimcache directory -------------------------------
    // When the nimcache sits inside a deeply nested OUT_DIR (e.g. a napi-rs
    // build: <repo>/crates/<x>/target/<triple>/release/build/<hash>/out),
    // Nim's per-file C compiler invocations fail with C1083 "cannot open
    // source file" -- Nim falls back to relative source paths that the C
    // compiler resolves against a different working directory. Keeping the
    // nimcache in a short directory under the system temp dir avoids that.
    // The directory is keyed by a deterministic hash of OUT_DIR so each
    // cargo build unit gets its own cache and incremental reuse still works.
    let cache_identity = msvc_runtime::cache_identity(&out_dir, nim_src_hash, runtime_argument);
    // Cargo otherwise considers the build script fresh after an operator moves
    // scratch off a full volume. Include the host's temp-dir inputs, including
    // GetTempPath2's SYSTEMTEMP on Windows, and the fallback's SystemRoot.
    for name in ["TMPDIR", "TMP", "TEMP", "USERPROFILE", "SYSTEMTEMP", "SystemRoot"] {
        println!("cargo:rerun-if-env-changed={name}");
    }
    println!("cargo:rerun-if-changed=nimcache_path.rs");
    let temp = env::temp_dir();
    #[cfg(windows)]
    let fallback = PathBuf::from(env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into())).join("Temp");
    #[cfg(not(windows))]
    let fallback = PathBuf::from("/tmp");
    let (nimcache, used_fallback) = nimcache_path::select(&temp, &fallback, cache_identity);
    if used_fallback {
        // stderr is intentional: raw build-script invocations must explain the
        // fallback too, while Cargo surfaces the warning in normal builds.
        let warning = format!(
            "Nim FFI temporary directory {} exceeds the {}-unit nimcache path budget; using {} instead (choose a shorter TMPDIR/TEMP to move scratch)",
            temp.display(), nimcache_path::MAX_CACHE_PATH, nimcache.display(),
        );
        eprintln!("warning: {warning}");
        println!("cargo:warning={warning}");
    }

    // --- resolve the Nim sources' nimble dependencies --------------------
    // `codetracer-trace-format-nim`'s `.nimble` declares `requires` entries
    // (`results`, `stew`, ...) that the FFI sources import. A bare `nim c`
    // (which is what build_ffi.nims runs) only finds those packages once
    // they are installed under the global nimble pkg dir -- a fresh checkout
    // has none of them, so `nim c` fails with `cannot open file: results`.
    //
    // `nimble install --depsOnly -y`, run in the nim repo directory, reads
    // that `.nimble` and installs exactly the declared dependencies into the
    // global nimble store (where `nim`'s default `nimblePath` then resolves
    // them). It is idempotent: already-satisfied requirements are a no-op,
    // so it is safe to run on every build. This mirrors the pattern the
    // sibling `codetracer-native-recorder` Justfile uses for its Nim FFI
    // libraries (`ct_interpose`). `nimble` ships with the Nim toolchain.
    // ``CODETRACER_TRACE_FORMAT_NIM_SKIP_NIMBLE_INSTALL=1`` skips the
    // ``nimble install --depsOnly`` step, which is impossible in a
    // Nix sandbox (no network) and not needed when the caller already
    // arranged for the .nimble's ``requires`` packages (stew, results)
    // to be on Nim's path via ``--nim-path`` flags or
    // ``CODETRACER_TRACE_FORMAT_NIM_EXTRA_PATHS``.
    //
    // The install is also skipped under the coupled entry runtime
    // (``ENTRY_NIM_RUNTIME_AUTHORITY`` set). There ``NIMBLE_DIR`` names the
    // runtime's own `.nimble`, which its constructor already filled with the
    // requirements and then sealed. Nimble rewrites that directory's
    // `nimbledata2.json` even when there is nothing to install, so the next
    // runtime acquisition would refuse the runtime because a sealed member
    // changed. The conformance suite (codetracer-trace-format-conformance)
    // builds this crate inside that runtime, and its C ABI parity check and
    // entry gate skip the install for the same reason.
    println!("cargo:rerun-if-env-changed=CODETRACER_TRACE_FORMAT_NIM_SKIP_NIMBLE_INSTALL");
    println!("cargo:rerun-if-env-changed=CODETRACER_TRACE_FORMAT_NIM_EXTRA_PATHS");
    println!("cargo:rerun-if-env-changed=ENTRY_NIM_RUNTIME_AUTHORITY");
    if env::var_os("CODETRACER_TRACE_FORMAT_NIM_SKIP_NIMBLE_INSTALL").is_none() && env::var_os("ENTRY_NIM_RUNTIME_AUTHORITY").is_none() {
        let nimble_status = Command::new("nimble")
            .arg("install")
            .arg("--depsOnly")
            .arg("-y")
            .current_dir(&nim_repo)
            .status()
            .expect(
                "failed to run `nimble` -- it ships with the Nim toolchain and \
                 must be on PATH alongside `nim`",
            );
        assert!(
            nimble_status.success(),
            "`nimble install --depsOnly -y` failed in {} -- could not resolve \
             the Nim FFI library's nimble dependencies",
            nim_repo.display(),
        );
    }

    // --- build the Nim static library ------------------------------------
    // Through the Nim repository's own build script, so the flags that decide
    // how the library behaves (`--threads:off`, `--mm:arc`, the NimMain
    // prefix, ...) are the library's and cannot drift from them here. It runs
    // under plain `nim`, so it needs neither `nimble` nor a network.
    let build_script = nim_repo.join("build_ffi.nims");
    assert!(
        build_script.is_file(),
        "{} not found -- this crate builds the Nim archive with the Nim \
         repository's own build script; update the codetracer-trace-format-nim \
         checkout (CODETRACER_TRACE_FORMAT_NIM_DIR), or link a prebuilt archive \
         with CODETRACER_TRACE_WRITER_NIM_PREBUILT",
        build_script.display(),
    );
    println!("cargo:rerun-if-changed={}", build_script.display());
    // MSVC's linker resolves `static=codetracer_trace_writer` to
    // `codetracer_trace_writer.lib`; the GNU/Unix `ar` to
    // `libcodetracer_trace_writer.a`. The lib itself goes to OUT_DIR.
    let lib_path = out_dir.join(lib_name);
    // `msvc` vs `mingw` on Windows: the Nim objects must match the ABI of the
    // consuming Rust crate (the Ruby recorder links x86_64-pc-windows-gnu to
    // match MSYS2 Ruby).
    let target = if msvc {
        "msvc"
    } else if windows {
        "mingw"
    } else {
        "posix"
    };

    let mut nim = Command::new("nim");
    nim.arg("e")
        .arg("--hints:off")
        .arg(&build_script)
        .arg(format!("--target:{target}"))
        .arg(format!("--nimcache:{}", nimcache.display()))
        .arg(format!("--out:{}", lib_path.display()))
        // Everything after `--` is passed to `nim c` after the script's flags.
        .arg("--");
    // Use the producer's existing compiler-argument tail, exactly as for
    // this host's dependency include paths. Do not change Rust's CRT mode
    // or force an unrelated CRT library into the final link.
    if let Some(argument) = runtime_argument {
        nim.arg(argument);
    }
    // The target's CPU, OS and C compiler, for a cross build only (see the
    // header and nim_target.rs); nothing when the target has the host's CPU and OS.
    nim.args(&cross_arguments);
    if let Some(version) = &macos_version {
        nim.env("MACOSX_DEPLOYMENT_TARGET", version);
    }
    // ``CODETRACER_TRACE_FORMAT_NIM_EXTRA_PATHS`` (the host platform's path
    // separator: `:` on POSIX, `;` on Windows)
    // injects additional ``--path:`` directives.  Callers that skip
    // the nimble-install step (above) use this to provide the
    // ``results`` / ``stew`` package sources directly.
    if let Ok(extra) = env::var("CODETRACER_TRACE_FORMAT_NIM_EXTRA_PATHS") {
        for path in env::split_paths(&extra) {
            if path.as_os_str().is_empty() {
                continue;
            }
            nim.arg(format!("--path:{}", path.display()));
        }
    }
    // The zstd bindings do `#include <zstd.h>`; put its header dir on the C
    // include path so the generated C compiles.
    if let Some(inc) = zstd_include_dir() {
        nim.arg(format!("--passC:-I{}", inc.display()));
    }

    let status = nim.status().expect("failed to run `nim` -- the Nim compiler must be on PATH");
    assert!(status.success(), "nim static-library build (build_ffi.nims) failed");
    assert_is_for_the_target(&lib_path);
    assert_reports_its_build(&lib_path);

    println!("cargo:rustc-link-search=native={}", out_dir.display());
    emit_link_libs(msvc);

    println!("cargo:rerun-if-changed={}", nim_src.display());
    // Re-resolve nimble dependencies whenever the `.nimble` requirements
    // change.
    println!("cargo:rerun-if-changed={}", nim_repo.join("codetracer_trace_format.nimble").display(),);
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=CODETRACER_TRACE_FORMAT_NIM_DIR");
    println!("cargo:rerun-if-env-changed=ZSTD_DIR");
}

/// Link the Nim archive and the system libraries it needs.
fn emit_link_libs(msvc: bool) {
    println!("cargo:rustc-link-lib=static=codetracer_trace_writer");
    // The Nim runtime / CTFS code uses math symbols. Unix and MinGW
    // (windows-gnu) provide them in a separate `libm`; the MSVC CRT folds
    // them in, so linking `m` under MSVC fails with "could not find m".
    if !msvc {
        println!("cargo:rustc-link-lib=dylib=m");
    }
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-lib=framework=Security");
    }
}

/// The oldest macOS Rust compiles `target` for, e.g. `10.12`.
fn macos_deployment_target(target: &str) -> String {
    let rustc = env::var_os("RUSTC").expect("RUSTC is set by Cargo");
    let output = Command::new(rustc)
        .args(["--print", "deployment-target", "--target", target])
        .output()
        .expect("failed to run rustc");
    // `MACOSX_DEPLOYMENT_TARGET=10.12` (an older rustc: `deployment_target=10.12`)
    let printed = String::from_utf8_lossy(&output.stdout);
    match printed.trim().split_once('=') {
        Some((_, version)) if output.status.success() => version.to_string(),
        _ => panic!(
            "rustc does not say the deployment target of {target}: {}",
            String::from_utf8_lossy(&output.stderr)
        ),
    }
}

/// Refuse an archive with an object for another processor or in another object
/// format than Cargo's target (see `archive_target.rs`).
fn assert_is_for_the_target(archive: &Path) {
    let bytes = fs::read(archive).unwrap_or_else(|e| panic!("cannot read {}: {e}", archive.display()));
    let variable = |name: &str| env::var(name).unwrap_or_else(|e| panic!("{name} is set by Cargo: {e}"));
    let (triple, arch, os) = (variable("TARGET"), variable("CARGO_CFG_TARGET_ARCH"), variable("CARGO_CFG_TARGET_OS"));
    let (pointer_width, endian) = (variable("CARGO_CFG_TARGET_POINTER_WIDTH"), variable("CARGO_CFG_TARGET_ENDIAN"));
    let target = archive_target::Target {
        triple: &triple,
        arch: &arch,
        os: &os,
        pointer_width: &pointer_width,
        endian: &endian,
    };
    match archive_target::check(&bytes, &target) {
        Ok(objects) => println!("{}: all {objects} objects are for {triple}", archive.display()),
        Err(message) => panic!("the Nim archive {} cannot be linked for {triple}: {message}", archive.display()),
    }
}

/// Refuse an archive that cannot say how it was built.
///
/// `trace_writer_build_config` is how the archive reports its compile
/// configuration (threads, memory manager, process lock); an archive without
/// it predates `build_ffi.nims`, so nothing vouches for its flags. Its name is
/// in the archive's symbol table, so finding the bytes is enough.
fn assert_reports_its_build(archive: &Path) {
    const MARKER: &[u8] = b"trace_writer_build_config";
    let bytes = fs::read(archive).unwrap_or_else(|e| panic!("cannot read {}: {e}", archive.display()));
    assert!(
        bytes.windows(MARKER.len()).any(|w| w == MARKER),
        "{} does not export trace_writer_build_config: it was not built by the Nim \
         repository's build_ffi.nims (or predates it), so its compile flags are unknown",
        archive.display(),
    );
}

/// Locate a directory containing `zstd.h` for the Nim C compilation step.
///
/// Preference: the `zstd-sys` crate's exported root (`DEP_ZSTD_ROOT`, which
/// holds `include/zstd.h`) -- always present because this crate depends on
/// `zstd-sys`. Falls back to `ZSTD_DIR/include` (the prebuilt zstd release
/// exported by codetracer's env.ps1).
fn zstd_include_dir() -> Option<PathBuf> {
    if let Ok(root) = env::var("DEP_ZSTD_ROOT") {
        let inc = PathBuf::from(root).join("include");
        if inc.join("zstd.h").is_file() {
            return Some(inc);
        }
    }
    if let Ok(zstd_dir) = env::var("ZSTD_DIR") {
        let inc = PathBuf::from(zstd_dir).join("include");
        if inc.join("zstd.h").is_file() {
            return Some(inc);
        }
    }
    None
}
