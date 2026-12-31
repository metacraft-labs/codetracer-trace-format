#!/usr/bin/env bash
# Cross-build this crate for aarch64-unknown-linux-gnu on an x86_64 Linux host,
# the way `maturin --zig` builds a recorder wheel, and RUN the result.
#
# Run in the cross dev shell: `nix develop .#cross-aarch64 --command bash
# codetracer_trace_writer_nim/tests/cross_aarch64.sh [build|run|all]`
# (`just test-cross-aarch64`). `build` compiles, `run` executes what `build`
# made; `all` does both. Splitting them lets a caller give the compile and the
# runs RunQuota leases of their own sizes.
#
# What it proves, in order:
#   build  a native ct-print builds (first, so a gap in the shell shows in minutes);
#          the crate, its tests and examples/write_minimal_trace.rs link for
#          aarch64. Before build.rs passed Nim the target CPU, this failed: the
#          Nim archive held x86_64 objects.
#          Every object in the Nim archive is AArch64 (readelf), so the link did
#          not succeed by accident with host objects.
#   run    the crate's tests pass under qemu-aarch64, and the example writes a
#          recording on aarch64 that a native ct-print reads back with its
#          program, path and three steps.
# No fake compiler and no prebuilt archive: zig, the real Nim compiler and
# qemu-user, against the aarch64 glibc and libgcc_s the dev shell provides.
set -euo pipefail
cd "$(dirname "$0")/../.."
mode=${1:-all}
case $mode in build | run | all) ;; *) echo "usage: $0 [build|run|all]" >&2; exit 2 ;; esac
: "${CTF_AARCH64_RUNTIME:?run this in the cross dev shell: nix develop .#cross-aarch64}"
for tool in cargo nim nimble zig qemu-aarch64 readelf ar; do
  command -v "$tool" >/dev/null || { echo "$tool is not on PATH (nix develop .#cross-aarch64)" >&2; exit 2; }
done
unset CODETRACER_TRACE_WRITER_NIM_PREBUILT
target=aarch64-unknown-linux-gnu
# Under target/, which Git ignores; kept between `build` and `run`.
work=$PWD/target/cross-aarch64-check
mkdir -p "$work/bin" "$work/sysroot"
# Compiler and archiver wrappers, as maturin --zig makes them (cc-rs adds a
# --target zig does not know, so the wrapper drops it). glibc 2.17 is
# the manylinux2014 floor the recorder wheels are built for.
printf '#!/bin/sh\nfor a; do shift; case $a in --target=*) ;; *) set -- "$@" "$a" ;; esac; done\nexec zig cc -target aarch64-linux-gnu.2.17 "$@"\n' >"$work/bin/zigcc"
printf '#!/bin/sh\nexec zig ar "$@"\n' >"$work/bin/zigar"
chmod +x "$work/bin/zigcc" "$work/bin/zigar"
ln -sfn "$CTF_AARCH64_RUNTIME/lib" "$work/sysroot/lib"
export CC_aarch64_unknown_linux_gnu=$work/bin/zigcc
export AR_aarch64_unknown_linux_gnu=$work/bin/zigar
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=$work/bin/zigcc
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUNNER="qemu-aarch64 -L $work/sysroot"
export ZIG_GLOBAL_CACHE_DIR=$work/zig-cache ZIG_LOCAL_CACHE_DIR=$work/zig-cache
# One TMPDIR for every run: build.rs keys its nimcache on it, so `run` reuses the
# archive `build` checked instead of compiling a new one.
mkdir -p "$work/tmp"
export TMPDIR=$work/tmp
crate=(-p codetracer_trace_writer_nim --target "$target")

if [[ $mode != run ]]; then
  echo "== a native ct-print"
  nim_repo=${CODETRACER_TRACE_FORMAT_NIM_DIR:-../codetracer-trace-format-nim}
  # The Nim packages it needs; build.rs would install them, but only later.
  (cd "$nim_repo" && nimble install --depsOnly -y)
  nim c --hints:off -d:release --nimcache:"$work/ct-print.nimcache" -p:"$nim_repo/src" -o:"$work/ct-print" "$nim_repo/src/codetracer_ct_print.nim" >"$work/ct-print.build.log" 2>&1 ||
    { tail -30 "$work/ct-print.build.log" >&2; exit 1; }
  echo "== build for $target"
  cargo build "${crate[@]}" --example write_minimal_trace
  cargo test "${crate[@]}" --no-run
  # The archive this build linked: the newest one under the target's build dir.
  archive=$(ls -t target/"$target"/debug/build/codetracer_trace_writer_nim-*/out/libcodetracer_trace_writer.a | head -n 1)
  machines=$(readelf -h "$archive" | sed -n 's/^ *Machine: *//p' | sort -u)
  echo "objects in $archive: $machines"
  [[ $machines == AArch64 ]] || { echo "the Nim archive holds objects for: $machines (expected only AArch64)" >&2; exit 1; }
fi

if [[ $mode != build ]]; then
  echo "== the crate's tests under qemu-aarch64"
  cargo test "${crate[@]}"
  echo "== a recording written on aarch64, read by a native ct-print"
  rec=$(mktemp -d "$work/recording.XXXXXX")
  qemu-aarch64 -L "$work/sysroot" target/"$target"/debug/examples/write_minimal_trace "$rec"
  container=$(ls "$rec"/*.ct)
  "$work/ct-print" --full "$container" >"$work/ct-print.out"
  for want in cross_minimal_trace /cross/minimal.py; do
    grep -qF -- "$want" "$work/ct-print.out" || { echo "ct-print output lacks $want:" >&2; head -40 "$work/ct-print.out" >&2; exit 1; }
  done
  # ct-print --full is JSON whose "counts" object carries the step count.
  steps=$(grep -o -m1 -E '"steps"[[:space:]]*:[[:space:]]*[0-9]+' "$work/ct-print.out" | grep -o -E '[0-9]+$' || true)
  echo "ct-print read $container: program and path present, steps: ${steps:-none}"
  [[ ${steps:-0} -eq 3 ]] || { echo "expected 3 steps, ct-print shows $steps:" >&2; head -60 "$work/ct-print.out" >&2; exit 1; }
fi
echo "== cross_aarch64: $mode passed"
