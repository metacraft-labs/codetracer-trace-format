#!/usr/bin/env bash
# Build this crate for x86_64-apple-darwin on an Apple-silicon Mac, as the
# release workflow's Intel Mac wheel would be built, and RUN the result under
# Rosetta. The macOS counterpart of tests/cross_aarch64.sh.
#
# Run on an arm64 Mac, from the repository root (without Rosetta 2 the build is
# checked, and the last line says that nothing was run):
#   nix develop .#cross-macos-x86_64 --command bash codetracer_trace_writer_nim/tests/cross_macos_x86_64.sh
#
# It proves: the crate, its tests and examples/write_minimal_trace.rs link for
# x86_64; every object in the Nim archive is x86_64 (lipo) and needs no newer
# macOS than Rust's own code for that target (otool); the crate's tests pass
# under Rosetta; and the example writes a recording under Rosetta that a
# native arm64 ct-print reads back with its program, path and three steps.
set -euo pipefail
cd "$(dirname "$0")/../.."
[[ $(uname -s) == Darwin && $(uname -m) == arm64 ]] || { echo "run this on an Apple-silicon Mac" >&2; exit 2; }
for tool in cargo rustc nim nimble lipo otool; do
  command -v "$tool" >/dev/null || { echo "$tool is not on PATH (nix develop .#cross-macos-x86_64)" >&2; exit 2; }
done
unset CODETRACER_TRACE_WRITER_NIM_PREBUILT
# The dev shell sets this to its SDK's version. A release build has it unset,
# and then the oldest macOS is rustc's default for the target.
unset MACOSX_DEPLOYMENT_TARGET
target=x86_64-apple-darwin
work=$PWD/target/cross-macos-x86_64-check
mkdir -p "$work"
# One TMPDIR for every run: build.rs keys its nimcache on it, so `run` reuses the
# archive `build` checked instead of compiling a new one.
mkdir -p "$work/tmp"
export TMPDIR=$work/tmp
crate=(-p codetracer_trace_writer_nim --target "$target")

echo "== a native ct-print"
nim_repo=${CODETRACER_TRACE_FORMAT_NIM_DIR:-../codetracer-trace-format-nim}
# The Nim packages it needs; build.rs would install them, but only later.
(cd "$nim_repo" && nimble install --depsOnly -y)
nim c --hints:off -d:release --nimcache:"$work/ct-print.nimcache" -p:"$nim_repo/src" -o:"$work/ct-print" "$nim_repo/src/codetracer_ct_print.nim" >"$work/ct-print.build.log" 2>&1 ||
  { tail -30 "$work/ct-print.build.log" >&2; exit 1; }

echo "== build for $target"
cargo build "${crate[@]}" --example write_minimal_trace
cargo test "${crate[@]}" --no-run
archive=$(ls -t target/"$target"/debug/build/codetracer_trace_writer_nim-*/out/libcodetracer_trace_writer.a | head -n 1)
archs=$(lipo -archs "$archive")
echo "objects in $archive: $archs"
[[ $archs == x86_64 ]] || { echo "the Nim archive holds: $archs (expected only x86_64)" >&2; exit 1; }
# Each object states its oldest macOS: `minos` in LC_BUILD_VERSION, or `version`
# in LC_VERSION_MIN_MACOSX. One that states none is an error too.
oldest=$(rustc --print deployment-target --target "$target")
oldest=${oldest#*=}
otool -l "$archive" | awk -v oldest="$oldest" '
  function number(v, p) { split(v, p, "."); return p[1] * 10000 + p[2] * 100 + p[3] }
  function finish() { if (object != "" && !stated) { print "no macOS version in " object; bad = 1 } }
  /^Archive/ { next }
  /^[^ \t].*:$/ { finish(); object = $0; stated = 0; objects++ }
  $1 == "cmd" { command = $2 }
  (command == "LC_BUILD_VERSION" && $1 == "minos") || (command == "LC_VERSION_MIN_MACOSX" && $1 == "version") {
    stated = 1; versions[$2]++
    if (number($2) > number(oldest)) { print object " needs macOS " $2 ", Rust needs " oldest; bad = 1 }
  }
  END {
    finish()
    for (v in versions) print "oldest macOS " v ": " versions[v] " objects (Rust: " oldest ")"
    if (!objects) { print "otool showed no object"; bad = 1 }
    exit bad
  }' || { echo "the Nim archive needs a newer macOS than Rust's code for $target" >&2; exit 1; }

if ! arch -x86_64 /usr/bin/true 2>/dev/null; then
  echo "== cross_macos_x86_64: build passed; NOTHING WAS RUN, Rosetta 2 is not installed (softwareupdate --install-rosetta)"
  exit 0
fi

echo "== the crate's tests under Rosetta"
cargo test "${crate[@]}"
echo "== a recording written under Rosetta, read by a native ct-print"
rec=$(mktemp -d "$work/recording.XXXXXX")
arch -x86_64 target/"$target"/debug/examples/write_minimal_trace "$rec"
container=$(ls "$rec"/*.ct)
"$work/ct-print" --full "$container" >"$work/ct-print.out"
for want in cross_minimal_trace /cross/minimal.py; do
  grep -qF -- "$want" "$work/ct-print.out" || { echo "ct-print output lacks $want" >&2; head -40 "$work/ct-print.out" >&2; exit 1; }
done
# ct-print --full is JSON whose "counts" object carries the step count.
steps=$(grep -o -m1 -E '"steps"[[:space:]]*:[[:space:]]*[0-9]+' "$work/ct-print.out" | grep -o -E '[0-9]+$' || true)
echo "ct-print read $container: program and path present, steps: ${steps:-none}"
[[ ${steps:-0} -eq 3 ]] || { echo "expected 3 steps, ct-print shows $steps" >&2; head -60 "$work/ct-print.out" >&2; exit 1; }
echo "== cross_macos_x86_64 passed"
