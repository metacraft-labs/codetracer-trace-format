# Run all tests. The tests that compare this implementation with the Nim one
# (and the genuine-producer entry gate) are in
# codetracer-trace-format-conformance.
#
# `repro test` runs the build graph's `test` collection (repro.nim): the
# workspace-root cargo test and the three python checks. The nimcache
# environment check is not a graph edge yet: it runs `cargo check` with its
# own TMPDIRs against the shared target/ and needs build.rs's nimble step
# kept off the network, so it runs here, after `repro test`, until it is.
# Without `repro` on PATH the recipe stops and says so; `just test-direct`
# runs everything directly, as before.
test:
  @command -v repro >/dev/null 2>&1 || { echo "just test: 'repro' is not on PATH. This recipe runs the build graph in repro.nim; enter this repository's dev shell (nix develop) or install reprobuild. 'just test-direct' runs the tests directly." >&2; exit 127; }
  repro test
  bash codetracer_trace_writer_nim/tests/nimcache_environment.sh

# Build codetracer_trace_writer_nim for aarch64-unknown-linux-gnu on an x86_64
# Linux host, as `maturin --zig` builds a recorder wheel, and run its tests and
# a small recording under qemu-user (codetracer_trace_writer_nim/tests/cross_aarch64.sh).
# Its own dev shell (.#cross-aarch64) carries the aarch64 Rust std, zig, qemu-user
# and an aarch64 glibc; `build` or `run` does one half.
test-cross-aarch64 mode="all":
  nix develop .#cross-aarch64 --command bash codetracer_trace_writer_nim/tests/cross_aarch64.sh {{mode}}

test-direct:
  cargo test --verbose
  bash codetracer_trace_writer_nim/tests/nimcache_environment.sh
  python3 -B tests/test_override_plugin_pin.py
  python3 -B tests/test_per_crate_recipes_declared.py
  python3 -B tests/test_nim_ffi_step_include_environment.py

# Run the formatting and clippy lint checks.
#
# THIS IS THE LINT GATE. CI runs this recipe and so does the pre-commit hook,
# so there is one definition of what "lint" means here and the two cannot
# disagree about it.
#
# `--workspace --all-targets` because the bare `cargo clippy` this replaced
# linted only the default members' libraries: tests, benches and the other
# crates were never looked at. `-D warnings` because a warning nobody is
# obliged to fix is a warning that accumulates — the backlog this turns on
# against stood at 159 across the workspace, and one of them was a loop that
# indexed one past the end of every BigInt it wrote.
#
# `cargo fmt --all --check` runs first because nothing else checks formatting:
# sixteen files had drifted from rustfmt unnoticed, so any contributor who ran
# `cargo fmt` produced a diff mixing their change with unrelated reformatting.
lint:
  cargo fmt --all --check
  cargo clippy --workspace --all-targets -- -D warnings

# Type-check the reader for the browser (wasm32-unknown-unknown).
#
# The browser replay engine links `codetracer_trace_reader` for wasm32, where
# libzstd is replaced by `ruzstd` and the file-backed readers are compiled out.
# Native builds never compile the wasm32 arms, so a module that is gated out on
# wasm32 while an ungated one still imports it builds and tests green here and
# fails only in the browser build. This recipe is what notices.
#
# Needs the `wasm32-unknown-unknown` Rust target and a clang that can emit wasm
# (zstd-sys's build script compiles C for the target even under `cargo check`).
check-wasm32:
  CC_wasm32_unknown_unknown="${CC_wasm32_unknown_unknown:-clang}" cargo check -p codetracer_trace_reader --target wasm32-unknown-unknown

# Build all crates, through the build graph's `default` collection (the
# workspace build in repro.nim, as `cargo build`). Without `repro` on PATH
# the recipe stops and says so; `just build-direct` runs cargo directly.
build:
  @command -v repro >/dev/null 2>&1 || { echo "just build: 'repro' is not on PATH. This recipe runs the build graph in repro.nim; enter this repository's dev shell (nix develop) or install reprobuild. 'just build-direct' runs the cargo build directly." >&2; exit 127; }
  repro build

build-direct:
  cargo build --verbose

# Run all checks (lint + test)
check: lint test

# ci-test-audit: covered-by test
# Run FFI crate tests only
# ci-test-audit: covered-by test
test-ffi:
  cargo test -p codetracer_trace_writer_ffi --verbose

# ci-test-audit: covered-by test
# Run trace writer tests only
# ci-test-audit: covered-by test
test-writer:
  cargo test -p codetracer_trace_writer --verbose

# ci-test-audit: covered-by test
# Run binary format roundtrip tests
# ci-test-audit: covered-by test
test-roundtrip:
  cargo test -p codetracer_trace_util --verbose
