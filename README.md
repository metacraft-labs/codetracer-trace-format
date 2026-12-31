## runtime_tracing

A format and helper library for [CodeTracer](https://github.com/metacraft-labs/CodeTracer.git) traces

### Specification

The authoritative specification for the binary format lives in
[codetracer-trace-format-spec](https://github.com/metacraft-labs/codetracer-trace-format-spec).
That repository documents the CTFS container layout, split-binary event encoding,
seekable Zstd compression, and internal file conventions. It also contains binary
test fixtures that both the Rust and Nim implementations validate against.

### format

A CodeTracer trace for its db backend consists of record data, metadata for the recorded program and copy of the relevant source/repository files. 
It's self contained, so one can debug a record of a version of a program from a different commit or branch. 
The record data consists of a stream of objects, each of which describes a certain program event: call, step, return etc.

A trace contains several files:
* `trace.json` – the event data in JSON format
* `trace.bin` – the same event stream encoded in a binary format (see
  [docs/trace_binary_spec.md](docs/trace_binary_spec.md))
* `trace_metadata.json` – metadata for the recorded program
* `trace_paths.json` – a list of the recorded files
* `files/` – a folder including all the source/repository files copied into the trace.

The event stream can be stored either as JSON (`trace.json`) or in the
binary format (`trace.bin`). Both representations correspond to the Rust
types in `src/types.rs`.

We plan on 
* defining a more precise document or a list of examples or a specification.
* producing a more optimized version of the format. A binary variant is now
  available as `trace.bin`.

A future goal of this format is to make it possible to stream traces: to be able to replay them while they're still being recorded. 
This is one of the reasons for the decision to maintain a single "stream" of events currently. 

### tracer library

We also define a Rust tracer library in `src/tracer.rs` which can be used as a helper to instrument Rust-based language interpreters and vm-s. 
It can make it easier to migrate to newer versions of the format, hiding many details behind its helpers. 
There are a few examples and tests of its usage in `src/lib.rs`. 

There are some actual usages of it as well which can be also used as an example:
* in [blocksense-network/noir: their tracing support for CodeTracer](https://github.com/blocksense-network/noir/tree/blocksense/tooling/tracer)
* in a small toy interpreter to be released as a part of the CodeTracer repo

One can always directly produce the same traces from various languages. We're open for cooperation or discussion on usecases!

### Building the Documentation

The library API docs can be built locally with:

```bash
cargo doc --all-features --no-deps
```

The generated HTML documentation will be placed under `target/doc`. Open
`target/doc/runtime_tracing/index.html` in a browser to inspect it.

### Publishing to crates.io

After updating the version number in `Cargo.toml`, publish a new release with:

```bash
cargo publish
```

Documentation for released versions will be automatically hosted on
[docs.rs](https://docs.rs/runtime_tracing).

### Legal

Authored and maintained by Metacraft Labs, Ltd

LICENSE: MIT

## Building the Nim writer for another CPU

`codetracer_trace_writer_nim`'s build script compiles the Nim archive for Cargo's
target. When the target has the host's CPU and OS, the build is unchanged, also
for a different ABI or C library (windows-gnu on an MSVC host, musl on glibc). When
the CPU or OS differs, the build script passes Nim the target CPU and OS and the
target's C compiler, from `CC_<target>`, `CC_<target_with_underscores>` or
`TARGET_CC`, the first that is not empty (`maturin --zig` sets these). That value
must name one program: Nim puts its options right after it, so a command with
arguments goes in a wrapper script. On macOS the system clang is used with `-arch` when no compiler is set.
A Linux cross build without one is refused by name, because the host's `CC`
would compile for the host. Linking a prebuilt archive
(`CODETRACER_TRACE_WRITER_NIM_PREBUILT`) needs none of this.

Either way, the build script reads the header of every object in the archive and
stops, naming the first one that is not for Cargo's target. For macOS, the Nim
objects are compiled for the same oldest macOS version as the Rust code
(`MACOSX_DEPLOYMENT_TARGET`, or rustc's default for the target).

`just test-cross-aarch64` builds the crate for `aarch64-unknown-linux-gnu` on an
x86_64 Linux host and runs its tests and a small recording under qemu-user.
`codetracer_trace_writer_nim/tests/cross_macos_x86_64.sh` does the same for
`x86_64-apple-darwin` on an Apple-silicon Mac (the runs need Rosetta).

## MSVC host C-runtime interoperability

The Nim writer's Rust build adapter follows Cargo's `crt-static` target context
through the producer's existing compiler-argument interface. It does not change
standalone Nim defaults or the library's ARC/thread/process-lock configuration.
On Windows, run `pwsh -NoProfile -File codetracer_trace_writer_nim/tests/msvc_runtime.ps1`
inside the normal development environment. This compiles and links real archives
in DLL and static CRT modes, exercises dictionary training and roundtrip I/O,
and retains the actual producer arguments, archive hashes and separate caches.
The existing Windows workflow runs these checks in addition to its unchanged
workspace test command and exclusions. No source or SDK bootstrap is performed.
