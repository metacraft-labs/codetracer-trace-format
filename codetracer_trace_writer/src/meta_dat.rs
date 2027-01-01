//! Minimal binary `meta.dat` writer + flag reader for the Rust CTFS writer.
//!
//! The canonical, full-featured `meta.dat` writer/reader lives in
//! `codetracer-trace-format-nim` (`meta_dat.nim`) and the db-backend
//! (`ctfs_trace_reader/meta_dat.rs`). This module is the small slice the Rust
//! `CtfsTraceWriter` needs for M17a: emit a spec-shaped `meta.dat` header so the
//! new `has_call_stream` capability flag (bit 8) can be carried in the canonical
//! place, and read that flag back in the Rust reader.
//!
//! Layout (version 7), per `codetracer-trace-format-spec/internal-files.md`
//! §"Metadata (meta.dat)":
//!
//! ```text
//!   [4] magic "CTMD"
//!   [2] version u16 LE (6)
//!   [2] flags   u16 LE
//!   [4] flags_ext u32 LE
//!   varint-prefixed recording_id (UUIDv7, 36-char canonical form)
//!   varint-prefixed program
//!   varint args_count, then varint-prefixed arg strings
//!   varint-prefixed workdir
//!   varint-prefixed recorder_id
//! ```
//!
//! There is no path list: a trace's source paths are the records of
//! `paths.dat`, and nothing else.
//!
//! The four flag-gated blocks that may follow `recorder_id` — MCR fields
//! (bit 0), replay-launch fields (bit 1), a layout snapshot (bit 2) and the
//! trace-filter provenance chain (bit 3), in that order — are written and read
//! as [`MetaDatBlocks`]: each block's flag bit is set exactly when the block is
//! present.
//!
//! # Version history
//!
//! * **v3** — added the required `recording_id` UUIDv7 ahead of `program`, and
//!   the trace-filter provenance flag bit.
//! * **v4** — the line-only `global_position_index` encode became
//!   `prefix_sum[file_id] + (line - 1)`, the exact inverse of the decode the
//!   spec states, where it had been `prefix_sum[file_id] + line`. Spec:
//!   `codetracer-trace-format-spec/internal-files.md` §"Global Line Index".
//!   The version had to move because the two encodes are INDISTINGUISHABLE in
//!   the bytes: both address a line the trace's own space can hold, so a
//!   container written under the old one reads back under the new one as a
//!   `(path, line)` pair for every step, each exactly one line high, with
//!   nothing to refuse. (The retired `(path_id << 32) | line` packing is
//!   catchable only because it lands OUTSIDE the space — see
//!   [`crate::line_position`].) `recorder_id` names the producer, not its
//!   address packing, and the same recorders span the change, so the schema
//!   version is the only field that tells the two apart. Pre-1.0 there is no
//!   shim, and one is not merely unimplemented: subtracting one from every
//!   address would correct a trace the old writer produced, but the version is
//!   what would have said it did.
//! * **v5** — a `[4] flags_ext u32 LE` word after the u16 flags, written only
//!   when an extended flag was set.
//! * **v6** — `flags_ext` is always present, so the header is always 12 bytes;
//!   the path list after `recorder_id` is gone. Every other version is refused:
//!   the bytes after `recorder_id` mean something different at version 5 and
//!   below.

/// `meta.dat` magic bytes ("CTMD").
pub const META_DAT_MAGIC: [u8; 4] = [0x43, 0x54, 0x4D, 0x44];
/// The one `meta.dat` version this crate writes and reads.
///
/// [`encode_meta_dat`] stamps it, and [`read_meta_dat_flags`] — the reader
/// every `meta_dat_has_*` helper and [`decode_meta_dat`] go through — refuses
/// every other version, naming it.
pub const META_DAT_VERSION: u16 = 7;

/// The header length: magic, version, `flags` and `flags_ext`.
pub const META_DAT_HEADER_SIZE: usize = 12;

/// Extended flag bit 0 (global bit 16) — a capability declared at open: the
/// execution stream MAY contain step-event tag `0x08` (`SourceReload`). A
/// trace that declared it and recorded no reload is well-formed.
///
/// Clear means the container carries no reload markers and a reader must
/// REFUSE tag 0x08 rather than skip it: the record's length is not recoverable
/// without decoding it, so a skip re-reads the payload varints as further
/// events and the stream decodes shorter and plausibly.
///
/// Must match the Nim writer's `meta_dat.nim` `FlagExtHasSourceReload`.
pub const FLAG_EXT_HAS_SOURCE_RELOAD: u32 = 1;

/// Extended flag bit 1 (global bit 17) — a capability declared at open: an
/// MCR recording's per-thread event streams MAY contain `evSyncOrderedAtomic`
/// (type 141), one stored event for an ordered atomic's acquire and release.
/// A recording that declared it and holds none is well-formed.
///
/// This crate walks no MCR per-thread stream, so it has no event to expand
/// and lists the bit as known, as `internal-files.md` §"Extended flags
/// (`flags_ext`)" requires of a library that ships no MCR stream walker.
///
/// Must match the Nim writer's `meta_dat.nim` `FlagExtMcrOrderedAtomicEvents`.
pub const FLAG_EXT_MCR_ORDERED_ATOMIC_EVENTS: u32 = 2;

/// Every `flags_ext` bit this crate understands. A header carrying a bit
/// outside this mask is refused, the same strict-rejection contract the u16's
/// known-bits mask enforces in the readers that have one.
pub const KNOWN_EXT_FLAGS: u32 = FLAG_EXT_HAS_SOURCE_RELOAD | FLAG_EXT_MCR_ORDERED_ATOMIC_EVENTS;

/// The `flags_ext` word of a `meta.dat` buffer, after the header checks of
/// [`read_meta_dat_flags`]. Refuses a word carrying a bit outside
/// [`KNOWN_EXT_FLAGS`], naming the bits found and the bits this reader
/// implements.
pub fn read_meta_dat_ext_flags(data: &[u8]) -> Result<u32, String> {
    check_meta_dat_header(data)?;
    let ext = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
    let unknown = ext & !KNOWN_EXT_FLAGS;
    if unknown != 0 {
        return Err(format!(
            "meta.dat: unknown extended flag bits set: 0x{unknown:08x}; this reader implements 0x{KNOWN_EXT_FLAGS:08x}"
        ));
    }
    Ok(ext)
}

/// The byte offset at which a `meta.dat` header's variable-length body starts.
pub fn meta_dat_body_offset(_data: &[u8]) -> usize {
    META_DAT_HEADER_SIZE
}

/// Magic, length and version: everything about a header but its flags.
fn check_meta_dat_header(data: &[u8]) -> Result<(), String> {
    if data.len() >= 4 && data[0..4] != META_DAT_MAGIC {
        return Err("meta.dat: bad magic".to_string());
    }
    if data.len() >= 6 {
        let version = u16::from_le_bytes([data[4], data[5]]);
        if version <= LAST_SHIFTED_GLOBAL_INDEX_VERSION {
            // Phrased about the WRITER rather than about this container's
            // contents: the gate is on the schema version, so it also refuses
            // a container at that version that holds no steps at all.
            return Err(format!(
                "meta.dat: schema version {version} predates the global line index correction, and this \
                 trace cannot be read. Writers at that version packed a line-only step position as \
                 prefix_sum[path_id] + line; version {META_DAT_VERSION} packs \
                 prefix_sum[path_id] + (line - 1). Both land inside the trace's address space, so a \
                 step read under the current decode would come back one line high rather than fail, \
                 and the container records nothing else that tells the two apart. Re-record the trace \
                 with a current recorder. Spec: codetracer-trace-format-spec/internal-files.md \
                 \"Global Line Index\""
            ));
        }
        if version != META_DAT_VERSION {
            return Err(format!(
                "meta.dat: schema version {version} is not read; this reader reads version {META_DAT_VERSION} \
                 only, whose 12-byte header always carries flags_ext and whose body ends at recorder_id \
                 (at version 5 and below a path list followed it, and version 6 predates the 24-kind \
                 EventLogKind table). Re-record the trace with a current recorder"
            ));
        }
    }
    if data.len() < META_DAT_HEADER_SIZE {
        return Err(format!(
            "meta.dat too short: {} bytes, but a version {META_DAT_VERSION} header is {META_DAT_HEADER_SIZE}",
            data.len()
        ));
    }
    Ok(())
}

/// The highest schema version whose writer packed a line-only
/// `global_position_index` as `prefix_sum[file_id] + line`.
///
/// A container at or below it is refused by [`read_meta_dat_flags`] with the
/// reason named, rather than by the plain version refusal, because the
/// consequence of reading one anyway is not a parse failure — it is a plausible
/// wrong answer at every step. Named rather than written as a literal `3` at
/// the refusal so the bound and the refusal move together: a later version that
/// changed the packing again would raise it, and a reader comparing against a
/// stale literal would answer such a container instead of refusing it.
pub const LAST_SHIFTED_GLOBAL_INDEX_VERSION: u16 = 3;
/// Bit 4 — the trace is column-aware. Must match the canonical Nim writer's
/// `meta_dat.nim` `FlagHasColumnAwareSteps`.
///
/// **This bit is not backward-compatible, by design.** Spec §"Reader Behaviour
/// and Back-Compat" requires a reader that does not understand it to refuse the
/// trace via the reserved-bits rule rather than misdecode the step stream —
/// because when it is set, three things change at once:
///
/// * `paths.dat` records carry the Layout A per-line table instead of bare path
///   bytes (see [`crate::column_aware::encode_path_record_layout_a`]);
/// * step records' `global_position_index` addresses `(line, column)` pairs,
///   not lines;
/// * the execution stream may contain `DeltaColumn` (tag 0x07) records.
///
/// The flag is trace-global: a writer must not mix column-aware and line-only
/// step records in one trace.
pub const FLAG_HAS_COLUMN_AWARE_STEPS: u16 = 0x10;
/// Bit 6 — the recorder's columns are sharp enough to place a breakpoint at a
/// specific `(line, column)`. A *capability* bit, not a wire-format one: it
/// says nothing about what is on the wire, only what the GUI may offer. Setting
/// it presupposes [`FLAG_HAS_COLUMN_AWARE_STEPS`]. Matches the Nim writer's
/// `FlagSupportsColumnBreakpoints`.
pub const FLAG_SUPPORTS_COLUMN_BREAKPOINTS: u16 = 0x40;
/// Bit 7 — the recorder supports per-column step over / in / out (its step
/// predicate fires per statement start, not per line). Like
/// [`FLAG_SUPPORTS_COLUMN_BREAKPOINTS`], a capability bit that presupposes
/// [`FLAG_HAS_COLUMN_AWARE_STEPS`]. Matches the Nim writer's
/// `FlagSupportsColumnMotions`.
pub const FLAG_SUPPORTS_COLUMN_MOTIONS: u16 = 0x80;
/// Bit 8 — M17a: a dedicated `calls.dat` call stream is present.
pub const FLAG_HAS_CALL_STREAM: u16 = 0x100;
/// Bit 9 — M23a: a dedicated `steps.dat` compact execution stream (+ its
/// companion `steps.idx`) is present. Additive and backward-compatible exactly
/// like [`FLAG_HAS_CALL_STREAM`]: a reader that does not know the bit ignores
/// `steps.dat`/`steps.idx` and reads the unified `events.log` unchanged. Must
/// match the canonical Nim writer's `meta_dat.nim` bit 9 and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_STEP_STREAM`.
pub const FLAG_HAS_STEP_STREAM: u16 = 0x200;
/// Bit 10 — M23b: a dedicated `values.dat` parallel value stream (+ its
/// companion `values.idx`) is present, parallel-indexed to `steps.dat` (value
/// record N ↔ step N). Additive and backward-compatible exactly like
/// [`FLAG_HAS_CALL_STREAM`] / [`FLAG_HAS_STEP_STREAM`]: a reader that does not
/// know the bit ignores `values.dat`/`values.idx` and reads the unified
/// `events.log` unchanged. Must match the canonical Nim writer's `meta_dat.nim`
/// bit 10 and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_VALUE_STREAM`.
pub const FLAG_HAS_VALUE_STREAM: u16 = 0x400;
/// Bit 11 — M23c: a dedicated `events.dat` I/O event stream (+ its companion
/// `events.idx`) is present, holding the `EventLogKind`-tagged I/O / log events
/// (stdout/stderr/file/network/error/log) split out of the unified `events.log`.
/// Each record carries `kind` (u8) / `step_id` (varint cross-ref to the
/// execution stream) / `metadata` / `content`. Additive and backward-compatible
/// exactly like [`FLAG_HAS_CALL_STREAM`] / [`FLAG_HAS_STEP_STREAM`] /
/// [`FLAG_HAS_VALUE_STREAM`]: a reader that does not know the bit ignores
/// `events.dat`/`events.idx` and reads the unified `events.log` unchanged. NOTE
/// the file naming — the legacy combined stream is `events.log`; this new I/O
/// stream is the distinct `events.dat`. Must match the canonical Nim writer's
/// `meta_dat.nim` bit 11 and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_IO_EVENT_STREAM`.
pub const FLAG_HAS_IO_EVENT_STREAM: u16 = 0x800;
/// Bit 12 — M23d: the binary varint interning tables (`paths.dat`+`paths.off`,
/// `funcs.dat`+`funcs.off`, `types.dat`+`types.off`, `varnames.dat`+`varnames.off`)
/// are present, emitted from the SAME Path/Function/Type/VariableName interning
/// the writer already does for `events.log` / `paths.json`. These use the
/// Variable-Size Record Table (`.dat` + `.off`) pattern — a `.dat` of serialized
/// records plus a `u64`-LE offset index — for O(1) random access by id. Additive
/// and backward-compatible exactly like [`FLAG_HAS_CALL_STREAM`] /
/// [`FLAG_HAS_STEP_STREAM`] / [`FLAG_HAS_VALUE_STREAM`] / [`FLAG_HAS_IO_EVENT_STREAM`]:
/// a reader that does not know the bit ignores the eight new files and reads
/// `events.log` / `paths.json` unchanged. Must match the canonical Nim writer's
/// `meta_dat.nim` bit 12 and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_INTERNING_TABLES`.
pub const FLAG_HAS_INTERNING_TABLES: u16 = 0x1000;
/// Bit 13 — RS-M1: the request/interval span streams (`spans.dat` +
/// `spans.idx`, plus the `spantype.ns` span-type index) are present. A span is
/// a bounded, labeled interval of execution named by the coordinate
/// `(process_ord, thread_id, step range)` — an HTTP request, a process, a test
/// — replacing the `session_manifest.jsonl` / `codetracer_spans.jsonl`
/// sidecars. Spec:
/// `codetracer-specs/Trace-Files/CTFS-Request-Span-Streams.md`.
///
/// **Unlike the stream bits above, this one is NOT backward-compatible at the
/// reader.** The doc comments on bits 8–12 describe them as "a reader that does
/// not know the bit ignores the new files", which holds only for readers that
/// do not enforce a known-bits mask. The canonical Nim reader does: its
/// `KnownFlags` / `read_meta_dat` equivalent REJECTS any container carrying a
/// bit outside the mask, and it is the implementation that governs `.ct` files
/// in practice. A reader predating this constant therefore refuses a
/// span-bearing container outright. Rollout consequence: reader support must
/// ship everywhere before any writer sets this bit.
///
/// Bit 14 is `FLAG_HAS_LINE_COUNT_TABLE` and bit 15 is
/// `FLAG_HAS_CORRELATION_INDEX`, so the flag word is now fully allocated.
/// A further flag needs a `version` bump, not a spare bit.
///
/// Must match the canonical Nim writer's `meta_dat.nim` bit 13
/// (`FlagHasSpanStream`) and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_SPAN_STREAM` (RS-M2).
pub const FLAG_HAS_SPAN_STREAM: u16 = 0x2000;
/// Bit 14 — every `paths.dat` record carries its file's line count after the
/// path bytes (`payload_len + payload + line_count`), and the line-only global
/// position space is laid out from those counts instead of from
/// [`crate::line_position::DEFAULT_LINES_PER_FILE`].
///
/// This is the container stating what a line-only reader previously had to
/// assume. Spec `trace-events.md` §"Per-File Contiguous Integer Ranges" sizes a
/// line-only file at `file_size = line_count`, but no line-only container
/// carried the counts, so a reader could only re-apply the writer's convention
/// — unrecorded, and wrong above its own ceiling: a file with more lines
/// addresses positions inside the *next* file's range, which is a well-formed
/// address of a location that was never recorded and which no reader can
/// detect. The writer that records the counts is therefore also the party that
/// must refuse such a step.
///
/// **Mutually exclusive with [`FLAG_HAS_COLUMN_AWARE_STEPS`]**: a Layout A
/// record already carries `line_count` as the length of its per-line table, and
/// that mode sizes a file in addressable columns rather than lines. A header
/// setting both declares the same field under two record layouts.
///
/// **Like bit 13, NOT backward-compatible at the reader**, and for a sharper
/// reason: the record layout itself changes, so a reader that ignored the bit
/// would return a path with its own length prefix glued to the front. Rollout
/// is "readers before writers".
///
/// Must match the canonical Nim writer's `meta_dat.nim` bit 14
/// (`FlagHasLineCountTable`) and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_LINE_COUNT_TABLE`.
///
/// Bit 15 is [`FLAG_HAS_CORRELATION_INDEX`], which spends the last one.
/// Widening the flag word — an "extended flag word follows" escape, or a
/// `u16` widened by a version bump — is a format decision that needs its own
/// milestone, and the next flag cannot land without it.
pub const FLAG_HAS_LINE_COUNT_TABLE: u16 = 0x4000;

/// Flag bit 15 — the container ships `corrmark.ns`, the record-time index of
/// the distributed-trace spans and boundary crossings the recording covers,
/// plus the `markers.dat` / `markers.off` table its boundary labels resolve
/// through.
///
/// A HINT, not a gate: the root file-entry array is the authority, and it is
/// the entry's presence that distinguishes "never indexed" from "indexed and
/// covering nothing". Recognising the bit still matters, because a reader
/// refuses any container carrying a flag outside its known mask — so without
/// it a reader would reject every marker-bearing recording instead of ignoring
/// an index it has no use for.
///
/// This index was drafted against bit 14 while [`FLAG_HAS_LINE_COUNT_TABLE`]
/// was taking the same bit on `dev`. Both describe the container, so the two
/// meanings could not share a bit: the line-count table shipped first and kept
/// 14, and the index took 15. Nothing on disk carried either bit at the time.
///
/// Must match the canonical Nim writer's `meta_dat.nim` bit 15
/// (`FlagHasCorrelationIndex`) and the db-backend
/// `ctfs_trace_reader::meta_dat::FLAG_HAS_CORRELATION_INDEX`.
pub const FLAG_HAS_CORRELATION_INDEX: u16 = 0x8000;

/// Flag bit 0 — the MCR fields block follows `recorder_id`
/// (`internal-files.md` §"Metadata (meta.dat)"). Must match the Nim writer's
/// `FlagHasMcrFields`.
pub const FLAG_HAS_MCR_FIELDS: u16 = 0x1;
/// Flag bit 1 — the replay-launch fields block follows (spec §6A.5). Must
/// match the Nim writer's `FlagHasReplayLaunchFields`.
pub const FLAG_HAS_REPLAY_LAUNCH_FIELDS: u16 = 0x2;
/// Flag bit 2 — the layout snapshot block follows (spec §6B.7). Must match the
/// Nim writer's `FlagHasLayoutSnapshot`.
pub const FLAG_HAS_LAYOUT_SNAPSHOT: u16 = 0x4;
/// Flag bit 3 — the trace-filter provenance chain follows (spec §7), possibly
/// empty. Must match the Nim writer's `FlagHasTraceFilterProvenance`.
pub const FLAG_HAS_TRACE_FILTER_PROVENANCE: u16 = 0x8;

/// Every flag bit that announces a block after `recorder_id`.
pub const BLOCK_FLAGS: u16 = FLAG_HAS_MCR_FIELDS | FLAG_HAS_REPLAY_LAUNCH_FIELDS | FLAG_HAS_LAYOUT_SNAPSHOT | FLAG_HAS_TRACE_FILTER_PROVENANCE;

fn encode_varint(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn encode_varint_str(s: &str, out: &mut Vec<u8>) {
    encode_varint(s.len() as u64, out);
    out.extend_from_slice(s.as_bytes());
}

fn decode_varint(data: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    loop {
        if *pos >= data.len() {
            return Err("meta.dat: truncated varint".to_string());
        }
        let byte = data[*pos];
        *pos += 1;
        result |= ((byte & 0x7f) as u64) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    Ok(result)
}

/// Serialize a `meta.dat` byte buffer with no extended flag. `flags` carries
/// the capability bitfield (e.g. [`FLAG_HAS_CALL_STREAM`]).
pub fn encode_meta_dat(recording_id: &str, program: &str, args: &[String], workdir: &str, recorder_id: &str, flags: u16) -> Vec<u8> {
    encode_meta_dat_ext(recording_id, program, args, workdir, recorder_id, flags, 0)
}

/// Serialize a version 7 `meta.dat` byte buffer, `flags_ext` included, with
/// no block after `recorder_id`.
pub fn encode_meta_dat_ext(
    recording_id: &str,
    program: &str,
    args: &[String],
    workdir: &str,
    recorder_id: &str,
    flags: u16,
    ext_flags: u32,
) -> Vec<u8> {
    encode_meta_dat_with_blocks(
        recording_id,
        program,
        args,
        workdir,
        recorder_id,
        flags,
        ext_flags,
        &MetaDatBlocks::default(),
    )
}

/// Serialize a version 7 `meta.dat` byte buffer with the given blocks after
/// `recorder_id`. Each block's flag bit is taken from `blocks`, whatever
/// `flags` says of it: a bit without its block, or a block without its bit,
/// is a header no reader can parse.
#[allow(clippy::too_many_arguments)]
pub fn encode_meta_dat_with_blocks(
    recording_id: &str,
    program: &str,
    args: &[String],
    workdir: &str,
    recorder_id: &str,
    flags: u16,
    ext_flags: u32,
    blocks: &MetaDatBlocks,
) -> Vec<u8> {
    let flags = (flags & !BLOCK_FLAGS) | blocks.flags();
    let mut out = Vec::new();
    out.extend_from_slice(&META_DAT_MAGIC);
    out.extend_from_slice(&META_DAT_VERSION.to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(&ext_flags.to_le_bytes());
    encode_varint_str(recording_id, &mut out);
    encode_varint_str(program, &mut out);
    encode_varint(args.len() as u64, &mut out);
    for a in args {
        encode_varint_str(a, &mut out);
    }
    encode_varint_str(workdir, &mut out);
    encode_varint_str(recorder_id, &mut out);
    blocks.encode(&mut out);
    out
}

/// Read the `flags` field from a `meta.dat` buffer. Returns an error if the
/// header is not a [`META_DAT_VERSION`] header of [`META_DAT_HEADER_SIZE`]
/// bytes, or its `flags_ext` carries an unknown bit.
pub fn read_meta_dat_flags(data: &[u8]) -> Result<u16, String> {
    // The extended word is validated here even though this function returns
    // only the u16, so that an unknown EXTENDED bit refuses the container at
    // the same point an unknown u16 bit would.
    read_meta_dat_ext_flags(data)?;
    let flags = u16::from_le_bytes([data[6], data[7]]);
    // Bits 4 and 14 each select a `paths.dat` record layout, and a record is
    // in one or the other: "Writers MUST NOT set both; readers MUST reject a
    // header that does" (`internal-files.md` §"`paths.dat` line-count table").
    // Refused here, where the header is read, so every `meta_dat_has_*`
    // helper and `decode_meta_dat` inherit it — rather than discovered later
    // as a malformed `paths.dat` record when a path is first asked for. The
    // Nim reader's `readMetaDat` refuses the same header.
    let both = FLAG_HAS_COLUMN_AWARE_STEPS | FLAG_HAS_LINE_COUNT_TABLE;
    if flags & both == both {
        return Err(format!(
            "meta.dat: flags 0x{flags:04x} set both FLAG_HAS_COLUMN_AWARE_STEPS (bit 4) and \
             FLAG_HAS_LINE_COUNT_TABLE (bit 14). Each selects a paths.dat record layout and a record is in one \
             or the other, so the two are mutually exclusive. Spec: codetracer-trace-format-spec/internal-files.md \
             \"`paths.dat` line-count table\""
        ));
    }
    Ok(flags)
}

/// Convenience: returns whether the `has_call_stream` capability flag (bit 8)
/// is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false`
/// (the legacy unified-stream path), never an error — callers treat absence of
/// the flag as "no dedicated call stream".
///
/// # Why swallowing the error is sound here, and where it would not be
///
/// Turning a parse failure into `false` makes an unreadable header
/// indistinguishable from a readable one that clears the bit, which is the
/// shape of a real defect elsewhere. It is sound in this family because none of
/// these helpers is a GATE: the trace-format spec makes stream-presence flags a
/// hint rather than a gate (a writer may stamp one only at close), so every
/// reader in this crate answers presence STRUCTURALLY — see
/// [`crate::call_stream::CallStreamRecord`]'s reader, whose `from_files` spells
/// the argument `_meta`. The version check that decides whether a container may
/// be read at all lives in the container constructors, upstream and separate:
/// `readMetaDat` in the Nim reader and `parse_meta_dat` in the db-backend, both
/// of which propagate the refusal.
///
/// The consequence to keep in view is that after a version bump these helpers
/// answer `false` for every field of a superseded container, because
/// [`read_meta_dat_flags`] refuses its header. That is only harmless while the
/// helper's answer selects nothing that changes a decode. It is not harmless
/// for [`meta_dat_has_interning_tables`] and [`meta_dat_has_column_aware_steps`],
/// which select a record LAYOUT: a caller that consults either of those without
/// having gated on the version first would decode the wrong shape rather than
/// less of it, so those two belong downstream of a container constructor and
/// not in front of one.
pub fn meta_dat_has_call_stream(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_CALL_STREAM != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_step_stream` capability flag (bit 9)
/// is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false`
/// (the legacy unified-stream path), never an error.
pub fn meta_dat_has_step_stream(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_STEP_STREAM != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_value_stream` capability flag (bit 10)
/// is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false`
/// (the legacy unified-stream path), never an error.
pub fn meta_dat_has_value_stream(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_VALUE_STREAM != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_io_event_stream` capability flag (bit
/// 11) is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false`
/// (the legacy unified-stream path), never an error.
pub fn meta_dat_has_io_event_stream(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_IO_EVENT_STREAM != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_interning_tables` capability flag (bit
/// 12) is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false`
/// (the legacy interning path — `events.log` / `paths.json` only), never an
/// error.
pub fn meta_dat_has_interning_tables(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_INTERNING_TABLES != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_span_stream` capability flag (bit 13)
/// is set in a `meta.dat` buffer. A missing/invalid `meta.dat` ⇒ `false` (no
/// span streams), never an error.
pub fn meta_dat_has_span_stream(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_SPAN_STREAM != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_column_aware_steps` flag (bit 4) is
/// set in a `meta.dat` buffer.
///
/// Unlike its siblings this one is **not** merely informative: when it is set,
/// `paths.dat` is Layout A and the step stream's positions address
/// `(line, column)` pairs, so a reader that ignores it decodes the wrong thing
/// rather than less. A missing/invalid `meta.dat` ⇒ `false`.
pub fn meta_dat_has_column_aware_steps(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_COLUMN_AWARE_STEPS != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `has_line_count_table` flag (bit 14) is
/// set. A missing/invalid `meta.dat` ⇒ `false`.
///
/// Belongs to the same family as [`meta_dat_has_column_aware_steps`] and the
/// same caution applies with more force: this one selects a `paths.dat` record
/// LAYOUT, so a caller that consults it without having gated on the version
/// first decodes the wrong shape rather than less of it. Use it downstream of a
/// container constructor, never in front of one.
pub fn meta_dat_has_line_count_table(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_HAS_LINE_COUNT_TABLE != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `supports_column_breakpoints` capability
/// flag (bit 6) is set. A missing/invalid `meta.dat` ⇒ `false`.
pub fn meta_dat_supports_column_breakpoints(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_SUPPORTS_COLUMN_BREAKPOINTS != 0,
        Err(_) => false,
    }
}

/// Convenience: returns whether the `supports_column_motions` capability flag
/// (bit 7) is set. A missing/invalid `meta.dat` ⇒ `false`.
pub fn meta_dat_supports_column_motions(data: &[u8]) -> bool {
    match read_meta_dat_flags(data) {
        Ok(flags) => flags & FLAG_SUPPORTS_COLUMN_MOTIONS != 0,
        Err(_) => false,
    }
}

/// Decode just the `program` string from a `meta.dat` buffer (used by tests
/// asserting on the header round-trip).
pub fn read_meta_dat_program(data: &[u8]) -> Result<String, String> {
    read_meta_dat_flags(data)?; // validates header
    let mut pos = META_DAT_HEADER_SIZE;
    // recording_id
    let len = decode_varint(data, &mut pos)? as usize;
    pos += len;
    // program
    let plen = decode_varint(data, &mut pos)? as usize;
    if pos + plen > data.len() {
        return Err("meta.dat: program extends past end".to_string());
    }
    String::from_utf8(data[pos..pos + plen].to_vec()).map_err(|e| format!("meta.dat: program not UTF-8: {e}"))
}

/// The decoded core field block of a [`META_DAT_VERSION`] header.
///
/// Covers the fields every container carries, in the order
/// `internal-files.md` §"Metadata (meta.dat)" lays them out, and the
/// flag-gated blocks that follow them. `trailing` holds whatever bytes follow
/// the last block, which a well-formed header has none of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaDat {
    pub version: u16,
    pub flags: u16,
    /// The `flags_ext` word.
    pub ext_flags: u32,
    pub recording_id: String,
    pub program: String,
    pub args: Vec<String>,
    pub workdir: String,
    pub recorder_id: String,
    /// The blocks the flags announce.
    pub blocks: MetaDatBlocks,
    pub trailing: Vec<u8>,
}

/// `len` bytes at `pos`, advancing past them, or `what` extends past the end.
fn take<'a>(data: &'a [u8], pos: &mut usize, len: u64, what: &str) -> Result<&'a [u8], String> {
    let bytes = usize::try_from(len)
        .ok()
        .and_then(|len| data.get(*pos..pos.checked_add(len)?))
        .ok_or_else(|| format!("meta.dat: {what} extends past end"))?;
    *pos += bytes.len();
    Ok(bytes)
}

fn decode_varint_str(data: &[u8], pos: &mut usize) -> Result<String, String> {
    let len = decode_varint(data, pos)?;
    let bytes = take(data, pos, len, "string")?;
    String::from_utf8(bytes.to_vec()).map_err(|e| format!("meta.dat: string not UTF-8: {e}"))
}

/// Decode a `meta.dat` buffer into its core fields.
///
/// The inverse of [`encode_meta_dat`]. Exists so a consumer can compare or
/// report the metadata field by field rather than treating the file as an
/// opaque blob — comparing whole `meta.dat` bytes conflates a differing
/// `recording_id`, which differs by construction on every run, with a
/// differing `workdir` or capability flag, which is a defect.
pub fn decode_meta_dat(data: &[u8]) -> Result<MetaDat, String> {
    let flags = read_meta_dat_flags(data)?; // validates magic + version + ext flags
    let version = u16::from_le_bytes([data[4], data[5]]);
    let ext_flags = read_meta_dat_ext_flags(data)?;
    let mut pos = META_DAT_HEADER_SIZE;
    let recording_id = decode_varint_str(data, &mut pos)?;
    let program = decode_varint_str(data, &mut pos)?;
    let args_count = decode_varint(data, &mut pos)? as usize;
    let mut args = Vec::with_capacity(args_count);
    for _ in 0..args_count {
        args.push(decode_varint_str(data, &mut pos)?);
    }
    let workdir = decode_varint_str(data, &mut pos)?;
    let recorder_id = decode_varint_str(data, &mut pos)?;
    let blocks = MetaDatBlocks::decode(flags, data, &mut pos)?;
    Ok(MetaDat {
        version,
        flags,
        ext_flags,
        recording_id,
        program,
        args,
        workdir,
        recorder_id,
        blocks,
        trailing: data[pos..].to_vec(),
    })
}

/// The clock an MCR recording ticks by (`tick_source`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickSource {
    Rdtsc = 0,
    Monotonic = 1,
    PerfCounter = 2,
}

/// The memory ordering an MCR recording's atomics were recorded under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AtomicMode {
    Relaxed = 0,
    SeqCst = 1,
}

/// The MCR fields block (flag bit 0), field for field as the Nim writer's
/// `McrMetaFields`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McrFields {
    pub tick_source: TickSource,
    pub total_threads: u32,
    pub atomic_mode: AtomicMode,
    pub total_events: u64,
    pub total_checkpoints: u32,
    pub start_time_unix_us: u64,
    pub platform: String,
    pub tick_granularity: String,
    /// The tick source as the recorder spelled it.
    pub tick_source_str: String,
    /// The atomic mode as the recorder spelled it.
    pub atomic_mode_str: String,
    /// The start time, ISO 8601.
    pub start_time_str: String,
    /// The hook profile, e.g. `default` or `dotnet`.
    pub hook_profile: String,
    /// The active hook strategies, e.g. `ldpreload`, `seccomp_unotify`.
    pub hook_strategies: Vec<String>,
}

/// The replay-launch fields block (flag bit 1, spec §6A.5): whether the
/// recording ran with address-space randomisation disabled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayLaunchFields {
    pub aslr_disabled: bool,
}

/// The layout snapshot block (flag bit 2, spec §6B.7): the address-space
/// layout hash and the fingerprint it was computed from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutSnapshot {
    pub layout_hash: u64,
    pub layout_fingerprint: Vec<u8>,
}

/// One entry of the trace-filter chain (flag bit 3, spec §7): the filter's
/// path, or an `<inline:...>` sentinel, and the SHA-256 of its source bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterProvenance {
    pub path: String,
    pub sha256: [u8; 32],
}

/// The flag-gated blocks after `recorder_id`, in the order they are laid out.
/// `None` is a block that is absent and its flag bit clear;
/// `filter_provenance: Some(vec![])` is a chain recorded as empty, flag set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetaDatBlocks {
    pub mcr: Option<McrFields>,
    pub replay_launch: Option<ReplayLaunchFields>,
    pub layout_snapshot: Option<LayoutSnapshot>,
    pub filter_provenance: Option<Vec<FilterProvenance>>,
}

impl MetaDatBlocks {
    /// The flag bits announcing the blocks present.
    pub fn flags(&self) -> u16 {
        let bit = |present: bool, flag: u16| if present { flag } else { 0 };
        bit(self.mcr.is_some(), FLAG_HAS_MCR_FIELDS)
            | bit(self.replay_launch.is_some(), FLAG_HAS_REPLAY_LAUNCH_FIELDS)
            | bit(self.layout_snapshot.is_some(), FLAG_HAS_LAYOUT_SNAPSHOT)
            | bit(self.filter_provenance.is_some(), FLAG_HAS_TRACE_FILTER_PROVENANCE)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        if let Some(m) = &self.mcr {
            for v in [
                m.tick_source as u64,
                m.total_threads as u64,
                m.atomic_mode as u64,
                m.total_events,
                m.total_checkpoints as u64,
                m.start_time_unix_us,
            ] {
                encode_varint(v, out);
            }
            for s in [
                &m.platform,
                &m.tick_granularity,
                &m.tick_source_str,
                &m.atomic_mode_str,
                &m.start_time_str,
                &m.hook_profile,
            ] {
                encode_varint_str(s, out);
            }
            encode_varint(m.hook_strategies.len() as u64, out);
            for s in &m.hook_strategies {
                encode_varint_str(s, out);
            }
        }
        if let Some(r) = &self.replay_launch {
            out.push(r.aslr_disabled as u8);
        }
        if let Some(l) = &self.layout_snapshot {
            out.extend_from_slice(&l.layout_hash.to_le_bytes());
            encode_varint(l.layout_fingerprint.len() as u64, out);
            out.extend_from_slice(&l.layout_fingerprint);
        }
        if let Some(chain) = &self.filter_provenance {
            encode_varint(chain.len() as u64, out);
            for entry in chain {
                encode_varint_str(&entry.path, out);
                out.extend_from_slice(&entry.sha256);
            }
        }
    }

    /// The blocks `flags` announces, read from `data` at `pos`. A value out of
    /// its field's range is refused, naming the field.
    fn decode(flags: u16, data: &[u8], pos: &mut usize) -> Result<MetaDatBlocks, String> {
        let mut blocks = MetaDatBlocks::default();
        if flags & FLAG_HAS_MCR_FIELDS != 0 {
            let tick_source = match decode_varint(data, pos)? {
                0 => TickSource::Rdtsc,
                1 => TickSource::Monotonic,
                2 => TickSource::PerfCounter,
                v => return Err(format!("meta.dat: invalid tick_source value {v}")),
            };
            let total_threads = decode_u32(data, pos, "total_threads")?;
            let atomic_mode = match decode_varint(data, pos)? {
                0 => AtomicMode::Relaxed,
                1 => AtomicMode::SeqCst,
                v => return Err(format!("meta.dat: invalid atomic_mode value {v}")),
            };
            let total_events = decode_varint(data, pos)?;
            let total_checkpoints = decode_u32(data, pos, "total_checkpoints")?;
            let start_time_unix_us = decode_varint(data, pos)?;
            let mut strings = Vec::with_capacity(6);
            for _ in 0..6 {
                strings.push(decode_varint_str(data, pos)?);
            }
            let count = decode_varint(data, pos)?;
            let mut hook_strategies = Vec::new();
            for _ in 0..count {
                hook_strategies.push(decode_varint_str(data, pos)?);
            }
            let [platform, tick_granularity, tick_source_str, atomic_mode_str, start_time_str, hook_profile]: [String; 6] =
                strings.try_into().expect("six strings were read");
            blocks.mcr = Some(McrFields {
                tick_source,
                total_threads,
                atomic_mode,
                total_events,
                total_checkpoints,
                start_time_unix_us,
                platform,
                tick_granularity,
                tick_source_str,
                atomic_mode_str,
                start_time_str,
                hook_profile,
                hook_strategies,
            });
        }
        if flags & FLAG_HAS_REPLAY_LAUNCH_FIELDS != 0 {
            let byte = take(data, pos, 1, "replay_launch_fields aslr_disabled byte")?;
            blocks.replay_launch = Some(ReplayLaunchFields { aslr_disabled: byte[0] != 0 });
        }
        if flags & FLAG_HAS_LAYOUT_SNAPSHOT != 0 {
            let hash = take(data, pos, 8, "layout_snapshot hash")?;
            let layout_hash = u64::from_le_bytes(hash.try_into().expect("eight bytes"));
            let len = decode_varint(data, pos)?;
            let layout_fingerprint = take(data, pos, len, "layout_snapshot fingerprint")?.to_vec();
            blocks.layout_snapshot = Some(LayoutSnapshot {
                layout_hash,
                layout_fingerprint,
            });
        }
        if flags & FLAG_HAS_TRACE_FILTER_PROVENANCE != 0 {
            let count = decode_varint(data, pos)?;
            let mut chain = Vec::new();
            for _ in 0..count {
                let path = decode_varint_str(data, pos)?;
                let sha = take(data, pos, 32, "trace_filter sha256")?;
                chain.push(FilterProvenance {
                    path,
                    sha256: sha.try_into().expect("32 bytes"),
                });
            }
            blocks.filter_provenance = Some(chain);
        }
        Ok(blocks)
    }
}

/// A varint field that holds a `u32`; a larger value is refused by name.
fn decode_u32(data: &[u8], pos: &mut usize, field: &str) -> Result<u32, String> {
    let v = decode_varint(data, pos)?;
    u32::try_from(v).map_err(|_| format!("meta.dat: {field} value {v} does not fit 32 bits"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const RID: &str = "01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb";

    /// A REAL schema-version-5 `meta.dat`, produced by the canonical Nim
    /// writer recording one file that is reloaded once, copied out of the
    /// container byte for byte: `flags_ext = 1`, and a path list after
    /// `recorder_id`. Version 6 refuses it.
    const NIM_WRITTEN_V5_META_DAT: &[u8] = &[
        0x43, 0x54, 0x4D, 0x44, 0x05, 0x00, 0x00, 0x4F, 0x01, 0x00, 0x00, 0x00, 0x24, 0x30, 0x31, 0x38, 0x39, 0x30, 0x30, 0x30, 0x30, 0x2D, 0x30,
        0x30, 0x30, 0x30, 0x2D, 0x37, 0x30, 0x30, 0x30, 0x2D, 0x38, 0x30, 0x30, 0x30, 0x2D, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x30, 0x39,
        0x31, 0x64, 0x39, 0x0B, 0x72, 0x65, 0x76, 0x5F, 0x70, 0x72, 0x6F, 0x64, 0x75, 0x63, 0x65, 0x00, 0x00, 0x00, 0x02, 0x12, 0x72, 0x65, 0x73,
        0x3A, 0x2F, 0x2F, 0x72, 0x65, 0x76, 0x2F, 0x70, 0x72, 0x6F, 0x62, 0x65, 0x2E, 0x67, 0x64, 0x12, 0x72, 0x65, 0x73, 0x3A, 0x2F, 0x2F, 0x72,
        0x65, 0x76, 0x2F, 0x70, 0x72, 0x6F, 0x62, 0x65, 0x2E, 0x67, 0x64,
    ];

    /// `internal-files.md` §"Metadata (meta.dat)": a version 7 header is
    /// always 12 bytes, `flags_ext` included, and `recorder_id` is the last
    /// field when no flag-gated block follows — there is no path list.
    #[test]
    fn the_encoder_writes_version_7_with_flags_ext_and_no_path_list() {
        let buf = encode_meta_dat(RID, "prog", &["a".to_string()], "/wd", "rec", FLAG_HAS_STEP_STREAM);
        assert_eq!(&buf[0..4], b"CTMD");
        assert_eq!(u16::from_le_bytes([buf[4], buf[5]]), 7);
        assert_eq!(u16::from_le_bytes([buf[6], buf[7]]), FLAG_HAS_STEP_STREAM);
        assert_eq!(&buf[8..12], &[0, 0, 0, 0], "flags_ext is present and zero");
        let mut want = buf[..12].to_vec();
        for s in [RID, "prog"] {
            want.push(s.len() as u8);
            want.extend_from_slice(s.as_bytes());
        }
        want.push(1);
        want.extend_from_slice(&[1, b'a']);
        for s in ["/wd", "rec"] {
            want.push(s.len() as u8);
            want.extend_from_slice(s.as_bytes());
        }
        assert_eq!(buf, want, "the body ends with recorder_id");

        let ext = encode_meta_dat_ext(RID, "prog", &[], "/wd", "rec", 0, FLAG_EXT_HAS_SOURCE_RELOAD);
        assert_eq!(u16::from_le_bytes([ext[4], ext[5]]), 7, "an extended flag does not change the version");
        assert_eq!(read_meta_dat_ext_flags(&ext), Ok(FLAG_EXT_HAS_SOURCE_RELOAD));
        assert_eq!(meta_dat_body_offset(&ext), 12);
    }

    /// Every version but 7 is refused, naming it: the bytes after
    /// `recorder_id` mean something else at version 5 and below, and a
    /// version 6 trace was written against the fourteen-kind `EventLogKind`
    /// table, so a version 7 reader does not claim it.
    #[test]
    fn every_version_but_7_is_refused_by_name() {
        let buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", 0);
        for v in [1u16, 2, 3, 4, 5, 6, 8, 0xffff] {
            let mut old = buf.clone();
            old[4..6].copy_from_slice(&v.to_le_bytes());
            let err = read_meta_dat_flags(&old).expect_err("must refuse");
            assert!(err.contains(&format!("version {v}")) && err.contains('7'), "{v}: {err}");
            assert!(decode_meta_dat(&old).is_err(), "decode must refuse version {v} too");
        }
        let err = decode_meta_dat(NIM_WRITTEN_V5_META_DAT).expect_err("a real v5 header is refused");
        assert!(err.contains("version 5"), "{err}");
    }

    #[test]
    fn an_unknown_ext_bit_is_refused() {
        let mut buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", 0);
        buf[9] = 0x01; // ext bit 8, which no constant claims
        let err = read_meta_dat_ext_flags(&buf).expect_err("must refuse an unknown ext bit");
        assert!(err.contains("unknown extended flag bits"), "{err}");
        assert!(err.contains("0x00000100"), "the refusal names the bit found: {err}");
        assert!(decode_meta_dat(&buf).is_err());
    }

    /// `flags_ext` bit 1 declares MCR ordered-atomic events. The bit is
    /// allocated by `internal-files.md` §"Extended flags (`flags_ext`)" and is
    /// valid in any header that carries `flags_ext`. This crate walks no MCR
    /// stream, so it lists the bit as known: a header declaring it is read,
    /// alone and beside bit 0, and decodes with the word intact.
    #[test]
    fn a_declared_mcr_ordered_atomic_bit_is_read() {
        let both = FLAG_EXT_HAS_SOURCE_RELOAD | FLAG_EXT_MCR_ORDERED_ATOMIC_EVENTS;
        for ext in [FLAG_EXT_MCR_ORDERED_ATOMIC_EVENTS, both] {
            let buf = encode_meta_dat_ext(RID, "prog", &[], "/wd", "rec", 0, ext);
            assert_eq!(&buf[8..12], &ext.to_le_bytes(), "flags_ext is written as given");
            assert_eq!(
                u16::from_le_bytes([buf[4], buf[5]]),
                META_DAT_VERSION,
                "the bit does not change the version"
            );
            assert_eq!(read_meta_dat_ext_flags(&buf), Ok(ext));
            assert_eq!(read_meta_dat_flags(&buf), Ok(0));
            let m = decode_meta_dat(&buf).expect("a header declaring bit 1 decodes");
            assert_eq!(m.ext_flags, ext);
            assert_eq!(m.recorder_id, "rec");
        }
    }

    /// Bit 2 is not implemented here: refused, naming the bit found and the bits
    /// this reader implements.
    #[test]
    fn ext_bit_2_is_refused_naming_it_and_the_implemented_bits() {
        let buf = encode_meta_dat_ext(RID, "prog", &[], "/wd", "rec", 0, 0x4);
        let err = read_meta_dat_ext_flags(&buf).expect_err("must refuse ext bit 2");
        assert!(err.contains("0x00000004"), "the refusal names the bit found: {err}");
        assert!(err.contains("implements 0x00000003"), "the refusal names the bits implemented: {err}");
        assert!(read_meta_dat_flags(&buf).is_err());
        assert!(decode_meta_dat(&buf).is_err());

        // Beside a known bit, the refusal names only the unknown one, not the
        // whole word.
        let buf = encode_meta_dat_ext(RID, "prog", &[], "/wd", "rec", 0, 0x6);
        let err = read_meta_dat_ext_flags(&buf).expect_err("must refuse bit 2 beside bit 1");
        assert!(err.contains("set: 0x00000004"), "the refusal names the unknown bit: {err}");
        assert!(err.contains("implements 0x00000003"), "the refusal names the bits implemented: {err}");
        assert!(!err.contains("0x00000006"), "the refusal names the unknown bits, not the word: {err}");
        assert!(decode_meta_dat(&buf).is_err());
    }

    /// `internal-files.md` §"`paths.dat` line-count table": "Bits 4 and 14
    /// are mutually exclusive. ... Writers MUST NOT set both; readers MUST
    /// reject a header that does." The refusal is in the flags read, so every
    /// `meta_dat_has_*` helper and [`decode_meta_dat`] inherit it.
    #[test]
    fn a_header_setting_both_paths_dat_layouts_is_refused_naming_the_bits() {
        let header = |flags: u16| -> Vec<u8> {
            let mut h = META_DAT_MAGIC.to_vec();
            h.extend_from_slice(&META_DAT_VERSION.to_le_bytes());
            h.extend_from_slice(&flags.to_le_bytes());
            h.extend_from_slice(&0u32.to_le_bytes());
            assert_eq!(h.len(), META_DAT_HEADER_SIZE);
            h
        };
        let both = header(FLAG_HAS_COLUMN_AWARE_STEPS | FLAG_HAS_LINE_COUNT_TABLE);
        let err = read_meta_dat_flags(&both).expect_err("a header declaring both paths.dat layouts must be refused");
        assert!(err.contains("bit 4") && err.contains("bit 14"), "the refusal names bits 4 and 14: {err}");
        assert!(!meta_dat_has_column_aware_steps(&both));
        assert!(!meta_dat_has_line_count_table(&both));
        // Each bit alone is a valid header.
        assert_eq!(read_meta_dat_flags(&header(FLAG_HAS_COLUMN_AWARE_STEPS)), Ok(FLAG_HAS_COLUMN_AWARE_STEPS));
        assert_eq!(read_meta_dat_flags(&header(FLAG_HAS_LINE_COUNT_TABLE)), Ok(FLAG_HAS_LINE_COUNT_TABLE));
        // The whole-file decoder refuses it too, from any producer.
        for flags in [FLAG_HAS_COLUMN_AWARE_STEPS, FLAG_HAS_LINE_COUNT_TABLE] {
            let mut buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", flags);
            assert!(decode_meta_dat(&buf).is_ok(), "control 0x{flags:04x}");
            buf[6..8].copy_from_slice(&(FLAG_HAS_COLUMN_AWARE_STEPS | FLAG_HAS_LINE_COUNT_TABLE).to_le_bytes());
            assert!(decode_meta_dat(&buf).is_err(), "both bits, starting from 0x{flags:04x}");
        }
    }

    #[test]
    fn a_header_shorter_than_12_bytes_is_refused() {
        let buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", 0);
        for cut in [4usize, 8, 11] {
            let err = read_meta_dat_flags(&buf[..cut]).expect_err("must refuse a short header");
            assert!(err.contains("12"), "{cut}: {err}");
        }
    }

    #[test]
    fn meta_dat_decodes_back_to_the_fields_that_were_encoded() {
        let buf = encode_meta_dat_ext(
            RID,
            "prog",
            &["a".to_string(), "b".to_string()],
            "/wd",
            "rec",
            FLAG_HAS_CALL_STREAM | FLAG_HAS_INTERNING_TABLES,
            FLAG_EXT_HAS_SOURCE_RELOAD,
        );
        let m = decode_meta_dat(&buf).expect("decodes");
        assert_eq!(m.version, META_DAT_VERSION);
        assert_eq!(m.flags, FLAG_HAS_CALL_STREAM | FLAG_HAS_INTERNING_TABLES);
        assert_eq!(m.ext_flags, FLAG_EXT_HAS_SOURCE_RELOAD);
        assert_eq!(m.recording_id, RID);
        assert_eq!(m.program, "prog");
        assert_eq!(m.args, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(m.workdir, "/wd");
        assert_eq!(m.recorder_id, "rec");
        // Nothing follows recorder_id when no extension block is flagged.
        assert!(m.trailing.is_empty(), "trailing = {:?}", m.trailing);
    }

    #[test]
    fn meta_dat_decode_rejects_a_truncated_field_block() {
        // A length prefix that overruns the buffer must be an error, not a
        // panic and not a silently short string.
        let buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", 0);
        for cut in [13usize, 20, buf.len() - 1] {
            assert!(
                decode_meta_dat(&buf[..cut]).is_err(),
                "a meta.dat truncated to {cut} bytes must not decode"
            );
        }
    }

    /// A header at a schema version from before the line index correction is
    /// refused, and the refusal says what reading it anyway would do.
    #[test]
    fn a_header_from_before_the_line_index_correction_is_refused_by_name() {
        let mut buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", FLAG_HAS_STEP_STREAM);
        assert_eq!(read_meta_dat_flags(&buf), Ok(FLAG_HAS_STEP_STREAM));
        buf[4..6].copy_from_slice(&LAST_SHIFTED_GLOBAL_INDEX_VERSION.to_le_bytes());
        let err = read_meta_dat_flags(&buf).expect_err("a pre-correction container must be refused");
        assert!(err.contains("one line high"), "must name the consequence: {err}");
        assert!(err.contains("prefix_sum[path_id] + line"), "must name the superseded encode: {err}");
        assert!(err.contains("Re-record"), "must name the remedy: {err}");
        assert!(!meta_dat_has_step_stream(&buf));
    }

    #[test]
    fn meta_dat_flag_roundtrip() {
        let buf = encode_meta_dat(RID, "prog", &["a".to_string()], "/wd", "rec", FLAG_HAS_CALL_STREAM);
        assert!(meta_dat_has_call_stream(&buf));
        assert_eq!(read_meta_dat_flags(&buf).unwrap(), FLAG_HAS_CALL_STREAM);
        assert_eq!(read_meta_dat_program(&buf).unwrap(), "prog");

        let buf0 = encode_meta_dat(RID, "prog", &[], "", "", 0);
        assert!(!meta_dat_has_call_stream(&buf0));
        assert!(!meta_dat_has_step_stream(&buf0));
    }

    #[test]
    fn meta_dat_step_stream_flag_roundtrip() {
        // Both stream flags can coexist in one meta.dat (M23a writes calls.dat
        // and steps.dat together).
        let buf = encode_meta_dat(RID, "prog", &[], "/wd", "rec", FLAG_HAS_CALL_STREAM | FLAG_HAS_STEP_STREAM);
        assert!(meta_dat_has_call_stream(&buf));
        assert!(meta_dat_has_step_stream(&buf));

        // Step stream alone.
        let buf_step = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_STEP_STREAM);
        assert!(meta_dat_has_step_stream(&buf_step));
        assert!(!meta_dat_has_call_stream(&buf_step));
    }

    #[test]
    fn meta_dat_value_stream_flag_roundtrip() {
        // M23b: a real bundle sets call+step+value bits together.
        let buf = encode_meta_dat(
            RID,
            "prog",
            &[],
            "/wd",
            "rec",
            FLAG_HAS_CALL_STREAM | FLAG_HAS_STEP_STREAM | FLAG_HAS_VALUE_STREAM,
        );
        assert!(meta_dat_has_call_stream(&buf));
        assert!(meta_dat_has_step_stream(&buf));
        assert!(meta_dat_has_value_stream(&buf));

        // Value stream alone.
        let buf_val = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_VALUE_STREAM);
        assert!(meta_dat_has_value_stream(&buf_val));
        assert!(!meta_dat_has_step_stream(&buf_val));
        assert!(!meta_dat_has_call_stream(&buf_val));
    }

    #[test]
    fn meta_dat_io_event_stream_flag_roundtrip() {
        // M23c: a real bundle sets call+step+value+io-event bits together.
        let buf = encode_meta_dat(
            RID,
            "prog",
            &[],
            "/wd",
            "rec",
            FLAG_HAS_CALL_STREAM | FLAG_HAS_STEP_STREAM | FLAG_HAS_VALUE_STREAM | FLAG_HAS_IO_EVENT_STREAM,
        );
        assert!(meta_dat_has_call_stream(&buf));
        assert!(meta_dat_has_step_stream(&buf));
        assert!(meta_dat_has_value_stream(&buf));
        assert!(meta_dat_has_io_event_stream(&buf));

        // I/O event stream alone.
        let buf_io = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_IO_EVENT_STREAM);
        assert!(meta_dat_has_io_event_stream(&buf_io));
        assert!(!meta_dat_has_value_stream(&buf_io));
        assert!(!meta_dat_has_step_stream(&buf_io));
        assert!(!meta_dat_has_call_stream(&buf_io));
    }

    #[test]
    fn meta_dat_interning_tables_flag_roundtrip() {
        // M23d: a real bundle sets call+step+value+io-event+interning bits together.
        let buf = encode_meta_dat(
            RID,
            "prog",
            &[],
            "/wd",
            "rec",
            FLAG_HAS_CALL_STREAM | FLAG_HAS_STEP_STREAM | FLAG_HAS_VALUE_STREAM | FLAG_HAS_IO_EVENT_STREAM | FLAG_HAS_INTERNING_TABLES,
        );
        assert!(meta_dat_has_call_stream(&buf));
        assert!(meta_dat_has_step_stream(&buf));
        assert!(meta_dat_has_value_stream(&buf));
        assert!(meta_dat_has_io_event_stream(&buf));
        assert!(meta_dat_has_interning_tables(&buf));

        // Interning tables alone.
        let buf_it = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_INTERNING_TABLES);
        assert!(meta_dat_has_interning_tables(&buf_it));
        assert!(!meta_dat_has_io_event_stream(&buf_it));
        assert!(!meta_dat_has_value_stream(&buf_it));
        assert!(!meta_dat_has_step_stream(&buf_it));
        assert!(!meta_dat_has_call_stream(&buf_it));
    }

    #[test]
    fn meta_dat_column_flags_roundtrip_and_are_independent() {
        // The three column bits must equal the canonical Nim writer's
        // `FlagHasColumnAwareSteps` / `FlagSupportsColumnBreakpoints` /
        // `FlagSupportsColumnMotions`. A divergence here does not fail loudly —
        // it produces containers the reference reader rejects — so the values
        // are pinned rather than inferred.
        assert_eq!(FLAG_HAS_COLUMN_AWARE_STEPS, 0x10);
        assert_eq!(FLAG_SUPPORTS_COLUMN_BREAKPOINTS, 0x40);
        assert_eq!(FLAG_SUPPORTS_COLUMN_MOTIONS, 0x80);

        let all = encode_meta_dat(
            RID,
            "prog",
            &[],
            "/wd",
            "rec",
            FLAG_HAS_COLUMN_AWARE_STEPS | FLAG_SUPPORTS_COLUMN_BREAKPOINTS | FLAG_SUPPORTS_COLUMN_MOTIONS | FLAG_HAS_STEP_STREAM,
        );
        assert!(meta_dat_has_column_aware_steps(&all));
        assert!(meta_dat_supports_column_breakpoints(&all));
        assert!(meta_dat_supports_column_motions(&all));
        assert!(meta_dat_has_step_stream(&all));

        // The wire-format bit without either capability bit is the ordinary
        // case: columns are on the wire, the GUI offers no per-column
        // affordances. Each accessor must be able to answer `false` while its
        // neighbours answer `true`, or none of the three is really a reading.
        let wire_only = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_COLUMN_AWARE_STEPS);
        assert!(meta_dat_has_column_aware_steps(&wire_only));
        assert!(!meta_dat_supports_column_breakpoints(&wire_only));
        assert!(!meta_dat_supports_column_motions(&wire_only));

        // And a line-only bundle must report all three clear even though its
        // stream bits are set — the case every existing recorder produces.
        let line_only = encode_meta_dat(
            RID,
            "prog",
            &[],
            "",
            "",
            FLAG_HAS_STEP_STREAM | FLAG_HAS_VALUE_STREAM | FLAG_HAS_INTERNING_TABLES,
        );
        assert!(!meta_dat_has_column_aware_steps(&line_only));
        assert!(!meta_dat_supports_column_breakpoints(&line_only));
        assert!(!meta_dat_supports_column_motions(&line_only));
    }

    #[test]
    fn meta_dat_span_stream_flag_roundtrip() {
        // RS-M1: bit 13. The value MUST match the canonical Nim writer's
        // `FlagHasSpanStream`; a divergence here silently splits the registry.
        assert_eq!(FLAG_HAS_SPAN_STREAM, 0x2000);

        let buf = encode_meta_dat(
            RID,
            "prog",
            &[],
            "/wd",
            "rec",
            FLAG_HAS_CALL_STREAM
                | FLAG_HAS_STEP_STREAM
                | FLAG_HAS_VALUE_STREAM
                | FLAG_HAS_IO_EVENT_STREAM
                | FLAG_HAS_INTERNING_TABLES
                | FLAG_HAS_SPAN_STREAM,
        );
        assert!(meta_dat_has_span_stream(&buf));
        assert!(meta_dat_has_interning_tables(&buf));
        assert!(meta_dat_has_io_event_stream(&buf));

        // Span stream alone.
        let buf_sp = encode_meta_dat(RID, "prog", &[], "", "", FLAG_HAS_SPAN_STREAM);
        assert!(meta_dat_has_span_stream(&buf_sp));
        assert!(!meta_dat_has_interning_tables(&buf_sp));
        assert!(!meta_dat_has_io_event_stream(&buf_sp));
        assert!(!meta_dat_has_value_stream(&buf_sp));
        assert!(!meta_dat_has_step_stream(&buf_sp));
        assert!(!meta_dat_has_call_stream(&buf_sp));

        // A container without spans must leave the bit clear.
        let buf_none = encode_meta_dat(RID, "prog", &[], "", "", 0);
        assert!(!meta_dat_has_span_stream(&buf_none));
    }

    fn every_block() -> MetaDatBlocks {
        MetaDatBlocks {
            mcr: Some(McrFields {
                tick_source: TickSource::PerfCounter,
                total_threads: 7,
                atomic_mode: AtomicMode::SeqCst,
                total_events: 1 << 40,
                total_checkpoints: 300,
                start_time_unix_us: 1_760_000_000_000_000,
                platform: "linux-x86_64".into(),
                tick_granularity: "ns".into(),
                tick_source_str: "perf_counter".into(),
                atomic_mode_str: "seq_cst".into(),
                start_time_str: "2026-10-05T22:00:00Z".into(),
                hook_profile: "default".into(),
                hook_strategies: vec!["ldpreload".into(), "seccomp_unotify".into()],
            }),
            replay_launch: Some(ReplayLaunchFields { aslr_disabled: true }),
            layout_snapshot: Some(LayoutSnapshot {
                layout_hash: 0x0123_4567_89ab_cdef,
                layout_fingerprint: (0..200u8).collect(),
            }),
            filter_provenance: Some(vec![
                FilterProvenance {
                    path: "<inline:builtin-default>".into(),
                    sha256: [0xab; 32],
                },
                FilterProvenance {
                    path: "/p/.trace-filter.toml".into(),
                    sha256: core::array::from_fn(|i| i as u8),
                },
            ]),
        }
    }

    /// Every block reads back as written, each announced by its own flag bit
    /// and nothing after the last; a flag bit passed without its block is
    /// cleared, and a provenance chain recorded empty keeps its bit.
    #[test]
    fn every_block_round_trips_under_its_own_flag_bit() {
        let blocks = every_block();
        let buf = encode_meta_dat_with_blocks(RID, "prog", &[], "/wd", "rec", FLAG_HAS_STEP_STREAM, 0, &blocks);
        let m = decode_meta_dat(&buf).unwrap();
        assert_eq!(m.flags, FLAG_HAS_STEP_STREAM | BLOCK_FLAGS);
        assert_eq!(m.blocks, blocks);
        assert!(m.trailing.is_empty());

        let none = encode_meta_dat_ext(RID, "prog", &[], "/wd", "rec", BLOCK_FLAGS, 0);
        assert_eq!(read_meta_dat_flags(&none), Ok(0), "no block, no bit");

        let empty_chain = MetaDatBlocks {
            filter_provenance: Some(Vec::new()),
            ..MetaDatBlocks::default()
        };
        let buf = encode_meta_dat_with_blocks(RID, "prog", &[], "/wd", "rec", 0, 0, &empty_chain);
        let m = decode_meta_dat(&buf).unwrap();
        assert_eq!(m.flags, FLAG_HAS_TRACE_FILTER_PROVENANCE);
        assert_eq!(m.blocks, empty_chain);
    }

    /// Cut anywhere inside the blocks, or carrying a value outside its field,
    /// the header is refused rather than read short.
    #[test]
    fn a_cut_or_out_of_range_block_is_refused() {
        let buf = encode_meta_dat_with_blocks(RID, "prog", &[], "/wd", "rec", 0, 0, &every_block());
        let core_end = encode_meta_dat(RID, "prog", &[], "/wd", "rec", 0).len();
        for cut in core_end..buf.len() {
            assert!(decode_meta_dat(&buf[..cut]).is_err(), "cut at {cut} of {}", buf.len());
        }
        let mut bad = buf.clone();
        bad[core_end] = 3;
        assert_eq!(decode_meta_dat(&bad).unwrap_err(), "meta.dat: invalid tick_source value 3");
        let mut bad = buf;
        bad[core_end + 2] = 2;
        assert_eq!(decode_meta_dat(&bad).unwrap_err(), "meta.dat: invalid atomic_mode value 2");
    }
}
