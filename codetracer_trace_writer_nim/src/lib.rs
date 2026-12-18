//! TraceWriter implementation that delegates to the Nim `codetracer-trace-format-nim` C library.
//!
//! This crate is a drop-in replacement for `codetracer_trace_writer`. Recorders can switch
//! by changing a single dependency in their `Cargo.toml`.

use std::error::Error;
use std::ffi::{CStr, CString};
use std::path::Path;
use std::sync::Once;

use codetracer_trace_types::*;

// The Nim static library calls libzstd. Referencing `zstd-sys` keeps it in
// the dependency graph so its (toolchain-built) libzstd is on the final
// link line and resolves those symbols. Not used from Rust directly.
use zstd_sys as _;

// ---------------------------------------------------------------------------
// FFI declarations (must match codetracer_trace_writer.h)
// ---------------------------------------------------------------------------

extern "C" {
    fn codetracer_trace_writer_init();

    fn trace_writer_last_error() -> *const std::os::raw::c_char;

    fn trace_writer_build_config() -> *const std::os::raw::c_char;

    fn trace_writer_new(program: *const std::os::raw::c_char, format: i32) -> *mut std::ffi::c_void;
    fn trace_writer_free(handle: *mut std::ffi::c_void);
    fn trace_writer_close(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_begin_in_memory(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_container_ready(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_container_ptr(handle: *mut std::ffi::c_void) -> *const u8;
    fn trace_writer_container_len(handle: *mut std::ffi::c_void) -> usize;

    fn trace_writer_begin_metadata(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> i32;
    fn trace_writer_finish_metadata(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_begin_events(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> i32;
    fn trace_writer_finish_events(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_begin_paths(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> i32;
    fn trace_writer_finish_paths(handle: *mut std::ffi::c_void) -> i32;

    fn trace_writer_start(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char, line: i64);
    fn trace_writer_set_workdir(handle: *mut std::ffi::c_void, workdir: *const std::os::raw::c_char);
    fn trace_writer_set_recording_id(handle: *mut std::ffi::c_void, recording_id: *const std::os::raw::c_char) -> i32;
    fn trace_writer_set_compact_threshold(handle: *mut std::ffi::c_void, raw_bytes: u64) -> i32;

    fn ct_container_create(path: *const std::os::raw::c_char, block_size: u32) -> i32;
    fn ct_container_append_files(
        path: *const std::os::raw::c_char,
        names: *const *const std::os::raw::c_char,
        contents: *const *const u8,
        lengths: *const usize,
        count: usize,
    ) -> i32;
    fn trace_writer_set_args(handle: *mut std::ffi::c_void, args: *const *const u8, arg_lens: *const usize, args_count: usize);
    fn trace_writer_register_step(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char, line: i64);

    fn trace_writer_ensure_function_id(
        handle: *mut std::ffi::c_void,
        name: *const std::os::raw::c_char,
        path: *const std::os::raw::c_char,
        line: i64,
    ) -> usize;

    fn trace_writer_ensure_type_id(handle: *mut std::ffi::c_void, kind: i32, lang_type: *const std::os::raw::c_char) -> usize;

    fn trace_writer_register_call(handle: *mut std::ffi::c_void, function_id: usize);
    /// Stage one (name, CBOR-encoded value) argument for the next
    /// `trace_writer_register_call`.  Multiple calls accumulate; the buffer
    /// is consumed and cleared by the next `trace_writer_register_call`.
    fn trace_writer_register_call_arg(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char, cbor_data: *const u8, cbor_len: usize);
    fn trace_writer_mark_current_call_as_entry(handle: *mut std::ffi::c_void) -> std::os::raw::c_int;
    fn trace_writer_register_return(handle: *mut std::ffi::c_void);

    // Kept for ABI compatibility — the `_by_type_id` form below replaced this
    // one at every call site in this binding, but the C ABI still exports it
    // for callers that have a type NAME rather than an interned id.
    #[allow(dead_code)]
    fn trace_writer_register_return_int(handle: *mut std::ffi::c_void, value: i64, type_kind: i32, type_name: *const std::os::raw::c_char);
    // THE `_by_type_id` FORMS EXIST SO THIS WRAPPER DOES NOT HAVE TO INVENT A
    // TYPE NAME. A `ValueRecord::{Int,Float,Bool}` carries a TypeId and no name;
    // every name-taking entry interns whatever it is given, so passing a
    // synthesised `type_{id}` interned a type the recorder never declared. A
    // dangling id is refused and named through `trace_writer_last_error`.
    fn trace_writer_register_return_int_by_type_id(handle: *mut std::ffi::c_void, value: i64, type_id: usize);
    fn trace_writer_register_variable_int_by_type_id(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char, value: i64, type_id: usize);
    // Kept for ABI compatibility — the wrapper now routes every non-Int /
    // non-None return value through the streaming-encoder CBOR path so
    // typed variants (Bool, String, Float, Char, Struct, ...) survive
    // intact.  Recorders that still want a stringified payload can call
    // this directly, but the FFI surface keeps the binding to avoid an
    // ABI break for out-of-tree consumers.
    #[allow(dead_code)]
    fn trace_writer_register_return_raw(
        handle: *mut std::ffi::c_void,
        value_repr: *const std::os::raw::c_char,
        type_kind: i32,
        type_name: *const std::os::raw::c_char,
    );

    // Kept for ABI compatibility — see `trace_writer_register_return_int`.
    #[allow(dead_code)]
    fn trace_writer_register_variable_int(
        handle: *mut std::ffi::c_void,
        name: *const std::os::raw::c_char,
        value: i64,
        type_kind: i32,
        type_name: *const std::os::raw::c_char,
    );
    // Kept for ABI compatibility — see `trace_writer_register_return_raw`.
    #[allow(dead_code)]
    fn trace_writer_register_variable_raw(
        handle: *mut std::ffi::c_void,
        name: *const std::os::raw::c_char,
        value_repr: *const std::os::raw::c_char,
        type_kind: i32,
        type_name: *const std::os::raw::c_char,
    );

    fn trace_writer_register_variable_cbor(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char, cbor_data: *const u8, cbor_len: usize);

    fn trace_writer_register_return_cbor(handle: *mut std::ffi::c_void, cbor_data: *const u8, cbor_len: usize);

    /// Record `target_name = <rvalue>` on the step currently being buffered.
    ///
    /// `rvalue_cbor` is the serde-CBOR encoding of [`RValue`]; `pass_by` is the
    /// [`PassBy`] discriminant in declaration order (0 = Value, 1 = Reference).
    /// The record reaches the trace as a tag-9 `Assignment` value-stream event
    /// (`trace-events.md` §"Value Stream Events"). Returns 0 on success.
    fn trace_writer_register_assignment(
        handle: *mut std::ffi::c_void,
        target_name: *const std::os::raw::c_char,
        pass_by: u8,
        rvalue_cbor: *const u8,
        rvalue_cbor_len: usize,
    ) -> i32;
    fn trace_writer_register_drop_variables(handle: *mut std::ffi::c_void, names: *const *const std::os::raw::c_char, count: usize) -> i32;
    fn trace_writer_register_drop_variable(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char) -> i32;
    // The place model, value-stream tags 1 and 4-8 (`trace-events.md`
    // §"Value Stream"). Each returns 0, or 1 with the reason in
    // `trace_writer_last_error`.
    fn trace_writer_bind_variable(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char, place: i64) -> i32;
    fn trace_writer_register_cell_value(handle: *mut std::ffi::c_void, place: i64, value_cbor: *const u8, value_cbor_len: usize) -> i32;
    fn trace_writer_register_compound_value(handle: *mut std::ffi::c_void, place: i64, value_cbor: *const u8, value_cbor_len: usize) -> i32;
    fn trace_writer_assign_cell(handle: *mut std::ffi::c_void, place: i64, new_value_cbor: *const u8, new_value_cbor_len: usize) -> i32;
    fn trace_writer_assign_compound_item(handle: *mut std::ffi::c_void, place: i64, index: u64, item_place: i64) -> i32;
    fn trace_writer_register_variable_cell(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char, place: i64) -> i32;
    fn trace_writer_declare_source_reload(handle: *mut std::ffi::c_void) -> i32;

    // ----- Streaming value encoder -----

    fn ct_value_encoder_new() -> *mut std::ffi::c_void;
    fn ct_value_encoder_free(h: *mut std::ffi::c_void);
    fn ct_value_encoder_reset(h: *mut std::ffi::c_void);

    fn ct_value_write_int(h: *mut std::ffi::c_void, value: i64, type_id: u64) -> i32;
    fn ct_value_write_float(h: *mut std::ffi::c_void, value: f64, type_id: u64) -> i32;
    fn ct_value_write_bool_typed(h: *mut std::ffi::c_void, value: i32, type_id: u64) -> i32;
    fn ct_value_write_string(h: *mut std::ffi::c_void, data: *const u8, len: usize, type_id: u64) -> i32;
    fn ct_value_write_none_typed(h: *mut std::ffi::c_void, type_id: u64) -> i32;
    fn ct_value_write_raw(h: *mut std::ffi::c_void, data: *const u8, len: usize, type_id: u64) -> i32;
    fn ct_value_write_error(h: *mut std::ffi::c_void, data: *const u8, len: usize, type_id: u64) -> i32;

    fn ct_value_begin_struct(h: *mut std::ffi::c_void, type_id: u64, field_count: i32) -> i32;
    fn ct_value_begin_sequence(h: *mut std::ffi::c_void, type_id: u64, element_count: i32) -> i32;
    fn ct_value_begin_sequence_with_slice(h: *mut std::ffi::c_void, type_id: u64, element_count: i32, is_slice: i32) -> i32;
    fn ct_value_begin_tuple(h: *mut std::ffi::c_void, type_id: u64, element_count: i32) -> i32;
    fn ct_value_begin_variant(h: *mut std::ffi::c_void, discriminator: *const u8, disc_len: usize, type_id: u64) -> i32;
    fn ct_value_begin_reference(h: *mut std::ffi::c_void, address: u64, mutable: i32, type_id: u64) -> i32;
    fn ct_value_end_compound(h: *mut std::ffi::c_void) -> i32;

    fn ct_value_write_char(h: *mut std::ffi::c_void, codepoint: u32, type_id: u64) -> i32;
    fn ct_value_write_bigint(h: *mut std::ffi::c_void, data: *const u8, len: usize, negative: i32, type_id: u64) -> i32;

    fn ct_value_get_bytes(h: *mut std::ffi::c_void, out_len: *mut usize) -> *const u8;

    fn trace_writer_register_special_event(
        handle: *mut std::ffi::c_void,
        kind: i32,
        metadata: *const std::os::raw::c_char,
        content: *const std::os::raw::c_char,
    );

    // Thread lifecycle events.  Added so recorders can route
    // `TraceLowLevelEvent::ThreadStart / ThreadExit / ThreadSwitch` through
    // dedicated entry points instead of `add_event`, which used to be a silent
    // no-op on the Nim multi-stream backend (incidents 1.21 / 1.22 / 1.27).
    fn trace_writer_register_thread_start(handle: *mut std::ffi::c_void, thread_id: u64);
    fn trace_writer_register_thread_exit(handle: *mut std::ffi::c_void, thread_id: u64);
    fn trace_writer_register_thread_switch(handle: *mut std::ffi::c_void, thread_id: u64);

    // ----- Exceptions -----
    //
    // Raise and Catch exec records, and the exception a call exits by.
    fn trace_writer_register_raise(handle: *mut std::ffi::c_void, exception_type_id: u64, message: *const u8, message_len: usize);
    fn trace_writer_register_catch(handle: *mut std::ffi::c_void, exception_type_id: u64);
    fn trace_writer_register_return_exception(handle: *mut std::ffi::c_void, exception_cbor: *const u8, exception_len: usize);

    // ----- Request / interval spans (RS-M1) -----
    //
    // A span is a bounded, labeled interval of execution — an HTTP request, a
    // process, a test — appended to the container's `spans.dat` stream instead
    // of a `codetracer_spans.jsonl` sidecar.  Spec:
    // `codetracer-specs/Trace-Files/CTFS-Request-Span-Streams.md`.  Only the
    // multi-stream backend supports spans. A reader finds the stream by the
    // presence of `spans.dat`; the writer leaves meta.dat bit 13 clear, since
    // meta.dat is written before the first span.
    fn trace_writer_register_span(
        handle: *mut std::ffi::c_void,
        span_id: u64,
        parent_span_id: u64,
        flags: u8,
        status: u8,
        start_wall_ns: u64,
        end_wall_ns: u64,
        process_ord: u64,
        thread_id: u64,
        start_step: u64,
        end_step: u64,
        external_recording: *const std::os::raw::c_char,
        external_path: *const std::os::raw::c_char,
        span_type: *const std::os::raw::c_char,
        label: *const std::os::raw::c_char,
        structural: u8,
        metadata_keys: *const *const std::os::raw::c_char,
        metadata_values: *const *const std::os::raw::c_char,
        metadata_count: usize,
    ) -> i32;
    fn trace_writer_flush_spans(handle: *mut std::ffi::c_void) -> i32;
    fn trace_writer_begin_crossing(handle: *mut std::ffi::c_void, span_type: *const std::os::raw::c_char) -> u64;
    fn trace_writer_end_crossing(handle: *mut std::ffi::c_void, span_id: u64) -> i32;

    // ----- Correlation markers -----
    //
    // Implemented once in the shared writer, as spans are, so the ~20 CTFS
    // recorders bind to it rather than each constructing the payload: a
    // recorder whose field names drifted would write markers that are
    // INVISIBLE rather than broken, and nothing would report an error.
    //
    // Every string is (ptr, len), never NUL-terminated — a host string may
    // legally contain NUL (Ruby's can), and `str_to_cstring` on that path is
    // a known process-wedge regression.
    fn trace_writer_ensure_marker_id(handle: *mut std::ffi::c_void, label: *const u8, label_len: usize, out_id: *mut u64) -> i32;
    fn trace_writer_mark_correlation_by_id(
        handle: *mut std::ffi::c_void,
        marker_id: u64,
        boundary_label: *const u8,
        boundary_label_len: usize,
        direction: *const u8,
        direction_len: usize,
        key_value: *const u8,
        key_value_len: usize,
        show_value: *const u8,
        show_value_len: usize,
        description: *const u8,
        description_len: usize,
        key_text: *const u8,
        key_text_len: usize,
        show_text: *const u8,
        show_text_len: usize,
    ) -> i32;
    fn trace_writer_mark_correlation(
        handle: *mut std::ffi::c_void,
        direction: *const u8,
        direction_len: usize,
        boundary_id: *const u8,
        boundary_id_len: usize,
        key_value: *const u8,
        key_value_len: usize,
        show_value: *const u8,
        show_value_len: usize,
        description: *const u8,
        description_len: usize,
        key_text: *const u8,
        key_text_len: usize,
        show_text: *const u8,
        show_text_len: usize,
    ) -> i32;
    fn trace_writer_mark_span_coverage(
        handle: *mut std::ffi::c_void,
        trace_id: *const u8,
        trace_id_len: usize,
        span_id: *const u8,
        span_id_len: usize,
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> i32;
    fn trace_writer_mark_span_coverage_hex(
        handle: *mut std::ffi::c_void,
        trace_id_hex: *const u8,
        trace_id_hex_len: usize,
        span_id_hex: *const u8,
        span_id_hex_len: usize,
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> i32;
    // The exec-stream index the next registered event will occupy — the
    // `start_step` a span opened right now must carry.  See
    // `NimTraceWriter::next_step_index` for why a recorder must not count its
    // own `register_step` calls instead.
    fn trace_writer_next_step_index(handle: *mut std::ffi::c_void) -> u64;
    // Read side: the span stream of a finished container as JSON.  Freed with
    // ct_free_buffer.
    fn ct_spans_json(path: *const std::os::raw::c_char, settled: i32, out_len: *mut usize) -> *mut u8;
    fn ct_span_types_json(path: *const std::os::raw::c_char, out_len: *mut usize) -> *mut u8;

    // Line hits and the correlation index: the writer's opt-in, and the read
    // side over a finished container. Each reader returns 0 with a JSON
    // document (freed with ct_free_buffer), 1 when the member is absent, -1
    // on failure.
    fn trace_writer_enable_linehits(handle: *mut std::ffi::c_void) -> i32;
    fn ct_linehits_json(path: *const std::os::raw::c_char, out_buf: *mut *mut u8, out_len: *mut usize) -> i32;
    fn ct_correlation_index_json(path: *const std::os::raw::c_char, out_buf: *mut *mut u8, out_len: *mut usize) -> i32;
    fn ct_correlation_lookup_span(
        path: *const std::os::raw::c_char,
        trace_id: *const u8,
        trace_id_len: usize,
        span_id: *const u8,
        span_id_len: usize,
        out_buf: *mut *mut u8,
        out_len: *mut usize,
    ) -> i32;
    fn ct_correlation_lookup_boundary(
        path: *const std::os::raw::c_char,
        marker_id: u64,
        key_value: *const u8,
        key_value_len: usize,
        out_buf: *mut *mut u8,
        out_len: *mut usize,
    ) -> i32;
    fn ct_marker_labels_json(path: *const std::os::raw::c_char, out_buf: *mut *mut u8, out_len: *mut usize) -> i32;

    // ----- Column-aware step mode (P6.3 / P6.4) -----
    //
    // Mirrors the Nim multi-stream writer's column-aware API.  Recorders
    // that capture column information (Python `co_positions`, DWARF
    // column extraction, Cairo source maps) call `enable_column_aware_steps`
    // *before* any step is registered, then `register_delta_column` for
    // every column-only move.  See `codetracer-trace-format-spec/trace-events.md`
    // §"Column Encoding — `DeltaColumn` (chosen)" and §"Reader Behaviour
    // and Back-Compat".
    fn trace_writer_enable_column_aware_steps(handle: *mut std::ffi::c_void);
    fn trace_writer_register_delta_column(handle: *mut std::ffi::c_void, column_delta: i64);

    // ----- Column-aware capability flags (M-capability-flags) -----
    //
    // The Nim FFI exposes two capability opt-ins that flip dedicated
    // meta.dat header bits separate from `FLAG_HAS_COLUMN_AWARE_STEPS`.
    // The GUI uses them to decide whether to expose per-column
    // breakpoints and per-column motions.  See spec
    // `codetracer-trace-format-spec/internal-files.md` § "Column-Aware
    // Capability Flags".  Both calls implicitly enable column-aware
    // step encoding so a recorder doesn't have to call both APIs.
    fn trace_writer_enable_column_breakpoints_support(handle: *mut std::ffi::c_void);
    fn trace_writer_enable_column_motions_support(handle: *mut std::ffi::c_void);

    // P1.3: register a path together with its per-line column counts
    // (paths.dat Layout A).  `line_count` is the number of u32 entries in
    // `line_lengths`; pass 0 + NULL when the per-line data isn't available
    // (column resolution falls back to surfacing `None` at read time).
    // When the writer is not in column-aware mode the `line_lengths`
    // argument is ignored and the legacy paths.dat record format is
    // preserved byte-for-byte.
    fn trace_writer_register_path_with_line_lengths(
        handle: *mut std::ffi::c_void,
        path: *const std::os::raw::c_char,
        line_count: i32,
        line_lengths: *const u32,
    ) -> i32;

    // Opt the writer into recording a per-file line count in every
    // paths.dat record (meta.dat bit 14, FLAG_HAS_LINE_COUNT_TABLE), so a
    // reader lays the line-only position space out from the recorded sizes
    // instead of assuming DEFAULT_LINES_PER_FILE for each file.
    //
    // Must be called before the first path is registered, and is refused on
    // a column-aware writer. After it, every path MUST come through
    // `trace_writer_register_path_with_line_count` — the implicit
    // registration `trace_writer_register_step` performs has no count to
    // record and is refused by name.
    fn trace_writer_enable_line_count_table(handle: *mut std::ffi::c_void) -> i32;

    // Register a path together with the number of lines its file has, which
    // sizes the file's slot in the line-only position space. A count of 0 is
    // refused: a file sized 0 shares its base with the next one.
    fn trace_writer_register_path_with_line_count(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char, line_count: u64) -> i32;

    // Register a NEW VERSION of an already-registered path (paths.dat path
    // versions) and return the writer's id for it; `u64::MAX` on failure.
    fn trace_writer_register_path_version(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char, line_count: u64) -> u64;

    // The id a bare step on `path` is attributed to now; `u64::MAX` on failure.
    fn trace_writer_current_path_id(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> u64;

    // Intern `path` in paths.dat now and return its id; `u64::MAX` on failure.
    fn trace_writer_register_path(handle: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> u64;

    // Intern `name` in varnames.dat now and return its id; `u64::MAX` on failure.
    fn trace_writer_register_variable_name(handle: *mut std::ffi::c_void, name: *const std::os::raw::c_char) -> u64;

    // Write a SourceReload marker (tag 0x08); returns its 1-based ordinal, or
    // 0 on failure.
    fn trace_writer_register_source_reload(
        handle: *mut std::ffi::c_void,
        changed: *const SourceReloadChange,
        changed_count: usize,
        in_flight_frames: u64,
    ) -> u64;

    // Alternate Source Views (Deminification Support — spec section
    // "Alternate Source Views" in
    // `codetracer-trace-format-spec/internal-files.md`).  Buffers one
    // formatted view of one source path; emitted into the trace's
    // `source_views.dat` / `source_views.off` files at close time and
    // sets `FLAG_HAS_ALTERNATE_SOURCE_VIEWS` (bit 5) on `meta.dat`.
    //
    // `path_id` must refer to a path already registered.  `view_name`
    // does not need to be NUL-terminated — pass the explicit length.
    // `content` and `sourcemap` are byte buffers (content is UTF-8
    // formatted source; sourcemap is Sourcemap V3 JSON, may be empty
    // for "no sourcemap").  Returns the new view's 0-based index on
    // success, or -1 on error.
    fn trace_writer_register_source_view(
        handle: *mut std::ffi::c_void,
        path_id: u64,
        view_kind: u8,
        view_name: *const std::os::raw::c_char,
        view_name_len: usize,
        content: *const u8,
        content_len: usize,
        sourcemap: *const u8,
        sourcemap_len: usize,
    ) -> i64;

    // ----- trace-filter provenance (TF-M7, spec §7) -----
    //
    // Recorders integrating `codetracer_trace_filter` call these to embed
    // the composed filter chain (builtin → auto-discovered → env → CLI)
    // into `meta.dat` so post-trace audit tools can verify which rules
    // produced the trace.  Each `add_filter_provenance` entry appends one
    // (path, sha256) pair in composition order; `record_empty_filter_provenance`
    // flips a flag for the rare "implements filters but the chain happens
    // to be empty" case.
    fn trace_writer_add_filter_provenance(
        handle: *mut std::ffi::c_void,
        path: *const u8,
        path_len: usize,
        sha256_bytes: *const u8,
        sha256_len: usize,
    ) -> i32;
    fn trace_writer_record_empty_filter_provenance(handle: *mut std::ffi::c_void) -> i32;

    // ----- the other flag-gated meta.dat blocks (internal-files.md
    // "Extended Fields"): MCR fields, replay-launch fields, layout snapshot -----
    fn trace_writer_set_mcr_fields(
        handle: *mut std::ffi::c_void,
        tick_source: i32,
        total_threads: u32,
        atomic_mode: i32,
        total_events: u64,
        total_checkpoints: u32,
        start_time_unix_us: u64,
        platform: *const std::os::raw::c_char,
        tick_granularity: *const std::os::raw::c_char,
        tick_source_str: *const std::os::raw::c_char,
        atomic_mode_str: *const std::os::raw::c_char,
        start_time_str: *const std::os::raw::c_char,
        hook_profile: *const std::os::raw::c_char,
        hook_strategies: *const *const std::os::raw::c_char,
        hook_strategies_count: usize,
    ) -> i32;
    fn trace_writer_set_replay_launch_fields(handle: *mut std::ffi::c_void, aslr_disabled: i32) -> i32;
    fn trace_writer_set_layout_snapshot(handle: *mut std::ffi::c_void, layout_hash: u64, fingerprint: *const u8, fingerprint_len: usize) -> i32;

    // ----- meta.dat -----

    fn ct_write_meta_dat(handle: *mut std::ffi::c_void, recorder_id: *const u8, recorder_id_len: usize) -> i32;

    fn ct_read_meta_dat(data: *const u8, len: usize) -> *mut std::ffi::c_void;
    fn ct_meta_dat_program(h: *mut std::ffi::c_void, out_len: *mut usize) -> *const u8;
    fn ct_meta_dat_workdir(h: *mut std::ffi::c_void, out_len: *mut usize) -> *const u8;
    fn ct_meta_dat_args_count(h: *mut std::ffi::c_void) -> usize;
    fn ct_meta_dat_arg(h: *mut std::ffi::c_void, idx: usize, out_len: *mut usize) -> *const u8;
    fn ct_meta_dat_recorder_id(h: *mut std::ffi::c_void, out_len: *mut usize) -> *const u8;
    fn ct_meta_dat_free(h: *mut std::ffi::c_void);

    // ----- Trace reader (NewTraceReader) -----

    fn ct_reader_open_bytes(data: *const std::ffi::c_void, length: usize) -> *mut std::ffi::c_void;
    fn ct_reader_open(path: *const std::os::raw::c_char) -> *mut std::ffi::c_void;
    fn ct_reader_refresh(h: *mut std::ffi::c_void, path: *const std::os::raw::c_char) -> i32;
    fn ct_reader_close(h: *mut std::ffi::c_void);

    fn ct_reader_step_count(h: *mut std::ffi::c_void) -> u64;
    fn ct_reader_logical_step_count(h: *mut std::ffi::c_void) -> u64;
    fn ct_reader_call_count(h: *mut std::ffi::c_void) -> u64;
    fn ct_reader_recorded_entry(h: *mut std::ffi::c_void, call_key: *mut u64, function_id: *mut u64, entry_step: *mut u64) -> i32;
    fn ct_reader_event_count(h: *mut std::ffi::c_void) -> u64;

    fn ct_reader_path_count(h: *mut std::ffi::c_void) -> u64;

    /// P1.3 round-trip helper: return the addressable column count of
    /// `line_index0` (0-indexed) in the file with id `file_id`.  Returns
    /// 0 on success (writes the value via `out_value`); returns 1 when
    /// the trace is not column-aware or no per-line data exists for
    /// `(file_id, line_index0)`.
    fn ct_reader_line_length(h: *mut std::ffi::c_void, file_id: u64, line_index0: u32, out_value: *mut u32) -> i32;
    fn ct_reader_function_count(h: *mut std::ffi::c_void) -> u64;
    fn ct_reader_type_count(h: *mut std::ffi::c_void) -> u64;
    fn ct_reader_varname_count(h: *mut std::ffi::c_void) -> u64;

    fn ct_reader_path(h: *mut std::ffi::c_void, id: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_function(h: *mut std::ffi::c_void, id: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_type_name(h: *mut std::ffi::c_void, id: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_varname(h: *mut std::ffi::c_void, id: u64, out_len: *mut usize) -> *mut u8;

    fn ct_reader_step(h: *mut std::ffi::c_void, n: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_values(h: *mut std::ffi::c_void, n: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_call(h: *mut std::ffi::c_void, key: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_call_for_step(h: *mut std::ffi::c_void, step_id: u64, out_len: *mut usize) -> *mut u8;
    fn ct_reader_event(h: *mut std::ffi::c_void, index: u64, out_len: *mut usize) -> *mut u8;

    fn ct_reader_program(h: *mut std::ffi::c_void, out_len: *mut usize) -> *mut u8;
    fn ct_reader_workdir(h: *mut std::ffi::c_void, out_len: *mut usize) -> *mut u8;

    // ----- Structured reader accessors (no JSON parsing) -----

    /// Resolve step N to (path_id, line). Returns 0 on success.
    fn ct_reader_step_location(h: *mut std::ffi::c_void, n: u64, out_path_id: *mut u64, out_line: *mut u64) -> i32;

    /// Resolve a contiguous step range to parallel (path_id, line) buffers.
    /// Returns the number of entries written, or u64::MAX on error.
    fn ct_reader_step_locations(h: *mut std::ffi::c_void, start_n: u64, count: u64, out_path_ids: *mut u64, out_lines: *mut u64) -> u64;

    /// M1 — column-aware bulk variant of `ct_reader_step_locations`.
    ///
    /// Same contract as `ct_reader_step_locations` plus a third
    /// parallel buffer `out_columns` carrying the 1-indexed column
    /// each step landed on.  On legacy line-only traces every column
    /// slot is set to 0 (caller treats 0 as "no column").  Returns
    /// the number of entries written, or `u64::MAX` on error.
    fn ct_reader_step_locations_with_columns(
        h: *mut std::ffi::c_void,
        start_n: u64,
        count: u64,
        out_path_ids: *mut u64,
        out_lines: *mut u64,
        out_columns: *mut u64,
    ) -> u64;

    /// M1 — return 1 when the trace is column-aware (the recorder
    /// emitted column-bearing step events), 0 otherwise, -1 on a NULL
    /// handle.
    fn ct_reader_has_column_aware_steps(h: *mut std::ffi::c_void) -> i32;

    /// Bulk raw-GLI accessor.  Returns the absolute
    /// `global_position_index` value for every step in
    /// `[start_n, start_n + count)` without applying any (path_id, line)
    /// interpretation.  Used by Rust consumers driving
    /// `codetracer_trace_reader::global_position_decoder` natively
    /// (bypasses the Nim FFI's `decodeGlobalPositionIndex` gate which
    /// can be incorrectly off on traces whose writer emitted Layout A
    /// `paths.dat` data but failed to flip `meta.dat` bit 4 at close
    /// time).  Returns the number of entries written, or `u64::MAX`
    /// on error.
    fn ct_reader_step_global_line_indices(h: *mut std::ffi::c_void, start_n: u64, count: u64, out_glis: *mut u64) -> u64;

    /// Ungated sibling of `ct_reader_line_length` — surfaces the
    /// addressable column count for `(file_id, line_index0)` even when
    /// the trace's `meta.hasColumnAwareSteps` bit is clear.  Returns 0
    /// on success and writes the per-line count into `out_value`,
    /// non-zero when the file has no Layout A data, when `file_id` is
    /// out of range, or when `line_index0` is past the file's known
    /// line table.  See the Nim-side `lineLengthRaw` proc for the
    /// recorder-side context this exists to recover from.
    fn ct_reader_line_length_raw(h: *mut std::ffi::c_void, file_id: u64, line_index0: u32, out_value: *mut u32) -> i32;

    /// Companion to `ct_reader_line_length_raw`: returns the number of
    /// lines the trace has registered for `file_id` via paths.dat
    /// Layout A.  Returns 0 when no Layout A data is available for that
    /// file (the legitimate "no per-line data" sentinel).
    fn ct_reader_line_count_raw(h: *mut std::ffi::c_void, file_id: u64) -> u64;

    /// What `paths.dat` records about `file_id`'s size: 0 bare, 1 line
    /// count, 2 per-line table, 3 the conventional table (`line_count = 0`);
    /// -1 for a NULL handle or no such path.
    fn ct_reader_path_table_kind(h: *mut std::ffi::c_void, file_id: u64) -> i32;

    /// M-capability-flags — return 1 when the trace's recorder
    /// advertised support for per-column breakpoints (meta.dat bit 6),
    /// 0 otherwise, -1 on a NULL handle.
    fn ct_reader_supports_column_breakpoints(h: *mut std::ffi::c_void) -> i32;

    /// M-capability-flags — return 1 when the trace's recorder
    /// advertised support for per-column step motions (meta.dat bit 7),
    /// 0 otherwise, -1 on a NULL handle.
    fn ct_reader_supports_column_motions(h: *mut std::ffi::c_void) -> i32;

    /// Number of variable values at step N.
    fn ct_reader_step_value_count(h: *mut std::ffi::c_void, n: u64) -> u64;

    /// Get value at (step N, value index). Data must be freed with ct_free_buffer.
    fn ct_reader_step_value(
        h: *mut std::ffi::c_void,
        n: u64,
        value_idx: u64,
        out_varname_id: *mut u64,
        out_type_id: *mut u64,
        out_data: *mut *mut u8,
        out_data_len: *mut usize,
    ) -> i32;

    /// Get scalar fields of call record. Returns 0 on success.
    fn ct_reader_call_fields(
        h: *mut std::ffi::c_void,
        key: u64,
        out_function_id: *mut u64,
        out_parent_key: *mut i64,
        out_entry_step: *mut u64,
        out_exit_step: *mut u64,
        out_depth: *mut u32,
        out_children_count: *mut u64,
    ) -> i32;

    /// Get child call_key at index within a call record.
    fn ct_reader_call_child(h: *mut std::ffi::c_void, key: u64, child_idx: u64) -> u64;

    /// Number of arguments captured for call ``key``. Returns 0 when the
    /// call has no captured arguments or on lookup failure.
    fn ct_reader_call_arg_count(h: *mut std::ffi::c_void, key: u64) -> u64;

    /// Get the (varname_id, CBOR-encoded value) pair for argument
    /// ``arg_idx`` of call ``key``.  The data pointer is heap-allocated;
    /// caller must free with ``ct_free_buffer``.  Returns 0 on success.
    fn ct_reader_call_arg(
        h: *mut std::ffi::c_void,
        key: u64,
        arg_idx: u64,
        out_varname_id: *mut u64,
        out_data: *mut *mut u8,
        out_data_len: *mut usize,
    ) -> i32;

    /// Get IO event fields. Data must be freed with ct_free_buffer.
    fn ct_reader_event_fields(
        h: *mut std::ffi::c_void,
        index: u64,
        out_kind: *mut u8,
        out_step_id: *mut u64,
        out_data: *mut *mut u8,
        out_data_len: *mut usize,
    ) -> i32;

    /// Get an IO event's metadata slot. Data must be freed with
    /// ct_free_buffer. Separate from `ct_reader_event_fields` so that
    /// entry point's ABI stays stable.
    fn ct_reader_event_metadata(h: *mut std::ffi::c_void, index: u64, out_data: *mut *mut u8, out_data_len: *mut usize) -> i32;

    fn ct_free_buffer(buf: *mut u8);
}

// ---------------------------------------------------------------------------
// Initialization
// ---------------------------------------------------------------------------

static NIM_INIT: Once = Once::new();

fn ensure_nim_initialized() {
    NIM_INIT.call_once(|| unsafe {
        codetracer_trace_writer_init();
    });
}

// ---------------------------------------------------------------------------
// Error helpers
// ---------------------------------------------------------------------------

/// The Nim writer's last error message, or a placeholder when it has none.
///
/// Public because several C entry points return `void`: `trace_writer_start`,
/// `trace_writer_register_step` and `ct_assignment_with_column` have no status
/// to hand back, so this channel is the only way a caller learns that a step
/// was refused rather than recorded. The slot is process-global and sticky —
/// nothing clears it on success — so read it against a known state (immediately
/// after the call being tested) rather than as a running health check.
/// One file's transition across a source reload — `ct_tw_source_reload_change`
/// from `codetracer_trace_writer.h`, laid out identically.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceReloadChange {
    /// The path id steps resolved to before the reload.
    pub old_path_id: u64,
    /// The path id they resolve to after (from `register_path_version`).
    pub new_path_id: u64,
    /// The observer's generation, 2 or more.
    pub generation: u64,
}

pub fn last_error() -> String {
    unsafe {
        let ptr = trace_writer_last_error();
        if ptr.is_null() {
            "unknown error from Nim trace writer".to_string()
        } else {
            CStr::from_ptr(ptr).to_string_lossy().into_owned()
        }
    }
}

/// How the linked Nim archive was compiled, as the archive itself reports it:
/// `key:value` pairs joined by `;` (app type, threads, memory manager, release
/// mode, process lock). See `trace_writer_build_config` in
/// `codetracer_trace_writer.h`.
pub fn build_config() -> String {
    // The string is static in the archive and the call cannot fail.
    unsafe { CStr::from_ptr(trace_writer_build_config()).to_string_lossy().into_owned() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    #[test]
    fn a_member_document_that_is_not_utf8_is_refused_naming_the_call() {
        // `b"a\x80"` and `b"a\x81"` would both decode lossily to "a\u{FFFD}".
        for bytes in [b"[\"a\x80\"]".to_vec(), b"[\"a\x81\"]".to_vec()] {
            match member_document("ct_marker_labels_json", bytes) {
                MemberAnswer::Refused(err) => {
                    assert!(err.starts_with("ct_marker_labels_json: "), "{err}");
                    assert!(err.contains("not UTF-8"), "{err}");
                    assert!(!err.contains('\u{FFFD}'), "{err}");
                }
                other => panic!("bytes that are not UTF-8 were answered as {other:?}"),
            }
        }
        assert_eq!(
            member_document("ct_linehits_json", "[\"ünï\",1]".as_bytes().to_vec()),
            MemberAnswer::Document("[\"ünï\",1]".to_string())
        );
    }

    fn write_trace_with_staged_call_args(dir: &Path) -> PathBuf {
        let mut writer = create_trace_writer("ctfs_arg_roundtrip", &[], TraceEventsFileFormat::Ctfs);
        let events_path = dir.join("trace.json");
        let metadata_path = dir.join("trace_metadata.json");
        let paths_path = dir.join("trace_paths.json");

        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        let source_path = Path::new("/tmp/ctfs_arg_roundtrip.rs");
        writer.start(source_path, Line(1));
        writer.register_step(source_path, Line(2));

        writer.ensure_function_id("compute", source_path, Line(2));
        let function_id = writer.ensure_function_id("add", source_path, Line(3));
        let int_type_id = writer.ensure_type_id(TypeKind::Int, "uint256");
        writer.arg(
            "x",
            ValueRecord::Raw {
                r: "0xa".to_string(),
                type_id: int_type_id,
            },
        );
        writer.arg(
            "y",
            ValueRecord::Raw {
                r: "0x14".to_string(),
                type_id: int_type_id,
            },
        );
        writer.register_call(function_id, vec![]);
        writer.register_return(NONE_VALUE);
        writer.register_return(NONE_VALUE);

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        dir.join("ctfs_arg_roundtrip.ct")
    }

    #[test]
    fn nim_writer_arg_before_register_call_roundtrips_call_args() {
        let dir = tempfile::tempdir().unwrap();
        let trace_path = write_trace_with_staged_call_args(dir.path());

        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        let function_names = (0..reader.function_count())
            .map(|id| reader.function(id).unwrap_or_else(|err| format!("<error:{err}>")))
            .collect::<Vec<_>>();
        let mut call_jsons = Vec::new();
        let mut add_call_key = None;
        for key in 0..reader.call_count() {
            let raw = reader.call_json(key).unwrap();
            let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
            call_jsons.push(raw);
            let function_id = parsed["function_id"]
                .as_u64()
                .or_else(|| parsed["functionId"].as_u64())
                .unwrap_or(u64::MAX);
            if reader.function(function_id).is_ok_and(|function_name| function_name == "add") {
                add_call_key = Some(key);
                break;
            }
        }

        let add_call_key =
            add_call_key.unwrap_or_else(|| panic!("expected an `add` call record; functions={function_names:?}; calls={call_jsons:?}"));
        let raw = reader.call_json(add_call_key).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let args = parsed["args"].as_array().expect("call_json should expose args as an array");
        assert_eq!(args.len(), 2, "call_json should include staged x/y args: {raw}");

        assert_eq!(reader.call_arg_count(add_call_key), 2);
        let (x_varname_id, x_value) = reader.call_arg(add_call_key, 0).unwrap();
        let (y_varname_id, y_value) = reader.call_arg(add_call_key, 1).unwrap();
        assert_eq!(reader.varname(x_varname_id).unwrap(), "x");
        assert_eq!(reader.varname(y_varname_id).unwrap(), "y");
        assert!(!x_value.is_empty(), "x arg should carry encoded value bytes");
        assert!(!y_value.is_empty(), "y arg should carry encoded value bytes");
    }

    /// P1.3 round-trip: register a path with a `[10, 20, 30]` line-length
    /// table on a column-aware writer, close the trace, re-open it via
    /// [`NimTraceReaderHandle`], and assert the per-line counts come
    /// back from [`NimTraceReaderHandle::line_length`].
    #[test]
    fn nim_writer_register_path_with_line_lengths_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join("trace.json");
        let metadata_path = dir.path().join("trace_metadata.json");
        let paths_path = dir.path().join("trace_paths.json");

        let mut writer = NimTraceWriter::new("ctfs_line_lengths", &[], TraceEventsFileFormat::Ctfs);
        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        // Opt the writer into column-aware mode *before* registering
        // any paths or steps, per the spec contract (the flag is
        // trace-global and must be flipped before the first event).
        writer.enable_column_aware_steps();

        let source_path = Path::new("/tmp/ctfs_line_lengths.py");
        let line_lengths: [u32; 3] = [10, 20, 30];
        writer
            .register_path_with_line_lengths(source_path, &line_lengths)
            .expect("register_path_with_line_lengths should succeed on a fresh column-aware writer");

        // The exec stream needs at least one step so the trace is
        // valid; the actual position doesn't matter for the line-length
        // round-trip.
        writer.start(source_path, Line(1));

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        let trace_path = dir.path().join("ctfs_line_lengths.ct");
        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        assert!(reader.path_count() >= 1, "trace must register at least one path");

        // Per-line round-trip.  The reader API is 0-indexed.
        assert_eq!(reader.line_length(0, 0), Some(10));
        assert_eq!(reader.line_length(0, 1), Some(20));
        assert_eq!(reader.line_length(0, 2), Some(30));

        // Out-of-range queries return None (back-compat-safe default).
        assert_eq!(
            reader.line_length(0, 3),
            None,
            "queries past the file's known line table should return None"
        );
        assert_eq!(reader.line_length(1, 0), None, "queries against an unknown file id should return None");
    }

    /// Back-compat smoke test: when the writer has *not* opted into
    /// column-aware mode, `register_path_with_line_lengths` ignores the
    /// `line_lengths` argument and the trace keeps the legacy
    /// bare-path-bytes paths.dat layout.  The reader's
    /// `line_length` query MUST return `None` in that case (the spec
    /// contract for pre-extension traces).
    #[test]
    fn nim_writer_register_path_with_line_lengths_ignored_when_not_column_aware() {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join("trace.json");
        let metadata_path = dir.path().join("trace_metadata.json");
        let paths_path = dir.path().join("trace_paths.json");

        let mut writer = NimTraceWriter::new("ctfs_legacy_lengths", &[], TraceEventsFileFormat::Ctfs);
        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        // Deliberately *do not* call enable_column_aware_steps.
        let source_path = Path::new("/tmp/ctfs_legacy_lengths.py");
        let line_lengths: [u32; 2] = [42, 99];
        writer
            .register_path_with_line_lengths(source_path, &line_lengths)
            .expect("register_path_with_line_lengths should succeed even on a legacy writer");
        writer.start(source_path, Line(1));

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        let trace_path = dir.path().join("ctfs_legacy_lengths.ct");
        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        assert_eq!(
            reader.line_length(0, 0),
            None,
            "legacy (non-column-aware) traces must return None for every lineLength query"
        );
        assert_eq!(reader.line_length(0, 1), None);
    }

    /// M-capability-flags round-trip: a column-aware writer that opts
    /// into both capability flags sets the corresponding bits on
    /// meta.dat (6 and 7), and the reader surfaces them via
    /// [`NimTraceReaderHandle::supports_column_breakpoints`] /
    /// [`NimTraceReaderHandle::supports_column_motions`].  Mirrors the
    /// Nim-side `test_capability_flags_round_trip` so the Rust→C→Nim
    /// FFI shim is exercised end-to-end as well.
    #[test]
    fn nim_writer_capability_flags_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join("trace.json");
        let metadata_path = dir.path().join("trace_metadata.json");
        let paths_path = dir.path().join("trace_paths.json");

        let mut writer = NimTraceWriter::new("ctfs_caps", &[], TraceEventsFileFormat::Ctfs);
        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        // Both capability opt-ins implicitly enable column-aware mode.
        writer.enable_column_breakpoints_support();
        writer.enable_column_motions_support();

        let source_path = Path::new("/tmp/ctfs_caps.py");
        writer.start(source_path, Line(1));

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        let trace_path = dir.path().join("ctfs_caps.ct");
        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        assert!(reader.has_column_aware_steps(), "capability opt-ins must imply column-aware mode");
        assert!(
            reader.supports_column_breakpoints(),
            "FLAG_SUPPORTS_COLUMN_BREAKPOINTS bit must round-trip"
        );
        assert!(reader.supports_column_motions(), "FLAG_SUPPORTS_COLUMN_MOTIONS bit must round-trip");
    }

    /// Default-state contract: a writer that does NOT call either
    /// capability opt-in produces a trace whose
    /// `supports_column_breakpoints` and `supports_column_motions`
    /// readers return `false`.  Pins the back-compat contract for the
    /// "legacy column-aware recorder" case (the bits stay clear even
    /// when `enable_column_aware_steps` is called).
    #[test]
    fn nim_writer_capability_flags_default_off_when_only_column_aware() {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join("trace.json");
        let metadata_path = dir.path().join("trace_metadata.json");
        let paths_path = dir.path().join("trace_paths.json");

        let mut writer = NimTraceWriter::new("ctfs_caps_default", &[], TraceEventsFileFormat::Ctfs);
        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        // Column-aware but no capability opt-in.  The recorder advertises
        // column data on the wire while leaving both capability bits clear.
        writer.enable_column_aware_steps();

        let source_path = Path::new("/tmp/ctfs_caps_default.py");
        writer.start(source_path, Line(1));

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        let trace_path = dir.path().join("ctfs_caps_default.ct");
        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        assert!(reader.has_column_aware_steps());
        assert!(
            !reader.supports_column_breakpoints(),
            "capability bit must stay clear unless the writer opts in"
        );
        assert!(
            !reader.supports_column_motions(),
            "capability bit must stay clear unless the writer opts in"
        );
    }

    /// Smoke test for the alternate-source-views API: register a path,
    /// then register two source views against it via the high-level
    /// Rust wrapper, then close the trace cleanly and re-open it via
    /// the reader handle to confirm it's a well-formed CTFS trace
    /// (path count is preserved; the trace doesn't fall over because
    /// of the extra `source_views.dat` / `source_views.off` files).
    ///
    /// Byte-for-byte round-trip of every per-view field is exercised
    /// on the Nim side by `tests/test_source_views.nim`; this test
    /// guards the Rust → C → Nim path against signature drift.
    #[test]
    fn nim_writer_register_source_view_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let events_path = dir.path().join("trace.json");
        let metadata_path = dir.path().join("trace_metadata.json");
        let paths_path = dir.path().join("trace_paths.json");

        let mut writer = NimTraceWriter::new("ctfs_source_views", &[], TraceEventsFileFormat::Ctfs);
        writer.begin_writing_trace_events(&events_path).unwrap();
        writer.begin_writing_trace_metadata(&metadata_path).unwrap();
        writer.begin_writing_trace_paths(&paths_path).unwrap();

        let source_path = Path::new("/tmp/ctfs_source_views.min.js");
        // Register the source path explicitly so its id (0) is known
        // ahead of the source-view registrations.
        writer
            .register_path_with_line_lengths(source_path, &[])
            .expect("register_path_with_line_lengths should succeed");

        // The exec stream needs at least one step so the trace is valid.
        writer.start(source_path, Line(1));

        // First view: prettier-formatted view with a non-empty sourcemap.
        let v0 = writer
            .register_source_view(
                PathId(0),
                1, // prettier_format
                "ctfs_source_views.fmt.js",
                b"var x = 1;\nvar y = 2;\n",
                b"{\"version\":3,\"mappings\":\"\"}",
            )
            .expect("register_source_view should succeed for path 0");
        assert_eq!(v0, 0, "first registered view should have index 0");

        // Second view: same path, different kind, empty sourcemap.
        let v1 = writer
            .register_source_view(
                PathId(0),
                2, // black_format (hypothetical — exercises a different kind)
                "ctfs_source_views.fmt2.js",
                b"// formatted\n",
                b"",
            )
            .expect("register_source_view should succeed for the second view");
        assert_eq!(v1, 1, "second registered view should have index 1");

        // Error path: an unknown path_id must surface as `Err`.
        let stray = writer.register_source_view(PathId(99), 1, "stray.fmt.js", b"x", b"");
        assert!(stray.is_err(), "register_source_view with out-of-range path_id must fail");

        writer.finish_writing_trace_events().unwrap();
        writer.finish_writing_trace_metadata().unwrap();
        writer.finish_writing_trace_paths().unwrap();
        writer.close().unwrap();

        // Re-open the trace to confirm it is well-formed (we'd parse
        // bit 5 here too if the reader handle exposed it; the Nim
        // round-trip test does the byte-level verification).
        let trace_path = dir.path().join("ctfs_source_views.ct");
        let reader = NimTraceReaderHandle::open(trace_path.to_str().unwrap()).unwrap();
        assert!(reader.path_count() >= 1, "trace must register at least one path");
    }
}

/// Write a new, empty CTFS container at `path` through the Nim library's
/// `ct_container_create`; `block_size` 0 selects the default.
pub fn container_create(path: &Path, block_size: u32) -> Result<(), Box<dyn Error>> {
    let c_path = path_to_cstring(path);
    check_result(unsafe { ct_container_create(c_path.as_ptr(), block_size) })
}

/// Append `files` to the closed container at `path` through the Nim
/// library's `ct_container_append_files`, which publishes them together or
/// not at all. A name holding a NUL cannot cross the C ABI and is refused here.
pub fn container_append_files(path: &Path, files: &[(&str, &[u8])]) -> Result<(), Box<dyn Error>> {
    let c_path = path_to_cstring(path);
    let names = files
        .iter()
        .map(|(name, _)| CString::new(*name).map_err(|_| format!("member name {name:?} holds a NUL and cannot cross the C ABI")))
        .collect::<Result<Vec<CString>, String>>()?;
    let name_ptrs: Vec<*const std::os::raw::c_char> = names.iter().map(|n| n.as_ptr()).collect();
    let content_ptrs: Vec<*const u8> = files.iter().map(|(_, c)| c.as_ptr()).collect();
    let lengths: Vec<usize> = files.iter().map(|(_, c)| c.len()).collect();
    check_result(unsafe { ct_container_append_files(c_path.as_ptr(), name_ptrs.as_ptr(), content_ptrs.as_ptr(), lengths.as_ptr(), files.len()) })
}

fn check_result(code: i32) -> Result<(), Box<dyn Error>> {
    if code == 0 {
        Ok(())
    } else {
        Err(last_error().into())
    }
}

// ---------------------------------------------------------------------------
// Path/str to CString helper
// ---------------------------------------------------------------------------

fn path_to_cstring(path: &Path) -> CString {
    CString::new(path.to_string_lossy().as_bytes()).unwrap_or_else(|_| CString::new("").unwrap())
}

fn str_to_cstring(s: &str) -> CString {
    CString::new(s).unwrap_or_else(|_| CString::new("").unwrap())
}

// ---------------------------------------------------------------------------
// Format mapping
// ---------------------------------------------------------------------------

/// Trace event file formats (mirrors the Rust `TraceEventsFileFormat`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceEventsFileFormat {
    Json,
    BinaryV0,
    Binary,
    Ctfs,
}

impl TraceEventsFileFormat {
    fn to_ffi(self) -> i32 {
        match self {
            TraceEventsFileFormat::Json => 0,
            TraceEventsFileFormat::BinaryV0 => 1,
            TraceEventsFileFormat::Binary => 2,
            TraceEventsFileFormat::Ctfs => 2, // Nim lib treats CTFS as Binary for now
        }
    }
}

// ---------------------------------------------------------------------------
// Request / interval spans (RS-M1)
// ---------------------------------------------------------------------------

/// Span status — the wire values of `status` in the span record
/// (`CTFS-Request-Span-Streams.md` §"Record Model").
pub const SPAN_STATUS_UNKNOWN: u8 = 0;
/// See [`SPAN_STATUS_UNKNOWN`].
pub const SPAN_STATUS_OK: u8 = 1;
/// See [`SPAN_STATUS_UNKNOWN`].
pub const SPAN_STATUS_ERROR: u8 = 2;

/// One span — a bounded, labeled interval of execution (an HTTP request, a
/// process, a test) recorded into the container's `spans.dat` stream.
///
/// Field names and semantics mirror the wire record in
/// `codetracer-specs/Trace-Files/CTFS-Request-Span-Streams.md`.  Two records
/// may share a `span_id`: an `is_open` record published when the interval
/// starts, and the settled record published when it ends.  Readers apply
/// **last record wins per `span_id`**, so publishing the open record is how a
/// live consumer sees an in-flight row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpanRecord {
    /// 1-based, monotonic within the container.  The last-record-wins key.
    pub span_id: u64,
    /// 0 = none.  Reserved: v1 spans are flat.
    pub parent_span_id: u64,
    /// The interval has started but not finished; `end_wall_ns` / `end_step`
    /// are 0 and `status` is normally [`SPAN_STATUS_UNKNOWN`].
    pub is_open: bool,
    /// The execution lives in a DIFFERENT container, named by
    /// `external_recording` / `external_path`.  Inline spans (the primary
    /// model) leave this false and name a coordinate in THIS container.
    pub is_external: bool,
    /// [`SPAN_STATUS_UNKNOWN`] / [`SPAN_STATUS_OK`] / [`SPAN_STATUS_ERROR`].
    pub status: u8,
    /// UNIX epoch nanoseconds at span start.
    pub start_wall_ns: u64,
    /// 0 when `is_open`.
    pub end_wall_ns: u64,
    /// Ordinal into the process table; 0 = primary.
    pub process_ord: u64,
    pub thread_id: u64,
    /// First step id inside the span — see
    /// [`NimTraceWriter::next_step_index`].
    pub start_step: u64,
    /// Last step id inside the span; 0 when `is_open`.
    pub end_step: u64,
    /// UUIDv7 recording id; only read when `is_external`.
    pub external_recording: String,
    /// Container-relative path; only read when `is_external`.
    pub external_path: String,
    /// `"web-request"` | `"process"` | `"test"` | ...
    pub span_type: String,
    /// e.g. `"GET /api/users"`, or an executable path.
    pub label: String,
    /// `structural` bit 0.
    pub contiguous_on_one_thread: bool,
    /// `structural` bit 1.
    pub shares_timeline: bool,
    /// `structural` bit 2.
    pub concurrent_with_siblings: bool,
    /// Flat key/value metadata.  ORDER IS PRESERVED end to end — consumers
    /// render metadata in emission order — so this is a `Vec` of pairs and
    /// never a map.
    pub metadata: Vec<(String, String)>,
}

impl SpanRecord {
    fn flags_byte(&self) -> u8 {
        (if self.is_open { 0x01 } else { 0 }) | (if self.is_external { 0x02 } else { 0 })
    }

    fn structural_byte(&self) -> u8 {
        (if self.contiguous_on_one_thread { 0x01 } else { 0 })
            | (if self.shares_timeline { 0x02 } else { 0 })
            | (if self.concurrent_with_siblings { 0x04 } else { 0 })
    }
}

/// Decode the span stream of the `.ct` container at `path` into JSON.
///
/// Goes through the canonical Nim decoder (`initSpanStreamReader`), the same
/// one `ct print -f http` uses, so a recorder can verify the spans it wrote
/// without a second decoder implementation.
///
/// `settled` applies last-record-wins per `span_id` and sorts ascending by
/// `span_id` (what a panel displays); `!settled` returns every record in append
/// order, open records included.  Field names are the spec's wire names and
/// `metadata` is an array of `[key, value]` pairs, since metadata order is part
/// of the contract.
pub fn read_span_stream_json(path: &Path, settled: bool) -> Result<String, Box<dyn Error>> {
    ensure_nim_initialized();
    let c_path = path_to_cstring(path);
    let mut out_len: usize = 0;
    let buf = unsafe { ct_spans_json(c_path.as_ptr(), i32::from(settled), &mut out_len) };
    if buf.is_null() {
        return Err(format!("ct_spans_json({}): {}", path.display(), last_error()).into());
    }
    let bytes = unsafe { std::slice::from_raw_parts(buf, out_len) }.to_vec();
    unsafe { ct_free_buffer(buf) };
    Ok(String::from_utf8(bytes)?)
}

/// Decode the span-type index (`spantype.ns`) of the `.ct` container at `path`
/// into JSON through the canonical Nim decoder: an array of
/// `{"type_id", "name", "span_ids"}` objects in the index's order.
pub fn read_span_types_json(path: &Path) -> Result<String, Box<dyn Error>> {
    ensure_nim_initialized();
    let c_path = path_to_cstring(path);
    let mut out_len: usize = 0;
    let buf = unsafe { ct_span_types_json(c_path.as_ptr(), &mut out_len) };
    if buf.is_null() {
        return Err(format!("ct_span_types_json({}): {}", path.display(), last_error()).into());
    }
    let bytes = unsafe { std::slice::from_raw_parts(buf, out_len) }.to_vec();
    unsafe { ct_free_buffer(buf) };
    Ok(String::from_utf8(bytes)?)
}

/// What a Nim read-side call over a container member answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberAnswer {
    /// The member is present and was read: its JSON document.
    Document(String),
    /// The container has no such member.
    Absent,
    /// The member is present and could not be read: the reason.
    Refused(String),
}

/// A member's JSON document as text. Bytes that are not UTF-8 are refused,
/// naming the call, rather than replaced: the adapter hands out no text it
/// changed (the Nim side writes names into these documents as hex, so this
/// guards the answer rather than a case a well-formed member produces).
fn member_document(what: &str, bytes: Vec<u8>) -> MemberAnswer {
    match String::from_utf8(bytes) {
        Ok(text) => MemberAnswer::Document(text),
        Err(e) => MemberAnswer::Refused(format!("{what}: the member document is not UTF-8: {}", e.utf8_error())),
    }
}

fn member_answer(what: &str, call: impl FnOnce(*mut *mut u8, *mut usize) -> i32) -> MemberAnswer {
    ensure_nim_initialized();
    let mut buf: *mut u8 = std::ptr::null_mut();
    let mut len: usize = 0;
    match call(&mut buf, &mut len) {
        0 => {
            let bytes = unsafe { std::slice::from_raw_parts(buf, len) }.to_vec();
            unsafe { ct_free_buffer(buf) };
            member_document(what, bytes)
        }
        1 => MemberAnswer::Absent,
        _ => MemberAnswer::Refused(format!("{what}: {}", last_error())),
    }
}

/// The Nim reader's `linehits.tc`: `[{"position":P,"steps":[...]},...]`.
pub fn read_line_hits_json(path: &Path) -> MemberAnswer {
    let c_path = path_to_cstring(path);
    member_answer("ct_linehits_json", |b, l| unsafe { ct_linehits_json(c_path.as_ptr(), b, l) })
}

/// The Nim reader's `corrmark.ns`, every entry in key and bucket order.
pub fn read_correlation_index_json(path: &Path) -> MemberAnswer {
    let c_path = path_to_cstring(path);
    member_answer("ct_correlation_index_json", |b, l| unsafe {
        ct_correlation_index_json(c_path.as_ptr(), b, l)
    })
}

/// The Nim reader's confirmed kind-0 entries for a span.
pub fn lookup_correlation_span_json(path: &Path, trace_id: &[u8; 16], span_id: &[u8; 8]) -> MemberAnswer {
    let c_path = path_to_cstring(path);
    member_answer("ct_correlation_lookup_span", |b, l| unsafe {
        ct_correlation_lookup_span(c_path.as_ptr(), trace_id.as_ptr(), 16, span_id.as_ptr(), 8, b, l)
    })
}

/// The Nim reader's confirmed kind-1 entries for a boundary crossing.
pub fn lookup_correlation_boundary_json(path: &Path, marker_id: u64, key_value: &[u8]) -> MemberAnswer {
    let c_path = path_to_cstring(path);
    member_answer("ct_correlation_lookup_boundary", |b, l| unsafe {
        ct_correlation_lookup_boundary(c_path.as_ptr(), marker_id, key_value.as_ptr(), key_value.len(), b, l)
    })
}

/// The Nim reader's marker labels, each as lowercase hex.
pub fn read_marker_labels_json(path: &Path) -> MemberAnswer {
    let c_path = path_to_cstring(path);
    member_answer("ct_marker_labels_json", |b, l| unsafe { ct_marker_labels_json(c_path.as_ptr(), b, l) })
}

// ---------------------------------------------------------------------------
// StreamingValueEncoder — Rust wrapper for the Nim C FFI
// ---------------------------------------------------------------------------

/// Zero-allocation CBOR value encoder backed by the Nim streaming encoder.
///
/// Encodes `ValueRecord` trees directly into CBOR bytes without building
/// intermediate representations. The encoder is reusable: call `reset()`
/// between values to clear the buffer without deallocating.
pub struct StreamingValueEncoder {
    handle: *mut std::ffi::c_void,
    /// The first failure a `ct_value_*` call reported since the last
    /// [`take_failure`](Self::take_failure). A failed write leaves the CBOR
    /// buffer malformed, so a caller that uses the bytes must know.
    failure: Option<String>,
}

impl Default for StreamingValueEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamingValueEncoder {
    /// Create a new streaming value encoder.
    pub fn new() -> Self {
        ensure_nim_initialized();
        let handle = unsafe { ct_value_encoder_new() };
        assert!(!handle.is_null(), "ct_value_encoder_new returned null");
        StreamingValueEncoder { handle, failure: None }
    }

    /// Reset the encoder for reuse (clears buffer, resets nesting stack).
    pub fn reset(&mut self) {
        unsafe { ct_value_encoder_reset(self.handle) }
    }

    /// Record the first failure a `ct_value_*` call reports.
    fn check(&mut self, rc: i32) {
        if rc != 0 && self.failure.is_none() {
            self.failure = Some(format!("value encoder: {}", last_error()));
        }
    }

    /// The first failure since the last call, if any; clears it. A caller
    /// that took bytes from [`encode`](Self::encode) must not use them when
    /// this is `Some`.
    pub fn take_failure(&mut self) -> Option<String> {
        self.failure.take()
    }

    /// Encode a `ValueRecord` into the internal CBOR buffer.
    /// Returns the CBOR bytes as a slice (valid until the next reset/encode/drop).
    pub fn encode(&mut self, value: &ValueRecord) -> &[u8] {
        self.reset();
        self.encode_recursive(value);
        self.get_bytes()
    }

    /// Get the encoded CBOR bytes. Valid until the next reset/encode/drop.
    fn get_bytes(&self) -> &[u8] {
        let mut len: usize = 0;
        let ptr = unsafe { ct_value_get_bytes(self.handle, &mut len) };
        if ptr.is_null() || len == 0 {
            return &[];
        }
        unsafe { std::slice::from_raw_parts(ptr, len) }
    }

    /// Get a copy of the encoded CBOR bytes.
    ///
    /// Unlike [`get_bytes`](Self::get_bytes), the returned `Vec` owns its
    /// memory and remains valid after reset/encode/drop. Use this when the
    /// caller needs to hold the CBOR bytes beyond the encoder's lifetime
    /// (e.g. to pass to `register_variable_cbor`).
    pub fn get_bytes_copy(&self) -> Vec<u8> {
        self.get_bytes().to_vec()
    }

    // ----- Direct write methods for streaming encoding (M58) -----
    //
    // These methods let callers walk an object graph and call encoder
    // methods directly, without building an intermediate `ValueRecord` tree.
    // Each method maps to a single C FFI call.

    /// Write an integer value.
    pub fn write_int(&mut self, value: i64, type_id: TypeId) {
        self.check(unsafe { ct_value_write_int(self.handle, value, type_id.0 as u64) });
    }

    /// Write a floating-point value.
    pub fn write_float(&mut self, value: f64, type_id: TypeId) {
        self.check(unsafe { ct_value_write_float(self.handle, value, type_id.0 as u64) });
    }

    /// Write a boolean value.
    pub fn write_bool(&mut self, value: bool, type_id: TypeId) {
        self.check(unsafe { ct_value_write_bool_typed(self.handle, if value { 1 } else { 0 }, type_id.0 as u64) });
    }

    /// Write a string value.
    pub fn write_string(&mut self, text: &str, type_id: TypeId) {
        self.check(unsafe { ct_value_write_string(self.handle, text.as_ptr(), text.len(), type_id.0 as u64) });
    }

    /// Write a None/null value.
    pub fn write_none(&mut self, type_id: TypeId) {
        self.check(unsafe { ct_value_write_none_typed(self.handle, type_id.0 as u64) });
    }

    /// Write a raw string representation (for types without structured encoding).
    pub fn write_raw(&mut self, repr: &str, type_id: TypeId) {
        self.check(unsafe { ct_value_write_raw(self.handle, repr.as_ptr(), repr.len(), type_id.0 as u64) });
    }

    /// Write an error sentinel value.
    pub fn write_error(&mut self, msg: &str, type_id: TypeId) {
        self.check(unsafe { ct_value_write_error(self.handle, msg.as_ptr(), msg.len(), type_id.0 as u64) });
    }

    /// Begin a sequence (list/array) with a known element count.
    /// Must be followed by exactly `count` element encodings and one
    /// [`end_compound`](Self::end_compound) call.
    pub fn begin_sequence(&mut self, type_id: TypeId, count: usize) {
        self.check(unsafe { ct_value_begin_sequence(self.handle, type_id.0 as u64, count as i32) });
    }

    /// Begin a sequence with an explicit `is_slice` flag.  Use `is_slice =
    /// true` for view/slice sequences (`Span<T>`, Sway `Bytes`, Rust `&[T]`,
    /// etc.) and `is_slice = false` for owned sequences (`Vec<T>`,
    /// `Array<T>`, etc.).  Must be followed by exactly `count` element
    /// encodings and one [`end_compound`](Self::end_compound) call.
    pub fn begin_sequence_with_slice(&mut self, type_id: TypeId, count: usize, is_slice: bool) {
        self.check(unsafe { ct_value_begin_sequence_with_slice(self.handle, type_id.0 as u64, count as i32, if is_slice { 1 } else { 0 }) });
    }

    /// Begin a tuple with a known element count.
    /// Must be followed by exactly `count` element encodings and one
    /// [`end_compound`](Self::end_compound) call.
    pub fn begin_tuple(&mut self, type_id: TypeId, count: usize) {
        self.check(unsafe { ct_value_begin_tuple(self.handle, type_id.0 as u64, count as i32) });
    }

    /// Begin a struct with a known field count without resetting its enclosing
    /// value. Must be followed by exactly `count` field value encodings and one
    /// [`end_compound`](Self::end_compound) call, including for an empty struct.
    pub fn begin_struct(&mut self, type_id: TypeId, count: usize) {
        self.check(unsafe { ct_value_begin_struct(self.handle, type_id.0 as u64, count as i32) });
    }

    /// End a compound value (sequence, tuple or struct) started by
    /// [`begin_sequence`](Self::begin_sequence) or
    /// [`begin_tuple`](Self::begin_tuple) or
    /// [`begin_struct`](Self::begin_struct).
    pub fn end_compound(&mut self) {
        self.check(unsafe { ct_value_end_compound(self.handle) });
    }

    /// Recursively encode a value record into CBOR.
    fn encode_recursive(&mut self, value: &ValueRecord) {
        match value {
            ValueRecord::None { type_id } => {
                self.check(unsafe { ct_value_write_none_typed(self.handle, type_id.0 as u64) });
            }
            ValueRecord::Int { i, type_id } => {
                self.check(unsafe { ct_value_write_int(self.handle, *i, type_id.0 as u64) });
            }
            ValueRecord::Float { f, type_id } => {
                self.check(unsafe { ct_value_write_float(self.handle, *f, type_id.0 as u64) });
            }
            ValueRecord::Bool { b, type_id } => {
                self.check(unsafe { ct_value_write_bool_typed(self.handle, if *b { 1 } else { 0 }, type_id.0 as u64) });
            }
            ValueRecord::String { text, type_id } => {
                self.check(unsafe { ct_value_write_string(self.handle, text.as_ptr(), text.len(), type_id.0 as u64) });
            }
            ValueRecord::Raw { r, type_id } => {
                self.check(unsafe { ct_value_write_raw(self.handle, r.as_ptr(), r.len(), type_id.0 as u64) });
            }
            ValueRecord::Error { msg, type_id } => {
                self.check(unsafe { ct_value_write_error(self.handle, msg.as_ptr(), msg.len(), type_id.0 as u64) });
            }
            ValueRecord::Sequence { elements, is_slice, type_id } => {
                self.check(unsafe {
                    ct_value_begin_sequence_with_slice(self.handle, type_id.0 as u64, elements.len() as i32, if *is_slice { 1 } else { 0 })
                });
                for elem in elements {
                    self.encode_recursive(elem);
                }
                self.check(unsafe { ct_value_end_compound(self.handle) });
            }
            ValueRecord::Tuple { elements, type_id } => {
                self.check(unsafe { ct_value_begin_tuple(self.handle, type_id.0 as u64, elements.len() as i32) });
                for elem in elements {
                    self.encode_recursive(elem);
                }
                self.check(unsafe { ct_value_end_compound(self.handle) });
            }
            ValueRecord::Struct { field_values, type_id } => {
                self.check(unsafe { ct_value_begin_struct(self.handle, type_id.0 as u64, field_values.len() as i32) });
                for elem in field_values {
                    self.encode_recursive(elem);
                }
                self.check(unsafe { ct_value_end_compound(self.handle) });
            }
            ValueRecord::Variant {
                discriminator,
                contents,
                type_id,
            } => {
                self.check(unsafe { ct_value_begin_variant(self.handle, discriminator.as_ptr(), discriminator.len(), type_id.0 as u64) });
                self.encode_recursive(contents);
                self.check(unsafe { ct_value_end_compound(self.handle) });
            }
            ValueRecord::Reference {
                dereferenced,
                address,
                mutable,
                type_id,
            } => {
                self.check(unsafe { ct_value_begin_reference(self.handle, *address, if *mutable { 1 } else { 0 }, type_id.0 as u64) });
                self.encode_recursive(dereferenced);
                self.check(unsafe { ct_value_end_compound(self.handle) });
            }
            ValueRecord::Char { c, type_id } => {
                self.check(unsafe { ct_value_write_char(self.handle, *c as u32, type_id.0 as u64) });
            }
            ValueRecord::BigInt { b, negative, type_id } => {
                let (ptr, len) = if b.is_empty() {
                    (std::ptr::null(), 0usize)
                } else {
                    (b.as_ptr(), b.len())
                };
                self.check(unsafe { ct_value_write_bigint(self.handle, ptr, len, if *negative { 1 } else { 0 }, type_id.0 as u64) });
            }
            // Cell has no streaming-encoder counterpart yet — its CBOR shape
            // (`{ "kind":"Cell", "place": int }`) only appears in tracer-side
            // intermediates, never in recorder output. Fall back to a raw
            // string so the data is at least preserved for inspection.
            ValueRecord::Cell { .. } => {
                let (repr, _kind) = value_record_to_raw(value);
                self.check(unsafe { ct_value_write_raw(self.handle, repr.as_ptr(), repr.len(), 0) });
            }
        }
    }
}

impl Drop for StreamingValueEncoder {
    fn drop(&mut self) {
        unsafe { ct_value_encoder_free(self.handle) }
    }
}

// Safety: StreamingValueEncoder wraps a Nim-allocated opaque handle that is
// never shared across threads. The handle is only accessed through &mut self,
// so concurrent access is prevented by Rust's borrow checker. As long as each
// encoder instance is used from a single thread at a time (which &mut self
// guarantees), sending it to another thread is safe.
unsafe impl Send for StreamingValueEncoder {}

// ---------------------------------------------------------------------------
// NimTraceWriter
// ---------------------------------------------------------------------------

/// A `TraceWriter` implementation backed by the Nim static library.
///
/// All tracing operations are delegated to the C FFI. The Nim library is
/// **not** thread-safe, so the handle is protected by a mutex when `Send`
/// is required.
pub struct NimTraceWriter {
    handle: *mut std::ffi::c_void,
    /// The first failure of an operation that has no `Result` to report it
    /// through (a value the streaming encoder could not encode); `close`
    /// returns it.
    deferred_error: Option<String>,
    /// Reusable streaming value encoder — avoids allocation per value for
    /// compound types (sequences, tuples, dicts) by encoding directly to CBOR.
    streaming_encoder: StreamingValueEncoder,
    /// PathId -> path string reverse map.
    ///
    /// The Nim FFI tracks paths internally (every `register_path` /
    /// `register_step` call interns the path string), and our `ensure_path_id`
    /// returns a placeholder `PathId(0)` because the Nim side owns the real ID
    /// assignment.  However, recorders that route events through `add_event`
    /// pass `Step(StepRecord{path_id, line})` where `path_id` is a real index
    /// into the recorder's own paths table.  To dispatch those events cleanly
    /// we mirror the recorder's path table here, populated by the
    /// `Path(PathBuf)` events the same recorder emits before any `Step`.
    path_table: Vec<std::path::PathBuf>,
    /// Variable index -> name reverse map.  Same rationale as `path_table` —
    /// `add_event(Value(FullValueRecord{variable_id, ...}))` needs a name
    /// string to call `register_variable_with_full_value`.  Populated from
    /// preceding `VariableName(String)` / `Variable(String)` events.
    variable_table: Vec<String>,
    /// C1: latched true once [`enable_column_aware_steps`] is called.  Used
    /// by [`register_step_with_column`] to decide whether to follow the
    /// `register_step` + `write_delta_column` cursor-nudge pattern (the JS
    /// recorder's emission pattern, see
    /// `codetracer-js-recorder/crates/recorder_native/src/lib.rs:1331-1356`)
    /// or fall back to the column-less single-stream-safe path.  The Nim
    /// `trace_writer_register_delta_column` entry point is a hard error on
    /// the legacy single-stream backend and on multi-stream writers that
    /// haven't opted in, so the wrapper must gate the call locally rather
    /// than relying on the Nim side to silently no-op.
    column_aware: bool,
    /// Per-operation tally of records this backend could not persist.
    ///
    /// Several `TraceWriter` operations have no counterpart in the Nim C API
    /// (`drop_variables`, `register_compound_value`, `assign_cell`, …).  They
    /// used to be bare no-ops with a `// Not exposed in the Nim C API`
    /// comment, so a recorder that emitted, say, `DropVariables` produced a
    /// trace missing every one of those records and nothing anywhere said so
    /// — the recording simply came out quietly incomplete.  Every such call
    /// is now counted here, announced once on stderr, and summarised at
    /// [`close`](NimTraceWriter::close).  See [`STRICT_ENV`] for the mode
    /// that turns a discard into a panic.
    discarded_records: std::collections::BTreeMap<&'static str, u64>,
    /// Latched from [`STRICT_ENV`] at construction: when true, discarding a
    /// record panics instead of warning.
    strict: bool,
    /// Whether the close-time summary has already been printed, so `Drop`
    /// does not repeat it after an explicit `close()`.  Kept separate from
    /// `discarded_records` so that reporting never destroys the tally.
    discards_reported: bool,
    /// Call arguments staged by [`arg`](NimTraceWriter::arg) for the next
    /// [`register_call`](NimTraceWriter::register_call), which registers them
    /// as step variables once the caller's step is flushed, so they attach to
    /// the callee's first step.
    pending_arg_variables: Vec<(String, ValueRecord)>,
}

/// Set this to `1` (or `true`) to make an unsupported record a hard error
/// rather than a counted, announced discard.
///
/// The default is deliberately NOT strict.  This is production recording
/// code, not a test harness: aborting a live recording because one record
/// kind is unsupported turns a partial trace into no trace at all, which is
/// worse for the user than a complete-as-possible trace plus an accurate
/// statement of what is missing.  Strict mode exists so test lanes and CI
/// can refuse to accept the incompleteness.
pub const STRICT_ENV: &str = "CODETRACER_NIM_TRACE_WRITER_STRICT";

/// Whether [`STRICT_ENV`] asks for hard failure.  Pure so it is directly
/// unit-testable without mutating process-global environment state.
pub fn strict_from_env_value(value: Option<&str>) -> bool {
    value.map(|v| v == "1" || v.eq_ignore_ascii_case("true")).unwrap_or(false)
}

// The Nim library is single-threaded but callers hold exclusive &mut self,
// so Send is safe as long as we never share the handle.
unsafe impl Send for NimTraceWriter {}

impl NimTraceWriter {
    /// Create a new trace writer backed by the Nim library.
    ///
    /// `args` is the recorded program's argv; it is forwarded to the
    /// Nim writer so the CTFS `meta.dat` block records it (spec §7).
    /// Pass an empty slice when there are no arguments.
    pub fn new(program: &str, args: &[String], format: TraceEventsFileFormat) -> Self {
        ensure_nim_initialized();
        let c_program = str_to_cstring(program);
        let handle = unsafe { trace_writer_new(c_program.as_ptr(), format.to_ffi()) };
        assert!(!handle.is_null(), "trace_writer_new returned null: {}", last_error());
        // Forward argv into the Nim writer's meta.dat metadata.  Each
        // entry crosses the FFI boundary as a (pointer, length) pair so
        // argv containing non-UTF8 bytes or embedded NULs survives.
        let arg_ptrs: Vec<*const u8> = args.iter().map(|a| a.as_ptr()).collect();
        let arg_lens: Vec<usize> = args.iter().map(|a| a.len()).collect();
        unsafe {
            trace_writer_set_args(handle, arg_ptrs.as_ptr(), arg_lens.as_ptr(), args.len());
        }
        NimTraceWriter {
            handle,
            streaming_encoder: StreamingValueEncoder::new(),
            path_table: Vec::new(),
            variable_table: Vec::new(),
            column_aware: false,
            discarded_records: std::collections::BTreeMap::new(),
            strict: strict_from_env_value(std::env::var(STRICT_ENV).ok().as_deref()),
            deferred_error: None,
            pending_arg_variables: Vec::new(),
            discards_reported: false,
        }
    }

    /// Record that one `op` record could not be persisted by this backend.
    ///
    /// The first discard of each kind is announced on stderr; every discard
    /// is counted so [`close`](NimTraceWriter::close) can state exactly what
    /// the trace is missing.  Under [`STRICT_ENV`] the first discard panics.
    ///
    /// The alternative — returning a bare no-op, which is what this code did
    /// before — makes an incomplete recording indistinguishable from a
    /// complete one, both to the user and to any test asserting on the
    /// trace's contents.
    fn discard_unsupported(&mut self, op: &'static str) {
        self.discard_with_reason(op, "the Nim trace-writer backend has no entry point for it")
    }

    /// Record that one `op` record was lost, naming `reason`.
    ///
    /// Split out of [`discard_unsupported`] because not every loss is "there
    /// is no entry point": an operation that HAS one can still fail at the
    /// boundary, and reporting that as a missing entry point would send the
    /// next reader of the warning to the wrong layer.
    fn discard_with_reason(&mut self, op: &'static str, reason: &str) {
        if self.strict {
            panic!(
                "the Nim trace-writer backend cannot persist a `{op}` record ({reason}), \
                 and {STRICT_ENV} is set.  This record would otherwise be dropped and \
                 the resulting trace would be silently incomplete.  Either use the \
                 pure-Rust writer (`codetracer_trace_writer`), stop emitting this \
                 record kind, or extend the Nim C API to carry it."
            );
        }
        let count = self.discarded_records.entry(op).or_insert(0);
        *count += 1;
        if *count == 1 {
            eprintln!(
                "WARNING: a `{op}` record was NOT persisted ({reason}); records of this \
                 kind are being DISCARDED and will be absent from the trace.  Set \
                 {STRICT_ENV}=1 to make this a hard error.  A count is reported when \
                 the writer is closed."
            );
        }
    }

    /// Per-operation tally of records this backend could not persist.
    ///
    /// Empty means the trace is complete with respect to the record kinds
    /// the caller emitted.  Exposed so callers and tests can assert on
    /// completeness rather than having to trust it.
    pub fn discarded_record_counts(&self) -> &std::collections::BTreeMap<&'static str, u64> {
        &self.discarded_records
    }

    /// Turn strict mode on or off for this writer, overriding [`STRICT_ENV`].
    ///
    /// Exists so a caller — or a test — can demand a complete trace without
    /// touching the process environment.  Mutating `STRICT_ENV` from a test
    /// thread would race every other test in the binary, and the Nim runtime
    /// already forces these tests to share one process.
    pub fn set_strict(&mut self, strict: bool) {
        self.strict = strict;
    }

    /// Total number of records discarded because this backend has no entry
    /// point for them.
    pub fn discarded_record_total(&self) -> u64 {
        self.discarded_records.values().sum()
    }

    /// Close the writer and flush all data. Called automatically on drop,
    /// but can be called explicitly to check for errors.
    ///
    /// If any records were discarded (see
    /// [`discarded_record_counts`](NimTraceWriter::discarded_record_counts))
    /// a summary is written to stderr, so the incompleteness is stated at
    /// the point the trace is finished rather than left for a reader to
    /// discover as missing data.
    pub fn close(&mut self) -> Result<(), Box<dyn Error>> {
        self.report_discarded_records();
        let closed = if !self.handle.is_null() {
            let rc = unsafe { trace_writer_close(self.handle) };
            check_result(rc)
        } else {
            Ok(())
        };
        // A value that could not be encoded was not written; the container is
        // finalized, but the close fails with the first such failure, as the
        // Nim writer's own close does for a failed `void` call.
        match self.deferred_error.take() {
            Some(e) if closed.is_ok() => Err(format!("the trace is incomplete: {e}").into()),
            _ => closed,
        }
    }

    /// Encode `value` through the streaming encoder, or — when the encoder
    /// reported a failure — record it for [`close`](Self::close) and return
    /// `None`, so malformed bytes never reach the writer.
    fn encode_value(&mut self, value: &ValueRecord) -> Option<Vec<u8>> {
        let bytes = self.streaming_encoder.encode(value).to_vec();
        match self.streaming_encoder.take_failure() {
            None => Some(bytes),
            Some(e) => {
                self.deferred_error.get_or_insert(e);
                None
            }
        }
    }

    /// Emit the close-time discard summary, once.
    /// Emit the close-time discard summary, once.
    ///
    /// Suppressing the repeat from `Drop` is done with a flag and NOT by
    /// clearing `discarded_records`.  Clearing it — which is what this did at
    /// first — destroys the tally at exactly the moment a caller is most
    /// likely to consult it: `writer.close()?;` followed by
    /// `assert!(writer.discarded_record_counts().is_empty())` would have
    /// passed no matter how much was thrown away.  A completeness report that
    /// resets itself on the way out is the same lie in a smaller box.
    fn report_discarded_records(&mut self) {
        if self.discards_reported || self.discarded_records.is_empty() {
            return;
        }
        self.discards_reported = true;
        let total: u64 = self.discarded_records.values().sum();
        let detail: Vec<String> = self.discarded_records.iter().map(|(op, n)| format!("{op}={n}")).collect();
        eprintln!(
            "WARNING: this trace is INCOMPLETE.  {total} record(s) were discarded \
             because the Nim trace-writer backend did not persist them: {}.  \
             Set {STRICT_ENV}=1 to make such a discard a hard error instead.",
            detail.join(", ")
        );
    }

    /// Write binary meta.dat to the trace container.
    pub fn write_meta_dat(&mut self, recorder_id: &str) -> Result<(), Box<dyn Error>> {
        ensure_nim_initialized();
        let ret = unsafe { ct_write_meta_dat(self.handle, recorder_id.as_ptr(), recorder_id.len()) };
        if ret != 0 {
            Err(last_error().into())
        } else {
            Ok(())
        }
    }

    /// TF-M7: append one `(path, sha256)` entry to the trace-filter
    /// provenance chain that the writer will embed in `meta.dat` at
    /// close-time.  Callers should invoke this once per filter source in
    /// composition order (builtin default → auto-discovered →
    /// env-var-loaded → CLI `--trace-filter:`).
    ///
    /// `sha256` is the raw 32-byte SHA-256 digest of the filter source
    /// (file contents on disk, or — for inline filters like the
    /// recorder-embedded default — the literal TOML string).  Callers
    /// receive a pre-computed hex string from
    /// `codetracer_trace_filter::FilterSummaryEntry::sha256` and pass
    /// the decoded raw bytes here.
    ///
    /// Spec: `codetracer-trace-format-spec/Trace-Filters.md` § 7 and
    /// `internal-files.md` § "Flag bit 3 — Trace filter provenance".
    pub fn add_filter_provenance(&mut self, path: &str, sha256: &[u8; 32]) -> Result<(), Box<dyn Error>> {
        let rc = unsafe { trace_writer_add_filter_provenance(self.handle, path.as_ptr(), path.len(), sha256.as_ptr(), sha256.len()) };
        check_result(rc)
    }

    /// TF-M7: mark the writer to emit a *present-but-empty* trace-filter
    /// provenance block.  Useful only for recorders that integrate
    /// filters but ended up with a deliberately empty chain — preserves
    /// the spec § 7 distinction between "did not record" (flag clear)
    /// and "recorded an empty chain" (flag set, count 0).  When at
    /// least one entry is appended via [`add_filter_provenance`], this
    /// flag is ignored.
    pub fn record_empty_filter_provenance(&mut self) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_record_empty_filter_provenance(self.handle) })
    }

    /// Write the MCR fields block (`meta.dat` flag bit 0) with these values.
    /// Like every flag-gated block, it is set after `begin_writing_trace_events`
    /// and before the first record, which writes `meta.dat`; later it is refused.
    pub fn set_mcr_fields(&mut self, f: &NimMcrFields) -> Result<(), Box<dyn Error>> {
        let text = |s: &str| CString::new(s).map_err(|e| -> Box<dyn Error> { format!("MCR field {s:?}: {e}").into() });
        let strings = [
            f.platform,
            f.tick_granularity,
            f.tick_source_str,
            f.atomic_mode_str,
            f.start_time_str,
            f.hook_profile,
        ]
        .into_iter()
        .map(text)
        .collect::<Result<Vec<_>, _>>()?;
        let strategies = f.hook_strategies.iter().map(|s| text(s)).collect::<Result<Vec<_>, _>>()?;
        let strategy_ptrs: Vec<_> = strategies.iter().map(|s| s.as_ptr()).collect();
        check_result(unsafe {
            trace_writer_set_mcr_fields(
                self.handle,
                i32::from(f.tick_source),
                f.total_threads,
                i32::from(f.atomic_mode),
                f.total_events,
                f.total_checkpoints,
                f.start_time_unix_us,
                strings[0].as_ptr(),
                strings[1].as_ptr(),
                strings[2].as_ptr(),
                strings[3].as_ptr(),
                strings[4].as_ptr(),
                strings[5].as_ptr(),
                strategy_ptrs.as_ptr(),
                strategy_ptrs.len(),
            )
        })
    }

    /// Write the replay-launch fields block (`meta.dat` flag bit 1); set as
    /// [`set_mcr_fields`](Self::set_mcr_fields) is.
    pub fn set_replay_launch_fields(&mut self, aslr_disabled: bool) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_set_replay_launch_fields(self.handle, i32::from(aslr_disabled)) })
    }

    /// Write the layout snapshot block (`meta.dat` flag bit 2); set as
    /// [`set_mcr_fields`](Self::set_mcr_fields) is.
    pub fn set_layout_snapshot(&mut self, layout_hash: u64, fingerprint: &[u8]) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_set_layout_snapshot(self.handle, layout_hash, fingerprint.as_ptr(), fingerprint.len()) })
    }
}

/// The MCR fields block of `meta.dat` (`internal-files.md` §"Extended
/// Fields", flag bit 0), as [`NimTraceWriter::set_mcr_fields`] takes it.
/// `tick_source` and `atomic_mode` are the enumerations' ordinals.
pub struct NimMcrFields<'a> {
    pub tick_source: u8,
    pub total_threads: u32,
    pub atomic_mode: u8,
    pub total_events: u64,
    pub total_checkpoints: u32,
    pub start_time_unix_us: u64,
    pub platform: &'a str,
    pub tick_granularity: &'a str,
    pub tick_source_str: &'a str,
    pub atomic_mode_str: &'a str,
    pub start_time_str: &'a str,
    pub hook_profile: &'a str,
    pub hook_strategies: &'a [String],
}

impl Drop for NimTraceWriter {
    fn drop(&mut self) {
        // A writer dropped without an explicit `close()` must still say what
        // it threw away; otherwise the "no output means nothing was lost"
        // reading of a silent run stays available.
        self.report_discarded_records();
        if !self.handle.is_null() {
            unsafe {
                trace_writer_free(self.handle);
            }
            self.handle = std::ptr::null_mut();
        }
    }
}

// ---------------------------------------------------------------------------
// TraceWriter trait implementation
//
// We implement methods that map to the Nim C API. Methods that have no
// corresponding C function are no-ops or use simple delegations.
// ---------------------------------------------------------------------------

impl NimTraceWriter {
    pub fn begin_writing_trace_metadata(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        check_result(unsafe { trace_writer_begin_metadata(self.handle, c_path.as_ptr()) })
    }

    pub fn finish_writing_trace_metadata(&mut self) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_finish_metadata(self.handle) })
    }

    pub fn begin_writing_trace_events(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        check_result(unsafe { trace_writer_begin_events(self.handle, c_path.as_ptr()) })
    }

    /// Write the container in memory instead of to a file: chosen instead of
    /// [`begin_writing_trace_events`](Self::begin_writing_trace_events), and
    /// read back with [`container_bytes`](Self::container_bytes) after
    /// [`close`](Self::close).
    pub fn begin_in_memory(&mut self) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_begin_in_memory(self.handle) })
    }

    /// The finished container of an in-memory writer; `None` before it is
    /// closed, or for a writer that wrote a file.
    pub fn container_bytes(&self) -> Option<Vec<u8>> {
        if self.handle.is_null() || unsafe { trace_writer_container_ready(self.handle) } == 0 {
            return None;
        }
        let len = unsafe { trace_writer_container_len(self.handle) };
        let ptr = unsafe { trace_writer_container_ptr(self.handle) };
        if ptr.is_null() {
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec())
    }

    pub fn finish_writing_trace_events(&mut self) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_finish_events(self.handle) })
    }

    pub fn begin_writing_trace_paths(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        check_result(unsafe { trace_writer_begin_paths(self.handle, c_path.as_ptr()) })
    }

    pub fn finish_writing_trace_paths(&mut self) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_finish_paths(self.handle) })
    }

    /// Pin the recording's UUIDv7 identity instead of having one minted.
    /// Refused once the trace has begun, naming the reason.
    pub fn set_recording_id(&mut self, recording_id: &str) -> Result<(), Box<dyn Error>> {
        let c_id = str_to_cstring(recording_id);
        if unsafe { trace_writer_set_recording_id(self.handle, c_id.as_ptr()) } != 0 {
            return Err(last_error().into());
        }
        Ok(())
    }

    /// Choose the container profile at close (`ctfs-container.md` §1e):
    /// compact when the compact container's members -- every zstd frame
    /// inflated -- total fewer than `raw_bytes`, full otherwise; `0` writes
    /// the full profile always. Refused for a writer that is not writing a
    /// CTFS container.
    pub fn set_compact_threshold(&mut self, raw_bytes: u64) -> Result<(), Box<dyn Error>> {
        check_result(unsafe { trace_writer_set_compact_threshold(self.handle, raw_bytes) })
    }

    pub fn set_workdir(&mut self, workdir: &Path) {
        let c_workdir = path_to_cstring(workdir);
        unsafe { trace_writer_set_workdir(self.handle, c_workdir.as_ptr()) }
    }

    pub fn start(&mut self, path: &Path, line: Line) {
        let c_path = path_to_cstring(path);
        unsafe { trace_writer_start(self.handle, c_path.as_ptr(), line.0) }
    }

    pub fn ensure_function_id(&mut self, function_name: &str, path: &Path, line: Line) -> FunctionId {
        let c_name = str_to_cstring(function_name);
        let c_path = path_to_cstring(path);
        let id = unsafe { trace_writer_ensure_function_id(self.handle, c_name.as_ptr(), c_path.as_ptr(), line.0) };
        FunctionId(id)
    }

    pub fn ensure_type_id(&mut self, kind: TypeKind, lang_type: &str) -> TypeId {
        let c_lang = str_to_cstring(lang_type);
        let id = unsafe { trace_writer_ensure_type_id(self.handle, kind as i32, c_lang.as_ptr()) };
        TypeId(id)
    }

    pub fn register_step(&mut self, path: &Path, line: Line) {
        let c_path = path_to_cstring(path);
        unsafe { trace_writer_register_step(self.handle, c_path.as_ptr(), line.0) }
    }

    /// C1: column-aware register_step.  The Nim multi-stream FFI accepts
    /// column-bearing steps as the call sequence
    /// `trace_writer_register_step(path, line)` + `trace_writer_register_delta_column(col - 1)`:
    /// `register_step` lands the cursor at column 1 of the requested
    /// line and the following delta annotates that pending step before
    /// it is flushed.  Current split-stream traces therefore carry one
    /// absolute step at the requested `(line, column)` instead of an
    /// intermediate column-1 step plus a separate delta step.
    ///
    /// Pre-conditions:
    ///   * [`enable_column_aware_steps`] must have been called before
    ///     this writer emitted any step — the column-aware flag is
    ///     trace-global and gates the `DeltaColumn` emission path.
    ///   * The writer must be a multi-stream (CTFS) writer — the
    ///     legacy single-stream backend has no column-only event and
    ///     `trace_writer_register_delta_column` is a hard error on it.
    ///
    /// When column-aware mode is off OR `column` is `None`, we fall
    /// back to the column-less `register_step` path so the event still
    /// lands and older traces remain bit-for-bit compatible.
    pub fn register_step_with_column(&mut self, path: &Path, line: Line, column: Option<Line>) {
        // Always land the line transition first.  The Nim FFI interns
        // the path and buffers a pending step at column 1 of `line`.
        self.register_step(path, line);

        // Layer the column nudge on top only when the writer has opted
        // into column-aware mode AND the caller supplied a column.  We
        // gate on the local `column_aware` flag rather than relying on
        // the Nim side to silently no-op — `trace_writer_register_delta_column`
        // sets a thread-local error string when called on a non-column-
        // aware writer, which would leak into unrelated `last_error()`
        // queries.
        if !self.column_aware {
            return;
        }
        let Some(col) = column else {
            return;
        };
        // CTFS uses 1-based columns; column 1 needs no nudge.  Any
        // larger column annotates the pending step with `col - 1` before
        // the FFI flushes it into the split execution stream.
        let delta = col.0 - 1;
        if delta != 0 {
            self.write_delta_column(delta);
        }
    }

    pub fn register_call(&mut self, function_id: FunctionId, _args: Vec<FullValueRecord>) {
        // The recorder calls `NimTraceWriter::arg(name, value)` for every
        // call argument before reaching `register_call`.  `arg()` stages
        // the (name, CBOR-encoded value) pair on the Nim handle via
        // `trace_writer_register_call_arg`, so the writer's pending-args
        // buffer is already populated by the time we get here.
        // `trace_writer_register_call` consumes that buffer and clears
        // it for the next call.
        //
        // The `_args` Vec parameter is unused: each FullValueRecord in
        // it carries `VariableId(0)` (the Nim backend manages IDs
        // internally) and the values are already staged via `arg()`.
        // We keep the parameter to preserve the abstract trait signature.
        //
        // The FFI call flushes the caller's open step before opening the
        // call, so the arguments registered as step variables afterwards are
        // staged with no step open and attach to the callee's first step
        // (`trace-events.md` §"Recorder Integration — Staging Values").
        unsafe { trace_writer_register_call(self.handle, function_id.0) }
        for (name, value) in std::mem::take(&mut self.pending_arg_variables) {
            self.register_variable_with_full_value(&name, value);
        }
    }

    /// Mark the actual active call through the checked supplier API.
    pub fn mark_current_call_as_entry(&mut self) -> Result<(), Box<dyn Error>> {
        let status = unsafe { trace_writer_mark_current_call_as_entry(self.handle) };
        if status == 0 {
            Ok(())
        } else {
            Err(last_error().into())
        }
    }

    pub fn register_return(&mut self, return_value: ValueRecord) {
        match &return_value {
            // Fast paths that bypass CBOR encoding for the most common shapes.
            ValueRecord::Int { i, type_id } => unsafe { trace_writer_register_return_int_by_type_id(self.handle, *i, type_id.0) },
            ValueRecord::None { .. } => unsafe {
                trace_writer_register_return(self.handle);
            },
            // Every other variant — Bool, String, Float, Char, Sequence,
            // Tuple, Struct, Variant, Reference, BigInt, Raw, Error, Cell —
            // is encoded to CBOR via the streaming encoder so the reader
            // reconstructs the typed shape.  Previously most of these
            // silently fell through to `register_return_raw`, which
            // downgraded Bool/String/Float/Char to a stringified `Raw`
            // value (incident: ct-print rendering `true` as `Raw{r:"true"}`).
            _ => {
                if let Some(cbor) = self.encode_value(&return_value) {
                    unsafe { trace_writer_register_return_cbor(self.handle, cbor.as_ptr(), cbor.len()) }
                }
            }
        }
    }

    pub fn register_variable_with_full_value(&mut self, name: &str, value: ValueRecord) {
        let c_name = str_to_cstring(name);
        match &value {
            // Fast paths that bypass CBOR encoding for the most common shapes.
            ValueRecord::Int { i, type_id } => unsafe { trace_writer_register_variable_int_by_type_id(self.handle, c_name.as_ptr(), *i, type_id.0) },
            // Every other variant — Bool, String, Float, Char, Sequence,
            // Tuple, Struct, Variant, Reference, BigInt, None, Raw, Error,
            // Cell — is routed through the streaming encoder so the reader
            // sees the typed CBOR shape rather than a stringified Raw.
            // The previous `_ => register_variable_raw(...)` fallback
            // silently downgraded Bool/String/Float/Char/etc. to Raw,
            // which broke ct-print and any consumer that relied on the
            // typed `kind` field of the decoded value.
            _ => {
                if let Some(cbor) = self.encode_value(&value) {
                    unsafe { trace_writer_register_variable_cbor(self.handle, c_name.as_ptr(), cbor.as_ptr(), cbor.len()) }
                }
            }
        }
    }

    /// Register a variable whose value is already encoded as CBOR bytes.
    ///
    /// This bypasses the `ValueRecord` tree entirely, passing pre-encoded CBOR
    /// directly to the Nim backend. Used by recorders that call the streaming
    /// value encoder C FFI during their object walk (M58+).
    pub fn register_variable_cbor(&mut self, name: &str, cbor: &[u8]) {
        let c_name = str_to_cstring(name);
        unsafe { trace_writer_register_variable_cbor(self.handle, c_name.as_ptr(), cbor.as_ptr(), cbor.len()) }
    }

    /// Stage one (name, CBOR-encoded value) argument for the next
    /// `register_call`.  The Nim writer accumulates these into a pending
    /// buffer that `register_call` consumes to build the call record's
    /// `args` field.  Without this, the call record's args stay empty and
    /// the frontend renders calls as `f()` instead of `f(arg=value)`.
    ///
    /// Recorders that already call [`register_variable_cbor`] for each
    /// argument should call `register_call_arg` *in addition* with the
    /// same name and CBOR bytes — the variable goes onto the current
    /// step (for `ct/load-locals`) and the arg goes onto the call record
    /// (for the calltrace pane).
    pub fn register_call_arg(&mut self, name: &str, cbor: &[u8]) {
        let c_name = str_to_cstring(name);
        unsafe { trace_writer_register_call_arg(self.handle, c_name.as_ptr(), cbor.as_ptr(), cbor.len()) }
    }

    /// Register a return value that is already encoded as CBOR bytes.
    ///
    /// See [`register_variable_cbor`](Self::register_variable_cbor) for rationale.
    pub fn register_return_cbor(&mut self, cbor: &[u8]) {
        unsafe { trace_writer_register_return_cbor(self.handle, cbor.as_ptr(), cbor.len()) }
    }

    pub fn register_special_event(&mut self, kind: EventLogKind, metadata: &str, content: &str) {
        let c_metadata = str_to_cstring(metadata);
        let c_content = str_to_cstring(content);
        unsafe { trace_writer_register_special_event(self.handle, kind as i32, c_metadata.as_ptr(), c_content.as_ptr()) }
    }

    /// Register a `ThreadStart` event (a new thread came into existence).
    ///
    /// Recorders observing multi-threaded execution should call this rather than
    /// routing the event through `TraceWriter::add_event`, which used to be a
    /// silent no-op on this backend (incidents 1.21 / 1.22 / 1.27).
    pub fn register_thread_start(&mut self, thread_id: u64) {
        unsafe { trace_writer_register_thread_start(self.handle, thread_id) }
    }

    /// Register a `ThreadExit` event (a thread terminated).
    pub fn register_thread_exit(&mut self, thread_id: u64) {
        unsafe { trace_writer_register_thread_exit(self.handle, thread_id) }
    }

    /// Register a `ThreadSwitch` event (the active thread changed).
    pub fn register_thread_switch(&mut self, thread_id: u64) {
        unsafe { trace_writer_register_thread_switch(self.handle, thread_id) }
    }

    /// Register a `Raise` exec record: an exception of the interned type
    /// `exception_type_id` is raised, with `message`. As
    /// `CtfsTraceWriter::register_raise`.
    pub fn register_raise(&mut self, exception_type_id: u64, message: &[u8]) {
        unsafe { trace_writer_register_raise(self.handle, exception_type_id, message.as_ptr(), message.len()) }
    }

    /// Register a `Catch` exec record. As `CtfsTraceWriter::register_catch`.
    pub fn register_catch(&mut self, exception_type_id: u64) {
        unsafe { trace_writer_register_catch(self.handle, exception_type_id) }
    }

    /// The innermost call exits by `exception`: its call record carries it,
    /// and no return value.
    pub fn register_return_exception(&mut self, exception: &ValueRecord) {
        let cbor = place_model_cbor(exception);
        unsafe { trace_writer_register_return_exception(self.handle, cbor.as_ptr(), cbor.len()) }
    }

    /// Append one span to the container's `spans.dat` stream (RS-M1).
    ///
    /// This is what a recorder's HTTP middleware calls instead of writing a
    /// `codetracer_spans.jsonl` sidecar.  The first span creates `spans.dat`
    /// and `spans.idx`; a recording that registers none has neither, and
    /// `meta.dat` bit 13 stays clear either way.  Only the multi-stream
    /// (CTFS) backend supports spans — any other format returns an error.
    ///
    /// To publish an in-flight interval, call once with
    /// [`SpanRecord::is_open`] set (and `end_wall_ns` / `end_step` zero), then
    /// again on completion with the SAME `span_id`; the stream stays
    /// append-only and readers resolve the pair by last-record-wins.
    pub fn register_span(&mut self, span: &SpanRecord) -> Result<(), Box<dyn Error>> {
        // The C strings must outlive the call, so every CString is bound to a
        // local before the pointer arrays are built.
        let c_external_recording = str_to_cstring(&span.external_recording);
        let c_external_path = str_to_cstring(&span.external_path);
        let c_span_type = str_to_cstring(&span.span_type);
        let c_label = str_to_cstring(&span.label);
        let keys: Vec<CString> = span.metadata.iter().map(|(k, _)| str_to_cstring(k)).collect();
        let values: Vec<CString> = span.metadata.iter().map(|(_, v)| str_to_cstring(v)).collect();
        let key_ptrs: Vec<*const std::os::raw::c_char> = keys.iter().map(|k| k.as_ptr()).collect();
        let value_ptrs: Vec<*const std::os::raw::c_char> = values.iter().map(|v| v.as_ptr()).collect();
        let rc = unsafe {
            trace_writer_register_span(
                self.handle,
                span.span_id,
                span.parent_span_id,
                span.flags_byte(),
                span.status,
                span.start_wall_ns,
                span.end_wall_ns,
                span.process_ord,
                span.thread_id,
                span.start_step,
                span.end_step,
                if span.is_external {
                    c_external_recording.as_ptr()
                } else {
                    std::ptr::null()
                },
                if span.is_external { c_external_path.as_ptr() } else { std::ptr::null() },
                c_span_type.as_ptr(),
                c_label.as_ptr(),
                span.structural_byte(),
                if key_ptrs.is_empty() { std::ptr::null() } else { key_ptrs.as_ptr() },
                if value_ptrs.is_empty() { std::ptr::null() } else { value_ptrs.as_ptr() },
                span.metadata.len(),
            )
        };
        if rc != 0 {
            return Err(format!("trace_writer_register_span: {}", last_error()).into());
        }
        Ok(())
    }

    /// Seal the current partial span chunk without closing the writer.
    ///
    /// `close` flushes anyway, so batch recorders never need this.  Note the
    /// FFI's own caveat: the multi-stream writer builds the container in memory
    /// and the `.ct` file is written only at close, so this does not make the
    /// spans visible to a concurrent reader today.
    pub fn flush_spans(&mut self) -> Result<(), Box<dyn Error>> {
        let rc = unsafe { trace_writer_flush_spans(self.handle) };
        if rc != 0 {
            return Err(format!("trace_writer_flush_spans: {}", last_error()).into());
        }
        Ok(())
    }

    /// Open a native-to-VM crossing: a span of type `span_type` starting at
    /// the next step, published at once as an open record. Returns the span
    /// id the writer minted, to pass to [`end_crossing`](Self::end_crossing).
    pub fn begin_crossing(&mut self, span_type: &str) -> Result<u64, Box<dyn Error>> {
        let c_span_type = str_to_cstring(span_type);
        let id = unsafe { trace_writer_begin_crossing(self.handle, c_span_type.as_ptr()) };
        if id == 0 {
            return Err(format!("trace_writer_begin_crossing: {}", last_error()).into());
        }
        Ok(id)
    }

    /// Close the innermost open crossing, which must be `span_id`: its
    /// settled record ends at the last step recorded, and is published at
    /// once.
    pub fn end_crossing(&mut self, span_id: u64) -> Result<(), Box<dyn Error>> {
        let rc = unsafe { trace_writer_end_crossing(self.handle, span_id) };
        if rc != 0 {
            return Err(format!("trace_writer_end_crossing: {}", last_error()).into());
        }
        Ok(())
    }

    /// The exec-stream index the NEXT registered event will occupy — the
    /// `start_step` a span opened right now must carry.
    ///
    /// This is the writer's own counter, not a count of `register_step` calls:
    /// it advances for every exec-stream event (absolute steps, `DeltaColumn`
    /// column moves, raise / catch, thread start / exit / switch), and that
    /// counter IS the step id readers walk (`ct_reader_step(n)`, a span's
    /// `start_step` / `end_step`, the Request Panel's `startGeid`).  A recorder
    /// counting its own `register_step` calls would drift from it the moment it
    /// emitted a column delta or a thread event.
    ///
    /// A span that runs from here to there is `start_step = next_step_index()`
    /// at entry and `end_step = next_step_index() - 1` at exit (clamped to
    /// `start_step` when nothing was recorded in between).
    pub fn next_step_index(&self) -> u64 {
        unsafe { trace_writer_next_step_index(self.handle) }
    }

    /// Intern a correlation-marker boundary label and return its id.
    ///
    /// THE PRIMARY OPERATION, mirroring path interning. A binding hoists this
    /// out of its hot path — once per boundary, not once per crossing — and
    /// then passes the integer to
    /// [`mark_correlation_by_id`](Self::mark_correlation_by_id), so the
    /// per-crossing call does no string lookup and no allocation. If the
    /// string form were primary, every recorder would grow its own label
    /// cache and they would drift.
    pub fn ensure_marker_id(&mut self, label: &str) -> Result<u64, Box<dyn Error>> {
        let mut id: u64 = 0;
        let rc = unsafe { trace_writer_ensure_marker_id(self.handle, label.as_ptr(), label.len(), &mut id) };
        if rc != 0 {
            return Err(format!("trace_writer_ensure_marker_id: {}", last_error()).into());
        }
        Ok(id)
    }

    /// Declare a boundary crossing against an already-interned label id.
    ///
    /// `key_value` and `show_value` must already be stringified UTF-8. This
    /// library never calls back into the host to render a value: a conversion
    /// that can raise must run in the binding, before it takes the writer
    /// lock, because a host exception can `longjmp` past the guard's
    /// destructor and wedge the process permanently.
    ///
    /// `key_text` and `show_text` are the NAMES those values were read under.
    /// `show_text` is load-bearing: a cross-process origin chain resumes its
    /// walk on that name in the sending recording, so a marker that drops it
    /// is visible with its history unreachable. Pass `""` for the defaults.
    ///
    /// No step is minted — the marker attaches to the enclosing step.
    // The parameter list mirrors `trace_writer_mark_correlation_by_id`'s C signature one for one.
    // Grouping them into a struct would let the two drift apart without
    // anything failing at the call site, which is the whole reason this
    // wrapper is shaped like the entry point it forwards to.
    #[allow(clippy::too_many_arguments)]
    pub fn mark_correlation_by_id(
        &mut self,
        marker_id: u64,
        boundary_label: &str,
        direction: &str,
        key_value: &str,
        show_value: &str,
        description: &str,
        key_text: &str,
        show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        let rc = unsafe {
            trace_writer_mark_correlation_by_id(
                self.handle,
                marker_id,
                boundary_label.as_ptr(),
                boundary_label.len(),
                direction.as_ptr(),
                direction.len(),
                key_value.as_ptr(),
                key_value.len(),
                show_value.as_ptr(),
                show_value.len(),
                description.as_ptr(),
                description.len(),
                key_text.as_ptr(),
                key_text.len(),
                show_text.as_ptr(),
                show_text.len(),
            )
        };
        if rc != 0 {
            return Err(format!("trace_writer_mark_correlation_by_id: {}", last_error()).into());
        }
        Ok(())
    }

    /// Declare a boundary crossing by label. A wrapper that interns and
    /// forwards to [`mark_correlation_by_id`](Self::mark_correlation_by_id).
    // The parameter list mirrors `trace_writer_mark_correlation`'s C signature one for one.
    // Grouping them into a struct would let the two drift apart without
    // anything failing at the call site, which is the whole reason this
    // wrapper is shaped like the entry point it forwards to.
    #[allow(clippy::too_many_arguments)]
    pub fn mark_correlation(
        &mut self,
        direction: &str,
        boundary_id: &str,
        key_value: &str,
        show_value: &str,
        description: &str,
        key_text: &str,
        show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        let rc = unsafe {
            trace_writer_mark_correlation(
                self.handle,
                direction.as_ptr(),
                direction.len(),
                boundary_id.as_ptr(),
                boundary_id.len(),
                key_value.as_ptr(),
                key_value.len(),
                show_value.as_ptr(),
                show_value.len(),
                description.as_ptr(),
                description.len(),
                key_text.as_ptr(),
                key_text.len(),
                show_text.as_ptr(),
                show_text.len(),
            )
        };
        if rc != 0 {
            return Err(format!("trace_writer_mark_correlation: {}", last_error()).into());
        }
        Ok(())
    }

    /// Declare that this recording covers a distributed-trace span.
    ///
    /// The ids are the WIRE bytes, which is why the signature takes fixed-size
    /// arrays rather than slices: the correlation index keys on those bytes,
    /// so a hex rendering here would build an index keyed on something no
    /// consumer ever computes — present, correct-looking, permanently
    /// unqueryable, and silent. Use
    /// [`mark_span_coverage_hex`](Self::mark_span_coverage_hex) when the OTel
    /// API hands you hex.
    pub fn mark_span_coverage(
        &mut self,
        trace_id: &[u8; 16],
        span_id: &[u8; 8],
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        let rc = unsafe {
            trace_writer_mark_span_coverage(
                self.handle,
                trace_id.as_ptr(),
                trace_id.len(),
                span_id.as_ptr(),
                span_id.len(),
                wall_time_unix_ns,
                monotonic_time_ns,
            )
        };
        if rc != 0 {
            return Err(format!("trace_writer_mark_span_coverage: {}", last_error()).into());
        }
        Ok(())
    }

    /// Hex form of [`mark_span_coverage`](Self::mark_span_coverage): 32 hex
    /// characters for `trace_id`, 16 for `span_id`, either case. The
    /// conversion is done by the shared library, so it has one implementation
    /// rather than one per recorder.
    pub fn mark_span_coverage_hex(
        &mut self,
        trace_id_hex: &str,
        span_id_hex: &str,
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        let rc = unsafe {
            trace_writer_mark_span_coverage_hex(
                self.handle,
                trace_id_hex.as_ptr(),
                trace_id_hex.len(),
                span_id_hex.as_ptr(),
                span_id_hex.len(),
                wall_time_unix_ns,
                monotonic_time_ns,
            )
        };
        if rc != 0 {
            return Err(format!("trace_writer_mark_span_coverage_hex: {}", last_error()).into());
        }
        Ok(())
    }

    /// Opt this writer into column-aware step encoding (P6.3 / P6.4).
    ///
    /// Must be called *before* any step is registered.  After this the
    /// writer is permitted to emit `sekDeltaColumn` (tag 0x07) events
    /// via [`write_delta_column`](Self::write_delta_column), and on close
    /// `meta.dat` will carry `FlagHasColumnAwareSteps` (bit 4) so
    /// column-unaware readers reject the trace cleanly via the
    /// reserved-bits check.
    ///
    /// Calling this on the legacy single-stream backend is a no-op (the
    /// legacy format has no column-only event).  See
    /// `codetracer-trace-format-spec/trace-events.md` §"Column Encoding —
    /// `DeltaColumn` (chosen)" and §"Reader Behaviour and Back-Compat".
    pub fn enable_column_aware_steps(&mut self) {
        unsafe { trace_writer_enable_column_aware_steps(self.handle) }
        // C1: latch locally so `register_step_with_column` knows it
        // may emit `DeltaColumn` events without provoking the Nim
        // side's "not column-aware" error path.
        self.column_aware = true;
    }

    /// Capability opt-in (M-capability-flags): declare that this
    /// trace's recorder emits columns sharp enough for per-column
    /// breakpoint placement.  Sets `FLAG_SUPPORTS_COLUMN_BREAKPOINTS`
    /// (bit 6) on the meta.dat header at close time so the GUI can
    /// expose its M6 Alt+click column-breakpoint affordance.
    ///
    /// Implicitly enables column-aware step encoding because
    /// capability flags presuppose wire-format column data (see spec
    /// `codetracer-trace-format-spec/internal-files.md` §"Column-Aware
    /// Capability Flags").  Recorders that have already called
    /// [`enable_column_aware_steps`](Self::enable_column_aware_steps)
    /// can call this in any order; recorders that haven't get the
    /// flip for free.
    pub fn enable_column_breakpoints_support(&mut self) {
        unsafe { trace_writer_enable_column_breakpoints_support(self.handle) }
        // Mirror the Nim writer's implicit column-aware flip so the
        // local `column_aware` latch stays consistent with the
        // backing writer state.
        self.column_aware = true;
    }

    /// Capability opt-in (M-capability-flags): declare that this
    /// trace's recorder supports per-column step motions (the step
    /// predicate fires per statement, not per line).  Sets
    /// `FLAG_SUPPORTS_COLUMN_MOTIONS` (bit 7) on the meta.dat header
    /// at close time so the GUI can offer sub-statement step-over /
    /// step-in / step-out.  Like
    /// [`enable_column_breakpoints_support`](Self::enable_column_breakpoints_support)
    /// the call also enables column-aware step encoding.
    pub fn enable_column_motions_support(&mut self) {
        unsafe { trace_writer_enable_column_motions_support(self.handle) }
        self.column_aware = true;
    }

    /// Emit a column-only step event (`sekDeltaColumn`, tag 0x07) that
    /// advances the cursor's column within the current line by
    /// `column_delta` (signed zigzag varint on the wire; ±63 fits in 1
    /// varint byte for a total event size of 2 bytes).
    ///
    /// Only valid after [`enable_column_aware_steps`](Self::enable_column_aware_steps)
    /// has been called and at least one absolute step has been
    /// registered to define the running `global_position_index`.
    /// Violations set a thread-local error string retrievable via
    /// `trace_writer_last_error()` and return silently.
    pub fn write_delta_column(&mut self, column_delta: i64) {
        unsafe { trace_writer_register_delta_column(self.handle, column_delta) }
    }

    /// P1.3: register `path` together with its per-line column counts
    /// (`paths.dat` Layout A — see
    /// `codetracer-trace-format-spec/trace-events.md` §"paths.dat per-line
    /// offset table — Layout A").
    ///
    /// `line_lengths[i]` is the addressable column count of source line
    /// `i+1` (1-based line numbering matching the spec).  Pass an empty
    /// slice when the per-line data isn't available — the column
    /// resolution at read time falls back to surfacing `None`, the
    /// back-compat-safe default codified in P6.5.
    ///
    /// When the writer has *not* opted into column-aware mode (i.e.
    /// [`enable_column_aware_steps`](Self::enable_column_aware_steps) was
    /// never called) the `line_lengths` argument is ignored and the
    /// legacy bare-path-bytes paths.dat record format is preserved
    /// byte-for-byte.
    ///
    /// Errors from the underlying Nim writer (e.g. writer not yet
    /// ready) are surfaced via the thread-local `trace_writer_last_error`
    /// channel and returned as `Err`.  The returned `PathId(0)` is a
    /// placeholder mirroring [`ensure_path_id`](Self::ensure_path_id) —
    /// the Nim library owns the real ID assignment.
    pub fn register_path_with_line_lengths(&mut self, path: &Path, line_lengths: &[u32]) -> Result<PathId, Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        // Cast `usize` to `i32` (the FFI signature).  Line counts >2B
        // are not realistic — modern source files cap out long before
        // that — but we still guard against overflow for safety.
        let line_count: i32 = line_lengths
            .len()
            .try_into()
            .map_err(|_| -> Box<dyn Error> { "register_path_with_line_lengths: line_count overflows i32".into() })?;
        // Empty slices may still produce a non-NULL pointer in Rust's
        // current implementation, but it's safe to forward as-is — the
        // FFI treats `line_count == 0` as "no per-line data".
        let line_lengths_ptr = if line_lengths.is_empty() {
            std::ptr::null()
        } else {
            line_lengths.as_ptr()
        };
        let rc = unsafe { trace_writer_register_path_with_line_lengths(self.handle, c_path.as_ptr(), line_count, line_lengths_ptr) };
        if rc != 0 {
            return Err(last_error().into());
        }
        Ok(PathId(0))
    }

    /// Keep a `linehits.tc` index from this call on. Call after
    /// `begin_writing_trace_events`.
    pub fn enable_line_hits(&mut self) -> Result<(), Box<dyn Error>> {
        let rc = unsafe { trace_writer_enable_linehits(self.handle) };
        if rc != 0 {
            return Err(last_error().into());
        }
        Ok(())
    }

    /// Opt this writer into recording a per-file line count in every
    /// `paths.dat` record (`meta.dat` bit 14).
    ///
    /// After this call every path MUST be registered through
    /// [`register_path_with_line_count`](Self::register_path_with_line_count):
    /// the implicit registration a step performs for an unseen path has no
    /// count to record and is refused by name, so a caller cannot end up with
    /// a half-stated table by forgetting a call. A recorder that cannot count
    /// a file's lines passes the ceiling it wants the file laid out with
    /// (conventionally the `DEFAULT_LINES_PER_FILE` value of 100000), so the size
    /// the space uses is the size the container states.
    ///
    /// Must be called before the first path is registered; refused on a
    /// column-aware writer, whose Layout A records already carry the file's
    /// `line_count` and which sizes files in addressable columns rather than
    /// lines.
    pub fn enable_line_count_table(&mut self) -> Result<(), Box<dyn Error>> {
        let rc = unsafe { trace_writer_enable_line_count_table(self.handle) };
        if rc != 0 {
            return Err(last_error().into());
        }
        Ok(())
    }

    /// Register a source path together with the number of lines its file has.
    ///
    /// Only meaningful on a writer that called
    /// [`enable_line_count_table`](Self::enable_line_count_table). A
    /// `line_count` of 0 is refused rather than defaulted. The returned
    /// `PathId(0)` is a placeholder mirroring
    /// [`ensure_path_id`](Self::ensure_path_id) — the Nim library owns the
    /// real ID assignment.
    /// Register a new version of `path` with its own line count
    /// (`internal-files.md` §"`paths.dat` path versions") and return the
    /// writer's id for it. Requires [`Self::enable_line_count_table`].
    pub fn register_path_version(&mut self, path: &Path, line_count: u64) -> Result<PathId, Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        let id = unsafe { trace_writer_register_path_version(self.handle, c_path.as_ptr(), line_count) };
        if id == u64::MAX {
            return Err(last_error().into());
        }
        Ok(PathId(id as usize))
    }

    /// The id a bare step on `path` is attributed to now: its newest version.
    pub fn current_path_id(&self, path: &Path) -> Result<PathId, Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        let id = unsafe { trace_writer_current_path_id(self.handle, c_path.as_ptr()) };
        if id == u64::MAX {
            return Err(last_error().into());
        }
        Ok(PathId(id as usize))
    }

    /// Write a `SourceReload` marker (tag 0x08) and return its 1-based
    /// ordinal (`trace-events.md` §"Source Reload Marker (Tag 0x08)").
    pub fn register_source_reload(&mut self, changed: &[SourceReloadChange], in_flight_frames: u64) -> Result<u64, Box<dyn Error>> {
        let ordinal = unsafe { trace_writer_register_source_reload(self.handle, changed.as_ptr(), changed.len(), in_flight_frames) };
        if ordinal == 0 {
            return Err(last_error().into());
        }
        Ok(ordinal)
    }

    pub fn register_path_with_line_count(&mut self, path: &Path, line_count: u64) -> Result<PathId, Box<dyn Error>> {
        let c_path = path_to_cstring(path);
        let rc = unsafe { trace_writer_register_path_with_line_count(self.handle, c_path.as_ptr(), line_count) };
        if rc != 0 {
            return Err(last_error().into());
        }
        Ok(PathId(0))
    }

    /// Buffer an alternate source view (formatted/deminified variant
    /// of a source path) for emission into `source_views.dat` /
    /// `source_views.off` at close time.  See
    /// `codetracer-trace-format-spec/internal-files.md` §
    /// "Alternate Source Views (Deminification Support)".
    ///
    /// `path` MUST refer to a path already registered on this writer
    /// (via `register_path_with_line_lengths` or the implicit
    /// registration done by `register_step`).  `view_kind` follows the
    /// spec's enum: `0` = raw, `1` = `prettier_format`,
    /// `2` = `black_format`, `3..=127` reserved, `128..` vendor-specific.
    /// `sourcemap` is the Sourcemap V3 JSON bytes mapping
    /// `(generated, line, col)` in `content` back to the original
    /// source at `path`; pass an empty slice for "no sourcemap".
    ///
    /// Returns the new view's 0-based index on success.  Errors from
    /// the underlying Nim writer (e.g. unknown `path_id`, writer not
    /// ready) are surfaced via the thread-local
    /// `trace_writer_last_error` channel and returned as `Err`.
    pub fn register_source_view(
        &mut self,
        path: PathId,
        view_kind: u8,
        view_name: &str,
        content: &[u8],
        sourcemap: &[u8],
    ) -> Result<u64, Box<dyn Error>> {
        // `view_name` is a Rust `&str` — pass it as raw bytes plus
        // length so we don't need a NUL terminator (and don't have to
        // round-trip through CString just to get the pointer).
        let name_ptr = view_name.as_ptr() as *const std::os::raw::c_char;
        let name_len = view_name.len();
        let content_ptr = if content.is_empty() { std::ptr::null() } else { content.as_ptr() };
        let sourcemap_ptr = if sourcemap.is_empty() { std::ptr::null() } else { sourcemap.as_ptr() };
        let rc = unsafe {
            trace_writer_register_source_view(
                self.handle,
                path.0 as u64,
                view_kind,
                name_ptr,
                name_len,
                content_ptr,
                content.len(),
                sourcemap_ptr,
                sourcemap.len(),
            )
        };
        if rc < 0 {
            return Err(last_error().into());
        }
        Ok(rc as u64)
    }

    // --- Methods that are no-ops in the Nim backend ---

    /// Intern `path` and return the id the Nim writer gave it.
    ///
    /// A path is interned when it is registered, not when a step first
    /// reaches it, so the ids — and `paths.dat`, `funcs.dat` and every step
    /// address derived from them — follow the recorder's registrations, as
    /// they do in the native Nim writer and the pure-Rust writer.
    pub fn ensure_path_id(&mut self, path: &Path) -> PathId {
        let c_path = path_to_cstring(path);
        let id = unsafe { trace_writer_register_path(self.handle, c_path.as_ptr()) };
        if id == u64::MAX {
            self.discard_with_reason("register_path", "trace_writer_register_path reported a failure");
        }
        PathId(id as usize)
    }

    pub fn ensure_raw_type_id(&mut self, typ: TypeRecord) -> TypeId {
        self.ensure_type_id(typ.kind, &typ.lang_type)
    }

    /// Intern `variable_name` and return the id the Nim writer gave it; a
    /// name is interned when it is registered, not when a value first uses
    /// it.
    pub fn ensure_variable_id(&mut self, variable_name: &str) -> VariableId {
        let c_name = str_to_cstring(variable_name);
        let id = unsafe { trace_writer_register_variable_name(self.handle, c_name.as_ptr()) };
        if id == u64::MAX {
            self.discard_with_reason("register_variable_name", "trace_writer_register_variable_name reported a failure");
        }
        VariableId(id as usize)
    }

    /// Intern `path` now (see [`Self::ensure_path_id`]).
    pub fn register_path(&mut self, path: &Path) {
        self.ensure_path_id(path);
    }

    pub fn register_function(&mut self, name: &str, path: &Path, line: Line) {
        // Just ensure it exists
        self.ensure_function_id(name, path, line);
    }

    pub fn arg(&mut self, name: &str, value: ValueRecord) -> FullValueRecord {
        // Two effects:
        //   1. The argument becomes a step variable of the callee's first
        //      step.  It is held here and registered by the next
        //      `register_call`, after the caller's step is flushed: a
        //      line-driven recorder still has the caller's step open at this
        //      point, and registering now would show the callee's argument
        //      as a variable of the caller (in a recursive call, a second
        //      value for the caller's own parameter).
        //   2. The argument is also staged on the writer's pending-args
        //      buffer so the next `register_call` attaches it to the
        //      call record.  Without this the call record would have
        //      empty `args`, and the frontend's calltrace pane would
        //      render the call as `format_board()` instead of
        //      `format_board(board=[[5,3,4,...]])`.
        self.pending_arg_variables.push((name.to_string(), value.clone()));

        let cbor = self.encode_value(&value).unwrap_or_default();
        let c_name = str_to_cstring(name);
        unsafe {
            trace_writer_register_call_arg(self.handle, c_name.as_ptr(), cbor.as_ptr(), cbor.len());
        }

        FullValueRecord {
            variable_id: VariableId(0),
            value,
        }
    }

    pub fn to_raw_type(&self, kind: TypeKind, lang_type: &str) -> TypeRecord {
        TypeRecord {
            kind,
            lang_type: lang_type.to_string(),
            specific_info: TypeSpecificInfo::None,
        }
    }

    pub fn register_type(&mut self, kind: TypeKind, lang_type: &str) {
        self.ensure_type_id(kind, lang_type);
    }

    pub fn register_raw_type(&mut self, typ: TypeRecord) {
        self.ensure_type_id(typ.kind, &typ.lang_type);
    }

    // -----------------------------------------------------------------
    // Operations the Nim C API does not carry.
    //
    // Each of these used to be a bare no-op.  A recorder calling them got
    // no error, no warning and no record in the trace — the recording came
    // out quietly incomplete and looked exactly like a complete one.  They
    // now route through `discard_unsupported`, which counts the loss,
    // announces it once, summarises it at close, and panics outright under
    // `CODETRACER_NIM_TRACE_WRITER_STRICT=1`.
    //
    // Making them WORK is a different and much larger job: it means new
    // entry points in `codetracer-trace-format-nim`'s C API and matching
    // encoder support on the Nim side.  Until that exists, the honest
    // behaviour is to say what is being lost rather than to lose it
    // silently.
    // -----------------------------------------------------------------

    pub fn register_asm(&mut self, _instructions: &[String]) {
        self.discard_unsupported("register_asm");
    }

    /// Intern `variable_name` now (see [`Self::ensure_variable_id`]).
    pub fn register_variable_name(&mut self, variable_name: &str) {
        self.ensure_variable_id(variable_name);
    }

    /// Persist a value by variable id.
    ///
    /// This is NOT a discard, and it is no longer a no-op either.  It used to
    /// be one, on the reasoning that `add_event`'s `Value` arm goes to
    /// [`register_variable_with_full_value`](NimTraceWriter::register_variable_with_full_value)
    /// instead and therefore nothing inside this crate ever calls it.  That
    /// reasoning is correct about this crate and worthless as a guarantee:
    /// `register_full_value` is a **public method on the `TraceWriter`
    /// trait**, so any caller holding a `NimTraceWriter` — including a
    /// recorder in another repo reaching it through `&mut dyn TraceWriter` —
    /// could call it and lose the value with no warning and no entry in
    /// [`discarded_record_counts`](NimTraceWriter::discarded_record_counts).
    /// "Zero discards" would then have stopped meaning "complete trace",
    /// which is the whole property this module is being cured of.
    ///
    /// It now does exactly what the `Value` arm of `add_event` does: resolve
    /// the id against the mirrored variable table and hand the value to the
    /// real FFI write path.
    pub fn register_full_value(&mut self, variable_id: VariableId, value: ValueRecord) {
        let name = self
            .variable_table
            .get(variable_id.0)
            .cloned()
            .unwrap_or_else(|| format!("var_{}", variable_id.0));
        self.register_variable_with_full_value(&name, value);
    }

    /// Tag 5 `CompoundValue`. The value is CBOR-encoded here exactly as the
    /// pure-Rust writer encodes it, so the two writers' `values.dat` agree.
    pub fn register_compound_value(&mut self, place: Place, value: ValueRecord) {
        let cbor = place_model_cbor(&value);
        let rc = unsafe { trace_writer_register_compound_value(self.handle, place.0, cbor.as_ptr(), cbor.len()) };
        self.check_place_model(rc, "register_compound_value");
    }

    /// Tag 4 `CellValue`.
    pub fn register_cell_value(&mut self, place: Place, value: ValueRecord) {
        let cbor = place_model_cbor(&value);
        let rc = unsafe { trace_writer_register_cell_value(self.handle, place.0, cbor.as_ptr(), cbor.len()) };
        self.check_place_model(rc, "register_cell_value");
    }

    /// Tag 7 `AssignCompoundItem`.
    pub fn assign_compound_item(&mut self, place: Place, index: usize, item_place: Place) {
        let rc = unsafe { trace_writer_assign_compound_item(self.handle, place.0, index as u64, item_place.0) };
        self.check_place_model(rc, "assign_compound_item");
    }

    /// Tag 6 `AssignCell`.
    pub fn assign_cell(&mut self, place: Place, new_value: ValueRecord) {
        let cbor = place_model_cbor(&new_value);
        let rc = unsafe { trace_writer_assign_cell(self.handle, place.0, cbor.as_ptr(), cbor.len()) };
        self.check_place_model(rc, "assign_cell");
    }

    /// Tag 8 `VariableCell`: `variable_name` is the cell at `place`.
    pub fn register_variable(&mut self, variable_name: &str, place: Place) {
        let c_name = str_to_cstring(variable_name);
        let rc = unsafe { trace_writer_register_variable_cell(self.handle, c_name.as_ptr(), place.0) };
        self.check_place_model(rc, "register_variable");
    }

    /// A place-model entry point that refused: the record is not in the
    /// trace, so the loss is counted and named rather than passed over.
    fn check_place_model(&mut self, rc: i32, op: &'static str) {
        if rc != 0 {
            let reason = last_error();
            self.discard_with_reason(op, &reason);
        }
    }

    /// Declare, before the first record, that this trace may carry source
    /// reload markers (`meta.dat` `flags_ext` bit 0). Refused after the first
    /// record, naming the reason.
    pub fn declare_source_reload(&mut self) -> Result<(), Box<dyn Error>> {
        if unsafe { trace_writer_declare_source_reload(self.handle) } != 0 {
            return Err(last_error().into());
        }
        Ok(())
    }

    /// Record that one variable has ended its life.
    ///
    /// Reaches the trace as a tag-2 `DropVariable` value-stream event in the
    /// current step's value record (`trace-events.md` §"Value Stream Events":
    /// `variable_id: varint`).
    ///
    /// Distinct from [`Self::drop_variables`] in what it claims, not just in
    /// arity: tag 2 says a variable ended, tag 3 says a scope ended and took
    /// its bindings with it. Routing a lone drop through the plural form would
    /// assert a scope boundary the program never had.
    pub fn drop_variable(&mut self, variable_name: &str) {
        let c_name = str_to_cstring(variable_name);
        let rc = unsafe { trace_writer_register_drop_variable(self.handle, c_name.as_ptr()) };
        if rc != 0 {
            // The record did not reach the trace. Do NOT stay silent about it:
            // the counter is the only thing standing between a partial
            // recording and one that looks complete.
            self.discard_with_reason("drop_variable", "trace_writer_register_drop_variable reported a failure");
        }
    }

    /// Record `variable_name = <rvalue>`.
    ///
    /// This used to be one of the `discard_unsupported` operations: the Nim C
    /// API had no assignment entry point, so every `Assignment` record a
    /// recorder produced was counted and thrown away. On the JavaScript HCR
    /// fixture that was 258 records per recording, and every JS trace closed
    /// with `WARNING: this trace is INCOMPLETE … assign=N`.
    ///
    /// The Nim library could always *encode* an assignment — `writeAssignment*`
    /// on the legacy single-stream writer, `encodeCborAssignmentRecord` /
    /// `decodeCborAssignmentRecord` in `cbor.nim` — and the CTFS wire format
    /// has carried a slot for it since the format was specified
    /// (`trace-events.md` §"Value Stream Events", tag 9), with the canonical
    /// Rust `ValueStreamEvent::Assignment` encoder/decoder already implemented.
    /// What was missing was purely the plumbing between them: an FFI export, a
    /// header declaration, and this binding.
    ///
    /// The `RValue` is encoded here, with the same `cbor4ii` serde encoder the
    /// canonical Rust writer uses, and stored verbatim by the Nim side, so the
    /// two producers' `values.dat` payloads for this event are byte-identical.
    pub fn assign(&mut self, variable_name: &str, rvalue: RValue, pass_by: PassBy) {
        let c_name = str_to_cstring(variable_name);
        let rvalue_cbor: Vec<u8> = cbor4ii::serde::to_vec(Vec::new(), &rvalue).expect("CBOR encode of RValue failed");
        let pass_by_byte: u8 = match pass_by {
            PassBy::Value => 0,
            PassBy::Reference => 1,
        };
        let rc = unsafe { trace_writer_register_assignment(self.handle, c_name.as_ptr(), pass_by_byte, rvalue_cbor.as_ptr(), rvalue_cbor.len()) };
        if rc != 0 {
            // The record did not reach the trace. Do NOT stay silent about it:
            // the counter is the only thing standing between a partial
            // recording and one that looks complete.
            self.discard_with_reason("assign", "trace_writer_register_assignment reported a failure");
        }
    }

    /// Tag 1 `BindVariable`: `variable_name` is bound to `place`.
    pub fn bind_variable(&mut self, variable_name: &str, place: Place) {
        let c_name = str_to_cstring(variable_name);
        let rc = unsafe { trace_writer_bind_variable(self.handle, c_name.as_ptr(), place.0) };
        self.check_place_model(rc, "bind_variable");
    }

    /// Record a scope exit: `variable_names` are going out of scope together.
    ///
    /// Reaches the trace as a tag-3 `DropVariables` value-stream event in the
    /// current step's value record (`trace-events.md` §"Value Stream Events":
    /// `count: varint, ids: [varint]`).
    ///
    /// The names go across the FFI boundary as one array rather than one call
    /// per name because which variables left together is what makes a drop a
    /// scope boundary; `count` separate drops would describe the same
    /// variables leaving independently, which is a different fact about the
    /// program.
    pub fn drop_variables(&mut self, variable_names: &[String]) {
        // The `CString`s must outlive the call, so they are held in a binding
        // rather than built inline in the pointer vector — a temporary would
        // be dropped at the end of the `map` and the Nim side would read
        // freed memory.
        let c_names: Vec<std::ffi::CString> = variable_names.iter().map(|n| str_to_cstring(n)).collect();
        let ptrs: Vec<*const std::os::raw::c_char> = c_names.iter().map(|c| c.as_ptr()).collect();
        let rc = unsafe { trace_writer_register_drop_variables(self.handle, ptrs.as_ptr(), ptrs.len()) };
        if rc != 0 {
            // The record did not reach the trace. Do NOT stay silent about it:
            // the counter is the only thing standing between a partial
            // recording and one that looks complete.
            self.discard_with_reason("drop_variables", "trace_writer_register_drop_variables reported a failure");
        }
    }

    pub fn simple_rvalue(&mut self, _variable_name: &str) -> RValue {
        RValue::Simple(VariableId(0))
    }

    pub fn compound_rvalue(&mut self, _variable_dependencies: &[String]) -> RValue {
        RValue::Compound(vec![])
    }

    pub fn drop_last_step(&mut self) {
        self.discard_unsupported("drop_last_step");
    }

    /// Dispatch a [`TraceLowLevelEvent`] to the correct `register_*` entry point.
    ///
    /// Historically this method was a silent no-op on the Nim multi-stream
    /// backend, which caused recorders that built up traces through
    /// `TraceWriter::add_event(...)` to lose every event they produced.  Three
    /// separate incidents traced data loss to this footgun (see comments on
    /// `register_thread_*` and the migration log).  Each variant of
    /// `TraceLowLevelEvent` now has a real dispatch path so no events are
    /// dropped silently.
    ///
    /// Variants whose payload is reduced (e.g. `Step(StepRecord{path_id, ...})`
    /// vs `register_step(&Path, Line)`) rely on `path_table` / `variable_table`
    /// being populated by the corresponding `Path` / `VariableName` events the
    /// same recorder is expected to emit in causal order.  When the lookup
    /// cannot be resolved (e.g. an out-of-range `PathId`) we still call the
    /// underlying entry point with a stringified placeholder rather than
    /// dropping the event — preserving the invariant that every `add_event`
    /// call leaves a trace footprint.
    pub fn add_event(&mut self, event: TraceLowLevelEvent) {
        match event {
            TraceLowLevelEvent::Path(path) => {
                // Mirror the path into our reverse table (PathIds are assigned
                // sequentially in emission order) and propagate to the Nim
                // backend so the path is interned in its registry too.
                self.path_table.push(path.clone());
                self.register_path(&path);
            }
            TraceLowLevelEvent::VariableName(name) => {
                self.variable_table.push(name.clone());
                self.register_variable_name(&name);
            }
            TraceLowLevelEvent::Variable(name) => {
                // Legacy alias for VariableName — keep both tables in sync.
                self.variable_table.push(name.clone());
                self.register_variable_name(&name);
            }
            TraceLowLevelEvent::Step(StepRecord { path_id, line }) => {
                let path: std::path::PathBuf = self
                    .path_table
                    .get(path_id.0)
                    .cloned()
                    .unwrap_or_else(|| std::path::PathBuf::from(format!("<path_{}>", path_id.0)));
                self.register_step(&path, line);
            }
            TraceLowLevelEvent::Type(type_record) => {
                self.register_raw_type(type_record);
            }
            TraceLowLevelEvent::Function(rec) => {
                let path: std::path::PathBuf = self
                    .path_table
                    .get(rec.path_id.0)
                    .cloned()
                    .unwrap_or_else(|| std::path::PathBuf::from(format!("<path_{}>", rec.path_id.0)));
                self.register_function(&rec.name, &path, rec.line);
            }
            TraceLowLevelEvent::Call(rec) => {
                // Stage the call args via `register_call_arg` so the Nim
                // multi-stream writer attaches them to the call record (mirrors
                // what `arg()` does for the streaming-style API).
                for full in &rec.args {
                    let Some(cbor) = self.encode_value(&full.value) else {
                        continue;
                    };
                    let name = self
                        .variable_table
                        .get(full.variable_id.0)
                        .cloned()
                        .unwrap_or_else(|| format!("var_{}", full.variable_id.0));
                    self.register_call_arg(&name, &cbor);
                }
                self.register_call(rec.function_id, rec.args);
            }
            TraceLowLevelEvent::Return(rec) => {
                self.register_return(rec.return_value);
            }
            TraceLowLevelEvent::Event(rec) => {
                self.register_special_event(rec.kind, &rec.metadata, &rec.content);
            }
            TraceLowLevelEvent::Asm(instructions) => {
                self.register_asm(&instructions);
            }
            TraceLowLevelEvent::Value(full) => {
                let name = self
                    .variable_table
                    .get(full.variable_id.0)
                    .cloned()
                    .unwrap_or_else(|| format!("var_{}", full.variable_id.0));
                self.register_variable_with_full_value(&name, full.value);
            }
            TraceLowLevelEvent::BindVariable(rec) => {
                let name = self
                    .variable_table
                    .get(rec.variable_id.0)
                    .cloned()
                    .unwrap_or_else(|| format!("var_{}", rec.variable_id.0));
                self.bind_variable(&name, rec.place);
            }
            TraceLowLevelEvent::Assignment(rec) => {
                let name = self.variable_table.get(rec.to.0).cloned().unwrap_or_else(|| format!("var_{}", rec.to.0));
                self.assign(&name, rec.from, rec.pass_by);
            }
            TraceLowLevelEvent::DropVariables(ids) => {
                let names: Vec<String> = ids
                    .into_iter()
                    .map(|id| self.variable_table.get(id.0).cloned().unwrap_or_else(|| format!("var_{}", id.0)))
                    .collect();
                self.drop_variables(&names);
            }
            TraceLowLevelEvent::CompoundValue(rec) => {
                self.register_compound_value(rec.place, rec.value);
            }
            TraceLowLevelEvent::CellValue(rec) => {
                self.register_cell_value(rec.place, rec.value);
            }
            TraceLowLevelEvent::AssignCompoundItem(rec) => {
                self.assign_compound_item(rec.place, rec.index, rec.item_place);
            }
            TraceLowLevelEvent::AssignCell(rec) => {
                self.assign_cell(rec.place, rec.new_value);
            }
            TraceLowLevelEvent::VariableCell(rec) => {
                let name = self
                    .variable_table
                    .get(rec.variable_id.0)
                    .cloned()
                    .unwrap_or_else(|| format!("var_{}", rec.variable_id.0));
                self.register_variable(&name, rec.place);
            }
            TraceLowLevelEvent::DropVariable(id) => {
                let name = self.variable_table.get(id.0).cloned().unwrap_or_else(|| format!("var_{}", id.0));
                self.drop_variable(&name);
            }
            TraceLowLevelEvent::ThreadStart(tid) => {
                self.register_thread_start(tid.0);
            }
            TraceLowLevelEvent::ThreadExit(tid) => {
                self.register_thread_exit(tid.0);
            }
            TraceLowLevelEvent::ThreadSwitch(tid) => {
                self.register_thread_switch(tid.0);
            }
            TraceLowLevelEvent::DropLastStep => {
                self.drop_last_step();
            }
        }
    }

    /// Drain `events` into `add_event` one by one, dispatching every variant
    /// to its real `register_*` entry point.  The vector is cleared as a side
    /// effect so callers can reuse it as a scratch buffer.
    pub fn append_events(&mut self, events: &mut Vec<TraceLowLevelEvent>) {
        for event in events.drain(..) {
            self.add_event(event);
        }
    }

    /// Returns an empty slice — the Nim writer streams events directly to
    /// disk and does not retain an in-memory log.  Consumers that need
    /// buffered events should use [`non_streaming_trace_writer::NonStreamingTraceWriter`].
    pub fn events(&self) -> &[TraceLowLevelEvent] {
        &[]
    }
}

// ---------------------------------------------------------------------------
// TraceWriter trait — drop-in replacement for `codetracer_trace_writer::trace_writer::TraceWriter`
// ---------------------------------------------------------------------------

/// Re-export module so consumers can write `use codetracer_trace_writer_nim::trace_writer::TraceWriter`.
pub mod trace_writer {
    pub use super::TraceWriter;
}

/// Trait matching the API surface of the original `codetracer_trace_writer::TraceWriter`.
///
/// The Nim-backed [`NimTraceWriter`] is the sole implementation shipped by this crate.
/// Consumers that previously used `Box<dyn TraceWriter>` can continue to do so unchanged.
#[allow(unused_variables)]
pub trait TraceWriter: Send {
    fn begin_writing_trace_metadata(&mut self, path: &Path) -> Result<(), Box<dyn Error>>;
    fn finish_writing_trace_metadata(&mut self) -> Result<(), Box<dyn Error>>;
    fn begin_writing_trace_events(&mut self, path: &Path) -> Result<(), Box<dyn Error>>;
    fn finish_writing_trace_events(&mut self) -> Result<(), Box<dyn Error>>;
    fn begin_writing_trace_paths(&mut self, path: &Path) -> Result<(), Box<dyn Error>>;
    fn finish_writing_trace_paths(&mut self) -> Result<(), Box<dyn Error>>;

    /// Close the writer and flush all remaining data to disk.
    ///
    /// For the Nim multi-stream (CTFS) backend this is the step that actually
    /// writes the `.ct` container file. Callers should invoke this after all
    /// `finish_writing_*` calls have completed.
    ///
    /// The default implementation is a no-op, which is appropriate for
    /// in-memory test doubles that don't need an explicit close step.
    fn close(&mut self) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    fn set_workdir(&mut self, workdir: &Path);
    fn start(&mut self, path: &Path, line: Line);

    fn ensure_path_id(&mut self, path: &Path) -> PathId;
    fn ensure_function_id(&mut self, function_name: &str, path: &Path, line: Line) -> FunctionId;
    fn ensure_type_id(&mut self, kind: TypeKind, lang_type: &str) -> TypeId;
    fn ensure_raw_type_id(&mut self, typ: TypeRecord) -> TypeId;
    fn ensure_variable_id(&mut self, variable_name: &str) -> VariableId;

    fn register_path(&mut self, path: &Path);
    fn register_function(&mut self, name: &str, path: &Path, line: Line);
    fn register_step(&mut self, path: &Path, line: Line);
    /// M14: column-aware register_step.  The default implementation drops
    /// the column so unmodified backends continue to compile; backends
    /// that have a column-bearing Step encoder override this.
    fn register_step_with_column(&mut self, path: &Path, line: Line, _column: Option<Line>) {
        self.register_step(path, line);
    }
    /// P1.1: opt the writer into column-aware step encoding.  Default
    /// no-op so test doubles and legacy writers without column support
    /// keep compiling — only the canonical multi-stream backend
    /// ([`NimTraceWriter`]) overrides this to flip the writer's
    /// column-aware mode flag (the on-close `meta.dat` bit 4).  See
    /// [`NimTraceWriter::enable_column_aware_steps`] for the contract.
    fn enable_column_aware_steps(&mut self) {}

    /// M-capability-flags: opt the writer in to advertising support
    /// for per-column breakpoints.  Sets meta.dat bit 6 at close.
    /// Default no-op so test doubles compile unchanged.  See
    /// [`NimTraceWriter::enable_column_breakpoints_support`].
    fn enable_column_breakpoints_support(&mut self) {}

    /// M-capability-flags: opt the writer in to advertising support
    /// for per-column step motions.  Sets meta.dat bit 7 at close.
    /// Default no-op so test doubles compile unchanged.  See
    /// [`NimTraceWriter::enable_column_motions_support`].
    fn enable_column_motions_support(&mut self) {}

    /// P1.2: emit a column-only step event (`sekDeltaColumn`, tag 0x07).
    /// Default no-op so backends without column support keep compiling.
    /// Only the canonical multi-stream backend
    /// ([`NimTraceWriter`]) overrides this.  See
    /// [`NimTraceWriter::write_delta_column`] for the contract.
    fn write_delta_column(&mut self, _column_delta: i64) {}

    /// P1.3: register a source path together with its per-line column
    /// counts (`paths.dat` Layout A — see
    /// `codetracer-trace-format-spec/trace-events.md` §"paths.dat per-line
    /// offset table — Layout A").  Default impl delegates to
    /// [`register_path`] so the per-line data is dropped on backends
    /// that don't yet support it; the
    /// [`NimTraceWriter`] override forwards through the canonical
    /// FFI entry point.  Returns the [`PathId`] assigned by the writer
    /// (matching the contract of [`ensure_path_id`]).
    fn register_path_with_line_lengths(&mut self, path: &Path, _line_lengths: &[u32]) -> Result<PathId, Box<dyn Error>> {
        self.register_path(path);
        Ok(self.ensure_path_id(path))
    }

    /// P6.2: buffer one alternate source view for `path` — typically a
    /// `black`-reformatted version of a minified Python source produced
    /// by the recorder-side autoformat pass.  See
    /// [`NimTraceWriter::register_source_view`] for the canonical
    /// contract (view_kind enum, view_name semantics, sourcemap-V3
    /// shape).
    ///
    /// Default implementation is a no-op so test doubles and legacy
    /// writers without the `source_views.dat` stream silently drop the
    /// view rather than failing the recorder's hot path; the
    /// CTFS-emitting [`NimTraceWriter`] overrides this to thread the
    /// view through the FFI entry point.  Returns the new view's
    /// 0-based index on success; default returns 0 for the no-op path
    /// since callers only inspect the `Result` for error handling.
    fn register_source_view(
        &mut self,
        _path: PathId,
        _view_kind: u8,
        _view_name: &str,
        _content: &[u8],
        _sourcemap: &[u8],
    ) -> Result<u64, Box<dyn Error>> {
        Ok(0)
    }

    fn register_call(&mut self, function_id: FunctionId, args: Vec<FullValueRecord>);
    fn arg(&mut self, name: &str, value: ValueRecord) -> FullValueRecord;
    /// Optional recorded entry identity requires explicit writer support.
    fn mark_current_call_as_entry(&mut self) -> Result<(), Box<dyn Error>> {
        Err("entry.dat: writer does not support recorded entry identity".into())
    }

    fn register_return(&mut self, return_value: ValueRecord);
    fn register_special_event(&mut self, kind: EventLogKind, metadata: &str, content: &str);

    /// Register a `ThreadStart` event.  Default implementation delegates to
    /// [`add_event`](Self::add_event) so existing implementations (notably the
    /// in-memory test double) continue to capture the event with no extra
    /// boilerplate.  Backends with native thread-event support — like
    /// [`NimTraceWriter`] — override this to use the dedicated entry point.
    fn register_thread_start(&mut self, thread_id: u64) {
        self.add_event(TraceLowLevelEvent::ThreadStart(ThreadId(thread_id)));
    }

    /// Register a `ThreadExit` event.  See [`register_thread_start`].
    fn register_thread_exit(&mut self, thread_id: u64) {
        self.add_event(TraceLowLevelEvent::ThreadExit(ThreadId(thread_id)));
    }

    /// Register a `ThreadSwitch` event.  See [`register_thread_start`].
    fn register_thread_switch(&mut self, thread_id: u64) {
        self.add_event(TraceLowLevelEvent::ThreadSwitch(ThreadId(thread_id)));
    }

    fn to_raw_type(&self, kind: TypeKind, lang_type: &str) -> TypeRecord;
    fn register_type(&mut self, kind: TypeKind, lang_type: &str);
    fn register_raw_type(&mut self, typ: TypeRecord);
    fn register_asm(&mut self, instructions: &[String]);
    fn register_variable_with_full_value(&mut self, name: &str, value: ValueRecord);

    /// Register a variable whose value is already encoded as CBOR bytes.
    ///
    /// This bypasses the `ValueRecord` tree entirely, passing pre-encoded CBOR
    /// directly to the backend. Used by recorders that call the streaming
    /// value encoder during their object walk (M58+).
    ///
    /// The default implementation wraps the CBOR bytes as a hex-encoded
    /// `ValueRecord::Raw` and delegates to `register_variable_with_full_value`.
    /// Writers that support native CBOR (e.g. `NimTraceWriter`) override this
    /// for zero-copy passthrough.
    fn register_variable_cbor(&mut self, name: &str, cbor: &[u8]) {
        let hex = cbor.iter().map(|b| format!("{b:02x}")).collect::<String>();
        self.register_variable_with_full_value(name, ValueRecord::Raw { r: hex, type_id: TypeId(0) });
    }

    /// Register a return value that is already encoded as CBOR bytes.
    ///
    /// See [`register_variable_cbor`](Self::register_variable_cbor) for rationale.
    fn register_return_cbor(&mut self, cbor: &[u8]) {
        let hex = cbor.iter().map(|b| format!("{b:02x}")).collect::<String>();
        self.register_return(ValueRecord::Raw { r: hex, type_id: TypeId(0) });
    }

    /// Stage one (name, CBOR-encoded value) argument for the next
    /// `register_call`.  The Nim multi-stream backend accumulates these
    /// into the call record's `args` field; without them the frontend
    /// renders the call as `f()` instead of `f(name=value)`.  Recorders
    /// that build call args via [`register_variable_cbor`] should call
    /// this *in addition* for each parameter immediately before
    /// `register_call`.
    ///
    /// Default implementation is a no-op (legacy single-stream writers
    /// store args inside the abstract `Call` event already).  Override
    /// in writers that need explicit per-call argument staging.
    fn register_call_arg(&mut self, _name: &str, _cbor: &[u8]) {}

    fn register_variable_name(&mut self, variable_name: &str);
    fn register_full_value(&mut self, variable_id: VariableId, value: ValueRecord);
    fn register_compound_value(&mut self, place: Place, value: ValueRecord);
    fn register_cell_value(&mut self, place: Place, value: ValueRecord);
    fn assign_compound_item(&mut self, place: Place, index: usize, item_place: Place);
    fn assign_cell(&mut self, place: Place, new_value: ValueRecord);
    fn register_variable(&mut self, variable_name: &str, place: Place);
    fn drop_variable(&mut self, variable_name: &str);
    fn assign(&mut self, variable_name: &str, rvalue: RValue, pass_by: PassBy);
    fn bind_variable(&mut self, variable_name: &str, place: Place);
    fn drop_variables(&mut self, variable_names: &[String]);
    fn simple_rvalue(&mut self, variable_name: &str) -> RValue;
    fn compound_rvalue(&mut self, variable_dependencies: &[String]) -> RValue;
    fn drop_last_step(&mut self);

    fn add_event(&mut self, event: TraceLowLevelEvent);
    fn append_events(&mut self, events: &mut Vec<TraceLowLevelEvent>);
    fn events(&self) -> &[TraceLowLevelEvent];

    /// TF-M7: record one `(path, sha256)` filter-provenance entry on the
    /// writer.  Recorders integrating `codetracer_trace_filter` invoke
    /// this once per composed source in composition order (builtin
    /// default → auto-discovered → env-var → CLI `--trace-filter:`)
    /// before [`close`](Self::close).  Default impl is a no-op so test
    /// doubles and legacy writers without provenance support keep
    /// compiling; the CTFS-emitting `NimTraceWriter` overrides this to
    /// thread the entry into `meta.dat` (spec § 7).
    fn add_filter_provenance(&mut self, _path: &str, _sha256: &[u8; 32]) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    /// TF-M7: mark the writer to emit a present-but-empty trace-filter
    /// provenance block.  See [`add_filter_provenance`].  Default no-op
    /// for writers without CTFS meta.dat output.
    fn record_empty_filter_provenance(&mut self) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    /// RS-M1: append one span — a bounded, labeled interval of execution — to
    /// the container's `spans.dat` stream.  See
    /// [`NimTraceWriter::register_span`] for the contract (open records,
    /// last-record-wins, lazily created members).
    ///
    /// The default implementation ERRORS rather than silently dropping the
    /// span: a middleware that believes it recorded a request must not be told
    /// it succeeded by a backend that cannot store one.  (Contrast
    /// `register_thread_start`, whose default has a working fallback through
    /// `add_event`; a span has none.)
    fn register_span(&mut self, _span: &SpanRecord) -> Result<(), Box<dyn Error>> {
        Err("this trace-writer backend does not support spans (only the \
             multi-stream CTFS backend writes spans.dat)"
            .into())
    }

    /// Intern a correlation-marker boundary label and return its id.
    ///
    /// The default ERRORS rather than returning a placeholder: every other
    /// marker call keys on this id, so a backend that cannot intern cannot
    /// write a findable marker, and saying otherwise would produce markers
    /// that are invisible rather than broken.
    fn ensure_marker_id(&mut self, _label: &str) -> Result<u64, Box<dyn Error>> {
        Err("this trace-writer backend does not support correlation markers \
             (only the multi-stream CTFS backend writes corrmark.ns)"
            .into())
    }

    /// Declare a boundary crossing against an already-interned label id.
    /// Defaults to an error, for the reason above.
    #[allow(clippy::too_many_arguments)]
    fn mark_correlation_by_id(
        &mut self,
        _marker_id: u64,
        _boundary_label: &str,
        _direction: &str,
        _key_value: &str,
        _show_value: &str,
        _description: &str,
        _key_text: &str,
        _show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        Err("this trace-writer backend does not support correlation markers \
             (only the multi-stream CTFS backend writes corrmark.ns)"
            .into())
    }

    /// Declare a boundary crossing by label; interns and forwards.
    #[allow(clippy::too_many_arguments)]
    fn mark_correlation(
        &mut self,
        _direction: &str,
        _boundary_id: &str,
        _key_value: &str,
        _show_value: &str,
        _description: &str,
        _key_text: &str,
        _show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        Err("this trace-writer backend does not support correlation markers \
             (only the multi-stream CTFS backend writes corrmark.ns)"
            .into())
    }

    /// Declare that this recording covers a distributed-trace span.
    /// The ids are the WIRE bytes, never a hex rendering.
    fn mark_span_coverage(
        &mut self,
        _trace_id: &[u8; 16],
        _span_id: &[u8; 8],
        _wall_time_unix_ns: u64,
        _monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        Err("this trace-writer backend does not support correlation markers \
             (only the multi-stream CTFS backend writes corrmark.ns)"
            .into())
    }

    /// Hex form of `mark_span_coverage`: 32 hex characters for `trace_id`,
    /// 16 for `span_id`. The conversion is done by the shared library so it
    /// has one implementation rather than one per recorder.
    fn mark_span_coverage_hex(
        &mut self,
        _trace_id_hex: &str,
        _span_id_hex: &str,
        _wall_time_unix_ns: u64,
        _monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        Err("this trace-writer backend does not support correlation markers \
             (only the multi-stream CTFS backend writes corrmark.ns)"
            .into())
    }

    /// RS-M1: seal the current partial span chunk without closing the writer.
    /// Default no-op — `close` flushes anyway.
    fn flush_spans(&mut self) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    /// RS-M1: the exec-stream index the next registered event will occupy, i.e.
    /// the `start_step` a span opened right now must carry.  See
    /// [`NimTraceWriter::next_step_index`].
    ///
    /// Default 0 — a backend that records no steps has no step to point at.
    fn next_step_index(&self) -> u64 {
        0
    }

    /// Write the branded recorder-id field into `meta.dat` (CTFS spec §7).
    /// `recorder_id` should be the stable recorder identifier
    /// (e.g. `"codetracer-cairo-recorder"`).  Default no-op so
    /// in-memory test doubles continue to compile; the CTFS-emitting
    /// `NimTraceWriter` overrides this to write the field via FFI.
    fn write_meta_dat(&mut self, _recorder_id: &str) -> Result<(), Box<dyn Error>> {
        Ok(())
    }
}

impl TraceWriter for NimTraceWriter {
    fn begin_writing_trace_metadata(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::begin_writing_trace_metadata(self, path)
    }
    fn finish_writing_trace_metadata(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::finish_writing_trace_metadata(self)
    }
    fn begin_writing_trace_events(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::begin_writing_trace_events(self, path)
    }
    fn finish_writing_trace_events(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::finish_writing_trace_events(self)
    }
    fn begin_writing_trace_paths(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::begin_writing_trace_paths(self, path)
    }
    fn finish_writing_trace_paths(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::finish_writing_trace_paths(self)
    }
    fn close(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::close(self)
    }
    fn set_workdir(&mut self, workdir: &Path) {
        NimTraceWriter::set_workdir(self, workdir)
    }
    fn start(&mut self, path: &Path, line: Line) {
        NimTraceWriter::start(self, path, line)
    }
    fn ensure_path_id(&mut self, path: &Path) -> PathId {
        NimTraceWriter::ensure_path_id(self, path)
    }
    fn ensure_function_id(&mut self, function_name: &str, path: &Path, line: Line) -> FunctionId {
        NimTraceWriter::ensure_function_id(self, function_name, path, line)
    }
    fn ensure_type_id(&mut self, kind: TypeKind, lang_type: &str) -> TypeId {
        NimTraceWriter::ensure_type_id(self, kind, lang_type)
    }
    fn ensure_raw_type_id(&mut self, typ: TypeRecord) -> TypeId {
        NimTraceWriter::ensure_raw_type_id(self, typ)
    }
    fn ensure_variable_id(&mut self, variable_name: &str) -> VariableId {
        NimTraceWriter::ensure_variable_id(self, variable_name)
    }
    fn register_path(&mut self, path: &Path) {
        NimTraceWriter::register_path(self, path)
    }
    fn register_function(&mut self, name: &str, path: &Path, line: Line) {
        NimTraceWriter::register_function(self, name, path, line)
    }
    fn register_step(&mut self, path: &Path, line: Line) {
        NimTraceWriter::register_step(self, path, line)
    }
    fn register_step_with_column(&mut self, path: &Path, line: Line, column: Option<Line>) {
        NimTraceWriter::register_step_with_column(self, path, line, column)
    }
    fn enable_column_aware_steps(&mut self) {
        NimTraceWriter::enable_column_aware_steps(self)
    }
    fn enable_column_breakpoints_support(&mut self) {
        NimTraceWriter::enable_column_breakpoints_support(self)
    }
    fn enable_column_motions_support(&mut self) {
        NimTraceWriter::enable_column_motions_support(self)
    }
    fn write_delta_column(&mut self, column_delta: i64) {
        NimTraceWriter::write_delta_column(self, column_delta)
    }
    fn register_path_with_line_lengths(&mut self, path: &Path, line_lengths: &[u32]) -> Result<PathId, Box<dyn Error>> {
        NimTraceWriter::register_path_with_line_lengths(self, path, line_lengths)
    }
    fn register_source_view(
        &mut self,
        path: PathId,
        view_kind: u8,
        view_name: &str,
        content: &[u8],
        sourcemap: &[u8],
    ) -> Result<u64, Box<dyn Error>> {
        NimTraceWriter::register_source_view(self, path, view_kind, view_name, content, sourcemap)
    }
    fn register_call(&mut self, function_id: FunctionId, args: Vec<FullValueRecord>) {
        NimTraceWriter::register_call(self, function_id, args)
    }
    fn arg(&mut self, name: &str, value: ValueRecord) -> FullValueRecord {
        NimTraceWriter::arg(self, name, value)
    }
    fn mark_current_call_as_entry(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::mark_current_call_as_entry(self)
    }

    fn register_return(&mut self, return_value: ValueRecord) {
        NimTraceWriter::register_return(self, return_value)
    }
    fn register_special_event(&mut self, kind: EventLogKind, metadata: &str, content: &str) {
        NimTraceWriter::register_special_event(self, kind, metadata, content)
    }
    fn register_thread_start(&mut self, thread_id: u64) {
        NimTraceWriter::register_thread_start(self, thread_id)
    }
    fn register_thread_exit(&mut self, thread_id: u64) {
        NimTraceWriter::register_thread_exit(self, thread_id)
    }
    fn register_thread_switch(&mut self, thread_id: u64) {
        NimTraceWriter::register_thread_switch(self, thread_id)
    }
    fn register_span(&mut self, span: &SpanRecord) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::register_span(self, span)
    }
    fn ensure_marker_id(&mut self, label: &str) -> Result<u64, Box<dyn Error>> {
        NimTraceWriter::ensure_marker_id(self, label)
    }
    fn mark_correlation_by_id(
        &mut self,
        marker_id: u64,
        boundary_label: &str,
        direction: &str,
        key_value: &str,
        show_value: &str,
        description: &str,
        key_text: &str,
        show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::mark_correlation_by_id(
            self,
            marker_id,
            boundary_label,
            direction,
            key_value,
            show_value,
            description,
            key_text,
            show_text,
        )
    }
    fn mark_correlation(
        &mut self,
        direction: &str,
        boundary_id: &str,
        key_value: &str,
        show_value: &str,
        description: &str,
        key_text: &str,
        show_text: &str,
    ) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::mark_correlation(self, direction, boundary_id, key_value, show_value, description, key_text, show_text)
    }
    fn mark_span_coverage(
        &mut self,
        trace_id: &[u8; 16],
        span_id: &[u8; 8],
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::mark_span_coverage(self, trace_id, span_id, wall_time_unix_ns, monotonic_time_ns)
    }
    fn mark_span_coverage_hex(
        &mut self,
        trace_id_hex: &str,
        span_id_hex: &str,
        wall_time_unix_ns: u64,
        monotonic_time_ns: u64,
    ) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::mark_span_coverage_hex(self, trace_id_hex, span_id_hex, wall_time_unix_ns, monotonic_time_ns)
    }
    fn flush_spans(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::flush_spans(self)
    }
    fn next_step_index(&self) -> u64 {
        NimTraceWriter::next_step_index(self)
    }
    fn to_raw_type(&self, kind: TypeKind, lang_type: &str) -> TypeRecord {
        NimTraceWriter::to_raw_type(self, kind, lang_type)
    }
    fn register_type(&mut self, kind: TypeKind, lang_type: &str) {
        NimTraceWriter::register_type(self, kind, lang_type)
    }
    fn register_raw_type(&mut self, typ: TypeRecord) {
        NimTraceWriter::register_raw_type(self, typ)
    }
    fn register_asm(&mut self, instructions: &[String]) {
        NimTraceWriter::register_asm(self, instructions)
    }
    fn register_variable_with_full_value(&mut self, name: &str, value: ValueRecord) {
        NimTraceWriter::register_variable_with_full_value(self, name, value)
    }
    fn register_variable_cbor(&mut self, name: &str, cbor: &[u8]) {
        NimTraceWriter::register_variable_cbor(self, name, cbor)
    }
    fn register_call_arg(&mut self, name: &str, cbor: &[u8]) {
        NimTraceWriter::register_call_arg(self, name, cbor)
    }
    fn register_return_cbor(&mut self, cbor: &[u8]) {
        NimTraceWriter::register_return_cbor(self, cbor)
    }
    fn register_variable_name(&mut self, variable_name: &str) {
        NimTraceWriter::register_variable_name(self, variable_name)
    }
    fn register_full_value(&mut self, variable_id: VariableId, value: ValueRecord) {
        NimTraceWriter::register_full_value(self, variable_id, value)
    }
    fn register_compound_value(&mut self, place: Place, value: ValueRecord) {
        NimTraceWriter::register_compound_value(self, place, value)
    }
    fn register_cell_value(&mut self, place: Place, value: ValueRecord) {
        NimTraceWriter::register_cell_value(self, place, value)
    }
    fn assign_compound_item(&mut self, place: Place, index: usize, item_place: Place) {
        NimTraceWriter::assign_compound_item(self, place, index, item_place)
    }
    fn assign_cell(&mut self, place: Place, new_value: ValueRecord) {
        NimTraceWriter::assign_cell(self, place, new_value)
    }
    fn register_variable(&mut self, variable_name: &str, place: Place) {
        NimTraceWriter::register_variable(self, variable_name, place)
    }
    fn drop_variable(&mut self, variable_name: &str) {
        NimTraceWriter::drop_variable(self, variable_name)
    }
    fn assign(&mut self, variable_name: &str, rvalue: RValue, pass_by: PassBy) {
        NimTraceWriter::assign(self, variable_name, rvalue, pass_by)
    }
    fn bind_variable(&mut self, variable_name: &str, place: Place) {
        NimTraceWriter::bind_variable(self, variable_name, place)
    }
    fn drop_variables(&mut self, variable_names: &[String]) {
        NimTraceWriter::drop_variables(self, variable_names)
    }
    fn simple_rvalue(&mut self, variable_name: &str) -> RValue {
        NimTraceWriter::simple_rvalue(self, variable_name)
    }
    fn compound_rvalue(&mut self, variable_dependencies: &[String]) -> RValue {
        NimTraceWriter::compound_rvalue(self, variable_dependencies)
    }
    fn drop_last_step(&mut self) {
        NimTraceWriter::drop_last_step(self)
    }
    fn add_event(&mut self, event: TraceLowLevelEvent) {
        NimTraceWriter::add_event(self, event)
    }
    fn append_events(&mut self, events: &mut Vec<TraceLowLevelEvent>) {
        NimTraceWriter::append_events(self, events)
    }
    fn events(&self) -> &[TraceLowLevelEvent] {
        NimTraceWriter::events(self)
    }
    fn add_filter_provenance(&mut self, path: &str, sha256: &[u8; 32]) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::add_filter_provenance(self, path, sha256)
    }
    fn record_empty_filter_provenance(&mut self) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::record_empty_filter_provenance(self)
    }
    fn write_meta_dat(&mut self, recorder_id: &str) -> Result<(), Box<dyn Error>> {
        NimTraceWriter::write_meta_dat(self, recorder_id)
    }
}

/// The CBOR of a place-model value, encoded as the pure-Rust writer's
/// `value_stream` encodes it.
fn place_model_cbor(value: &ValueRecord) -> Vec<u8> {
    cbor4ii::serde::to_vec(Vec::new(), value).expect("CBOR encode of a ValueRecord failed")
}

// ---------------------------------------------------------------------------
// MetaDatReader — read binary meta.dat blobs
// ---------------------------------------------------------------------------

/// Reader for binary meta.dat blobs produced by the Nim trace writer.
///
/// The underlying data is owned by the Nim heap and freed on [`Drop`].
pub struct MetaDatReader {
    handle: *mut std::ffi::c_void,
}

// Same rationale as NimTraceWriter — single-threaded Nim library, exclusive access.
unsafe impl Send for MetaDatReader {}

/// The `len` bytes at `ptr`, a field of a parsed `meta.dat` that the Nim
/// library owns, or no bytes when `ptr` is NULL.
///
/// The C ABI answers an empty field with NULL and a length of 0, and a slice
/// may not be built from NULL even when it is empty.
///
/// # Safety
///
/// A non-null `ptr` must point at `len` initialised bytes that stay valid and
/// unchanged for `'a`.
unsafe fn nim_bytes<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if ptr.is_null() {
        &[]
    } else {
        std::slice::from_raw_parts(ptr, len)
    }
}

impl MetaDatReader {
    /// Parse a binary meta.dat blob.
    ///
    /// The program, workdir, arguments and recorder_id are UTF-8
    /// (`internal-files.md` §"Metadata (meta.dat)"). A blob in which one of
    /// them is not is refused here, the error naming the field, so the
    /// getters below only ever decode bytes this check accepted.
    pub fn parse(data: &[u8]) -> Result<Self, Box<dyn Error>> {
        ensure_nim_initialized();
        let h = unsafe { ct_read_meta_dat(data.as_ptr(), data.len()) };
        if h.is_null() {
            return Err(last_error().into());
        }
        // Wrapped before the check, so a refusal drops the reader and its
        // `Drop` frees the Nim handle.
        let reader = MetaDatReader { handle: h };
        reader.check_strings_are_utf8()?;
        Ok(reader)
    }

    /// `Err` for the first string field, in `meta.dat` order, that is not
    /// UTF-8, worded as the pure-Rust decoder words it.
    fn check_strings_are_utf8(&self) -> Result<(), Box<dyn Error>> {
        std::str::from_utf8(self.program_bytes()).map_err(|e| format!("meta.dat: program not UTF-8: {e}"))?;
        for i in 0..self.args_count() {
            std::str::from_utf8(self.arg_bytes(i)).map_err(|e| format!("meta.dat: arg {i} not UTF-8: {e}"))?;
        }
        std::str::from_utf8(self.workdir_bytes()).map_err(|e| format!("meta.dat: workdir not UTF-8: {e}"))?;
        std::str::from_utf8(self.recorder_id_bytes()).map_err(|e| format!("meta.dat: recorder_id not UTF-8: {e}"))?;
        Ok(())
    }

    /// The traced program path.
    pub fn program(&self) -> &str {
        // `parse` refuses a blob whose program is not UTF-8, so this cannot fail.
        std::str::from_utf8(self.program_bytes()).expect("validated by MetaDatReader::parse")
    }

    /// The working directory at recording time.
    pub fn workdir(&self) -> &str {
        // `parse` refuses a blob whose workdir is not UTF-8, so this cannot fail.
        std::str::from_utf8(self.workdir_bytes()).expect("validated by MetaDatReader::parse")
    }

    /// Number of command-line arguments.
    pub fn args_count(&self) -> usize {
        unsafe { ct_meta_dat_args_count(self.handle) }
    }

    /// Get the command-line argument at `idx`, or `None` if out of range.
    ///
    /// An empty argument is `Some("")`: for an index in range the C ABI's
    /// NULL is an empty field, not a missing one.
    pub fn arg(&self, idx: usize) -> Option<&str> {
        if idx >= self.args_count() {
            return None;
        }
        // `parse` refuses a blob with an argument that is not UTF-8, so this
        // cannot fail.
        Some(std::str::from_utf8(self.arg_bytes(idx)).expect("validated by MetaDatReader::parse"))
    }

    /// The recorder identifier string.
    pub fn recorder_id(&self) -> &str {
        // `parse` refuses a blob whose recorder_id is not UTF-8, so this
        // cannot fail.
        std::str::from_utf8(self.recorder_id_bytes()).expect("validated by MetaDatReader::parse")
    }

    // The fields live in the parsed contents the handle owns, which only
    // `Drop` frees, so each borrow below is valid for as long as `&self`.

    fn program_bytes(&self) -> &[u8] {
        let mut len: usize = 0;
        unsafe {
            let ptr = ct_meta_dat_program(self.handle, &mut len);
            nim_bytes(ptr, len)
        }
    }

    fn workdir_bytes(&self) -> &[u8] {
        let mut len: usize = 0;
        unsafe {
            let ptr = ct_meta_dat_workdir(self.handle, &mut len);
            nim_bytes(ptr, len)
        }
    }

    /// The bytes of argument `idx`, which the caller has checked is in range.
    fn arg_bytes(&self, idx: usize) -> &[u8] {
        let mut len: usize = 0;
        unsafe {
            let ptr = ct_meta_dat_arg(self.handle, idx, &mut len);
            nim_bytes(ptr, len)
        }
    }

    fn recorder_id_bytes(&self) -> &[u8] {
        let mut len: usize = 0;
        unsafe {
            let ptr = ct_meta_dat_recorder_id(self.handle, &mut len);
            nim_bytes(ptr, len)
        }
    }
}

impl Drop for MetaDatReader {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ct_meta_dat_free(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

// ---------------------------------------------------------------------------
// NimTraceReaderHandle — safe wrapper for the Nim ct_reader_* FFI
// ---------------------------------------------------------------------------

/// What a container's `paths.dat` records about one file's size
/// (`internal-files.md` §"Interning Tables").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathTableKind {
    /// A bare record: no size (neither `meta.dat` bit 4 nor 14).
    Bare,
    /// A line count (bit 14).
    LineCount,
    /// A per-line table (bit 4, `line_count > 0`).
    Lines,
    /// The conventional table, 100000 lines of 1024 positions (bit 4,
    /// `line_count = 0`).
    Conventional,
}

/// Read-only handle for a `.ct` trace file, backed by the Nim `NewTraceReader`.
///
/// All complex data (steps, values, calls, IO events) is returned as JSON
/// strings. The caller is responsible for parsing them.
///
/// Every string the handle returns is UTF-8 (`internal-files.md` §"Metadata
/// (meta.dat)" and §"Interning Tables"); bytes that are not are reported as an
/// error, never replaced. The `meta.dat` program and workdir are read and
/// checked when the handle is opened and after each successful refresh, and
/// kept here, so [`program`](Self::program) and [`workdir`](Self::workdir)
/// cannot fail. A trace whose program or workdir is not UTF-8 is refused at
/// open.
pub struct NimTraceReaderHandle {
    handle: *mut std::ffi::c_void,
    /// The `meta.dat` program, as read when the handle was opened or last
    /// refreshed with a program and workdir that are UTF-8.
    program: String,
    /// The `meta.dat` workdir, as read alongside `program`.
    workdir: String,
}

impl std::fmt::Debug for NimTraceReaderHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NimTraceReaderHandle").field("handle", &self.handle).finish()
    }
}

// Single-threaded Nim library; exclusive &mut/& self gives safety.
unsafe impl Send for NimTraceReaderHandle {}

/// Helper: read a heap-allocated buffer from Nim into a Rust `String`, then free it.
///
/// A null pointer is the C ABI's failure signal and callers check it first;
/// here it is an error as well, not an empty string. An empty name is a
/// NON-null buffer of length 0, which still has to be freed. Freeing only
/// when `len > 0` leaked every empty name's buffer.
///
/// The names in the interning tables and the `meta.dat` strings are UTF-8
/// (`internal-files.md` §"Interning Tables" and §"Metadata (meta.dat)"), and
/// so is the JSON the reader builds from them. Bytes that are not UTF-8 are
/// an error, and the buffer is freed on that path as on every other.
fn read_nim_buffer(ptr: *mut u8, len: usize) -> Result<String, Box<dyn Error>> {
    if ptr.is_null() {
        return Err(last_error().into());
    }
    let text = if len == 0 {
        Ok(String::new())
    } else {
        std::str::from_utf8(unsafe { std::slice::from_raw_parts(ptr, len) }).map(str::to_owned)
    };
    unsafe { ct_free_buffer(ptr) };
    text.map_err(|e| format!("trace string is not UTF-8: {e}").into())
}

/// The scalar fields of one call record, in `calls.dat` order:
/// `(function_id, parent_key, entry_step, exit_step, depth, children_count)`.
///
/// Named because the tuple is returned across a public API and six positional
/// values are indistinguishable at the call site — `.3` says nothing about
/// whether it is the exit step or the depth.
pub type CallFields = (u64, i64, u64, u64, u32, u64);

/// Checked recorded entry fields: `(call_key, function_id, entry_step)`.
pub type RecordedEntryFields = (u64, u64, u64);

impl NimTraceReaderHandle {
    /// Open a `.ct` trace file for reading.
    ///
    /// A trace whose `meta.dat` program or workdir is not UTF-8 is refused,
    /// and the Nim reader closed.
    pub fn open(path: &str) -> Result<Self, Box<dyn Error>> {
        ensure_nim_initialized();
        let c_path = CString::new(path)?;
        let h = unsafe { ct_reader_open(c_path.as_ptr()) };
        if h.is_null() {
            Err(last_error().into())
        } else {
            Self::with_metadata(h)
        }
    }

    /// Open a CTFS image through the supplier's checked owned-byte parser.
    /// The supplier copies the bytes before returning; it never reopens a path.
    ///
    /// A trace whose `meta.dat` program or workdir is not UTF-8 is refused,
    /// and the Nim reader closed.
    pub fn from_bytes(data: &[u8]) -> Result<Self, Box<dyn Error>> {
        ensure_nim_initialized();
        let handle = unsafe { ct_reader_open_bytes(data.as_ptr().cast(), data.len()) };
        if handle.is_null() {
            Err(last_error().into())
        } else {
            Self::with_metadata(handle)
        }
    }

    /// Wrap the open Nim reader `handle`, reading its program and workdir.
    ///
    /// The wrapper is built first, so when either string is refused the
    /// error drops it and `Drop` closes `handle`.
    fn with_metadata(handle: *mut std::ffi::c_void) -> Result<Self, Box<dyn Error>> {
        let mut reader = Self {
            handle,
            program: String::new(),
            workdir: String::new(),
        };
        reader.reload_metadata()?;
        Ok(reader)
    }

    /// Read the image's `meta.dat` program and workdir into this handle.
    ///
    /// When either is not UTF-8 the error names it and neither kept value
    /// changes.
    fn reload_metadata(&mut self) -> Result<(), Box<dyn Error>> {
        let program = self.metadata_string(ct_reader_program, "program")?;
        let workdir = self.metadata_string(ct_reader_workdir, "workdir")?;
        self.program = program;
        self.workdir = workdir;
        Ok(())
    }

    /// One `meta.dat` string through `read` (`ct_reader_program` or
    /// `ct_reader_workdir`), which answers a buffer that is freed here, or
    /// NULL on failure.
    fn metadata_string(
        &self,
        read: unsafe extern "C" fn(*mut std::ffi::c_void, *mut usize) -> *mut u8,
        field: &str,
    ) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { read(self.handle, &mut len) };
        read_nim_buffer(ptr, len).map_err(|e| Box::<dyn Error>::from(format!("meta.dat: {field}: {e}")))
    }

    /// Replace the owned image only after the complete candidate parses.
    /// A rejected candidate leaves this handle's previous image intact.
    ///
    /// The candidate is opened as [`from_bytes`](Self::from_bytes) opens an
    /// image, which also checks that its `meta.dat` program and workdir are
    /// UTF-8, and replaces this handle's image only when that succeeds. A
    /// candidate refused for either reason leaves the handle's image,
    /// [`program`](Self::program) and [`workdir`](Self::workdir) as they were.
    pub fn refresh_from_bytes(&mut self, data: &[u8]) -> Result<(), Box<dyn Error>> {
        let mut candidate = Self::from_bytes(data)?;
        std::mem::swap(self, &mut candidate);
        Ok(())
    }

    /// Refresh this handle from a growing `.ct` file, preserving the opaque
    /// handle identity while making newly-committed CTFS FileEntry sizes visible.
    ///
    /// After a successful refresh the `meta.dat` program and workdir are read
    /// again. When either is not UTF-8 this returns `Err` naming it. The
    /// refresh cannot be undone at that point: the handle reads the refreshed
    /// file, and only [`program`](Self::program) and
    /// [`workdir`](Self::workdir) keep the values read before, so drop the
    /// handle after an `Err`, as after any other failed refresh.
    pub fn refresh(&mut self, path: &str) -> Result<(), Box<dyn Error>> {
        let c_path = CString::new(path)?;
        let rc = unsafe { ct_reader_refresh(self.handle, c_path.as_ptr()) };
        if rc != 0 {
            Err(last_error().into())
        } else {
            self.reload_metadata()
        }
    }

    // --- Counts ---

    /// The exec-record count, which the value, call and I/O event streams
    /// are indexed by.
    pub fn step_count(&self) -> u64 {
        unsafe { ct_reader_step_count(self.handle) }
    }

    /// The trace's step count: the number of step records, without the
    /// raise, catch, thread, column-only and source-reload records.
    pub fn logical_step_count(&self) -> u64 {
        unsafe { ct_reader_logical_step_count(self.handle) }
    }

    /// Return the entry identity checked against the supplier's owned image.
    pub fn recorded_entry(&self) -> Result<Option<RecordedEntryFields>, Box<dyn Error>> {
        let (mut key, mut function, mut step) = (0, 0, 0);
        match unsafe { ct_reader_recorded_entry(self.handle, &mut key, &mut function, &mut step) } {
            0 => Ok(None),
            1 => Ok(Some((key, function, step))),
            _ => Err(last_error().into()),
        }
    }

    pub fn call_count(&self) -> u64 {
        unsafe { ct_reader_call_count(self.handle) }
    }

    pub fn event_count(&self) -> u64 {
        unsafe { ct_reader_event_count(self.handle) }
    }

    pub fn path_count(&self) -> u64 {
        unsafe { ct_reader_path_count(self.handle) }
    }

    pub fn function_count(&self) -> u64 {
        unsafe { ct_reader_function_count(self.handle) }
    }

    pub fn type_count(&self) -> u64 {
        unsafe { ct_reader_type_count(self.handle) }
    }

    pub fn varname_count(&self) -> u64 {
        unsafe { ct_reader_varname_count(self.handle) }
    }

    // --- Interning lookups ---

    pub fn path(&self, id: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_path(self.handle, id, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    pub fn function(&self, id: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_function(self.handle, id, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    pub fn type_name(&self, id: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_type_name(self.handle, id, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    pub fn varname(&self, id: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_varname(self.handle, id, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    /// P1.3: return the addressable column count of `line_index0`
    /// (0-indexed — pass `lineno - 1` for the 1-based line number used
    /// by the spec's AbsoluteStep / DeltaStep cursor tracking) in the
    /// file with id `file_id`.
    ///
    /// Returns `None` when the trace is not column-aware, when
    /// `file_id` is out of range, when `line_index0` is past the file's
    /// known line table, or when the recorder did not surface a
    /// per-line table — matching the `Option[uint32]` contract on the
    /// underlying Nim `NewTraceReader.lineLength` API.
    pub fn line_length(&self, file_id: u64, line_index0: u32) -> Option<u32> {
        let mut value: u32 = 0;
        let rc = unsafe { ct_reader_line_length(self.handle, file_id, line_index0, &mut value) };
        if rc == 0 {
            Some(value)
        } else {
            None
        }
    }

    // --- Data access (JSON) ---

    /// Returns step event N as a JSON string.
    pub fn step_json(&self, n: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_step(self.handle, n, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    /// Returns variable values for step N as a JSON array string.
    pub fn values_json(&self, n: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_values(self.handle, n, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    /// Returns call record by key as a JSON string.
    pub fn call_json(&self, key: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_call(self.handle, key, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    /// Returns the innermost call record enclosing the given step as a JSON string.
    pub fn call_for_step_json(&self, step_id: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_call_for_step(self.handle, step_id, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    /// Returns IO event by index as a JSON string.
    pub fn event_json(&self, index: u64) -> Result<String, Box<dyn Error>> {
        let mut len: usize = 0;
        let ptr = unsafe { ct_reader_event(self.handle, index, &mut len) };
        if ptr.is_null() {
            return Err(last_error().into());
        }
        read_nim_buffer(ptr, len)
    }

    // --- Structured data access (no JSON) ---

    /// Resolve step N to (path_id, line).
    pub fn step_location(&self, n: u64) -> Result<(u64, u64), Box<dyn Error>> {
        let mut path_id: u64 = 0;
        let mut line: u64 = 0;
        let rc = unsafe { ct_reader_step_location(self.handle, n, &mut path_id, &mut line) };
        if rc != 0 {
            Err(last_error().into())
        } else {
            Ok((path_id, line))
        }
    }

    /// Resolve steps `[start_n, start_n + count)` to `(path_id, line)`.
    ///
    /// The output slices must be at least `count` entries long.  The Nim
    /// reader clamps the result to the remaining step count and returns the
    /// number of entries actually written.  Starting past the end of the trace
    /// is a successful zero-length read.
    pub fn step_locations(&self, start_n: u64, count: u64, path_ids: &mut [u64], lines: &mut [u64]) -> Result<u64, Box<dyn Error>> {
        let count_usize = usize::try_from(count).map_err(|_| "step_locations count does not fit usize")?;
        if path_ids.len() < count_usize || lines.len() < count_usize {
            return Err(format!(
                "step_locations buffers too small: count={count}, path_ids={}, lines={}",
                path_ids.len(),
                lines.len()
            )
            .into());
        }
        if count == 0 {
            return Ok(0);
        }

        let written = unsafe { ct_reader_step_locations(self.handle, start_n, count, path_ids.as_mut_ptr(), lines.as_mut_ptr()) };
        if written == u64::MAX {
            Err(last_error().into())
        } else {
            Ok(written)
        }
    }

    /// M1 — column-aware bulk step locations.
    ///
    /// Mirrors [`step_locations`] but also drains a `columns` buffer.
    /// On legacy line-only traces every column slot is `0`; the
    /// caller MUST treat `0` as "no column recorded" (the M1 spec
    /// keeps columns 1-indexed when present).
    ///
    /// [`step_locations`]: Self::step_locations
    pub fn step_locations_with_columns(
        &self,
        start_n: u64,
        count: u64,
        path_ids: &mut [u64],
        lines: &mut [u64],
        columns: &mut [u64],
    ) -> Result<u64, Box<dyn Error>> {
        let count_usize = usize::try_from(count).map_err(|_| "step_locations_with_columns count does not fit usize")?;
        if path_ids.len() < count_usize || lines.len() < count_usize || columns.len() < count_usize {
            return Err(format!(
                "step_locations_with_columns buffers too small: count={count}, \
                 path_ids={}, lines={}, columns={}",
                path_ids.len(),
                lines.len(),
                columns.len()
            )
            .into());
        }
        if count == 0 {
            return Ok(0);
        }

        let written = unsafe {
            ct_reader_step_locations_with_columns(
                self.handle,
                start_n,
                count,
                path_ids.as_mut_ptr(),
                lines.as_mut_ptr(),
                columns.as_mut_ptr(),
            )
        };
        if written == u64::MAX {
            Err(last_error().into())
        } else {
            Ok(written)
        }
    }

    /// M1 — true when the trace declared `has_column_aware_steps` in
    /// its `meta.dat`.  Used by the bulk-ingest path to decide
    /// whether to call `step_locations_with_columns` (which decodes
    /// column data) or the cheaper line-only variant.
    pub fn has_column_aware_steps(&self) -> bool {
        unsafe { ct_reader_has_column_aware_steps(self.handle) == 1 }
    }

    /// Drain raw `global_position_index` values for steps
    /// `[start_n, start_n + count)` into the caller-supplied buffer.
    ///
    /// Unlike [`step_locations`] / [`step_locations_with_columns`] the
    /// returned values carry no `(path_id, line)` interpretation — the
    /// caller is expected to feed them through the pure-Rust
    /// `codetracer_trace_reader::global_position_decoder::GlobalPositionDecoder`
    /// (or equivalent) using per-file line-length tables harvested via
    /// [`line_length_raw`] and [`line_count_raw`].
    ///
    /// [`step_locations`]: Self::step_locations
    /// [`step_locations_with_columns`]: Self::step_locations_with_columns
    /// [`line_length_raw`]: Self::line_length_raw
    /// [`line_count_raw`]: Self::line_count_raw
    pub fn step_global_line_indices(&self, start_n: u64, count: u64, out: &mut [u64]) -> Result<u64, Box<dyn Error>> {
        let count_usize = usize::try_from(count).map_err(|_| "step_global_line_indices count does not fit usize")?;
        if out.len() < count_usize {
            return Err(format!("step_global_line_indices buffer too small: count={count}, out={}", out.len()).into());
        }
        if count == 0 {
            return Ok(0);
        }
        let written = unsafe { ct_reader_step_global_line_indices(self.handle, start_n, count, out.as_mut_ptr()) };
        if written == u64::MAX {
            Err(last_error().into())
        } else {
            Ok(written)
        }
    }

    /// Ungated counterpart of [`line_length`] — returns the addressable
    /// column count for `(file_id, line_index0)` whenever paths.dat
    /// Layout A data is available, irrespective of the trace's
    /// `meta.hasColumnAwareSteps` bit.  See the Nim-side `lineLengthRaw`
    /// docstring for the recorder-side context this exists to recover
    /// from.
    ///
    /// [`line_length`]: Self::line_length
    pub fn line_length_raw(&self, file_id: u64, line_index0: u32) -> Option<u32> {
        let mut value: u32 = 0;
        let rc = unsafe { ct_reader_line_length_raw(self.handle, file_id, line_index0, &mut value) };
        if rc == 0 {
            Some(value)
        } else {
            None
        }
    }

    /// Number of lines in `file_id` per paths.dat Layout A — 100000 for the
    /// conventional table (see [`Self::path_table_kind`]).  Returns `0` when
    /// no per-line data is available for that file — the same legitimate
    /// "no data" sentinel [`line_length_raw`] uses.
    ///
    /// [`line_length_raw`]: Self::line_length_raw
    pub fn line_count_raw(&self, file_id: u64) -> u64 {
        unsafe { ct_reader_line_count_raw(self.handle, file_id) }
    }

    /// What `paths.dat` records about `file_id`'s size; `None` when there is
    /// no such path. A column-aware record of `line_count = 0` is
    /// [`PathTableKind::Conventional`], for which [`Self::line_count_raw`]
    /// answers 100000 and [`Self::line_length_raw`] 1024 per line, by the
    /// rule (`internal-files.md` §"`paths.dat` Layout A").
    pub fn path_table_kind(&self, file_id: u64) -> Option<PathTableKind> {
        match unsafe { ct_reader_path_table_kind(self.handle, file_id) } {
            0 => Some(PathTableKind::Bare),
            1 => Some(PathTableKind::LineCount),
            2 => Some(PathTableKind::Lines),
            3 => Some(PathTableKind::Conventional),
            _ => None,
        }
    }

    /// M-capability-flags — true when the trace's recorder
    /// advertised support for per-column breakpoints (meta.dat bit 6).
    /// GUI consumers gate the M6 Alt+click column-breakpoint affordance
    /// on this.  Returns `false` on a NULL handle or on traces that
    /// predate the capability bit (back-compat clean: legacy traces
    /// look like "no, doesn't support it").
    pub fn supports_column_breakpoints(&self) -> bool {
        unsafe { ct_reader_supports_column_breakpoints(self.handle) == 1 }
    }

    /// M-capability-flags — true when the trace's recorder
    /// advertised support for per-column step motions (meta.dat bit 7).
    /// GUI consumers gate sub-statement step-over / step-in /
    /// step-out on this.
    pub fn supports_column_motions(&self) -> bool {
        unsafe { ct_reader_supports_column_motions(self.handle) == 1 }
    }

    /// Number of variable values at step N.
    pub fn step_value_count(&self, n: u64) -> u64 {
        unsafe { ct_reader_step_value_count(self.handle, n) }
    }

    /// Get the variable value at (step N, value index).
    /// Returns (varname_id, type_id, cbor_data).
    pub fn step_value(&self, n: u64, value_idx: u64) -> Result<(u64, u64, Vec<u8>), Box<dyn Error>> {
        let mut varname_id: u64 = 0;
        let mut type_id: u64 = 0;
        let mut data_ptr: *mut u8 = std::ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe { ct_reader_step_value(self.handle, n, value_idx, &mut varname_id, &mut type_id, &mut data_ptr, &mut data_len) };
        if rc != 0 {
            return Err(last_error().into());
        }
        let data = if data_ptr.is_null() || data_len == 0 {
            Vec::new()
        } else {
            let v = unsafe { std::slice::from_raw_parts(data_ptr, data_len) }.to_vec();
            unsafe { ct_free_buffer(data_ptr) };
            v
        };
        Ok((varname_id, type_id, data))
    }

    /// Get the scalar fields of a call record.
    /// Returns (function_id, parent_key, entry_step, exit_step, depth, children_count).
    pub fn call_fields(&self, key: u64) -> Result<CallFields, Box<dyn Error>> {
        let mut function_id: u64 = 0;
        let mut parent_key: i64 = 0;
        let mut entry_step: u64 = 0;
        let mut exit_step: u64 = 0;
        let mut depth: u32 = 0;
        let mut children_count: u64 = 0;
        let rc = unsafe {
            ct_reader_call_fields(
                self.handle,
                key,
                &mut function_id,
                &mut parent_key,
                &mut entry_step,
                &mut exit_step,
                &mut depth,
                &mut children_count,
            )
        };
        if rc != 0 {
            Err(last_error().into())
        } else {
            Ok((function_id, parent_key, entry_step, exit_step, depth, children_count))
        }
    }

    /// Get the call_key of child at index within a call record.
    pub fn call_child(&self, key: u64, child_idx: u64) -> Result<u64, Box<dyn Error>> {
        let result = unsafe { ct_reader_call_child(self.handle, key, child_idx) };
        if result == u64::MAX {
            Err(last_error().into())
        } else {
            Ok(result)
        }
    }

    /// Number of arguments captured for the call at ``key``.
    pub fn call_arg_count(&self, key: u64) -> u64 {
        unsafe { ct_reader_call_arg_count(self.handle, key) }
    }

    /// Get the argument at ``arg_idx`` of call ``key`` as
    /// `(varname_id, cbor_value_bytes)`.  The CBOR bytes use the same
    /// `serde(tag = "kind")` layout as `step_value`.
    pub fn call_arg(&self, key: u64, arg_idx: u64) -> Result<(u64, Vec<u8>), Box<dyn Error>> {
        let mut varname_id: u64 = 0;
        let mut data_ptr: *mut u8 = std::ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe { ct_reader_call_arg(self.handle, key, arg_idx, &mut varname_id, &mut data_ptr, &mut data_len) };
        if rc != 0 {
            return Err(last_error().into());
        }
        let data = if data_ptr.is_null() || data_len == 0 {
            Vec::new()
        } else {
            let v = unsafe { std::slice::from_raw_parts(data_ptr, data_len) }.to_vec();
            unsafe { ct_free_buffer(data_ptr) };
            v
        };
        Ok((varname_id, data))
    }

    /// Get the fields of an IO event.
    /// Returns (kind, step_id, data); `kind` is the exact `EventLogKind` ordinal.
    pub fn event_fields(&self, index: u64) -> Result<(u8, u64, Vec<u8>), Box<dyn Error>> {
        let mut kind: u8 = 0;
        let mut step_id: u64 = 0;
        let mut data_ptr: *mut u8 = std::ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe { ct_reader_event_fields(self.handle, index, &mut kind, &mut step_id, &mut data_ptr, &mut data_len) };
        if rc != 0 {
            return Err(last_error().into());
        }
        let data = if data_ptr.is_null() || data_len == 0 {
            Vec::new()
        } else {
            let v = unsafe { std::slice::from_raw_parts(data_ptr, data_len) }.to_vec();
            unsafe { ct_free_buffer(data_ptr) };
            v
        };
        Ok((kind, step_id, data))
    }

    /// Get an IO event's `metadata` slot.
    ///
    /// The slot is opaque to the trace format, but it is where
    /// **correlation markers** are stored: a recorder that observes a
    /// value crossing a process boundary records the marker payload
    /// here. Reading it back is what lets the debugger pair the two
    /// sides of a boundary — without it a cross-process origin chain
    /// stops at the edge of the recording with nothing to explain why.
    ///
    /// An empty slot returns an empty vector rather than an error;
    /// most events legitimately carry no metadata.
    pub fn event_metadata(&self, index: u64) -> Result<Vec<u8>, Box<dyn Error>> {
        let mut data_ptr: *mut u8 = std::ptr::null_mut();
        let mut data_len: usize = 0;
        let rc = unsafe { ct_reader_event_metadata(self.handle, index, &mut data_ptr, &mut data_len) };
        if rc != 0 {
            return Err(last_error().into());
        }
        if data_ptr.is_null() || data_len == 0 {
            return Ok(Vec::new());
        }
        let v = unsafe { std::slice::from_raw_parts(data_ptr, data_len) }.to_vec();
        unsafe { ct_free_buffer(data_ptr) };
        Ok(v)
    }

    // --- Metadata ---

    /// Get the program name from trace metadata.
    ///
    /// Read and checked to be UTF-8 when the handle was opened, and again on
    /// each successful refresh; a refresh whose program or workdir is not
    /// UTF-8 returns `Err` and leaves this value as it was.
    pub fn program(&self) -> String {
        self.program.clone()
    }

    /// Get the working directory from trace metadata.
    ///
    /// Read and checked alongside [`program`](Self::program), with the same
    /// behaviour on refresh.
    pub fn workdir(&self) -> String {
        self.workdir.clone()
    }
}

impl Drop for NimTraceReaderHandle {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { ct_reader_close(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

// ---------------------------------------------------------------------------
// Public factory function — drop-in replacement for codetracer_trace_writer
// ---------------------------------------------------------------------------

/// Create a trace writer for the requested format.
///
/// This is a drop-in replacement for `codetracer_trace_writer::create_trace_writer`
/// and preserves that crate's format → writer mapping:
///
/// * `Json` / `BinaryV0` → the in-memory [`non_streaming_trace_writer::NonStreamingTraceWriter`],
///   which buffers events (inspectable via `events()`) and serialises them to
///   disk on `finish_writing_trace_events` / `close`.
/// * `Binary` / `Ctfs` → the streaming Nim-backed [`NimTraceWriter`], which
///   writes a modern seekable-Zstd `.ct` CTFS container.
///
/// The Nim backend's single-stream legacy path is only safe once
/// `begin_writing_trace_events` has been called; routing the non-streaming
/// formats to the in-memory writer keeps `Json` usable both for on-disk
/// output and for recorder unit tests that inspect buffered events without
/// opening a container — matching the historical `codetracer_trace_writer`
/// contract these consumers were written against.
pub fn create_trace_writer(program: &str, args: &[String], format: TraceEventsFileFormat) -> Box<dyn TraceWriter> {
    match format {
        TraceEventsFileFormat::Json | TraceEventsFileFormat::BinaryV0 => {
            let mut writer = non_streaming_trace_writer::NonStreamingTraceWriter::new(program, args);
            writer.set_format(format);
            Box::new(writer)
        }
        TraceEventsFileFormat::Binary | TraceEventsFileFormat::Ctfs => Box::new(NimTraceWriter::new(program, args, format)),
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Convert a `ValueRecord` to a raw string representation + TypeKind.
///
/// IT NO LONGER RETURNS A TYPE NAME, and it never needed to. Every arm used to
/// build `format!("type_{}", type_id.0)` — twelve synthesised names — and the
/// one caller discarded all of them (`let (repr, _kind, _type_name) = ...`).
/// They were dead the whole time, which is worth saying plainly: the invention
/// that interned a type the recorder never declared was reachable from exactly
/// two places, and this was not one of them.
fn value_record_to_raw(value: &ValueRecord) -> (String, TypeKind) {
    match value {
        ValueRecord::Int { i, .. } => (i.to_string(), TypeKind::Int),
        ValueRecord::Float { f, .. } => (f.to_string(), TypeKind::Float),
        ValueRecord::Bool { b, .. } => (b.to_string(), TypeKind::Bool),
        ValueRecord::String { text, .. } => (text.clone(), TypeKind::String),
        ValueRecord::Raw { r, .. } => (r.clone(), TypeKind::Raw),
        ValueRecord::Error { msg, .. } => (msg.clone(), TypeKind::Error),
        ValueRecord::None { .. } => ("None".to_string(), TypeKind::None),
        ValueRecord::Char { c, .. } => (c.to_string(), TypeKind::Char),
        ValueRecord::Sequence { .. } => ("[...]".to_string(), TypeKind::Seq),
        ValueRecord::Tuple { .. } => ("(...)".to_string(), TypeKind::Tuple),
        ValueRecord::Struct { .. } => ("{...}".to_string(), TypeKind::Struct),
        ValueRecord::Variant { discriminator, .. } => (discriminator.clone(), TypeKind::Variant),
        ValueRecord::Reference { address, .. } => (format!("0x{:x}", address), TypeKind::Pointer),
        ValueRecord::Cell { place } => (format!("place_{}", place.0), TypeKind::Raw),
        ValueRecord::BigInt { negative, .. } => {
            let sign = if *negative { "-" } else { "" };
            (format!("{}(bigint)", sign), TypeKind::Int)
        }
    }
}

// ---------------------------------------------------------------------------
// CBOR -> ValueRecord decoding
// ---------------------------------------------------------------------------

/// Decode the CBOR payload produced by `StreamingValueEncoder` (and the Nim
/// `streaming_value_encoder`) back into a typed [`ValueRecord`].
///
/// The streaming encoder emits one CBOR map per value, internally tagged with
/// a `"kind"` field — byte-identical to the serde representation of
/// `ValueRecord`. The in-memory [`non_streaming_trace_writer::NonStreamingTraceWriter`]
/// uses this so `register_variable_cbor` / `register_return_cbor` buffer the
/// real typed value rather than a lossy hex-`Raw` placeholder, which lets
/// recorder unit tests inspect the captured values faithfully.
///
/// Returns a `ValueRecord::Raw` carrying a hex dump of the bytes if the
/// payload cannot be decoded — this never silently loses data, it just
/// degrades to the legacy placeholder behaviour for genuinely opaque blobs.
pub fn decode_cbor_value_record(cbor: &[u8]) -> ValueRecord {
    match ciborium::de::from_reader::<ciborium::value::Value, _>(cbor) {
        Ok(value) => cbor_value_to_record(&value).unwrap_or_else(|| hex_raw(cbor)),
        Err(_) => hex_raw(cbor),
    }
}

fn hex_raw(cbor: &[u8]) -> ValueRecord {
    let hex = cbor.iter().map(|b| format!("{b:02x}")).collect::<String>();
    ValueRecord::Raw { r: hex, type_id: TypeId(0) }
}

fn cbor_value_to_record(value: &ciborium::value::Value) -> Option<ValueRecord> {
    use ciborium::value::Value as V;

    // A ValueRef (CBOR tag 256 + uint) — encoded by `StreamingValueEncoder::write_ref`.
    // The non-streaming writer has no compound-value table, so surface it as a
    // descriptive Raw rather than dropping it.
    if let V::Tag(256, inner) = value {
        let id = inner.as_integer().map(i128::from);
        return Some(ValueRecord::Raw {
            r: format!("<ref {}>", id.unwrap_or_default()),
            type_id: TypeId(0),
        });
    }

    let map = match value {
        V::Map(entries) => entries,
        _ => return None,
    };

    let get = |key: &str| -> Option<&V> {
        map.iter().find_map(|(k, v)| match k {
            V::Text(t) if t == key => Some(v),
            _ => None,
        })
    };
    let as_u64 = |v: &V| -> Option<u64> { v.as_integer().and_then(|i| u64::try_from(i).ok()) };
    let as_i64 = |v: &V| -> Option<i64> { v.as_integer().and_then(|i| i64::try_from(i).ok()) };
    let as_str = |v: &V| -> Option<String> { v.as_text().map(|s| s.to_string()) };
    let type_id = |default: u64| -> TypeId { TypeId(get("type_id").and_then(as_u64).unwrap_or(default) as usize) };

    let kind = get("kind").and_then(|v| v.as_text())?.to_string();
    let record = match kind.as_str() {
        "Int" => ValueRecord::Int {
            i: get("i").and_then(as_i64)?,
            type_id: type_id(0),
        },
        "Float" => ValueRecord::Float {
            f: get("f").and_then(|v| v.as_float())?,
            type_id: type_id(0),
        },
        "Bool" => ValueRecord::Bool {
            b: get("b").and_then(|v| v.as_bool())?,
            type_id: type_id(0),
        },
        "String" => ValueRecord::String {
            text: get("text").and_then(as_str)?,
            type_id: type_id(0),
        },
        "Raw" => ValueRecord::Raw {
            r: get("r").and_then(as_str)?,
            type_id: type_id(0),
        },
        "Error" => ValueRecord::Error {
            msg: get("msg").and_then(as_str)?,
            type_id: type_id(0),
        },
        "None" => ValueRecord::None { type_id: type_id(0) },
        "Char" => {
            let text = get("c").and_then(as_str)?;
            ValueRecord::Char {
                c: text.chars().next()?,
                type_id: type_id(0),
            }
        }
        "Sequence" => ValueRecord::Sequence {
            elements: decode_cbor_elements(get("elements")?)?,
            is_slice: get("is_slice").and_then(|v| v.as_bool()).unwrap_or(false),
            type_id: type_id(0),
        },
        "Tuple" => ValueRecord::Tuple {
            elements: decode_cbor_elements(get("elements")?)?,
            type_id: type_id(0),
        },
        "Struct" => ValueRecord::Struct {
            field_values: decode_cbor_elements(get("field_values")?)?,
            type_id: type_id(0),
        },
        "Variant" => ValueRecord::Variant {
            discriminator: get("discriminator").and_then(as_str)?,
            contents: Box::new(cbor_value_to_record(get("contents")?)?),
            type_id: type_id(0),
        },
        "Reference" => ValueRecord::Reference {
            dereferenced: Box::new(cbor_value_to_record(get("dereferenced")?)?),
            address: get("address").and_then(as_u64).unwrap_or(0),
            mutable: get("mutable").and_then(|v| v.as_bool()).unwrap_or(false),
            type_id: type_id(0),
        },
        "BigInt" => ValueRecord::BigInt {
            b: get("b").and_then(|v| v.as_bytes().map(|b| b.to_vec()))?,
            negative: get("negative").and_then(|v| v.as_bool()).unwrap_or(false),
            type_id: type_id(0),
        },
        "Enum" => {
            // The streaming encoder can emit an Enum leaf; `ValueRecord` has no
            // Enum variant, so represent it as a Raw "name" — faithful enough
            // for the in-memory test double.
            ValueRecord::Raw {
                r: get("name").and_then(as_str).unwrap_or_default(),
                type_id: type_id(0),
            }
        }
        _ => return None,
    };
    Some(record)
}

fn decode_cbor_elements(value: &ciborium::value::Value) -> Option<Vec<ValueRecord>> {
    let arr = value.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(cbor_value_to_record(item)?);
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// NonStreamingTraceWriter — in-memory test double
// ---------------------------------------------------------------------------

/// A simple in-memory trace writer for use in unit tests.
///
/// This is a drop-in replacement for `codetracer_trace_writer::non_streaming_trace_writer::NonStreamingTraceWriter`.
/// It buffers all events in memory and exposes them via the public `events` field.
pub mod non_streaming_trace_writer {
    use super::*;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};

    /// In-memory trace writer that records events for inspection in tests.
    pub struct NonStreamingTraceWriter {
        /// Accumulated trace events — inspect this in tests.
        pub events: Vec<TraceLowLevelEvent>,

        format: TraceEventsFileFormat,
        paths: HashMap<PathBuf, PathId>,
        functions: HashMap<String, FunctionId>,
        types: HashMap<String, TypeId>,
        variables: HashMap<String, VariableId>,
        next_function_id: usize,
        next_type_id: usize,
        next_variable_id: usize,
        next_path_id: usize,
        workdir: PathBuf,
        /// Output path captured by `begin_writing_trace_events`. The buffered
        /// events are serialised here by `finish_writing_trace_events` /
        /// `close` so this writer is a faithful drop-in for the legacy
        /// `codetracer_trace_writer::NonStreamingTraceWriter` (which the
        /// `Json` trace format relies on for on-disk output).
        trace_events_path: Option<PathBuf>,
    }

    impl NonStreamingTraceWriter {
        /// Create a new in-memory writer for the given program.
        pub fn new(program: &str, _args: &[String]) -> Self {
            let _ = program;
            NonStreamingTraceWriter {
                events: Vec::new(),
                format: TraceEventsFileFormat::Binary,
                paths: HashMap::new(),
                functions: HashMap::new(),
                types: HashMap::new(),
                variables: HashMap::new(),
                next_function_id: 0,
                next_type_id: 0,
                next_variable_id: 0,
                next_path_id: 0,
                workdir: PathBuf::new(),
                trace_events_path: None,
            }
        }

        pub fn set_format(&mut self, format: TraceEventsFileFormat) {
            self.format = format;
        }

        /// Serialise the buffered events to `trace_events_path`.
        /// Called from `finish_writing_trace_events` and `close`; idempotent.
        ///
        /// Only the `Json` format produces an on-disk artifact here — that is
        /// the format the recorder uses for human-readable traces and that
        /// the legacy `codetracer_trace_writer::NonStreamingTraceWriter`
        /// emitted as JSON. `BinaryV0` keeps its events buffered in memory
        /// (inspectable via `events()`); it has no JSON-on-disk contract.
        fn flush_events_to_disk(&self) -> Result<(), Box<dyn Error>> {
            if self.format != TraceEventsFileFormat::Json {
                return Ok(());
            }
            if let Some(path) = &self.trace_events_path {
                let json = serde_json::to_string(&self.events)?;
                std::fs::write(path, json)?;
            }
            Ok(())
        }
    }

    #[allow(unused_variables)]
    impl TraceWriter for NonStreamingTraceWriter {
        fn begin_writing_trace_metadata(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
            Ok(())
        }
        fn finish_writing_trace_metadata(&mut self) -> Result<(), Box<dyn Error>> {
            Ok(())
        }
        fn begin_writing_trace_events(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
            self.trace_events_path = Some(path.to_path_buf());
            Ok(())
        }
        fn finish_writing_trace_events(&mut self) -> Result<(), Box<dyn Error>> {
            self.flush_events_to_disk()
        }
        fn begin_writing_trace_paths(&mut self, path: &Path) -> Result<(), Box<dyn Error>> {
            Ok(())
        }
        fn finish_writing_trace_paths(&mut self) -> Result<(), Box<dyn Error>> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), Box<dyn Error>> {
            // Ensure events reach disk even if `finish_writing_trace_events`
            // was not called explicitly (mirrors the legacy writer contract).
            self.flush_events_to_disk()
        }
        fn set_workdir(&mut self, workdir: &Path) {
            self.workdir = workdir.to_path_buf();
        }
        fn start(&mut self, path: &Path, line: Line) {
            // Mirrors AbstractTraceWriter::start — registers the toplevel function and calls it.
            let function_id = self.ensure_function_id("<toplevel>", path, line);
            self.register_call(function_id, vec![]);
            self.ensure_type_id(TypeKind::None, "None");
        }
        fn ensure_path_id(&mut self, path: &Path) -> PathId {
            if let Some(&id) = self.paths.get(path) {
                return id;
            }
            let id = PathId(self.next_path_id);
            self.next_path_id += 1;
            self.paths.insert(path.to_path_buf(), id);
            self.events.push(TraceLowLevelEvent::Path(path.to_path_buf()));
            id
        }
        fn ensure_function_id(&mut self, function_name: &str, path: &Path, line: Line) -> FunctionId {
            if let Some(&id) = self.functions.get(function_name) {
                return id;
            }
            let id = FunctionId(self.next_function_id);
            self.next_function_id += 1;
            self.functions.insert(function_name.to_string(), id);
            // register_function adds Path event + Function event
            let path_id = self.ensure_path_id(path);
            self.events.push(TraceLowLevelEvent::Function(FunctionRecord {
                name: function_name.to_string(),
                path_id,
                line,
            }));
            id
        }
        fn ensure_type_id(&mut self, kind: TypeKind, lang_type: &str) -> TypeId {
            let key = format!("{:?}:{}", kind, lang_type);
            if let Some(&id) = self.types.get(&key) {
                return id;
            }
            let id = TypeId(self.next_type_id);
            self.next_type_id += 1;
            self.types.insert(key, id);
            id
        }
        fn ensure_raw_type_id(&mut self, typ: TypeRecord) -> TypeId {
            self.ensure_type_id(typ.kind, &typ.lang_type)
        }
        fn ensure_variable_id(&mut self, variable_name: &str) -> VariableId {
            if let Some(&id) = self.variables.get(variable_name) {
                return id;
            }
            let id = VariableId(self.next_variable_id);
            self.next_variable_id += 1;
            self.variables.insert(variable_name.to_string(), id);
            // Emit a `VariableName` event the first time an id is minted, so
            // the buffered event stream stays self-describing: a `Value` /
            // `Call` arg referencing `VariableId(n)` is always preceded by
            // the `VariableName` at index `n`. Mirrors the legacy
            // `codetracer_trace_writer::AbstractTraceWriter::ensure_variable_id`.
            self.events.push(TraceLowLevelEvent::VariableName(variable_name.to_string()));
            id
        }
        fn register_path(&mut self, path: &Path) {
            self.events.push(TraceLowLevelEvent::Path(path.to_path_buf()));
        }
        fn register_function(&mut self, name: &str, path: &Path, line: Line) {
            self.ensure_function_id(name, path, line);
        }
        fn register_step(&mut self, path: &Path, line: Line) {
            let path_id = self.ensure_path_id(path);
            self.events.push(TraceLowLevelEvent::Step(StepRecord { path_id, line }));
        }
        fn register_step_with_column(&mut self, path: &Path, line: Line, _column: Option<Line>) {
            // Column dropped per the legacy crate's surface contract — see
            // the comment on AbstractTraceWriter::register_step_with_column.
            let path_id = self.ensure_path_id(path);
            self.events.push(TraceLowLevelEvent::Step(StepRecord { path_id, line }));
        }
        fn register_call(&mut self, function_id: FunctionId, args: Vec<FullValueRecord>) {
            self.events.push(TraceLowLevelEvent::Call(CallRecord { function_id, args }));
        }
        fn arg(&mut self, name: &str, value: ValueRecord) -> FullValueRecord {
            let variable_id = self.ensure_variable_id(name);
            FullValueRecord { variable_id, value }
        }
        fn register_return(&mut self, return_value: ValueRecord) {
            self.events.push(TraceLowLevelEvent::Return(ReturnRecord { return_value }));
        }
        fn register_special_event(&mut self, kind: EventLogKind, metadata: &str, content: &str) {
            self.events.push(TraceLowLevelEvent::Event(RecordEvent {
                kind,
                metadata: metadata.to_string(),
                content: content.to_string(),
            }));
        }
        fn to_raw_type(&self, kind: TypeKind, lang_type: &str) -> TypeRecord {
            TypeRecord {
                kind,
                lang_type: lang_type.to_string(),
                specific_info: TypeSpecificInfo::None,
            }
        }
        fn register_type(&mut self, kind: TypeKind, lang_type: &str) {
            self.ensure_type_id(kind, lang_type);
        }
        fn register_raw_type(&mut self, typ: TypeRecord) {
            self.ensure_type_id(typ.kind, &typ.lang_type);
        }
        fn register_asm(&mut self, instructions: &[String]) {}
        fn register_variable_with_full_value(&mut self, name: &str, value: ValueRecord) {
            let variable_id = self.ensure_variable_id(name);
            self.events.push(TraceLowLevelEvent::Value(FullValueRecord { variable_id, value }));
        }
        fn register_variable_cbor(&mut self, name: &str, cbor: &[u8]) {
            // Decode the streaming-encoder CBOR back into the typed
            // `ValueRecord` it represents so buffered events carry real
            // values (recorder unit tests inspect `events()`).
            let value = super::decode_cbor_value_record(cbor);
            let variable_id = self.ensure_variable_id(name);
            self.events.push(TraceLowLevelEvent::Value(FullValueRecord { variable_id, value }));
        }
        fn register_return_cbor(&mut self, cbor: &[u8]) {
            // Decode the streaming-encoder CBOR back into the typed
            // `ValueRecord` it represents (see `register_variable_cbor`).
            let return_value = super::decode_cbor_value_record(cbor);
            self.events.push(TraceLowLevelEvent::Return(ReturnRecord { return_value }));
        }
        fn register_variable_name(&mut self, variable_name: &str) {
            self.ensure_variable_id(variable_name);
        }
        fn register_full_value(&mut self, variable_id: VariableId, value: ValueRecord) {
            self.events.push(TraceLowLevelEvent::Value(FullValueRecord { variable_id, value }));
        }
        fn register_compound_value(&mut self, place: Place, value: ValueRecord) {}
        fn register_cell_value(&mut self, place: Place, value: ValueRecord) {}
        fn assign_compound_item(&mut self, place: Place, index: usize, item_place: Place) {}
        fn assign_cell(&mut self, place: Place, new_value: ValueRecord) {}
        fn register_variable(&mut self, variable_name: &str, place: Place) {}
        fn drop_variable(&mut self, variable_name: &str) {}
        fn assign(&mut self, variable_name: &str, rvalue: RValue, pass_by: PassBy) {}
        fn bind_variable(&mut self, variable_name: &str, place: Place) {}
        fn drop_variables(&mut self, variable_names: &[String]) {}
        fn simple_rvalue(&mut self, variable_name: &str) -> RValue {
            RValue::Simple(VariableId(0))
        }
        fn compound_rvalue(&mut self, variable_dependencies: &[String]) -> RValue {
            RValue::Compound(vec![])
        }
        fn drop_last_step(&mut self) {
            if let Some(pos) = self.events.iter().rposition(|e| matches!(e, TraceLowLevelEvent::Step(_))) {
                self.events.remove(pos);
            }
        }
        fn add_event(&mut self, event: TraceLowLevelEvent) {
            self.events.push(event);
        }
        fn append_events(&mut self, events: &mut Vec<TraceLowLevelEvent>) {
            self.events.append(events);
        }
        fn events(&self) -> &[TraceLowLevelEvent] {
            &self.events
        }
    }
}
