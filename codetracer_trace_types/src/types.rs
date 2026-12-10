//! Serializable record types for the trace format used by CodeTracer.
//!
//! All structures derive [`serde::Serialize`] and [`serde::Deserialize`].

use std::cmp::Ord;
use std::ops;
use std::path::PathBuf;

use crate::base64;
use num_derive::FromPrimitive;
use schemars::JsonSchema_repr;
use serde::{Deserialize, Serialize};
use serde_repr::*;

/// How a `ValueRecord::Float`'s value is represented, per output format.
///
/// A float is written as a NATIVE number in binary formats and as a DECIMAL
/// STRING in human-readable ones, because the two have different capabilities
/// and only one of them is short of what a float needs:
///
/// * JSON cannot express infinities or NaN at all — `trace.json` fixtures pin
///   `"inf"`, `"+inf"`, `"-inf"` and `"nan"` — so the value goes through
///   `Display`/`FromStr`, which round-trips all four.
/// * CBOR encodes IEEE-754 directly, including the non-finites, so a string
///   there would be a text format's limitation imported into a binary one for
///   no gain. It also made `Float` the only variant not written natively:
///   `Int` and `Bool` already go out as a CBOR integer and a CBOR bool.
///
/// The split is made by `serde`'s own `is_human_readable`, which JSON reports
/// as true and `cbor4ii` as false — not by inspecting the value or guessing
/// from the bytes. A decoder that accepted EITHER form would be unable to say
/// which the producer meant, which is the ambiguity this format keeps paying
/// for elsewhere.
mod float_repr {
    use serde::{Deserializer, Serializer, de::Error as _};

    /// Write the value the way the target format represents a float best.
    ///
    /// `is_human_readable` is reliable HERE: every serializer in use reports
    /// it correctly (`serde_json` true, `cbor4ii` and `ciborium` false), and
    /// it is consulted on the top-level serializer before any field is
    /// reached.
    pub fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.collect_str(value)
        } else {
            serializer.serialize_f64(*value)
        }
    }

    /// Accept whichever of the two forms the data actually carries.
    ///
    /// The read side CANNOT mirror the write side's `is_human_readable` test.
    /// Measured: `cbor4ii` serializes a `ValueRecord::Float` to
    /// `FB 40 04 …` — a native float64, so its SERIALIZER reports
    /// non-human-readable — and then fails to read its own output back with
    /// *"invalid type: floating point `2.5`, expected a string"*, because the
    /// deserializer handed to a struct FIELD does not carry the flag and falls
    /// back to serde's default of `true`. A field-level `is_human_readable`
    /// test is therefore not a test of the format at all.
    ///
    /// This is NOT the "accept either and guess" pattern that the
    /// `events.log`-absence discriminator was. There, two encodings meant
    /// different things and the container could not say which; here both
    /// encodings denote the SAME real number, so there is nothing to guess and
    /// no way to be wrong about intent. What is accepted is a data model —
    /// "a number, or text naming one" — not a format inferred from a payload's
    /// shape.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        struct FloatVisitor;

        impl serde::de::Visitor<'_> for FloatVisitor {
            type Value = f64;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a float, or a decimal string such as \"2.5\", \"inf\" or \"nan\"")
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<f64, E> {
                Ok(v)
            }

            fn visit_f32<E: serde::de::Error>(self, v: f32) -> Result<f64, E> {
                Ok(f64::from(v))
            }

            // An integral CBOR encoding of a whole-numbered float is still
            // that float; refusing it would make `1.0` unreadable depending on
            // how the producer chose to encode it.
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<f64, E> {
                Ok(v as f64)
            }

            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<f64, E> {
                Ok(v as f64)
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<f64, E> {
                v.parse::<f64>()
                    .map_err(|e| E::custom(format!("a Float's `f` is not a decimal: {v:?}: {e}")))
            }
        }

        deserializer.deserialize_any(FloatVisitor).map_err(D::Error::custom)
    }
}

// currently, we do assume that we record the whole program
// so, we try to include minimal amount of data,
// as we can reconstruct some things like depth, id-s etc
// afterwards in postprocessing
// this assumption can change in the future

pub const NONE_TYPE_ID: TypeId = TypeId(0);
pub const NONE_VALUE: ValueRecord = ValueRecord::None { type_id: NONE_TYPE_ID };

pub const TOP_LEVEL_FUNCTION_ID: FunctionId = FunctionId(0);

/// Low level building blocks that make up a recorded trace.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum TraceLowLevelEvent {
    Step(StepRecord),
    Path(PathBuf),            // should be always generated before usage, so we can stop stream at random n
    VariableName(String),     // interning new name for variables
    Variable(String),         // interning new name for variables: backward compat
    Type(TypeRecord),         // should be always generated before Value referencing it
    Value(FullValueRecord),   // full values: simpler case working even without modification support
    Function(FunctionRecord), // should be always generated before CallRecord referencing it
    Call(CallRecord),
    Return(ReturnRecord),
    Event(RecordEvent),
    Asm(Vec<String>),

    // events useful for history
    BindVariable(BindVariableRecord), // bind a variable to a certain place
    Assignment(AssignmentRecord),     // assigning or passing by params
    DropVariables(Vec<VariableId>),   // dropping variables e.g. in the end of scope/heap lifetime

    // experimental modification value tracking events
    // probably will be reworked or replaced by the newer
    // history events with some additions
    // for now here for backward compatibility/experiments
    CompoundValue(CompoundValueRecord),
    CellValue(CellValueRecord),
    AssignCompoundItem(AssignCompoundItemRecord),
    AssignCell(AssignCellRecord),
    VariableCell(VariableCellRecord),
    DropVariable(VariableId),

    ThreadStart(ThreadId),
    ThreadExit(ThreadId),
    ThreadSwitch(ThreadId),

    // normal event, workaround for cases when we need to drop
    // a step event, but the trace needs to be append-only
    DropLastStep,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindVariableRecord {
    pub variable_id: VariableId,
    pub place: Place,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub enum PassBy {
    #[default]
    Value,
    Reference,
    // TODO: languages with more special ways of passing
}

// used for all kinds of by value/by ref assignment/passing
//   * assignments
//   * arg(parameter) passing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssignmentRecord {
    pub to: VariableId,
    pub pass_by: PassBy,
    pub from: RValue,
}

/// Right-hand side of an Assignment event.
///
/// This is the source description of an assignment captured by the recorder.
/// Newer recorders (M14+) emit more specific variants so the db-backend
/// classifier can build origin chains without re-deriving the AST shape from
/// source text.
///
/// Back-compat: when decoding traces produced by older recorders, only
/// `Simple` and `Compound` will appear; the additional variants are opt-in for
/// recorders that have been upgraded to the M14 vocabulary. Decoders that see
/// an unknown variant MUST fall back to `Compound(vec![])` (no dependencies)
/// per the M14 reader-side compatibility rule.
///
/// # Serialization
///
/// The `#[serde(tag = "kind", content = "data")]` representation is the
/// "adjacently tagged" form (see serde docs). It works uniformly for tuple
/// (newtype) and struct variants — unlike the internally-tagged form which
/// `cbor4ii` rejects when a tuple variant carries an integer payload. Every
/// active encoder (JSON, CBOR via cbor4ii, the hand-rolled split-binary CBOR
/// path on the Nim side) supports this representation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "data")]
pub enum RValue {
    /// A copy from a single variable.
    Simple(VariableId),
    /// A value composed from multiple variable dependencies (e.g. tuple
    /// construction, arithmetic combining several locals).
    Compound(Vec<VariableId>),
    /// A literal expression (the RHS was a constant in the source: `42`,
    /// `"hello"`, `true`). The literal's printed form is carried in the
    /// associated value of the Assignment — this variant has no payload here
    /// because the value is captured by the subsequent `Value` event for the
    /// assigned variable.
    Literal,
    /// A field-access RHS: `target = receiver.field`.
    FieldAccess { receiver: VariableId, field: String },
    /// An index-access RHS with a static integer index: `target = receiver[index]`.
    /// (For dynamic-index access, recorders should use `Compound([receiver, index_var])`.)
    IndexAccess { receiver: VariableId, index: i64 },
    /// The RHS is the return value of a previously recorded call. The
    /// `call_key` references the `CallRecord` whose return value flowed into
    /// the assigned variable.
    FunctionReturn { call_key: CallKey },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompoundValueRecord {
    pub place: Place,
    pub value: ValueRecord,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CellValueRecord {
    pub place: Place,
    pub value: ValueRecord,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct AssignCompoundItemRecord {
    pub place: Place,
    pub index: usize,
    pub item_place: Place,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssignCellRecord {
    pub place: Place,
    pub new_value: ValueRecord,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VariableCellRecord {
    pub variable_id: VariableId,
    pub place: Place,
}

// opaque(?) id:
//   can be anything, depending on the lang
//   and its implementation
//   usually we expects it's
//     * some kind of pointer/address
//     * some kind of internal index(interpreter or stack)
//     * some other kind of id which somehow
//       uniquely represents the "place" of this variable
//  it's useful to let us track things on the more direct value
//    level/things like aliasing/mutable variables in different frames
//    history of mutations to a value etc
#[derive(Hash, Debug, Default, Copy, Clone, Serialize, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
pub struct Place(pub i64);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FullValueRecord {
    pub variable_id: VariableId,
    pub value: ValueRecord,
}

/// Per-trace metadata stamped into `meta.dat` (or, for the legacy JSON
/// fallback path, into `meta.json`).
///
/// `recording_id` is the canonical UUIDv7 (RFC 9562) identity of the
/// recording, generated at record start by the recorder.  See
/// `codetracer-specs/Refactoring-Plans/Recording-Identifier-Migration.md`
/// for the migration rationale.  Pre-1.0, this field is REQUIRED;
/// parsers reject metadata that does not carry one.  Canonical text
/// form: lowercase hyphenated 36-char (e.g.
/// `01949fcc-7d92-7e9c-aaaa-bbbbbbbbbbbb`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraceMetadata {
    pub recording_id: String,
    #[serde(default)]
    pub workdir: PathBuf,
    pub program: String,
    pub args: Vec<String>,
}

impl TraceMetadata {
    /// Construct a `TraceMetadata` with a freshly-minted UUIDv7
    /// `recording_id`.  Convenience for call sites that do not want to
    /// thread the `uuid` crate themselves.
    ///
    /// M-REC-1: the recording_id is generated via `Uuid::now_v7`,
    /// which combines the current wall-clock ms with 74 random bits
    /// from a CSPRNG, per RFC 9562 §5.7.
    pub fn new(program: impl Into<String>, args: Vec<String>, workdir: PathBuf) -> Self {
        Self::with_recording_id(mint_recording_id(), program, args, workdir)
    }

    /// Construct a `TraceMetadata` with a caller-supplied `recording_id`.
    ///
    /// Use this when the identity is decided outside the writer — the import
    /// flow pinning a pre-existing id, a test that needs a reproducible
    /// container, or a browser host that mints the UUIDv7 in JavaScript
    /// (where a real clock and a real CSPRNG are available and the wasm
    /// module has neither).
    pub fn with_recording_id(recording_id: impl Into<String>, program: impl Into<String>, args: Vec<String>, workdir: PathBuf) -> Self {
        TraceMetadata {
            recording_id: recording_id.into(),
            workdir,
            program: program.into(),
            args,
        }
    }
}

/// Mint a fresh UUIDv7 `recording_id` (RFC 9562 §5.7).
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn mint_recording_id() -> String {
    uuid::Uuid::now_v7().hyphenated().to_string()
}

/// Mint a `recording_id` on `wasm32-unknown-unknown`.
///
/// That target has no wall clock and no entropy source, so a genuine UUIDv7
/// cannot be produced inside the module — see the `uuid` note in this crate's
/// `Cargo.toml`. What comes out here is still a well-formed, correctly
/// versioned and varianted UUIDv7 **string**, and is strictly increasing
/// within a module instance, so ids sort in recording order exactly as real
/// ones do. It is NOT globally unique across instances: two fresh module
/// instances mint the same sequence.
///
/// Hosts that need real uniqueness should mint the id where a clock and a
/// CSPRNG exist and pass it in via
/// [`TraceMetadata::with_recording_id`](TraceMetadata::with_recording_id) (or
/// the writer's `set_recording_id`). The determinism is deliberately useful in
/// the other direction too: it is what lets a wasm-produced container be
/// compared byte-for-byte against a host-produced one.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
fn mint_recording_id() -> String {
    use core::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);

    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Layout per RFC 9562 §5.7: 48-bit unix_ts_ms | ver=7 | 12 bits rand_a |
    // var=0b10 | 62 bits rand_b.  The counter drives the timestamp field so
    // the ordering property survives; the remaining bits are fixed.
    let ts = n & 0x0000_ffff_ffff_ffff;
    format!(
        "{:08x}-{:04x}-7{:03x}-8{:03x}-{:012x}",
        (ts >> 16) as u32,
        (ts & 0xffff) as u16,
        0u16,
        0u16,
        0u64
    )
}

// call keys:

#[derive(Debug, Default, Copy, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CallKey(pub i64);

impl From<CallKey> for usize {
    fn from(val: CallKey) -> Self {
        val.0 as usize
    }
}

impl ops::Add<usize> for CallKey {
    type Output = CallKey;

    fn add(self, arg: usize) -> Self::Output {
        CallKey(self.0 + arg as i64)
    }
}

impl ops::AddAssign<usize> for CallKey {
    fn add_assign(&mut self, arg: usize) {
        self.0 += arg as i64;
    }
}

pub const NO_KEY: CallKey = CallKey(-1);

// end of call keys code

#[derive(Debug, Default, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[serde(transparent)]
pub struct Line(pub i64);

impl From<Line> for usize {
    fn from(val: Line) -> Self {
        val.0 as usize
    }
}

impl From<Line> for i64 {
    fn from(val: Line) -> Self {
        val.0
    }
}

#[derive(Hash, Debug, Default, Copy, Clone, Serialize, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
#[serde(transparent)]
pub struct PathId(pub usize);

impl From<PathId> for usize {
    fn from(val: PathId) -> Self {
        val.0
    }
}

#[derive(Debug, Default, Copy, Clone, Serialize, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
#[serde(transparent)]
pub struct StepId(pub i64);

impl From<StepId> for usize {
    fn from(val: StepId) -> Self {
        val.0 as usize
    }
}

impl ops::Add<usize> for StepId {
    type Output = StepId;

    fn add(self, arg: usize) -> Self::Output {
        StepId(self.0 + arg as i64)
    }
}

impl ops::Sub<usize> for StepId {
    type Output = StepId;

    fn sub(self, arg: usize) -> Self::Output {
        StepId(self.0 - arg as i64)
    }
}

#[derive(Hash, Debug, Default, Copy, Clone, Serialize, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
pub struct VariableId(pub usize);

impl From<VariableId> for usize {
    fn from(val: VariableId) -> Self {
        val.0
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
pub struct FunctionId(pub usize);

impl From<FunctionId> for usize {
    fn from(val: FunctionId) -> Self {
        val.0
    }
}

#[derive(Hash, Debug, Default, Copy, Clone, Serialize, Deserialize, Ord, PartialOrd, Eq, PartialEq)]
pub struct ThreadId(pub u64);

impl From<ThreadId> for u64 {
    fn from(val: ThreadId) -> Self {
        val.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CallRecord {
    // pub key: CallKey,
    pub function_id: FunctionId,
    #[serde(default)]
    pub args: Vec<FullValueRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReturnRecord {
    // implicit by order or explicit in some cases? pub call_key: CallKey
    pub return_value: ValueRecord,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionRecord {
    pub path_id: PathId,
    pub line: Line,
    pub name: String,
}

// #[derive(Debug, Clone, Serialize, Deserialize)]
// pub struct ArgRecord {
//     pub name: String,
//     pub value: ValueRecord,
// }

#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct StepRecord {
    pub path_id: PathId,
    pub line: Line,
}

impl StepRecord {
    pub fn new(path_id: PathId, line: Line) -> Self {
        StepRecord { path_id, line }
    }
}

// The legacy `StepRecord` carries (path_id, line) inline.  The
// canonical CTFS event stream represents source location as a
// single per-file contiguous integer range (`global_line_index`)
// over (line, column) — see codetracer-trace-format-spec/
// trace-events.md §"Compact Step Encoding".  Recorders that need
// column metadata should migrate to the canonical event stream
// (`codetracer-trace-format-nim` / its Rust wrapper) rather than
// extend this legacy struct with a separate column field.

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VariableRecord {
    pub name: String,
    pub value: ValueRecord,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TypeRecord {
    pub kind: TypeKind,
    pub lang_type: String,
    // for now only for Struct and Pointer: TODO eventually
    // replace with an enum for TypeRecord, or with more cases
    // in TypeSpecificInfo for collections, etc
    pub specific_info: TypeSpecificInfo,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FieldTypeRecord {
    pub name: String,
    pub type_id: TypeId,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind")]
pub enum TypeSpecificInfo {
    None,
    Struct { fields: Vec<FieldTypeRecord> },
    Pointer { dereference_type_id: TypeId },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordEvent {
    pub kind: EventLogKind,
    pub metadata: String,
    pub content: String,
}

#[derive(Debug, Default, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[serde(transparent)]
pub struct TypeId(pub usize);

impl From<TypeId> for usize {
    fn from(val: TypeId) -> Self {
        val.0
    }
}

// use ValueRecord for recording custom languages
// use value::Value for interaction with existing frontend
// TODO: convert between them or
// serialize ValueRecord in a compatible way?
/// Representation of a runtime value captured in a trace.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind")]
pub enum ValueRecord {
    Int {
        i: i64,
        type_id: TypeId,
    },
    Float {
        #[serde(with = "float_repr")]
        f: f64,
        type_id: TypeId,
    },
    Bool {
        b: bool,
        type_id: TypeId,
    },
    String {
        text: String,
        type_id: TypeId,
    },
    Sequence {
        elements: Vec<ValueRecord>,
        is_slice: bool,
        type_id: TypeId,
    },
    Tuple {
        elements: Vec<ValueRecord>,
        type_id: TypeId,
    },
    Struct {
        field_values: Vec<ValueRecord>,
        type_id: TypeId, // must point to Type with STRUCT kind and TypeSpecificInfo::Struct
    },
    Variant {
        discriminator: String,      // TODO: eventually a more specific kind of value/type
        contents: Box<ValueRecord>, // usually a Struct or a Tuple
        type_id: TypeId,
    },
    // TODO: eventually add more pointer-like variants
    // or more fields (address?)
    Reference {
        dereferenced: Box<ValueRecord>,
        address: u64,
        mutable: bool,
        type_id: TypeId,
    },
    Raw {
        r: String,
        type_id: TypeId,
    },
    Error {
        msg: String,
        type_id: TypeId,
    },
    None {
        type_id: TypeId,
    },
    Cell {
        place: Place,
    },
    BigInt {
        #[serde(with = "base64")]
        b: Vec<u8>, // Base64 encoded bytes of a big-endian unsigned integer
        negative: bool,
        type_id: TypeId,
    },
    Char {
        c: char,
        type_id: TypeId,
    },
}

/// Categories of types recorded in the trace.
#[derive(Debug, Default, Copy, Clone, FromPrimitive, Serialize_repr, Deserialize_repr, PartialEq, JsonSchema_repr)]
#[repr(u8)]
pub enum TypeKind {
    #[default]
    Seq,
    Set,
    HashSet,
    OrderedSet,
    Array,
    Varargs,

    Struct,

    Int,
    Float,
    String,
    CString,
    Char,
    Bool,

    Literal,

    Ref,

    Recursion,

    Raw,

    Enum,
    Enum16,
    Enum32,

    C,

    TableKind,

    Union,

    Pointer,

    Error,

    FunctionKind,

    TypeValue,

    Tuple,

    Variant,

    Html,

    None,
    NonExpanded,
    Any,
    Slice,
}

/// Kinds of I/O or log events that can appear in a trace.
///
/// The ordinal is the `events.dat` kind byte, and the table is
/// `trace-events.md` §"EventLogKind (u8 enum)": a recorder gives an operation
/// the kind that describes it, and `WriteOther` / `ReadOther` only when none
/// does.
#[derive(Debug, Default, Copy, Clone, FromPrimitive, Serialize_repr, Deserialize_repr, PartialEq, Eq, Hash, JsonSchema_repr)]
#[repr(u8)]
pub enum EventLogKind {
    /// Output to stdout, or an unspecified write.
    #[default]
    Write,
    /// A write to a named file's contents, copying a file included.
    WriteFile,
    /// A write no other kind describes.
    WriteOther,
    /// Input from stdin, or an unspecified read.
    Read,
    /// A read from a named file.
    ReadFile,
    /// A read no other kind describes.
    ReadOther,
    /// Reading a directory's entries.
    ReadDir,
    /// Opening a directory.
    OpenDir,
    /// Closing a directory.
    CloseDir,
    /// A socket operation.
    Socket,
    /// Opening a file.
    Open,
    /// An uncaught exception or error.
    Error,
    /// A message the program or recorder logged into the trace.
    TraceLogEvent,
    /// An EVM host event.
    EvmEvent,
    /// Output to stderr.
    WriteStderr,
    /// Running a program: a command, a child process, an `exec`.
    Exec,
    /// Reading an environment variable, or testing whether one is set.
    ReadEnv,
    /// Setting or removing an environment variable.
    WriteEnv,
    /// Asking about a filesystem entry without reading it.
    Stat,
    /// Creating a directory, copying a directory tree included.
    CreateDir,
    /// Removing a directory.
    RemoveDir,
    /// Removing a file.
    RemoveFile,
    /// Renaming or moving a file or directory.
    Rename,
    /// Changing the process's current directory.
    ChangeDir,
}

impl EventLogKind {
    /// Every kind, in ordinal order: `ALL[k as usize] == k`.
    pub const ALL: [EventLogKind; 24] = [
        EventLogKind::Write,
        EventLogKind::WriteFile,
        EventLogKind::WriteOther,
        EventLogKind::Read,
        EventLogKind::ReadFile,
        EventLogKind::ReadOther,
        EventLogKind::ReadDir,
        EventLogKind::OpenDir,
        EventLogKind::CloseDir,
        EventLogKind::Socket,
        EventLogKind::Open,
        EventLogKind::Error,
        EventLogKind::TraceLogEvent,
        EventLogKind::EvmEvent,
        EventLogKind::WriteStderr,
        EventLogKind::Exec,
        EventLogKind::ReadEnv,
        EventLogKind::WriteEnv,
        EventLogKind::Stat,
        EventLogKind::CreateDir,
        EventLogKind::RemoveDir,
        EventLogKind::RemoveFile,
        EventLogKind::Rename,
        EventLogKind::ChangeDir,
    ];

    /// The kind an ordinal names, or `None` for an unassigned value
    /// (24-255), which a reader refuses rather than map onto a kind.
    pub fn from_ordinal(ordinal: u8) -> Option<EventLogKind> {
        Self::ALL.get(ordinal as usize).copied()
    }

    /// The kind's name as `trace-events.md` spells it.
    pub fn name(self) -> &'static str {
        match self {
            EventLogKind::Write => "Write",
            EventLogKind::WriteFile => "WriteFile",
            EventLogKind::WriteOther => "WriteOther",
            EventLogKind::Read => "Read",
            EventLogKind::ReadFile => "ReadFile",
            EventLogKind::ReadOther => "ReadOther",
            EventLogKind::ReadDir => "ReadDir",
            EventLogKind::OpenDir => "OpenDir",
            EventLogKind::CloseDir => "CloseDir",
            EventLogKind::Socket => "Socket",
            EventLogKind::Open => "Open",
            EventLogKind::Error => "Error",
            EventLogKind::TraceLogEvent => "TraceLogEvent",
            EventLogKind::EvmEvent => "EvmEvent",
            EventLogKind::WriteStderr => "WriteStderr",
            EventLogKind::Exec => "Exec",
            EventLogKind::ReadEnv => "ReadEnv",
            EventLogKind::WriteEnv => "WriteEnv",
            EventLogKind::Stat => "Stat",
            EventLogKind::CreateDir => "CreateDir",
            EventLogKind::RemoveDir => "RemoveDir",
            EventLogKind::RemoveFile => "RemoveFile",
            EventLogKind::Rename => "Rename",
            EventLogKind::ChangeDir => "ChangeDir",
        }
    }
}
