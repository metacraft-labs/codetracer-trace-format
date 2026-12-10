//! `TypeKind` and `EventLogKind` go over the wire as numbers.
//!
//! The numbers are the tables in `docs/trace_json_spec.md`, "Numeric
//! Enumerations", and an `EventLogKind`'s number is also the `events.dat` kind
//! byte. A trace does not say which table it was written against, so a
//! reordered or dropped variant fails nowhere loudly: it relabels recordings.
//! The tables are therefore spelled out here and checked in every direction
//! the API offers:
//!
//! * `TypeKind`: the number written, the variant read, `FromPrimitive`, and
//!   the documented default, `Seq` with value 0.
//! * `EventLogKind`: the same, plus `ALL`, `from_ordinal` (which refuses an
//!   unassigned value, 24-255, rather than map it onto a kind), `name()`, and
//!   the default, `Write` with value 0.
//!
//! A variant is identified by its `Debug` name, which for these field-less
//! enums is its identifier, the spelling the tables use.

use codetracer_trace_types::{EventLogKind, TypeKind};
use num_traits::FromPrimitive;

/// `docs/trace_json_spec.md`, "`TypeKind` values", in value order from 0.
const TYPE_KINDS: [&str; 34] = [
    "Seq",
    "Set",
    "HashSet",
    "OrderedSet",
    "Array",
    "Varargs",
    "Struct",
    "Int",
    "Float",
    "String",
    "CString",
    "Char",
    "Bool",
    "Literal",
    "Ref",
    "Recursion",
    "Raw",
    "Enum",
    "Enum16",
    "Enum32",
    "C",
    "TableKind",
    "Union",
    "Pointer",
    "Error",
    "FunctionKind",
    "TypeValue",
    "Tuple",
    "Variant",
    "Html",
    "None",
    "NonExpanded",
    "Any",
    "Slice",
];

/// `docs/trace_json_spec.md`, "`EventLogKind` values", in value order from 0.
const EVENT_LOG_KINDS: [&str; 24] = [
    "Write",
    "WriteFile",
    "WriteOther",
    "Read",
    "ReadFile",
    "ReadOther",
    "ReadDir",
    "OpenDir",
    "CloseDir",
    "Socket",
    "Open",
    "Error",
    "TraceLogEvent",
    "EvmEvent",
    "WriteStderr",
    "Exec",
    "ReadEnv",
    "WriteEnv",
    "Stat",
    "CreateDir",
    "RemoveDir",
    "RemoveFile",
    "Rename",
    "ChangeDir",
];

#[test]
fn every_type_kind_has_its_documented_number() {
    for (n, name) in (0u8..).zip(TYPE_KINDS) {
        let kind: TypeKind = serde_json::from_str(&n.to_string()).unwrap_or_else(|e| panic!("{n} must read as {name}: {e}"));
        assert_eq!(format!("{kind:?}"), name, "{n} reads as the wrong kind");
        assert_eq!(
            serde_json::to_string(&kind).expect("JSON encode"),
            n.to_string(),
            "{name} is written as the wrong number"
        );
        assert_eq!(TypeKind::from_u8(n), Some(kind), "FromPrimitive disagrees about {n}");
    }
}

#[test]
fn the_default_type_kind_is_seq_with_value_zero() {
    assert_eq!(TypeKind::default(), TypeKind::Seq);
    assert_eq!(serde_json::to_string(&TypeKind::default()).expect("JSON encode"), "0");
}

#[test]
fn every_event_log_kind_has_its_documented_ordinal_and_name() {
    assert_eq!(EventLogKind::ALL.len(), EVENT_LOG_KINDS.len(), "ALL holds every kind");
    for (n, name) in (0u8..).zip(EVENT_LOG_KINDS) {
        let kind: EventLogKind = serde_json::from_str(&n.to_string()).unwrap_or_else(|e| panic!("{n} must read as {name}: {e}"));
        assert_eq!(format!("{kind:?}"), name, "{n} reads as the wrong kind");
        assert_eq!(kind as u8, n, "{name}'s ordinal");
        assert_eq!(
            serde_json::to_string(&kind).expect("JSON encode"),
            n.to_string(),
            "{name} is written as the wrong number"
        );
        assert_eq!(EventLogKind::from_u8(n), Some(kind), "FromPrimitive disagrees about {n}");
        assert_eq!(EventLogKind::from_ordinal(n), Some(kind), "from_ordinal({n})");
        assert_eq!(EventLogKind::ALL[usize::from(n)], kind, "ALL[{n}]");
        assert_eq!(kind.name(), name, "the name of {n}");
    }
}

#[test]
fn an_unassigned_ordinal_names_no_event_log_kind() {
    for n in 24..=u8::MAX {
        assert_eq!(EventLogKind::from_ordinal(n), None, "{n} is unassigned");
    }
}

#[test]
fn the_default_event_log_kind_is_write_with_value_zero() {
    // `Write` is "output to stdout, or an unspecified write".
    assert_eq!(EventLogKind::default(), EventLogKind::Write);
    assert_eq!(EventLogKind::default() as u8, 0);
}
