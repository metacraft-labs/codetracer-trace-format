//! JSON shapes a trace carries, as `docs/trace_json_spec.md` and the types'
//! own documentation give them, and the defaults a reader fills in.
//!
//! Recorders and readers outside this crate write and parse these shapes
//! literally, so each is spelled out rather than only round-tripped: a round
//! trip passes for any shape at all.
//!
//! 1. `RValue` is adjacently tagged: `kind` names the variant and `data`
//!    carries its payload, for every variant. The same form round-trips
//!    through CBOR, which the type's documentation gives as the reason for it.
//!    `docs/trace_json_spec.md` still shows the payload under a `"0"` key;
//!    that is stale, and `data` is what the type declares and every encoder
//!    writes.
//! 2. `TypeSpecificInfo` is internally tagged by `kind`.
//! 3. `NONE_VALUE` is the `None` record of the documented `Return` example,
//!    `{"kind": "None", "type_id": 0}`: type 0 is the `None` type, the first
//!    one a writer registers.
//! 4. A `Call` without `args` reads as a call with none.
//! 5. An assignment passes by value unless it says otherwise.

use codetracer_trace_types::{
    CallKey, FieldTypeRecord, FunctionId, NONE_TYPE_ID, NONE_VALUE, PassBy, RValue, ReturnRecord, TraceLowLevelEvent, TypeId, TypeSpecificInfo,
    ValueRecord, VariableId,
};

#[test]
fn an_rvalue_is_tagged_by_kind_with_its_payload_under_data() {
    let cases = [
        (RValue::Simple(VariableId(5)), r#"{"kind":"Simple","data":5}"#),
        (
            RValue::Compound(vec![VariableId(1), VariableId(2)]),
            r#"{"kind":"Compound","data":[1,2]}"#,
        ),
        (RValue::Literal, r#"{"kind":"Literal"}"#),
        (
            RValue::FieldAccess {
                receiver: VariableId(3),
                field: "x".into(),
            },
            r#"{"kind":"FieldAccess","data":{"receiver":3,"field":"x"}}"#,
        ),
        (
            RValue::IndexAccess {
                receiver: VariableId(3),
                index: -1,
            },
            r#"{"kind":"IndexAccess","data":{"receiver":3,"index":-1}}"#,
        ),
        (
            RValue::FunctionReturn { call_key: CallKey(7) },
            r#"{"kind":"FunctionReturn","data":{"call_key":7}}"#,
        ),
    ];
    for (rvalue, json) in cases {
        assert_eq!(serde_json::to_string(&rvalue).expect("JSON encode"), json);
        assert_eq!(serde_json::from_str::<RValue>(json).expect("JSON decode"), rvalue);

        let mut cbor = Vec::new();
        ciborium::into_writer(&rvalue, &mut cbor).expect("CBOR encode");
        assert_eq!(ciborium::from_reader::<RValue, _>(&cbor[..]).expect("CBOR decode"), rvalue, "{json}");
    }
}

#[test]
fn type_specific_info_is_tagged_by_kind_alongside_its_fields() {
    let cases = [
        (TypeSpecificInfo::None, r#"{"kind":"None"}"#),
        (
            TypeSpecificInfo::Struct {
                fields: vec![FieldTypeRecord {
                    name: "x".into(),
                    type_id: TypeId(7),
                }],
            },
            r#"{"kind":"Struct","fields":[{"name":"x","type_id":7}]}"#,
        ),
        (
            TypeSpecificInfo::Pointer {
                dereference_type_id: TypeId(3),
            },
            r#"{"kind":"Pointer","dereference_type_id":3}"#,
        ),
    ];
    for (info, json) in cases {
        assert_eq!(serde_json::to_string(&info).expect("JSON encode"), json);
        assert_eq!(serde_json::from_str::<TypeSpecificInfo>(json).expect("JSON decode"), info);
    }
}

#[test]
fn none_value_is_the_none_record_of_type_zero() {
    let event = TraceLowLevelEvent::Return(ReturnRecord { return_value: NONE_VALUE });
    assert_eq!(
        serde_json::to_string(&event).expect("JSON encode"),
        r#"{"Return":{"return_value":{"kind":"None","type_id":0}}}"#
    );
    assert_eq!(NONE_VALUE, ValueRecord::None { type_id: NONE_TYPE_ID });
}

#[test]
fn a_call_without_args_reads_as_a_call_with_none() {
    let event: TraceLowLevelEvent = serde_json::from_str(r#"{"Call":{"function_id":3}}"#).expect("args may be omitted");
    let TraceLowLevelEvent::Call(call) = event else {
        panic!("expected a Call, got {event:?}");
    };
    assert_eq!(call.function_id, FunctionId(3));
    assert!(call.args.is_empty(), "{call:?}");
}

#[test]
fn an_assignment_passes_by_value_unless_it_says_otherwise() {
    assert!(matches!(PassBy::default(), PassBy::Value));
    assert_eq!(serde_json::to_string(&PassBy::default()).expect("JSON encode"), r#""Value""#);
}
