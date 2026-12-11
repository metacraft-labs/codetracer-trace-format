//! The id and key newtypes: what converting one back gives, the arithmetic on
//! keys, and the two sentinels writers and readers agree on.
//!
//! 1. Every id converts back to the number it wraps.
//! 2. `CallKey` and `StepId` move by a count: `+`, `+=` and `-`.
//! 3. `TOP_LEVEL_FUNCTION_ID` is function 0. Function ids count registrations
//!    from 0, and the top-level function is the first a writer registers.
//! 4. `NO_KEY` is written as -1, below every call key, so it names no call.
//! 5. `StepRecord::new` keeps its path and its line.

use codetracer_trace_types::{CallKey, FunctionId, Line, NO_KEY, PathId, StepId, StepRecord, TOP_LEVEL_FUNCTION_ID, ThreadId, TypeId, VariableId};

#[test]
fn every_id_converts_back_to_the_number_it_wraps() {
    assert_eq!(usize::from(PathId(3)), 3);
    assert_eq!(usize::from(VariableId(4)), 4);
    assert_eq!(usize::from(FunctionId(5)), 5);
    assert_eq!(usize::from(TypeId(6)), 6);
    assert_eq!(u64::from(ThreadId(7)), 7);
    assert_eq!(usize::from(StepId(8)), 8);
    assert_eq!(usize::from(CallKey(9)), 9);
    assert_eq!(usize::from(Line(10)), 10);
    assert_eq!(i64::from(Line(-11)), -11);
}

#[test]
fn call_keys_and_step_ids_move_by_a_count() {
    assert_eq!(CallKey(5) + 3, CallKey(8));
    let mut key = CallKey(5);
    key += 3;
    assert_eq!(key, CallKey(8));

    assert_eq!(StepId(5) + 3, StepId(8));
    assert_eq!(StepId(5) - 3, StepId(2));
}

#[test]
fn the_top_level_function_is_function_zero() {
    assert_eq!(TOP_LEVEL_FUNCTION_ID, FunctionId(0));
}

#[test]
fn no_key_is_written_as_minus_one() {
    // Call keys count calls from 0, so -1 never names one.
    assert_eq!(serde_json::to_string(&NO_KEY).expect("JSON encode"), "-1");
    assert_eq!(serde_json::from_str::<CallKey>("-1").expect("JSON decode"), NO_KEY);
}

#[test]
fn a_step_record_keeps_its_path_and_its_line() {
    assert_eq!(
        StepRecord::new(PathId(2), Line(40)),
        StepRecord {
            path_id: PathId(2),
            line: Line(40),
        }
    );
}
