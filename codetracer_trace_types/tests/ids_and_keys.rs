//! The sentinels writers and readers agree on, and what a step record keeps.
//! The id conversions and the key arithmetic are pinned in
//! `value_shapes_and_ids.rs`.
//!
//! 1. `TOP_LEVEL_FUNCTION_ID` is function 0. Function ids count registrations
//!    from 0, and the top-level function is the first a writer registers.
//! 2. `NO_KEY` is written as -1, below every call key, so it names no call,
//!    and -1 reads back as `NO_KEY`.
//! 3. `StepRecord::new` keeps its path and its line.

use codetracer_trace_types::{CallKey, FunctionId, Line, NO_KEY, PathId, StepRecord, TOP_LEVEL_FUNCTION_ID};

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
