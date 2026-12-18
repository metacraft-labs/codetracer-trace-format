//! A call that returns without a step must not leave its argument values on
//! the caller's next step, and must not take the caller's own staged values
//! with it.
//!
//! `trace-events.md` §"A call that returns without a step" (spec commit
//! 910bc80). Recorders stage each argument as a call argument before
//! `register_call` and as a step variable right after it. The step variable
//! is for the callee's first body step. The C ABI holds it in `held` while no
//! step is open, which is right when a body step follows. When the callee
//! returns without one, leaving it held attached it to the caller's next
//! step. The return drops what was staged since the call; the call record
//! still carries the arguments.
//!
//! Every return the C ABI exposes is driven: `register_return`,
//! `register_return_int`, `register_return_int_by_type_id`,
//! `register_return_raw`, `register_return_cbor`, and
//! `register_return_exception`. No mocks: the exported entry points, read
//! back through the exported reader.

use codetracer_trace_types::{TypeId, ValueRecord};

use crate::reader::*;
use crate::test_support::*;
use crate::writer::*;

/// `TypeKind::Int` and `TypeKind::Raw`.
const INT_KIND: i32 = 7;
const RAW_KIND: i32 = 16;

const PATH: &str = "/src/main.rs";

#[derive(Clone, Copy)]
enum ReturnVariant {
    Plain,
    Int,
    IntByTypeId,
    Raw,
    Cbor,
    Exception,
}

#[derive(Clone, Copy)]
enum Shape {
    /// `g` emits no step.
    Bodyless,
    /// `g` emits one step before returning.
    Body,
    /// `g` calls `h`; neither emits a step.
    NestedBodyless,
    /// `g` calls body-less `h`, then emits one step.
    NestedOuterBody,
}

impl ReturnVariant {
    fn name(self) -> &'static str {
        match self {
            ReturnVariant::Plain => "register_return",
            ReturnVariant::Int => "register_return_int",
            ReturnVariant::IntByTypeId => "register_return_int_by_type_id",
            ReturnVariant::Raw => "register_return_raw",
            ReturnVariant::Cbor => "register_return_cbor",
            ReturnVariant::Exception => "register_return_exception",
        }
    }
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::Bodyless => "bodyless",
            Shape::Body => "body",
            Shape::NestedBodyless => "nested bodyless",
            Shape::NestedOuterBody => "nested, outer has a body",
        }
    }

    fn nested(self) -> bool {
        matches!(self, Shape::NestedBodyless | Shape::NestedOuterBody)
    }

    fn has_body(self) -> bool {
        matches!(self, Shape::Body | Shape::NestedOuterBody)
    }
}

fn variable(h: *mut TraceWriterHandle, name: &str, value: i64) {
    let name = c(name);
    let ty = c("int");
    unsafe { trace_writer_register_variable_int(h, name.as_ptr(), value, INT_KIND, ty.as_ptr()) };
}

fn call_with_arg(h: *mut TraceWriterHandle, function: usize, name: &str, value: i64, type_id: usize) {
    let name_c = c(name);
    let encoded = cbor(&ValueRecord::Int {
        i: value,
        type_id: TypeId(type_id),
    });
    unsafe {
        trace_writer_register_call_arg(h, name_c.as_ptr(), encoded.as_ptr(), encoded.len());
        trace_writer_register_call(h, function);
        trace_writer_register_variable_int(h, name_c.as_ptr(), value, INT_KIND, c("int").as_ptr());
    }
}

fn finish_return(h: *mut TraceWriterHandle, variant: ReturnVariant, type_id: usize) {
    match variant {
        ReturnVariant::Plain => unsafe { trace_writer_register_return(h) },
        ReturnVariant::Int => {
            let ty = c("int");
            unsafe { trace_writer_register_return_int(h, 1, INT_KIND, ty.as_ptr()) };
        }
        ReturnVariant::IntByTypeId => unsafe { trace_writer_register_return_int_by_type_id(h, 1, type_id) },
        ReturnVariant::Raw => {
            let repr = c("ok");
            let ty = c("string");
            unsafe { trace_writer_register_return_raw(h, repr.as_ptr(), RAW_KIND, ty.as_ptr()) };
        }
        ReturnVariant::Cbor => {
            let payload = [0x01u8];
            unsafe { trace_writer_register_return_cbor(h, payload.as_ptr(), payload.len()) };
        }
        ReturnVariant::Exception => {
            // A one-field map, `{"kind": "Error"}`, stored verbatim.
            let exc = [0xA1u8, 0x64, b'k', b'i', b'n', b'd', 0x65, b'E', b'r', b'r', b'o', b'r'];
            unsafe { trace_writer_register_return_exception(h, exc.as_ptr(), exc.len()) };
        }
    }
}

fn record(variant: ReturnVariant, shape: Shape) -> Vec<u8> {
    let h = in_memory_writer("ffi_bodyless_call_args");
    let path = c(PATH);
    let (f, g, hh, type_id) = unsafe {
        let f = trace_writer_ensure_function_id(h, c("f").as_ptr(), path.as_ptr(), 30);
        let g = trace_writer_ensure_function_id(h, c("g").as_ptr(), path.as_ptr(), 10);
        let hh = trace_writer_ensure_function_id(h, c("h").as_ptr(), path.as_ptr(), 20);
        let type_id = trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr());
        assert!(
            f != usize::MAX && g != usize::MAX && hh != usize::MAX && type_id != usize::MAX,
            "{}",
            last_error()
        );
        (f, g, hh, type_id)
    };
    unsafe { trace_writer_register_step(h, path.as_ptr(), 1) };
    // `y = f()`: the binding arrives after f's return, in the caller's gap.
    unsafe { trace_writer_register_call(h, f) };
    unsafe { trace_writer_register_step(h, path.as_ptr(), 31) };
    finish_return(h, ReturnVariant::Int, type_id);
    variable(h, "y", 5);
    call_with_arg(h, g, "x", 7, type_id);
    match shape {
        Shape::Bodyless => {}
        Shape::Body => unsafe { trace_writer_register_step(h, path.as_ptr(), 12) },
        Shape::NestedBodyless | Shape::NestedOuterBody => {
            call_with_arg(h, hh, "z", 9, type_id);
            finish_return(h, variant, type_id);
            if matches!(shape, Shape::NestedOuterBody) {
                unsafe { trace_writer_register_step(h, path.as_ptr(), 12) };
            }
        }
    }
    finish_return(h, variant, type_id);
    unsafe { trace_writer_register_step(h, path.as_ptr(), 2) };
    close_to_bytes(h)
}

struct Reader(*mut crate::reader::TraceReader);

impl Reader {
    fn new(container: &[u8]) -> Self {
        let h = unsafe { ct_reader_open_bytes(container.as_ptr(), container.len()) };
        assert!(!h.is_null(), "ct_reader_open_bytes: {}", last_error());
        Reader(h)
    }

    fn name(&self, id: u64) -> String {
        let mut len = 0usize;
        let p = unsafe { ct_reader_varname(self.0, id, &mut len) };
        assert!(!p.is_null(), "varname {id}: {}", last_error());
        String::from_utf8(take_buffer(p, len)).unwrap()
    }

    fn value_names(&self, step: u64) -> Vec<String> {
        let mut len = 0usize;
        let p = unsafe { ct_reader_values(self.0, step, &mut len) };
        let json = take_json(p, len);
        json.as_array()
            .unwrap()
            .iter()
            .map(|v| self.name(v["varname_id"].as_u64().unwrap()))
            .collect()
    }

    fn arg_names(&self, key: u64) -> Vec<String> {
        let mut len = 0usize;
        let p = unsafe { ct_reader_call(self.0, key, &mut len) };
        let json = take_json(p, len);
        json["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| self.name(a["varname_id"].as_u64().unwrap()))
            .collect()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        unsafe { ct_reader_close(self.0) };
    }
}

fn check(variant: ReturnVariant, shape: Shape) {
    let label = format!("{} ({})", variant.name(), shape.name());
    let bytes = record(variant, shape);
    let r = Reader::new(&bytes);
    let calls = unsafe { ct_reader_call_count(r.0) };
    assert_eq!(calls, if shape.nested() { 3 } else { 2 }, "{label}: call count {calls}");
    assert_eq!(r.arg_names(1), vec!["x".to_string()], "{label}: g's call record must still carry x");
    if shape.nested() {
        assert_eq!(r.arg_names(2), vec!["z".to_string()], "{label}: h's call record must still carry z");
    }
    let steps = unsafe { ct_reader_logical_step_count(r.0) };
    assert_eq!(steps, if shape.has_body() { 4 } else { 3 }, "{label}: step count {steps}");
    let on_caller = r.value_names(steps - 1);
    if shape.has_body() {
        let on_body = r.value_names(2);
        assert!(
            on_body.contains(&"x".to_string()),
            "{label}: g emitted a body step, so x must attach to it; it has {on_body:?}"
        );
        assert!(
            !on_body.contains(&"z".to_string()),
            "{label}: z was staged for h, which emitted no step; it must not reach g's step; it has {on_body:?}"
        );
        assert!(
            on_caller.is_empty(),
            "{label}: nothing was staged for the caller's next step; it has {on_caller:?}"
        );
    } else {
        assert!(
            !on_caller.iter().any(|n| n == "x" || n == "z"),
            "{label}: argument values of a callee that emitted no step must not be on the caller's next step; it has {on_caller:?}"
        );
        assert_eq!(
            on_caller,
            vec!["y".to_string()],
            "{label}: y, staged before the call, must stay on the caller's next step"
        );
    }
}

#[test]
fn every_return_variant_drops_a_bodyless_calls_argument_values() {
    for variant in [
        ReturnVariant::Plain,
        ReturnVariant::Int,
        ReturnVariant::IntByTypeId,
        ReturnVariant::Raw,
        ReturnVariant::Cbor,
        ReturnVariant::Exception,
    ] {
        check(variant, Shape::Bodyless);
    }
}

#[test]
fn every_return_variant_still_attaches_arguments_when_the_call_has_a_body_step() {
    for variant in [
        ReturnVariant::Plain,
        ReturnVariant::Int,
        ReturnVariant::IntByTypeId,
        ReturnVariant::Raw,
        ReturnVariant::Cbor,
        ReturnVariant::Exception,
    ] {
        check(variant, Shape::Body);
    }
}

#[test]
fn every_return_variant_a_nested_bodyless_call_drops_only_its_own_values() {
    for variant in [
        ReturnVariant::Plain,
        ReturnVariant::Int,
        ReturnVariant::IntByTypeId,
        ReturnVariant::Raw,
        ReturnVariant::Cbor,
        ReturnVariant::Exception,
    ] {
        check(variant, Shape::NestedBodyless);
        check(variant, Shape::NestedOuterBody);
    }
}

/// Only variable values are dropped. A value-stream event a body-less callee
/// staged, here a binding, describes a place that outlives the call: it
/// stays staged and reaches the caller's next step, as in the Nim writer,
/// which drops `pendingValues` and keeps its other staged events.
#[test]
fn a_bodyless_call_keeps_the_value_stream_events_it_staged() {
    use codetracer_trace_reader::value_stream_reader::ValueStreamReader;
    use codetracer_trace_writer::value_stream::ValueStreamEvent;

    for variant in [
        ReturnVariant::Plain,
        ReturnVariant::Int,
        ReturnVariant::IntByTypeId,
        ReturnVariant::Raw,
        ReturnVariant::Cbor,
        ReturnVariant::Exception,
    ] {
        let h = in_memory_writer("ffi_bodyless_call_keeps_events");
        let path = c(PATH);
        let (g, type_id) = unsafe {
            let g = trace_writer_ensure_function_id(h, c("g").as_ptr(), path.as_ptr(), 10);
            let type_id = trace_writer_ensure_type_id(h, INT_KIND, c("int").as_ptr());
            (g, type_id)
        };
        unsafe { trace_writer_register_step(h, path.as_ptr(), 1) };
        call_with_arg(h, g, "x", 7, type_id);
        let name = c("p");
        assert_eq!(unsafe { trace_writer_bind_variable(h, name.as_ptr(), 42) }, 0, "{}", last_error());
        finish_return(h, variant, type_id);
        unsafe { trace_writer_register_step(h, path.as_ptr(), 2) };
        let bytes = close_to_bytes(h);

        let mut ctfs = codetracer_ctfs::CtfsReader::from_bytes(bytes).unwrap();
        let records = ValueStreamReader::open(&mut ctfs).unwrap().unwrap().read_all().unwrap();
        let caller = records.last().expect("the caller's next step");
        assert!(
            !caller.events.iter().any(|e| matches!(e, ValueStreamEvent::StepValues { .. })),
            "{}: x must not reach the caller's next step: {caller:?}",
            variant.name()
        );
        assert!(
            caller
                .events
                .iter()
                .any(|e| matches!(e, ValueStreamEvent::BindVariable { place: 42, .. })),
            "{}: the binding staged inside the body-less call must stay staged: {caller:?}",
            variant.name()
        );
    }
}
