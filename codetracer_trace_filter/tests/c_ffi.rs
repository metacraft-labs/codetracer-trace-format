//! The C ABI (`ctf_*` symbols), driven the way a C recorder drives it.
//!
//! The symbols exist only with the `ffi` feature, so this file is built by
//! `cargo test -p codetracer_trace_filter --features ffi`.

#![cfg(feature = "ffi")]

mod common;

use codetracer_trace_filter::ffi::{
    ctf_classifier_free, ctf_classifier_new_from_paths, ctf_classify, ctf_last_error_message, ctf_resolution_decide_value,
    ctf_resolution_default_value_action, ctf_resolution_exec, ctf_resolution_free,
};
use codetracer_trace_filter::{Classifier, ScopeResolution};
use common::{filter_body, path_str, Project};
use std::ffi::{c_char, c_int, CStr, CString};
use std::path::Path;
use std::ptr;

// The encodings documented on the getters.
const TRACE: c_int = 0;
const SKIP: c_int = 1;
const ALLOW: c_int = 0;
const REDACT: c_int = 1;
const DROP: c_int = 2;
const LOCAL: c_int = 0;
const GLOBAL: c_int = 1;
const ARG: c_int = 2;
const RETURN: c_int = 3;
const ATTR: c_int = 4;

const POLICY: &str = r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.values"
value_default = "redact"

[[scope.rules.value_patterns]]
selector = "local:literal:a"
action = "allow"

[[scope.rules.value_patterns]]
selector = "global:literal:a"
action = "drop"

[[scope.rules.value_patterns]]
selector = "ret:literal:a"
action = "allow"

[[scope.rules.value_patterns]]
selector = "attr:literal:a"
action = "drop"

[[scope.rules]]
selector = "pkg:app.hidden"
exec = "skip"
value_default = "drop"

[[scope.rules]]
selector = "obj:pkg.real.handler"
exec = "skip"
"#;

fn last_error() -> Option<String> {
    let message = ctf_last_error_message();
    if message.is_null() {
        None
    } else {
        Some(unsafe { CStr::from_ptr(message) }.to_string_lossy().into_owned())
    }
}

fn c_string(text: &str) -> CString {
    CString::new(text).expect("no NUL byte")
}

/// A C string whose bytes are not UTF-8.
fn not_utf8() -> CString {
    CString::new(vec![0xff, 0xfe, b'x']).expect("no NUL byte")
}

fn new_classifier(paths: &[&Path]) -> *mut Classifier {
    let owned: Vec<CString> = paths.iter().map(|path| c_string(&path_str(path))).collect();
    let pointers: Vec<*const c_char> = owned.iter().map(|path| path.as_ptr()).collect();
    unsafe { ctf_classifier_new_from_paths(pointers.as_ptr(), pointers.len()) }
}

/// A project holding [`POLICY`] and a classifier built from it.
fn policy_classifier() -> (Project, *mut Classifier) {
    let project = Project::new();
    let filter = project.filter("filter.toml", &filter_body("ffi", POLICY));
    let classifier = new_classifier(&[&filter]);
    assert!(!classifier.is_null(), "classifier construction failed: {:?}", last_error());
    (project, classifier)
}

/// Classify through the C ABI, passing `None` as NULL.
fn classify(classifier: *const Classifier, filename: &str, qualname: Option<&str>, hint: Option<&str>) -> (c_int, *mut ScopeResolution) {
    let filename = c_string(filename);
    let qualname = qualname.map(c_string);
    let hint = hint.map(c_string);
    let mut resolution: *mut ScopeResolution = ptr::null_mut();
    let rc = unsafe {
        ctf_classify(
            classifier,
            filename.as_ptr(),
            qualname.as_ref().map_or(ptr::null(), |text| text.as_ptr()),
            hint.as_ref().map_or(ptr::null(), |text| text.as_ptr()),
            &mut resolution,
        )
    };
    (rc, resolution)
}

#[test]
fn a_failed_load_sets_the_last_error_and_the_next_success_clears_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("missing.toml");
    assert!(new_classifier(&[&missing]).is_null());
    let message = last_error().expect("a failed load leaves an error message");
    assert!(message.contains("ERR_IO"), "{message}");

    let (_project, classifier) = policy_classifier();
    assert_eq!(last_error(), None, "a successful load clears the previous error");
    unsafe { ctf_classifier_free(classifier) };
}

#[test]
fn the_constructor_refuses_null_and_non_utf8_paths() {
    assert!(unsafe { ctf_classifier_new_from_paths(ptr::null(), 1) }.is_null());
    assert!(last_error().is_some(), "NULL paths with n > 0");

    let entries: [*const c_char; 1] = [ptr::null()];
    assert!(unsafe { ctf_classifier_new_from_paths(entries.as_ptr(), 1) }.is_null());
    assert!(last_error().is_some(), "a NULL entry");

    let bad = not_utf8();
    let entries = [bad.as_ptr()];
    assert!(unsafe { ctf_classifier_new_from_paths(entries.as_ptr(), 1) }.is_null());
    assert!(last_error().is_some(), "a non-UTF-8 entry");

    assert!(
        unsafe { ctf_classifier_new_from_paths(ptr::null(), 0) }.is_null(),
        "no filter, no classifier"
    );
    assert!(last_error().is_some(), "an empty chain");
}

#[test]
fn classify_refuses_bad_arguments_with_a_non_zero_code() {
    let (project, classifier) = policy_classifier();
    let file = c_string(&path_str(&project.source("app/values.py")));
    let bad = not_utf8();
    let mut out: *mut ScopeResolution = ptr::null_mut();

    let rc = unsafe { ctf_classify(ptr::null(), file.as_ptr(), ptr::null(), ptr::null(), &mut out) };
    assert_ne!(rc, 0, "NULL classifier");
    assert!(out.is_null());
    assert!(last_error().is_some());

    let rc = unsafe { ctf_classify(classifier, ptr::null(), ptr::null(), ptr::null(), &mut out) };
    assert_ne!(rc, 0, "NULL filename");
    assert!(out.is_null());

    let rc = unsafe { ctf_classify(classifier, file.as_ptr(), ptr::null(), ptr::null(), ptr::null_mut()) };
    assert_ne!(rc, 0, "NULL out_resolution");

    let non_utf8_arguments: [(*const c_char, *const c_char, *const c_char); 3] = [
        (bad.as_ptr(), ptr::null(), ptr::null()),
        (file.as_ptr(), bad.as_ptr(), ptr::null()),
        (file.as_ptr(), ptr::null(), bad.as_ptr()),
    ];
    for (filename, qualname, hint) in non_utf8_arguments {
        let rc = unsafe { ctf_classify(classifier, filename, qualname, hint, &mut out) };
        assert_ne!(rc, 0, "a non-UTF-8 argument");
        assert!(out.is_null());
        assert!(last_error().is_some());
    }

    let rc = unsafe { ctf_classify(classifier, file.as_ptr(), ptr::null(), ptr::null(), &mut out) };
    assert_eq!(rc, 0);
    assert!(!out.is_null());
    assert_eq!(last_error(), None, "a successful classify clears the previous error");
    unsafe {
        ctf_resolution_free(out);
        ctf_classifier_free(classifier);
    }
}

#[test]
fn resolutions_encode_decisions_as_documented() {
    let (project, classifier) = policy_classifier();

    let (rc, values) = classify(classifier, &path_str(&project.source("app/values.py")), None, None);
    assert_eq!(rc, 0);
    assert_eq!(unsafe { ctf_resolution_exec(values) }, TRACE);
    assert_eq!(unsafe { ctf_resolution_default_value_action(values) }, REDACT);
    let name = c_string("a");
    for (kind, expected) in [(LOCAL, ALLOW), (GLOBAL, DROP), (ARG, REDACT), (RETURN, ALLOW), (ATTR, DROP)] {
        assert_eq!(
            unsafe { ctf_resolution_decide_value(values, kind, name.as_ptr()) },
            expected,
            "kind {kind}"
        );
    }

    let (rc, hidden) = classify(classifier, &path_str(&project.source("app/hidden.py")), None, None);
    assert_eq!(rc, 0);
    assert_eq!(unsafe { ctf_resolution_exec(hidden) }, SKIP);
    assert_eq!(unsafe { ctf_resolution_default_value_action(hidden) }, DROP);

    let (rc, other) = classify(classifier, &path_str(&project.source("app/other.py")), None, None);
    assert_eq!(rc, 0);
    assert_eq!(unsafe { ctf_resolution_default_value_action(other) }, ALLOW);

    unsafe {
        ctf_resolution_free(values);
        ctf_resolution_free(hidden);
        ctf_resolution_free(other);
        ctf_classifier_free(classifier);
    }
}

/// A scope whose package is unknown (a file outside the project, no hint)
/// gets every `pkg:` rule's value settings, the strictest winning, through
/// both value getters of the C ABI; its execution is not decided by them.
#[test]
fn an_unknown_package_gets_the_strictest_pkg_value_settings_through_the_c_abi() {
    let (_project, classifier) = policy_classifier();

    let (rc, outside) = classify(classifier, "/srv/elsewhere/tool.py", Some("main"), None);
    assert_eq!(rc, 0);
    assert_eq!(unsafe { ctf_resolution_exec(outside) }, TRACE, "no pkg: rule decides execution");
    assert_eq!(
        unsafe { ctf_resolution_default_value_action(outside) },
        DROP,
        "pkg:app.hidden's value_default is the strictest"
    );
    let name = c_string("a");
    for kind in [LOCAL, GLOBAL, ARG, RETURN, ATTR] {
        assert_eq!(unsafe { ctf_resolution_decide_value(outside, kind, name.as_ptr()) }, DROP, "kind {kind}");
    }

    unsafe {
        ctf_resolution_free(outside);
        ctf_classifier_free(classifier);
    }
}

#[test]
fn decide_value_refuses_bad_arguments_with_minus_one() {
    let (project, classifier) = policy_classifier();
    let (rc, values) = classify(classifier, &path_str(&project.source("app/values.py")), None, None);
    assert_eq!(rc, 0);
    let name = c_string("a");
    let bad = not_utf8();
    unsafe {
        assert_eq!(ctf_resolution_decide_value(values, ATTR + 1, name.as_ptr()), -1, "a kind past attr");
        assert_eq!(ctf_resolution_decide_value(values, -1, name.as_ptr()), -1, "a negative kind");
        assert_eq!(ctf_resolution_decide_value(values, LOCAL, ptr::null()), -1, "a NULL name");
        assert_eq!(ctf_resolution_decide_value(values, LOCAL, bad.as_ptr()), -1, "a non-UTF-8 name");
        assert_eq!(ctf_resolution_decide_value(ptr::null(), LOCAL, name.as_ptr()), -1, "a NULL resolution");
        ctf_resolution_free(values);
        ctf_classifier_free(classifier);
    }
}

#[test]
fn the_qualname_and_module_hint_reach_the_classifier() {
    let (project, classifier) = policy_classifier();
    let file = path_str(&project.source("app/foo.py"));
    // Only `pkg.real.handler` is skipped: it needs both the qualname and the hint.
    for (qualname, hint, expected) in [
        (Some("handler"), Some("pkg.real"), SKIP),
        (Some("handler"), None, TRACE),
        (None, Some("pkg.real"), TRACE),
    ] {
        let (rc, resolution) = classify(classifier, &file, qualname, hint);
        assert_eq!(rc, 0);
        assert_eq!(
            unsafe { ctf_resolution_exec(resolution) },
            expected,
            "qualname {qualname:?}, hint {hint:?}"
        );
        unsafe { ctf_resolution_free(resolution) };
    }
    unsafe { ctf_classifier_free(classifier) };
}

#[test]
fn freeing_null_is_a_no_op() {
    unsafe {
        ctf_classifier_free(ptr::null_mut());
        ctf_resolution_free(ptr::null_mut());
    }
}
