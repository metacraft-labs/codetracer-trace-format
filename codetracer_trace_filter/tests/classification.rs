//! Classifying a scope: how it is identified (module, code object, paths),
//! which rules match it, and the value policy that results.

mod common;

use codetracer_trace_filter::engine::{is_valid_module_name, module_from_relative};
use codetracer_trace_filter::{Classifier, ErrorCode, ExecDecision, ScopeQuery, TraceFilterConfig, ValueAction, ValueKind};
use common::{classify, filter_body, path_str, toml_string, Project};
use std::path::{Component, PathBuf};

/// Trace everything and allow every value; no rules.
const TRACE_ALL: &str = "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"allow\"\n";

/// A one-rule filter body: `selector` skips its scopes.
fn skip_rule(selector: &str) -> String {
    format!("{TRACE_ALL}\n[[scope.rules]]\nselector = {}\nexec = \"skip\"\n", toml_string(selector))
}

#[test]
fn a_value_pattern_applies_only_to_values_of_its_kind() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.service"

[[scope.rules.value_patterns]]
selector = "local:literal:shared"
action = "redact"

[[scope.rules.value_patterns]]
selector = "global:literal:shared"
action = "drop"

[[scope.rules.value_patterns]]
selector = "attr:literal:field"
action = "redact"

[[scope.rules.value_patterns]]
selector = "ret:literal:login"
action = "drop"
"#,
    );
    let resolution = classify(&classifier, &project, "app/service.py", None);
    let policy = resolution.value_policy();
    let cases = [
        (ValueKind::Local, "shared", ValueAction::Redact),
        (ValueKind::Global, "shared", ValueAction::Drop),
        (ValueKind::Arg, "shared", ValueAction::Allow),
        (ValueKind::Attr, "field", ValueAction::Redact),
        (ValueKind::Local, "field", ValueAction::Allow),
        (ValueKind::Return, "login", ValueAction::Drop),
        (ValueKind::Arg, "login", ValueAction::Allow),
    ];
    for (kind, name, expected) in cases {
        assert_eq!(policy.decide(kind, name), expected, "{kind:?} '{name}'");
    }
}

#[test]
fn the_first_matching_value_pattern_decides() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.service"

[[scope.rules.value_patterns]]
selector = "arg:literal:token"
action = "allow"

[[scope.rules.value_patterns]]
selector = "arg:*token*"
action = "redact"
"#,
    );
    let resolution = classify(&classifier, &project, "app/service.py", None);
    let policy = resolution.value_policy();
    assert_eq!(policy.decide(ValueKind::Arg, "token"), ValueAction::Allow);
    assert_eq!(policy.decide(ValueKind::Arg, "api_token"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Arg, "user"), ValueAction::Allow);
}

/// The indices are the `kind` encoding of the C ABI's
/// `ctf_resolution_decide_value`.
#[test]
fn value_kinds_have_stable_indices() {
    let expected = [
        (ValueKind::Local, 0),
        (ValueKind::Global, 1),
        (ValueKind::Arg, 2),
        (ValueKind::Return, 3),
        (ValueKind::Attr, 4),
    ];
    for (kind, index) in expected {
        assert_eq!(kind.index(), index, "{kind:?}");
    }
}

#[test]
fn a_scope_is_identified_by_module_object_and_paths() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let resolution = classify(&classifier, &project, "app/foo.py", Some("Handler.run"));
    assert_eq!(resolution.module_name(), Some("app.foo"));
    assert_eq!(resolution.object_name(), Some("app.foo.Handler.run"));
    assert_eq!(resolution.relative_path(), Some("app/foo.py"));

    let absolute = resolution.absolute_path().expect("an absolute path");
    assert!(absolute.ends_with("/app/foo.py"), "{absolute}");
    if cfg!(unix) {
        assert_eq!(absolute, path_str(&project.source("app/foo.py")));
    }
}

#[test]
fn a_valid_module_hint_names_the_module_and_the_object() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let file = path_str(&project.source("app/foo.py"));
    let resolution = classifier.classify(&ScopeQuery::new(&file).with_qualname("run").with_module_hint("pkg_2.real_mod"));
    assert_eq!(resolution.module_name(), Some("pkg_2.real_mod"));
    assert_eq!(resolution.object_name(), Some("pkg_2.real_mod.run"));
    assert_eq!(resolution.relative_path(), Some("app/foo.py"), "the hint does not change the path");
}

#[test]
fn an_empty_module_hint_is_ignored() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let file = path_str(&project.source("app/foo.py"));
    let resolution = classifier.classify(&ScopeQuery::new(&file).with_qualname("run").with_module_hint(""));
    assert_eq!(resolution.module_name(), Some("app.foo"));
    assert_eq!(resolution.object_name(), Some("app.foo.run"));
}

#[test]
fn a_valid_module_name_is_a_dotted_identifier() {
    for name in ["app", "app.foo", "pkg_2.real_mod", "_private._x"] {
        assert!(is_valid_module_name(name), "{name:?}");
    }
    for name in ["", "a..b", ".a", "a.", "a-b", "a/b", "not a module"] {
        assert!(!is_valid_module_name(name), "{name:?}");
    }
}

#[test]
fn a_qualname_outside_any_module_is_the_object_name() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let elsewhere = tempfile::tempdir().expect("tempdir");
    let script = path_str(&elsewhere.path().join("script.py"));
    let resolution = classifier.classify(&ScopeQuery::new(&script).with_qualname("main"));
    assert_eq!(resolution.relative_path(), None, "the script is outside the project");
    assert_eq!(resolution.module_name(), None);
    assert_eq!(resolution.object_name(), Some("main"));
}

#[test]
fn an_empty_qualname_names_the_module_itself() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let resolution = classify(&classifier, &project, "app/foo.py", Some(""));
    assert_eq!(resolution.object_name(), Some("app.foo"));
}

#[test]
fn an_obj_selector_matches_only_a_scope_that_names_its_code_object() {
    let project = Project::new();
    let classifier = project.classifier(&skip_rule("obj:app.foo.handler"));

    let unnamed = classify(&classifier, &project, "app/foo.py", None);
    assert_eq!(unnamed.exec(), ExecDecision::Trace);
    assert_eq!(unnamed.matched_rule_index(), None);

    let named = classify(&classifier, &project, "app/foo.py", Some("handler"));
    assert_eq!(named.exec(), ExecDecision::Skip);
    assert_eq!(named.matched_rule_index(), Some(0));

    let other = classify(&classifier, &project, "app/foo.py", Some("other"));
    assert_eq!(other.exec(), ExecDecision::Trace);
}

#[test]
fn a_matching_rule_replaces_only_what_it_states_and_other_rules_are_ignored() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.*"
exec = "skip"
value_default = "redact"

[[scope.rules]]
selector = "pkg:vendor.*"
exec = "trace"
value_default = "drop"

[[scope.rules]]
selector = "file:app/foo.py"
exec = "trace"

[[scope.rules]]
selector = "pkg:vendor.*"
exec = "skip"
"#,
    );
    let foo = classify(&classifier, &project, "app/foo.py", None);
    assert_eq!(foo.exec(), ExecDecision::Trace);
    assert_eq!(foo.matched_rule_index(), Some(2));
    assert_eq!(
        foo.value_policy().default_action(),
        ValueAction::Redact,
        "rule 2 states no value_default, so rule 0's stands"
    );

    let bar = classify(&classifier, &project, "app/bar.py", None);
    assert_eq!(bar.exec(), ExecDecision::Skip);
    assert_eq!(bar.matched_rule_index(), Some(0));
}

#[test]
fn a_rule_may_state_inherit_for_exec_and_value_default() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "skip"
default_value_action = "redact"

[[scope.rules]]
selector = "pkg:app.*"
exec = "trace"
value_default = "allow"

[[scope.rules]]
selector = "pkg:app.core"
exec = "inherit"
value_default = "inherit"
"#,
    );
    let core = classify(&classifier, &project, "app/core.py", None);
    assert_eq!(core.matched_rule_index(), Some(1));
    assert_eq!(core.exec(), ExecDecision::Trace);
    assert_eq!(core.value_policy().default_action(), ValueAction::Allow);
}

#[test]
fn rule_and_pattern_reasons_are_reported() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.auth"
reason = "auth handles credentials"

[[scope.rules.value_patterns]]
selector = "arg:literal:password"
action = "redact"
reason = "never record passwords"

[[scope.rules.value_patterns]]
selector = "arg:literal:user_id"
action = "allow"
"#,
    );
    let auth = classify(&classifier, &project, "app/auth.py", Some("login"));
    assert_eq!(auth.matched_rule_reason(), Some("auth handles credentials"));
    let patterns = auth.value_policy().patterns();
    assert_eq!(patterns.len(), 2);
    assert_eq!(patterns[0].selector.raw(), "arg:literal:password");
    assert_eq!(patterns[0].action, ValueAction::Redact);
    assert_eq!(patterns[0].reason.as_deref(), Some("never record passwords"));
    assert_eq!(patterns[1].selector.raw(), "arg:literal:user_id");
    assert_eq!(patterns[1].reason, None);

    let other = classify(&classifier, &project, "app/other.py", None);
    assert_eq!(other.matched_rule_reason(), None);
    assert!(other.value_policy().patterns().is_empty());
}

#[test]
fn a_file_selector_matches_a_file_outside_the_project_by_its_absolute_path() {
    let project = Project::new();
    let classifier = project.classifier(&skip_rule("file:glob:**/lib/std/**"));
    let elsewhere = tempfile::tempdir().expect("tempdir");
    let stdlib_module = path_str(&elsewhere.path().join("lib").join("std").join("os.py"));
    let resolution = classifier.classify(&ScopeQuery::new(&stdlib_module));
    assert_eq!(resolution.relative_path(), None, "the module is outside the project");
    assert_eq!(resolution.exec(), ExecDecision::Skip);

    assert_eq!(classify(&classifier, &project, "app/foo.py", None).exec(), ExecDecision::Trace);
}

/// The usual chain: an inline builtin default, which has no project root,
/// then the project's filter. Scope paths are relative to the project, so the
/// project's `file:` selectors match.
#[test]
fn after_an_inline_builtin_scope_paths_are_relative_to_the_project() {
    let project = Project::new();
    let builtin = filter_body("builtin", TRACE_ALL);
    let project_filter = project.filter("trace-filter.toml", &filter_body("project", &skip_rule("file:app/foo.py")));
    let config = TraceFilterConfig::from_inline_and_paths(&[("builtin-default", builtin.as_str())], &[project_filter]).expect("chain loads");
    let classifier = Classifier::new(config);

    let resolution = classify(&classifier, &project, "app/foo.py", None);
    assert_eq!(resolution.relative_path(), Some("app/foo.py"));
    assert_eq!(resolution.module_name(), Some("app.foo"));
    assert_eq!(resolution.exec(), ExecDecision::Skip, "the project's file selector matches");
}

#[test]
fn dot_segments_in_a_scope_path_are_resolved() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let dotted = project.root().join("app").join("..").join("app").join(".").join("foo.py");
    let resolution = classifier.classify(&ScopeQuery::new(&path_str(&dotted)));
    assert_eq!(resolution.relative_path(), Some("app/foo.py"));
    assert_eq!(resolution.module_name(), Some("app.foo"));

    // Classification reads no file system, so the absolute path may keep the
    // `..` or fold it, but must still name the same file.
    let absolute = resolution.absolute_path().expect("an absolute path");
    let names_the_file = absolute.ends_with("/app/../app/foo.py") || (absolute.ends_with("/app/foo.py") && !absolute.ends_with("/app/app/foo.py"));
    assert!(names_the_file, "{absolute}");
}

#[test]
fn file_selectors_are_resolved_against_the_project_root() {
    let project = Project::new();
    let absolute = format!("file:glob:{}", path_str(&project.source("app/foo.py")));
    for selector in ["file:./app/foo.py", "file:app/../app/foo.py", absolute.as_str()] {
        let classifier = project.classifier(&skip_rule(selector));
        assert_eq!(
            classify(&classifier, &project, "app/foo.py", None).exec(),
            ExecDecision::Skip,
            "{selector}"
        );
        assert_eq!(
            classify(&classifier, &project, "app/bar.py", None).exec(),
            ExecDecision::Trace,
            "{selector}"
        );
    }
}

/// A `file:` selector whose path leaves the project root may be refused, but
/// if it loads it selects the file its path names, never one inside the
/// project.
#[test]
fn a_file_selector_outside_the_project_selects_the_file_it_names_or_is_refused() {
    let project = Project::new();
    let elsewhere = tempfile::tempdir().expect("tempdir");
    let outside_file = path_str(&elsewhere.path().join("outside.py"));
    let absolute = format!("file:literal:{outside_file}");
    for selector in [
        "file:../outside.py",
        "file:./../outside.py",
        "file:app/../../outside.py",
        absolute.as_str(),
    ] {
        let config = match project.load(&skip_rule(selector)) {
            Ok(config) => config,
            Err(err) => {
                assert_eq!(err.code, ErrorCode::InvalidPolicyValue, "{selector}: {err}");
                continue;
            }
        };
        let classifier = Classifier::new(config);
        for inside in ["outside.py", "app/outside.py"] {
            assert_eq!(
                classify(&classifier, &project, inside, None).exec(),
                ExecDecision::Trace,
                "{selector} selected {inside} inside the project"
            );
        }
        if selector == absolute {
            assert_eq!(
                classifier.classify(&ScopeQuery::new(&outside_file)).exec(),
                ExecDecision::Skip,
                "{selector} does not select the file it names"
            );
        }
    }
}

/// Spec § 4: a `file:` selector names an absolute or a repo-relative path.
/// An absolute path outside the project root loads, and selects the file it
/// names: no other file, and none inside the project. Its `.` and `..`
/// segments are resolved, as in every other `file:` selector.
#[test]
fn an_absolute_file_selector_outside_the_project_loads_and_selects_the_file_it_names() {
    let project = Project::new();
    let elsewhere = tempfile::tempdir().expect("tempdir");
    let lib = elsewhere.path().join("lib");
    let outside_file = path_str(&lib.join("outside.py"));
    let dotted = path_str(&lib.join("..").join("lib").join(".").join("outside.py"));
    let mut selectors = vec![format!("file:literal:{outside_file}"), format!("file:literal:{dotted}")];
    // Glob forms only for a POSIX path: the colon after a Windows drive
    // letter would end the match type of `file:C:\…`, and the loader writes
    // a glob selector back without its `glob:`.
    if cfg!(unix) {
        selectors.push(format!("file:{outside_file}"));
        selectors.push(format!("file:glob:{}/*.py", path_str(&lib)));
    }
    let elsewhere_other = path_str(&elsewhere.path().join("other").join("outside.py"));
    // The outside path without its root, read as a path of the project.
    let rootless = lib
        .join("outside.py")
        .components()
        .filter_map(|component| match component {
            Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/");
    for selector in &selectors {
        let config = project
            .load(&skip_rule(selector))
            .unwrap_or_else(|err| panic!("{selector} is refused: {err}"));
        let classifier = Classifier::new(config);
        assert_eq!(
            classifier.classify(&ScopeQuery::new(&outside_file)).exec(),
            ExecDecision::Skip,
            "{selector} does not select the file it names"
        );
        assert_eq!(
            classifier.classify(&ScopeQuery::new(&elsewhere_other)).exec(),
            ExecDecision::Trace,
            "{selector} selected {elsewhere_other}"
        );
        for inside in ["outside.py", "lib/outside.py", rootless.as_str()] {
            assert_eq!(
                classify(&classifier, &project, inside, None).exec(),
                ExecDecision::Trace,
                "{selector} selected {inside} inside the project"
            );
        }
    }
}

/// An absolute `file:` selector is placed inside or outside the project with
/// its `.` and `..` resolved, so a `..` that crosses the project root, in
/// either direction, still selects the file the path names.
#[test]
fn an_absolute_file_selector_whose_dot_segments_cross_the_project_root_selects_the_file_it_names() {
    let project = Project::new();
    let elsewhere = tempfile::tempdir_in(project.root().parent().expect("the project has a parent")).expect("tempdir");
    let project_name = project.root().file_name().expect("the project has a name");
    let elsewhere_name = elsewhere.path().file_name().expect("the directory has a name");
    let load = |selector: &str| {
        let config = project
            .load(&skip_rule(selector))
            .unwrap_or_else(|err| panic!("{selector} is refused: {err}"));
        Classifier::new(config)
    };

    // Into the project from outside it, and out of it and back.
    for into_project in [
        elsewhere.path().join("..").join(project_name),
        project.root().join("..").join(project_name),
    ] {
        let selector = format!("file:literal:{}", path_str(&into_project.join("app").join("foo.py")));
        let classifier = load(&selector);
        assert_eq!(
            classify(&classifier, &project, "app/foo.py", None).exec(),
            ExecDecision::Skip,
            "{selector} does not select the project file it names"
        );
        assert_eq!(
            classify(&classifier, &project, "app/bar.py", None).exec(),
            ExecDecision::Trace,
            "{selector} selected app/bar.py"
        );
    }

    // Out of the project into another directory.
    let outside_file = path_str(&elsewhere.path().join("lib").join("outside.py"));
    let out_of_project = project.root().join("..").join(elsewhere_name).join("lib").join("outside.py");
    let selector = format!("file:literal:{}", path_str(&out_of_project));
    let classifier = load(&selector);
    assert_eq!(
        classifier.classify(&ScopeQuery::new(&outside_file)).exec(),
        ExecDecision::Skip,
        "{selector} does not select the file it names"
    );
    assert_eq!(
        classify(&classifier, &project, "lib/outside.py", None).exec(),
        ExecDecision::Trace,
        "{selector} selected lib/outside.py inside the project"
    );
}

#[test]
fn literal_and_regex_file_selectors_keep_their_match_type() {
    let project = Project::new();
    let classifier = project.classifier(
        r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "file:literal:app/[ab].py"
exec = "skip"

[[scope.rules]]
selector = "file:regex:^lib/[a-z]+[.]py$"
exec = "skip"
"#,
    );
    let exec = |relative: &str| classify(&classifier, &project, relative, None).exec();
    assert_eq!(exec("app/[ab].py"), ExecDecision::Skip);
    assert_eq!(exec("app/a.py"), ExecDecision::Trace, "a literal is not a glob");
    assert_eq!(exec("lib/os.py"), ExecDecision::Skip);
    assert_eq!(exec("lib/os_path.py"), ExecDecision::Trace);
}

// EXPECTED FAILURE (strict). Everything after a selector's second colon is
// its pattern, so `file:literal:glob:x.py` names a file called `glob:x.py`.
// The loader strips a leading `glob:` from a `file:` pattern and matches the
// rest, so the selector picks `x.py` instead.
//
// `should_panic` is pinned to the unique message of the property assertion,
// so the test stays green only while the defect is present:
// * fixed: nothing panics, and libtest fails it ("did not panic");
// * fixture broken: the panic message differs, and libtest fails it.
// When the defect is fixed, remove `should_panic` and keep the assertions.
#[test]
#[should_panic(expected = "DEFECT STILL PRESENT: a file selector's pattern lost its leading `glob:`")]
fn expected_failure_everything_after_the_second_colon_is_the_file_pattern() {
    let project = Project::new();
    let classifier = project.classifier(&format!(
        r#"{TRACE_ALL}
[[scope.rules]]
selector = 'file:literal:glob:x.py'
exec = "skip"

[[scope.rules]]
selector = 'file:literal:y.py'
exec = "skip"
"#
    ));
    // Fixture: a literal file selector selects the file it names.
    assert_eq!(
        classify(&classifier, &project, "y.py", None).exec(),
        ExecDecision::Skip,
        "fixture: file:literal:y.py selects y.py"
    );
    // The property.
    assert_eq!(
        classify(&classifier, &project, "x.py", None).exec(),
        ExecDecision::Trace,
        "DEFECT STILL PRESENT: a file selector's pattern lost its leading `glob:`"
    );
}

#[test]
fn module_names_are_derived_from_python_package_paths() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let module = |relative: &str| classify(&classifier, &project, relative, None).module_name().map(str::to_owned);
    assert_eq!(module("app/__init__.py").as_deref(), Some("app"));
    assert_eq!(module("app/v2/mod3.py").as_deref(), Some("app.v2.mod3"));
    assert_eq!(module("app/my-mod.py"), None, "not a dotted identifier");
    assert_eq!(module("__init__.py"), None);

    assert_eq!(module_from_relative(""), None);
}

/// Two filters in one project's `.codetracer/`, loaded in order.
fn chain(project: &Project, bodies: [&str; 2]) -> Classifier {
    let paths: Vec<PathBuf> = bodies
        .iter()
        .enumerate()
        .map(|(index, body)| project.filter(&format!("filter-{index}.toml"), &filter_body(&format!("chain-{index}"), body)))
        .collect();
    Classifier::new(TraceFilterConfig::from_paths(&paths).expect("chain loads"))
}

/// An earlier filter: its rule for `app.auth` allows the `user_id` argument.
const EARLIER_ALLOWS_USER_ID: &str = r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.auth"

[[scope.rules.value_patterns]]
selector = "arg:literal:user_id"
action = "allow"
"#;

/// A later filter's `[scope]` default never reaches a value that a pattern
/// of an earlier filter's rule matches.
#[test]
fn a_later_filters_default_does_not_reach_a_value_an_earlier_pattern_matches() {
    let project = Project::new();
    let classifier = chain(
        &project,
        [
            EARLIER_ALLOWS_USER_ID,
            "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"redact\"",
        ],
    );
    let resolution = classify(&classifier, &project, "app/auth.py", Some("login"));
    let policy = resolution.value_policy();
    assert_eq!(policy.default_action(), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Arg, "user_id"), ValueAction::Allow);
    assert_eq!(policy.decide(ValueKind::Arg, "password"), ValueAction::Redact);
}

// EXPECTED FAILURE (strict). The same rule holds for a later `[scope]`
// default of `drop`, but when the composed value default is `drop`,
// `classify` discards the value patterns of the filters before the one that
// stated it, so the later default reaches `user_id` and drops it.
//
// `should_panic` is pinned to the unique message of the property assertion,
// so the test stays green only while the defect is present:
// * fixed: nothing panics, and libtest fails it ("did not panic");
// * fixture broken: the panic message differs, and libtest fails it.
// When the defect is fixed, remove `should_panic` and keep the assertions.
#[test]
#[should_panic(expected = "DEFECT STILL PRESENT: a later drop default reached a value an earlier filter's pattern matches")]
fn expected_failure_a_later_drop_default_does_not_reach_a_value_an_earlier_pattern_matches() {
    let project = Project::new();
    let classifier = chain(
        &project,
        [
            EARLIER_ALLOWS_USER_ID,
            "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"drop\"",
        ],
    );
    let resolution = classify(&classifier, &project, "app/auth.py", Some("login"));
    let policy = resolution.value_policy();
    // Fixture: the later filter's default applies to a value no pattern names.
    assert_eq!(policy.default_action(), ValueAction::Drop, "fixture: the composed value default is drop");
    assert_eq!(
        policy.decide(ValueKind::Arg, "password"),
        ValueAction::Drop,
        "fixture: an unnamed value is dropped"
    );
    // The property.
    assert_eq!(
        policy.decide(ValueKind::Arg, "user_id"),
        ValueAction::Allow,
        "DEFECT STILL PRESENT: a later drop default reached a value an earlier filter's pattern matches"
    );
}

/// A rule's `drop` value default leaves the rule's own patterns in force,
/// whatever `[scope]` default a later filter states.
#[test]
fn a_rules_own_patterns_survive_its_drop_value_default() {
    let project = Project::new();
    let classifier = chain(
        &project,
        [
            r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app.auth"
value_default = "drop"

[[scope.rules.value_patterns]]
selector = "arg:literal:user_id"
action = "allow"
"#,
            "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"redact\"",
        ],
    );
    let resolution = classify(&classifier, &project, "app/auth.py", Some("login"));
    let policy = resolution.value_policy();
    assert_eq!(policy.default_action(), ValueAction::Drop);
    assert_eq!(policy.decide(ValueKind::Arg, "user_id"), ValueAction::Allow);
    assert_eq!(policy.decide(ValueKind::Arg, "password"), ValueAction::Drop);
}
