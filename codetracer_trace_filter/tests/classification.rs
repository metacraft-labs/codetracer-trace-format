//! Classifying a scope: how it is identified (module, code object, paths),
//! which rules match it, and the value policy that results.

mod common;

use codetracer_trace_filter::engine::{is_valid_module_name, module_from_relative};
use codetracer_trace_filter::{Classifier, ErrorCode, ExecDecision, ScopeQuery, TraceFilterConfig, ValueAction, ValueKind};
use common::{classify, filter_body, path_str, toml_string, Project};
use std::path::PathBuf;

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

/// A Windows path keeps its drive, and every `\` becomes one `/`: `C:\x` is
/// `C:/x`, never `C://x`. Only Windows reads `C:` as a drive; elsewhere
/// `C:\x` is a single file name.
#[cfg(windows)]
#[test]
fn a_windows_absolute_path_has_one_slash_after_the_drive() {
    use codetracer_trace_filter::engine::normalise_to_posix;
    use std::path::Path;

    let classifier = Project::new().classifier(TRACE_ALL);
    let cases = [
        (r"C:\x", "C:/x"),
        (r"C:\Users\dev\app\foo.py", "C:/Users/dev/app/foo.py"),
        (r"C:\", "C:/"),
    ];
    for (filename, posix) in cases {
        assert_eq!(normalise_to_posix(Path::new(filename)).as_deref(), Some(posix), "{filename}");
        let resolution = classifier.classify(&ScopeQuery::new(filename));
        assert_eq!(resolution.absolute_path(), Some(posix), "{filename}");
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

/// A hint of only whitespace names no package either, so the module still
/// comes from the path. Any other hint is kept as given, even one that is not
/// a well-formed package name: that check is the recorder's.
#[test]
fn a_blank_module_hint_is_ignored() {
    let project = Project::new();
    let classifier = project.classifier(TRACE_ALL);
    let file = path_str(&project.source("app/foo.py"));
    for blank in [" ", "\t", " \n "] {
        let resolution = classifier.classify(&ScopeQuery::new(&file).with_qualname("run").with_module_hint(blank));
        assert_eq!(resolution.module_name(), Some("app.foo"), "hint {blank:?}");
        assert_eq!(resolution.object_name(), Some("app.foo.run"), "hint {blank:?}");
    }
    let kept = classifier.classify(&ScopeQuery::new(&file).with_qualname("run").with_module_hint("a..b"));
    assert_eq!(kept.module_name(), Some("a..b"), "a hint that is not blank is kept as given");
}

/// The hint is the recorder's `pkg` identity (spec § 10), named the way the
/// recorder names its packages: a Ruby gem name may hold `-`.
#[test]
fn a_module_hint_that_is_not_a_dotted_identifier_is_the_pkg_identity() {
    let project = Project::new();
    let classifier = project.classifier(&skip_rule("pkg:rack-test"));
    let file = path_str(&project.source("lib/rack/test.rb"));
    let resolution = classifier.classify(&ScopeQuery::new(&file).with_qualname("get").with_module_hint("rack-test"));
    assert_eq!(resolution.module_name(), Some("rack-test"));
    assert_eq!(resolution.object_name(), Some("rack-test.get"));
    assert_eq!(resolution.exec(), ExecDecision::Skip, "the gem's `pkg` rule applies");
    assert_eq!(resolution.matched_rule_index(), Some(0));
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

/// A file outside every project has no project-relative path, so no module
/// name is derived from one. An inline filter (the builtin default is one)
/// has no project root, so it must not make the file's absolute path relative
/// to nothing: the file keeps the identity it has without the inline filter.
#[test]
fn a_file_outside_every_project_has_no_relative_path_or_module_even_after_an_inline_filter() {
    let project = Project::new();
    let builtin = filter_body("builtin", TRACE_ALL);
    let inline = [("builtin-default", builtin.as_str())];
    let project_filter = project.filter("trace-filter.toml", &filter_body("project", TRACE_ALL));
    let chains = [
        (
            "the project's filter alone",
            TraceFilterConfig::from_paths(std::slice::from_ref(&project_filter)),
        ),
        ("an inline filter alone", TraceFilterConfig::from_inline_and_paths(&inline, &[])),
        (
            "an inline filter, then the project's",
            TraceFilterConfig::from_inline_and_paths(&inline, std::slice::from_ref(&project_filter)),
        ),
    ];
    // Classification reads no file system, so the file need not exist. Every
    // segment of the path is an identifier, so a module name made from the
    // whole path (`usr.lib.python3.os`) would pass as a valid one.
    let stdlib_module = "/usr/lib/python3/os.py";
    for (chain, config) in chains {
        let classifier = Classifier::new(config.expect("chain loads"));
        let resolution = classifier.classify(&ScopeQuery::new(stdlib_module).with_qualname("getcwd"));
        assert_eq!(resolution.relative_path(), None, "{chain}: the file is outside every project");
        assert_eq!(resolution.module_name(), None, "{chain}: no module is derived from the path");
        assert_eq!(
            resolution.object_name(),
            Some("getcwd"),
            "{chain}: the object is named by its qualname alone"
        );
        assert_eq!(
            resolution.absolute_path(),
            Some(stdlib_module),
            "{chain}: the absolute path still names the file"
        );
    }
}

/// A `file:` selector may be an absolute path. An inline filter has no project
/// root to make it relative to, so it selects the file at that path, whether
/// or not a project's filter follows it.
#[test]
fn an_absolute_file_selector_in_an_inline_filter_selects_its_file_outside_every_project() {
    let project = Project::new();
    let project_filter = project.filter("trace-filter.toml", &filter_body("project", TRACE_ALL));
    for selector in [
        "file:/opt/tools/deploy.py",
        "file:literal:/opt/tools/deploy.py",
        "file:glob:/opt/tools/**",
    ] {
        let builtin = filter_body("builtin", &skip_rule(selector));
        let inline = [("builtin-default", builtin.as_str())];
        let chains = [
            ("an inline filter alone", TraceFilterConfig::from_inline_and_paths(&inline, &[])),
            (
                "an inline filter, then the project's",
                TraceFilterConfig::from_inline_and_paths(&inline, std::slice::from_ref(&project_filter)),
            ),
        ];
        for (chain, config) in chains {
            let classifier = Classifier::new(config.expect("chain loads"));
            let exec = |file: &str| classifier.classify(&ScopeQuery::new(file)).exec();
            assert_eq!(exec("/opt/tools/deploy.py"), ExecDecision::Skip, "{selector}, {chain}: selects its file");
            assert_eq!(exec("/opt/other/deploy.py"), ExecDecision::Trace, "{selector}, {chain}: selects no other");
        }
    }
}

/// A file outside every project is matched by its absolute path, with or
/// without an inline filter in the chain, never by a path made relative to
/// the inline filter's empty root.
#[test]
fn file_selectors_see_a_file_outside_every_project_by_its_absolute_path() {
    let project = Project::new();
    let builtin = filter_body("builtin", TRACE_ALL);
    let inline = [("builtin-default", builtin.as_str())];
    let project_filter = project.filter("trace-filter.toml", &filter_body("project", &skip_rule("file:regex:^/opt/tools/")));
    let chains = [
        (
            "the project's filter alone",
            TraceFilterConfig::from_paths(std::slice::from_ref(&project_filter)),
        ),
        (
            "an inline filter, then the project's",
            TraceFilterConfig::from_inline_and_paths(&inline, std::slice::from_ref(&project_filter)),
        ),
    ];
    for (chain, config) in chains {
        let classifier = Classifier::new(config.expect("chain loads"));
        let exec = |file: &str| classifier.classify(&ScopeQuery::new(file)).exec();
        assert_eq!(exec("/opt/tools/deploy.py"), ExecDecision::Skip, "{chain}");
        assert_eq!(exec("/srv/opt/tools/deploy.py"), ExecDecision::Trace, "{chain}");
    }
}

/// A relative file name has no root, so an inline filter's empty root still
/// takes it as relative: only absolute paths are outside its reach.
#[test]
fn an_inline_filter_still_takes_a_relative_file_name_as_relative() {
    let builtin = filter_body("builtin", TRACE_ALL);
    let config = TraceFilterConfig::from_inline_and_paths(&[("builtin-default", builtin.as_str())], &[]).expect("filter loads");
    let classifier = Classifier::new(config);

    let relative = classifier.classify(&ScopeQuery::new("app/foo.py"));
    assert_eq!(relative.relative_path(), Some("app/foo.py"));
    assert_eq!(relative.module_name(), Some("app.foo"));

    let frozen = classifier.classify(&ScopeQuery::new("<frozen importlib._bootstrap>"));
    assert_eq!(frozen.relative_path(), Some("<frozen importlib._bootstrap>"));
    assert_eq!(frozen.module_name(), None, "not a dotted identifier");
}

/// The shape of the Python recorder's builtin default: its secret redaction
/// hangs off a rule that selects every package.
const SECRET_REDACTING_BUILTIN: &str = r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:glob:*"

[[scope.rules.value_patterns]]
selector = 'local:regex:(?i).*(pass(word)?|token|secret).*'
action = "redact"
"#;

/// The classifier derives no module for a file outside every project, so a
/// recorder whose redaction hangs off `pkg:` rules names the module itself and
/// classifies again with it as the module hint. The Python recorder does so
/// from the file's package layout, which yields at least the file's stem. The
/// builtin's redaction then reaches the file.
#[test]
fn a_secret_in_a_file_outside_every_project_is_redacted_through_the_module_hint() {
    let project = Project::new();
    let builtin = filter_body("builtin", SECRET_REDACTING_BUILTIN);
    let project_filter = project.filter("trace-filter.toml", &filter_body("project", TRACE_ALL));
    let config = TraceFilterConfig::from_inline_and_paths(&[("builtin-default", builtin.as_str())], &[project_filter]).expect("chain loads");
    let classifier = Classifier::new(config);
    let tool = "/opt/tools/deploy.py";

    let first = classifier.classify(&ScopeQuery::new(tool).with_qualname("main"));
    assert_eq!(first.relative_path(), None, "the file is outside every project");
    assert_eq!(first.module_name(), None, "so the classifier derives no module for it");

    let resolution = classifier.classify(&ScopeQuery::new(tool).with_qualname("main").with_module_hint("deploy"));
    let policy = resolution.value_policy();
    assert_eq!(
        policy.decide(ValueKind::Local, "password"),
        ValueAction::Redact,
        "the builtin redacts the secret"
    );
    assert_eq!(
        policy.decide(ValueKind::Local, "api_token"),
        ValueAction::Redact,
        "the builtin redacts the secret"
    );
    assert_eq!(policy.decide(ValueKind::Local, "user"), ValueAction::Allow);
    assert_eq!(resolution.module_name(), Some("deploy"));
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

/// Everything after a selector's second colon is its pattern, so a `file:`
/// pattern may itself begin with `glob:`: `file:literal:glob:x.py` names a
/// file called `glob:x.py`, not `x.py`.
#[test]
fn everything_after_the_second_colon_is_the_file_pattern() {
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
    let exec = |relative: &str| classify(&classifier, &project, relative, None).exec();
    // Fixture: a literal file selector selects the file it names.
    assert_eq!(exec("y.py"), ExecDecision::Skip, "fixture: file:literal:y.py selects y.py");
    assert_eq!(exec("x.py"), ExecDecision::Trace, "file:literal:glob:x.py does not select x.py");
    assert_eq!(exec("glob:x.py"), ExecDecision::Skip, "file:literal:glob:x.py selects glob:x.py");
}

/// The same holds for the `glob` match type: the pattern of
/// `file:glob:glob:app/*.py` is `glob:app/*.py`, so it selects the files of a
/// directory called `glob:app`, not those of `app`.
#[test]
fn a_glob_file_pattern_keeps_a_leading_glob() {
    let project = Project::new();
    let classifier = project.classifier(&skip_rule("file:glob:glob:app/*.py"));
    let exec = |relative: &str| classify(&classifier, &project, relative, None).exec();
    assert_eq!(
        exec("app/foo.py"),
        ExecDecision::Trace,
        "file:glob:glob:app/*.py does not select app/foo.py"
    );
    assert_eq!(
        exec("glob:app/foo.py"),
        ExecDecision::Skip,
        "file:glob:glob:app/*.py selects glob:app/foo.py"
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
