//! A scope whose package is unknown fails closed (SEC-749; spec § 4
//! "Evaluation order" step 6): no `pkg:` rule decides its execution, nor
//! does an `obj:` rule that does not match its bare qualname, but the value
//! settings of all those rules apply to it, and the strictest action wins
//! (`Allow` < `Redact` < `Drop`). A scope whose package is known is
//! classified exactly as before.
//!
//! The package is unknown when the caller passes no usable module hint and
//! the file is outside every project (an inline filter has no project root),
//! so no module name is derived from its path. Classification reads no file
//! system, so the files need not exist.

use codetracer_trace_filter::{Classifier, ExecDecision, ScopeQuery, TraceFilterConfig, ValueAction, ValueKind};

/// A file outside every project: no module name comes from its path.
const OUTSIDE: &str = "/srv/app/myapp/migrations/0001_initial.py";

fn classifier(body: &str) -> Classifier {
    let filter = format!("[meta]\nname = \"sec749\"\nversion = 1\n\n{body}");
    let config = TraceFilterConfig::from_inline_and_paths(&[("sec749", filter.as_str())], &[]).expect("filter loads");
    Classifier::new(config)
}

const ALLOW_ALL: &str = "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"allow\"\n";

#[test]
fn an_unevaluable_pkg_rule_still_applies_its_value_default() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}\n[[scope.rules]]\nselector = \"pkg:glob:myapp.migrations.*\"\nvalue_default = \"redact\"\n"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("migrate"));
    assert_eq!(resolution.module_name(), None, "no module name is derived from the path");
    assert!(resolution.module_unresolved(), "the resolution reports the unknown package");
    assert_eq!(
        resolution.value_policy().decide(ValueKind::Local, "secret"),
        ValueAction::Redact,
        "the pkg: rule's redaction applies to a scope whose package is unknown"
    );
    assert_eq!(resolution.value_policy().default_action(), ValueAction::Redact, "and so does its default");
}

#[test]
fn an_unevaluable_pkg_rule_applies_its_patterns_and_the_strictest_action_wins() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"pkg:literal:myapp.auth\"

[[scope.rules.value_patterns]]
selector = \"arg:literal:password\"
action = \"redact\"

[[scope.rules]]
selector = \"pkg:literal:myapp.vault\"

[[scope.rules.value_patterns]]
selector = \"arg:literal:password\"
action = \"drop\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE));
    let policy = resolution.value_policy();
    assert_eq!(
        policy.decide(ValueKind::Arg, "password"),
        ValueAction::Drop,
        "both rules might match: the stricter action wins"
    );
    assert_eq!(
        policy.decide(ValueKind::Arg, "user"),
        ValueAction::Allow,
        "a value no rule names keeps the default"
    );
    assert_eq!(policy.default_action(), ValueAction::Allow, "neither rule states a value default");
}

/// The same two rules in the other order: the strictest action wins, not
/// the last rule's.
#[test]
fn the_strictest_action_wins_whatever_the_rule_order() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"pkg:literal:myapp.vault\"

[[scope.rules.value_patterns]]
selector = \"arg:literal:password\"
action = \"drop\"

[[scope.rules]]
selector = \"pkg:literal:myapp.auth\"

[[scope.rules.value_patterns]]
selector = \"arg:literal:password\"
action = \"redact\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE));
    assert_eq!(resolution.value_policy().decide(ValueKind::Arg, "password"), ValueAction::Drop);
}

/// A `file:` rule is tested against the scope's path, which is known, so a
/// `file:` rule that does not match contributes nothing, also when the
/// scope's package is unknown.
#[test]
fn a_non_matching_file_rule_is_not_a_floor() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"file:glob:/elsewhere/**\"
value_default = \"drop\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("migrate"));
    assert!(resolution.module_unresolved());
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "secret"), ValueAction::Allow);
    assert_eq!(resolution.value_policy().default_action(), ValueAction::Allow);
}

/// With the module unknown, the scope's `obj:` name is its bare qualname, so
/// an `obj:` rule written for a module-qualified name cannot be tested
/// against it. Its value settings apply as a floor.
#[test]
fn an_obj_rule_on_a_module_qualified_name_is_a_floor() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"obj:glob:myapp.billing.*\"
exec = \"skip\"
value_default = \"drop\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("charge"));
    assert!(resolution.module_unresolved());
    assert_eq!(resolution.object_name(), Some("charge"));
    assert_eq!(resolution.exec(), ExecDecision::Trace, "a floor decides nothing about execution");
    assert_eq!(resolution.matched_rule_index(), None);
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "card"), ValueAction::Drop);
    assert_eq!(resolution.value_policy().default_action(), ValueAction::Drop);

    // With the module known the rule is tested as written.
    let billing = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("charge").with_module_hint("myapp.billing"));
    assert_eq!(billing.exec(), ExecDecision::Skip);
    assert_eq!(billing.value_policy().decide(ValueKind::Local, "card"), ValueAction::Drop);
    let other = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("charge").with_module_hint("tools.report"));
    assert_eq!(other.exec(), ExecDecision::Trace);
    assert_eq!(other.value_policy().decide(ValueKind::Local, "card"), ValueAction::Allow);
}

/// An `obj:` rule that matches the bare qualname applies normally: it is a
/// matching rule (it decides execution too), not a floor.
#[test]
fn an_obj_rule_matching_the_bare_qualname_applies_normally() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"obj:literal:migrate\"
exec = \"skip\"
value_default = \"redact\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("migrate"));
    assert!(resolution.module_unresolved());
    assert_eq!(resolution.exec(), ExecDecision::Skip, "the rule matched");
    assert!(resolution.matched_rule_index().is_some());
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "x"), ValueAction::Redact);
}

/// An `obj:` floor never widens: a permissive one leaves a stricter own
/// decision as it is.
#[test]
fn an_obj_floor_never_relaxes_a_value() {
    let classifier = classifier(
        "[scope]
default_exec = \"trace\"
default_value_action = \"redact\"

[[scope.rules]]
selector = \"obj:glob:myapp.public.*\"
value_default = \"allow\"
",
    );
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("show"));
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "x"), ValueAction::Redact);
}

#[test]
fn an_unevaluable_pkg_rule_never_relaxes_a_value() {
    let classifier = classifier(
        "[scope]
default_exec = \"trace\"
default_value_action = \"redact\"

[[scope.rules]]
selector = \"pkg:glob:*\"
value_default = \"allow\"

[[scope.rules.value_patterns]]
selector = \"local:literal:token\"
action = \"allow\"
",
    );
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE));
    let policy = resolution.value_policy();
    assert_eq!(policy.decide(ValueKind::Local, "token"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Local, "other"), ValueAction::Redact);
    assert_eq!(policy.default_action(), ValueAction::Redact);
}

#[test]
fn an_unevaluable_pkg_rule_does_not_decide_execution() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}\n[[scope.rules]]\nselector = \"pkg:glob:*\"\nexec = \"skip\"\nvalue_default = \"redact\"\n"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE));
    assert_eq!(resolution.exec(), ExecDecision::Trace, "exec is unchanged for an unknown package");
    assert_eq!(resolution.matched_rule_index(), None, "the rule did not match the scope");
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "x"), ValueAction::Redact);
}

/// Negative control: with a module hint the package is known, the rules are
/// tested against it as written, and a rule for another package does not
/// apply.
#[test]
fn a_known_package_is_classified_as_written() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}\n[[scope.rules]]\nselector = \"pkg:glob:myapp.migrations.*\"\nvalue_default = \"redact\"\n"
    ));
    let other = classifier.classify(&ScopeQuery::new(OUTSIDE).with_module_hint("tools.report"));
    assert!(!other.module_unresolved());
    assert_eq!(other.value_policy().decide(ValueKind::Local, "secret"), ValueAction::Allow);
    assert_eq!(other.value_policy().default_action(), ValueAction::Allow);

    let migration = classifier.classify(&ScopeQuery::new(OUTSIDE).with_module_hint("myapp.migrations.0001_initial"));
    assert!(!migration.module_unresolved());
    assert_eq!(migration.value_policy().decide(ValueKind::Local, "secret"), ValueAction::Redact);
}

#[test]
fn a_blank_module_hint_leaves_the_package_unknown() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}\n[[scope.rules]]\nselector = \"pkg:literal:myapp\"\nvalue_default = \"drop\"\n"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_module_hint("  "));
    assert!(resolution.module_unresolved());
    assert_eq!(resolution.value_policy().decide(ValueKind::Global, "g"), ValueAction::Drop);
}

/// The shape of the Python recorder's builtin default, whose secret
/// redaction hangs off a rule that selects every package: it reaches a file
/// whose package is unknown when the recorder supplies no hint.
#[test]
fn the_builtin_secret_redaction_reaches_a_scope_with_no_known_package() {
    let classifier = classifier(
        r#"[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:glob:*"

[[scope.rules.value_patterns]]
selector = 'local:regex:(?i).*(pass(word)?|token|secret).*'
action = "redact"
"#,
    );
    let resolution = classifier.classify(&ScopeQuery::new("/opt/tools/deploy-tool.py").with_qualname("main"));
    assert!(resolution.module_unresolved());
    let policy = resolution.value_policy();
    assert_eq!(policy.decide(ValueKind::Local, "password"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Local, "api_token"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Local, "user"), ValueAction::Allow);
}

/// A return value is named after its code object: the bare qualname when the
/// module is unknown. A `ret:` pattern written for the module-qualified name
/// cannot be tested against it, so its action applies too.
#[test]
fn a_module_qualified_ret_pattern_applies_when_the_module_is_unknown() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"file:glob:/srv/**\"

[[scope.rules.value_patterns]]
selector = \"ret:glob:myapp.billing.*.token\"
action = \"redact\"
"
    ));
    let unknown = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("Account.token"));
    assert!(unknown.module_unresolved());
    assert_eq!(unknown.value_policy().decide(ValueKind::Return, "Account.token"), ValueAction::Redact);

    // With the module known the pattern is tested as written.
    let known = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("Account.token").with_module_hint("myapp.billing"));
    assert!(!known.module_unresolved());
    let policy = known.value_policy();
    assert_eq!(policy.decide(ValueKind::Return, "myapp.billing.Account.token"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Return, "myapp.billing.Account.other"), ValueAction::Allow);
}

/// The same holds for the `ret:` patterns of a rule that could not be
/// evaluated (a floor).
#[test]
fn a_floors_ret_pattern_applies_to_a_return_value_when_the_module_is_unknown() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"pkg:glob:myapp.*\"

[[scope.rules.value_patterns]]
selector = \"ret:glob:myapp.vault.*\"
action = \"drop\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("read_key"));
    assert_eq!(resolution.value_policy().decide(ValueKind::Return, "read_key"), ValueAction::Drop);
}

/// Only `ret:` patterns are matched against a qualified name. Other value
/// patterns name plain identifiers and behave as before, and a `ret:`
/// pattern that matches the name decides as before.
#[test]
fn only_ret_patterns_count_as_possibly_matching() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"file:glob:/srv/**\"

[[scope.rules.value_patterns]]
selector = \"local:literal:token\"
action = \"redact\"

[[scope.rules.value_patterns]]
selector = \"ret:literal:compute\"
action = \"redact\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("compute"));
    let policy = resolution.value_policy();
    assert_eq!(policy.decide(ValueKind::Local, "user"), ValueAction::Allow);
    assert_eq!(policy.decide(ValueKind::Local, "token"), ValueAction::Redact);
    assert_eq!(policy.decide(ValueKind::Return, "compute"), ValueAction::Redact);
}

/// A permissive `ret:` pattern never widens a stricter decision.
#[test]
fn an_allow_ret_pattern_never_relaxes_a_return_value() {
    let classifier = classifier(
        "[scope]
default_exec = \"trace\"
default_value_action = \"redact\"

[[scope.rules]]
selector = \"file:glob:/srv/**\"

[[scope.rules.value_patterns]]
selector = \"ret:glob:myapp.public.*\"
action = \"allow\"
",
    );
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("show"));
    assert_eq!(resolution.value_policy().decide(ValueKind::Return, "show"), ValueAction::Redact);
}

#[test]
fn stricter_orders_allow_redact_drop() {
    use ValueAction::{Allow, Drop, Redact};
    for (a, b, expected) in [
        (Allow, Allow, Allow),
        (Allow, Redact, Redact),
        (Redact, Allow, Redact),
        (Redact, Drop, Drop),
        (Drop, Allow, Drop),
        (Drop, Redact, Drop),
    ] {
        assert_eq!(a.stricter(b), expected, "{a:?} vs {b:?}");
    }
}
