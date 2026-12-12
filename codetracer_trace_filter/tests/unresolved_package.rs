//! A scope whose package is unknown fails closed (SEC-749; spec § 4
//! "Evaluation order"): no `pkg:` rule decides its execution, but every
//! `pkg:` rule's value settings apply to it, and the strictest action wins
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

/// Only `pkg:` rules are floors: a `file:` or `obj:` rule that does not
/// match the scope contributes nothing, also when its package is unknown.
#[test]
fn a_non_matching_file_or_obj_rule_is_not_a_floor() {
    let classifier = classifier(&format!(
        "{ALLOW_ALL}
[[scope.rules]]
selector = \"file:glob:/elsewhere/**\"
value_default = \"drop\"

[[scope.rules]]
selector = \"obj:literal:other.handler\"
value_default = \"drop\"
"
    ));
    let resolution = classifier.classify(&ScopeQuery::new(OUTSIDE).with_qualname("migrate"));
    assert!(resolution.module_unresolved());
    assert_eq!(resolution.value_policy().decide(ValueKind::Local, "secret"), ValueAction::Allow);
    assert_eq!(resolution.value_policy().default_action(), ValueAction::Allow);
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
