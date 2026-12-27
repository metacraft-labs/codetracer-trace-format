//! The selector grammar, `<kind>:[<match_type>:]<pattern>`, and how each match
//! type compares a candidate.

use codetracer_trace_filter::{MatchType, Selector, SelectorKind};

/// Every selector kind with the token the grammar spells it with.
const KINDS: [(SelectorKind, &str); 8] = [
    (SelectorKind::Package, "pkg"),
    (SelectorKind::File, "file"),
    (SelectorKind::Object, "obj"),
    (SelectorKind::Local, "local"),
    (SelectorKind::Global, "global"),
    (SelectorKind::Arg, "arg"),
    (SelectorKind::Return, "ret"),
    (SelectorKind::Attr, "attr"),
];

fn parse(raw: &str) -> Selector {
    Selector::parse(raw, &[]).unwrap_or_else(|err| panic!("'{raw}' should parse: {err}"))
}

#[test]
fn every_kind_token_parses_and_is_reported_verbatim() {
    for (kind, token) in KINDS {
        let raw = format!("{token}:name");
        let selector = parse(&raw);
        assert_eq!(selector.kind(), kind, "kind of '{raw}'");
        assert_eq!(selector.raw(), raw, "the original selector string is kept");
        assert_eq!(selector.pattern(), "name");
        assert_eq!(kind.token(), token);
        assert_eq!(kind.to_string(), token, "a kind displays as its token");
    }
}

#[test]
fn tier_one_kinds_select_scopes_and_tier_two_kinds_select_values() {
    for (kind, token) in KINDS {
        let scope_kind = matches!(token, "pkg" | "file" | "obj");
        assert_eq!(kind.is_scope_kind(), scope_kind, "'{token}' is a scope kind");
        assert_eq!(kind.is_value_kind(), !scope_kind, "'{token}' is a value kind");
    }
}

#[test]
fn an_explicit_glob_match_type_is_accepted() {
    let selector = parse("pkg:glob:app.*");
    assert_eq!(selector.match_type(), MatchType::Glob);
    assert_eq!(selector.pattern(), "app.*");
    assert!(selector.matches("app.core"));
    assert!(!selector.matches("vendor.core"));
}

#[test]
fn a_glob_star_stays_within_one_path_segment() {
    let one_level = parse("file:app/*.py");
    assert!(one_level.matches("app/foo.py"));
    assert!(!one_level.matches("app/sub/foo.py"), "`*` must not cross a `/`");

    let any_depth = parse("file:app/**/*.py");
    assert!(any_depth.matches("app/sub/foo.py"));
    assert!(any_depth.matches("app/sub/deeper/foo.py"));
}

#[test]
fn glob_matching_is_case_sensitive() {
    let selector = parse("pkg:App.*");
    assert!(selector.matches("App.Views"));
    assert!(!selector.matches("app.views"));
}

#[test]
fn a_literal_pattern_is_an_exact_case_sensitive_comparison() {
    let selector = parse("local:literal:token");
    assert!(selector.matches("token"));
    assert!(!selector.matches("token_id"), "a literal is not a prefix match");
    assert!(!selector.matches("api_token"));
    assert!(!selector.matches("Token"));
}
