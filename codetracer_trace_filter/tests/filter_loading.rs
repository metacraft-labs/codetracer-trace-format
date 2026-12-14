//! Loading a filter chain: the `[meta]`, `[scope]` and `[io]` tables, how the
//! defaults of several filters compose, how errors are reported, and the
//! provenance summary written into trace metadata.

mod common;

use codetracer_trace_filter::loader::{detect_project_root, normalize_glob_pattern};
use codetracer_trace_filter::{
    Classifier, ErrorCode, ExecDirective, FilterError, FilterSummary, IoConfig, IoStream, TraceFilterConfig, ValueAction, ValueKind,
};
use common::{classify, filter_body, meta, Project};
use std::path::{Path, PathBuf};

/// A `[scope]` table stating both defaults.
fn scope(exec: &str, value: &str) -> String {
    format!("[scope]\ndefault_exec = \"{exec}\"\ndefault_value_action = \"{value}\"\n")
}

/// Load a chain of inline filters, in order, labelled `f0`, `f1`, ...
fn inline_chain(bodies: &[String]) -> Result<TraceFilterConfig, FilterError> {
    let labels: Vec<String> = (0..bodies.len()).map(|index| format!("f{index}")).collect();
    let inline: Vec<(&str, &str)> = labels.iter().zip(bodies).map(|(label, body)| (label.as_str(), body.as_str())).collect();
    TraceFilterConfig::from_inline_and_paths(&inline, &[])
}

/// Load one inline filter whose `[meta]` table is `meta_table`.
fn with_meta(meta_table: &str) -> Result<TraceFilterConfig, FilterError> {
    inline_chain(&[format!("{}\n\n{}", meta_table.trim(), scope("trace", "allow"))])
}

/// Load one inline filter holding the `[io]` table `io_table`.
fn with_io(io_table: &str) -> Result<TraceFilterConfig, FilterError> {
    inline_chain(&[format!("{}{}\n\n{}", meta("io"), io_table.trim(), scope("trace", "allow"))])
}

#[test]
fn drop_is_a_value_action_for_defaults_rules_and_patterns() {
    let project = Project::new();
    let config = project
        .load(
            r#"
[scope]
default_exec = "trace"
default_value_action = "drop"

[[scope.rules]]
selector = "pkg:app.*"
value_default = "allow"

[[scope.rules]]
selector = "pkg:app.hidden"
value_default = "drop"

[[scope.rules]]
selector = "pkg:app.open"

[[scope.rules.value_patterns]]
selector = "local:literal:secret"
action = "drop"
"#,
        )
        .expect("filter loads");
    assert_eq!(config.default_value_action(), ValueAction::Drop);

    let classifier = Classifier::new(config);
    let elsewhere = classify(&classifier, &project, "lib/util.py", None);
    assert_eq!(elsewhere.value_policy().default_action(), ValueAction::Drop);

    let hidden = classify(&classifier, &project, "app/hidden.py", None);
    assert_eq!(hidden.value_policy().default_action(), ValueAction::Drop);

    let open = classify(&classifier, &project, "app/open.py", None);
    assert_eq!(open.value_policy().default_action(), ValueAction::Allow);
    assert_eq!(open.value_policy().decide(ValueKind::Local, "secret"), ValueAction::Drop);
    assert_eq!(open.value_policy().decide(ValueKind::Local, "other"), ValueAction::Allow);
}

#[test]
fn io_streams_are_kept_in_order_without_duplicates() {
    let config = with_io(
        r#"
[io]
capture = true
streams = ["stderr", "stdout", "files", "stdin", "stderr", "files"]
"#,
    )
    .expect("io table loads");
    assert!(config.io().capture);
    assert_eq!(
        config.io().streams,
        [IoStream::Stderr, IoStream::Stdout, IoStream::Files, IoStream::Stdin]
    );
}

#[test]
fn io_capture_is_off_unless_requested() {
    let config = with_io("[io]\nstreams = [\"stdout\"]").expect("io table loads");
    assert!(!config.io().capture);
    assert_eq!(config.io().streams, [IoStream::Stdout]);

    let config = with_io("[io]\ncapture = false").expect("capture off needs no streams");
    assert_eq!(*config.io(), IoConfig::default());

    let config = inline_chain(&[filter_body("no-io", &scope("trace", "allow"))]).expect("filter loads");
    assert_eq!(*config.io(), IoConfig::default());
}

#[test]
fn io_capture_requires_streams() {
    for io_table in ["[io]\ncapture = true", "[io]\ncapture = true\nstreams = []"] {
        let err = with_io(io_table).expect_err("capture without streams is refused");
        assert_eq!(err.code, ErrorCode::InvalidPolicyValue, "{io_table}");
    }
}

#[test]
fn io_modes_is_reserved_and_must_stay_empty() {
    with_io("[io]\nstreams = [\"stdout\"]\nmodes = []").expect("an empty modes list is accepted");
    let err = with_io("[io]\nstreams = [\"stdout\"]\nmodes = [\"append\"]").expect_err("modes is reserved");
    assert_eq!(err.code, ErrorCode::InvalidPolicyValue);
}

#[test]
fn meta_name_must_not_be_blank() {
    for name in ["", "   "] {
        let err = with_meta(&format!("[meta]\nname = \"{name}\"\nversion = 1")).expect_err("a blank name is refused");
        assert_eq!(err.code, ErrorCode::InvalidPolicyValue, "name {name:?}");
    }
}

#[test]
fn meta_version_zero_is_refused() {
    let err = with_meta("[meta]\nname = \"zero\"\nversion = 0").expect_err("version 0 is refused");
    assert_eq!(err.code, ErrorCode::InvalidPolicyValue);
}

#[test]
fn meta_description_and_labels_are_kept_with_duplicate_labels_removed() {
    let config = with_meta(
        r#"
[meta]
name = "labelled"
version = 1
description = "Skip stdlib"
labels = ["builtin", "secrets", "builtin"]
"#,
    )
    .expect("filter loads");
    let meta = &config.sources()[0].meta;
    assert_eq!(meta.name, "labelled");
    assert_eq!(meta.version, 1);
    assert_eq!(meta.description.as_deref(), Some("Skip stdlib"));
    assert_eq!(meta.labels, ["builtin", "secrets"]);
}

#[test]
fn a_later_filter_replaces_the_defaults_it_states() {
    let config = inline_chain(&[
        filter_body("first", &scope("trace", "allow")),
        filter_body("second", &scope("skip", "redact")),
    ])
    .expect("chain loads");
    assert_eq!(config.default_exec(), ExecDirective::Skip);
    assert_eq!(config.default_value_action(), ValueAction::Redact);
    assert_eq!(config.default_value_source(), 1, "the second filter set the value default");
}

#[test]
fn inherit_keeps_the_defaults_composed_so_far() {
    let config = inline_chain(&[
        filter_body("first", &scope("skip", "drop")),
        filter_body("second", &scope("inherit", "inherit")),
    ])
    .expect("chain loads");
    assert_eq!(config.default_exec(), ExecDirective::Skip);
    assert_eq!(config.default_value_action(), ValueAction::Drop);
    assert_eq!(config.default_value_source(), 0, "the first filter set the value default");
}

#[test]
fn the_first_filter_cannot_inherit_a_default() {
    for (exec, value) in [("inherit", "allow"), ("trace", "inherit")] {
        let err = inline_chain(&[filter_body("first", &scope(exec, value))]).expect_err("there is nothing to inherit");
        assert_eq!(
            err.code,
            ErrorCode::InvalidPolicyValue,
            "default_exec = {exec}, default_value_action = {value}"
        );
    }
}

/// A later filter may omit a `[scope]` default, which keeps the one
/// composed so far, as `"inherit"` does (spec § 4 "Evaluation order" step 1).
#[test]
fn a_later_filter_may_omit_its_defaults() {
    for second_scope in [
        "[scope]\n",
        "[scope]\ndefault_exec = \"trace\"\n",
        "[scope]\ndefault_value_action = \"redact\"\n",
    ] {
        let config = inline_chain(&[filter_body("first", &scope("skip", "drop")), filter_body("second", second_scope)])
            .unwrap_or_else(|err| panic!("chain with `{second_scope}` loads: {err}"));
        let states_exec = second_scope.contains("default_exec");
        let states_value = second_scope.contains("default_value_action");
        assert_eq!(
            config.default_exec(),
            if states_exec { ExecDirective::Trace } else { ExecDirective::Skip },
            "{second_scope}"
        );
        assert_eq!(
            config.default_value_action(),
            if states_value { ValueAction::Redact } else { ValueAction::Drop },
            "{second_scope}"
        );
        assert_eq!(config.default_value_source(), usize::from(states_value), "{second_scope}");
    }
}

/// The first filter has no composed default to keep, so it must state both.
#[test]
fn the_first_filter_must_state_both_defaults() {
    for first_scope in [
        "[scope]\n",
        "[scope]\ndefault_exec = \"trace\"\n",
        "[scope]\ndefault_value_action = \"allow\"\n",
    ] {
        let err = inline_chain(&[filter_body("first", first_scope)]).expect_err("there is nothing to keep");
        assert_eq!(err.code, ErrorCode::InvalidPolicyValue, "{first_scope}");
    }
}

#[test]
fn scope_rules_take_tier_one_selectors_and_value_patterns_tier_two() {
    let project = Project::new();
    let err = project
        .load(
            r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "local:password"
exec = "skip"
"#,
        )
        .expect_err("a value selector cannot select a scope");
    assert_eq!(err.code, ErrorCode::InvalidPolicyValue);

    let err = project
        .load(
            r#"
[scope]
default_exec = "trace"
default_value_action = "allow"

[[scope.rules]]
selector = "pkg:app"

[[scope.rules.value_patterns]]
selector = "pkg:app.secrets"
action = "redact"
"#,
        )
        .expect_err("a scope selector cannot select a value");
    assert_eq!(err.code, ErrorCode::InvalidPolicyValue);
}

#[test]
fn an_unreadable_filter_file_is_an_io_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let err = TraceFilterConfig::from_paths(&[dir.path().join("missing.toml")]).expect_err("a missing file cannot load");
    assert_eq!(err.code, ErrorCode::Io);
    assert!(err.to_string().contains("ERR_IO"), "{err}");
}

#[test]
fn error_codes_display_as_their_taxonomy_names() {
    assert_eq!(ErrorCode::InvalidPolicyValue.to_string(), "ERR_INVALID_POLICY_VALUE");
    assert_eq!(ErrorCode::Io.to_string(), "ERR_IO");
    assert_eq!(ErrorCode::UnsupportedSchemaVersion.to_string(), "ERR_UNSUPPORTED_SCHEMA_VERSION");
    let message = FilterError::new(ErrorCode::UnsupportedSchemaVersion, "too new").to_string();
    assert!(
        message.contains("ERR_UNSUPPORTED_SCHEMA_VERSION") && message.contains("too new"),
        "{message}"
    );
}

const BUILTIN: &str = "[meta]\nname = \"builtin\"\nversion = 1\n\n[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"allow\"\n";
/// `sha256sum` of [`BUILTIN`].
const BUILTIN_SHA256: &str = "2b2b7b748ff81ae07761bf47d2b179a3630a22f2f08132bd955752a69d70af54";
const PROJECT: &str = "[meta]\nname = \"project\"\nversion = 1\n\n[scope]\ndefault_exec = \"inherit\"\ndefault_value_action = \"inherit\"\n";
/// `sha256sum` of [`PROJECT`].
const PROJECT_SHA256: &str = "7f3ab45f3bcec9a08117a77d6a2580dbebf98ef2496f449c27ebca1ff1772c20";

/// With no project root (an inline filter's, or that of a filter named by a
/// bare file name) an absolute glob pattern keeps its root; a project root
/// still makes a pattern under it relative.
#[test]
fn with_no_project_root_an_absolute_glob_pattern_stays_absolute() {
    let no_root = Path::new("");
    assert_eq!(detect_project_root(Path::new("<inline:builtin-default>")), PathBuf::new());
    assert_eq!(detect_project_root(Path::new("trace-filter.toml")), PathBuf::new());
    assert_eq!(normalize_glob_pattern("/opt/tools/**", no_root).expect("normalises"), "/opt/tools/**");
    assert_eq!(normalize_glob_pattern("app/**", no_root).expect("normalises"), "app/**");
    assert_eq!(normalize_glob_pattern("/proj/app/**", Path::new("/proj")).expect("normalises"), "app/**");
}

fn entries(summary: &FilterSummary) -> Vec<(PathBuf, String, String, u32)> {
    summary
        .entries
        .iter()
        .map(|entry| (entry.path.clone(), entry.sha256.clone(), entry.name.clone(), entry.version))
        .collect()
}

#[test]
fn the_summary_lists_every_filter_in_composition_order_with_its_content_hash() {
    let project = Project::new();
    let project_filter = project.filter("trace-filter.toml", PROJECT);
    let config =
        TraceFilterConfig::from_inline_and_paths(&[("builtin-default", BUILTIN)], std::slice::from_ref(&project_filter)).expect("chain loads");

    let expected = vec![
        (
            PathBuf::from("<inline:builtin-default>"),
            BUILTIN_SHA256.to_owned(),
            "builtin".to_owned(),
            1,
        ),
        (project_filter.clone(), PROJECT_SHA256.to_owned(), "project".to_owned(), 1),
    ];
    assert_eq!(entries(&config.summary()), expected);

    let sources: Vec<(PathBuf, String)> = config
        .sources()
        .iter()
        .map(|source| (source.path.clone(), source.sha256.clone()))
        .collect();
    let expected_sources: Vec<(PathBuf, String)> = expected.iter().map(|(path, sha256, _, _)| (path.clone(), sha256.clone())).collect();
    assert_eq!(sources, expected_sources);

    assert_eq!(entries(&Classifier::new(config).summary()), expected);
}
