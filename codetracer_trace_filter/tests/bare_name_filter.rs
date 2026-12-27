//! A filter named by a bare file name, as `--trace-filter:trace-filter.toml` or
//! `CODETRACER_TRACE_FILTER=trace-filter.toml` names it, is read from the
//! current directory and, like an inline filter, has no project root to make
//! paths relative to.
//!
//! The test changes the process's current directory, so it is the only test
//! in this binary.

mod common;

use codetracer_trace_filter::{Classifier, ExecDecision, ScopeQuery, TraceFilterConfig};
use common::{filter_body, toml_string};
use std::env;
use std::fs;
use std::path::PathBuf;

/// Puts the current directory back when dropped, even when the test fails.
struct RestoreCurrentDir(PathBuf);

impl Drop for RestoreCurrentDir {
    fn drop(&mut self) {
        let _ = env::set_current_dir(&self.0);
    }
}

#[test]
fn an_absolute_file_selector_in_a_filter_named_by_a_bare_file_name_selects_its_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let _restore = RestoreCurrentDir(env::current_dir().expect("current directory"));
    env::set_current_dir(dir.path()).expect("enter the filter's directory");

    for selector in [
        "file:/opt/tools/deploy.py",
        "file:literal:/opt/tools/deploy.py",
        "file:glob:/opt/tools/**",
    ] {
        let rules = format!(
            "[scope]\ndefault_exec = \"trace\"\ndefault_value_action = \"allow\"\n\n[[scope.rules]]\nselector = {}\nexec = \"skip\"\n",
            toml_string(selector)
        );
        fs::write("trace-filter.toml", filter_body("bare-name", &rules)).expect("write filter");
        let config = TraceFilterConfig::from_paths(&[PathBuf::from("trace-filter.toml")]).expect("filter loads");
        let classifier = Classifier::new(config);

        let tool = classifier.classify(&ScopeQuery::new("/opt/tools/deploy.py"));
        assert_eq!(tool.relative_path(), None, "{selector}: the file is outside every project");
        assert_eq!(tool.exec(), ExecDecision::Skip, "{selector}: selects its file");
        let other = classifier.classify(&ScopeQuery::new("/opt/other/deploy.py"));
        assert_eq!(other.exec(), ExecDecision::Trace, "{selector}: selects no other");
    }
}
