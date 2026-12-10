//! A materialized recorder's artifact set, as `materialized_artifact_set`
//! discovers it for upload: the trace, its correlation index when there is
//! one, and the generated `artifact-set.json`, each keyed under the service,
//! measured and hashed (SHA-256) from its bytes on disk; an empty artifact is
//! refused rather than uploaded. And `parse_materialized_language` takes
//! `js` as well as `javascript` for the JavaScript recorder.
//!
//! The trace directories are real ones in a temporary directory. No mocks.

use std::fs;

use codetracer_ctfs::trace_storage::{materialized_artifact_set, parse_materialized_language, MaterializedLanguage};
use sha2::{Digest, Sha256};

#[test]
fn each_artifact_is_keyed_under_the_service_and_measured_from_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("trace.json"), br#"{"events":[]}"#).unwrap();
    fs::write(dir.path().join("correlation-index.json"), br#"{"index":{}}"#).unwrap();

    let set = materialized_artifact_set(dir.path(), "python", "checkout/rec-1").unwrap();
    let keys: Vec<(&str, &str)> = set.iter().map(|a| (a.object_key.as_str(), a.artifact_kind.as_str())).collect();
    assert_eq!(
        keys,
        [
            ("checkout/rec-1/materialized-trace-v1.json", "materialized_trace_v1"),
            ("checkout/rec-1/correlation-index.json", "correlation_index_v1"),
            ("checkout/rec-1/artifact-set.json", "materialized_artifact_set_v1"),
        ]
    );
    for artifact in &set {
        let bytes = fs::read(&artifact.local_path).unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(artifact.content_length, bytes.len() as u64, "{}", artifact.object_key);
        assert_eq!(artifact.sha256, format!("{:x}", Sha256::digest(&bytes)), "{}", artifact.object_key);
    }
}

#[test]
fn an_empty_artifact_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let trace = dir.path().join("trace.json");
    fs::write(&trace, b"").unwrap();
    let error = materialized_artifact_set(dir.path(), "ruby", "checkout/rec-1").unwrap_err();
    assert!(!error.retryable);
    assert_eq!(
        error.message,
        format!("refusing to upload empty materialized artifact: {}", trace.display())
    );
}

#[test]
fn js_and_javascript_both_name_the_javascript_recorder() {
    for (tag, language) in [
        ("python", MaterializedLanguage::Python),
        ("ruby", MaterializedLanguage::Ruby),
        ("javascript", MaterializedLanguage::Javascript),
        ("js", MaterializedLanguage::Javascript),
    ] {
        assert_eq!(parse_materialized_language(tag).unwrap(), language, "{tag}");
    }
    for tag in ["JS", "node", ""] {
        let error = parse_materialized_language(tag).unwrap_err();
        assert!(!error.retryable);
        assert_eq!(error.message, format!("unsupported materialized language for managed upload: {tag}"));
    }
}
