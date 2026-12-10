//! Helpers shared by the integration tests: a temporary project whose
//! `.codetracer/` directory holds the filter files of a chain.

#![allow(dead_code)]

use codetracer_trace_filter::{Classifier, FilterError, ScopeQuery, ScopeResolution, TraceFilterConfig};
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// The `[meta]` table every test filter starts with.
pub fn meta(name: &str) -> String {
    format!("[meta]\nname = \"{name}\"\nversion = 1\n\n")
}

/// A filter body: the `[meta]` table followed by `rest` (the `[scope]` table
/// and whatever else the test needs).
pub fn filter_body(name: &str, rest: &str) -> String {
    format!("{}{}\n", meta(name), rest.trim())
}

/// `text` as a TOML basic string, so a path holding `\`, `'` or `"` stays
/// one string.
pub fn toml_string(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The path as the UTF-8 string a recorder would pass to the classifier.
pub fn path_str(path: &Path) -> String {
    path.to_str().expect("test paths are UTF-8").to_owned()
}

/// A temporary project directory with a `.codetracer/` folder, the layout
/// auto-discovery finds.
pub struct Project {
    dir: TempDir,
}

impl Project {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::create_dir(dir.path().join(".codetracer")).expect("create .codetracer");
        Project { dir }
    }

    pub fn root(&self) -> &Path {
        self.dir.path()
    }

    /// Write `.codetracer/<file_name>` holding `body` and return its path.
    pub fn filter(&self, file_name: &str, body: &str) -> PathBuf {
        let path = self.root().join(".codetracer").join(file_name);
        fs::write(&path, body).expect("write filter");
        path
    }

    /// The path of a source file of the project, `relative` written with `/`.
    /// The file is not created: classification never reads it.
    pub fn source(&self, relative: &str) -> PathBuf {
        relative.split('/').fold(self.root().to_path_buf(), |path, part| path.join(part))
    }

    /// Load a one-filter chain whose filter holds `rest` after `[meta]`.
    pub fn load(&self, rest: &str) -> Result<TraceFilterConfig, FilterError> {
        let path = self.filter("filter.toml", &filter_body("test", rest));
        TraceFilterConfig::from_paths(&[path])
    }

    /// A classifier for a one-filter chain whose filter holds `rest`.
    pub fn classifier(&self, rest: &str) -> Classifier {
        Classifier::new(self.load(rest).expect("filter loads"))
    }
}

/// Classify the project source `relative` with an optional qualname.
pub fn classify(classifier: &Classifier, project: &Project, relative: &str, qualname: Option<&str>) -> ScopeResolution {
    let filename = path_str(&project.source(relative));
    let mut query = ScopeQuery::new(&filename);
    if let Some(qualname) = qualname {
        query = query.with_qualname(qualname);
    }
    classifier.classify(&query)
}
