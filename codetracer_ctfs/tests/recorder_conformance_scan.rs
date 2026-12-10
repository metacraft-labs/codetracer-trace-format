//! What `recorder_conformance` holds a recorder checkout to, through its
//! public API:
//!
//! * `scan_recorder_sources` reads the files of every listed source language
//!   (`rs`, `nim`, `py`, `rb`, `ts`, `js`), finds every listed token, the first
//!   in the list included, and never descends into the listed tool and cache
//!   directories (`.git`, `target`, `node_modules`, `.venv`, `.nimble`,
//!   `.direnv`, `.repro`);
//! * `manifest_declares_dependency` counts a crate only as a normal
//!   dependency: a `dev-` or `build-` dependency, in a table of its own or
//!   under a target, is not one, and neither is a `[workspace.dependencies]`
//!   entry, which only sets what the workspace's members inherit.
//!
//! The checkouts are real directory trees in a temporary directory. No mocks.

use std::{fs, path::Path};

use codetracer_ctfs::recorder_conformance::{forbidden_tokens, manifest_declares_dependency, scan_recorder_sources};

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

#[test]
fn every_source_language_is_scanned() {
    for ext in ["rs", "nim", "py", "rb", "ts", "js"] {
        let root = tempfile::tempdir().unwrap();
        write(root.path(), &format!("src/sender.{ext}"), "class ManagedTraceSender {}\n");
        let report = scan_recorder_sources(root.path()).unwrap();
        assert_eq!(report.files_scanned, 1, ".{ext}");
        let found: Vec<&str> = report.violations.iter().map(|v| v.token).collect();
        assert_eq!(found, ["class ManagedTraceSender"], ".{ext}");
    }
}

#[test]
fn the_first_listed_token_is_found() {
    let first = forbidden_tokens().unwrap()[0].token;
    assert_eq!(first, "struct StorageServer");
    let root = tempfile::tempdir().unwrap();
    write(root.path(), "src/storage.rs", "pub struct StorageServer { id: String }\n");
    let report = scan_recorder_sources(root.path()).unwrap();
    let found: Vec<&str> = report.violations.iter().map(|v| v.token).collect();
    assert_eq!(found, [first]);
}

#[test]
fn tool_and_cache_directories_are_not_scanned() {
    let root = tempfile::tempdir().unwrap();
    for dir in [".git", "target", "node_modules", ".venv", ".nimble", ".direnv", ".repro"] {
        write(root.path(), &format!("{dir}/env/storage.py"), "class StorageServer: pass\n");
        write(root.path(), &format!("src/{dir}/storage.nim"), "type StorageServer = object\n");
    }
    write(root.path(), "src/ok.py", "pass\n");
    let report = scan_recorder_sources(root.path()).unwrap();
    assert_eq!(report.files_scanned, 1);
    assert!(report.violations.is_empty(), "{:?}", report.violations);
}

#[test]
fn a_dev_or_build_dependency_is_not_a_normal_dependency() {
    for manifest in [
        "[dev-dependencies.codetracer_ctfs]\npath = \"x\"\n",
        "[build-dependencies.codetracer_ctfs]\npath = \"x\"\n",
        "[target.'cfg(unix)'.dev-dependencies]\ncodetracer_ctfs = \"1\"\n",
        "[target.'cfg(unix)'.build-dependencies]\ncodetracer_ctfs = \"1\"\n",
        "[target.'cfg(unix)'.dev-dependencies.codetracer_ctfs]\npath = \"x\"\n",
        "[workspace.dependencies]\ncodetracer_ctfs = { path = \"x\" }\n",
    ] {
        assert!(!manifest_declares_dependency(manifest, "codetracer_ctfs"), "{manifest}");
    }
    for manifest in [
        "[target.'cfg(unix)'.dependencies.codetracer_ctfs]\npath = \"x\"\n",
        "[target.'cfg(unix)'.dependencies]\ncodetracer_ctfs = \"1\"\n",
    ] {
        assert!(manifest_declares_dependency(manifest, "codetracer_ctfs"), "{manifest}");
    }
}

/// A `[workspace.dependencies.<crate>]` table only sets what the workspace's
/// members inherit (`<crate>.workspace = true`): it makes the crate a
/// dependency of no package, so it is none of the three forms that count
/// (`[dependencies]`, `[target.<cfg>.dependencies]`, `[dependencies.<crate>]`).
/// Nor is any other table whose header merely ends in `.dependencies.<crate>`.
/// The package that inherits the entry declares it under its own
/// `[dependencies]`, and that counts.
#[test]
fn a_workspace_dependency_table_is_not_a_normal_dependency() {
    for manifest in [
        "[workspace.dependencies.codetracer_ctfs]\npath = \"x\"\n",
        "[package]\nname = \"rec\"\n\n[workspace.dependencies.codetracer_ctfs]\npath = \"../codetracer_ctfs\"\n",
        "[package.metadata.tool.dependencies.codetracer_ctfs]\npath = \"x\"\n",
    ] {
        assert!(!manifest_declares_dependency(manifest, "codetracer_ctfs"), "{manifest}");
    }
    for manifest in [
        "[workspace.dependencies.codetracer_ctfs]\npath = \"x\"\n\n[dependencies]\ncodetracer_ctfs.workspace = true\n",
        "[workspace.dependencies.codetracer_ctfs]\npath = \"x\"\n\n[dependencies]\ncodetracer_ctfs = { workspace = true }\n",
    ] {
        assert!(manifest_declares_dependency(manifest, "codetracer_ctfs"), "{manifest}");
    }
}
