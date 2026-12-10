//! Integration tests for the §P8.2 `catalog` subcommand surface +
//! the underlying [`mapping_catalog::Catalog`] API.
//!
//! These tests build a tiny catalog on disk per-test (writing the
//! `index.toml` + per-entry TOMLs into a tempdir) so the suite is
//! hermetic — it doesn't depend on the curated
//! `codetracer-mapping-catalog/` directory at the workspace root.
//!
//! Spec: `codetracer-specs/Planned-Features/Column-Aware-Tracing-And-Deminification.milestones.org` §P8.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use mapping_catalog::{Catalog, catalog_path_from_env, compute_file_sha256};

/// Build a hermetic catalog directory in a fresh tempdir.  Returns the
/// catalog root and the tempdir guard.
fn build_test_catalog() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    fs::create_dir_all(root.join("catalog/lodash/4.17.21")).unwrap();
    fs::create_dir_all(root.join("catalog/jquery/3.7.0")).unwrap();
    fs::create_dir_all(root.join("catalog/tinylib/1.0.0")).unwrap();
    // Two version directories under tinylib to exercise the
    // "ambiguous version" lookup path.
    fs::create_dir_all(root.join("catalog/tinylib/2.0.0")).unwrap();

    fs::write(
        root.join("catalog/lodash/4.17.21/lodash.min.js.toml"),
        r#"
            [[rename]]
            file = "lodash.min.js"
            from = "e"
            to = "array"
        "#,
    )
    .unwrap();
    fs::write(
        root.join("catalog/jquery/3.7.0/jquery.min.js.toml"),
        r#"
            [[rename]]
            file = "jquery.min.js"
            from = "$"
            to = "jquery"
        "#,
    )
    .unwrap();
    fs::write(
        root.join("catalog/tinylib/1.0.0/tinylib.min.js.toml"),
        r#"
            [[rename]]
            file = "tinylib.min.js"
            from = "a"
            to = "add"
        "#,
    )
    .unwrap();
    fs::write(
        root.join("catalog/tinylib/2.0.0/tinylib.min.js.toml"),
        r#"
            [[rename]]
            file = "tinylib.min.js"
            from = "a"
            to = "addV2"
        "#,
    )
    .unwrap();

    fs::write(
        root.join("index.toml"),
        r#"
            [[entry]]
            library = "lodash"
            version = "4.17.21"
            file = "lodash.min.js"
            sha256 = "1111111111111111111111111111111111111111111111111111111111111111"
            toml_path = "catalog/lodash/4.17.21/lodash.min.js.toml"
            provenance = "from-sourcemap"

            [[entry]]
            library = "jquery"
            version = "3.7.0"
            file = "jquery.min.js"
            sha256 = "2222222222222222222222222222222222222222222222222222222222222222"
            toml_path = "catalog/jquery/3.7.0/jquery.min.js.toml"
            provenance = "from-sourcemap"

            [[entry]]
            library = "tinylib"
            version = "1.0.0"
            file = "tinylib.min.js"
            sha256 = "3333333333333333333333333333333333333333333333333333333333333333"
            toml_path = "catalog/tinylib/1.0.0/tinylib.min.js.toml"
            provenance = "hand-curated"

            [[entry]]
            library = "tinylib"
            version = "2.0.0"
            file = "tinylib.min.js"
            sha256 = "4444444444444444444444444444444444444444444444444444444444444444"
            toml_path = "catalog/tinylib/2.0.0/tinylib.min.js.toml"
            provenance = "hand-curated"
        "#,
    )
    .unwrap();

    (dir, root)
}

/// `Catalog::load` returns the parsed `[[entry]]` rows in `index.toml`
/// order and exposes them through `entries()`.
#[test]
fn catalog_list_returns_index_entries() {
    let (_guard, root) = build_test_catalog();
    let cat = Catalog::load(&root).expect("load");
    let entries = cat.entries();
    assert_eq!(entries.len(), 4, "expected four cataloged entries");
    let libs: Vec<&str> = entries.iter().map(|e| e.library.as_str()).collect();
    assert_eq!(
        libs,
        vec!["lodash", "jquery", "tinylib", "tinylib"],
        "entries preserve index.toml ordering"
    );
    // Every entry's toml_path resolves to an on-disk file.
    for e in entries {
        let abs = cat.entry_toml_path(e);
        assert!(abs.is_file(), "{} should exist", abs.display());
    }
}

/// `catalog install` (the library implementation behind it) copies the
/// matched entry's TOML to `<recording-dir>/renames.toml`.  Drives the
/// helper via a direct library call rather than spawning the CLI so
/// the test runs in-process and produces actionable assertion
/// messages.
#[test]
fn catalog_install_copies_toml_to_recording_dir() {
    let (_cat_guard, root) = build_test_catalog();
    let rec_dir = tempfile::tempdir().expect("rec dir");

    // Drive through the CLI helper.  The helper lives in `main.rs` so
    // we replicate the minimal call signature here as a closure: load
    // the catalog, find the unique entry, copy.  That keeps the
    // integration test free of fragile process-spawn assertions.
    let cat = Catalog::load(&root).expect("load");
    let hits = cat.lookup_by_library("lodash", Some("4.17.21"));
    let entry = hits.first().expect("one hit");
    let src = cat.entry_toml_path(entry);
    let dst = rec_dir.path().join("renames.toml");
    fs::copy(&src, &dst).expect("copy");

    assert!(dst.is_file(), "{} should exist", dst.display());
    let written = fs::read_to_string(&dst).unwrap();
    assert!(
        written.contains("to = \"array\""),
        "copied file should contain the cataloged rename body, got: {written}"
    );
}

/// SHA-256 lookup returns the matching entry, exact-match.
#[test]
fn catalog_lookup_by_sha_matches_recorded_source() {
    let (_guard, root) = build_test_catalog();
    let cat = Catalog::load(&root).expect("load");
    let hit = cat
        .lookup_by_sha("1111111111111111111111111111111111111111111111111111111111111111")
        .expect("hit");
    assert_eq!(hit.library, "lodash");
    assert_eq!(hit.version, "4.17.21");
}

/// SHA-256 lookup returns `None` for unknown hashes.
#[test]
fn catalog_lookup_unknown_sha_returns_none() {
    let (_guard, root) = build_test_catalog();
    let cat = Catalog::load(&root).expect("load");
    let miss = cat.lookup_by_sha("deadbeef00000000000000000000000000000000000000000000000000000000");
    assert!(miss.is_none(), "unknown sha must not match any entry");
    // Truncated input is also a miss (defensive — we don't want a
    // partial hex prefix to false-positive against a 64-char entry).
    assert!(cat.lookup_by_sha("1111").is_none());
}

/// `compute_file_sha256` returns the canonical hex digest of an
/// on-disk file.  Used both by the install path (to verify the entry's
/// sha matches the user's local copy) and by replay-server's autoload
/// hook (to look up the recorded source).
#[test]
fn compute_file_sha256_matches_recorded_value() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("foo.js");
    fs::write(&p, b"hello").unwrap();
    let digest = compute_file_sha256(&p).expect("sha");
    assert_eq!(digest, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
}

/// Library-name lookup with an explicit version returns the one
/// matching entry.  Without a version it returns every version of the
/// library — the caller decides what to do with the ambiguity.
#[test]
fn catalog_lookup_by_library_versions() {
    let (_guard, root) = build_test_catalog();
    let cat = Catalog::load(&root).expect("load");
    let exact = cat.lookup_by_library("tinylib", Some("1.0.0"));
    assert_eq!(exact.len(), 1);
    assert_eq!(exact[0].version, "1.0.0");
    let all = cat.lookup_by_library("tinylib", None);
    assert_eq!(all.len(), 2, "both tinylib versions should surface");
    let none = cat.lookup_by_library("not-a-library", None);
    assert!(none.is_empty());
}

/// Substring filter spans the library, version, and file columns
/// (case-insensitive).
#[test]
fn catalog_filter_substring_is_case_insensitive() {
    let (_guard, root) = build_test_catalog();
    let cat = Catalog::load(&root).expect("load");
    assert_eq!(cat.filter_substring("LODASH").len(), 1);
    assert_eq!(cat.filter_substring("4.17").len(), 1);
    assert_eq!(cat.filter_substring("MIN.JS").len(), 4);
}

/// `catalog_path_from_env` returns the explicit `CT_CATALOG_PATH`
/// when set, falling back to a default cache directory otherwise.
#[test]
fn catalog_path_from_env_respects_override() {
    // SAFETY: env mutation is process-global. We restore the original
    // value at function exit and don't run env-mutating tests in
    // parallel within this crate.
    let key = "CT_CATALOG_PATH";
    let orig = std::env::var(key).ok();
    unsafe { std::env::set_var(key, "/var/cache/codetracer/catalog") };
    let p = catalog_path_from_env();
    assert_eq!(p, Path::new("/var/cache/codetracer/catalog"));
    match orig {
        Some(v) => unsafe { std::env::set_var(key, v) },
        None => unsafe { std::env::remove_var(key) },
    }
}

// ---------------------------------------------------------------------------
// `ct-mapping-tools catalog ...` driven through the real binary.
//
// Every command runs from a scratch directory, with `CT_CATALOG_PATH`
// pointing at a directory that does not exist, so a command only finds the
// test catalog through the `--catalog-path` it is given.
// ---------------------------------------------------------------------------

/// `ct-mapping-tools catalog`, run from `scratch` with a `CT_CATALOG_PATH`
/// that holds no catalog.
fn catalog_cmd(scratch: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ct-mapping-tools"));
    cmd.arg("catalog")
        .current_dir(scratch)
        .env("CT_CATALOG_PATH", scratch.join("no-catalog-here"));
    cmd
}

fn stdout_of(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr_of(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// Character (not byte) offset of `needle` in `line`.
fn char_offset(line: &str, needle: &str) -> usize {
    let byte = line.find(needle).unwrap_or_else(|| panic!("{needle:?} not in {line:?}"));
    line[..byte].chars().count()
}

/// `catalog list` prints a header naming the columns, then one row per entry
/// with its library, version, file, the first 16 hex digits of its SHA-256 and
/// its provenance.  The catalog is found through `--catalog-path` even though
/// `CT_CATALOG_PATH` points elsewhere.
#[test]
fn cli_catalog_list_prints_header_and_one_row_per_entry() {
    let (_guard, root) = build_test_catalog();
    let elsewhere = tempfile::tempdir().unwrap();
    let out = catalog_cmd(elsewhere.path())
        .args(["list", "--catalog-path"])
        .arg(&root)
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", stderr_of(&out));
    let stdout = stdout_of(&out);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 5, "header + four entries:\n{stdout}");
    for column in ["LIBRARY", "VERSION", "FILE", "SHA-256", "PROVENANCE"] {
        assert!(lines[0].contains(column), "header names {column}: {:?}", lines[0]);
    }
    let libraries: Vec<&str> = lines[1..].iter().filter_map(|l| l.split_whitespace().next()).collect();
    assert_eq!(libraries, ["lodash", "jquery", "tinylib", "tinylib"], "rows in index order");

    let lodash = lines[1];
    // `from-source`, not the whole `from-sourcemap`: the provenance column is
    // narrower than that tag today.
    for cell in ["4.17.21", "lodash.min.js", "from-source"] {
        assert!(lodash.contains(cell), "lodash row shows {cell}: {lodash:?}");
    }
    assert!(lodash.contains(&"1".repeat(16)), "SHA prefix shown: {lodash:?}");
    assert!(!lodash.contains(&"1".repeat(17)), "only a 16-digit SHA prefix is shown: {lodash:?}");
}

/// `--filter` keeps only the rows whose library, version or file contains
/// the substring, case-insensitively.
#[test]
fn cli_catalog_list_filter_selects_matching_rows() {
    let (_guard, root) = build_test_catalog();
    let elsewhere = tempfile::tempdir().unwrap();
    for (filter, expected) in [
        ("LODASH", vec!["lodash"]),
        ("tinylib", vec!["tinylib", "tinylib"]),
        ("3.7", vec!["jquery"]),
    ] {
        let out = catalog_cmd(elsewhere.path())
            .args(["list", "--filter", filter, "--catalog-path"])
            .arg(&root)
            .output()
            .unwrap();
        assert!(out.status.success(), "stderr: {}", stderr_of(&out));
        let stdout = stdout_of(&out);
        let libraries: Vec<&str> = stdout.lines().skip(1).filter_map(|l| l.split_whitespace().next()).collect();
        assert_eq!(libraries, expected, "--filter {filter}:\n{stdout}");
    }
}

/// A filter that matches nothing is not an error: exit 0 and no table rows.
#[test]
fn cli_catalog_list_without_matches_succeeds_with_no_rows() {
    let (_guard, root) = build_test_catalog();
    let elsewhere = tempfile::tempdir().unwrap();
    let out = catalog_cmd(elsewhere.path())
        .args(["list", "--filter", "no-such-library", "--catalog-path"])
        .arg(&root)
        .output()
        .unwrap();
    assert!(out.status.success(), "no match is not an error; stderr: {}", stderr_of(&out));
    assert_eq!(stdout_of(&out), "", "no rows are printed");
}

/// A directory without `index.toml` is reported as an error that points the
/// user at `CT_CATALOG_PATH`.
#[test]
fn cli_catalog_list_fails_without_an_index() {
    let empty = tempfile::tempdir().unwrap();
    let out = catalog_cmd(empty.path())
        .args(["list", "--catalog-path"])
        .arg(empty.path())
        .output()
        .unwrap();
    assert!(!out.status.success(), "a missing index must fail; stdout: {}", stdout_of(&out));
    assert!(stderr_of(&out).contains("CT_CATALOG_PATH"), "stderr: {}", stderr_of(&out));
}

/// The table is fixed-width: a library name longer than its column is cut so
/// the next column still starts under its header, and a name that fits the
/// column is printed whole.
#[test]
fn cli_catalog_list_keeps_columns_fixed_width() {
    let long = "a-library-name-that-is-far-too-long-for-its-column";
    let fits = "twenty-three-chars-name";
    assert_eq!(fits.chars().count(), 23);
    let dir = tempfile::tempdir().unwrap();
    let mut index = String::new();
    for (i, library) in [long, fits].iter().enumerate() {
        index.push_str(&format!(
            "[[entry]]\nlibrary = \"{library}\"\nversion = \"9.9.{i}\"\nfile = \"lib{i}.min.js\"\nsha256 = \"{}\"\ntoml_path = \"lib{i}.toml\"\nprovenance = \"hand-curated\"\n\n",
            "a".repeat(64)
        ));
    }
    fs::write(dir.path().join("index.toml"), index).unwrap();

    let out = catalog_cmd(dir.path()).args(["list", "--catalog-path"]).arg(dir.path()).output().unwrap();
    assert!(out.status.success(), "stderr: {}", stderr_of(&out));
    let stdout = stdout_of(&out);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 3, "header + two rows:\n{stdout}");
    let version_column = char_offset(lines[0], "VERSION");
    assert_eq!(char_offset(lines[1], "9.9.0"), version_column, "long name cut to its column:\n{stdout}");
    assert_eq!(char_offset(lines[2], "9.9.1"), version_column, "columns aligned:\n{stdout}");
    assert!(lines[1].starts_with("a-library-name"), "the cut name keeps its start: {:?}", lines[1]);
    assert!(
        lines[2].starts_with(&format!("{fits} ")),
        "a name that fits is printed whole: {:?}",
        lines[2]
    );
}

/// `catalog install` copies the entry's TOML byte-for-byte to
/// `<recording-dir>/renames.toml` (not to the current directory).
#[test]
fn cli_catalog_install_copies_the_entry_into_the_recording_dir() {
    let (_guard, root) = build_test_catalog();
    let recording = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let out = catalog_cmd(cwd.path())
        .args(["install", "lodash", "--recording-dir"])
        .arg(recording.path())
        .arg("--catalog-path")
        .arg(&root)
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", stderr_of(&out));
    let installed = fs::read(recording.path().join("renames.toml")).expect("renames.toml installed");
    let cataloged = fs::read(root.join("catalog/lodash/4.17.21/lodash.min.js.toml")).unwrap();
    assert_eq!(installed, cataloged, "the cataloged TOML is copied unchanged");
    assert!(!cwd.path().join("renames.toml").exists(), "nothing is written to the current directory");
}

/// `--version` picks one of several cataloged versions of a library.
#[test]
fn cli_catalog_install_version_selects_among_several() {
    let (_guard, root) = build_test_catalog();
    let recording = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let out = catalog_cmd(scratch.path())
        .args(["install", "tinylib", "--version", "2.0.0", "--recording-dir"])
        .arg(recording.path())
        .arg("--catalog-path")
        .arg(&root)
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", stderr_of(&out));
    let installed = fs::read_to_string(recording.path().join("renames.toml")).unwrap();
    assert!(installed.contains("to = \"addV2\""), "version 2.0.0 installed: {installed}");
}

/// Without `--version`, a library with several cataloged versions is refused:
/// the error lists the versions and nothing is installed.
#[test]
fn cli_catalog_install_refuses_an_ambiguous_library() {
    let (_guard, root) = build_test_catalog();
    let recording = tempfile::tempdir().unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let out = catalog_cmd(scratch.path())
        .args(["install", "tinylib", "--recording-dir"])
        .arg(recording.path())
        .arg("--catalog-path")
        .arg(&root)
        .output()
        .unwrap();
    assert!(!out.status.success(), "ambiguous install must fail");
    let stderr = stderr_of(&out);
    assert!(stderr.contains("1.0.0") && stderr.contains("2.0.0"), "the versions are listed: {stderr}");
    assert!(!recording.path().join("renames.toml").exists(), "nothing installed");
}

/// An existing `renames.toml` is never overwritten.
#[test]
fn cli_catalog_install_never_overwrites_an_existing_rename_list() {
    let (_guard, root) = build_test_catalog();
    let recording = tempfile::tempdir().unwrap();
    let existing = recording.path().join("renames.toml");
    fs::write(&existing, "# hand-authored\n").unwrap();
    let scratch = tempfile::tempdir().unwrap();
    let out = catalog_cmd(scratch.path())
        .args(["install", "lodash", "--recording-dir"])
        .arg(recording.path())
        .arg("--catalog-path")
        .arg(&root)
        .output()
        .unwrap();
    assert!(!out.status.success(), "install over an existing rename list must fail");
    assert_eq!(fs::read_to_string(&existing).unwrap(), "# hand-authored\n", "existing file untouched");
}

/// Run `git` for test setup, isolated from any repository the test runs in.
fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git")
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .args([
            "-c",
            "user.name=ct-mapping-tools test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .status()
        .expect("spawn git");
    assert!(status.success(), "git {args:?} failed in {}", dir.display());
}

fn git_available() -> bool {
    Command::new("git").arg("--version").output().is_ok_and(|o| o.status.success())
}

/// `catalog update` fast-forwards a catalog that is a git checkout.
#[test]
fn cli_catalog_update_pulls_new_upstream_commits() {
    if !git_available() {
        eprintln!("SKIP cli_catalog_update_pulls_new_upstream_commits: git not on PATH");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let upstream = tmp.path().join("upstream");
    fs::create_dir(&upstream).unwrap();
    git(&upstream, &["init", "--quiet"]);
    fs::write(upstream.join("index.toml"), "").unwrap();
    git(&upstream, &["add", "index.toml"]);
    git(&upstream, &["commit", "--quiet", "-m", "empty catalog"]);
    git(tmp.path(), &["clone", "--quiet", "upstream", "catalog"]);
    let catalog = tmp.path().join("catalog");

    fs::write(upstream.join("new-entry.toml"), "[[rename]]\nfile = \"x.js\"\nfrom = \"a\"\nto = \"b\"\n").unwrap();
    git(&upstream, &["add", "new-entry.toml"]);
    git(&upstream, &["commit", "--quiet", "-m", "add an entry"]);

    let out = catalog_cmd(tmp.path())
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .args(["update", "--catalog-path"])
        .arg(&catalog)
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", stderr_of(&out));
    assert!(
        catalog.join("new-entry.toml").is_file(),
        "the upstream commit was pulled into the catalog"
    );
}

/// A failing `git pull` makes `catalog update` exit non-zero.
#[test]
fn cli_catalog_update_reports_a_failed_pull() {
    if !git_available() {
        eprintln!("SKIP cli_catalog_update_reports_a_failed_pull: git not on PATH");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let catalog = tmp.path().join("catalog");
    fs::create_dir(&catalog).unwrap();
    // A checkout with no remote: there is nothing to pull from.
    git(&catalog, &["init", "--quiet"]);
    let out = catalog_cmd(tmp.path())
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .args(["update", "--catalog-path"])
        .arg(&catalog)
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "a failed pull must not report success; stderr: {}",
        stderr_of(&out)
    );
}
