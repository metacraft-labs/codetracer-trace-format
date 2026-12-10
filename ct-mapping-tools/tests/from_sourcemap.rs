//! Integration tests for the §P7.2 `from-sourcemap` conversion path.
//!
//! Each test asserts a specific contract on the produced TOML +
//! verifies the output loads cleanly through the §P5 `RenameList`
//! deserialisation shape (replicated locally to keep the crate
//! decoupled from `codetracer/src/db-backend`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use ct_mapping_tools::{FromSourcemapOptions, RenameEntry, extract_minified_identifier_at, from_sourcemap, to_toml};
use serde::Deserialize;
use sourcemap_translate::SourcemapIndex;

/// Local mirror of the on-disk schema the replay-server's
/// `RenameList::parse_toml` consumes (file
/// `codetracer/src/db-backend/src/rename_list.rs`).  Kept in-test so
/// the integration test exercises the public TOML contract without a
/// cross-repo Cargo dependency.
#[derive(Debug, Deserialize)]
struct RenameListFile {
    #[serde(default)]
    rename: Vec<RawEntry>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct RawEntry {
    file: String,
    scope: Option<String>,
    from: String,
    to: String,
}

/// Parse a sourcemap JSON literal at a known on-disk directory so the
/// `sourcemap_dir` accessor on the resulting index points somewhere
/// stable for tests.
fn parse_map(json: &str) -> SourcemapIndex {
    SourcemapIndex::from_slice(json.as_bytes(), Path::new("/tmp/fake")).expect("parse")
}

#[test]
fn empty_map_yields_empty_toml() {
    // Sourcemap with empty `names[]` and `mappings` → no entries.
    let map_json = r#"{
        "version": 3,
        "file": "min.js",
        "sources": ["orig.js"],
        "names": [],
        "mappings": ""
    }"#;
    let map = parse_map(map_json);
    let opts = FromSourcemapOptions {
        file_name: None,
        per_function: false,
        minified_source: Some(String::new()),
    };
    let entries = from_sourcemap(&map, &opts);
    assert!(entries.is_empty(), "no named segments → zero rename entries");
    assert_eq!(to_toml(&entries), "");
}

#[test]
fn one_segment_one_rename() {
    // One segment mapping gen (0, 0) -> orig (0, 0) name="originalName".
    //
    // Encoded VLQ for `[+0, +0, +0, +0, +0]` = "AAAAA".
    // gen_col=0 in V3 (0-indexed) → 1-indexed col 1, so the
    // minified identifier must START at byte 0 of the minified line.
    let map_json = r#"{
        "version": 3,
        "file": "min.js",
        "sources": ["orig.js"],
        "names": ["originalName"],
        "mappings": "AAAAA"
    }"#;
    let map = parse_map(map_json);
    let minified = "a=1;".to_string();
    let opts = FromSourcemapOptions {
        file_name: Some("min.js".to_string()),
        per_function: false,
        minified_source: Some(minified),
    };
    let entries = from_sourcemap(&map, &opts);
    assert_eq!(
        entries,
        vec![RenameEntry {
            file: "min.js".to_string(),
            scope: "global".to_string(),
            from: "a".to_string(),
            to: "originalName".to_string(),
        }]
    );

    let toml = to_toml(&entries);
    // Strict assertion on the produced text — the §P5 schema accepts
    // any field order so we check substrings here, but each assertion
    // is exact on the field's literal byte content.
    assert!(toml.contains("[[rename]]"));
    assert!(toml.contains("file = \"min.js\""));
    assert!(toml.contains("scope = \"global\""));
    assert!(toml.contains("from = \"a\""));
    assert!(toml.contains("to = \"originalName\""));
}

#[test]
fn most_frequent_wins() {
    // Two segments map gen positions to identifier `a`:
    //   gen (0, 0)  -> orig.js (0, 0)  name="winner"
    //   gen (0, 4)  -> orig.js (0, 4)  name="winner"
    //   gen (0, 8)  -> orig.js (0, 8)  name="loser"
    //
    // Both segments resolve to identifier `a` at every position.
    // `winner` wins on count.
    //
    // VLQ segments (each preceded by `,`):
    //   AAAAA  = [0, 0, 0, 0, 0]
    //   IAAIA  = [+4, +0, +0, +4, +0]    same name (idx +0 → 0 = winner)
    //   IAAIC  = [+4, +0, +0, +4, +1]    name idx +1 → 1 = loser
    let map_json = r#"{
        "version": 3,
        "file": "min.js",
        "sources": ["orig.js"],
        "names": ["winner", "loser"],
        "mappings": "AAAAA,IAAIA,IAAIC"
    }"#;
    let map = parse_map(map_json);
    // Minified line has identifier `a` at columns 0, 4, 8.
    let minified = "a=1;a=2;a=3;".to_string();
    let opts = FromSourcemapOptions {
        file_name: Some("min.js".to_string()),
        per_function: false,
        minified_source: Some(minified),
    };
    let entries = from_sourcemap(&map, &opts);
    assert_eq!(entries.len(), 1, "one unique minified name → one entry");
    assert_eq!(entries[0].from, "a");
    assert_eq!(entries[0].to, "winner", "most-frequent original wins");
}

#[test]
fn per_function_emits_function_scope() {
    // §P7.2 surface: --per-function is accepted but V3 sourcemaps
    // lack per-segment enclosing-function info, so the §P7.2
    // implementation falls back to `global`.  The test asserts this
    // documented fallback so the contract is locked in.
    //
    // (Reviewer follow-up: replace this assertion when an enclosing-
    // function derivation pass lands.)
    let map_json = r#"{
        "version": 3,
        "file": "min.js",
        "sources": ["orig.js"],
        "names": ["originalName"],
        "mappings": "AAAAA"
    }"#;
    let map = parse_map(map_json);
    let minified = "a=1;".to_string();
    let opts = FromSourcemapOptions {
        file_name: Some("min.js".to_string()),
        per_function: true,
        minified_source: Some(minified),
    };
    let entries = from_sourcemap(&map, &opts);
    assert_eq!(entries.len(), 1);
    // The fallback contract: scope stays `global` until a future
    // milestone wires up real per-function derivation.
    assert_eq!(entries[0].scope, "global");
}

#[test]
fn output_roundtrips_through_renamelist() {
    // Produce a small TOML and load it back through the §P5 schema
    // shape.  Asserts the produced bytes are accepted by the
    // production parser without modification.
    let map_json = r#"{
        "version": 3,
        "file": "lodash.min.js",
        "sources": ["lodash.js"],
        "names": ["arr"],
        "mappings": "AAAAA"
    }"#;
    let map = parse_map(map_json);
    let minified = "e=1;".to_string();
    let opts = FromSourcemapOptions {
        file_name: None,
        per_function: false,
        minified_source: Some(minified),
    };
    let entries = from_sourcemap(&map, &opts);
    let toml_text = to_toml(&entries);

    let parsed: RenameListFile = toml::from_str(&toml_text).expect("produced TOML loads through the §P5 schema");
    assert_eq!(parsed.rename.len(), 1);
    let entry = &parsed.rename[0];
    assert_eq!(entry.file, "lodash.min.js");
    assert_eq!(entry.scope.as_deref(), Some("global"));
    assert_eq!(entry.from, "e");
    assert_eq!(entry.to, "arr");
}

// ---------------------------------------------------------------------------
// `extract_minified_identifier_at`: the identifier at a 1-indexed position.
// ---------------------------------------------------------------------------

#[test]
fn identifier_charset_covers_dollar_underscore_and_digits() {
    // jQuery-style `$`, lodash-style `_` and digits all belong to a JS
    // identifier; the token runs up to the first character outside the set.
    let src = "x=$a1_b$;_y=2;";
    assert_eq!(extract_minified_identifier_at(src, 1, 3).as_deref(), Some("$a1_b$"));
    assert_eq!(extract_minified_identifier_at(src, 1, 10).as_deref(), Some("_y"));
}

#[test]
fn identifier_cannot_start_with_a_digit() {
    // Column 3 is the numeric literal `1a`, not an identifier.
    assert_eq!(extract_minified_identifier_at("x=1a;", 1, 3), None);
}

#[test]
fn identifier_positions_are_one_indexed_and_zero_is_rejected() {
    let src = "ab=1;\ncd=2;";
    assert_eq!(extract_minified_identifier_at(src, 1, 1).as_deref(), Some("ab"));
    assert_eq!(extract_minified_identifier_at(src, 2, 1).as_deref(), Some("cd"));
    // Line 0 and column 0 do not exist in 1-indexed coordinates.
    assert_eq!(extract_minified_identifier_at(src, 0, 1), None);
    assert_eq!(extract_minified_identifier_at(src, 1, 0), None);
    assert_eq!(extract_minified_identifier_at(src, 0, 0), None);
}

#[test]
fn identifier_running_to_the_end_of_a_line_is_returned_whole() {
    let src = "a=1;\nreturn bc\nnext";
    assert_eq!(extract_minified_identifier_at(src, 2, 8).as_deref(), Some("bc"));
    assert_eq!(extract_minified_identifier_at(src, 3, 1).as_deref(), Some("next"));
}

// ---------------------------------------------------------------------------
// `from_sourcemap`: which segments count, tie-breaking, ordering.
// ---------------------------------------------------------------------------

/// A one-source sourcemap with the given V3 `file`, `names[]` and `mappings`.
fn map_with(file: &str, names: &[&str], mappings: &str) -> SourcemapIndex {
    let json = serde_json::json!({
        "version": 3,
        "file": file,
        "sources": ["orig.js"],
        "names": names,
        "mappings": mappings,
    });
    parse_map(&json.to_string())
}

fn opts_with_minified(minified: &str) -> FromSourcemapOptions {
    FromSourcemapOptions {
        file_name: None,
        per_function: false,
        minified_source: Some(minified.to_string()),
    }
}

#[test]
fn explicit_file_name_overrides_the_map_file_field() {
    let map = map_with("bundle.min.js", &["originalName"], "AAAAA");
    let opts = FromSourcemapOptions {
        file_name: Some("custom.js".to_string()),
        ..opts_with_minified("a=1;")
    };
    let entries = from_sourcemap(&map, &opts);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].file, "custom.js", "--file-name wins over the sourcemap's `file`");
}

#[test]
fn segments_without_a_name_produce_no_entries() {
    // `AAAA` is a four-field segment: it maps `a` but carries no `names[]`
    // index, so there is no original name to rename it to.
    let map = map_with("min.js", &["originalName"], "AAAA");
    assert_eq!(from_sourcemap(&map, &opts_with_minified("a=1;")), vec![]);
}

#[test]
fn segments_not_at_an_identifier_produce_no_entries() {
    // `CAAAA` maps generated column 1 (0-indexed): the `=` of `a=1;`.
    let map = map_with("min.js", &["originalName"], "CAAAA");
    assert_eq!(from_sourcemap(&map, &opts_with_minified("a=1;")), vec![]);
}

#[test]
fn without_a_minified_source_no_entries_are_produced() {
    // As `from_sourcemap`'s documentation says: the minified name can't be
    // recovered, so the segment is skipped rather than emitted as a useless
    // `from = to` entry.  (The `minified_source` field's own doc comment
    // still describes `from = to` rows.)
    let map = map_with("min.js", &["originalName"], "AAAAA");
    let opts = FromSourcemapOptions {
        minified_source: None,
        ..opts_with_minified("")
    };
    assert_eq!(from_sourcemap(&map, &opts), vec![]);
}

// The tally behind `from_sourcemap` is hash-based, so the order it is
// visited in changes from call to call.  The tie-break and ordering tests
// below repeat the conversion so an order-dependent result can't pass by
// luck.
const REPEATS: usize = 32;

#[test]
fn ties_go_to_the_lexicographically_smallest_original() {
    // `a` stands in for `zeta`, `alpha` and `mid` exactly once each.
    let map = map_with("min.js", &["zeta", "alpha", "mid"], "AAAAA,IAAIC,IAAIC");
    for _ in 0..REPEATS {
        let entries = from_sourcemap(&map, &opts_with_minified("a=1;a=2;a=3;"));
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].to, "alpha", "tie broken by smallest original name");
    }
}

#[test]
fn a_higher_count_beats_a_smaller_original_name() {
    // `a` stands in for `zzz` twice and for `aaa` once.
    let map = map_with("min.js", &["zzz", "aaa"], "AAAAA,IAAIA,IAAIC");
    for _ in 0..REPEATS {
        let entries = from_sourcemap(&map, &opts_with_minified("a=1;a=2;a=3;"));
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].to, "zzz", "frequency decides before name order");
    }
}

#[test]
fn entries_are_sorted_by_minified_name() {
    // The bundle binds c, b, a in that order.
    let map = map_with("min.js", &["gamma", "beta", "alpha"], "AAAAA,IAAIC,IAAIC");
    for _ in 0..REPEATS {
        let entries = from_sourcemap(&map, &opts_with_minified("c=1;b=2;a=3;"));
        let pairs: Vec<(&str, &str)> = entries.iter().map(|e| (e.from.as_str(), e.to.as_str())).collect();
        assert_eq!(pairs, [("a", "alpha"), ("b", "beta"), ("c", "gamma")]);
    }
}

// ---------------------------------------------------------------------------
// `ct-mapping-tools from-sourcemap` driven through the real binary.
// ---------------------------------------------------------------------------

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_ct-mapping-tools"))
}

/// Write a sourcemap whose single segment maps `a` at 1:1 to
/// `originalName`, with `file` as its V3 `file` field.
fn write_map(dir: &Path, map_name: &str, file: &str) -> PathBuf {
    let path = dir.join(map_name);
    let json = serde_json::json!({
        "version": 3,
        "file": file,
        "sources": ["orig.js"],
        "names": ["originalName"],
        "mappings": "AAAAA",
    });
    fs::write(&path, json.to_string()).unwrap();
    path
}

fn parse_rename_list(toml_text: &str) -> Vec<RawEntry> {
    toml::from_str::<RenameListFile>(toml_text).expect("output is a rename list").rename
}

fn expected_entry(file: &str) -> RawEntry {
    RawEntry {
        file: file.to_string(),
        scope: Some("global".to_string()),
        from: "a".to_string(),
        to: "originalName".to_string(),
    }
}

#[test]
fn cli_reads_the_minified_source_given_with_minified() {
    let dir = tempfile::tempdir().unwrap();
    // No `bundle.js` next to the map: only `--minified` can supply it.
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    let minified = dir.path().join("elsewhere.js");
    fs::write(&minified, "a=1;").unwrap();
    let out = bin().arg("from-sourcemap").arg(&map).arg("--minified").arg(&minified).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        parse_rename_list(&String::from_utf8(out.stdout).unwrap()),
        vec![expected_entry("bundle.js")]
    );
}

#[test]
fn cli_finds_the_minified_source_next_to_the_map() {
    let dir = tempfile::tempdir().unwrap();
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    fs::write(dir.path().join("bundle.js"), "a=1;").unwrap();
    // Run from another directory: the sibling is looked up next to the map.
    let cwd = tempfile::tempdir().unwrap();
    let out = bin().current_dir(cwd.path()).arg("from-sourcemap").arg(&map).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        parse_rename_list(&String::from_utf8(out.stdout).unwrap()),
        vec![expected_entry("bundle.js")]
    );
}

#[test]
fn cli_fails_when_no_minified_source_can_be_found() {
    let dir = tempfile::tempdir().unwrap();
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    let out = bin().arg("from-sourcemap").arg(&map).output().unwrap();
    assert!(!out.status.success(), "a missing minified source is an error");
    assert!(out.stdout.is_empty(), "no rename list is written");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--minified"), "the error suggests --minified: {stderr}");
}

#[test]
fn cli_file_name_sets_the_file_field() {
    let dir = tempfile::tempdir().unwrap();
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    fs::write(dir.path().join("bundle.js"), "a=1;").unwrap();
    let out = bin()
        .arg("from-sourcemap")
        .arg(&map)
        .args(["--file-name", "served/app.min.js"])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(
        parse_rename_list(&String::from_utf8(out.stdout).unwrap()),
        vec![expected_entry("served/app.min.js")]
    );
}

#[test]
fn cli_out_writes_the_rename_list_to_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    fs::write(dir.path().join("bundle.js"), "a=1;").unwrap();
    let out_file = dir.path().join("renames.toml");
    let out = bin().arg("from-sourcemap").arg(&map).arg("--out").arg(&out_file).output().unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "nothing on stdout when --out is given");
    assert_eq!(
        parse_rename_list(&fs::read_to_string(&out_file).unwrap()),
        vec![expected_entry("bundle.js")]
    );
}

/// A reader that goes away (`... | head`) is not an error.
#[cfg(unix)]
#[test]
fn cli_exits_cleanly_when_stdout_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let map = write_map(dir.path(), "bundle.js.map", "bundle.js");
    fs::write(dir.path().join("bundle.js"), "a=1;").unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let out = bin().arg("from-sourcemap").arg(&map).stdout(writer).output().unwrap();
    assert!(
        out.status.success(),
        "closed stdout must not fail; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
