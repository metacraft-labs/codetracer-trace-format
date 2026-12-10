//! Integration tests for the §P7.3 `infer` AST-alignment path.
//!
//! Each test exercises a contract documented in the §P7.3 spec:
//!
//! * `identical_sources_yield_no_renames` — alignment that finds
//!   `from == to` for every identifier must emit zero rename rows.
//! * `simple_variable_rename` — the canonical
//!   `function a(b,c)` ↔ `function add(left,right)` fixture from the
//!   §P7.3 spec produces `a→add, b→left, c→right`.
//! * `min_confidence_filters_ambiguous` — when a single minified name
//!   sees two different originals in roughly equal proportions, the
//!   default confidence threshold drops the rename.
//! * `unsupported_language_errors` — `--language ruby` returns an
//!   error from the CLI surface (here exercised through the library
//!   API's `Language::from_name`).
//! * `structural_divergence_recovers` — when one subtree's kinds
//!   diverge (e.g. the minifier inlined a small function), siblings
//!   AFTER the divergence still produce correct alignments.
//!
//! All assertions are strict (`assert_eq!` on full sets).

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use ct_mapping_tools::{InferError, InferOptions, Language, RenameEntry, infer};
use serde::Deserialize;

/// Helper: extract `(from, to)` pairs from an inference result so
/// tests can compare against an expected `HashSet` without caring
/// about ordering, `file`, or `scope`.
fn pairs_of(entries: &[RenameEntry]) -> HashSet<(String, String)> {
    entries.iter().map(|e| (e.from.clone(), e.to.clone())).collect()
}

fn default_opts() -> InferOptions {
    InferOptions {
        language: Language::JavaScript,
        file_name: Some("min.js".to_string()),
        // Match the CLI default so tests exercise the same threshold
        // a user would hit in practice.
        min_confidence: 0.7,
    }
}

#[test]
fn identical_sources_yield_no_renames() {
    // Both inputs are byte-for-byte identical → every alignment
    // produces `from == to`, which the inferrer drops as a no-op.
    let src = "function alpha(beta, gamma) { return beta + gamma; }";
    let result = infer(src, src, &default_opts()).expect("parse");
    assert!(
        result.entries.is_empty(),
        "identical sources must produce zero rename entries (got {:?})",
        result.entries
    );
    // Stats are unfiltered counts → identical sources mean zero
    // renames were even proposed.
    assert_eq!(result.stats.renames_proposed, 0);
    assert_eq!(result.stats.renames_above_confidence, 0);
}

#[test]
fn simple_variable_rename() {
    // The canonical §P7.3 fixture.  Strict equality on the produced
    // `(from, to)` set: a→add, b→left, c→right and nothing else.
    let minified = "function a(b,c){return b+c;}";
    let original = "function add(left,right){return left+right;}";

    let result = infer(minified, original, &default_opts()).expect("parse");

    let expected: HashSet<(String, String)> = [
        ("a".to_string(), "add".to_string()),
        ("b".to_string(), "left".to_string()),
        ("c".to_string(), "right".to_string()),
    ]
    .into_iter()
    .collect();

    assert_eq!(
        pairs_of(&result.entries),
        expected,
        "expected the three documented renames and nothing else"
    );

    // Field-level sanity: file + scope are propagated for every row.
    for entry in &result.entries {
        assert_eq!(entry.file, "min.js");
        assert_eq!(entry.scope, "global");
    }

    // Stats: 3 distinct minified names (a, b, c), each contributing
    // exactly one rename above the confidence threshold.
    assert_eq!(result.stats.renames_proposed, 3);
    assert_eq!(result.stats.renames_above_confidence, 3);
}

#[test]
fn min_confidence_filters_ambiguous() {
    // The minified name `a` is paired with two different originals in
    // the alignment: `left` (from the first function) and `right`
    // (from the second function).  Each appears once, so the top
    // pair's share is 0.5 — well below the default 0.7 threshold and
    // the rename for `a` must be dropped.
    //
    // We also include the otherwise-clean rename `b→only` so the
    // test confirms that ONLY the ambiguous rename gets dropped
    // (the high-confidence one passes).
    let minified = "function f(a){return a;}function g(a){return a;}function h(b){return b;}";
    let original = "function f(left){return left;}function g(right){return right;}function h(only){return only;}";

    let result = infer(minified, original, &default_opts()).expect("parse");

    // `a` is ambiguous (50/50) → dropped.
    // `b` is unambiguous (100%) → kept.
    let expected: HashSet<(String, String)> = [("b".to_string(), "only".to_string())].into_iter().collect();

    assert_eq!(
        pairs_of(&result.entries),
        expected,
        "ambiguous `a` rename dropped; unambiguous `b` rename kept"
    );

    // Stats: 2 distinct minified names had a rename proposed (a, b);
    // 1 survived the confidence filter.
    assert_eq!(
        result.stats.renames_proposed, 2,
        "two minified names had a rename proposed before filtering"
    );
    assert_eq!(
        result.stats.renames_above_confidence, 1,
        "only the unambiguous rename survived the 0.7 threshold"
    );

    // Sanity: lowering the threshold to 0.5 lets `a` through (its
    // confidence is exactly 0.5).
    let mut loose = default_opts();
    loose.min_confidence = 0.5;
    let result_loose = infer(minified, original, &loose).expect("parse");
    let pairs = pairs_of(&result_loose.entries);
    assert!(
        pairs.contains(&("b".to_string(), "only".to_string())),
        "loose threshold keeps the unambiguous rename"
    );
    assert!(
        pairs.iter().any(|(from, _)| from == "a"),
        "loose threshold (0.5) lets `a` through too: {pairs:?}"
    );
}

#[test]
fn unsupported_language_errors() {
    // `Language::from_name("ruby")` returns `None`; the CLI surface
    // turns that into a non-zero exit via `anyhow!`.  We exercise
    // the library predicate directly so the test doesn't depend on
    // spawning the binary.  Also checks that the name lookup is
    // case-insensitive for the supported set.
    assert_eq!(Language::from_name("ruby"), None);
    assert_eq!(Language::from_name("go"), None);
    assert_eq!(Language::from_name(""), None);
    // Round-trip the supported set so a future grammar removal
    // breaks loudly.
    assert_eq!(Language::from_name("js"), Some(Language::JavaScript));
    assert_eq!(Language::from_name("JavaScript"), Some(Language::JavaScript));
    assert_eq!(Language::from_name("ts"), Some(Language::TypeScript));
    assert_eq!(Language::from_name("python"), Some(Language::Python));

    // Same predicate as a positive control via `from_extension`.
    assert_eq!(Language::from_extension("rb"), None);
    assert_eq!(Language::from_extension("js"), Some(Language::JavaScript));
}

#[test]
fn structural_divergence_recovers() {
    // The minified file has TWO top-level statements:
    //
    //   1. A small function `j(k){return k;}` (this matches a tiny
    //      `helper(x){return x;}` in the original — different STRUCTURE
    //      possible due to inlining considerations).
    //   2. A `for`-loop the minifier did NOT touch structurally; the
    //      original has the same `for`-loop with different identifier
    //      names.
    //
    // For this test, the FIRST statement of the minified is a
    // `while`-loop while the original's first statement is a normal
    // function definition: the kinds diverge at the top level, so
    // alignment of subtree #1 must abort.  Subtree #2 (a normal
    // function declaration) must still produce its rename.
    //
    // The §P7.3 spec calls out: "alignment continues past the
    // divergence on subsequent statements".  This test locks that in.
    let minified = "while(z){z--;}\nfunction m(n){return n+1;}";
    let original = "function helper(x){return x;}\nfunction multiply(value){return value+1;}";

    let result = infer(minified, original, &default_opts()).expect("parse");

    // The first subtree had a `while_statement` vs `function_declaration`
    // top-level kind mismatch: alignment aborts there, no pairs
    // collected from inside.  The second subtree's
    // `function_declaration` ↔ `function_declaration` match → we get
    // `m→multiply`, `n→value`.
    let pairs = pairs_of(&result.entries);
    assert!(
        pairs.contains(&("m".to_string(), "multiply".to_string())),
        "post-divergence rename `m→multiply` must survive; got {pairs:?}"
    );
    assert!(
        pairs.contains(&("n".to_string(), "value".to_string())),
        "post-divergence rename `n→value` must survive; got {pairs:?}"
    );

    // The first subtree's divergence MUST NOT have produced any
    // pair: it'd be a garbage rename if it had.
    assert!(
        !pairs.iter().any(|(from, _)| from == "z"),
        "diverged subtree must NOT contribute pairs; got {pairs:?}"
    );
}

/// `(from, to)` pairs from string literals, for comparing with [`pairs_of`].
fn pairs(expected: &[(&str, &str)]) -> HashSet<(String, String)> {
    expected.iter().map(|(f, t)| (f.to_string(), t.to_string())).collect()
}

// The alignment tallies are hash-based, so the order they are visited in
// changes from call to call.  Tie-break and ordering tests repeat the
// inference so an order-dependent result can't pass by luck.
const REPEATS: usize = 32;

#[test]
fn default_options_match_the_documented_cli_defaults() {
    let defaults = InferOptions::default();
    assert_eq!(defaults.language, Language::JavaScript);
    assert_eq!(defaults.file_name, None);
    assert_eq!(defaults.min_confidence, 0.7, "the `infer` CLI default threshold");
}

#[test]
fn file_extensions_map_to_languages_case_insensitively() {
    for ext in ["js", "mjs", "cjs", "jsx", "JS", "Mjs"] {
        assert_eq!(Language::from_extension(ext), Some(Language::JavaScript), ".{ext}");
    }
    for ext in ["ts", "tsx", "TS", "Tsx"] {
        assert_eq!(Language::from_extension(ext), Some(Language::TypeScript), ".{ext}");
    }
    for ext in ["py", "PY"] {
        assert_eq!(Language::from_extension(ext), Some(Language::Python), ".{ext}");
    }
    for ext in ["rb", "json", "pyc", ""] {
        assert_eq!(Language::from_extension(ext), None, ".{ext}");
    }
}

#[test]
fn language_names_and_short_forms_are_accepted_case_insensitively() {
    for (name, language) in [
        ("js", Language::JavaScript),
        ("javascript", Language::JavaScript),
        ("JS", Language::JavaScript),
        ("ts", Language::TypeScript),
        ("typescript", Language::TypeScript),
        ("TypeScript", Language::TypeScript),
        ("py", Language::Python),
        ("python", Language::Python),
        ("Python", Language::Python),
    ] {
        assert_eq!(Language::from_name(name), Some(language), "--language {name}");
    }
}

#[test]
fn typescript_sources_are_aligned_with_the_typescript_grammar() {
    // Type aliases, annotations and `<T>x` assertions are TypeScript-only
    // syntax; with any other grammar these pairs are lost.
    let ts = InferOptions {
        language: Language::TypeScript,
        ..default_opts()
    };
    let result = infer("type a={b:number};let c:a={b:1};", "type Point={x:number};let origin:Point={x:1};", &ts).expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "Point"), ("b", "x"), ("c", "origin")]));

    let result = infer("let a=<b>c;", "let total=<Amount>raw;", &ts).expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "total"), ("b", "Amount"), ("c", "raw")]));
}

#[test]
fn python_sources_are_aligned_with_the_python_grammar() {
    let python = InferOptions {
        language: Language::Python,
        ..default_opts()
    };
    let result = infer("def a(b):\n    return b.c\n", "def area(shape):\n    return shape.width\n", &python).expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "area"), ("b", "shape"), ("c", "width")]));
}

#[test]
fn member_shorthand_private_and_type_names_are_aligned() {
    // Every identifier-shaped node kind the aligner documents, one case each.
    let js = default_opts();
    for (minified, original, expected) in [
        ("x.a=1;", "obj.alpha=1;", vec![("x", "obj"), ("a", "alpha")]),
        (
            "class A{#a=1;m(){return this.#a}}",
            "class A{#count=1;m(){return this.#count}}",
            vec![("#a", "#count")],
        ),
        ("const o={a};", "const o={alpha};", vec![("a", "alpha")]),
        ("const {a}=o;", "const {alpha}=o;", vec![("a", "alpha")]),
    ] {
        let result = infer(minified, original, &js).expect("parse");
        assert_eq!(pairs_of(&result.entries), pairs(&expected), "{minified} vs {original}");
    }
    let ts = InferOptions {
        language: Language::TypeScript,
        ..default_opts()
    };
    let result = infer("let a:B;", "let x:Widget;", &ts).expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "x"), ("B", "Widget")]));
}

#[test]
fn stats_count_distinct_minified_identifiers() {
    let result = infer(
        "function a(b,c){return b+c;}",
        "function add(left,right){return left+right;}",
        &default_opts(),
    )
    .expect("parse");
    assert_eq!(result.stats.minified_identifiers_seen, 3, "a, b and c");

    // Counted even when nothing is renamed.
    let src = "function alpha(beta, gamma) { return beta + gamma; }";
    let result = infer(src, src, &default_opts()).expect("parse");
    assert_eq!(result.stats.minified_identifiers_seen, 3, "alpha, beta and gamma");
}

#[test]
fn the_most_frequent_original_wins() {
    // `a` is paired with `count` three times and with `other` once:
    // `count` wins with confidence 3/4, above the 0.7 default.
    let result = infer(
        "function f(a){return a+a;}function g(a){}",
        "function f(count){return count+count;}function g(other){}",
        &default_opts(),
    )
    .expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "count")]));
}

#[test]
fn ties_go_to_the_lexicographically_smallest_original() {
    // `a` is paired with `left`, `middle` and `right` equally often.
    let minified = "function f(a){return a;}function g(a){return a;}function h(a){return a;}";
    let original = "function f(left){return left;}function g(middle){return middle;}function h(right){return right;}";
    let opts = InferOptions {
        min_confidence: 0.3,
        ..default_opts()
    };
    for _ in 0..REPEATS {
        let result = infer(minified, original, &opts).expect("parse");
        assert_eq!(pairs_of(&result.entries), pairs(&[("a", "left")]));
    }
}

#[test]
fn entries_are_sorted_by_minified_name() {
    for _ in 0..REPEATS {
        let result = infer(
            "function a(b,c){return b+c;}",
            "function add(left,right){return left+right;}",
            &default_opts(),
        )
        .expect("parse");
        let froms: Vec<&str> = result.entries.iter().map(|e| e.from.as_str()).collect();
        assert_eq!(froms, ["a", "b", "c"]);
    }
}

#[test]
fn nodes_of_different_kinds_are_never_paired() {
    // The minified argument is an identifier, the original one a number.
    let result = infer("f(a);", "f(1);", &default_opts()).expect("parse");
    assert_eq!(result.entries, vec![]);
}

#[test]
fn differing_child_counts_align_the_common_prefix() {
    // The calls take one and two arguments: the first arguments still pair
    // up, and so does the statement after the divergence.
    let result = infer("f(a);g(x);", "f(alpha,beta);g(xray);", &default_opts()).expect("parse");
    assert_eq!(pairs_of(&result.entries), pairs(&[("a", "alpha"), ("x", "xray")]));
}

#[test]
fn syntax_errors_never_yield_renames_with_empty_names() {
    // `{a:}` lacks its value; the parser recovers from that error with an
    // empty identifier, which must not turn into a rename.
    for (minified, original) in [("x={a:};", "x={a:b};"), ("x={a:b};", "x={a:};")] {
        let result = infer(minified, original, &default_opts()).expect("parse");
        assert!(
            result.entries.iter().all(|e| !e.from.is_empty() && !e.to.is_empty()),
            "{minified} vs {original}: {:?}",
            result.entries
        );
    }
}

#[test]
fn infer_errors_say_what_failed() {
    let setup = InferError::ParserSetup("incompatible grammar version".to_string());
    assert!(setup.to_string().contains("incompatible grammar version"), "{setup}");
    let parse = InferError::ParseFailed { which: "minified" };
    assert!(parse.to_string().contains("minified"), "{parse}");
}

// ---------------------------------------------------------------------------
// `ct-mapping-tools infer` driven through the real binary.
// ---------------------------------------------------------------------------

const MINIFIED_JS: &str = "function a(b,c){return b+c;}";
const ORIGINAL_JS: &str = "function add(left,right){return left+right;}";
const MINIFIED_PY: &str = "def a(b):\n    return b.c\n";
const ORIGINAL_PY: &str = "def area(shape):\n    return shape.width\n";

#[derive(Debug, Deserialize)]
struct RenameListFile {
    #[serde(default)]
    rename: Vec<RawEntry>,
}

#[derive(Debug, Deserialize)]
struct RawEntry {
    file: String,
    scope: Option<String>,
    from: String,
    to: String,
}

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_ct-mapping-tools"))
}

fn write_file(dir: &Path, name: &str, content: &str) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, content).unwrap();
    path
}

/// Run `ct-mapping-tools infer <minified> <original> <extra...>`, assert it
/// succeeded and return the rename list it printed.
fn run_infer(minified: &Path, original: &Path, extra: &[&str]) -> Vec<RawEntry> {
    let out = bin().arg("infer").arg(minified).arg(original).args(extra).output().unwrap();
    assert!(out.status.success(), "infer {extra:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    toml::from_str::<RenameListFile>(&String::from_utf8(out.stdout).unwrap())
        .expect("output is a rename list")
        .rename
}

fn raw_pairs(entries: &[RawEntry]) -> HashSet<(String, String)> {
    entries.iter().map(|e| (e.from.clone(), e.to.clone())).collect()
}

#[test]
fn cli_infer_writes_the_renames_for_a_source_pair() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "app.min.js", MINIFIED_JS);
    let original = write_file(dir.path(), "app.js", ORIGINAL_JS);
    let entries = run_infer(&minified, &original, &[]);
    assert_eq!(raw_pairs(&entries), pairs(&[("a", "add"), ("b", "left"), ("c", "right")]));
    for entry in &entries {
        assert_eq!(entry.file, "app.min.js", "`file` defaults to the minified file's basename");
        assert_eq!(entry.scope.as_deref(), Some("global"));
    }
}

#[test]
fn cli_infer_rejects_min_confidence_outside_zero_to_one() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "app.min.js", MINIFIED_JS);
    let original = write_file(dir.path(), "app.js", ORIGINAL_JS);
    for bad in ["1.5", "-0.25"] {
        let out = bin()
            .arg("infer")
            .arg(&minified)
            .arg(&original)
            .arg(format!("--min-confidence={bad}"))
            .output()
            .unwrap();
        assert!(!out.status.success(), "--min-confidence {bad} must be rejected");
        assert!(out.stdout.is_empty(), "no rename list for a rejected threshold");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("--min-confidence"), "error names the flag: {stderr}");
    }
}

#[test]
fn cli_infer_accepts_the_bounds_of_min_confidence() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "app.min.js", MINIFIED_JS);
    let original = write_file(dir.path(), "app.js", ORIGINAL_JS);
    let all = pairs(&[("a", "add"), ("b", "left"), ("c", "right")]);
    // Every rename here is unambiguous (confidence 1.0), so both bounds keep all of them.
    assert_eq!(raw_pairs(&run_infer(&minified, &original, &["--min-confidence", "1.0"])), all);
    assert_eq!(raw_pairs(&run_infer(&minified, &original, &["--min-confidence", "0"])), all);
}

#[test]
fn cli_infer_applies_min_confidence() {
    // `a` is ambiguous (left/right, confidence 0.5), `b` is not.
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(
        dir.path(),
        "app.min.js",
        "function f(a){return a;}function g(a){return a;}function h(b){return b;}",
    );
    let original = write_file(
        dir.path(),
        "app.js",
        "function f(left){return left;}function g(right){return right;}function h(only){return only;}",
    );
    assert_eq!(raw_pairs(&run_infer(&minified, &original, &[])), pairs(&[("b", "only")]));
    let loose = raw_pairs(&run_infer(&minified, &original, &["--min-confidence", "0.5"]));
    assert!(loose.iter().any(|(from, _)| from == "a"), "0.5 keeps the ambiguous rename: {loose:?}");
}

#[test]
fn cli_infer_detects_the_language_from_the_extension() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "shapes.min.py", MINIFIED_PY);
    let original = write_file(dir.path(), "shapes.py", ORIGINAL_PY);
    assert_eq!(
        raw_pairs(&run_infer(&minified, &original, &[])),
        pairs(&[("a", "area"), ("b", "shape"), ("c", "width")])
    );

    let minified = write_file(dir.path(), "module.min.mjs", MINIFIED_JS);
    let original = write_file(dir.path(), "module.mjs", ORIGINAL_JS);
    assert_eq!(
        raw_pairs(&run_infer(&minified, &original, &[])),
        pairs(&[("a", "add"), ("b", "left"), ("c", "right")])
    );
}

#[test]
fn cli_infer_language_flag_names_the_language() {
    // `.txt` says nothing about the language; `--language` does.
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "shapes.min.txt", MINIFIED_PY);
    let original = write_file(dir.path(), "shapes.txt", ORIGINAL_PY);
    assert_eq!(
        raw_pairs(&run_infer(&minified, &original, &["--language", "python"])),
        pairs(&[("a", "area"), ("b", "shape"), ("c", "width")])
    );
}

/// `--language` values are case-insensitive, `auto` included, like the
/// language names [`Language::from_name`] accepts.
#[test]
fn cli_infer_language_values_are_case_insensitive() {
    let dir = tempfile::tempdir().unwrap();
    let expected = pairs(&[("a", "area"), ("b", "shape"), ("c", "width")]);
    let minified = write_file(dir.path(), "shapes.min.py", MINIFIED_PY);
    let original = write_file(dir.path(), "shapes.py", ORIGINAL_PY);
    assert_eq!(raw_pairs(&run_infer(&minified, &original, &["--language", "AUTO"])), expected);
    let minified = write_file(dir.path(), "shapes.min.txt", MINIFIED_PY);
    let original = write_file(dir.path(), "shapes.txt", ORIGINAL_PY);
    assert_eq!(raw_pairs(&run_infer(&minified, &original, &["--language", "Python"])), expected);
}

#[test]
fn cli_infer_out_writes_the_rename_list_to_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "app.min.js", MINIFIED_JS);
    let original = write_file(dir.path(), "app.js", ORIGINAL_JS);
    let out_file = dir.path().join("renames.toml");
    let out = bin()
        .arg("infer")
        .arg(&minified)
        .arg(&original)
        .arg("--out")
        .arg(&out_file)
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "nothing on stdout when --out is given");
    let written: RenameListFile = toml::from_str(&fs::read_to_string(&out_file).unwrap()).expect("rename list");
    assert_eq!(raw_pairs(&written.rename), pairs(&[("a", "add"), ("b", "left"), ("c", "right")]));
}

/// A reader that goes away (`... | head`) is not an error.
#[cfg(unix)]
#[test]
fn cli_infer_exits_cleanly_when_stdout_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_file(dir.path(), "app.min.js", MINIFIED_JS);
    let original = write_file(dir.path(), "app.js", ORIGINAL_JS);
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let out = bin().arg("infer").arg(&minified).arg(&original).stdout(writer).output().unwrap();
    assert!(
        out.status.success(),
        "closed stdout must not fail; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
