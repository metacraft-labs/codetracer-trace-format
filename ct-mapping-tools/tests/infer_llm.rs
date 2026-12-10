//! Integration tests for the §P7.4 `infer-llm` LLM-based inference
//! path.
//!
//! Each test exercises one specific contract from the §P7.4 spec:
//!
//! * `no_api_key_yields_skip_loud_message` — invokes the binary in a
//!   subprocess with both env vars unset, asserts the loud `SKIP`
//!   message goes to stdout and the exit code is 0.
//! * `infer_llm_with_mock_server` — points the library at a tiny
//!   hand-written TCP mock server returning a canned Messages API
//!   response, asserts the produced renames match what the mock
//!   returned.
//! * `malformed_json_response_errors` — mock returns text without a
//!   parseable JSON block; assert the library returns
//!   `InferLlmError::JsonParseError`.
//! * `http_error_propagates` — mock returns a 401 + error body; assert
//!   the library returns `InferLlmError::HttpError`.
//! * `min_confidence_filters` — mock returns three renames at
//!   confidences 0.9 / 0.6 / 0.3, threshold 0.7 → only the 0.9 one
//!   survives.
//! * `real_api_call_on_lodash_snippet` — skip-loud when no real API
//!   key is present; otherwise hit the live API and assert at least
//!   one rename came back.
//!
//! The mock server is a hand-written single-shot `std::net::TcpListener`
//! (~50 lines) rather than `wiremock` so we don't drag a tokio runtime
//! into this crate's dev-deps just for tests.  It accepts a single
//! request and responds with a fixed payload, then exits.

use std::collections::HashSet;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use ct_mapping_tools::{InferLlmError, InferLlmOptions, InferLlmResult, Language, infer_llm};
use serde::Deserialize;
use serde_json::{Value, json};

/// Tiny single-shot HTTP mock server.
///
/// Spawns a thread bound to an OS-assigned port, accepts one
/// connection, reads the entire request up to `\r\n\r\n`, then writes
/// `response_body` with the supplied `status_line` and a
/// `Content-Length` header.
///
/// Returns the base URL (e.g. `http://127.0.0.1:34567`) the test
/// should pass as `--api-base` so the library's `<api_base>/messages`
/// concatenation targets the mock.  Strips the trailing `/v1`-style
/// path bit (the library appends `/messages` directly).
fn spawn_mock(status_line: &'static str, response_body: &'static str) -> (String, Arc<AtomicBool>) {
    spawn_mock_with_handler(status_line, response_body, Arc::new(AtomicBool::new(false)))
}

fn spawn_mock_with_handler(status_line: &'static str, response_body: &'static str, saw_request: Arc<AtomicBool>) -> (String, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let port = listener.local_addr().expect("local_addr").port();
    let saw_request_clone = saw_request.clone();
    thread::spawn(move || {
        // We accept just one connection — the library makes exactly
        // one HTTP request per `infer_llm` call in v1.
        let (mut stream, _) = match listener.accept() {
            Ok(c) => c,
            Err(_) => return,
        };
        // Read the full HTTP request.  We don't bother parsing it
        // (the test asserts on the response, not the request shape) —
        // we just need to consume it so the client's write completes.
        let mut buf = [0u8; 8192];
        let mut total = Vec::new();
        loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    total.extend_from_slice(&buf[..n]);
                    // Heuristic: HTTP request is complete once we've
                    // seen the header terminator AND consumed at
                    // least Content-Length bytes after it.  For the
                    // tests' tiny payloads, the request typically
                    // arrives in a single read; we break on the first
                    // `\r\n\r\n` we see and trust the body is whole.
                    if let Some(hdr_end) = total.windows(4).position(|w| w == b"\r\n\r\n") {
                        let header_block = std::str::from_utf8(&total[..hdr_end]).unwrap_or("");
                        let body_start = hdr_end + 4;
                        let content_length = header_block
                            .lines()
                            .find_map(|l| {
                                let l = l.to_ascii_lowercase();
                                let stripped = l.strip_prefix("content-length:")?;
                                stripped.trim().parse::<usize>().ok()
                            })
                            .unwrap_or(0);
                        if total.len() >= body_start + content_length {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        saw_request_clone.store(true, Ordering::SeqCst);
        let response = format!(
            "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n{body}",
            status_line = status_line,
            len = response_body.len(),
            body = response_body
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    });
    (format!("http://127.0.0.1:{port}"), saw_request)
}

#[test]
fn no_api_key_yields_skip_loud_message() {
    // Spawn the binary as a subprocess with both env vars unset and
    // assert the CLI prints the loud `SKIP` line + exits 0.  Uses
    // `CARGO_BIN_EXE_<binary>` (cargo sets this for integration
    // tests) so we don't rely on `target/debug/...` path layout.
    let bin = env!("CARGO_BIN_EXE_ct-mapping-tools");
    let tmp = std::env::temp_dir().join("p74-no-key-min.js");
    std::fs::write(&tmp, "function a(b){return b;}").expect("write tmp");

    let output = std::process::Command::new(bin)
        .args(["infer-llm", tmp.to_str().unwrap()])
        .env_remove("CT_LLM_API_KEY")
        .env_remove("ANTHROPIC_API_KEY")
        .output()
        .expect("spawn ct-mapping-tools");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "expected exit 0 when no API key; got status {:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stdout.contains("SKIP infer-llm"), "expected `SKIP infer-llm` in stdout; got: {stdout}");
    assert!(
        stdout.contains("CT_LLM_API_KEY") || stdout.contains("ANTHROPIC_API_KEY"),
        "expected env-var hint in skip message; got: {stdout}"
    );
}

#[test]
fn infer_llm_with_mock_server() {
    // Canned Anthropic Messages API response — one assistant text
    // block whose content is a JSON code fence with three renames.
    // Each rename has a self-rated confidence; the default threshold
    // (0.5) keeps the two strong ones, drops the 0.3.
    let body = r#"{
      "content": [
        {
          "type": "text",
          "text": "```json\n{\"renames\": [{\"from\": \"a\", \"to\": \"userId\", \"confidence\": 0.9, \"reasoning\": \"passed to authenticate\"}, {\"from\": \"b\", \"to\": \"callback\", \"confidence\": 0.75, \"reasoning\": \"invoked as a function\"}]}\n```"
        }
      ],
      "usage": {"input_tokens": 123, "output_tokens": 45}
    }"#;
    let (base, _) = spawn_mock("HTTP/1.1 200 OK", Box::leak(body.to_string().into_boxed_str()));

    let opts = InferLlmOptions {
        language: Language::JavaScript,
        file_name: Some("test.min.js".to_string()),
        model: "claude-haiku-4-5-20251001".to_string(),
        api_base: base,
        min_confidence: 0.5,
        max_bindings: 50,
    };
    let result = infer_llm("function a(b){return b();}", "fake-key", &opts).expect("mock server call should succeed");

    let pairs: HashSet<(String, String)> = result.entries.iter().map(|e| (e.entry.from.clone(), e.entry.to.clone())).collect();
    let expected: HashSet<(String, String)> = [("a".to_string(), "userId".to_string()), ("b".to_string(), "callback".to_string())]
        .into_iter()
        .collect();
    assert_eq!(pairs, expected, "mock-returned renames pass through");

    // Field-level checks: file + scope propagate to every row.
    for r in &result.entries {
        assert_eq!(r.entry.file, "test.min.js");
        assert_eq!(r.entry.scope, "global");
        assert!(r.confidence >= 0.5);
    }

    // Stats: 2 proposals, both survive the 0.5 default threshold,
    // usage tokens propagate from the mock's `usage` block.
    assert_eq!(result.stats.api_call_count, 1);
    assert_eq!(result.stats.bindings_proposed, 2);
    assert_eq!(result.stats.bindings_above_confidence, 2);
    assert_eq!(result.stats.total_tokens_in, 123);
    assert_eq!(result.stats.total_tokens_out, 45);
}

#[test]
fn malformed_json_response_errors() {
    // The mock returns a syntactically valid Messages API envelope
    // whose assistant text is plain prose — no JSON fence, no
    // parseable JSON.  The library must surface
    // `InferLlmError::JsonParseError` (NOT a panic, NOT a silent
    // empty result).
    let body = r#"{
      "content": [
        {"type": "text", "text": "Sorry, I cannot propose renames for this source."}
      ]
    }"#;
    let (base, _) = spawn_mock("HTTP/1.1 200 OK", Box::leak(body.to_string().into_boxed_str()));

    let opts = InferLlmOptions {
        api_base: base,
        ..InferLlmOptions::default()
    };
    let err = infer_llm("function a(){}", "fake-key", &opts).unwrap_err();
    match err {
        InferLlmError::JsonParseError(_) => {}
        other => panic!("expected JsonParseError, got {other:?}"),
    }
}

#[test]
fn http_error_propagates() {
    // Mock returns 401 Unauthorized with an error body.  The library
    // must turn this into `InferLlmError::HttpError` (NOT a
    // JsonParseError on the error body).
    let body = r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#;
    let (base, _) = spawn_mock("HTTP/1.1 401 Unauthorized", Box::leak(body.to_string().into_boxed_str()));

    let opts = InferLlmOptions {
        api_base: base,
        ..InferLlmOptions::default()
    };
    let err = infer_llm("function a(){}", "fake-key", &opts).unwrap_err();
    match err {
        InferLlmError::HttpError(msg) => {
            assert!(msg.contains("401"), "expected HTTP error message to mention the status code; got: {msg}");
        }
        other => panic!("expected HttpError, got {other:?}"),
    }
}

#[test]
fn min_confidence_filters() {
    // Mock returns three renames with confidences 0.9 / 0.6 / 0.3.
    // With `min_confidence = 0.7` only the 0.9 row survives.  Locks
    // in the documented filtering contract.
    let body = r#"{
      "content": [
        {
          "type": "text",
          "text": "```json\n{\"renames\": [{\"from\": \"a\", \"to\": \"highConf\", \"confidence\": 0.9}, {\"from\": \"b\", \"to\": \"midConf\", \"confidence\": 0.6}, {\"from\": \"c\", \"to\": \"lowConf\", \"confidence\": 0.3}]}\n```"
        }
      ]
    }"#;
    let (base, _) = spawn_mock("HTTP/1.1 200 OK", Box::leak(body.to_string().into_boxed_str()));

    let opts = InferLlmOptions {
        api_base: base,
        min_confidence: 0.7,
        ..InferLlmOptions::default()
    };
    let result = infer_llm("function a(b,c){}", "fake-key", &opts).expect("mock call");

    let pairs: HashSet<(String, String)> = result.entries.iter().map(|e| (e.entry.from.clone(), e.entry.to.clone())).collect();
    let expected: HashSet<(String, String)> = [("a".to_string(), "highConf".to_string())].into_iter().collect();
    assert_eq!(pairs, expected, "only the high-confidence rename survives the 0.7 threshold");

    // Stats: all three rows count as `proposed`, only one as `above_confidence`.
    assert_eq!(result.stats.bindings_proposed, 3);
    assert_eq!(result.stats.bindings_above_confidence, 1);
}

/// Hit the real Anthropic API when a key is configured; skip-loud
/// otherwise.  Keeps the test suite green in environments without
/// network or credentials while exercising the happy path when run
/// locally with a key in the env.
///
/// We don't assert on specific names — the model's output is
/// non-deterministic — only that at least one rename came back and
/// the call didn't error.
#[test]
fn real_api_call_on_lodash_snippet() {
    let api_key = std::env::var("CT_LLM_API_KEY")
        .ok()
        .or_else(|| std::env::var("ANTHROPIC_API_KEY").ok())
        .filter(|k| !k.is_empty());
    let Some(api_key) = api_key else {
        eprintln!("SKIP real_api_call_on_lodash_snippet: no API key in env");
        return;
    };

    let minified = "function a(b,c){return b.map(function(d){return c(d);});}";
    let opts = InferLlmOptions {
        language: Language::JavaScript,
        file_name: Some("lodash-snippet.min.js".to_string()),
        ..InferLlmOptions::default()
    };
    let result = infer_llm(minified, &api_key, &opts).expect("live API call");
    assert!(
        !result.entries.is_empty(),
        "live model should have proposed at least one rename; got stats={:?}",
        result.stats
    );
    assert_eq!(result.stats.api_call_count, 1);
}

// ---------------------------------------------------------------------------
// A mock that records the request it receives, for the wire-shape and
// response-handling contracts below.
// ---------------------------------------------------------------------------

/// One HTTP request as the recording mock received it.
#[derive(Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    /// Header names are lower-cased.
    headers: Vec<(String, String)>,
    body: String,
}

impl RecordedRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("request body is not JSON ({e}): {}", self.body))
    }

    /// The text of the first (user) message.
    fn prompt(&self) -> String {
        self.json()["messages"][0]["content"]
            .as_str()
            .expect("first message has text content")
            .to_string()
    }
}

/// Single-shot mock: answers one request with `status_line` and `body`, and
/// sends the request it received through the returned channel.
fn spawn_recording_mock(status_line: &'static str, body: String) -> (String, mpsc::Receiver<RecordedRequest>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let port = listener.local_addr().expect("local_addr").port();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut buf = [0u8; 8192];
        let mut raw = Vec::new();
        let (head_end, content_length) = loop {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => return,
                Ok(n) => raw.extend_from_slice(&buf[..n]),
            }
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&raw[..end]).into_owned();
                let length = head
                    .lines()
                    .filter_map(|l| l.split_once(':'))
                    .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                break (end, length);
            }
        };
        while raw.len() < head_end + 4 + content_length {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => raw.extend_from_slice(&buf[..n]),
            }
        }
        let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
        let mut lines = head.lines();
        let mut request_line = lines.next().unwrap_or_default().split_whitespace();
        let method = request_line.next().unwrap_or_default().to_string();
        let path = request_line.next().unwrap_or_default().to_string();
        let headers = lines
            .filter_map(|l| l.split_once(':'))
            .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
            .collect();
        let request_body = String::from_utf8_lossy(&raw[head_end + 4..]).into_owned();
        let _ = tx.send(RecordedRequest {
            method,
            path,
            headers,
            body: request_body,
        });
        let response = format!(
            "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    });
    (format!("http://127.0.0.1:{port}"), rx)
}

fn received(rx: &mpsc::Receiver<RecordedRequest>) -> RecordedRequest {
    rx.recv_timeout(Duration::from_secs(10)).expect("the mock received a request")
}

/// A Messages API response whose only text block holds `proposals` in a
/// ```json fence, with usage counts.
fn messages_response(proposals: Value) -> String {
    json!({
        "content": [{"type": "text", "text": format!("```json\n{proposals}\n```")}],
        "usage": {"input_tokens": 11, "output_tokens": 7},
    })
    .to_string()
}

/// `infer_llm` against a mock answering 200 with `body`.
fn infer_with_body(body: String, opts: InferLlmOptions) -> Result<InferLlmResult, InferLlmError> {
    let (base, _rx) = spawn_recording_mock("HTTP/1.1 200 OK", body);
    infer_llm("function a(b){return b;}", "fake-key", &InferLlmOptions { api_base: base, ..opts })
}

/// `(from, to, confidence)` rows in output order.
fn rows(result: &InferLlmResult) -> Vec<(String, String, f64)> {
    result
        .entries
        .iter()
        .map(|r| (r.entry.from.clone(), r.entry.to.clone(), r.confidence))
        .collect()
}

/// Whether `text` contains `n` as a whole number.
fn mentions_number(text: &str, n: usize) -> bool {
    text.split(|c: char| !c.is_ascii_digit()).any(|word| word == n.to_string())
}

#[test]
fn default_options_match_the_documented_defaults() {
    let defaults = InferLlmOptions::default();
    assert_eq!(defaults.language, Language::JavaScript);
    assert_eq!(defaults.file_name, None);
    // The default model must name one; `cli_infer_llm_falls_back_to_anthropic_api_key`
    // checks that the CLI sends this same default.
    assert!(!defaults.model.is_empty(), "a default model is set");
    assert_eq!(defaults.api_base, "https://api.anthropic.com/v1");
    assert_eq!(defaults.min_confidence, 0.5, "the `infer-llm` CLI default threshold");
    assert_eq!(defaults.max_bindings, 50);
}

#[test]
fn request_follows_the_messages_api_wire_shape() {
    let (base, rx) = spawn_recording_mock("HTTP/1.1 200 OK", messages_response(json!({"renames": []})));
    let minified = "def q(z):\n    return z.k\n";
    let opts = InferLlmOptions {
        language: Language::Python,
        file_name: None,
        model: "test-model-id".to_string(),
        api_base: format!("{base}/v1"),
        min_confidence: 0.5,
        max_bindings: 7,
    };
    infer_llm(minified, "secret-key", &opts).expect("mock call");
    let request = received(&rx);

    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v1/messages", "POST <api_base>/messages");
    assert_eq!(request.header("x-api-key"), Some("secret-key"));
    assert_eq!(request.header("anthropic-version"), Some("2023-06-01"));
    assert_eq!(request.header("content-type"), Some("application/json"));

    let body = request.json();
    assert_eq!(body["model"], "test-model-id");
    assert!(body["system"].as_str().is_some_and(|s| !s.is_empty()), "a system prompt is sent: {body}");
    let messages = body["messages"].as_array().expect("messages array");
    assert_eq!(messages.len(), 1, "{body}");
    assert_eq!(messages[0]["role"], "user");
    let prompt = request.prompt();
    assert!(prompt.contains(minified), "the prompt embeds the minified source: {prompt}");
    assert!(prompt.contains("python"), "the prompt names the language: {prompt}");
    assert!(mentions_number(&prompt, 7), "the prompt carries the max_bindings cap: {prompt}");
}

#[test]
fn prompt_names_the_source_language() {
    for (language, name) in [
        (Language::JavaScript, "javascript"),
        (Language::TypeScript, "typescript"),
        (Language::Python, "python"),
    ] {
        let (base, rx) = spawn_recording_mock("HTTP/1.1 200 OK", messages_response(json!({"renames": []})));
        let opts = InferLlmOptions {
            language,
            api_base: base,
            ..InferLlmOptions::default()
        };
        infer_llm("a(b)", "fake-key", &opts).expect("mock call");
        let prompt = received(&rx).prompt();
        assert!(prompt.contains(name), "{language:?} prompt names {name}: {prompt}");
    }
}

#[test]
fn api_base_with_a_trailing_slash_still_targets_messages() {
    let (base, rx) = spawn_recording_mock("HTTP/1.1 200 OK", messages_response(json!({"renames": []})));
    let opts = InferLlmOptions {
        api_base: format!("{base}/v1/"),
        ..InferLlmOptions::default()
    };
    infer_llm("a(b)", "fake-key", &opts).expect("mock call");
    assert_eq!(received(&rx).path, "/v1/messages");
}

#[test]
fn http_errors_carry_the_status_and_an_excerpt_of_the_body() {
    let body = r#"{"type":"error","error":{"type":"overloaded_error","message":"try again later"}}"#;
    let (base, _rx) = spawn_recording_mock("HTTP/1.1 529 Site Overloaded", body.to_string());
    let opts = InferLlmOptions {
        api_base: base,
        ..InferLlmOptions::default()
    };
    let err = infer_llm("a(b)", "fake-key", &opts).unwrap_err();
    let InferLlmError::HttpError(message) = &err else {
        panic!("expected HttpError, got {err:?}");
    };
    assert!(message.contains("529"), "status code: {message}");
    assert!(message.contains("try again later"), "body excerpt: {message}");
    let shown = err.to_string();
    assert!(
        shown.contains("529") && shown.contains("try again later"),
        "Display keeps the details: {shown}"
    );

    // A long body (an HTML error page, say) is cut down to an excerpt.
    let page = format!("<html>{}</html>", "x".repeat(4000));
    let (base, _rx) = spawn_recording_mock("HTTP/1.1 502 Bad Gateway", page.clone());
    let opts = InferLlmOptions {
        api_base: base,
        ..InferLlmOptions::default()
    };
    match infer_llm("a(b)", "fake-key", &opts).unwrap_err() {
        InferLlmError::HttpError(message) => {
            assert!(message.contains("502"), "status code: {message}");
            assert!(message.contains("<html>xxx"), "starts with the body: {message}");
            assert!(message.len() < page.len() / 2, "only an excerpt of a long body: {} bytes", message.len());
        }
        other => panic!("expected HttpError, got {other:?}"),
    }
}

#[test]
fn proposals_come_from_the_first_content_block() {
    let body = json!({
        "content": [
            {"type": "text", "text": "```json\n{\"renames\": [{\"from\": \"a\", \"to\": \"alpha\", \"confidence\": 0.9}]}\n```"},
            {"type": "text", "text": "(end of proposals)"},
        ],
    });
    let result = infer_with_body(body.to_string(), InferLlmOptions::default()).expect("mock call");
    assert_eq!(rows(&result), [("a".to_string(), "alpha".to_string(), 0.9)]);
}

#[test]
fn token_counts_are_zero_without_usage_metadata() {
    let body = json!({
        "content": [{"type": "text", "text": "```json\n{\"renames\": []}\n```"}],
    });
    let result = infer_with_body(body.to_string(), InferLlmOptions::default()).expect("mock call");
    assert_eq!(result.stats.total_tokens_in, 0);
    assert_eq!(result.stats.total_tokens_out, 0);
}

#[test]
fn malformed_empty_and_noop_proposals_are_dropped() {
    let body = messages_response(json!({"renames": [
        {"from": "a", "to": "alpha", "confidence": 0.9},
        {"from": "", "to": "emptyFrom", "confidence": 0.9},
        {"from": "e", "to": "", "confidence": 0.9},
        {"from": "n", "to": "n", "confidence": 0.9},
        {"from": "m", "confidence": 0.9},
        {"to": "noFrom", "confidence": 0.9},
    ]}));
    let result = infer_with_body(body, InferLlmOptions::default()).expect("mock call");
    assert_eq!(rows(&result), [("a".to_string(), "alpha".to_string(), 0.9)]);
}

#[test]
fn proposals_without_a_confidence_do_not_pass_the_threshold() {
    let body = messages_response(json!({"renames": [
        {"from": "a", "to": "alpha", "confidence": 0.9},
        {"from": "u", "to": "unrated"},
    ]}));
    let result = infer_with_body(body, InferLlmOptions::default()).expect("mock call");
    assert_eq!(rows(&result), [("a".to_string(), "alpha".to_string(), 0.9)]);
}

#[test]
fn self_rated_confidence_is_clamped_into_the_unit_range() {
    let body = messages_response(json!({"renames": [
        {"from": "a", "to": "alpha", "confidence": 1.7},
        {"from": "b", "to": "beta", "confidence": -0.4},
    ]}));
    let opts = InferLlmOptions {
        min_confidence: 0.0,
        ..InferLlmOptions::default()
    };
    let result = infer_with_body(body, opts).expect("mock call");
    assert_eq!(
        rows(&result),
        [("a".to_string(), "alpha".to_string(), 1.0), ("b".to_string(), "beta".to_string(), 0.0)]
    );
}

#[test]
fn a_proposal_exactly_at_the_threshold_is_kept() {
    let body = messages_response(json!({"renames": [
        {"from": "a", "to": "alpha", "confidence": 0.6},
        {"from": "b", "to": "beta", "confidence": 0.59},
    ]}));
    let opts = InferLlmOptions {
        min_confidence: 0.6,
        ..InferLlmOptions::default()
    };
    let result = infer_with_body(body, opts).expect("mock call");
    assert_eq!(rows(&result), [("a".to_string(), "alpha".to_string(), 0.6)]);
}

#[test]
fn entries_are_sorted_by_minified_name_and_keep_their_confidence() {
    let body = messages_response(json!({"renames": [
        {"from": "c", "to": "gamma", "confidence": 0.7},
        {"from": "a", "to": "alpha", "confidence": 0.9},
        {"from": "b", "to": "beta", "confidence": 0.8},
    ]}));
    let result = infer_with_body(body, InferLlmOptions::default()).expect("mock call");
    assert_eq!(
        rows(&result),
        [
            ("a".to_string(), "alpha".to_string(), 0.9),
            ("b".to_string(), "beta".to_string(), 0.8),
            ("c".to_string(), "gamma".to_string(), 0.7),
        ]
    );
}

#[test]
fn only_the_first_json_fence_is_parsed() {
    // A later code block (an example the model added) must not be read as
    // part of the proposals.
    let text = "```json\n{\"renames\": [{\"from\": \"a\", \"to\": \"alpha\", \"confidence\": 0.9}]}\n```\nFor example:\n```js\nalpha(1);\n```";
    let body = json!({"content": [{"type": "text", "text": text}]});
    let result = infer_with_body(body.to_string(), InferLlmOptions::default()).expect("mock call");
    assert_eq!(rows(&result), [("a".to_string(), "alpha".to_string(), 0.9)]);
}

/// The whole reply is parsed as JSON only when it has no ```json fence, so
/// a fenced block that does not parse is an error even when the whole reply
/// happens to be JSON.
#[test]
fn a_json_fence_that_does_not_parse_is_an_error() {
    let text = "{\"renames\": [{\"from\": \"a\", \"to\": \"alpha\", \"confidence\": 0.9}], \"note\": \"```json not json```\"}";
    assert!(serde_json::from_str::<Value>(text).is_ok(), "the whole reply is JSON");
    let body = json!({"content": [{"type": "text", "text": text}]});
    let err = infer_with_body(body.to_string(), InferLlmOptions::default()).unwrap_err();
    assert!(matches!(err, InferLlmError::JsonParseError(_)), "got {err:?}");
}

#[test]
fn a_response_body_that_is_not_json_is_a_json_parse_error() {
    let err = infer_with_body("<html>gateway hiccup</html>".to_string(), InferLlmOptions::default()).unwrap_err();
    assert!(matches!(err, InferLlmError::JsonParseError(_)), "got {err:?}");
}

#[test]
fn a_response_without_text_content_is_a_shape_error() {
    let err = infer_with_body(json!({"content": []}).to_string(), InferLlmOptions::default()).unwrap_err();
    assert!(matches!(err, InferLlmError::ResponseShapeError(_)), "got {err:?}");
}

#[test]
fn proposals_without_a_renames_array_are_a_shape_error() {
    let err = infer_with_body(messages_response(json!({"proposals": []})), InferLlmOptions::default()).unwrap_err();
    assert!(matches!(err, InferLlmError::ResponseShapeError(_)), "got {err:?}");
}

#[test]
fn infer_llm_errors_display_their_details() {
    assert!(InferLlmError::NoApiKey.to_string().contains("API key"));
    for (err, detail) in [
        (InferLlmError::HttpError("status 503".to_string()), "status 503"),
        (InferLlmError::JsonParseError("unterminated fence".to_string()), "unterminated fence"),
        (InferLlmError::ResponseShapeError("no content".to_string()), "no content"),
    ] {
        assert!(err.to_string().contains(detail), "{err:?} displays {detail:?}: {err}");
    }
}

// ---------------------------------------------------------------------------
// `ct-mapping-tools infer-llm` driven through the real binary.
// ---------------------------------------------------------------------------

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

fn write_minified(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, "function a(b){return b;}").unwrap();
    path
}

/// `ct-mapping-tools infer-llm <minified>` with no API key in its environment.
fn infer_llm_cli(minified: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ct-mapping-tools"));
    cmd.arg("infer-llm")
        .arg(minified)
        .env_remove("CT_LLM_API_KEY")
        .env_remove("ANTHROPIC_API_KEY");
    cmd
}

#[test]
fn cli_infer_llm_writes_the_proposed_renames() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_minified(dir.path(), "app.min.js");
    let (base, rx) = spawn_recording_mock(
        "HTTP/1.1 200 OK",
        messages_response(json!({"renames": [
            {"from": "a", "to": "identity", "confidence": 0.9},
            {"from": "b", "to": "value", "confidence": 0.6},
        ]})),
    );
    let out = infer_llm_cli(&minified)
        .env("CT_LLM_API_KEY", "ct-llm-key")
        .env("ANTHROPIC_API_KEY", "anthropic-key")
        .args([
            "--api-base",
            &base,
            "--model",
            "custom-model",
            "--max-bindings",
            "7",
            "--min-confidence",
            "0.8",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let list: RenameListFile = toml::from_str(&String::from_utf8(out.stdout).unwrap()).expect("rename list");
    assert_eq!(
        list.rename,
        vec![RawEntry {
            file: "app.min.js".to_string(),
            scope: Some("global".to_string()),
            from: "a".to_string(),
            to: "identity".to_string(),
        }],
        "0.6 is below --min-confidence 0.8; `file` defaults to the basename"
    );

    let request = received(&rx);
    assert_eq!(
        request.header("x-api-key"),
        Some("ct-llm-key"),
        "CT_LLM_API_KEY wins over ANTHROPIC_API_KEY"
    );
    assert_eq!(request.json()["model"], "custom-model");
    let prompt = request.prompt();
    assert!(mentions_number(&prompt, 7), "--max-bindings reaches the prompt: {prompt}");
}

#[test]
fn cli_infer_llm_falls_back_to_anthropic_api_key() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_minified(dir.path(), "app.min.js");
    let (base, rx) = spawn_recording_mock("HTTP/1.1 200 OK", messages_response(json!({"renames": []})));
    let out = infer_llm_cli(&minified)
        .env("ANTHROPIC_API_KEY", "anthropic-key")
        .args(["--api-base", &base])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let request = received(&rx);
    assert_eq!(request.header("x-api-key"), Some("anthropic-key"));
    assert_eq!(
        request.json()["model"],
        InferLlmOptions::default().model,
        "without --model the CLI asks for the library's default model"
    );
}

#[test]
fn cli_infer_llm_treats_an_empty_key_as_unset() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_minified(dir.path(), "app.min.js");
    let unset = infer_llm_cli(&minified).output().unwrap();
    let empty = infer_llm_cli(&minified).env("CT_LLM_API_KEY", "").output().unwrap();
    assert!(unset.status.success() && empty.status.success());
    assert!(String::from_utf8_lossy(&unset.stdout).contains("SKIP infer-llm"));
    assert_eq!(
        String::from_utf8_lossy(&empty.stdout),
        String::from_utf8_lossy(&unset.stdout),
        "an empty key is skipped exactly like a missing one"
    );
}

#[test]
fn cli_infer_llm_checks_min_confidence_even_without_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_minified(dir.path(), "app.min.js");
    let out = infer_llm_cli(&minified).args(["--min-confidence", "2"]).output().unwrap();
    assert!(!out.status.success(), "--min-confidence 2 must be rejected");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--min-confidence"), "error names the flag: {stderr}");

    for bound in ["0", "1.0"] {
        let out = infer_llm_cli(&minified).args(["--min-confidence", bound]).output().unwrap();
        assert!(
            out.status.success(),
            "--min-confidence {bound} is valid: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn cli_infer_llm_reports_api_failures() {
    let dir = tempfile::tempdir().unwrap();
    let minified = write_minified(dir.path(), "app.min.js");
    let (base, _rx) = spawn_recording_mock(
        "HTTP/1.1 401 Unauthorized",
        r#"{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}"#.to_string(),
    );
    let out = infer_llm_cli(&minified)
        .env("CT_LLM_API_KEY", "bad-key")
        .args(["--api-base", &base])
        .output()
        .unwrap();
    assert!(!out.status.success(), "an API failure must not exit 0");
    assert!(out.stdout.is_empty(), "no rename list on failure");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("401") && stderr.contains("invalid x-api-key"), "stderr: {stderr}");
}
