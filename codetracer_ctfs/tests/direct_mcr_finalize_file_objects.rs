//! `codetracer-managed-upload direct-mcr-finalize --file-object <path>`: a
//! direct-storage upload stores the recording's file objects once and names
//! them in the finalize, as the managed upload does.
//!
//! A split recording's slices carry each mapped file's content hash and size
//! but none of its bytes, so a slice copied to another host replays only where
//! the recorded program and its libraries are readable. The recorder writes
//! each file its portable recording bundles as a file object,
//! `<staging>/cas/files/<2 hex>/<32 hex>`, and hands the paths to this helper.
//! The helper must store each one once, at its relative path below the
//! upload's slice prefix (`traces/<tenant>/<recording>/slices/cas/files/...`,
//! the only key the trace-storage service's finalize accepts for a file
//! object), and name it in the finalize's `fileObjects` with its relative
//! path, length, SHA-256 and the storage node that holds it. It refuses,
//! naming what is wrong and before storing a byte, a call without a slice, a
//! file object named twice, a ctfs pool with fewer servers than the replica
//! target, and an empty slice.
//!
//! The test runs the real helper binary as a subprocess, with real files and
//! real HTTP over loopback. What it talks to is one stand-in HTTP server
//! playing three external services: the Enterprise lease endpoint, the storage
//! node (`PUT /objects/<key>`) and the trace-storage service's direct-storage
//! finalize route. Those are separate deployments of another codebase that
//! cannot run inside a Rust test; the stand-in records exactly what the helper
//! sends them, which is the contract under test, and answers as the existing
//! direct-storage tests in `trace_storage.rs` do.

use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::Path,
    process::Command,
    sync::mpsc,
    thread,
    time::Duration,
};

const TENANT: &str = "tenant-fo";
const RECORDING: &str = "recording-fo";
const DIGEST_A: &str = "0123456789abcdef0123456789abcdef";
const DIGEST_B: &str = "fedcba9876543210fedcba9876543210";

/// One request the stand-in server received.
#[derive(Debug)]
struct Received {
    request_line: String,
    authorization: Option<String>,
    body: Vec<u8>,
}

/// Serves the lease checkout, storage PUTs and the finalize until the
/// finalize arrives (or the helper hangs up), sending every request to the
/// returned receiver.
fn start_stand_in_services() -> (String, mpsc::Receiver<Received>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || loop {
        let (mut stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (header, body) = read_http_request(&mut stream);
        let request_line = header.lines().next().unwrap_or_default().to_string();
        let authorization = header.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("authorization").then(|| value.trim().to_string())
        });
        let (status, answer) = if request_line.starts_with("POST /api/v1/license/sessions/checkout") {
            ("200 OK", r#"{"leaseId":"lease-fo","expiresAt":"2026-12-31T12:00:00Z"}"#)
        } else {
            ("204 No Content", "")
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
            answer.len()
        );
        let done = request_line.contains("/finalize");
        // Recorded before it is answered, so the helper cannot exit before
        // every request it made is in the channel.
        tx.send(Received {
            request_line,
            authorization,
            body,
        })
        .unwrap();
        stream.write_all(response.as_bytes()).unwrap();
        if done {
            break;
        }
    });
    (base, rx, handle)
}

fn read_http_request(stream: &mut impl Read) -> (String, Vec<u8>) {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 4096];
    loop {
        let read = stream.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..read]);
        if let Some(header_end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..header_end]).to_string();
            let content_length = header
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            let body_start = header_end + 4;
            if bytes.len() >= body_start + content_length {
                return (header, bytes[body_start..body_start + content_length].to_vec());
            }
        }
    }
    (String::from_utf8_lossy(&bytes).to_string(), Vec::new())
}

/// A direct-storage config whose every endpoint is the stand-in server: one
/// ctfs-pool storage server, one replica.
fn write_storage_config(dir: &Path, base: &str) -> String {
    let config = serde_json::json!({
        "schema": "codetracer.trace-storage.v1",
        "service": {
            "service_name": "checkout-api",
            "environment": "staging",
            "instance_id": "checkout-api-1",
            "tenant_id": TENANT,
            "organization_id": "org-fo"
        },
        "organization_id": "org-fo",
        "mode": { "direct_storage": { "control_plane_url": base } },
        "enterprise_lease": {
            "endpoint_url": format!("{base}/api/v1/license/sessions/checkout"),
            "credential_ref": { "provider": "env", "key": "CODETRACER_ENTERPRISE_LEASE_TOKEN" },
            "organization_id": "org-fo",
            "client_session_id": "fo-direct-storage",
            "session_kind": "recording",
            "product_name": "CodeTracer On-Prem",
            "workload_identity": "checkout-api",
            "trace_identity": "checkout-api-1"
        },
        "storage_servers": [{
            "id": "store-a",
            "pool": "ctfs-hot",
            "endpoint": { "scheme": "http", "base_url": base },
            "credential_ref": { "provider": "env", "key": "CODETRACER_STORE_A_TOKEN" }
        }],
        "pools": [
            { "id": "ctfs-hot", "purpose": "ctfs", "server_ids": ["store-a"] },
            { "id": "artifacts-hot", "purpose": "materialized_artifact", "server_ids": ["store-a"] },
            { "id": "manifest-hot", "purpose": "manifest", "server_ids": ["store-a"] }
        ],
        "split_policy": { "enabled": true, "max_segment_bytes": 67108864, "checkpoint_aligned": true },
        "shard_policy": { "enabled": false, "shard_count": 1, "block_range_bytes": 8388608 },
        "materialized_artifact_policy": { "pool": "artifacts-hot", "max_artifact_bytes": 104857600 },
        "replication": { "min_replicas": 1, "target_replicas": 1, "placement": "same_pool" },
        "retention": { "retained_for_days": 30, "delete_after_days": 90 }
    });
    let path = dir.join("storage-config.json");
    fs::write(&path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    path.to_string_lossy().into_owned()
}

/// Writes `bytes` as the file object `digest` under `staging`, where the
/// recorder writes them, and returns its path.
fn write_file_object(staging: &Path, digest: &str, bytes: &[u8]) -> String {
    let path = staging.join("cas/files").join(&digest[..2]).join(digest);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, bytes).unwrap();
    path.to_string_lossy().into_owned()
}

fn helper(args: &[String]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_codetracer-managed-upload"));
    command.args(args).env("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");
    command
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn direct_mcr_finalize_stores_each_file_object_once_and_names_it() {
    let dir = tempfile::tempdir().unwrap();
    let (base, received, server) = start_stand_in_services();
    let config = write_storage_config(dir.path(), &base);
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"slice-bytes").unwrap();
    let staging = dir.path().join("staging");
    let program = b"the recorded program's bytes".to_vec();
    let library = b"a library it maps".to_vec();
    let object_a = write_file_object(&staging, DIGEST_A, &program);
    let object_b = write_file_object(&staging, DIGEST_B, &library);

    let args: Vec<String> = [
        "direct-mcr-finalize",
        "--storage-config",
        &config,
        "--recording-id",
        RECORDING,
        // A prefix that is not the upload's slice prefix, as the trace-storage
        // service's own direct-storage test passes: the slices go under it, the
        // file objects under the slice prefix the service requires.
        "--object-key-prefix",
        &format!("traces/{TENANT}/{RECORDING}/direct"),
        "--idempotency-key",
        "fo-1",
        "--slice",
        &slice.to_string_lossy(),
        "--file-object",
        &object_a,
        "--file-object",
        &object_b,
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let output = helper(&args).output().unwrap();
    assert!(
        output.status.success(),
        "helper failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    server.join().unwrap();

    let requests: Vec<Received> = received.try_iter().collect();
    let puts: BTreeMap<String, Vec<u8>> = requests
        .iter()
        .filter(|r| r.request_line.starts_with("PUT /objects/"))
        .map(|r| {
            let encoded = r.request_line.split(' ').nth(1).unwrap().trim_start_matches("/objects/");
            (urlencoding::decode(encoded).unwrap().into_owned(), r.body.clone())
        })
        .collect();
    let key_a = format!("traces/{TENANT}/{RECORDING}/slices/cas/files/01/{DIGEST_A}");
    let key_b = format!("traces/{TENANT}/{RECORDING}/slices/cas/files/fe/{DIGEST_B}");
    // Each file object stored exactly once, with its bytes, beside the slice.
    assert_eq!(puts.get(&key_a), Some(&program), "stored: {:?}", puts.keys().collect::<Vec<_>>());
    assert_eq!(puts.get(&key_b), Some(&library));
    assert_eq!(
        requests.iter().filter(|r| r.request_line.contains("cas%2Ffiles")).count(),
        2,
        "one PUT per file object"
    );
    assert!(puts.contains_key(&format!("traces/{TENANT}/{RECORDING}/direct/segment_0000_replica_store-a.ct")));

    let finalize = requests.iter().find(|r| r.request_line.contains("/finalize")).expect("a finalize");
    // The finalize presents the lease's bearer, the token that checked it
    // out; the storage node never sees it.
    assert_eq!(finalize.authorization.as_deref(), Some("Bearer test-token"));
    assert!(
        requests
            .iter()
            .filter(|r| r.request_line.starts_with("PUT /objects/"))
            .all(|r| r.authorization.is_none()),
        "the lease's bearer was sent to a storage node"
    );
    let body: serde_json::Value = serde_json::from_slice(&finalize.body).unwrap();
    let file_objects = body["recordingManifest"]["fileObjects"].as_array().expect("fileObjects");
    assert_eq!(file_objects.len(), 2);
    for (entry, (key, digest, bytes)) in file_objects.iter().zip([(&key_a, DIGEST_A, &program), (&key_b, DIGEST_B, &library)]) {
        assert_eq!(entry["objectKey"], serde_json::json!(key));
        assert_eq!(entry["relativePath"], serde_json::json!(format!("cas/files/{}/{digest}", &digest[..2])));
        assert_eq!(entry["contentLength"], serde_json::json!(bytes.len()));
        assert_eq!(entry["contentHash"], serde_json::json!(format!("sha256:{}", sha256_hex(bytes))));
        assert_eq!(entry["uploadCompletionState"], "complete");
        assert_eq!(entry["retentionStatus"], "available");
        assert_eq!(entry["storagePoolId"], "ctfs-hot");
        assert_eq!(entry["storageServerId"], "store-a");
        assert_eq!(entry["storageEndpointUri"], serde_json::json!(base));
    }
}

#[test]
fn direct_mcr_finalize_refuses_a_file_object_not_named_by_its_digest_before_storing_anything() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("storage-config.json");
    // Never read: the argument is refused first, so no service is contacted.
    fs::write(&config, b"{}").unwrap();
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"slice-bytes").unwrap();
    let stray = dir.path().join("program");
    fs::write(&stray, b"bytes").unwrap();
    let args: Vec<String> = [
        "direct-mcr-finalize",
        "--storage-config",
        &config.to_string_lossy(),
        "--recording-id",
        RECORDING,
        "--object-key-prefix",
        "p",
        "--idempotency-key",
        "fo-2",
        "--slice",
        &slice.to_string_lossy(),
        "--file-object",
        &stray.to_string_lossy(),
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let output = helper(&args).output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cas/files/<2 hex>/<32 hex>"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// `direct-mcr-finalize` with the required arguments and `extra`, run with
/// the storage config at `config`; it must fail. Its stderr.
fn refused(config: &str, extra: &[&str]) -> String {
    let mut args: Vec<String> = [
        "direct-mcr-finalize",
        "--storage-config",
        config,
        "--recording-id",
        RECORDING,
        "--object-key-prefix",
        "p",
        "--idempotency-key",
        "fo-3",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    args.extend(extra.iter().map(|s| s.to_string()));
    let output = helper(&args).output().unwrap();
    assert!(!output.status.success(), "the helper accepted {extra:?}");
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn direct_mcr_finalize_refuses_a_call_without_a_slice() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("storage-config.json");
    // Never read: the arguments are refused first.
    fs::write(&config, b"{}").unwrap();
    let stderr = refused(&config.to_string_lossy(), &[]);
    assert!(stderr.contains("at least one --slice <path> is required"), "stderr: {stderr}");
}

#[test]
fn direct_mcr_finalize_refuses_a_file_object_named_twice() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("storage-config.json");
    // Never read: the arguments are refused first.
    fs::write(&config, b"{}").unwrap();
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"slice-bytes").unwrap();
    let object = write_file_object(&dir.path().join("staging"), DIGEST_A, b"program");
    let stderr = refused(
        &config.to_string_lossy(),
        &["--slice", &slice.to_string_lossy(), "--file-object", &object, "--file-object", &object],
    );
    assert!(
        stderr.contains(&format!("--file-object names the file object {DIGEST_A} twice")),
        "stderr: {stderr}"
    );
}

#[test]
fn direct_mcr_finalize_refuses_a_ctfs_pool_smaller_than_its_replica_target() {
    let dir = tempfile::tempdir().unwrap();
    // Nothing listens there: a helper that went on to take the lease would
    // fail with another message.
    let config = write_storage_config(dir.path(), "http://127.0.0.1:9");
    let mut json: serde_json::Value = serde_json::from_str(&fs::read_to_string(&config).unwrap()).unwrap();
    json["replication"]["target_replicas"] = serde_json::json!(2);
    fs::write(&config, serde_json::to_vec_pretty(&json).unwrap()).unwrap();
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"slice-bytes").unwrap();
    let stderr = refused(&config, &["--slice", &slice.to_string_lossy()]);
    assert!(
        stderr.contains("ctfs storage pool has 1 server(s) but target_replicas is 2"),
        "stderr: {stderr}"
    );
}

#[test]
fn direct_mcr_finalize_refuses_an_empty_slice_before_storing_anything() {
    let dir = tempfile::tempdir().unwrap();
    // The stand-in keeps waiting for a finalize that never comes; its thread
    // ends with the test binary.
    let (base, received, _server) = start_stand_in_services();
    let config = write_storage_config(dir.path(), &base);
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"").unwrap();
    let stderr = refused(&config, &["--slice", &slice.to_string_lossy()]);
    assert!(
        stderr.contains(&format!("refusing to upload empty MCR slice: {}", slice.display())),
        "stderr: {stderr}"
    );
    let requests: Vec<String> = received.try_iter().map(|r| r.request_line).collect();
    assert!(
        matches!(&requests[..], [lease] if lease.starts_with("POST /api/v1/license/sessions/checkout")),
        "exactly one request, the lease checkout: {requests:?}"
    );
}
