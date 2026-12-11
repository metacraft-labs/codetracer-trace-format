//! `codetracer-managed-upload direct-mcr-finalize` stores each slice on
//! `replication.target_replicas` servers of the ctfs pool, not on every server
//! the pool lists.
//!
//! A static trace-storage config's pool names every server that can take that
//! pool's objects; `replication.target_replicas` is how many copies of each
//! shard a recording keeps, and the control plane checks that the finalize
//! names exactly that many. A pool can name more servers than the target, so
//! the helper must store each slice on `target_replicas` distinct servers of
//! the pool, the first ones it lists, and name only those in the finalize: a
//! copy on any other server is bytes no recording names.
//!
//! The test runs the real helper binary as a subprocess against one stand-in
//! HTTP server playing the Enterprise lease endpoint, the trace-storage
//! service's direct-storage finalize route and two storage nodes, told apart
//! by the path their base URLs end in. Like
//! `direct_mcr_finalize_file_objects.rs`, it checks what the helper sends.

use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::Path,
    process::Command,
    sync::mpsc,
    thread,
    time::Duration,
};

const TENANT: &str = "tenant-tr";
const RECORDING: &str = "recording-tr";

/// One request the stand-in server received.
#[derive(Debug)]
struct Received {
    request_line: String,
    body: Vec<u8>,
}

/// Serves the lease checkout, storage PUTs and the finalize until the
/// finalize arrives, sending every request to the returned receiver.
fn start_stand_in_services() -> (String, mpsc::Receiver<Received>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || loop {
        let (mut stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let (header, body) = read_http_request(&mut stream);
        let request_line = header.lines().next().unwrap_or_default().to_string();
        let (status, answer) = if request_line.starts_with("POST /api/v1/license/sessions/checkout") {
            ("200 OK", r#"{"leaseId":"lease-tr","expiresAt":"2026-12-31T12:00:00Z"}"#)
        } else {
            ("204 No Content", "")
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
            answer.len()
        );
        stream.write_all(response.as_bytes()).unwrap();
        let done = request_line.contains("/finalize");
        tx.send(Received { request_line, body }).unwrap();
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

/// A direct-storage config whose ctfs pool lists two storage servers, each a
/// node of the stand-in server, and keeps one replica of each shard.
fn write_storage_config(dir: &Path, base: &str) -> String {
    let server = |id: &str| {
        serde_json::json!({
            "id": id,
            "pool": "ctfs-hot",
            "endpoint": { "scheme": "http", "base_url": format!("{base}/{id}") },
            "credential_ref": { "provider": "env", "key": "CODETRACER_STORE_TOKEN" }
        })
    };
    let config = serde_json::json!({
        "schema": "codetracer.trace-storage.v1",
        "service": {
            "service_name": "checkout-api",
            "environment": "staging",
            "instance_id": "checkout-api-1",
            "tenant_id": TENANT,
            "organization_id": "org-tr"
        },
        "organization_id": "org-tr",
        "mode": { "direct_storage": { "control_plane_url": base } },
        "enterprise_lease": {
            "endpoint_url": format!("{base}/api/v1/license/sessions/checkout"),
            "credential_ref": { "provider": "env", "key": "CODETRACER_ENTERPRISE_LEASE_TOKEN" },
            "organization_id": "org-tr",
            "client_session_id": "tr-direct-storage",
            "session_kind": "recording",
            "product_name": "CodeTracer On-Prem",
            "workload_identity": "checkout-api",
            "trace_identity": "checkout-api-1"
        },
        "storage_servers": [server("store-a"), server("store-b")],
        "pools": [
            { "id": "ctfs-hot", "purpose": "ctfs", "server_ids": ["store-a", "store-b"] },
            { "id": "artifacts-hot", "purpose": "materialized_artifact", "server_ids": ["store-a"] },
            { "id": "manifest-hot", "purpose": "manifest", "server_ids": ["store-a"] }
        ],
        "split_policy": { "enabled": true, "max_segment_bytes": 67108864, "checkpoint_aligned": true },
        "shard_policy": { "enabled": false, "shard_count": 1, "block_range_bytes": 8388608 },
        "materialized_artifact_policy": { "pool": "artifacts-hot", "max_artifact_bytes": 104857600 },
        "replication": { "min_replicas": 1, "target_replicas": 1, "placement": "distinct_servers" },
        "retention": { "retained_for_days": 30, "delete_after_days": 90 }
    });
    let path = dir.join("storage-config.json");
    fs::write(&path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    path.to_string_lossy().into_owned()
}

#[test]
fn direct_mcr_finalize_stores_each_slice_on_target_replicas_servers_of_a_larger_pool() {
    let dir = tempfile::tempdir().unwrap();
    let (base, received, server) = start_stand_in_services();
    let config = write_storage_config(dir.path(), &base);
    let slice = dir.path().join("slice_0000.ct");
    fs::write(&slice, b"slice-bytes").unwrap();

    let args: Vec<String> = [
        "direct-mcr-finalize",
        "--storage-config",
        &config,
        "--recording-id",
        RECORDING,
        "--object-key-prefix",
        &format!("traces/{TENANT}/{RECORDING}/direct"),
        "--idempotency-key",
        "tr-1",
        "--slice",
        &slice.to_string_lossy(),
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    let output = Command::new(env!("CARGO_BIN_EXE_codetracer-managed-upload"))
        .args(&args)
        .env("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "helper failed: {stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    server.join().unwrap();
    let requests: Vec<Received> = received.try_iter().collect();

    // One PUT of the slice across the two nodes, to the first server the pool
    // lists.
    let puts: Vec<&str> = requests
        .iter()
        .filter(|r| r.request_line.starts_with("PUT "))
        .map(|r| r.request_line.split(' ').nth(1).unwrap())
        .collect();
    let key = format!("traces/{TENANT}/{RECORDING}/direct/segment_0000_replica_store-a.ct");
    assert_eq!(puts, vec![format!("/store-a/objects/{}", urlencoding::encode(&key))], "slice PUTs");

    // The finalize names that one replica, and only it, for the slice's shard.
    let finalize = requests.iter().find(|r| r.request_line.contains("/finalize")).expect("a finalize");
    let body: serde_json::Value = serde_json::from_slice(&finalize.body).unwrap();
    let segments = body["recordingManifest"]["shardedMcrSegments"].as_array().expect("shardedMcrSegments");
    assert_eq!(segments.len(), 1);
    let shards = segments[0]["shards"].as_array().expect("shards");
    assert_eq!(shards.len(), 1);
    let replicas = shards[0]["replicas"].as_array().expect("replicas");
    assert_eq!(replicas.len(), 1, "replicas of the shard: {replicas:?}");
    assert_eq!(replicas[0]["storageServerId"], "store-a");
    assert_eq!(replicas[0]["storagePoolId"], "ctfs-hot");
    assert_eq!(replicas[0]["objectKey"], serde_json::json!(key));
    assert_eq!(replicas[0]["storageEndpointUri"], serde_json::json!(format!("{base}/store-a")));
    assert!(stdout.contains("replicas_per_segment=1"), "stdout: {stdout}");
}
