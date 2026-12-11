use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::Path,
    sync::mpsc,
    thread,
    time::Duration,
};

use codetracer_ctfs::trace_storage::LogicalCtfsBlockReader;
use codetracer_ctfs::trace_storage::{
    CodetracerCiSenderBackend, CodetracerCiSenderConfig, DataState, DirectStorageSenderBackend, DirectStorageTransport, EnterpriseLeaseChecker,
    EnterpriseLeaseGrant, FinalizeState, HttpDirectStorageTransport, HttpEnterpriseLeaseChecker, LeaseBearer, LifecycleState, ManagedFinalizeRequest,
    ManagedTraceSender, ManagedUploadKind, ManagedUploadObject, ManagedUploadReceipt, MaterializedLanguage, PlacedObject, Placement, ReplayStart,
    ReplicationState, RetryState, SenderError, SenderHealth, ServiceIdentity, SharedSenderBackend, StorageMode, StorageServer, TraceSource,
    TraceStorageConfig, TraceStorageManifest, UploadState, TRACE_STORAGE_SCHEMA,
};
use serde_json::json;

fn fixture(name: &str) -> String {
    fs::read_to_string(Path::new("tests/fixtures/trace_storage").join(name)).unwrap()
}

#[test]
fn test_shared_trace_storage_config_roundtrip() {
    let config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    assert_eq!(config.schema, TRACE_STORAGE_SCHEMA);
    config.validate().unwrap();
    assert_eq!(config.organization_id.as_deref(), Some("org-enterprise-a"));
    let lease = config.enterprise_lease.as_ref().unwrap();
    assert_eq!(lease.organization_id, "org-enterprise-a");
    assert_eq!(lease.credential_ref.key, "CODETRACER_ENTERPRISE_LEASE_TOKEN");
    match &config.mode {
        StorageMode::DirectStorage { control_plane_url } => {
            assert_eq!(control_plane_url, "https://ci.example.test/trace-storage")
        }
        StorageMode::ManagedUpload { .. } => panic!("expected direct storage fixture"),
    }
    assert_eq!(config.storage_servers[0].endpoint.base_url, "https://store-a.example.test");
    assert_eq!(config.storage_servers[0].credential_ref.key, "CODETRACER_STORE_A_TOKEN");
    assert_eq!(config.storage_servers.len(), 2);
    assert_eq!(config.pools[0].server_ids, ["store-a", "store-b"]);
    assert!(config.split_policy.enabled);
    assert_eq!(config.split_policy.max_segment_bytes, 67_108_864);
    assert!(config.shard_policy.enabled);
    assert_eq!(config.shard_policy.block_range_bytes, 8_388_608);
    assert_eq!(config.materialized_artifact_policy.pool, "artifacts-hot");
    assert_eq!(config.replication.target_replicas, 2);
    assert_eq!(config.retention.retained_for_days, 30);

    let reparsed = TraceStorageConfig::from_json(&config.to_json_pretty().unwrap()).unwrap();
    assert_eq!(reparsed, config);
}

#[test]
fn test_direct_storage_config_requires_enterprise_lease() {
    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    config.enterprise_lease = None;

    let error = config.validate().unwrap_err();
    assert!(!error.retryable);
    assert!(error.message.contains("enterprise_lease"));
}

#[test]
fn test_shared_trace_storage_config_roundtrip_managed_upload() {
    let config = TraceStorageConfig::from_json(&fixture("storage_config.managed_upload.json")).unwrap();
    assert_eq!(config.schema, TRACE_STORAGE_SCHEMA);
    config.validate().unwrap();
    match &config.mode {
        StorageMode::ManagedUpload { control_plane_url } => {
            assert_eq!(control_plane_url, "https://ci.example.test/managed-upload")
        }
        StorageMode::DirectStorage { .. } => panic!("expected managed upload fixture"),
    }
    assert_eq!(config.service.environment, "production");
    assert_eq!(config.storage_servers[1].endpoint.base_url, "https://managed-store-b.example.test");
    assert_eq!(config.storage_servers[1].credential_ref.provider, "vault");
    assert_eq!(config.pools[0].server_ids, ["managed-store-a", "managed-store-b"]);
    assert_eq!(config.split_policy.max_segment_bytes, 33_554_432);
    assert_eq!(config.shard_policy.shard_count, 8);
    assert_eq!(config.shard_policy.block_range_bytes, 4_194_304);
    assert_eq!(config.replication.min_replicas, 2);
    assert_eq!(config.replication.target_replicas, 3);
    assert_eq!(config.retention.delete_after_days, 45);

    let reparsed = TraceStorageConfig::from_json(&config.to_json_pretty().unwrap()).unwrap();
    assert_eq!(reparsed, config);
}

#[test]
fn test_shared_manifest_models_all_trace_source_variants() {
    let cases = [
        ("manifest.single_ctfs.json", "single"),
        ("manifest.split_ctfs.json", "split"),
        ("manifest.sharded_split_ctfs.json", "sharded"),
        ("manifest.python_materialized.json", "python"),
        ("manifest.ruby_materialized.json", "ruby"),
        ("manifest.javascript_materialized.json", "javascript"),
    ];

    for (file, label) in cases {
        let manifest = TraceStorageManifest::from_json(&fixture(file)).unwrap();
        assert_eq!(manifest.schema, TRACE_STORAGE_SCHEMA, "{label}");
        assert_eq!(manifest.lifecycle, LifecycleState::Finalized, "{label}");

        match (&manifest.source, label) {
            (TraceSource::SingleCtfs { file, .. }, "single") => assert_eq!(file.placement.pool, "ctfs-hot"),
            (TraceSource::SplitCtfs { segments, .. }, "split") => assert_eq!(segments.len(), 2),
            (TraceSource::ShardedSplitCtfs { segments, .. }, "sharded") => {
                assert_eq!(segments[0].shards[0].replicas.len(), 2)
            }
            (TraceSource::MaterializedArtifact { language, artifact, .. }, "python") => {
                assert_eq!(*language, MaterializedLanguage::Python);
                assert_eq!(artifact.placement.pool, "artifacts-hot");
            }
            (TraceSource::MaterializedArtifact { language, .. }, "ruby") => {
                assert_eq!(*language, MaterializedLanguage::Ruby)
            }
            (TraceSource::MaterializedArtifact { language, .. }, "javascript") => {
                assert_eq!(*language, MaterializedLanguage::Javascript)
            }
            _ => panic!("unexpected source variant for {label}"),
        }

        let reparsed = TraceStorageManifest::from_json(&manifest.to_json_pretty().unwrap()).unwrap();
        assert_eq!(reparsed, manifest, "{label}");
    }
}

/// A recording's file objects (`source.file_objects`): each a whole file its
/// replay maps, named by the content hash `filemap.bin` records, at
/// `cas/files/<2 hex>/<32 hex>`. The field is optional and additive for every
/// kind, as in the Nim `TraceSource.fileObjects`: a manifest without it reads
/// as having none and is written back without the key; one with it round-trips
/// it; an entry not named by a digest is refused, because a reader writes each
/// file object to that path beside the trace.
#[test]
fn test_manifest_carries_file_objects_named_by_their_digest() {
    let digest = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        codetracer_ctfs::trace_storage::file_object_relative_path(digest).unwrap(),
        "cas/files/01/0123456789abcdef0123456789abcdef"
    );
    assert!(codetracer_ctfs::trace_storage::file_object_relative_path("0123456789ABCDEF0123456789ABCDEF").is_err());
    assert_eq!(
        codetracer_ctfs::trace_storage::file_object_digest(&format!("traces/t/r/slices/cas/files/01/{digest}")).as_deref(),
        Some(digest)
    );
    assert_eq!(
        codetracer_ctfs::trace_storage::file_object_digest(&format!("cas/files/02/{digest}")),
        None
    );
    assert_eq!(
        codetracer_ctfs::trace_storage::file_object_digest(&format!("cas/blobs/01/{digest}")),
        None
    );
    assert_eq!(
        codetracer_ctfs::trace_storage::direct_storage_file_object_key("tenant-a", "rec-1", digest).unwrap(),
        format!("traces/tenant-a/rec-1/slices/cas/files/01/{digest}")
    );
    assert!(codetracer_ctfs::trace_storage::direct_storage_file_object_key("tenant/a", "rec-1", digest).is_err());

    for name in [
        "manifest.single_ctfs.json",
        "manifest.split_ctfs.json",
        "manifest.sharded_split_ctfs.json",
        "manifest.python_materialized.json",
    ] {
        let without = TraceStorageManifest::from_json(&fixture(name)).unwrap();
        assert!(without.source.file_objects().is_empty(), "{name}");
        let written: serde_json::Value = serde_json::from_str(&without.to_json_pretty().unwrap()).unwrap();
        assert!(written["source"].get("file_objects").is_none(), "{name}: an empty list is not written");

        let mut value: serde_json::Value = serde_json::from_str(&fixture(name)).unwrap();
        value["source"]["file_objects"] = json!([{
            "object_id": format!("traces/tenant-a/rec/slices/cas/files/01/{digest}"),
            "uri": format!("http://store-a/traces/tenant-a/rec/slices/cas/files/01/{digest}"),
            "size_bytes": 4096,
            "sha256": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            "placement": { "pool": "ctfs-hot", "server_id": "store-a" },
            "upload": "uploaded",
            "data_state": "retained"
        }]);
        let with = TraceStorageManifest::from_json(&value.to_string()).unwrap();
        assert_eq!(with.source.file_objects().len(), 1, "{name}");
        assert_eq!(with.source.file_objects()[0].size_bytes, 4096);
        let again = TraceStorageManifest::from_json(&with.to_json_pretty().unwrap()).unwrap();
        assert_eq!(again, with, "{name}: file objects round-trip");

        value["source"]["file_objects"][0]["object_id"] = json!("traces/tenant-a/rec/slices/program");
        let refused = TraceStorageManifest::from_json(&value.to_string()).unwrap_err();
        assert!(refused.to_string().contains("cas/files/<2 hex>/<32 hex>"), "{name}: {refused}");
    }
}

#[test]
fn test_manifest_models_split_files_and_block_shards_orthogonally() {
    let single = TraceStorageManifest::from_json(&fixture("manifest.single_ctfs.json")).unwrap();
    let split = TraceStorageManifest::from_json(&fixture("manifest.split_ctfs.json")).unwrap();
    let sharded_single = sharded_manifest("single-sharded", 1);
    let sharded_split = sharded_manifest("split-sharded", 2);

    assert_eq!(single.source.segment_count(), 1);
    assert_eq!(split.source.segment_count(), 2);
    assert_eq!(sharded_single.source.segment_count(), 1);
    assert_eq!(sharded_split.source.segment_count(), 2);

    let cases = [
        (&single, 0, 7, "ctfs-single"),
        (&split, 1, 7, "ctfs-split-1"),
        (&sharded_single, 0, 7, "single-sharded-segment-0-shard-low-a"),
        (&sharded_split, 1, 70, "split-sharded-segment-1-shard-high-a"),
    ];
    for (manifest, segment, block, expected_object) in cases {
        let location = manifest.source.resolve_logical_ctfs_block(segment, block).unwrap();
        assert_eq!(location.segment_index, segment);
        assert_eq!(location.block_id, block);
        assert_eq!(location.replicas[0].object_id, expected_object);
    }

    let mut reader = TestLogicalReader {
        fail_first_object_id: Some("split-sharded-segment-1-shard-high-a".to_string()),
        calls: Vec::new(),
    };
    let block = sharded_split.read_logical_ctfs_block(1, 70, &mut reader).unwrap();
    assert_eq!(block, logical_block_bytes("split-sharded-segment-1-shard-high-b", 70));
    assert_eq!(
        reader.calls,
        [
            ("split-sharded-segment-1-shard-high-a".to_string(), 70),
            ("split-sharded-segment-1-shard-high-b".to_string(), 70)
        ]
    );

    let materialized = TraceStorageManifest::from_json(&fixture("manifest.python_materialized.json")).unwrap();
    assert!(materialized.source.resolve_logical_ctfs_block(0, 0).is_err());
}

#[test]
fn test_shared_manifest_models_materialized_artifacts_without_ctfs_shards() {
    for (file, language) in [
        ("manifest.python_materialized.json", MaterializedLanguage::Python),
        ("manifest.ruby_materialized.json", MaterializedLanguage::Ruby),
        ("manifest.javascript_materialized.json", MaterializedLanguage::Javascript),
    ] {
        let manifest = TraceStorageManifest::from_json(&fixture(file)).unwrap();
        assert_eq!(manifest.source.segment_count(), 0);
        match &manifest.source {
            TraceSource::MaterializedArtifact {
                language: parsed,
                artifact,
                artifacts,
                ..
            } => {
                assert_eq!(*parsed, language);
                assert_eq!(artifact.placement.pool, "artifacts-hot");
                assert_eq!(artifact.data_state, DataState::Retained);
                assert!(artifacts.is_empty(), "{file} fixture intentionally has no CTFS or shard artifact list");
            }
            _ => panic!("{file} should be a materialized source"),
        }
        let json = manifest.to_json_pretty().unwrap();
        assert!(!json.contains("shards"));
        assert!(!json.contains("geid_start"));
        assert!(!json.contains("block_start"));
        let reparsed = TraceStorageManifest::from_json(&json).unwrap();
        assert_eq!(reparsed.replication.target_replicas, manifest.replication.target_replicas);
        assert_eq!(reparsed.retention, DataState::Retained);
    }
}

#[test]
fn test_shared_manifest_roundtrips_upload_lifecycle_data_retry_and_finalize_states() {
    let cases = [
        (
            "pending",
            LifecycleState::Pending,
            "pending",
            UploadState::Pending,
            "retained",
            DataState::Retained,
            0,
            None,
            None,
            FinalizeState {
                finalized: false,
                finalized_at: None,
                idempotency_key: "finalize-pending".to_string(),
            },
        ),
        (
            "uploading",
            LifecycleState::Uploading,
            "uploading",
            UploadState::Uploading,
            "retained",
            DataState::Retained,
            1,
            Some("2026-05-06T10:10:00Z"),
            Some("in-flight retry lease"),
            FinalizeState {
                finalized: false,
                finalized_at: None,
                idempotency_key: "finalize-uploading".to_string(),
            },
        ),
        (
            "uploaded",
            LifecycleState::Uploaded,
            "uploaded",
            UploadState::Uploaded,
            "retained",
            DataState::Retained,
            0,
            None,
            None,
            FinalizeState {
                finalized: false,
                finalized_at: None,
                idempotency_key: "finalize-uploaded".to_string(),
            },
        ),
        (
            "finalized",
            LifecycleState::Finalized,
            "uploaded",
            UploadState::Uploaded,
            "retained",
            DataState::Retained,
            0,
            None,
            None,
            FinalizeState {
                finalized: true,
                finalized_at: Some("2026-05-06T10:11:00Z".to_string()),
                idempotency_key: "finalize-finalized".to_string(),
            },
        ),
        (
            "retryable_failure",
            LifecycleState::RetryableFailure,
            "retryable_failure",
            UploadState::RetryableFailure,
            "expired",
            DataState::Expired,
            3,
            Some("2026-05-06T10:12:00Z"),
            Some("temporary storage server outage"),
            FinalizeState {
                finalized: false,
                finalized_at: None,
                idempotency_key: "finalize-retryable".to_string(),
            },
        ),
        (
            "fatal_failure",
            LifecycleState::FatalFailure,
            "fatal_failure",
            UploadState::FatalFailure,
            "deleted",
            DataState::Deleted,
            4,
            None,
            Some("sha256 mismatch after upload"),
            FinalizeState {
                finalized: false,
                finalized_at: None,
                idempotency_key: "finalize-fatal".to_string(),
            },
        ),
    ];

    for (
        label,
        expected_lifecycle,
        upload_json,
        expected_upload,
        data_json,
        expected_data,
        retry_attempt,
        next_retry_at,
        last_error,
        expected_finalize,
    ) in cases
    {
        let manifest_json = json!({
            "schema": TRACE_STORAGE_SCHEMA,
            "recording_id": format!("rec-{label}"),
            "service": {
                "service_name": "checkout-api",
                "environment": "staging",
                "instance_id": "checkout-api-7f8d",
                "tenant_id": "tenant-a"
            },
            "source": {
                "kind": "single_ctfs",
                "file": {
                    "object_id": format!("ctfs-{label}"),
                    "uri": format!("ctfs://store-a/rec-{label}/trace.ct"),
                    "size_bytes": 4096,
                    "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "placement": { "pool": "ctfs-hot", "server_id": "store-a" },
                    "upload": upload_json,
                    "data_state": data_json
                }
            },
            "lifecycle": label,
            "retry": {
                "attempt": retry_attempt,
                "next_retry_at": next_retry_at,
                "last_error": last_error
            },
            "finalize": {
                "finalized": expected_finalize.finalized,
                "finalized_at": expected_finalize.finalized_at,
                "idempotency_key": expected_finalize.idempotency_key
            },
            "retention": data_json,
            "replication": { "target_replicas": 2, "completed_replicas": 1 }
        })
        .to_string();

        let manifest = TraceStorageManifest::from_json(&manifest_json).unwrap();
        assert_eq!(manifest.lifecycle, expected_lifecycle, "{label}");
        assert_eq!(manifest.retention, expected_data, "{label}");
        assert_eq!(manifest.retry.attempt, retry_attempt, "{label}");
        assert_eq!(manifest.retry.next_retry_at.as_deref(), next_retry_at, "{label}");
        assert_eq!(manifest.retry.last_error.as_deref(), last_error, "{label}");
        assert_eq!(manifest.finalize, expected_finalize, "{label}");
        match &manifest.source {
            TraceSource::SingleCtfs { file, .. } => {
                assert_eq!(file.upload, expected_upload, "{label}");
                assert_eq!(file.data_state, expected_data, "{label}");
            }
            _ => panic!("expected single CTFS lifecycle fixture for {label}"),
        }

        let reparsed = TraceStorageManifest::from_json(&manifest.to_json_pretty().unwrap()).unwrap();
        assert_eq!(reparsed.lifecycle, expected_lifecycle, "{label}");
        assert_eq!(reparsed.retry.attempt, retry_attempt, "{label}");
        assert_eq!(reparsed.finalize, expected_finalize, "{label}");
    }
}

#[derive(Default)]
struct TestManagedBackend {
    fail_next_uploads: usize,
    fail_next_finalize: usize,
    uploads: Vec<String>,
    finalized: Vec<String>,
}

impl SharedSenderBackend for TestManagedBackend {
    fn upload_slice(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload("slice", object)
    }

    fn upload_materialized_artifact(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload("materialized", object)
    }

    fn upload_manifest(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload("manifest", object)
    }

    fn finalize(&mut self, request: &ManagedFinalizeRequest) -> Result<(), SenderError> {
        if self.fail_next_finalize > 0 {
            self.fail_next_finalize -= 1;
            return Err(SenderError::retryable("transient finalize failure"));
        }
        self.finalized.push(request.idempotency_key.clone());
        Ok(())
    }

    fn health(&self) -> SenderHealth {
        SenderHealth {
            healthy: true,
            message: "test backend healthy".to_string(),
        }
    }
}

impl TestManagedBackend {
    fn upload(&mut self, label: &str, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        if self.fail_next_uploads > 0 {
            self.fail_next_uploads -= 1;
            return Err(SenderError::retryable(format!("transient {label} failure")));
        }
        self.uploads.push(object.object_key.clone());
        Ok(ManagedUploadReceipt {
            object_key: object.object_key.clone(),
            storage_pool_id: "shared-local".to_string(),
            storage_server_id: "local-storage-1".to_string(),
            storage_endpoint_uri: "local://codetracer-ci/storage-service".to_string(),
        })
    }
}

#[derive(Default)]
struct TestDirectTransport {
    uploaded: Vec<(String, String, Vec<u8>)>,
    finalized_with_lease: Vec<String>,
}

impl DirectStorageTransport for TestDirectTransport {
    fn upload_direct(&mut self, server: &StorageServer, object: &ManagedUploadObject, bytes: &[u8]) -> Result<ManagedUploadReceipt, SenderError> {
        self.uploaded.push((server.id.clone(), object.object_key.clone(), bytes.to_vec()));
        Ok(ManagedUploadReceipt {
            object_key: object.object_key.clone(),
            storage_pool_id: server.pool.clone(),
            storage_server_id: server.id.clone(),
            storage_endpoint_uri: server.endpoint.base_url.clone(),
        })
    }

    fn report_direct_finalize(&mut self, _request: &ManagedFinalizeRequest, lease: &EnterpriseLeaseGrant) -> Result<(), SenderError> {
        self.finalized_with_lease.push(lease.lease_id.clone());
        Ok(())
    }

    fn health(&self) -> SenderHealth {
        SenderHealth {
            healthy: true,
            message: "direct transport healthy".to_string(),
        }
    }
}

#[test]
fn test_direct_storage_requires_enterprise_lease_before_any_storage_write() {
    let (lease_url, server) = start_fake_lease_server(403);
    std::env::set_var("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");

    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    config.enterprise_lease.as_mut().unwrap().endpoint_url = lease_url;
    let mut sender = DirectStorageSenderBackend::new(config, TestDirectTransport::default(), HttpEnterpriseLeaseChecker::new()).unwrap();
    let temp = tempfile::NamedTempFile::new().unwrap();
    fs::write(temp.path(), b"trace-bytes").unwrap();
    let object = ManagedUploadObject {
        object_key: "recording-a/slice_0000.ct".to_string(),
        local_path: temp.path().to_string_lossy().to_string(),
        content_length: 11,
        sha256: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd".to_string(),
        kind: ManagedUploadKind::McrSlice { slice_index: 0 },
    };

    let error = sender.upload_slice(&object).unwrap_err();
    assert!(!error.retryable);
    assert!(error.message.contains("Enterprise lease checkout rejected"));
    assert!(
        sender.transport().uploaded.is_empty(),
        "storage writes must not happen before a valid lease"
    );
    server.join().unwrap();
}

#[test]
fn test_direct_storage_valid_enterprise_lease_allows_mcr_and_materialized_uploads() {
    let (lease_url, server) = start_fake_lease_server(200);
    std::env::set_var("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");

    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    config.enterprise_lease.as_mut().unwrap().endpoint_url = lease_url;
    let mut sender = DirectStorageSenderBackend::new(config, TestDirectTransport::default(), HttpEnterpriseLeaseChecker::new()).unwrap();

    let mcr = tempfile::NamedTempFile::new().unwrap();
    fs::write(mcr.path(), b"mcr-bytes").unwrap();
    let materialized = tempfile::NamedTempFile::new().unwrap();
    fs::write(materialized.path(), b"materialized-bytes").unwrap();

    sender
        .upload_slice(&ManagedUploadObject {
            object_key: "recording-a/slice_0000.ct".to_string(),
            local_path: mcr.path().to_string_lossy().to_string(),
            content_length: 9,
            sha256: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_string(),
            kind: ManagedUploadKind::McrSlice { slice_index: 0 },
        })
        .unwrap();
    sender
        .upload_materialized_artifact(&ManagedUploadObject {
            object_key: "recording-a/materialized-trace-v1.json".to_string(),
            local_path: materialized.path().to_string_lossy().to_string(),
            content_length: 18,
            sha256: "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".to_string(),
            kind: ManagedUploadKind::MaterializedArtifact {
                artifact_kind: "materialized_trace_v1".to_string(),
            },
        })
        .unwrap();

    assert_eq!(sender.transport().uploaded.len(), 2);
    assert_eq!(sender.transport().uploaded[0].0, "store-a");
    assert_eq!(sender.transport().uploaded[1].0, "store-b");
    server.join().unwrap();
}

#[test]
fn test_http_direct_storage_transport_uploads_bytes_and_reports_metadata() {
    let (lease_url, lease_server) = start_fake_lease_server(200);
    let (storage_base_url, storage_rx, storage_server) = start_fake_storage_node();
    let (control_base_url, control_rx, control_plane) = start_fake_direct_finalize_control_plane(storage_base_url.clone(), "test-token");
    std::env::set_var("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");

    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    config.enterprise_lease.as_mut().unwrap().endpoint_url = lease_url;
    if let StorageMode::DirectStorage { control_plane_url } = &mut config.mode {
        *control_plane_url = control_base_url.clone();
    }
    config.storage_servers[0].endpoint.base_url = storage_base_url.clone();
    config.organization_id = Some("org-direct-http".to_string());
    config.service.tenant_id = "tenant-direct-http".to_string();
    config.service.organization_id = Some("org-direct-http".to_string());

    let transport = HttpDirectStorageTransport::from_trace_storage_config(&config).unwrap();
    let mut sender = DirectStorageSenderBackend::new(config, transport, HttpEnterpriseLeaseChecker::new()).unwrap();

    let mcr = tempfile::NamedTempFile::new().unwrap();
    fs::write(mcr.path(), b"mcr-http-bytes").unwrap();
    let object = ManagedUploadObject {
        object_key: "traces/tenant-direct-http/recording-http/slice_0000.ct".to_string(),
        local_path: mcr.path().to_string_lossy().to_string(),
        content_length: 14,
        sha256: "abababababababababababababababababababababababababababababababab".to_string(),
        kind: ManagedUploadKind::McrSlice { slice_index: 0 },
    };

    let receipt = sender.upload_slice(&object).unwrap();
    assert_eq!(receipt.object_key, object.object_key);
    assert_eq!(storage_rx.recv_timeout(Duration::from_secs(2)).unwrap(), b"mcr-http-bytes");

    sender
        .finalize(&ManagedFinalizeRequest {
            total_slices: 1,
            total_events: 7,
            manifest: direct_http_sharded_manifest(&receipt),
            idempotency_key: "finalize-http-direct".to_string(),
        })
        .unwrap();
    let finalize_body = control_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(finalize_body.contains(r#""tenantId":"tenant-direct-http""#));
    assert!(finalize_body.contains(r#""organizationId":"org-direct-http""#));
    assert!(finalize_body.contains(r#""leaseId":"lease-m38""#));
    assert!(finalize_body.contains(r#""recording_id"#) || finalize_body.contains(r#""recordingManifest""#));
    assert!(finalize_body.contains("traces/tenant-direct-http/recording-http/slice_0000.ct"));
    assert!(finalize_body.contains("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));

    lease_server.join().unwrap();
    storage_server.join().unwrap();
    control_plane.join().unwrap();
}

/// The direct-storage finalize authenticates as the token that checked the
/// lease out: it presents the bearer the grant carries, beside the lease ID.
/// A lease ID names a lease but is not a credential, so the storage authority
/// refuses a finalize without that token.
#[test]
fn test_http_direct_storage_finalize_presents_the_bearer_the_lease_was_checked_out_with() {
    let (control_base_url, control_rx, control_plane) =
        start_fake_direct_finalize_control_plane("http://store-a.invalid".to_string(), "bearer-of-the-checkout");
    let mut transport = HttpDirectStorageTransport::new(control_base_url, "tenant-direct-http", Some("org-direct-http".to_string()));
    let receipt = ManagedUploadReceipt {
        object_key: "traces/tenant-direct-http/recording-http/slice_0000.ct".to_string(),
        storage_pool_id: "ctfs-hot".to_string(),
        storage_server_id: "store-a".to_string(),
        storage_endpoint_uri: "http://store-a.invalid".to_string(),
    };

    transport
        .report_direct_finalize(
            &ManagedFinalizeRequest {
                total_slices: 1,
                total_events: 7,
                manifest: direct_http_sharded_manifest(&receipt),
                idempotency_key: "finalize-bearer".to_string(),
            },
            &EnterpriseLeaseGrant {
                lease_id: "lease-m38".to_string(),
                expires_at: "2026-05-07T12:00:00Z".to_string(),
                bearer: LeaseBearer::new("bearer-of-the-checkout"),
            },
        )
        .unwrap();

    control_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    control_plane.join().unwrap();
}

/// A grant without a bearer cannot finalize, so the transport refuses it
/// before sending anything rather than drawing a 401.
#[test]
fn test_http_direct_storage_finalize_refuses_a_grant_without_a_bearer() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut transport = HttpDirectStorageTransport::new(
        format!("http://{}", listener.local_addr().unwrap()),
        "tenant-direct-http",
        Some("org-direct-http".to_string()),
    );
    let receipt = ManagedUploadReceipt {
        object_key: "traces/tenant-direct-http/recording-http/slice_0000.ct".to_string(),
        storage_pool_id: "ctfs-hot".to_string(),
        storage_server_id: "store-a".to_string(),
        storage_endpoint_uri: "http://store-a.invalid".to_string(),
    };

    let error = transport
        .report_direct_finalize(
            &ManagedFinalizeRequest {
                total_slices: 1,
                total_events: 7,
                manifest: direct_http_sharded_manifest(&receipt),
                idempotency_key: "finalize-no-bearer".to_string(),
            },
            &EnterpriseLeaseGrant {
                lease_id: "lease-m38".to_string(),
                expires_at: "2026-05-07T12:00:00Z".to_string(),
                bearer: LeaseBearer::new(""),
            },
        )
        .unwrap_err();

    assert!(!error.retryable, "{}", error.message);
    assert!(error.message.contains("bearer"), "{}", error.message);
    assert!(listener.accept().is_err(), "nothing was sent to the control plane");
}

/// The checkout keeps the bearer it presented for the finalize, and a grant's
/// `Debug` form, which errors and logs may print, never shows it.
#[test]
fn test_enterprise_lease_checkout_keeps_its_bearer_out_of_debug_output() {
    let (lease_url, server) = start_fake_lease_server(200);
    std::env::set_var("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");
    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    let mut lease = config.enterprise_lease.take().unwrap();
    lease.endpoint_url = lease_url;

    let grant = HttpEnterpriseLeaseChecker::new().checkout(&lease).unwrap();
    server.join().unwrap();

    assert_eq!(grant.bearer.expose(), "test-token");
    let debug = format!("{grant:?}");
    assert!(debug.contains("lease-m38"), "{debug}");
    assert!(!debug.contains("test-token"), "the bearer leaked into {debug}");
}

/// Lease protocol v2 (the security model's §5.4): every checkout carries the
/// lease client's incarnation, created once per client instance (one
/// Enterprise session), beside a nonce drawn fresh for each call. A retry
/// through one checker must present the same incarnation with a new nonce, so
/// the server returns the same lease instead of taking a second seat; another
/// checker is another session and presents another incarnation. A server
/// answers `400 client_incarnation_required` to a checkout without one.
#[test]
fn test_enterprise_lease_checkout_sends_one_incarnation_per_client_and_a_fresh_nonce_per_call() {
    let (lease_url, headers, server) = start_recording_lease_server(3);
    std::env::set_var("CODETRACER_ENTERPRISE_LEASE_TOKEN", "test-token");
    let mut config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    let mut lease = config.enterprise_lease.take().unwrap();
    lease.endpoint_url = lease_url;

    let mut client = HttpEnterpriseLeaseChecker::new();
    let first = client.checkout(&lease).unwrap();
    let retry = client.checkout(&lease).unwrap();
    let other = HttpEnterpriseLeaseChecker::new().checkout(&lease).unwrap();
    for grant in [&first, &retry, &other] {
        assert_eq!(grant.lease_id, "lease-m38");
    }
    server.join().unwrap();

    let (first_nonce, first_incarnation) = headers.recv_timeout(Duration::from_secs(2)).unwrap();
    let (retry_nonce, retry_incarnation) = headers.recv_timeout(Duration::from_secs(2)).unwrap();
    let (other_nonce, other_incarnation) = headers.recv_timeout(Duration::from_secs(2)).unwrap();
    assert_eq!(first_incarnation, retry_incarnation, "one lease client presented two incarnations");
    assert_ne!(first_incarnation, other_incarnation, "two lease clients presented one incarnation");
    assert_eq!(first_incarnation.len(), 43, "an incarnation is 32 bytes, base64url without padding");
    let nonces = [&first_nonce, &retry_nonce, &other_nonce];
    assert!(
        nonces.iter().enumerate().all(|(i, a)| nonces[i + 1..].iter().all(|b| a != b)),
        "a nonce was reused across checkouts"
    );
    assert!(!nonces.contains(&&first_incarnation), "the incarnation is a nonce");
}

fn start_fake_lease_server(status: u16) -> (String, thread::JoinHandle<()>) {
    let (url, _headers, handle) = start_lease_server(status, 1);
    (url, handle)
}

/// A lease server that answers `requests` checkouts with a lease and sends
/// each one's (nonce, incarnation) headers to the returned receiver.
fn start_recording_lease_server(requests: usize) -> (String, mpsc::Receiver<(String, String)>, thread::JoinHandle<()>) {
    start_lease_server(200, requests)
}

/// Accepts `requests` checkouts in turn. Each must carry the bearer token and
/// the two headers the lease servers refuse a checkout without: a fresh
/// per-call nonce (`client_nonce_required`), the value their signed response
/// is bound to so a recorded response cannot be replayed, and the process
/// incarnation of lease protocol v2 (`client_incarnation_required`), which
/// tells a retry by one process apart from a second live process presenting
/// the same client session ID. Both are 22 to 128 characters of the base64url
/// alphabet (codetracer-ci `libs/LeaseProtocol/LeaseResponseSigning.cs`).
/// Answers 200 with a lease when `status` is 200, and 403 otherwise.
fn start_lease_server(status: u16, requests: usize) -> (String, mpsc::Receiver<(String, String)>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/api/v1/license/sessions/checkout", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        for _ in 0..requests {
            let (mut stream, _) = listener.accept().unwrap();
            let (request_text, _body) = read_http_request(&mut stream);
            assert!(request_text.contains("POST /api/v1/license/sessions/checkout"));
            assert!(request_text.contains("Authorization: Bearer test-token"));
            let nonce = lease_token_header(&request_text, "x-codetracer-lease-nonce");
            let incarnation = lease_token_header(&request_text, "x-codetracer-lease-incarnation");
            // `start_fake_lease_server` drops the receiver: its callers check
            // the headers above and read nothing back.
            let _ = tx.send((nonce, incarnation));
            let (status_line, body) = if status == 200 {
                ("HTTP/1.1 200 OK", r#"{"leaseId":"lease-m38","expiresAt":"2026-05-07T12:00:00Z"}"#)
            } else {
                ("HTTP/1.1 403 Forbidden", r#"{"code":"not_enterprise"}"#)
            };
            let response = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).unwrap();
        }
    });
    (url, rx, handle)
}

/// The value of header `name` (lower case) in a request, which must be there
/// and be 22 to 128 characters of the base64url alphabet.
fn lease_token_header(request_text: &str, name: &str) -> String {
    let value = request_text
        .lines()
        .find_map(|line| {
            let (header, value) = line.split_once(':')?;
            header.eq_ignore_ascii_case(name).then(|| value.trim().to_string())
        })
        .unwrap_or_else(|| panic!("Enterprise lease checkout must send {name}"));
    assert!(
        (22..=128).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "malformed {name}: {value:?}"
    );
    value
}

fn start_fake_storage_node() -> (String, mpsc::Receiver<Vec<u8>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let (request_text, body) = read_http_request(&mut stream);
        assert!(request_text.contains("PUT /objects/traces%2Ftenant-direct-http%2Frecording-http%2Fslice_0000.ct"));
        tx.send(body).unwrap();
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();
    });
    (url, rx, handle)
}

/// The trace-storage service's direct-storage finalize route. It accepts the
/// lease only from the token that checked it out, so the finalize must
/// present `expected_bearer` beside the lease ID.
fn start_fake_direct_finalize_control_plane(
    expected_storage_endpoint_uri: String,
    expected_bearer: &'static str,
) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let (request_text, body) = read_http_request(&mut stream);
        assert!(request_text.contains("POST /api/v1/direct-storage/traces/recording-http/finalize"));
        assert!(request_text.contains("X-CodeTracer-Enterprise-Lease-Id: lease-m38"));
        assert!(
            request_text
                .lines()
                .any(|line| line.eq_ignore_ascii_case(&format!("authorization: Bearer {expected_bearer}"))),
            "the finalize must present the bearer that checked the lease out: {request_text}"
        );
        let body_text = String::from_utf8(body).unwrap();
        let value: serde_json::Value = serde_json::from_str(&body_text).unwrap();
        let replica = &value["recordingManifest"]["shardedMcrSegments"][0]["shards"][0]["replicas"][0];
        assert_eq!(
            replica["objectKey"].as_str().unwrap(),
            "traces/tenant-direct-http/recording-http/slice_0000.ct"
        );
        assert!(
            replica["objectKey"]
                .as_str()
                .unwrap()
                .starts_with("traces/tenant-direct-http/recording-http/"),
            "direct finalize objectKey must be scoped under the selected upload session"
        );
        assert_eq!(
            replica["storageEndpointUri"].as_str().unwrap(),
            expected_storage_endpoint_uri.trim_end_matches('/')
        );
        assert_eq!(replica["storagePoolId"].as_str().unwrap(), "ctfs-hot");
        assert_eq!(replica["storageServerId"].as_str().unwrap(), "store-a");
        tx.send(body_text).unwrap();
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();
    });
    (url, rx, handle)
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
        if let Some(header_end) = find_subsequence(&bytes, b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&bytes[..header_end]).to_string();
            let content_length = header
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            let body_start = header_end + 4;
            if bytes.len() >= body_start + content_length {
                return (header, bytes[body_start..body_start + content_length].to_vec());
            }
        }
    }
    (String::from_utf8_lossy(&bytes).to_string(), Vec::new())
}

fn find_subsequence(bytes: &[u8], needle: &[u8]) -> Option<usize> {
    bytes.windows(needle.len()).position(|window| window == needle)
}

fn direct_http_sharded_manifest(receipt: &ManagedUploadReceipt) -> TraceStorageManifest {
    TraceStorageManifest {
        schema: TRACE_STORAGE_SCHEMA.to_string(),
        recording_id: "recording-http".to_string(),
        service: ServiceIdentity {
            service_name: "checkout-http-direct".to_string(),
            environment: "test".to_string(),
            instance_id: "checkout-http-direct-1".to_string(),
            tenant_id: "tenant-direct-http".to_string(),
            organization_id: Some("org-direct-http".to_string()),
        },
        source: TraceSource::ShardedSplitCtfs {
            segments: vec![codetracer_ctfs::trace_storage::ShardedCtfsSegment {
                index: 0,
                geid_start: 1,
                geid_end: 2,
                shards: vec![codetracer_ctfs::trace_storage::CtfsShard {
                    shard_index: 0,
                    block_start: 0,
                    block_end: 7,
                    replicas: vec![PlacedObject {
                        object_id: receipt.object_key.clone(),
                        uri: format!("{}/{}", receipt.storage_endpoint_uri, receipt.object_key),
                        size_bytes: 14,
                        sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                        placement: Placement {
                            pool: receipt.storage_pool_id.clone(),
                            server_id: receipt.storage_server_id.clone(),
                        },
                        upload: UploadState::Uploaded,
                        data_state: DataState::Retained,
                    }],
                }],
            }],
            file_objects: Vec::new(),
        },
        lifecycle: LifecycleState::Finalized,
        retry: RetryState {
            attempt: 0,
            next_retry_at: None,
            last_error: None,
        },
        finalize: FinalizeState {
            finalized: true,
            finalized_at: Some("2026-05-07T12:00:00Z".to_string()),
            idempotency_key: "finalize-http-direct".to_string(),
        },
        retention: DataState::Retained,
        replication: ReplicationState {
            target_replicas: 1,
            completed_replicas: 1,
        },
    }
}

#[test]
fn test_shared_sender_retries_and_finalize_is_idempotent() {
    let mut sender = ManagedTraceSender::new(
        TestManagedBackend {
            fail_next_uploads: 2,
            fail_next_finalize: 1,
            ..TestManagedBackend::default()
        },
        "finalize-m32",
    );

    // Build local paths under the platform temp dir so they are absolute
    // on every OS — a literal `/tmp/...` is absolute on Unix but NOT on
    // Windows (no drive letter), which broke the is_absolute() assertion.
    let temp_root = std::env::temp_dir();
    let slice = ManagedUploadObject {
        object_key: "traces/tenant-a/recording-a/slice_0000.ct".to_string(),
        local_path: temp_root.join("slice_0000.ct").to_string_lossy().into_owned(),
        content_length: 128,
        sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
        kind: ManagedUploadKind::McrSlice { slice_index: 0 },
    };
    let materialized = ManagedUploadObject {
        object_key: "traces/tenant-a/recording-b/python-materialized-trace-v1.json".to_string(),
        local_path: temp_root.join("python").join("materialized-trace-v1.json").to_string_lossy().into_owned(),
        content_length: 256,
        sha256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
        kind: ManagedUploadKind::MaterializedArtifact {
            artifact_kind: "materialized_trace_v1".to_string(),
        },
    };

    assert!(sender.upload_slice(slice.clone()).unwrap_err().retryable);
    assert_eq!(sender.state().objects[&slice.object_key].upload, UploadState::RetryableFailure);
    assert!(Path::new(&sender.state().objects[&slice.object_key].object.local_path).is_absolute());

    assert!(sender.upload_materialized_artifact(materialized.clone()).unwrap_err().retryable);
    assert_eq!(sender.state().objects[&materialized.object_key].upload, UploadState::RetryableFailure);

    let receipts = sender.retry_pending().unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(sender.state().objects[&slice.object_key].upload, UploadState::Uploaded);
    assert_eq!(sender.state().objects[&materialized.object_key].upload, UploadState::Uploaded);

    let manifest = TraceStorageManifest::from_json(&fixture("manifest.split_ctfs.json")).unwrap();
    let finalize = ManagedFinalizeRequest {
        total_slices: 1,
        total_events: 10,
        manifest,
        idempotency_key: "finalize-m32".to_string(),
    };
    assert!(sender.finalize(finalize.clone()).unwrap_err().retryable);
    sender.finalize(finalize.clone()).unwrap();
    sender.finalize(finalize).unwrap();

    assert!(sender.state().finalize.finalized);
    assert_eq!(sender.backend().uploads.len(), 2);
    assert_eq!(sender.backend().finalized, ["finalize-m32"]);
}

#[test]
fn test_shared_sender_uploads_complete_materialized_artifact_set_before_finalize() {
    let mut sender = ManagedTraceSender::new(TestManagedBackend::default(), "materialized-finalize");
    let objects = vec![
        materialized_upload_object("checkout/materialized-trace-v1.json", "materialized_trace_v1"),
        materialized_upload_object("checkout/correlation-index.json", "correlation_index_v1"),
        materialized_upload_object("checkout/artifact-set.json", "materialized_artifact_set_v1"),
    ];
    let receipts = sender.upload_materialized_artifacts(objects).unwrap();
    assert_eq!(receipts.len(), 3);

    let placed = receipts
        .iter()
        .map(|receipt| PlacedObject {
            object_id: receipt.object_key.clone(),
            uri: format!("{}/{}", receipt.storage_endpoint_uri, receipt.object_key),
            size_bytes: 128,
            sha256: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string(),
            placement: Placement {
                pool: receipt.storage_pool_id.clone(),
                server_id: receipt.storage_server_id.clone(),
            },
            upload: UploadState::Uploaded,
            data_state: DataState::Retained,
        })
        .collect::<Vec<_>>();
    let manifest = TraceStorageManifest {
        schema: TRACE_STORAGE_SCHEMA.to_string(),
        recording_id: "checkout".to_string(),
        service: ServiceIdentity {
            service_name: "checkout".to_string(),
            environment: "test".to_string(),
            instance_id: "checkout-1".to_string(),
            tenant_id: "tenant-a".to_string(),
            organization_id: None,
        },
        source: TraceSource::MaterializedArtifact {
            language: MaterializedLanguage::Python,
            artifact: placed[0].clone(),
            artifacts: placed,
            replay_start: ReplayStart {
                trace_id: "trace".to_string(),
                span_id: "span".to_string(),
                geid: Some(1),
                timestamp_unix_nanos: Some(2),
            },
            file_objects: Vec::new(),
        },
        lifecycle: LifecycleState::Finalized,
        retry: RetryState {
            attempt: 0,
            next_retry_at: None,
            last_error: None,
        },
        finalize: FinalizeState {
            finalized: true,
            finalized_at: Some("2026-05-06T00:00:00Z".to_string()),
            idempotency_key: "materialized-finalize".to_string(),
        },
        retention: DataState::Retained,
        replication: ReplicationState {
            target_replicas: 1,
            completed_replicas: 1,
        },
    };

    sender
        .finalize(ManagedFinalizeRequest {
            total_slices: 0,
            total_events: 0,
            manifest,
            idempotency_key: "materialized-finalize".to_string(),
        })
        .unwrap();
    assert_eq!(
        sender.backend().uploads,
        [
            "checkout/materialized-trace-v1.json",
            "checkout/correlation-index.json",
            "checkout/artifact-set.json"
        ]
    );
    assert_eq!(sender.backend().finalized, ["materialized-finalize"]);
}

fn materialized_upload_object(object_key: &str, artifact_kind: &str) -> ManagedUploadObject {
    ManagedUploadObject {
        object_key: object_key.to_string(),
        local_path: format!("/tmp/{object_key}"),
        content_length: 128,
        sha256: "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string(),
        kind: ManagedUploadKind::MaterializedArtifact {
            artifact_kind: artifact_kind.to_string(),
        },
    }
}

struct TestLogicalReader {
    fail_first_object_id: Option<String>,
    calls: Vec<(String, u64)>,
}

impl LogicalCtfsBlockReader for TestLogicalReader {
    fn read_block(&mut self, object: &PlacedObject, block_id: u64) -> Result<Vec<u8>, SenderError> {
        self.calls.push((object.object_id.clone(), block_id));
        if self.fail_first_object_id.as_deref() == Some(object.object_id.as_str()) {
            self.fail_first_object_id = None;
            return Err(SenderError::retryable("replica unavailable"));
        }
        Ok(logical_block_bytes(&object.object_id, block_id))
    }
}

fn logical_block_bytes(object_id: &str, block_id: u64) -> Vec<u8> {
    format!("{object_id}:{block_id}").into_bytes()
}

fn sharded_manifest(recording_id: &str, segment_count: u32) -> TraceStorageManifest {
    let segments = (0..segment_count)
        .map(|segment_index| codetracer_ctfs::trace_storage::ShardedCtfsSegment {
            index: segment_index,
            geid_start: 1 + u64::from(segment_index) * 100,
            geid_end: 100 + u64::from(segment_index) * 100,
            shards: vec![
                codetracer_ctfs::trace_storage::CtfsShard {
                    shard_index: 0,
                    block_start: 0,
                    block_end: 63,
                    replicas: vec![
                        placed_shard(recording_id, segment_index, "low", "a"),
                        placed_shard(recording_id, segment_index, "low", "b"),
                    ],
                },
                codetracer_ctfs::trace_storage::CtfsShard {
                    shard_index: 1,
                    block_start: 64,
                    block_end: 127,
                    replicas: vec![
                        placed_shard(recording_id, segment_index, "high", "a"),
                        placed_shard(recording_id, segment_index, "high", "b"),
                    ],
                },
            ],
        })
        .collect();
    TraceStorageManifest {
        schema: TRACE_STORAGE_SCHEMA.to_string(),
        recording_id: recording_id.to_string(),
        service: ServiceIdentity {
            service_name: "checkout-api".to_string(),
            environment: "test".to_string(),
            instance_id: "checkout-1".to_string(),
            tenant_id: "tenant-a".to_string(),
            organization_id: None,
        },
        source: TraceSource::ShardedSplitCtfs {
            segments,
            file_objects: Vec::new(),
        },
        lifecycle: LifecycleState::Finalized,
        retry: RetryState {
            attempt: 0,
            next_retry_at: None,
            last_error: None,
        },
        finalize: FinalizeState {
            finalized: true,
            finalized_at: Some("2026-05-06T00:00:00Z".to_string()),
            idempotency_key: format!("finalize-{recording_id}"),
        },
        retention: DataState::Retained,
        replication: ReplicationState {
            target_replicas: 2,
            completed_replicas: 2,
        },
    }
}

fn placed_shard(recording_id: &str, segment_index: u32, range: &str, replica: &str) -> PlacedObject {
    let object_id = format!("{recording_id}-segment-{segment_index}-shard-{range}-{replica}");
    PlacedObject {
        object_id: object_id.clone(),
        uri: format!("ctfs://store-{replica}/{recording_id}/{object_id}.cts"),
        size_bytes: 4096,
        sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
        placement: Placement {
            pool: "ctfs-hot".to_string(),
            server_id: format!("store-{replica}"),
        },
        upload: UploadState::Uploaded,
        data_state: DataState::Retained,
    }
}

#[test]
fn test_codetracer_ci_backend_refuses_complete_finalize_without_complete_mcr_slices() {
    let config = CodetracerCiSenderConfig {
        base_url: "http://127.0.0.1:9".to_string(),
        tenant_id: "tenant-a".to_string(),
        bearer_token: "token".to_string(),
        platform: "native".to_string(),
        recording_mode: None,
        service_name: "checkout".to_string(),
        instance_id: Some("ct-mcr".to_string()),
    };
    let mut backend = CodetracerCiSenderBackend::new(config);

    let single_manifest = TraceStorageManifest::from_json(&fixture("manifest.single_ctfs.json")).unwrap();
    let single_request = ManagedFinalizeRequest {
        total_slices: 2,
        total_events: 10,
        manifest: single_manifest,
        idempotency_key: "finalize-m32-single".to_string(),
    };
    let error = backend.finalize(&single_request).unwrap_err();
    assert!(!error.retryable);
    assert!(error.message.contains("exactly one slice"));

    let mut split_manifest = TraceStorageManifest::from_json(&fixture("manifest.split_ctfs.json")).unwrap();
    let TraceSource::SplitCtfs { segments, .. } = &mut split_manifest.source else {
        panic!("fixture should be split_ctfs");
    };
    segments.pop();
    let incomplete_request = ManagedFinalizeRequest {
        total_slices: 2,
        total_events: 200,
        manifest: split_manifest,
        idempotency_key: "finalize-m32-incomplete".to_string(),
    };
    let error = backend.finalize(&incomplete_request).unwrap_err();
    assert!(!error.retryable);
    assert!(error.message.contains("expected 2 slices, got 1"));

    let mut missing_hash_manifest = TraceStorageManifest::from_json(&fixture("manifest.split_ctfs.json")).unwrap();
    let TraceSource::SplitCtfs { segments, .. } = &mut missing_hash_manifest.source else {
        panic!("fixture should be split_ctfs");
    };
    segments[0].file.sha256.clear();
    let missing_hash_request = ManagedFinalizeRequest {
        total_slices: 2,
        total_events: 200,
        manifest: missing_hash_manifest,
        idempotency_key: "finalize-m32-missing-hash".to_string(),
    };
    let error = backend.finalize(&missing_hash_request).unwrap_err();
    assert!(!error.retryable);
    assert!(error.message.contains("missing content hash"));
}
