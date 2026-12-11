//! The checks a trace-storage config, a logical block lookup and a complete
//! finalize make before anything is stored or reported:
//!
//! * a config names schema `codetracer.trace-storage.v1`, a positive segment
//!   size, and, for direct storage, a pool of each purpose and a lease session
//!   kind of `recording` or `replay`;
//! * a single CTFS trace has segment 0 only, and a shard's block range is
//!   inclusive at both ends;
//! * a complete finalize reports exactly one slice for a single CTFS trace,
//!   names the slices of a split trace in order from 0, accepts a one-block
//!   shard, and counts an object as complete only once it is uploaded;
//! * a complete finalize takes a file object only when it is named by its
//!   digest;
//! * an Enterprise lease checkout without a credential (an unset or blank
//!   token) is refused before any request is made;
//! * a direct-storage upload sends a local file only when it is exactly the
//!   length its object declares.
//!
//! The configs and manifests are the shared fixtures with one field changed.
//! The direct-storage sender is the production one, driven by an in-process
//! lease checker and storage transport that record what reaches them.

use std::{fs, path::Path};

use codetracer_ctfs::trace_storage::{
    CtfsShard, DirectStorageSenderBackend, DirectStorageTransport, EnterpriseLeaseChecker, EnterpriseLeaseConfig, EnterpriseLeaseGrant,
    HttpEnterpriseLeaseChecker, ManagedFinalizeRequest, ManagedUploadKind, ManagedUploadObject, ManagedUploadReceipt, SenderError, SenderHealth,
    SharedSenderBackend, StoragePoolPurpose, StorageServer, TraceSource, TraceStorageConfig, TraceStorageManifest, UploadState,
};

fn fixture(name: &str) -> String {
    fs::read_to_string(Path::new("tests/fixtures/trace_storage").join(name)).unwrap()
}

fn direct_config() -> TraceStorageConfig {
    let config = TraceStorageConfig::from_json(&fixture("storage_config.full.json")).unwrap();
    config.validate().unwrap();
    config
}

fn manifest(name: &str) -> TraceStorageManifest {
    TraceStorageManifest::from_json(&fixture(name)).unwrap()
}

fn refusal(result: Result<(), SenderError>) -> String {
    let error = result.unwrap_err();
    assert!(!error.retryable, "a refusal is not retried: {}", error.message);
    error.message
}

#[test]
fn a_config_of_another_schema_is_refused() {
    for schema in ["codetracer.trace-storage.v2", "codetracer.trace-storage", "v1"] {
        let mut config = direct_config();
        config.schema = schema.to_string();
        assert_eq!(refusal(config.validate()), format!("unsupported trace-storage schema: {schema}"));
    }
}

#[test]
fn a_zero_segment_size_is_refused() {
    let mut config = direct_config();
    config.split_policy.max_segment_bytes = 0;
    assert_eq!(refusal(config.validate()), "split_policy.max_segment_bytes must be greater than zero");
}

#[test]
fn direct_storage_needs_a_pool_of_each_purpose() {
    for (purpose, label) in [
        (StoragePoolPurpose::Ctfs, "ctfs"),
        (StoragePoolPurpose::MaterializedArtifact, "materialized artifact"),
        (StoragePoolPurpose::Manifest, "manifest"),
    ] {
        let mut config = direct_config();
        // The pool keeps its id, so every server and policy reference still
        // resolves; only its purpose is no longer served.
        for pool in config.pools.iter_mut().filter(|pool| pool.purpose == purpose) {
            pool.purpose = if purpose == StoragePoolPurpose::Ctfs {
                StoragePoolPurpose::Manifest
            } else {
                StoragePoolPurpose::Ctfs
            };
        }
        assert_eq!(refusal(config.validate()), format!("direct_storage requires a {label} storage pool"));
    }
}

#[test]
fn a_lease_session_kind_is_recording_or_replay() {
    for kind in ["recording", "replay"] {
        let mut config = direct_config();
        config.enterprise_lease.as_mut().unwrap().session_kind = kind.to_string();
        config.validate().unwrap();
    }
    for kind in ["", "Recording", "debug"] {
        let mut config = direct_config();
        config.enterprise_lease.as_mut().unwrap().session_kind = kind.to_string();
        assert_eq!(refusal(config.validate()), format!("unsupported enterprise_lease.session_kind: {kind}"));
    }
}

#[test]
fn a_single_ctfs_trace_has_segment_0_only() {
    let single = manifest("manifest.single_ctfs.json");
    let location = single.source.resolve_logical_ctfs_block(0, 9).unwrap();
    assert_eq!(location.replicas[0].object_id, "ctfs-single");
    for segment in [1, 2, u32::MAX] {
        let error = single.source.resolve_logical_ctfs_block(segment, 9).unwrap_err();
        assert!(!error.retryable);
        assert_eq!(error.message, format!("single CTFS trace has no segment {segment}"));
    }
}

#[test]
fn a_shard_range_includes_its_first_and_last_block() {
    let mut sharded = manifest("manifest.sharded_split_ctfs.json");
    let TraceSource::ShardedSplitCtfs { segments, .. } = &mut sharded.source else {
        panic!("fixture should be sharded_split_ctfs");
    };
    let low = segments[0].shards[0].clone();
    assert_eq!((low.block_start, low.block_end), (0, 63));
    let mut high = low.clone();
    (high.shard_index, high.block_start, high.block_end) = (1, 64, 64);
    for replica in &mut high.replicas {
        replica.object_id = replica.object_id.replace("shard-0", "shard-1");
    }
    segments[0].shards.push(high);

    for (block, object_id) in [(0, "shard-0-a"), (63, "shard-0-a"), (64, "shard-1-a")] {
        let location = sharded.source.resolve_logical_ctfs_block(0, block).unwrap();
        assert_eq!(location.replicas[0].object_id, object_id, "block {block}");
    }
    let error = sharded.source.resolve_logical_ctfs_block(0, 65).unwrap_err();
    assert_eq!(error.message, "sharded CTFS segment 0 has no shard for block 65");
}

/// Grants every checkout.
struct GrantingLease;

impl EnterpriseLeaseChecker for GrantingLease {
    fn checkout(&mut self, _lease: &EnterpriseLeaseConfig) -> Result<EnterpriseLeaseGrant, SenderError> {
        Ok(EnterpriseLeaseGrant {
            lease_id: "lease-1".to_string(),
            expires_at: "2099-01-01T00:00:00Z".to_string(),
            bearer: codetracer_ctfs::trace_storage::LeaseBearer::new("lease-token"),
        })
    }
}

/// Records each upload and finalize that reaches storage.
#[derive(Default)]
struct RecordingTransport {
    uploaded: Vec<(String, Vec<u8>)>,
    finalized: Vec<String>,
}

impl DirectStorageTransport for RecordingTransport {
    fn upload_direct(&mut self, server: &StorageServer, object: &ManagedUploadObject, bytes: &[u8]) -> Result<ManagedUploadReceipt, SenderError> {
        self.uploaded.push((object.object_key.clone(), bytes.to_vec()));
        Ok(ManagedUploadReceipt {
            object_key: object.object_key.clone(),
            storage_pool_id: server.pool.clone(),
            storage_server_id: server.id.clone(),
            storage_endpoint_uri: server.endpoint.base_url.clone(),
        })
    }

    fn report_direct_finalize(&mut self, request: &ManagedFinalizeRequest, _lease: &EnterpriseLeaseGrant) -> Result<(), SenderError> {
        self.finalized.push(request.idempotency_key.clone());
        Ok(())
    }

    fn health(&self) -> SenderHealth {
        SenderHealth {
            healthy: true,
            message: "recording transport".to_string(),
        }
    }
}

type Sender = DirectStorageSenderBackend<RecordingTransport, GrantingLease>;

fn sender() -> Sender {
    DirectStorageSenderBackend::new(direct_config(), RecordingTransport::default(), GrantingLease).unwrap()
}

/// Finalizes `manifest` as complete with `total_slices`; on success the
/// finalize must have reached storage.
fn finalize(manifest: TraceStorageManifest, total_slices: u32) -> Result<(), SenderError> {
    let mut sender = sender();
    let request = ManagedFinalizeRequest {
        total_slices,
        total_events: 10,
        manifest,
        idempotency_key: "finalize-1".to_string(),
    };
    let result = sender.finalize(&request);
    let reported: &[&str] = if result.is_ok() { &["finalize-1"] } else { &[] };
    assert_eq!(sender.transport().finalized, reported);
    result
}

#[test]
fn a_complete_single_ctfs_finalize_reports_exactly_one_slice() {
    finalize(manifest("manifest.single_ctfs.json"), 1).unwrap();
    for total_slices in [0, 2] {
        assert_eq!(
            refusal(finalize(manifest("manifest.single_ctfs.json"), total_slices)),
            "single CTFS finalize must report exactly one slice"
        );
    }
}

#[test]
fn a_complete_split_finalize_names_its_slices_in_order_from_0() {
    finalize(manifest("manifest.split_ctfs.json"), 2).unwrap();
    for (indices, expected, got) in [([0, 2], 1, 2), ([1, 0], 0, 1), ([0, 0], 1, 0)] {
        let mut split = manifest("manifest.split_ctfs.json");
        let TraceSource::SplitCtfs { segments, .. } = &mut split.source else {
            panic!("fixture should be split_ctfs");
        };
        for (segment, index) in segments.iter_mut().zip(indices) {
            segment.index = index;
        }
        assert_eq!(
            refusal(finalize(split, 2)),
            format!("refusing complete finalize with out-of-order MCR slice metadata: expected index {expected}, got {got}")
        );
    }
}

fn sharded_with_range(block_start: u64, block_end: u64) -> TraceStorageManifest {
    let mut sharded = manifest("manifest.sharded_split_ctfs.json");
    let TraceSource::ShardedSplitCtfs { segments, .. } = &mut sharded.source else {
        panic!("fixture should be sharded_split_ctfs");
    };
    let shard: &mut CtfsShard = &mut segments[0].shards[0];
    (shard.block_start, shard.block_end) = (block_start, block_end);
    sharded
}

#[test]
fn a_complete_sharded_finalize_accepts_a_one_block_shard() {
    finalize(sharded_with_range(0, 63), 1).unwrap();
    finalize(sharded_with_range(5, 5), 1).unwrap();
    assert_eq!(
        refusal(finalize(sharded_with_range(6, 5), 1)),
        "refusing complete finalize with invalid shard block range 6..5"
    );
}

#[test]
fn an_object_is_complete_only_once_uploaded() {
    for state in [
        UploadState::Pending,
        UploadState::Uploading,
        UploadState::RetryableFailure,
        UploadState::FatalFailure,
    ] {
        let mut single = manifest("manifest.single_ctfs.json");
        let TraceSource::SingleCtfs { file, .. } = &mut single.source else {
            panic!("fixture should be single_ctfs");
        };
        file.upload = state;
        assert_eq!(
            refusal(finalize(single, 1)),
            "refusing complete finalize with single CTFS file not uploaded",
            "{state:?}"
        );
    }
}

#[test]
fn a_direct_upload_sends_a_file_only_of_its_declared_length() {
    let temp = tempfile::NamedTempFile::new().unwrap();
    fs::write(temp.path(), b"trace-bytes").unwrap();
    let object = |content_length: u64| ManagedUploadObject {
        object_key: "recording-a/slice_0000.ct".to_string(),
        local_path: temp.path().to_string_lossy().into_owned(),
        content_length,
        sha256: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd".to_string(),
        kind: ManagedUploadKind::McrSlice { slice_index: 0 },
    };

    let mut sender = sender();
    for declared in [10, 12] {
        let message = refusal(sender.upload_slice(&object(declared)).map(drop));
        assert!(message.starts_with("content length mismatch for "), "{message}");
        assert!(message.ends_with(&format!(": manifest={declared} actual=11")), "{message}");
    }
    assert!(sender.transport().uploaded.is_empty(), "nothing is stored for a mismatched length");

    sender.upload_slice(&object(11)).unwrap();
    assert_eq!(
        sender.transport().uploaded,
        [("recording-a/slice_0000.ct".to_string(), b"trace-bytes".to_vec())]
    );
}

#[test]
fn a_complete_finalize_takes_file_objects_named_by_their_digest_only() {
    let digest = "0123456789abcdef0123456789abcdef";
    let with_file_object = |object_id: &str| {
        let mut single = manifest("manifest.single_ctfs.json");
        let TraceSource::SingleCtfs { file, file_objects, .. } = &mut single.source else {
            panic!("fixture should be single_ctfs");
        };
        let mut object = file.clone();
        object.object_id = object_id.to_string();
        file_objects.push(object);
        single
    };
    finalize(with_file_object(&format!("traces/tenant-a/rec-single/slices/cas/files/01/{digest}")), 1).unwrap();
    let misnamed = "traces/tenant-a/rec-single/slices/libc.so.6";
    assert_eq!(
        refusal(finalize(with_file_object(misnamed), 1)),
        format!("refusing complete finalize with a file object not named cas/files/<2 hex>/<32 hex>: {misnamed}")
    );
}

#[test]
fn a_lease_checkout_without_a_credential_is_refused_before_any_request() {
    // A variable no other test sets; port 9 has nothing listening, so a
    // request that was made would fail as a retryable transport error.
    const KEY: &str = "CODETRACER_TEST_LEASE_TOKEN_NEVER_SET";
    let mut lease = direct_config().enterprise_lease.unwrap();
    lease.endpoint_url = "http://127.0.0.1:9/api/v1/license/sessions/checkout".to_string();
    lease.credential_ref.key = KEY.to_string();
    for value in [None, Some(""), Some("   ")] {
        match value {
            Some(value) => std::env::set_var(KEY, value),
            None => std::env::remove_var(KEY),
        }
        let error = HttpEnterpriseLeaseChecker::new().checkout(&lease).unwrap_err();
        assert!(!error.retryable, "{value:?}: {}", error.message);
        assert_eq!(error.message, format!("{KEY} is required for Enterprise lease checkout"), "{value:?}");
    }
    std::env::remove_var(KEY);
}
