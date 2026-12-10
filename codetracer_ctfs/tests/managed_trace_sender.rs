//! `ManagedTraceSender` keeps one state per object key and one per finalize:
//!
//! * an object already uploaded is not uploaded again: the sender returns
//!   its stored receipt;
//! * `retry_pending` retries the uploads that failed retryably, and no others;
//! * a finalize repeated with its idempotency key does not reach the backend
//!   again, while a finalize with another key does;
//! * its health is its backend's.
//!
//! The backend records each call that reaches it and fails the uploads it is
//! told to, once each. No mocks of the sender itself.

use std::{collections::BTreeMap, fs, path::Path};

use codetracer_ctfs::trace_storage::{
    ManagedFinalizeRequest, ManagedTraceSender, ManagedUploadKind, ManagedUploadObject, ManagedUploadReceipt, SenderError, SenderHealth,
    SharedSenderBackend, TraceStorageManifest, UploadState,
};

struct Backend {
    /// The error the next upload of each key fails with.
    fail_once: BTreeMap<String, SenderError>,
    uploads: Vec<String>,
    finalized: Vec<String>,
    health: SenderHealth,
}

impl Backend {
    fn new() -> Self {
        Self {
            fail_once: BTreeMap::new(),
            uploads: Vec::new(),
            finalized: Vec::new(),
            health: SenderHealth {
                healthy: true,
                message: "up".to_string(),
            },
        }
    }

    fn upload(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        if let Some(error) = self.fail_once.remove(&object.object_key) {
            return Err(error);
        }
        self.uploads.push(object.object_key.clone());
        Ok(ManagedUploadReceipt {
            object_key: object.object_key.clone(),
            storage_pool_id: "pool".to_string(),
            storage_server_id: format!("server-{}", self.uploads.len()),
            storage_endpoint_uri: "local://storage".to_string(),
        })
    }
}

impl SharedSenderBackend for Backend {
    fn upload_slice(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload(object)
    }

    fn upload_materialized_artifact(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload(object)
    }

    fn upload_manifest(&mut self, object: &ManagedUploadObject) -> Result<ManagedUploadReceipt, SenderError> {
        self.upload(object)
    }

    fn finalize(&mut self, request: &ManagedFinalizeRequest) -> Result<(), SenderError> {
        self.finalized.push(request.idempotency_key.clone());
        Ok(())
    }

    fn health(&self) -> SenderHealth {
        self.health.clone()
    }
}

fn slice(index: u32) -> ManagedUploadObject {
    ManagedUploadObject {
        object_key: format!("traces/tenant-a/recording-a/slice_{index:04}.ct"),
        local_path: std::env::temp_dir().join(format!("slice_{index:04}.ct")).to_string_lossy().into_owned(),
        content_length: 128,
        sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
        kind: ManagedUploadKind::McrSlice { slice_index: index },
    }
}

fn finalize_request(idempotency_key: &str) -> ManagedFinalizeRequest {
    let manifest = fs::read_to_string(Path::new("tests/fixtures/trace_storage/manifest.split_ctfs.json")).unwrap();
    ManagedFinalizeRequest {
        total_slices: 2,
        total_events: 200,
        manifest: TraceStorageManifest::from_json(&manifest).unwrap(),
        idempotency_key: idempotency_key.to_string(),
    }
}

#[test]
fn an_uploaded_object_is_not_uploaded_again() {
    let mut sender = ManagedTraceSender::new(Backend::new(), "finalize-1");
    let receipt = sender.upload_slice(slice(0)).unwrap();
    assert_eq!(sender.upload_slice(slice(0)).unwrap(), receipt);
    assert_eq!(sender.upload_slice(slice(0)).unwrap(), receipt);
    assert_eq!(sender.backend().uploads, [slice(0).object_key]);
    assert_eq!(sender.state().objects[&slice(0).object_key].upload, UploadState::Uploaded);
}

#[test]
fn retry_pending_retries_only_the_uploads_that_failed_retryably() {
    let mut backend = Backend::new();
    backend.fail_once.insert(slice(1).object_key, SenderError::retryable("storage busy"));
    backend.fail_once.insert(slice(2).object_key, SenderError::fatal("refused"));
    let mut sender = ManagedTraceSender::new(backend, "finalize-1");

    sender.upload_slice(slice(0)).unwrap();
    assert!(sender.upload_slice(slice(1)).unwrap_err().retryable);
    assert!(!sender.upload_slice(slice(2)).unwrap_err().retryable);
    let state = |sender: &ManagedTraceSender<Backend>, index| sender.state().objects[&slice(index).object_key].upload;
    assert_eq!(state(&sender, 1), UploadState::RetryableFailure);
    assert_eq!(state(&sender, 2), UploadState::FatalFailure);

    let receipts = sender.retry_pending().unwrap();
    assert_eq!(receipts.iter().map(|r| r.object_key.as_str()).collect::<Vec<_>>(), [slice(1).object_key]);
    assert_eq!(sender.backend().uploads, [slice(0).object_key, slice(1).object_key]);
    assert_eq!(state(&sender, 1), UploadState::Uploaded);
    assert_eq!(state(&sender, 2), UploadState::FatalFailure, "a fatal failure is not retried");

    assert!(sender.retry_pending().unwrap().is_empty(), "nothing is left to retry");
    assert_eq!(sender.backend().uploads.len(), 2);
}

#[test]
fn a_finalize_reaches_the_backend_once_per_idempotency_key() {
    let mut sender = ManagedTraceSender::new(Backend::new(), "finalize-1");
    sender.finalize(finalize_request("finalize-1")).unwrap();
    sender.finalize(finalize_request("finalize-1")).unwrap();
    assert_eq!(sender.backend().finalized, ["finalize-1"]);

    sender.finalize(finalize_request("finalize-2")).unwrap();
    assert_eq!(sender.backend().finalized, ["finalize-1", "finalize-2"]);
    assert_eq!(sender.state().finalize.idempotency_key, "finalize-2");
    assert_eq!(sender.state().finalize.attempts, 3);
}

#[test]
fn the_sender_reports_its_backends_health() {
    let mut backend = Backend::new();
    backend.health = SenderHealth {
        healthy: false,
        message: "storage node unreachable".to_string(),
    };
    let sender = ManagedTraceSender::new(backend, "finalize-1");
    assert_eq!(
        sender.health(),
        SenderHealth {
            healthy: false,
            message: "storage node unreachable".to_string(),
        }
    );
}
