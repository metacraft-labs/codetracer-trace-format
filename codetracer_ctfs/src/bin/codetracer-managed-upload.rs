// `trace_storage` — the module this CLI drives — is
// `cfg(not(target_arch = "wasm32"))` because it carries the ureq/rustls/ring
// TLS stack.  Cargo has no target-conditional `[[bin]]`, so without the guard
// below `cargo check -p codetracer_ctfs --target wasm32-unknown-unknown`
// fails on this binary even though the library — the only part a wasm
// consumer links — compiles cleanly.

#[cfg(not(target_arch = "wasm32"))]
mod cli {
    use std::env;
    use std::fs;
    use std::path::Path;
    use std::process;

    use codetracer_ctfs::trace_storage::{
        direct_storage_file_object_key, file_object_digest, materialized_artifact_set, parse_materialized_language, CodetracerCiSenderBackend,
        CodetracerCiSenderConfig, CtfsShard, DataState, DirectStorageTransport, EnterpriseLeaseChecker, FinalizeState, HttpDirectStorageTransport,
        HttpEnterpriseLeaseChecker, LifecycleState, ManagedFinalizeRequest, ManagedTraceSender, ManagedUploadKind, ManagedUploadObject, PlacedObject,
        Placement, ReplayStart, ReplicationState, RetryState, ServiceIdentity, ShardedCtfsSegment, StorageMode, StoragePool, StoragePoolPurpose,
        StorageServer, TraceSource, TraceStorageConfig, TraceStorageManifest, UploadState, TRACE_STORAGE_SCHEMA,
    };

    pub fn main() {
        if let Err(error) = run() {
            eprintln!("{error}");
            process::exit(1);
        }
    }

    fn run() -> Result<(), String> {
        let mut argv: Vec<String> = env::args().skip(1).collect();
        if argv.is_empty() {
            return Err(usage());
        }
        let command = argv.remove(0);
        match command.as_str() {
            "upload-materialized" => run_upload_materialized(argv),
            "direct-mcr-finalize" => run_direct_mcr_finalize(argv),
            "direct-materialized-finalize" => run_direct_materialized_finalize(argv),
            _ => Err(usage()),
        }
    }

    fn run_upload_materialized(argv: Vec<String>) -> Result<(), String> {
        let mut iter = argv.into_iter();
        let mut local_path = String::new();
        let mut object_key = String::new();
        let mut artifact_kind = String::from("materialized_trace_v1");
        let mut sha256 = String::new();

        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--path" => local_path = iter.next().ok_or_else(usage)?,
                "--object-key" => object_key = iter.next().ok_or_else(usage)?,
                "--artifact-kind" => artifact_kind = iter.next().ok_or_else(usage)?,
                "--sha256" => sha256 = iter.next().ok_or_else(usage)?,
                _ => return Err(format!("unknown argument: {arg}\n{}", usage())),
            }
        }

        if local_path.is_empty() || object_key.is_empty() || sha256.is_empty() {
            return Err(usage());
        }

        let content_length = fs::metadata(&local_path)
            .map_err(|error| format!("failed to stat {local_path}: {error}"))?
            .len();
        if content_length == 0 {
            return Err(format!("refusing to upload empty materialized artifact: {local_path}"));
        }

        let config = CodetracerCiSenderConfig::from_env().map_err(|error| error.message)?;
        let backend = CodetracerCiSenderBackend::new(config);
        let mut sender = ManagedTraceSender::new(backend, format!("materialized-{object_key}"));
        let receipt = sender
            .upload_materialized_artifact(ManagedUploadObject {
                object_key,
                local_path,
                content_length,
                sha256,
                kind: ManagedUploadKind::MaterializedArtifact { artifact_kind },
            })
            .map_err(|error| error.message)?;

        println!("{}", receipt.object_key);
        Ok(())
    }

    /// `direct-mcr-finalize`: load a static `TraceStorageConfig`, check out an
    /// Enterprise lease, PUT each split MCR slice file to
    /// `replication.target_replicas` distinct storage servers of the
    /// configured ctfs pool ([`ctfs_replica_servers`]), then submit a
    /// metadata-only `direct-storage` finalize to codetracer-ci.
    ///
    /// Invoked by `ct_cli record --storage-config <path>` after the post-record
    /// split completes. Exists so the Nim recorder does not duplicate Rust
    /// direct-storage logic — it reuses the shared CTFS sender, transport, and
    /// lease-checker primitives wholesale.
    ///
    /// Each `--file-object <path>` is one of the recording's file objects: a
    /// whole file its replay maps, which its slices name by content hash only.
    /// The recorder writes them (verified against the recorded hash and size)
    /// at `<staging>/cas/files/<2 hex>/<32 hex>`, so the path's last four
    /// components name the object. Each is stored once per recording, on the
    /// ctfs pool's first storage server, at its relative path below the
    /// upload's slice prefix ([`direct_storage_file_object_key`]), and named
    /// in the manifest's `source.file_objects` and the finalize's
    /// `fileObjects`, so a reader can write it beside the slice it copies and
    /// the slice replays where the recorded files are not readable.
    fn run_direct_mcr_finalize(argv: Vec<String>) -> Result<(), String> {
        let mut iter = argv.into_iter();
        let mut storage_config_path = String::new();
        let mut recording_id = String::new();
        let mut object_key_prefix = String::new();
        let mut idempotency_key = String::new();
        let mut slice_paths: Vec<String> = Vec::new();
        let mut file_object_paths: Vec<String> = Vec::new();

        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--storage-config" => storage_config_path = iter.next().ok_or_else(usage)?,
                "--recording-id" => recording_id = iter.next().ok_or_else(usage)?,
                "--object-key-prefix" => object_key_prefix = iter.next().ok_or_else(usage)?,
                "--idempotency-key" => idempotency_key = iter.next().ok_or_else(usage)?,
                "--slice" => slice_paths.push(iter.next().ok_or_else(usage)?),
                "--file-object" => file_object_paths.push(iter.next().ok_or_else(usage)?),
                _ => return Err(format!("unknown argument: {arg}\n{}", usage())),
            }
        }

        if storage_config_path.is_empty() {
            return Err("--storage-config is required".to_string());
        }
        if recording_id.is_empty() {
            return Err("--recording-id is required".to_string());
        }
        if object_key_prefix.is_empty() {
            return Err("--object-key-prefix is required".to_string());
        }
        if idempotency_key.is_empty() {
            return Err("--idempotency-key is required".to_string());
        }
        if slice_paths.is_empty() {
            return Err("at least one --slice <path> is required".to_string());
        }
        // Refuse a malformed file object before the lease is taken or any byte
        // is stored: a recording finalized without one of its file objects
        // would not replay where its files are not readable.
        let mut file_object_digests: Vec<String> = Vec::with_capacity(file_object_paths.len());
        for path in &file_object_paths {
            let digest = file_object_digest(&path.replace('\\', "/"))
                .ok_or_else(|| format!("--file-object must name a path ending in cas/files/<2 hex>/<32 hex>: {path}"))?;
            if file_object_digests.contains(&digest) {
                return Err(format!("--file-object names the file object {digest} twice"));
            }
            file_object_digests.push(digest);
        }

        let config_text =
            fs::read_to_string(&storage_config_path).map_err(|error| format!("failed to read storage config {storage_config_path}: {error}"))?;
        let config = TraceStorageConfig::from_json(&config_text).map_err(|error| format!("failed to parse storage config: {error}"))?;
        if config.schema != TRACE_STORAGE_SCHEMA {
            return Err(format!("unsupported trace-storage schema: {}", config.schema));
        }
        config.validate().map_err(|error| error.message)?;
        if !matches!(config.mode, StorageMode::DirectStorage { .. }) {
            return Err("direct-mcr-finalize requires storage_config.mode=direct_storage".to_string());
        }

        let mut transport = HttpDirectStorageTransport::from_trace_storage_config(&config).map_err(|error| error.message)?;

        let (ctfs_pool, replica_servers) = ctfs_replica_servers(&config)?;

        let mut lease_checker = HttpEnterpriseLeaseChecker::new();
        let lease_config = config
            .enterprise_lease
            .clone()
            .ok_or_else(|| "direct_storage requires enterprise_lease configuration".to_string())?;
        let lease = lease_checker.checkout(&lease_config).map_err(|error| error.message)?;

        let prefix = object_key_prefix.trim_end_matches('/').to_string();
        let (segments, mut bytes_written) = upload_slices(&mut transport, ctfs_pool, &replica_servers, &prefix, &slice_paths)?;

        // The file objects: once each, on the ctfs pool's first server (which
        // also holds a replica of every slice). A file-object manifest entry
        // names one placement, so it is stored at exactly the one place the
        // manifest names, where the retention sweep finds it to delete it with
        // the recording.
        let file_object_server = &replica_servers[0];
        let mut file_objects: Vec<PlacedObject> = Vec::with_capacity(file_object_paths.len());
        for (path, digest) in file_object_paths.iter().zip(&file_object_digests) {
            let bytes = fs::read(path).map_err(|error| format!("failed to read file object {path}: {error}"))?;
            if bytes.is_empty() {
                return Err(format!("refusing to upload an empty file object: {path}"));
            }
            let sha256 = hex_sha256(&bytes);
            let object_key = direct_storage_file_object_key(&config.service.tenant_id, &recording_id, digest)?;
            let object = ManagedUploadObject {
                object_key: object_key.clone(),
                local_path: path.clone(),
                content_length: bytes.len() as u64,
                sha256: sha256.clone(),
                kind: ManagedUploadKind::FileObject,
            };
            transport
                .upload_direct(file_object_server, &object, &bytes)
                .map_err(|error| error.message)?;
            bytes_written = bytes_written.saturating_add(bytes.len() as u64);
            let endpoint = file_object_server.endpoint.base_url.trim_end_matches('/').to_string();
            file_objects.push(PlacedObject {
                object_id: object_key.clone(),
                uri: format!("{endpoint}/{object_key}"),
                size_bytes: bytes.len() as u64,
                sha256,
                placement: Placement {
                    pool: ctfs_pool.id.clone(),
                    server_id: file_object_server.id.clone(),
                },
                upload: UploadState::Uploaded,
                data_state: DataState::Retained,
            });
        }

        let manifest = TraceStorageManifest {
            schema: TRACE_STORAGE_SCHEMA.to_string(),
            recording_id: recording_id.clone(),
            service: config.service.clone(),
            source: TraceSource::ShardedSplitCtfs {
                segments: segments.clone(),
                file_objects: file_objects.clone(),
            },
            lifecycle: LifecycleState::Finalized,
            retry: RetryState {
                attempt: 0,
                next_retry_at: None,
                last_error: None,
            },
            finalize: FinalizeState {
                finalized: true,
                finalized_at: None,
                idempotency_key: idempotency_key.clone(),
            },
            retention: DataState::Retained,
            replication: ReplicationState {
                target_replicas: config.replication.target_replicas,
                completed_replicas: config.replication.target_replicas,
            },
        };

        transport
            .report_direct_finalize(
                &ManagedFinalizeRequest {
                    total_slices: segments.len() as u32,
                    total_events: 1, // recorder does not yet pipe per-slice event counts to the helper
                    manifest,
                    idempotency_key,
                },
                &lease,
            )
            .map_err(|error| error.message)?;

        println!(
            "direct-mcr-finalize ok recording_id={recording_id} segments={segments} replicas_per_segment={replicas} file_objects={file_object_count} bytes_written={bytes_written}",
            segments = segments.len(),
            file_object_count = file_objects.len(),
            replicas = replica_servers.len()
        );
        Ok(())
    }

    /// The ctfs-purpose pool and the servers of it that hold a replica of
    /// every slice: the first `replication.target_replicas` distinct servers
    /// the pool lists, in its order.
    ///
    /// A pool names every server that can take ctfs objects, which can be
    /// more servers than a recording keeps copies on. `target_replicas` is how
    /// many copies of each shard it keeps, and the control plane checks that
    /// the finalize names exactly that many, so the pool's other servers get
    /// none: a copy there would be bytes no recording names. A pool listing
    /// fewer distinct servers than the target is refused before anything is
    /// stored.
    fn ctfs_replica_servers(config: &TraceStorageConfig) -> Result<(&StoragePool, Vec<StorageServer>), String> {
        let ctfs_pool: &StoragePool = config
            .pools
            .iter()
            .find(|pool| pool.purpose == StoragePoolPurpose::Ctfs)
            .ok_or_else(|| "storage config has no ctfs-purpose storage pool".to_string())?;
        let mut servers: Vec<StorageServer> = Vec::with_capacity(ctfs_pool.server_ids.len());
        for server_id in &ctfs_pool.server_ids {
            let server = config
                .storage_servers
                .iter()
                .find(|server| &server.id == server_id)
                .ok_or_else(|| format!("ctfs storage pool references unknown server {server_id}"))?;
            if !servers.iter().any(|selected| selected.id == server.id) {
                servers.push(server.clone());
            }
        }
        let target_replicas = usize::from(config.replication.target_replicas);
        if target_replicas == 0 || servers.len() < target_replicas {
            return Err(format!(
                "ctfs storage pool has {} distinct server(s) but target_replicas is {target_replicas}",
                servers.len()
            ));
        }
        servers.truncate(target_replicas);
        Ok((ctfs_pool, servers))
    }

    /// Stores each slice on every server of `replica_servers` and returns the
    /// manifest's segments, each naming those replicas, with the bytes
    /// written.
    fn upload_slices<T: DirectStorageTransport>(
        transport: &mut T,
        ctfs_pool: &StoragePool,
        replica_servers: &[StorageServer],
        prefix: &str,
        slice_paths: &[String],
    ) -> Result<(Vec<ShardedCtfsSegment>, u64), String> {
        let mut segments: Vec<ShardedCtfsSegment> = Vec::with_capacity(slice_paths.len());
        let mut bytes_written: u64 = 0;
        for (slice_index, slice_path) in slice_paths.iter().enumerate() {
            let bytes = fs::read(slice_path).map_err(|error| format!("failed to read slice {slice_path}: {error}"))?;
            if bytes.is_empty() {
                return Err(format!("refusing to upload empty MCR slice: {slice_path}"));
            }
            let sha256 = hex_sha256(&bytes);

            let _file_name = Path::new(slice_path)
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| format!("invalid slice path (no file name): {slice_path}"))?;

            let mut replicas: Vec<PlacedObject> = Vec::with_capacity(replica_servers.len());
            for server in replica_servers {
                let object_key = format!("{prefix}/segment_{slice_index:04}_replica_{server_id}.ct", server_id = server.id);
                let object = ManagedUploadObject {
                    object_key: object_key.clone(),
                    local_path: slice_path.clone(),
                    content_length: bytes.len() as u64,
                    sha256: sha256.clone(),
                    kind: ManagedUploadKind::McrSlice {
                        slice_index: slice_index as u32,
                    },
                };
                transport.upload_direct(server, &object, &bytes).map_err(|error| error.message)?;
                bytes_written = bytes_written.saturating_add(bytes.len() as u64);
                let endpoint = server.endpoint.base_url.trim_end_matches('/').to_string();
                replicas.push(PlacedObject {
                    object_id: object_key.clone(),
                    uri: format!("{endpoint}/{object_key}"),
                    size_bytes: bytes.len() as u64,
                    sha256: sha256.clone(),
                    placement: Placement {
                        pool: ctfs_pool.id.clone(),
                        server_id: server.id.clone(),
                    },
                    upload: UploadState::Uploaded,
                    data_state: DataState::Retained,
                });
            }

            let block_end = (bytes.len() as u64).saturating_sub(1);
            segments.push(ShardedCtfsSegment {
                index: slice_index as u32,
                geid_start: (slice_index as u64).saturating_add(1),
                geid_end: (slice_index as u64).saturating_add(2),
                shards: vec![CtfsShard {
                    shard_index: 0,
                    block_start: 0,
                    block_end,
                    replicas,
                }],
            });
        }
        Ok((segments, bytes_written))
    }

    fn hex_sha256(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(bytes);
        let mut s = String::with_capacity(digest.len() * 2);
        for byte in digest.iter() {
            s.push_str(&format!("{byte:02x}"));
        }
        s
    }

    /// `direct-materialized-finalize`: load a static `TraceStorageConfig`, check
    /// out an Enterprise lease, PUT every materialized artifact (`trace.json` /
    /// `trace.ct`, optional correlation index, generated `artifact-set.json`)
    /// produced by the live Python/Ruby/JavaScript recorder to the configured
    /// materialized-artifact storage server, then submit a metadata-only
    /// `direct-storage` finalize to codetracer-ci.
    ///
    /// Symmetric with `direct-mcr-finalize` for the MCR recorder: the live
    /// recorder process writes its materialized artifacts to a local trace
    /// directory; this helper is then invoked with `--artifact-dir <trace_dir>`
    /// and pipes the same bytes to real distributed storage nodes via the
    /// shared CTFS sender (`HttpDirectStorageTransport`) and reports a metadata
    /// finalize through the shared `report_direct_finalize` endpoint. No
    /// recorder ever embeds direct-storage HTTP, lease, or finalize logic — they
    /// all converge here so a single static config drives recorder + uploader.
    fn run_direct_materialized_finalize(argv: Vec<String>) -> Result<(), String> {
        let mut iter = argv.into_iter();
        let mut storage_config_path = String::new();
        let mut recording_id = String::new();
        let mut object_key_prefix = String::new();
        let mut idempotency_key = String::new();
        let mut artifact_dir = String::new();
        let mut language = String::from("python");

        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--storage-config" => storage_config_path = iter.next().ok_or_else(usage)?,
                "--recording-id" => recording_id = iter.next().ok_or_else(usage)?,
                "--object-key-prefix" => object_key_prefix = iter.next().ok_or_else(usage)?,
                "--idempotency-key" => idempotency_key = iter.next().ok_or_else(usage)?,
                "--artifact-dir" => artifact_dir = iter.next().ok_or_else(usage)?,
                "--language" => language = iter.next().ok_or_else(usage)?,
                _ => return Err(format!("unknown argument: {arg}\n{}", usage())),
            }
        }

        if storage_config_path.is_empty() {
            return Err("--storage-config is required".to_string());
        }
        if recording_id.is_empty() {
            return Err("--recording-id is required".to_string());
        }
        if object_key_prefix.is_empty() {
            return Err("--object-key-prefix is required".to_string());
        }
        if idempotency_key.is_empty() {
            return Err("--idempotency-key is required".to_string());
        }
        if artifact_dir.is_empty() {
            return Err("--artifact-dir is required".to_string());
        }

        // Validate the config strictly *before* touching the filesystem so a
        // malformed-config negative test path cannot accidentally leak bytes to
        // a storage node.
        let config_text =
            fs::read_to_string(&storage_config_path).map_err(|error| format!("failed to read storage config {storage_config_path}: {error}"))?;
        let config = TraceStorageConfig::from_json(&config_text).map_err(|error| format!("failed to parse storage config: {error}"))?;
        if config.schema != TRACE_STORAGE_SCHEMA {
            return Err(format!("unsupported trace-storage schema: {}", config.schema));
        }
        config.validate().map_err(|error| error.message)?;
        if !matches!(config.mode, StorageMode::DirectStorage { .. }) {
            return Err("direct-materialized-finalize requires storage_config.mode=direct_storage".to_string());
        }

        let parsed_language = parse_materialized_language(&language).map_err(|error| error.message)?;
        let _ = parsed_language; // language tagging happens later via `parse_materialized_language` again

        let artifact_dir_path = Path::new(&artifact_dir);
        if !artifact_dir_path.is_dir() {
            return Err(format!("--artifact-dir {} is not a directory", artifact_dir));
        }

        // Resolve the storage server that owns the materialized-artifact pool.
        // The static config's `materialized_artifact_policy.pool` names the pool;
        // each direct-materialized upload targets the FIRST server in that pool.
        // Replication for materialized artifacts is left to the storage layer
        // (these JSON blobs are tiny compared to MCR slices), and matches the
        // existing `DirectStorageSenderBackend::upload_materialized_artifact`
        // semantics so on-prem deployments behave identically.
        let materialized_pool: &StoragePool = config
            .pools
            .iter()
            .find(|pool| pool.id == config.materialized_artifact_policy.pool)
            .ok_or_else(|| {
                format!(
                    "materialized artifact policy references unknown pool {}",
                    config.materialized_artifact_policy.pool
                )
            })?;
        if materialized_pool.purpose != StoragePoolPurpose::MaterializedArtifact {
            return Err(format!("pool {} is not configured for materialized artifacts", materialized_pool.id));
        }
        let server_id = materialized_pool
            .server_ids
            .first()
            .ok_or_else(|| format!("materialized storage pool {} has no servers", materialized_pool.id))?;
        let server: StorageServer = config
            .storage_servers
            .iter()
            .find(|server| &server.id == server_id)
            .cloned()
            .ok_or_else(|| format!("materialized storage pool {} references unknown server {server_id}", materialized_pool.id))?;

        let mut transport = HttpDirectStorageTransport::from_trace_storage_config(&config).map_err(|error| error.message)?;

        // Discover the artifact set the recorder produced. This reuses
        // `materialized_artifact_set` so the live recorder + helper agree on
        // file selection, hashing, and the auto-generated `artifact-set.json`.
        let service_name = config.service.service_name.clone();
        let local_artifacts = materialized_artifact_set(artifact_dir_path, &language, &service_name).map_err(|error| error.message)?;
        if local_artifacts.is_empty() {
            return Err("recorder produced no materialized artifacts to upload".to_string());
        }

        // Acquire the Enterprise lease *after* artifact discovery so a recorder
        // run that produced no usable artifacts does not consume a license slot.
        let mut lease_checker = HttpEnterpriseLeaseChecker::new();
        let lease_config = config
            .enterprise_lease
            .clone()
            .ok_or_else(|| "direct_storage requires enterprise_lease configuration".to_string())?;
        let lease = lease_checker.checkout(&lease_config).map_err(|error| error.message)?;

        let prefix = object_key_prefix.trim_end_matches('/').to_string();
        let mut placed_artifacts: Vec<PlacedObject> = Vec::with_capacity(local_artifacts.len());
        let mut bytes_written: u64 = 0;
        for local in &local_artifacts {
            let bytes = fs::read(&local.local_path)
                .map_err(|error| format!("failed to read materialized artifact {}: {error}", local.local_path.display()))?;
            if bytes.is_empty() {
                return Err(format!("refusing to upload empty materialized artifact: {}", local.local_path.display()));
            }
            // Bind the recorder-supplied object suffix under the caller's
            // per-recording prefix; this guarantees the on-disk object key is
            // unique per-tenant/per-session and matches the URL the helper
            // reports to codetracer-ci.
            let suffix = local
                .local_path
                .file_name()
                .and_then(|value| value.to_str())
                .ok_or_else(|| format!("invalid materialized artifact path: {}", local.local_path.display()))?;
            let object_key = format!("{prefix}/{suffix}");
            let computed_sha = hex_sha256(&bytes);
            if computed_sha != local.sha256 {
                return Err(format!(
                    "sha256 mismatch for {}: discovered={} re-read={}",
                    local.local_path.display(),
                    local.sha256,
                    computed_sha
                ));
            }

            let object = ManagedUploadObject {
                object_key: object_key.clone(),
                local_path: local.local_path.to_string_lossy().to_string(),
                content_length: bytes.len() as u64,
                sha256: computed_sha.clone(),
                kind: ManagedUploadKind::MaterializedArtifact {
                    artifact_kind: local.artifact_kind.clone(),
                },
            };
            transport.upload_direct(&server, &object, &bytes).map_err(|error| error.message)?;
            bytes_written = bytes_written.saturating_add(bytes.len() as u64);

            let endpoint = server.endpoint.base_url.trim_end_matches('/').to_string();
            placed_artifacts.push(PlacedObject {
                object_id: object_key.clone(),
                uri: format!("{endpoint}/{object_key}"),
                size_bytes: bytes.len() as u64,
                sha256: computed_sha,
                placement: Placement {
                    pool: materialized_pool.id.clone(),
                    server_id: server.id.clone(),
                },
                upload: UploadState::Uploaded,
                data_state: DataState::Retained,
            });
        }

        let primary = placed_artifacts
            .first()
            .cloned()
            .ok_or_else(|| "internal error: placed artifact list became empty".to_string())?;

        let manifest = TraceStorageManifest {
            schema: TRACE_STORAGE_SCHEMA.to_string(),
            recording_id: recording_id.clone(),
            service: ServiceIdentity {
                service_name: service_name.clone(),
                environment: config.service.environment.clone(),
                instance_id: config.service.instance_id.clone(),
                tenant_id: config.service.tenant_id.clone(),
                organization_id: config.service.organization_id.clone(),
            },
            source: TraceSource::MaterializedArtifact {
                language: parse_materialized_language(&language).map_err(|error| error.message)?,
                artifact: primary,
                artifacts: placed_artifacts.clone(),
                replay_start: ReplayStart {
                    trace_id: String::new(),
                    span_id: String::new(),
                    geid: None,
                    timestamp_unix_nanos: None,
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
                finalized_at: None,
                idempotency_key: idempotency_key.clone(),
            },
            retention: DataState::Retained,
            replication: ReplicationState {
                target_replicas: 1,
                completed_replicas: 1,
            },
        };

        transport
            .report_direct_finalize(
                &ManagedFinalizeRequest {
                    total_slices: 0,
                    total_events: 1,
                    manifest,
                    idempotency_key,
                },
                &lease,
            )
            .map_err(|error| error.message)?;

        println!(
            "direct-materialized-finalize ok recording_id={recording_id} artifacts={artifacts} bytes_written={bytes_written}",
            artifacts = placed_artifacts.len()
        );
        Ok(())
    }

    fn usage() -> String {
        "usage: codetracer-managed-upload <subcommand> [args]\n  upload-materialized --path <file> --object-key <key> --sha256 <hex> [--artifact-kind <kind>]\n  direct-mcr-finalize --storage-config <path> --recording-id <id> --object-key-prefix <prefix> --idempotency-key <key> --slice <path> [--slice <path>]... [--file-object <dir>/cas/files/<2 hex>/<32 hex>]...\n  direct-materialized-finalize --storage-config <path> --recording-id <id> --object-key-prefix <prefix> --idempotency-key <key> --artifact-dir <dir> [--language python|ruby|javascript]".to_string()
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use codetracer_ctfs::trace_storage::{EnterpriseLeaseGrant, ManagedUploadReceipt, SenderError, SenderHealth};

        /// Records each object stored, with the server it was stored on.
        #[derive(Default)]
        struct FakeTransport {
            uploads: Vec<(String, String)>,
        }

        impl DirectStorageTransport for FakeTransport {
            fn upload_direct(
                &mut self,
                server: &StorageServer,
                object: &ManagedUploadObject,
                _bytes: &[u8],
            ) -> Result<ManagedUploadReceipt, SenderError> {
                self.uploads.push((server.id.clone(), object.object_key.clone()));
                Ok(ManagedUploadReceipt {
                    object_key: object.object_key.clone(),
                    storage_pool_id: server.pool.clone(),
                    storage_server_id: server.id.clone(),
                    storage_endpoint_uri: server.endpoint.base_url.clone(),
                })
            }

            fn report_direct_finalize(&mut self, _request: &ManagedFinalizeRequest, _lease: &EnterpriseLeaseGrant) -> Result<(), SenderError> {
                Ok(())
            }

            fn health(&self) -> SenderHealth {
                SenderHealth {
                    healthy: true,
                    message: String::new(),
                }
            }
        }

        /// A valid direct-storage config whose ctfs pool lists `ctfs_server_ids`
        /// and keeps `target_replicas` replicas of each shard.
        fn config(ctfs_server_ids: &[&str], target_replicas: u8) -> TraceStorageConfig {
            let mut servers: Vec<serde_json::Value> = Vec::new();
            for id in ctfs_server_ids {
                if !servers.iter().any(|server| server["id"] == *id) {
                    servers.push(serde_json::json!({
                        "id": id,
                        "pool": "ctfs-hot",
                        "endpoint": { "scheme": "http", "base_url": format!("http://{id}.invalid:8443/") },
                        "credential_ref": { "provider": "env", "key": "CODETRACER_STORE_TOKEN" }
                    }));
                }
            }
            let config = serde_json::json!({
                "schema": TRACE_STORAGE_SCHEMA,
                "service": {
                    "service_name": "checkout-api",
                    "environment": "staging",
                    "instance_id": "checkout-api-1",
                    "tenant_id": "tenant-a",
                    "organization_id": "org-a"
                },
                "mode": { "direct_storage": { "control_plane_url": "http://control-plane.invalid" } },
                "enterprise_lease": {
                    "endpoint_url": "http://control-plane.invalid/api/v1/license/sessions/checkout",
                    "credential_ref": { "provider": "env", "key": "CODETRACER_ENTERPRISE_LEASE_TOKEN" },
                    "organization_id": "org-a",
                    "client_session_id": "direct-storage",
                    "session_kind": "recording",
                    "product_name": "CodeTracer On-Prem",
                    "workload_identity": "checkout-api",
                    "trace_identity": "checkout-api-1"
                },
                "storage_servers": servers,
                "pools": [
                    { "id": "ctfs-hot", "purpose": "ctfs", "server_ids": ctfs_server_ids },
                    { "id": "artifacts-hot", "purpose": "materialized_artifact", "server_ids": [ctfs_server_ids[0]] },
                    { "id": "manifest-hot", "purpose": "manifest", "server_ids": [ctfs_server_ids[0]] }
                ],
                "split_policy": { "enabled": true, "max_segment_bytes": 67108864, "checkpoint_aligned": true },
                "shard_policy": { "enabled": false, "shard_count": 1, "block_range_bytes": 8388608 },
                "materialized_artifact_policy": { "pool": "artifacts-hot", "max_artifact_bytes": 104857600 },
                "replication": { "min_replicas": 1, "target_replicas": target_replicas, "placement": "distinct_servers" },
                "retention": { "retained_for_days": 30, "delete_after_days": 90 }
            });
            let config = TraceStorageConfig::from_json(&config.to_string()).unwrap();
            config.validate().unwrap();
            config
        }

        /// Writes `count` non-empty slice files under `dir` and returns their paths.
        fn slices(dir: &Path, count: usize) -> Vec<String> {
            (0..count)
                .map(|index| {
                    let path = dir.join(format!("slice_{index:04}.ct"));
                    fs::write(&path, format!("slice-{index}-bytes")).unwrap();
                    path.to_string_lossy().into_owned()
                })
                .collect()
        }

        /// The servers each slice's shards name as replica holders, per slice.
        fn replica_holders(segments: &[ShardedCtfsSegment]) -> Vec<Vec<Vec<String>>> {
            segments
                .iter()
                .map(|segment| {
                    segment
                        .shards
                        .iter()
                        .map(|shard| shard.replicas.iter().map(|replica| replica.placement.server_id.clone()).collect())
                        .collect()
                })
                .collect()
        }

        #[test]
        fn a_two_server_pool_with_one_target_replica_stores_and_names_one_replica_per_shard() {
            let config = config(&["store-a", "store-b"], 1);
            let dir = tempfile::tempdir().unwrap();
            let (ctfs_pool, replica_servers) = ctfs_replica_servers(&config).unwrap();
            let mut transport = FakeTransport::default();

            let (segments, bytes_written) = upload_slices(
                &mut transport,
                ctfs_pool,
                &replica_servers,
                "traces/tenant-a/rec/direct",
                &slices(dir.path(), 1),
            )
            .unwrap();

            assert_eq!(
                transport.uploads,
                [(
                    "store-a".to_string(),
                    "traces/tenant-a/rec/direct/segment_0000_replica_store-a.ct".to_string()
                )]
            );
            assert_eq!(replica_holders(&segments), [[["store-a"]]]);
            let replica = &segments[0].shards[0].replicas[0];
            assert_eq!(replica.placement.pool, "ctfs-hot");
            assert_eq!(
                replica.uri,
                "http://store-a.invalid:8443/traces/tenant-a/rec/direct/segment_0000_replica_store-a.ct"
            );
            assert_eq!(bytes_written, "slice-0-bytes".len() as u64);
        }

        #[test]
        fn each_slice_is_stored_on_the_first_target_replicas_distinct_servers_the_pool_lists() {
            // Three distinct servers, one listed twice; two replicas per shard.
            let config = config(&["store-b", "store-b", "store-a", "store-c"], 2);
            let dir = tempfile::tempdir().unwrap();
            let (ctfs_pool, replica_servers) = ctfs_replica_servers(&config).unwrap();
            let mut transport = FakeTransport::default();

            let (segments, _) = upload_slices(&mut transport, ctfs_pool, &replica_servers, "p", &slices(dir.path(), 2)).unwrap();

            let stored: Vec<(&str, &str)> = transport.uploads.iter().map(|(server, key)| (server.as_str(), key.as_str())).collect();
            assert_eq!(
                stored,
                [
                    ("store-b", "p/segment_0000_replica_store-b.ct"),
                    ("store-a", "p/segment_0000_replica_store-a.ct"),
                    ("store-b", "p/segment_0001_replica_store-b.ct"),
                    ("store-a", "p/segment_0001_replica_store-a.ct"),
                ]
            );
            assert_eq!(replica_holders(&segments), [[["store-b", "store-a"]], [["store-b", "store-a"]]]);
        }

        #[test]
        fn a_pool_with_fewer_distinct_servers_than_target_replicas_is_refused() {
            let config = config(&["store-a", "store-a"], 2);

            let error = ctfs_replica_servers(&config).unwrap_err();

            assert_eq!(error, "ctfs storage pool has 1 distinct server(s) but target_replicas is 2");
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    cli::main()
}

/// The upload CLI is host-only; on wasm the binary is an empty shell.
#[cfg(target_arch = "wasm32")]
fn main() {}
