use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{Fs, FsError, FsPath, OpenMode, OpenOptions};
use cntryl_midge_core::types::{EngineHealth, StorageVerificationReport};
use cntryl_midge_durability::selection::local::{self, LocalSelection};
use cntryl_midge_durability::selection::remote::{CloudBackupCut, CloudInspection};
use cntryl_midge_durability::RecoveryPolicy;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Per-request budget for offline object-store reads.
const OFFLINE_OBJECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Storage-integrity façade for online and offline verification.
pub struct StorageVerifier {
    runtime_handle: crate::runtime::RuntimeHandle,
    root: Arc<dyn Fs>,
    db_path: std::path::PathBuf,
    memory_mode: bool,
    cloud_mode: bool,
}

impl StorageVerifier {
    pub(crate) fn new(
        runtime_handle: crate::runtime::RuntimeHandle,
        root: Arc<dyn Fs>,
        db_path: std::path::PathBuf,
        memory_mode: bool,
        cloud_mode: bool,
    ) -> Self {
        Self {
            runtime_handle,
            root,
            db_path,
            memory_mode,
            cloud_mode,
        }
    }

    /// Run a non-mutating online integrity pass.
    ///
    /// # Errors
    ///
    /// Returns an error when verification is unsupported, fails, or exceeds the deadline.
    pub fn verify_storage(&self, timeout: Duration) -> MidgeResult<StorageVerificationReport> {
        self.runtime_handle.ensure_open()?;
        Self::validate_online_request(self.memory_mode, timeout)?;

        verify_storage_online(
            &self.runtime_handle,
            Arc::clone(&self.root),
            self.db_path.clone(),
            self.cloud_mode,
            timeout,
        )
    }

    /// Verify a local-mode storage directory without opening an engine runtime.
    ///
    /// This path-only check does not load provider configuration or inspect
    /// remote cloud objects. Use [`Self::verify_storage`] for verification that
    /// must use the currently open engine's configured storage mode.
    ///
    /// # Errors
    ///
    /// Returns an error when the storage contents fail strict verification.
    pub fn verify_path(
        path: impl Into<std::path::PathBuf>,
    ) -> MidgeResult<StorageVerificationReport> {
        verify_storage_path(&path.into(), None)
    }

    pub(super) fn verify_simulated_cloud_path(
        path: &Path,
    ) -> MidgeResult<StorageVerificationReport> {
        let root = super::startup::existing_host_root(path)?;
        let store = cntryl_midge_storage::simulated::SimulatedCloud::locate(
            root.as_ref(),
            None,
            OFFLINE_OBJECT_TIMEOUT,
        )?
        .open_existing()?
        .ok_or_else(|| {
            MidgeError::Corruption("simulated cloud WAL publication catalog is missing".into())
        })?;
        if cntryl_midge_durability::metadata::format::is_format_10(root.as_ref())? {
            Self::verify_simulated_cloud_format_10_metadata(&root, &store)?;
        }
        let store: Arc<dyn cntryl_midge_storage::StorageBackend> = store;
        Self::verify_simulated_cloud_wal_catalog(&store)?;
        let sst_fs: Arc<dyn Fs> = Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            Arc::clone(&root),
            store,
            OFFLINE_OBJECT_TIMEOUT,
        ));
        verify_storage_root(&root, path, None, Some(&sst_fs), None)
    }

    fn verify_simulated_cloud_format_10_metadata(
        root: &Arc<dyn Fs>,
        store: &Arc<dyn cntryl_midge_storage::inventory::ObjectStore>,
    ) -> MidgeResult<()> {
        let cloud = cntryl_midge_storage::cloud::CloudStorage::from_object_store(
            Arc::clone(store),
            OFFLINE_OBJECT_TIMEOUT,
        );
        let deadline =
            cntryl_midge_core::common::OperationDeadline::from_budget(OFFLINE_OBJECT_TIMEOUT);
        let selected =
            cntryl_midge_durability::lease::cloud::read_active_format_10_backup_generation(
                &cloud, &deadline,
            )
            .map_err(|error| {
                MidgeError::Corruption(format!("invalid CloudSim FORMAT 10 gate: {error}"))
            })?;
        let cloud_bodies =
            crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
                &cloud, &selected, &deadline,
            )?;
        crate::runtime::hybrid_persistence::decode_generation_manifest(
            &selected,
            &cloud_bodies,
            &deadline,
        )?;
        cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::validate_cloud_format_10_bodies(&cloud_bodies)?;

        let mut local_bodies = std::collections::BTreeMap::from([(
            cntryl_midge_durability::metadata::files::FORMAT.to_string(),
            b"midge-format-version=10\n".to_vec(),
        )]);
        for path in
            cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::selected_relative_paths_from(
                root.as_ref(),
            )?
        {
            let bytes = cntryl_midge_core::io::read_all(root.as_ref(), &FsPath::new(&path))
                .map_err(FsError::into_midge)?;
            local_bodies.insert(path, bytes.to_vec());
        }
        cntryl_midge_durability::metadata::local_authority::LocalMetadataAuthority::validate_cloud_bodies(
            &local_bodies,
        )?;
        if local_bodies != cloud_bodies {
            let differences = local_bodies
                .keys()
                .chain(cloud_bodies.keys())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .filter(|key| local_bodies.get(*key) != cloud_bodies.get(*key))
                .cloned()
                .collect::<Vec<_>>();
            return Err(MidgeError::Corruption(
                format!("CloudSim local FORMAT 10 HEAD closure differs from the selected cloud generation at {differences:?}"),
            ));
        }

        let rechecked =
            cntryl_midge_durability::lease::cloud::read_active_format_10_backup_generation(
                &cloud, &deadline,
            )
            .map_err(|error| {
                MidgeError::Corruption(format!(
                    "CloudSim FORMAT 10 gate changed during verification: {error}"
                ))
            })?;
        if rechecked != selected {
            return Err(MidgeError::Corruption(
                "CloudSim selected metadata pointer changed during backup verification".into(),
            ));
        }
        Ok(())
    }

    /// Read one whole object from an offline store; `None` when absent.
    fn read_offline_object(
        store: &Arc<dyn cntryl_midge_storage::StorageBackend>,
        key: &str,
    ) -> MidgeResult<Option<Vec<u8>>> {
        let object = cntryl_midge_storage::HybridStorage::read_control_from_backend(
            store,
            key,
            &cntryl_midge_core::common::resource_budget::ResourceBudget::new(usize::MAX),
            OFFLINE_OBJECT_TIMEOUT,
            &cntryl_midge_core::common::OperationDeadline::unbounded(),
        )?;
        Ok(object.map(|object| object.bytes().to_vec()))
    }

    fn verify_simulated_cloud_wal_catalog(
        store: &Arc<dyn cntryl_midge_storage::StorageBackend>,
    ) -> MidgeResult<()> {
        use cntryl_midge_durability::wal::cloud_catalog::{
            CatalogDecodeError, WalPublicationCatalog, MIRROR_OBJECT_KEY, OBJECT_KEY,
        };

        let mut decoded_catalog = None;
        let mut saw_catalog = false;
        for key in [OBJECT_KEY, MIRROR_OBJECT_KEY] {
            if let Some(bytes) = Self::read_offline_object(store, key)? {
                saw_catalog = true;
                match WalPublicationCatalog::decode(&bytes) {
                    Ok(catalog) => {
                        decoded_catalog = Some(catalog);
                        break;
                    }
                    // Recovery can repair malformed bytes from a mirror, but
                    // another catalog version may name a newer durable history.
                    Err(CatalogDecodeError::Invalid(_)) => {}
                    Err(error @ CatalogDecodeError::Incompatible(_)) => {
                        return Err(crate::runtime::hybrid_persistence::catalog_decode_error(
                            &error,
                        ));
                    }
                }
            }
        }
        let catalog = decoded_catalog.ok_or_else(|| {
            let detail = if saw_catalog {
                "simulated cloud WAL catalog copies are invalid"
            } else {
                "simulated cloud WAL publication catalog is missing"
            };
            MidgeError::Corruption(detail.to_string())
        })?;
        // Decoding checked the catalog's chain; each object must be the
        // segment its entry names, at its place in that chain.
        for entry in catalog.entries() {
            let key = entry.object_key();
            let bytes = Self::read_offline_object(store, &key)?.ok_or_else(|| {
                MidgeError::RecoveryFailed(format!("simulated cloud WAL object '{key}' is missing"))
            })?;
            entry
                .validate_bytes(&bytes)
                .map_err(MidgeError::Corruption)?;
        }
        Ok(())
    }

    fn validate_online_request(memory_mode: bool, timeout: Duration) -> MidgeResult<()> {
        if memory_mode {
            return Err(MidgeError::NotSupported(
                "storage verification is not supported in memory mode".to_string(),
            ));
        }
        if timeout.is_zero() {
            return Err(MidgeError::Timeout(
                "online storage verification deadline is zero".to_string(),
            ));
        }
        Ok(())
    }
}

fn verify_manifest_sst(
    fs: &Arc<dyn Fs>,
    file_meta: &cntryl_midge_durability::metadata::FileMeta,
    deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
) -> MidgeResult<(u64, u64)> {
    ensure_verification_deadline(deadline)?;
    let name = cntryl_midge_core::cloud_layout::PersistedSstName::parse(&file_meta.name)?;
    let relative = name.join_under(Path::new("sst"));
    let path = relative.to_str().ok_or_else(|| {
        MidgeError::Corruption("persisted SST path is not valid UTF-8".to_string())
    })?;
    let fs_path = FsPath::new(path);
    // The content checksum and block decoder must observe the same immutable
    // object version even when they open separate range handles.
    let pinned = fs
        .immutable_read_view(&fs_path)
        .map_err(FsError::into_midge)?
        .unwrap_or_else(|| Arc::clone(fs));
    let fs = &pinned;
    let actual_len = fs.metadata(&fs_path).map_err(FsError::into_midge)?.len;
    let file = fs
        .open(
            &fs_path,
            OpenOptions {
                mode: OpenMode::ReadOnly,
                create: false,
                create_new: false,
                truncate: false,
            },
        )
        .map_err(FsError::into_midge)?;
    // `midge verify` states a verdict about the database rather than deciding
    // whether to keep going, so every proof the manifest can carry is required.
    cntryl_midge_table::sst::identity::SstIdentity::of_file(file.as_ref(), actual_len, deadline)?
        .verify_against(
            file_meta.expected_sst(),
            None,
            cntryl_midge_table::sst::identity::ProofPolicy::Required,
        )
        .map_err(|mismatch| MidgeError::Corruption(mismatch.to_string()))?;

    let reader = cntryl_midge_table::sst::fs::SstFileIo::open(path, Arc::clone(fs))
        .map_err(|error| sst_verification_error(error, "open", name.as_str()))?;
    let verification = if deadline.is_some() {
        reader.verify_all_blocks_until(deadline)
    } else {
        reader.verify_all_blocks()
    };
    let stats = verification
        .map_err(|error| sst_verification_error(error, "verify every block in", name.as_str()))?;
    let mut expected = file_meta.expected_sst();
    if !file_meta.key_bounds_complete {
        // Older manifests may carry advisory bounds that reads do not trust.
        expected.smallest_key = None;
        expected.largest_key = None;
    }
    cntryl_midge_table::sst::identity::verify_summary_against(
        &stats.summary,
        expected,
        cntryl_midge_table::sst::identity::ProofPolicy::Required,
    )
    .map_err(|mismatch| MidgeError::Corruption(mismatch.to_string()))?;
    Ok((stats.size_bytes, stats.data_blocks))
}

fn sst_verification_error(error: MidgeError, operation: &str, name: &str) -> MidgeError {
    match error {
        MidgeError::Corruption(reason) => {
            MidgeError::Corruption(format!("failed to {operation} SST '{name}': {reason}"))
        }
        other => other,
    }
}

fn ensure_verification_deadline(
    deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
) -> MidgeResult<()> {
    if deadline.is_some_and(cntryl_midge_core::common::OperationDeadline::is_expired) {
        return Err(MidgeError::Timeout(
            "storage verification deadline expired".into(),
        ));
    }
    Ok(())
}

fn verification_stage_error(context: &str, error: MidgeError) -> MidgeError {
    match error {
        error @ (MidgeError::Io(_)
        | MidgeError::NotFound
        | MidgeError::InvalidPath
        | MidgeError::Corruption(_)
        | MidgeError::CompatibilityError(_)
        | MidgeError::Timeout(_)) => error,
        other => MidgeError::RecoveryFailed(format!("{context}: {other}")),
    }
}

pub(super) fn verify_storage_path(
    db_path: &Path,
    runtime_health: Option<EngineHealth>,
) -> MidgeResult<StorageVerificationReport> {
    let root = super::startup::existing_host_root(db_path)?;
    // Decode one V6 table at a time. Leave space for stored and decoded
    // frames, the active directory path and the restart cursor.
    let memory = ResourceBudget::new(4 * cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE);
    if let Some(cut) = local::inspect(root.as_ref(), &memory)? {
        return Ok(selected_report(&cut, runtime_health));
    }
    let report = verify_storage_root(&root, db_path, runtime_health, None, None)?;
    // A missing WAL replays nothing, as an empty one does (#1340).
    super::startup::lost_wal::verify(&root, db_path)?;
    Ok(report)
}

fn selected_report(
    cut: &local::Inspection,
    runtime_health: Option<EngineHealth>,
) -> StorageVerificationReport {
    StorageVerificationReport {
        manifest_epoch: cut.generation,
        manifest_files_verified: cut.live_tables,
        sst_files_verified: cut.verified_tables,
        bytes_verified: cut.table_bytes.saturating_add(cut.wal_bytes),
        data_blocks_verified: cut.data_pages,
        wal_boundary: cut.wal_boundary,
        wal_recovery_records_replayed: cut.wal_records,
        wal_recovery_bytes_replayed: cut.wal_bytes,
        intent_entries_loaded: cut.pending_intents,
        authoritative: true,
        health: verification_health(runtime_health, cut.pending_intents, cut.orphan_tables),
    }
}

/// Verify the database served by `fs`; `db_path` names it in errors.
fn verify_storage_root(
    fs: &Arc<dyn Fs>,
    db_path: &Path,
    runtime_health: Option<EngineHealth>,
    sst_fs: Option<&Arc<dyn Fs>>,
    deadline: Option<&cntryl_midge_core::common::OperationDeadline>,
) -> MidgeResult<StorageVerificationReport> {
    let format = cntryl_midge_durability::metadata::validate_format_marker(fs.as_ref(), db_path)?;
    let manifest =
        cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy_typed(
            fs,
            RecoveryPolicy::Strict,
        )?;
    let intents =
        cntryl_midge_durability::metadata::intent_persistence::IntentPersistence::load_with_fs_and_policy_typed(fs, RecoveryPolicy::Strict)?;

    let mut sst_bytes_verified = 0u64;
    let mut data_blocks_verified = 0u64;
    for file_meta in &manifest.files {
        let (sst_bytes, data_blocks) =
            verify_manifest_sst(sst_fs.unwrap_or(fs), file_meta, deadline)?;
        sst_bytes_verified = sst_bytes_verified.saturating_add(sst_bytes);
        data_blocks_verified = data_blocks_verified.saturating_add(data_blocks);
    }

    let wal: Arc<dyn cntryl_midge_core::io::ReadFs> =
        cntryl_midge_core::io::subdirectory(Arc::clone(fs), cntryl_midge_durability::wal::WAL_DIR);
    let wal_stats = crate::runtime::wal_history::WalHistory::read(&wal)
        .and_then(|ledger| {
            let segments = ledger.map_or_else(
                cntryl_midge_durability::wal::recovery::ReplaySegments::default,
                |ledger| {
                    cntryl_midge_durability::wal::recovery::ReplaySegments::from_ledger(
                        &ledger,
                        cntryl_midge_durability::wal::segment_key,
                    )
                },
            );
            cntryl_midge_durability::wal::recovery::validate_wal_with_policy(
                fs.as_ref(),
                &segments,
                cntryl_midge_durability::wal::recovery::ReplayPolicy::Strict,
                deadline,
            )
        })
        .map_err(|error| verification_stage_error("WAL verification failed", error))?;
    // FORMAT 10 replays the selected stream through its final edit. The
    // legacy journal is outside this authority even if it is still present.
    let manifest_epoch =
        if format == cntryl_midge_durability::metadata::format::CURRENT_FORMAT_VERSION {
            cntryl_midge_durability::metadata::journal::highest_edit_id_with_fs(fs)
                .map_err(|error| verification_stage_error("manifest epoch failed", error))?
                .max(manifest.edit_checkpoint_id)
        } else {
            manifest.edit_checkpoint_id
        };

    let residue = crate::runtime::storage_residue::StorageResidueAssessment::scan(
        fs.as_ref(),
        &manifest,
        |_| ensure_verification_deadline(deadline),
    )?;
    let health = verification_health(
        runtime_health,
        intents.len(),
        residue.unaccounted_sst_count(&manifest),
    );

    Ok(StorageVerificationReport {
        manifest_epoch,
        manifest_files_verified: manifest.files.len(),
        sst_files_verified: manifest.files.len(),
        bytes_verified: sst_bytes_verified.saturating_add(wal_stats.bytes),
        data_blocks_verified,
        wal_boundary: wal_stats.max_sequence,
        wal_recovery_records_replayed: wal_stats.record_count,
        wal_recovery_bytes_replayed: wal_stats.bytes,
        intent_entries_loaded: intents.len(),
        authoritative: true,
        health,
    })
}

fn verification_health(
    runtime_health: Option<EngineHealth>,
    pending_intents: usize,
    orphan_ssts: usize,
) -> EngineHealth {
    match runtime_health {
        Some(EngineHealth::Healthy) | None => {
            crate::runtime::storage_residue::classify_engine_health(
                crate::runtime::storage_residue::HealthInputs {
                    opened_in_salvage_mode: false,
                    write_stalled: false,
                    persistence_anomaly_detected: false,
                    pending_intents,
                    orphan_ssts,
                },
            )
        }
        Some(other) => other,
    }
}

pub(crate) enum CapturedSelection {
    Local(Box<LocalSelection>, ResourceBudget),
    Cloud(Box<CloudBackupCut>),
    Inspection(Box<CloudInspection>),
}

fn await_cloud_capture<T>(
    capture: &crossbeam::channel::Receiver<MidgeResult<T>>,
    remaining: Duration,
) -> MidgeResult<T> {
    capture
        .recv_timeout(remaining)
        .map_err(|error| match error {
            crossbeam::channel::RecvTimeoutError::Timeout => {
                MidgeError::Timeout("cloud capture expired".into())
            }
            crossbeam::channel::RecvTimeoutError::Disconnected => {
                MidgeError::Fenced("cloud control owner stopped".into())
            }
        })?
}

pub(crate) struct VerificationBarrierGuard {
    runtime_handle: crate::runtime::RuntimeHandle,
    token: u64,
    health: EngineHealth,
    sequence: u64,
    selected: Option<CapturedSelection>,
    released: bool,
}

impl VerificationBarrierGuard {
    fn pending(runtime_handle: &crate::runtime::RuntimeHandle, token: u64) -> Self {
        Self {
            runtime_handle: runtime_handle.clone(),
            token,
            health: EngineHealth::Healthy,
            sequence: 0,
            selected: None,
            released: false,
        }
    }

    fn disarm(&mut self) {
        self.released = true;
    }

    pub(super) fn health(&self) -> EngineHealth {
        self.health
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    pub(crate) fn take_backup(&mut self) -> Option<CapturedSelection> {
        self.selected.take()
    }

    fn acquire(
        runtime_handle: &crate::runtime::RuntimeHandle,
        timeout: Duration,
    ) -> MidgeResult<Self> {
        Self::acquire_with_message(runtime_handle, timeout, |request_id| {
            crate::runtime::RuntimeMsg::BeginStorageVerification { request_id }
        })
    }

    pub(crate) fn acquire_for_backup(
        runtime_handle: &crate::runtime::RuntimeHandle,
        timeout: Duration,
    ) -> MidgeResult<Self> {
        Self::acquire_with_message(runtime_handle, timeout, |request_id| {
            crate::runtime::RuntimeMsg::BeginBackupCapture { request_id }
        })
    }

    fn acquire_with_message(
        runtime_handle: &crate::runtime::RuntimeHandle,
        timeout: Duration,
        message: impl Fn(u64) -> crate::runtime::RuntimeMsg,
    ) -> MidgeResult<Self> {
        let started = Instant::now();
        loop {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(MidgeError::Timeout(
                    "storage verification barrier was not acquired before deadline".to_string(),
                ));
            }

            let request_id = crate::runtime::next_request_id()?;
            let mut pending_barrier = Self::pending(runtime_handle, request_id);
            let response =
                match runtime_handle.send_and_wait_timeout(message(request_id), remaining) {
                    Ok(response) => response,
                    Err(error) => {
                        pending_barrier.disarm();
                        return Err(error);
                    }
                };
            match response {
                Some(crate::runtime::RuntimeResponse::CloudInspectionBarrier {
                    request_id: token,
                    health,
                    capture,
                }) => {
                    debug_assert_eq!(token, request_id);
                    let cut =
                        await_cloud_capture(&capture, timeout.saturating_sub(started.elapsed()))?;
                    pending_barrier.health = health;
                    pending_barrier.selected = Some(CapturedSelection::Inspection(Box::new(cut)));
                    return Ok(pending_barrier);
                }
                Some(crate::runtime::RuntimeResponse::CloudBackupBarrier {
                    request_id: token,
                    capture,
                }) => {
                    debug_assert_eq!(token, request_id);
                    // Only the owner can bind the applied frontier to its
                    // confirmed control revision. Drop releases on failure.
                    let cut =
                        await_cloud_capture(&capture, timeout.saturating_sub(started.elapsed()))?;
                    pending_barrier.sequence = cut.through();
                    pending_barrier.selected = Some(CapturedSelection::Cloud(Box::new(cut)));
                    return Ok(pending_barrier);
                }
                Some(crate::runtime::RuntimeResponse::LocalStorageBarrier {
                    request_id: token,
                    health,
                    sequence,
                    capture,
                }) => {
                    debug_assert_eq!(token, request_id);
                    pending_barrier.token = token;
                    // Keep the worker read within the original request budget.
                    // A failure drops this guard and releases the active barrier.
                    let selected = capture.selected(timeout.saturating_sub(started.elapsed()))?;
                    pending_barrier.health = health;
                    pending_barrier.sequence = sequence;
                    pending_barrier.selected =
                        Some(CapturedSelection::Local(Box::new(selected), capture.memory));
                    return Ok(pending_barrier);
                }
                Some(crate::runtime::RuntimeResponse::StorageVerificationBarrier {
                    token,
                    health,
                    sequence,
                    ..
                }) => {
                    debug_assert_eq!(token, request_id);
                    pending_barrier.token = token;
                    pending_barrier.health = health;
                    pending_barrier.sequence = sequence;
                    return Ok(pending_barrier);
                }
                Some(crate::runtime::RuntimeResponse::Error {
                    error: MidgeError::Busy(_),
                    ..
                }) => {
                    pending_barrier.disarm();
                    std::thread::sleep(remaining.min(Duration::from_millis(1)));
                }
                Some(crate::runtime::RuntimeResponse::Error { error, .. }) => {
                    pending_barrier.disarm();
                    return Err(error);
                }
                Some(other) => {
                    return Err(MidgeError::Internal(format!(
                        "unexpected verification barrier response: {other:?}"
                    )));
                }
                None => {
                    return Err(MidgeError::Timeout(
                        "storage verification barrier request timed out".to_string(),
                    ));
                }
            }
        }
    }

    pub(crate) fn release(&mut self) -> MidgeResult<()> {
        if self.released {
            return Ok(());
        }
        self.runtime_handle
            .release_storage_verification_barrier(self.token)?;
        self.released = true;
        Ok(())
    }
}

impl Drop for VerificationBarrierGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let runtime_handle = self.runtime_handle.clone();
        let token = self.token;
        let spawn_result = std::thread::Builder::new()
            .name("midge-verification-barrier-reaper".to_string())
            .spawn(move || release_abandoned_barrier(&runtime_handle, token));
        if let Err(error) = spawn_result {
            tracing::error!(%error, token, "failed to spawn verification barrier reaper");
            // Nobody else ends this barrier, so this thread has to try.
            if let Err(error) = self
                .runtime_handle
                .release_storage_verification_barrier(token)
            {
                tracing::warn!(%error, token, "could not release an abandoned verification barrier");
            }
        }
    }
}

/// End a barrier whose owner no longer waits for the result.
///
/// Commits fail with `Busy` until it ends, so a runtime that is too busy to
/// take the request is asked again for as long as it runs.
fn release_abandoned_barrier(runtime_handle: &crate::runtime::RuntimeHandle, token: u64) {
    loop {
        match runtime_handle.release_storage_verification_barrier(token) {
            // An unknown token holds no barrier: the runtime dropped the begin
            // request, or an earlier end request was slow to be answered.
            Ok(()) | Err(MidgeError::InvalidArgument(_)) => return,
            Err(error @ MidgeError::Timeout(_)) => {
                tracing::warn!(%error, token, "still releasing an abandoned verification barrier");
            }
            Err(error) => {
                tracing::warn!(%error, token, "verification barrier reaper could not release token");
                return;
            }
        }
    }
}

pub(super) fn verify_storage_online(
    runtime_handle: &crate::runtime::RuntimeHandle,
    root: Arc<dyn Fs>,
    db_path: std::path::PathBuf,
    cloud_mode: bool,
    timeout: Duration,
) -> MidgeResult<StorageVerificationReport> {
    let started = Instant::now();
    let sst_fs = runtime_handle.sst_read_fs.clone();
    let mut barrier = VerificationBarrierGuard::acquire(runtime_handle, timeout)?;
    let runtime_health = barrier.health;
    let remaining = timeout.saturating_sub(started.elapsed());
    if remaining.is_zero() {
        // Dropping schedules Closing-safe cleanup without extending the caller's deadline.
        return Err(MidgeError::Timeout(
            "storage verification deadline elapsed after barrier acquisition".to_string(),
        ));
    }

    let (result_tx, result_rx) = crossbeam::channel::bounded(1);
    let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(remaining);
    let worker = std::thread::Builder::new()
        .name("midge-storage-verification".to_string())
        .spawn(move || {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::verification::after_barrier_acquired"
            );
            let mut result = match &barrier.selected {
                Some(CapturedSelection::Inspection(inspection)) if cloud_mode => inspection
                    .inspect(&root, deadline)
                    .map(|cut| selected_report(&cut, Some(runtime_health))),
                Some(CapturedSelection::Inspection(_)) => {
                    Err(MidgeError::Fenced("foreign cloud verification cut".into()))
                }
                Some(CapturedSelection::Cloud(_)) => Err(MidgeError::Fenced(
                    "cloud backup cut cannot verify local storage".into(),
                )),
                Some(CapturedSelection::Local(selection, _))
                    if cloud_mode || !selection.belongs_to(&root) =>
                {
                    Err(MidgeError::Fenced("foreign local verification cut".into()))
                }
                Some(CapturedSelection::Local(selection, memory)) => selection
                    .inspect(memory, deadline)
                    .map(|cut| selected_report(&cut, Some(runtime_health))),
                None => verify_storage_root(
                    &root,
                    &db_path,
                    Some(runtime_health),
                    sst_fs.as_ref(),
                    Some(&deadline),
                ),
            };
            if let Ok(report) = &mut result {
                if cloud_mode {
                    report.authoritative = false;
                }
            }
            let release_result = barrier.release();
            if result.is_ok() {
                if let Err(error) = release_result {
                    result = Err(error);
                }
            }
            let _ = result_tx.send(result);
        })
        .map_err(MidgeError::Io)?;
    drop(worker);

    match result_rx.recv_timeout(remaining) {
        Ok(result) => result,
        Err(crossbeam::channel::RecvTimeoutError::Timeout) => Err(MidgeError::Timeout(
            "online storage verification exceeded its deadline".to_string(),
        )),
        Err(crossbeam::channel::RecvTimeoutError::Disconnected) => Err(MidgeError::Internal(
            "storage verification worker terminated without a result".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::StorageVerifier;
    use bytes::Bytes;
    use cntryl_midge_core::io::{Durability, File, FsError, FsResult};
    use cntryl_midge_core::types::EntryType;
    use cntryl_midge_durability::metadata::{FileMeta, Manifest, ManifestPersistence};
    use cntryl_midge_table::sst::{FsSstFactoryIo, SstFactory};
    use std::sync::{Arc, Mutex};

    /// Write segments `segments`, in order, and a catalog that chains each
    /// onto the one before whatever its object's header links, as both
    /// catalog copies of the simulated cloud `store`.
    fn write_catalog_listing(store: &std::path::Path, segments: &[(u64, Vec<u8>)]) {
        let mut catalog =
            cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::empty(7).unwrap();
        for (segment_id, bytes) in segments {
            let link = cntryl_midge_durability::wal::format::segment::footer_link(bytes)
                .unwrap()
                .expect("a sealed segment");
            assert_eq!(link.id, *segment_id);
            let entry = cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::describing(
                &cntryl_midge_durability::wal::cloud_segment::SegmentValidation {
                    writer_epoch: 7,
                    prev: catalog.head(),
                    facts: cntryl_midge_durability::wal::format::segment::sealed_footer(bytes)
                        .unwrap()
                        .unwrap()
                        .sealed_facts(),
                },
                bytes,
            );
            let path = store.join(entry.object_key());
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
            catalog.append_run(7, &[entry]).unwrap();
        }
        let encoded = catalog.encode().unwrap();
        for key in [
            cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY,
            cntryl_midge_durability::wal::cloud_catalog::MIRROR_OBJECT_KEY,
        ] {
            let path = store.join(key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, &encoded).unwrap();
        }
    }

    #[test]
    fn should_fail_simulated_cloud_verification_when_cataloged_segments_do_not_chain() {
        // Arrange: the catalog lists segments 1 and 2, but segment 2's header
        // links another segment 1.
        let directory = tempfile::tempdir().unwrap();
        let put = |seq| {
            cntryl_midge_durability::wal::WalRecord::new(
                cntryl_midge_durability::wal::WalOpKind::Put,
                Bytes::from_static(b"key"),
                Some(Bytes::from_static(b"value")),
                seq,
            )
        };
        let (first, _) = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
            1,
            7,
            cntryl_midge_durability::wal::format::ChainLink::GENESIS,
        )
        .record(&put(1))
        .seal();
        let stranger = cntryl_midge_durability::wal::format::ChainLink {
            id: 1,
            last_seq: 1,
            digest: [0x5a; 16],
        };
        let (second, _) =
            cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(2, 7, stranger)
                .record(&put(2))
                .seal();
        write_catalog_listing(directory.path(), &[(1, first), (2, second)]);
        let store: Arc<dyn cntryl_midge_storage::StorageBackend> =
            Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(directory.path()).unwrap());

        // Act
        let result = StorageVerifier::verify_simulated_cloud_wal_catalog(&store);

        // Assert
        assert!(
            matches!(
                result,
                Err(cntryl_midge_core::common::MidgeError::Corruption(_))
            ),
            "{result:?}"
        );
    }

    #[test]
    fn should_release_an_abandoned_barrier_when_the_request_queue_was_full_at_first() {
        // Arrange: nothing takes requests, and each attempt has 5 ms.
        let (_runtime, mut handle) =
            crate::runtime::Runtime::new_with_response_timeout(std::time::Duration::from_millis(5));
        let (requests, queue) = crossbeam::channel::bounded(1);
        handle.msg_tx = requests;
        handle
            .send(crate::runtime::RuntimeMsg::RetryGc)
            .expect("fill the queue");

        // Act
        drop(super::VerificationBarrierGuard::pending(&handle, 41));
        std::thread::sleep(std::time::Duration::from_millis(50));
        let first = queue.recv_timeout(std::time::Duration::from_secs(10));
        let second = queue.recv_timeout(std::time::Duration::from_secs(10));

        // Assert
        assert!(matches!(first, Ok(crate::runtime::RuntimeMsg::RetryGc)));
        assert!(
            matches!(
                second,
                Ok(crate::runtime::RuntimeMsg::EndStorageVerification { token: 41, .. })
            ),
            "{second:?}"
        );
    }

    #[test]
    fn should_reject_memory_mode_without_constructing_engine() {
        // Arrange
        let timeout = std::time::Duration::from_secs(1);

        // Act
        let result = StorageVerifier::validate_online_request(true, timeout);

        // Assert
        assert!(matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::NotSupported(_))
        ));
    }

    struct RecordingFile {
        bytes: Vec<u8>,
        read_lengths: Mutex<Vec<u64>>,
    }

    impl RecordingFile {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes,
                read_lengths: Mutex::new(Vec::new()),
            }
        }
    }

    impl cntryl_midge_core::io::ReadFile for RecordingFile {
        fn read_at(&self, offset: u64, len: u64) -> FsResult<Bytes> {
            self.read_lengths
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(len);
            let start = usize::try_from(offset)
                .map_err(|_| FsError::Io("test offset overflow".to_string()))?;
            let length = usize::try_from(len)
                .map_err(|_| FsError::Io("test length overflow".to_string()))?;
            let end = start
                .checked_add(length)
                .filter(|end| *end <= self.bytes.len())
                .ok_or_else(|| FsError::Io("test read out of bounds".to_string()))?;
            Ok(Bytes::copy_from_slice(&self.bytes[start..end]))
        }

        fn len(&self) -> FsResult<u64> {
            Ok(u64::try_from(self.bytes.len()).unwrap_or(u64::MAX))
        }
    }

    impl File for RecordingFile {
        fn write_at(&mut self, _offset: u64, _data: Bytes) -> FsResult<()> {
            unreachable!("verification test file is read-only")
        }

        fn append(&mut self, _data: Bytes) -> FsResult<u64> {
            unreachable!("verification test file is read-only")
        }

        fn sync(&mut self, _durability: Durability) -> FsResult<()> {
            unreachable!("verification test file is read-only")
        }
    }

    struct VerificationFixture {
        _temp_dir: tempfile::TempDir,
        db_path: std::path::PathBuf,
        sst_path: std::path::PathBuf,
    }

    fn create_verification_fixture() -> VerificationFixture {
        create_verification_fixture_with_compression(
            cntryl_midge_core::codec::CompressionPolicy::default(),
        )
    }

    fn create_verification_fixture_with_compression(
        compression: cntryl_midge_core::codec::CompressionPolicy,
    ) -> VerificationFixture {
        let temp_dir = tempfile::tempdir().expect("create verification directory");
        let db_path = temp_dir.path().to_path_buf();
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(
            &cntryl_midge_core::io::real::test_root(&db_path),
            &db_path,
        )
        .expect("create format marker");
        std::fs::create_dir_all(db_path.join("sst")).expect("create SST directory");

        let factory = FsSstFactoryIo::new(Arc::new(cntryl_midge_core::io::MockFs::new()), 96)
            .with_compression_policy(compression);
        let mut writer = factory.create().expect("create SST writer");
        for index in 0..32_u64 {
            let key = format!("key-{index:04}");
            let value = vec![u8::try_from(index).expect("test byte"); 48];
            writer
                .add_with_meta(
                    key.as_bytes(),
                    Some(&value),
                    index + 1,
                    EntryType::Put,
                    None,
                )
                .expect("append SST entry");
        }
        let bytes = writer.finish_bytes().expect("finish SST bytes");
        let sst_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
        let sst_path = db_path.join("sst").join(&sst_name);
        std::fs::write(&sst_path, &bytes).expect("write SST fixture");

        let mut manifest = Manifest::default();
        manifest.edit_checkpoint_id = 7;
        manifest.files = vec![FileMeta {
            name: sst_name,
            level: 0,
            size_bytes: u64::try_from(bytes.len()).expect("fixture size fits in u64"),
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id: 0,
            sst_seq: 1,
            ..FileMeta::default()
        }];
        ManifestPersistence::save(&db_path, &manifest).expect("save manifest fixture");
        crate::engine::startup::lost_wal::create_empty_wal_for_test(
            &cntryl_midge_core::io::real::test_root(&db_path),
        );

        VerificationFixture {
            _temp_dir: temp_dir,
            db_path,
            sst_path,
        }
    }

    fn rewrite_manifest_crc(db_path: &std::path::Path, crc: u32) {
        let mut manifest = ManifestPersistence::load(db_path).expect("load manifest fixture");
        manifest.files[0].content_crc32c = Some(crc);
        ManifestPersistence::save(db_path, &manifest).expect("rewrite manifest fixture");
    }

    #[test]
    fn should_bound_read_memory_when_manifest_crc_is_computed() {
        // Arrange
        let bytes = vec![0xa5; 2 * 1024 * 1024 + 123];
        let file = RecordingFile::new(bytes.clone());

        // Act
        let identity = cntryl_midge_table::sst::identity::SstIdentity::of_file(
            &file,
            u64::try_from(bytes.len()).expect("test length fits u64"),
            None,
        )
        .expect("checksum recording file");

        // Assert
        assert_eq!(identity.crc32c, crc32c::crc32c(&bytes));
        let read_lengths = file
            .read_lengths
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(read_lengths.as_slice(), &[1024 * 1024, 1024 * 1024, 123]);
    }

    #[test]
    fn should_stop_wal_verification_when_deadline_has_expired() {
        // Arrange: no SSTs, so only the WAL scan can observe the deadline.
        let temp_dir = tempfile::tempdir().expect("create verification directory");
        let db_path = temp_dir.path().to_path_buf();
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(
            &cntryl_midge_core::io::real::test_root(&db_path),
            &db_path,
        )
        .expect("create format marker");
        ManifestPersistence::save(&db_path, &Manifest::default()).expect("save empty manifest");
        std::fs::create_dir_all(db_path.join("wal")).expect("create WAL directory");
        let mut wal = Vec::new();
        for sequence in 1..=64_u64 {
            let record = cntryl_midge_durability::wal::WalRecord::new(
                cntryl_midge_durability::wal::WalOpKind::Put,
                bytes::Bytes::from(format!("key-{sequence}")),
                Some(bytes::Bytes::from_static(b"value")),
                sequence,
            );
            let payload =
                cntryl_midge_durability::wal::encoding::encode(&record).expect("encode WAL record");
            cntryl_midge_durability::wal::frame::append_frame(&mut wal, &payload)
                .expect("frame WAL record");
        }
        std::fs::write(
            db_path
                .join("wal")
                .join(cntryl_midge_durability::wal::segment_file_name(1)),
            wal,
        )
        .expect("write WAL");
        crate::runtime::wal_history::fixture::record_at(&db_path, &[], 1)
            .expect("record WAL history");
        let expired =
            cntryl_midge_core::common::OperationDeadline::from_budget(std::time::Duration::ZERO);

        // Act
        let root = super::super::startup::existing_host_root(&db_path).expect("host root");
        let result = super::verify_storage_root(&root, &db_path, None, None, Some(&expired));

        // Assert
        assert!(
            matches!(
                result,
                Err(cntryl_midge_core::common::MidgeError::Timeout(_))
            ),
            "WAL verification must honor the caller deadline: {result:?}"
        );
    }

    #[test]
    fn should_report_authoritative_block_counts_when_every_sst_is_verified() {
        // Arrange
        let fixture = create_verification_fixture();

        // Act
        let report =
            StorageVerifier::verify_path(&fixture.db_path).expect("verify complete fixture");

        // Assert
        assert_eq!(report.manifest_epoch, 7);
        assert_eq!(report.manifest_files_verified, 1);
        assert_eq!(report.sst_files_verified, 1);
        assert!(report.bytes_verified > 0);
        assert!(report.data_blocks_verified > 0);
        assert_eq!(report.wal_boundary, None);
        assert!(report.authoritative);
    }

    #[test]
    fn should_verify_remote_sst_when_authoritative_file_is_absent_from_local_cache() {
        // Arrange
        let fixture = create_verification_fixture();
        let remote = tempfile::tempdir().expect("remote store");
        std::fs::create_dir_all(remote.path().join("sst")).expect("remote SST directory");
        std::fs::rename(
            &fixture.sst_path,
            remote
                .path()
                .join("sst")
                .join(fixture.sst_path.file_name().unwrap()),
        )
        .expect("move SST into cloud");
        let local: Arc<dyn cntryl_midge_core::io::Fs> =
            Arc::new(cntryl_midge_core::io::RealFs::open_existing(&fixture.db_path).unwrap());
        let fs: Arc<dyn cntryl_midge_core::io::Fs> =
            Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
                local,
                Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(remote.path()).unwrap()),
                std::time::Duration::from_secs(5),
            ));
        // Act
        let root = super::super::startup::existing_host_root(&fixture.db_path).expect("host root");
        let report = super::verify_storage_root(&root, &fixture.db_path, None, Some(&fs), None)
            .expect("verify cloud SST");
        // Assert
        assert_eq!(report.sst_files_verified, 1);
        assert!(report.data_blocks_verified > 0);
        assert!(!fixture.sst_path.exists());
    }

    #[test]
    fn should_reject_corrupt_data_block_when_manifest_crc_matches_corrupt_bytes() {
        // Arrange
        let fixture = create_verification_fixture_with_compression(
            cntryl_midge_core::codec::CompressionPolicy::None,
        );
        let mut bytes = std::fs::read(&fixture.sst_path).expect("read SST fixture");
        bytes[8] ^= 0x5a;
        std::fs::write(&fixture.sst_path, &bytes).expect("corrupt SST data block");
        rewrite_manifest_crc(&fixture.db_path, crc32c::crc32c(&bytes));

        // Act
        let error = StorageVerifier::verify_path(&fixture.db_path)
            .expect_err("block checksum corruption must fail verification");

        // Assert
        assert!(
            error.to_string().to_ascii_lowercase().contains("checksum")
                || error.to_string().to_ascii_lowercase().contains("crc"),
            "expected block checksum failure, got: {error}"
        );
    }

    #[test]
    fn should_reject_sst_length_when_manifest_size_differs() {
        // Arrange
        let fixture = create_verification_fixture();
        let mut manifest = ManifestPersistence::load(&fixture.db_path).expect("load manifest");
        manifest.files[0].size_bytes = manifest.files[0].size_bytes.saturating_add(1);
        ManifestPersistence::save(&fixture.db_path, &manifest).expect("save wrong size");

        // Act
        let error = StorageVerifier::verify_path(&fixture.db_path)
            .expect_err("manifest size mismatch must fail verification");

        // Assert
        assert!(error.to_string().contains("size"));
    }

    #[test]
    fn should_reject_sst_content_when_manifest_crc_differs() {
        // Arrange
        let fixture = create_verification_fixture();
        let manifest = ManifestPersistence::load(&fixture.db_path).expect("load manifest");
        let wrong_crc = manifest.files[0]
            .content_crc32c
            .expect("fixture has content CRC")
            .wrapping_add(1);
        rewrite_manifest_crc(&fixture.db_path, wrong_crc);

        // Act
        let error = StorageVerifier::verify_path(&fixture.db_path)
            .expect_err("manifest CRC mismatch must fail verification");

        // Assert
        assert!(error.to_string().to_ascii_lowercase().contains("crc"));
    }
}
