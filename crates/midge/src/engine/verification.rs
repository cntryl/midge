use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::Fs;
use cntryl_midge_core::types::{EngineHealth, StorageVerificationReport};
use cntryl_midge_durability::selection::local::{self, LocalSelection};
use cntryl_midge_durability::selection::remote::{CloudBackupCut, CloudInspection};
use std::sync::Arc;
use std::time::{Duration, Instant};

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

    /// Verify a local FORMAT 12 selection without opening an engine runtime.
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
        let path = path.into();
        let root = super::startup::existing_host_root(&path)?;
        // Decode one V12 table at a time, allowing stored and decoded frames,
        // the active directory path and the restart cursor.
        let memory = ResourceBudget::new(4 * cntryl_midge_core::codec::MAX_DECOMPRESSED_BLOCK_SIZE);
        let cut = local::inspect(root.as_ref(), &memory)?.ok_or_else(|| {
            MidgeError::CompatibilityError(format!(
                "expected a local FORMAT 12 selection at '{}'",
                path.display()
            ))
        })?;
        Ok(selected_report(&cut, None))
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

fn verification_health(
    runtime_health: Option<EngineHealth>,
    pending_intents: usize,
    orphan_ssts: usize,
) -> EngineHealth {
    match runtime_health {
        Some(EngineHealth::Healthy) | None => {
            crate::runtime::storage_residue::classify_engine_health(
                crate::runtime::storage_residue::HealthInputs {
                    write_stalled: false,
                    persistence_anomaly_detected: pending_intents > 0,
                    orphan_ssts,
                },
            )
        }
        Some(other) => other,
    }
}

pub(crate) enum CapturedSelection {
    Local(Box<LocalSelection>, Box<crate::runtime::LocalCapture>),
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
                        Some(CapturedSelection::Local(Box::new(selected), capture));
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

// A buffered suffix can become durable once while the barrier defers new
// writes. Reacquire from the owning journal and verify the complete successor
// under the original deadline. Offline inspection and backup stay exact.
fn inspect_local(
    selected: &LocalSelection,
    capture: &crate::runtime::LocalCapture,
    deadline: cntryl_midge_core::common::OperationDeadline,
) -> MidgeResult<local::Inspection> {
    let error = match selected.inspect(&capture.memory, deadline) {
        Err(error @ MidgeError::Fenced(_)) => error,
        other => return other,
    };
    let next = capture.selected(deadline.remaining())?;
    let before = selected.root();
    let after = next.root();
    if !before
        .active
        .zip(after.active)
        .is_some_and(|(old, new)| old.segment == new.segment && old.end < new.end)
    {
        return Err(error);
    }
    after.validate_after(before)?;
    let mut expected = before.clone();
    expected.active = after.active;
    expected.generation = after.generation;
    expected.predecessor = after.predecessor;
    expected.publication = after.publication;
    if after != &expected {
        return Err(error);
    }
    next.inspect(&capture.memory, deadline)
}

pub(super) fn verify_storage_online(
    runtime_handle: &crate::runtime::RuntimeHandle,
    root: Arc<dyn Fs>,
    db_path: std::path::PathBuf,
    cloud_mode: bool,
    timeout: Duration,
) -> MidgeResult<StorageVerificationReport> {
    let started = Instant::now();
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
                Some(CapturedSelection::Local(selection, capture)) => {
                    inspect_local(selection, capture, deadline)
                        .map(|cut| selected_report(&cut, Some(runtime_health)))
                }
                None => Err(MidgeError::Fenced(format!(
                    "verification requires a selected FORMAT 12 cut for '{}'",
                    db_path.display()
                ))),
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

    #[test]
    fn should_release_an_abandoned_barrier_when_the_request_queue_was_full_at_first() {
        // Arrange: nothing takes requests, and each attempt has 5 ms.
        let (_runtime, mut handle) =
            crate::runtime::Runtime::new_with_response_timeout(std::time::Duration::from_millis(5));
        let (requests, queue) = crossbeam::channel::bounded(1);
        handle.msg_tx = requests;
        handle
            .send(crate::runtime::RuntimeMsg::Shutdown)
            .expect("fill the queue");

        // Act
        drop(super::VerificationBarrierGuard::pending(&handle, 41));
        std::thread::sleep(std::time::Duration::from_millis(50));
        let first = queue.recv_timeout(std::time::Duration::from_secs(10));
        let second = queue.recv_timeout(std::time::Duration::from_secs(10));

        // Assert
        assert!(matches!(first, Ok(crate::runtime::RuntimeMsg::Shutdown)));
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

    #[test]
    fn should_refuse_changed_selected_table_length_or_contents_without_repair(
    ) -> super::MidgeResult<()> {
        for truncate in [false, true] {
            // Arrange
            let directory = tempfile::tempdir()?;
            let engine = crate::Engine::open(crate::OpenOptions::local(directory.path()).build()?)?;
            let family = engine.get_column_family("default").unwrap();
            let mut tx = engine.begin_tx(family.id(), crate::TransactionMode::ReadWrite)?;
            tx.put(b"k".to_vec(), b"v".to_vec(), None)?;
            tx.commit(crate::WriteOptions::strict())?;
            engine.flush_cf(&family)?;
            let verified = StorageVerifier::verify_path(directory.path())?;
            assert!(verified.authoritative && verified.data_blocks_verified > 0);
            let table = std::fs::read_dir(directory.path())?
                .map(|entry| entry.unwrap().path())
                .find(|path| path.extension().is_some_and(|ext| ext == "sst"))
                .expect("selected table");
            let mut bytes = std::fs::read(&table)?;
            if truncate {
                bytes.pop();
            } else {
                bytes[0] ^= 1;
            }
            std::fs::write(&table, &bytes)?;

            // Act
            let online = engine
                .storage_verifier()
                .verify_storage(std::time::Duration::from_secs(10));
            let offline = StorageVerifier::verify_path(directory.path());

            // Assert
            for result in [online, offline] {
                assert!(
                    matches!(result, Err(super::MidgeError::Corruption(_))),
                    "{result:?}"
                );
            }
            assert_eq!(std::fs::read(table)?, bytes);
        }
        Ok(())
    }
}
