//! Flush and compaction storage-budget reservations.

use super::{actor, HybridStorage, HybridStorageBudgetSnapshot, StorageEvent};
use crate::hybrid::pressure::StorageAdmissionKind;
use cntryl_midge_core::{MidgeError, MidgeResult};

const FLUSH_HEADROOM_REFUSED: &str =
    "ephemeral local disk cannot preserve flush staging for accepted cloud writes";
const WAL_APPEND_REFUSED: &str = "ephemeral local disk budget cannot admit WAL append";

fn write_capacity_error(result: actor::ReservationResult, operation: &str) -> MidgeError {
    if result == actor::ReservationResult::WaitForCloudUpload {
        MidgeError::WriteStall(format!(
            "{operation}; waiting for WAL, flush or compaction to free local disk space"
        ))
    } else {
        MidgeError::NoSpace(operation.into())
    }
}

/// Shared accounting for the engine's private WAL, staging and spill files.
/// A selected cloud writer owns its uploads independently of disk admission.
#[derive(Clone)]
pub struct LocalStorageBudget {
    budget_actor: std::sync::Arc<parking_lot::Mutex<actor::StorageBudgetActor>>,
}

/// Exclusive staging space held through upload and scratch cleanup.
pub struct FlushStaging {
    budget: LocalStorageBudget,
    token: Option<actor::StorageReservationToken>,
}

impl FlushStaging {
    /// Keep the file charged when cleanup did not confirm its removal.
    pub fn retain(&mut self) {
        if let Some(token) = self.token.take() {
            self.budget.budget_actor.lock().retain_failed_flush(token);
        }
    }
}

impl Drop for FlushStaging {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.budget.budget_actor.lock().abort_flush_for(token);
        }
    }
}

/// One compaction's cumulative local bytes until its scratch is removed.
pub struct CompactionStaging {
    budget: LocalStorageBudget,
    token: Option<actor::StorageReservationToken>,
}

impl CompactionStaging {
    /// Reserve the new total before writing another output.
    pub fn grow(&mut self, total_bytes: u64) -> MidgeResult<()> {
        let token = self.token.ok_or_else(|| {
            MidgeError::Internal("cannot extend retained compaction staging".into())
        })?;
        self.budget
            .grow_compaction_staging(token, total_bytes)
            .map_err(|_| MidgeError::NoSpace("cloud compaction requires disk capacity".into()))
    }

    /// Keep unconfirmed scratch charged even after the worker exits.
    pub fn retain(&mut self) {
        if let Some(token) = self.token.take() {
            self.budget
                .budget_actor
                .lock()
                .retain_failed_compaction(token);
        }
    }
}

impl Drop for CompactionStaging {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            let _ = self.budget.budget_actor.lock().abort_compaction_for(token);
        }
    }
}

impl LocalStorageBudget {
    pub fn reserve_compaction_staging(&self, bytes: u64) -> MidgeResult<CompactionStaging> {
        let token = self
            .compaction_token(bytes)
            .map_err(|_| MidgeError::NoSpace("cloud compaction requires disk capacity".into()))?;
        Ok(CompactionStaging {
            budget: self.clone(),
            token: Some(token),
        })
    }

    fn compaction_token(
        &self,
        bytes: u64,
    ) -> Result<actor::StorageReservationToken, actor::ReservationResult> {
        if bytes == 0 {
            return self
                .budget_actor
                .lock()
                .reserve_compaction_staging_with_token(0);
        }
        self.observe_admission(StorageAdmissionKind::Compaction, bytes, |actor| {
            actor.reserve_compaction_staging_with_token(bytes)
        })
    }

    fn grow_compaction_staging(
        &self,
        token: actor::StorageReservationToken,
        required: u64,
    ) -> Result<(), actor::ReservationResult> {
        self.observe_admission(StorageAdmissionKind::Compaction, required, |actor| {
            actor.grow_compaction_staging(token, required)
        })
    }

    /// Check the queue before the serialized publication gate is available.
    #[must_use]
    pub fn check_flush_capacity(&self, bytes: u64) -> bool {
        self.observe_admission(StorageAdmissionKind::Flush, bytes, |actor| {
            actor.check_flush_capacity(bytes)
        })
        .is_ok()
    }

    pub fn reserve_flush_staging(&self, bytes: u64) -> MidgeResult<FlushStaging> {
        let token = self
            .observe_admission(StorageAdmissionKind::Flush, bytes, |actor| {
                actor.reserve_for_flush_with_token(bytes)
            })
            .map_err(|_| {
                MidgeError::NoSpace("cloud flush staging requires disk capacity".into())
            })?;
        Ok(FlushStaging {
            budget: self.clone(),
            token: Some(token),
        })
    }

    #[must_use]
    pub fn new(max_local_bytes: u64, wal_bytes: u64) -> Self {
        let budget = Self::for_recovery(max_local_bytes, wal_bytes);
        budget.configure_wal_control_headroom();
        budget
    }

    /// Charge existing WAL bytes immediately. Recovery owns the disk until
    /// it enables WAL control headroom before admitting live writes.
    #[must_use]
    pub fn for_recovery(max_local_bytes: u64, wal_bytes: u64) -> Self {
        let policy = crate::hybrid::policy::StorageBudgetPolicy::new(max_local_bytes);
        let mut actor = actor::StorageBudgetActor::new(policy);
        actor.enable_ephemeral_sst_cache(max_local_bytes);
        actor.reconcile_local_disk_usage(0, wal_bytes);
        Self {
            budget_actor: std::sync::Arc::new(parking_lot::Mutex::new(actor)),
        }
    }
}

impl LocalStorageBudget {
    fn observe_admission<T>(
        &self,
        kind: StorageAdmissionKind,
        bytes: u64,
        admit: impl FnOnce(&mut actor::StorageBudgetActor) -> Result<T, actor::ReservationResult>,
    ) -> Result<T, actor::ReservationResult> {
        let mut actor = self.budget_actor.lock();
        let result = admit(&mut actor);
        let free = actor.disk_state().free_bytes(actor.max_local_bytes());
        actor.admission_pressure.observe(
            kind,
            bytes,
            free,
            result
                .as_ref()
                .map_or_else(|error| *error, |_| actor::ReservationResult::Ok),
            std::time::Instant::now(),
        );
        result
    }
}

impl LocalStorageBudget {
    pub fn set_flush_headroom(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::FlushHeadroom, bytes, |actor| {
            actor.set_flush_headroom(bytes)
        })
        .map_err(|_| MidgeError::NoSpace(FLUSH_HEADROOM_REFUSED.into()))
    }

    /// Admit flush staging for a prospective transaction before its WAL append.
    pub fn admit_write_flush_headroom(
        &self,
        bytes: u64,
        reclaimable_wal: impl FnOnce() -> u64,
    ) -> MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::FlushHeadroom, bytes, |actor| {
            actor.admit_write_flush_headroom(bytes, reclaimable_wal)
        })
        .map_err(|error| write_capacity_error(error, FLUSH_HEADROOM_REFUSED))
    }

    /// Reserve a prospective WAL append, classifying a refusal before any IO.
    pub fn admit_write_wal(
        &self,
        bytes: u64,
        reclaimable_wal: impl FnOnce() -> u64,
    ) -> MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::Wal, bytes, |actor| {
            actor.admit_write_wal(bytes, reclaimable_wal)
        })
        .map_err(|error| write_capacity_error(error, WAL_APPEND_REFUSED))
    }

    /// Recheck a pending capacity wait using the current WAL reclamation estimate.
    /// An unavailable estimate leaves reclamation undecided while WAL work is in flight.
    #[must_use]
    pub fn write_capacity_stalled(&self, reclaimable_wal: impl FnOnce() -> Option<u64>) -> bool {
        self.budget_actor
            .lock()
            .write_capacity_stalled(reclaimable_wal)
    }

    pub fn reconcile_startup_scratch_residue(
        &self,
        bytes: u64,
    ) -> cntryl_midge_core::MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::StartupResidue, bytes, |actor| {
            actor.reconcile_startup_scratch_residue(bytes)
        })
        .map_err(|_| {
            cntryl_midge_core::MidgeError::NoSpace(
                "retained startup scratch exceeds ephemeral local disk budget".into(),
            )
        })
    }

    pub fn admit_local_scratch_bytes(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::TransactionSpill, bytes, |actor| {
            actor.admit_local_scratch_bytes(bytes)
        })
        .map_err(|_| {
            cntryl_midge_core::MidgeError::NoSpace(
                "ephemeral local disk budget cannot admit transaction spill".into(),
            )
        })
    }

    pub fn release_local_scratch_bytes(&self, bytes: u64) {
        self.budget_actor.lock().release_local_scratch_bytes(bytes);
    }

    /// A confirmed selection has made these private files eligible for unlink.
    /// Admission can now report a recoverable stall, but cannot spend the bytes.
    pub fn defer_wal_release(&self, bytes: u64) {
        let mut actor = self.budget_actor.lock();
        actor.retiring_wal_bytes = actor.retiring_wal_bytes.saturating_add(bytes);
    }

    /// Only a successful unlink can turn a pending retirement into free space.
    pub fn finish_wal_release(&self, bytes: u64, removed: bool) {
        let mut actor = self.budget_actor.lock();
        actor.retiring_wal_bytes = actor.retiring_wal_bytes.saturating_sub(bytes);
        if removed {
            actor.release_local_wal_bytes(bytes);
        }
    }

    /// Release the part of a WAL write's charge that is no longer on disk.
    /// Ordinary accounting does not emit a backpressure event per write.
    pub fn settle_local_wal_admission(&self, admitted: u64, actual: u64) {
        self.budget_actor
            .lock()
            .release_local_wal_bytes(admitted.saturating_sub(actual));
    }

    /// Reserve room for WAL rotation and journal updates once recovery has
    /// finished flushing the replayed data that is already durable.
    pub fn configure_wal_control_headroom(&self) {
        let mut actor = self.budget_actor.lock();
        let headroom = (actor.max_local_bytes() / 32).clamp(1, 1024 * 1024);
        actor.set_wal_control_headroom(headroom);
    }

    #[must_use]
    pub fn wal_control_headroom(&self) -> u64 {
        self.budget_actor.lock().wal_control_headroom()
    }

    /// Charge segment headers, footers and journal files before writing them.
    pub fn admit_wal_control_bytes(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.budget_actor
            .lock()
            .admit_wal_control_bytes(bytes)
            .map_err(|_| {
                cntryl_midge_core::MidgeError::NoSpace(
                    "ephemeral local disk budget cannot advance WAL history".into(),
                )
            })
    }

    /// Refresh WAL bytes after startup finishes mutating files and before admission begins.
    pub fn reconcile_wal_bytes(&self, bytes: u64) {
        self.budget_actor.lock().reconcile_wal_bytes(bytes);
    }

    #[must_use]
    pub fn budget_snapshot(&self) -> HybridStorageBudgetSnapshot {
        let actor = self.budget_actor.lock();
        let disk_state = actor.disk_state();
        let max_local_bytes = actor.max_local_bytes();
        HybridStorageBudgetSnapshot {
            max_local_bytes,
            total_committed_bytes: disk_state.total_committed(),
            free_bytes: disk_state.free_bytes(max_local_bytes),
            usage_percent: disk_state.usage_percent(max_local_bytes),
            pending_evictions: actor.pending_eviction_count(),
            usage: actor.usage_snapshot(),
            blocked_admission: actor.admission_pressure.snapshot(std::time::Instant::now()),
            admission_rejections_total: actor.admission_pressure.rejections_total,
        }
    }
}

impl HybridStorage {
    #[must_use]
    pub fn local_budget(&self) -> LocalStorageBudget {
        LocalStorageBudget {
            budget_actor: std::sync::Arc::clone(&self.budget_actor),
        }
    }

    pub fn set_flush_headroom(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.local_budget().set_flush_headroom(bytes)
    }

    /// Admit flush staging for a prospective transaction before its WAL append.
    pub fn admit_write_flush_headroom(
        &self,
        bytes: u64,
        reclaimable_wal: impl FnOnce() -> u64,
    ) -> MidgeResult<()> {
        self.local_budget()
            .admit_write_flush_headroom(bytes, reclaimable_wal)
    }

    /// Reserve a prospective WAL append, classifying a refusal before any IO.
    pub fn admit_write_wal(
        &self,
        bytes: u64,
        reclaimable_wal: impl FnOnce() -> u64,
    ) -> MidgeResult<()> {
        self.local_budget().admit_write_wal(bytes, reclaimable_wal)
    }

    /// Recheck a pending capacity wait using the current WAL reclamation estimate.
    /// An unavailable estimate leaves reclamation undecided while WAL work is in flight.
    #[must_use]
    pub fn write_capacity_stalled(&self, reclaimable_wal: impl FnOnce() -> Option<u64>) -> bool {
        self.local_budget().write_capacity_stalled(reclaimable_wal)
    }

    pub fn reconcile_startup_scratch_residue(
        &self,
        bytes: u64,
    ) -> cntryl_midge_core::MidgeResult<()> {
        self.local_budget().reconcile_startup_scratch_residue(bytes)
    }

    pub fn admit_local_scratch_bytes(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.local_budget().admit_local_scratch_bytes(bytes)
    }

    pub fn release_local_scratch_bytes(&self, bytes: u64) {
        self.budget_actor.lock().release_local_scratch_bytes(bytes);
        self.emit_reservation_result(actor::ReservationResult::Ok);
    }

    pub fn admit_local_wal_bytes(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        let result =
            self.local_budget()
                .observe_admission(StorageAdmissionKind::Wal, bytes, |actor| {
                    actor.admit_local_wal_bytes(bytes)
                });
        if let Err(result) = result {
            self.emit_reservation_result(result);
            return Err(MidgeError::NoSpace(WAL_APPEND_REFUSED.into()));
        }
        Ok(())
    }

    /// Called only after removing an acknowledged local WAL file.
    pub fn release_local_wal_bytes(&self, bytes: u64) {
        self.budget_actor.lock().release_local_wal_bytes(bytes);
        self.emit_reservation_result(actor::ReservationResult::Ok);
    }

    /// Release the part of a WAL write's charge that is no longer on disk.
    /// Ordinary accounting does not emit a backpressure event per write.
    pub fn settle_local_wal_admission(&self, admitted: u64, actual: u64) {
        self.local_budget()
            .settle_local_wal_admission(admitted, actual);
    }

    /// Reserve room for WAL rotation and journal updates once recovery has
    /// finished flushing the replayed data that is already durable.
    pub fn configure_wal_control_headroom(&self) {
        self.local_budget().configure_wal_control_headroom();
    }

    #[must_use]
    pub fn wal_control_headroom(&self) -> u64 {
        self.local_budget().wal_control_headroom()
    }

    /// Charge segment headers, footers and journal files before writing them.
    pub fn admit_wal_control_bytes(&self, bytes: u64) -> cntryl_midge_core::MidgeResult<()> {
        self.local_budget().admit_wal_control_bytes(bytes)
    }

    /// Refresh WAL bytes after startup finishes mutating files and before admission begins.
    pub fn reconcile_wal_bytes(&self, bytes: u64) {
        self.local_budget().reconcile_wal_bytes(bytes);
    }

    /// Configure an engine whose reads can fetch missing SST blocks from
    /// cloud storage. Call before starting runtime workers.
    pub fn enable_ephemeral_sst_cache(&self, max_local_bytes: u64) {
        self.budget_actor
            .lock()
            .enable_ephemeral_sst_cache(max_local_bytes);
        self.ephemeral_sst_cache
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Reconcile physical files at startup or after a failed cleanup. Existing
    /// operation reservations remain charged in addition to these bytes.
    pub fn reconcile_local_disk_usage(&self, sst_bytes: u64, wal_bytes: u64) {
        self.budget_actor
            .lock()
            .reconcile_local_disk_usage(sst_bytes, wal_bytes);
    }

    /// Release resident SST bytes only after the runtime confirms deletion.
    pub fn release_local_sst_bytes(&self, bytes: u64) {
        self.budget_actor.lock().release_local_sst_bytes(bytes);
        self.emit_reservation_result(actor::ReservationResult::Ok);
    }

    pub fn reserve_for_flush_with_token(
        &self,
        est_size: u64,
    ) -> Result<actor::StorageReservationToken, actor::ReservationResult> {
        let result =
            self.local_budget()
                .observe_admission(StorageAdmissionKind::Flush, est_size, |actor| {
                    actor.reserve_for_flush_with_token(est_size)
                });

        let reservation_result = match result {
            Ok(_) => actor::ReservationResult::Ok,
            Err(result) => result,
        };
        self.emit_reservation_result(reservation_result);

        result
    }

    fn emit_reservation_result(&self, result: actor::ReservationResult) {
        let event = match result {
            actor::ReservationResult::Ok => StorageEvent::BackpressureOff,
            actor::ReservationResult::WaitForCloudUpload
            | actor::ReservationResult::WaitForCompaction
            | actor::ReservationResult::RejectNoSpace => StorageEvent::BackpressureOn,
        };
        Self::queue_storage_event(&self.event_queue, self.external_event_tx.as_ref(), event);
    }
}

impl HybridStorage {
    /// Settle the exact flush reservation that published an SST.
    pub fn flush_completed_with_token(
        &self,
        token: actor::StorageReservationToken,
        actual_size: u64,
    ) {
        let mut actor = self.budget_actor.lock();
        let _ = actor.complete_flush_for(token, actual_size);
    }

    /// Release the exact flush reservation whose output did not publish.
    pub fn flush_failed_with_token(&self, token: actor::StorageReservationToken) {
        if self.budget_actor.lock().abort_flush_for(token) && self.ephemeral_sst_cache_enabled() {
            self.emit_reservation_result(actor::ReservationResult::Ok);
        }
    }

    /// Preserve the charge for failed scratch that lacks a confirmed unlink.
    pub fn retain_failed_flush(&self, token: actor::StorageReservationToken) {
        self.budget_actor.lock().retain_failed_flush(token);
    }

    /// Preserve the charge for compaction staging that lacks a confirmed unlink.
    pub fn retain_failed_compaction(&self, token: actor::StorageReservationToken) {
        self.budget_actor.lock().retain_failed_compaction(token);
    }

    /// Reserve compaction output space and return the token for its terminal
    /// completion or cancellation.
    pub fn compaction_planned_with_token(
        &self,
        input_sizes: &[u64],
    ) -> actor::StorageReservationToken {
        let mut actor = self.budget_actor.lock();
        actor.plan_compaction_with_token(input_sizes)
    }

    pub fn reserve_compaction_staging_with_token(
        &self,
        bytes: u64,
    ) -> Result<actor::StorageReservationToken, actor::ReservationResult> {
        self.local_budget().compaction_token(bytes)
    }

    /// Set the WAL growth capacity that new compaction staging must leave free.
    pub fn set_compaction_wal_headroom(&self, bytes: u64) {
        self.budget_actor.lock().set_compaction_wal_headroom(bytes);
    }

    /// Increase an active staging claim before writing additional local bytes.
    pub fn grow_compaction_staging(
        &self,
        token: actor::StorageReservationToken,
        required: u64,
    ) -> Result<(), actor::ReservationResult> {
        self.local_budget().grow_compaction_staging(token, required)
    }

    /// Settle the exact compaction reservation after manifest publication.
    pub fn compaction_completed_with_token(
        &self,
        token: actor::StorageReservationToken,
        output_sizes: &[u64],
    ) {
        let mut actor = self.budget_actor.lock();
        let _ = actor.complete_compaction_for(token, output_sizes);
    }

    /// Settle output accounting while retaining authoritative input bytes
    /// after a post-manifest publication failure.
    pub fn compaction_inputs_retained_with_token(
        &self,
        token: actor::StorageReservationToken,
        output_sizes: &[u64],
    ) {
        let mut actor = self.budget_actor.lock();
        let _ = actor.retain_compaction_inputs_for(token, output_sizes);
    }

    /// Release the exact compaction reservation without deleting its inputs.
    pub fn compaction_aborted_with_token(&self, token: actor::StorageReservationToken) {
        let mut actor = self.budget_actor.lock();
        let _ = actor.abort_compaction_for(token);
    }

    #[must_use]
    pub fn budget_snapshot(&self) -> HybridStorageBudgetSnapshot {
        self.local_budget().budget_snapshot()
    }

    /// Get count of pending uploads (for monitoring)
    pub fn pending_upload_count(&self) -> usize {
        self.upload_queue.lock().entries.len()
    }

    #[cfg(any(test, feature = "internal-testing"))]
    pub fn pending_upload_bytes(&self) -> u64 {
        self.upload_queue.lock().pending_bytes
    }
}
