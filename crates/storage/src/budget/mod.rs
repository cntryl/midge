//! The local disk budget: what the engine's private WAL, staging and spill
//! files may occupy, and which admissions are refused or stalled.

use cntryl_midge_core::common::WriteStallReason;
mod actor;
pub mod policy;
mod pressure;
mod spares;
mod state;

use cntryl_midge_core::types::HybridStorageBudgetSnapshot;
use cntryl_midge_core::{MidgeError, MidgeResult};
use pressure::StorageAdmissionKind;

const FLUSH_HEADROOM_REFUSED: &str =
    "ephemeral local disk cannot preserve flush staging for accepted cloud writes";
const WAL_APPEND_REFUSED: &str = "ephemeral local disk budget cannot admit WAL append";

fn write_capacity_error(result: actor::ReservationResult, operation: &str) -> MidgeError {
    if result == actor::ReservationResult::WaitForCloudUpload {
        MidgeError::write_stall(
            WriteStallReason::LocalDisk,
            format!("{operation}; waiting for WAL, flush or compaction to free local disk space"),
        )
    } else {
        MidgeError::NoSpace(operation.into())
    }
}

/// Shared accounting for the engine's private WAL, staging and spill files.
/// A selected cloud writer owns its uploads independently of disk admission.
#[derive(Clone)]
pub struct LocalStorageBudget {
    budget_actor: std::sync::Arc<parking_lot::Mutex<actor::StorageBudgetActor>>,
    spares: std::sync::Arc<parking_lot::Mutex<spares::Spares>>,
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
        let policy = policy::StorageBudgetPolicy::new(max_local_bytes);
        let mut actor = actor::StorageBudgetActor::new(policy);
        actor.enable_ephemeral_sst_cache(max_local_bytes);
        actor.reconcile_local_disk_usage(0, wal_bytes);
        Self {
            budget_actor: std::sync::Arc::new(parking_lot::Mutex::new(actor)),
            spares: std::sync::Arc::default(),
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
        drop(actor);
        self.yield_spares(free);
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
    /// `wal_bytes` is what that append will need next: a refused write waits
    /// until both fit, or its retry would be refused again.
    pub fn admit_write_flush_headroom(
        &self,
        bytes: u64,
        wal_bytes: u64,
        reclaimable_wal: impl FnOnce() -> u64,
    ) -> MidgeResult<()> {
        self.observe_admission(StorageAdmissionKind::FlushHeadroom, bytes, |actor| {
            actor.admit_write_flush_headroom(bytes, wal_bytes, reclaimable_wal)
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
        let mut actor = self.budget_actor.lock();
        let admitted = actor.admit_wal_control_bytes(bytes);
        let free = actor.disk_state().free_bytes(actor.max_local_bytes());
        drop(actor);
        self.yield_spares(free);
        admitted.map_err(|_| {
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
            pending_evictions: 0,
            usage: actor.usage_snapshot(),
            blocked_admission: actor.admission_pressure.snapshot(std::time::Instant::now()),
            admission_rejections_total: actor.admission_pressure.rejections_total,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_keep_compaction_bytes_charged_when_output_cleanup_is_unconfirmed() {
        // Arrange
        let disk = LocalStorageBudget::new(512 * 1024, 0);
        let available = disk.budget_snapshot().free_bytes;
        let mut staging = disk.reserve_compaction_staging(1024).unwrap();
        staging.grow(4096).unwrap();

        // Act
        let refused = staging.grow(available + 1);
        staging.retain();
        drop(staging);
        let retained = disk.budget_snapshot();

        // Assert
        assert!(matches!(refused, Err(MidgeError::NoSpace(_))));
        assert_eq!(retained.usage.compaction_staging_reserved_bytes, 4096);
        assert_eq!(retained.free_bytes, available - 4096);
        assert!(disk.reserve_compaction_staging(available).is_err());
    }

    #[test]
    fn should_explain_local_working_storage_when_wal_admission_resumes() {
        // Arrange
        let disk = LocalStorageBudget::for_recovery(900, 200);
        disk.reconcile_startup_scratch_residue(20).unwrap();
        disk.admit_local_scratch_bytes(50).unwrap();
        disk.set_flush_headroom(200).unwrap();
        let flush = disk.reserve_flush_staging(100).unwrap();
        let compaction = disk.reserve_compaction_staging(80).unwrap();

        // Act
        assert!(disk.admit_write_wal(500, || 0).is_err());
        let blocked = disk.budget_snapshot();
        disk.finish_wal_release(200, true);
        disk.admit_write_wal(500, || 0).unwrap();
        drop(flush);
        drop(compaction);
        disk.release_local_scratch_bytes(50);
        let recovered = disk.budget_snapshot();

        // Assert
        assert_eq!(blocked.usage.wal_bytes, 200);
        assert_eq!(blocked.usage.transaction_spill_bytes, 50);
        assert_eq!(blocked.usage.startup_residue_bytes, 20);
        assert_eq!(blocked.usage.flush_staging_reserved_bytes, 100);
        assert_eq!(blocked.usage.flush_headroom_reserved_bytes, 100);
        assert_eq!(blocked.usage.compaction_staging_reserved_bytes, 80);
        assert_eq!(blocked.usage.reservations, 2);
        assert_eq!(
            blocked.blocked_admission.unwrap().operation,
            StorageAdmissionKind::Wal
        );
        assert_eq!(blocked.admission_rejections_total, 1);
        assert!(recovered.blocked_admission.is_none());
        assert_eq!(recovered.usage.flush_headroom_reserved_bytes, 200);
        assert_eq!(recovered.usage.reservations, 0);
        assert_eq!(recovered.total_committed_bytes, 720);
    }
}
