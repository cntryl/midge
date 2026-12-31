//! Bound decoding and checkpoint allocations during selected WAL recovery.

use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::types::CloudWalRecoveryMemorySnapshot;
use cntryl_midge_durability::selection::remote::WalReadWindow;
use cntryl_midge_durability::wal::recovery::streaming::StreamingReplayLimits;
#[cfg(test)]
mod tests;

pub(in crate::engine) struct StartupWalReplay;

pub(super) struct CloudRecoveryMemory {
    pub(super) budget: ResourceBudget,
    read_window: usize,
    checkpoint_workspace: ResourceBudget,
}

impl CloudRecoveryMemory {
    pub(super) fn new(opts: &crate::OpenOptions, limits: StreamingReplayLimits) -> Self {
        let allowance = opts.memory_budget_bytes_for_wal_recovery();
        let checkpoint_workspace = if opts.has_explicit_cloud_wal_recovery_memory() {
            // A point near the 1/8 encoded limit can retain 1/16 in its
            // input copy and 1/4 in V12 page scratch, plus file buffers.
            // The parent also charges the decoder and every replay table.
            allowance / 8 * 3
        } else {
            opts.flush_memory_limit().min(allowance)
        };
        let budget = opts.phase_memory_pool(allowance);
        let checkpoint_workspace = budget.child(checkpoint_workspace);
        Self {
            checkpoint_workspace,
            budget,
            read_window: StartupWalReplay::read_window(opts, limits),
        }
    }

    pub(super) fn reserve_decode_window(
        &self,
        limits: StreamingReplayLimits,
    ) -> MidgeResult<WalReadWindow> {
        // Provider buffers and a spanning frame can coexist with a complete
        // pending transaction until verification reaches its commit.
        let bytes = self
            .read_window
            .saturating_mul(4)
            .saturating_add(limits.max_frame_bytes)
            .saturating_add(limits.max_pending_txn_bytes);
        let reservation = self
            .budget
            .reserve(bytes, "cloud WAL read and decode workspace")?;
        WalReadWindow::new(self.read_window, reservation)
    }

    pub(super) fn checkpoint_pool(&self) -> ResourceBudget {
        self.checkpoint_workspace.clone()
    }

    pub(super) fn snapshot(&self, limits: StreamingReplayLimits) -> CloudWalRecoveryMemorySnapshot {
        CloudWalRecoveryMemorySnapshot {
            allowance_bytes: self.budget.limit(),
            read_window_bytes: self.read_window,
            max_frame_bytes: limits.max_frame_bytes,
            max_pending_transaction_bytes: limits.max_pending_txn_bytes,
            pending_transaction_buffer_bytes: limits.max_pending_txn_bytes,
            max_memtable_encoded_bytes: limits.max_memtable_encoded_bytes,
            target_memtable_encoded_bytes: limits.target_memtable_encoded_bytes,
            checkpoint_workspace_bytes: self.checkpoint_workspace.limit(),
            peak_accounted_bytes: self.budget.peak(),
        }
    }
}

impl StartupWalReplay {
    pub(super) fn read_window(
        opts: &super::super::OpenOptions,
        limits: StreamingReplayLimits,
    ) -> usize {
        (opts.memory_budget_bytes_for_wal_recovery() / 64)
            .min(WalReadWindow::MAX_BYTES)
            .min(limits.max_frame_bytes)
            .max(1)
    }

    pub(in crate::engine) fn limits(opts: &super::super::OpenOptions) -> StreamingReplayLimits {
        let memory = opts.memory_budget_bytes_for_wal_recovery();
        let hard_limit = opts.wal_checkpoint_limit();
        let target_memory = if opts.has_explicit_cloud_wal_recovery_memory() {
            memory / 16
        } else {
            opts.memtable_size_limit()
        };
        let target = target_memory
            .saturating_add(cntryl_midge_table::memtable::size_bound::FIXED_SST_BYTES)
            .min(hard_limit);
        StreamingReplayLimits {
            max_frame_bytes: (memory / 4)
                .min(cntryl_midge_durability::wal::frame::WAL_MAX_RECORD_LEN),
            max_pending_txn_bytes: (memory / 4)
                .min(cntryl_midge_durability::wal::frame::WAL_MAX_VALUE_LEN)
                .saturating_add(4096),
            max_memtable_encoded_bytes: hard_limit,
            target_memtable_encoded_bytes: target,
        }
    }

    pub(super) fn writer_max_txn_bytes(opts: &super::super::OpenOptions) -> usize {
        let disk_window =
            usize::try_from(opts.working_storage_budget_bytes() / 2).unwrap_or(usize::MAX);
        let limit = (opts.memory_budget_bytes() / 16).min(disk_window);
        if opts.has_explicit_cloud_wal_recovery_memory() {
            let limits = Self::limits(opts);
            limit
                .min(limits.max_frame_bytes)
                .min(limits.max_pending_txn_bytes)
        } else {
            limit
        }
    }
}
