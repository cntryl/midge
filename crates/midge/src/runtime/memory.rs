use super::{RuntimeState, TransactionOp};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_table::memtable::SkipListMemtable;
use std::sync::Arc;

/// Byte reservations shared by the runtime and the public transaction facade.
#[derive(Clone)]
pub(crate) struct EngineMemory {
    pub(crate) root: ResourceBudget,
    pub(crate) foreground: ResourceBudget,
    pub(crate) transactions: ResourceBudget,
    pub(crate) transaction_spill: ResourceBudget,
    pub(crate) wal: ResourceBudget,
    pub(crate) flush: ResourceBudget,
    pub(crate) compaction: ResourceBudget,
    pub(crate) reads: ResourceBudget,
    /// Idle foreground memory lent to a read whose single file or block does
    /// not fit the read pool. Lending stops while less than an eighth of the
    /// foreground memory is free, so writers keep room to make progress.
    pub(crate) read_overflow: ResourceBudget,
    memtables: ResourceBudget,
}

impl EngineMemory {
    pub(crate) fn snapshot(&self) -> cntryl_midge_core::types::EngineMemorySnapshot {
        cntryl_midge_core::types::EngineMemorySnapshot {
            limit_bytes: self.root.limit(),
            used_bytes: self.root.used(),
            peak_bytes: self.root.peak(),
            foreground_bytes: self.foreground.used(),
            transaction_bytes: self
                .transactions
                .used()
                .saturating_add(self.transaction_spill.used()),
            compaction_bytes: self.compaction.used(),
            read_bytes: self.reads.used().saturating_add(self.read_overflow.used()),
            wal_bytes: self.wal.used(),
            flush_bytes: self.flush.used(),
            memtable_bytes: self.memtables.used(),
        }
    }

    pub(crate) fn new(options: &crate::OpenOptions) -> Self {
        let root = options.engine_memory_pool();
        let total = root.limit();
        let persistent = !matches!(options.storage(), crate::Storage::InMemory);
        let flush_headroom = if persistent {
            (total / 4).min(options.flush_memory_limit())
        } else {
            0
        };
        let wal_headroom = if persistent {
            (total / 8).min(32 * 1024 * 1024)
        } else {
            0
        };
        let work = root.child(total - flush_headroom);
        let foreground = work.child(work.limit() - wal_headroom);
        Self {
            transactions: foreground.child(options.transaction_memory_pool_size()),
            transaction_spill: foreground.child(foreground.limit()),
            compaction: foreground.child(options.compaction_memory_pool_size()),
            reads: foreground.child(options.block_cache_size()),
            read_overflow: foreground
                .child_with_parent_headroom(foreground.limit(), foreground.limit() / 8),
            memtables: foreground.child(foreground.limit()),
            // Ordinary work leaves a flush allowance idle. Large flush
            // publications can borrow idle capacity while protecting WAL.
            // A large WAL frame can use idle foreground bytes. The work
            // parent keeps the independent flush allowance available.
            wal: work.child(work.limit()),
            flush: root.child_with_parent_headroom(
                if persistent {
                    options.flush_memory_limit()
                } else {
                    0
                },
                wal_headroom,
            ),
            root,
            foreground,
        }
    }

    /// The most metadata one new SST should give its readers: a quarter of
    /// the read memory for file metadata, which is itself a quarter of the
    /// read pool. A reader needs about three times this while it opens.
    pub(crate) fn reader_metadata_limit(&self) -> usize {
        self.reads.limit() / 16
    }

    pub(crate) fn recovery_memtables(&self) -> &ResourceBudget {
        &self.memtables
    }

    pub(crate) fn account_recovered_tables(&self, state: &RuntimeState) -> MidgeResult<()> {
        for family in state.column_families.values() {
            for table in std::iter::once(&family.memtable).chain(&family.immutable_memtables) {
                let bytes = table.size_bytes();
                if bytes != 0 {
                    table.retain_applied_memory(
                        self.recovery_memtables()
                            .reserve(bytes, "recovered memtable")?,
                    );
                }
            }
        }
        Ok(())
    }
}

/// Pending memtable allocation through append, apply, fencing, or truncation.
pub(crate) struct MemtableGrowth {
    table: Arc<SkipListMemtable>,
    memory: Option<ResourceReservation>,
}

impl Drop for MemtableGrowth {
    fn drop(&mut self) {
        if let Some(memory) = self.memory.take() {
            self.table.retain_applied_memory(memory);
        }
    }
}

#[derive(Default)]
pub(crate) struct MemtableGrowthBound {
    points: usize,
    ranges: usize,
    endpoint_bytes: usize,
}

impl MemtableGrowthBound {
    pub(crate) fn add(&mut self, operation: &TransactionOp) {
        let point_bytes = match operation {
            TransactionOp::Put { key, value, .. } => {
                SkipListMemtable::point_growth_bound(key.len(), value.len())
            }
            TransactionOp::Delete { key, .. } => SkipListMemtable::point_growth_bound(key.len(), 0),
            TransactionOp::DeleteRange {
                start_key, end_key, ..
            } => {
                self.ranges = self.ranges.saturating_add(1);
                self.endpoint_bytes = self
                    .endpoint_bytes
                    .saturating_add(start_key.len())
                    .saturating_add(end_key.len());
                0
            }
        };
        self.points = self.points.saturating_add(point_bytes);
    }

    pub(crate) fn reserve(
        self,
        state: &mut RuntimeState,
        family: u32,
    ) -> MidgeResult<Option<MemtableGrowth>> {
        let Some(engine) = &state.memory else {
            return Ok(None);
        };
        let table = &state
            .get_cf(family)
            .ok_or_else(|| {
                MidgeError::InvalidArgument(format!("column family {family} does not exist"))
            })?
            .memtable;
        let bytes = self
            .points
            .saturating_add(table.range_growth_bound(self.ranges, self.endpoint_bytes));
        match engine.memtables.reserve(bytes, "pending memtable growth") {
            Ok(memory) => Ok(Some(MemtableGrowth {
                table: Arc::clone(table),
                memory: Some(memory),
            })),
            Err(error) => {
                state.memtable_admission_blocked = true;
                Err(error)
            }
        }
    }
}
