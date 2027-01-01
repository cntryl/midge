use super::{RuntimeState, TransactionOp};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_table::memtable::{size_bound, SkipListMemtable};
use std::sync::Arc;

/// Byte reservations shared by the runtime and the public transaction facade.
#[derive(Clone)]
pub(crate) struct EngineMemory {
    pub(crate) root: ResourceBudget,
    pub(crate) foreground: ResourceBudget,
    /// The largest WAL segment that the memory kept free for the WAL can
    /// always upload, whatever memtables and transactions hold.
    pub(crate) wal_segment_limit: usize,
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
    pub(crate) checkpoint_limit: Option<CheckpointLimit>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum CheckpointLimit {
    Row(usize),
    Transaction(usize),
}

impl CheckpointLimit {
    fn for_cloud(options: &crate::OpenOptions) -> Option<Self> {
        options.cloud_wal_recovery_memory_budget_bytes()?;
        let limit = options.wal_checkpoint_limit();
        Some(if options.has_explicit_cloud_wal_recovery_memory() {
            Self::Transaction(limit)
        } else {
            Self::Row(limit)
        })
    }

    /// The part of a transaction this limit bounds. Default replay can
    /// partition one transaction across several tables, but no partition can
    /// split a row. Explicit allowances also cap the sum.
    pub(crate) fn bytes(self, growth: &MemtableGrowthBound) -> usize {
        match self {
            Self::Row(_) => growth.largest_row,
            Self::Transaction(_) => growth.encoded_bytes,
        }
    }

    /// The largest [`Self::bytes`] that passes.
    pub(crate) fn max_bytes(self) -> usize {
        self.limit().saturating_sub(size_bound::FIXED_SST_BYTES)
    }

    fn limit(self) -> usize {
        match self {
            Self::Row(limit) | Self::Transaction(limit) => limit,
        }
    }

    pub(crate) fn check(self, growth: &MemtableGrowthBound) -> MidgeResult<()> {
        let limit = self.limit();
        let encoded = size_bound::FIXED_SST_BYTES.saturating_add(self.bytes(growth));
        if encoded > limit {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::TransactionTooLarge {
                    bytes: encoded,
                    limit,
                },
                format!("transaction needs {encoded} checkpoint bytes, recovery permits {limit}"),
            ));
        }
        Ok(())
    }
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
            checkpoint_limit: CheckpointLimit::for_cloud(options),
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
            wal_segment_limit: cntryl_midge_durability::selection::remote::uploadable_segment_bytes(
                wal_headroom,
            ),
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

    /// Memory for the copy that replaces a memory-mode memtable.
    pub(crate) fn reserve_rebuilt_memtable(
        &self,
        bytes: usize,
    ) -> MidgeResult<ResourceReservation> {
        self.memtables.reserve(bytes, "rebuilt memtable")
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

#[derive(Debug, Default)]
pub(crate) struct MemtableGrowthBound {
    points: usize,
    encoded_bytes: usize,
    largest_row: usize,
    ranges: usize,
    endpoint_bytes: usize,
}

impl MemtableGrowthBound {
    pub(crate) fn add(&mut self, operation: &TransactionOp) {
        let encoded = match operation {
            TransactionOp::Put { key, value, .. } => self.add_point(key.len(), value.len()),
            TransactionOp::Delete { key, .. } => self.add_point(key.len(), 0),
            TransactionOp::DeleteRange {
                start_key, end_key, ..
            } => {
                self.ranges = self.ranges.saturating_add(1);
                self.endpoint_bytes = self
                    .endpoint_bytes
                    .saturating_add(start_key.len())
                    .saturating_add(end_key.len());
                size_bound::range_bytes(start_key.len(), end_key.len())
            }
        };
        self.largest_row = self.largest_row.max(encoded);
        self.encoded_bytes = self.encoded_bytes.saturating_add(encoded);
    }

    fn add_point(&mut self, key: usize, value: usize) -> usize {
        self.points = self
            .points
            .saturating_add(SkipListMemtable::point_growth_bound(key, value));
        size_bound::point_bytes(key, value)
    }

    fn bytes_in(&self, table: &SkipListMemtable) -> usize {
        self.points
            .saturating_add(table.range_growth_bound(self.ranges, self.endpoint_bytes))
    }

    /// Room for this growth now, without taking it. A family without a
    /// memtable is left to [`Self::reserve`] to report.
    pub(crate) fn probe(
        &self,
        state: &RuntimeState,
        family: u32,
    ) -> MidgeResult<Option<ResourceReservation>> {
        let (Some(engine), Some(family)) = (&state.memory, state.get_cf(family)) else {
            return Ok(None);
        };
        engine
            .memtables
            .reserve(self.bytes_in(&family.memtable), "pending memtable growth")
            .map(Some)
    }

    pub(crate) fn reserve(
        self,
        state: &mut RuntimeState,
        family: u32,
    ) -> MidgeResult<Option<MemtableGrowth>> {
        let Some(engine) = &state.memory else {
            return Ok(None);
        };
        // Check the same encoded bound used by checkpoint replay before
        // assigning sequences to either a resident or a spilled write.
        if let Some(limit) = engine.checkpoint_limit {
            limit.check(&self)?;
        }
        let table = &state
            .get_cf(family)
            .ok_or_else(|| {
                MidgeError::InvalidArgument(format!("column family {family} does not exist"))
            })?
            .memtable;
        let bytes = self.bytes_in(table);
        match engine.memtables.reserve(bytes, "pending memtable growth") {
            Ok(memory) => Ok(Some(MemtableGrowth {
                table: Arc::clone(table),
                memory: Some(memory),
            })),
            Err(error) => {
                state.memtable_admission_blocked = true;
                Err(match error {
                    // This transaction's rows alone do not fit the memtables.
                    MidgeError::ResourceLimit(refusal)
                        if refusal.reason() == ResourceLimitReason::OverCapacity =>
                    {
                        let limit = engine.memtables.limit();
                        refusal
                            .with_reason(ResourceLimitReason::TransactionTooLarge { bytes, limit })
                            .into()
                    }
                    other => other,
                })
            }
        }
    }
}
