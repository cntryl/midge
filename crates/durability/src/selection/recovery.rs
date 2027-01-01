//! Materialize verified WAL rows into private memtables. Only complete
//! recovery transfers their memory reservations to the caller.
use super::{local, remote::ControlStore, wal::Transaction, Identity, Root};
use crate::wal::encoding::TxnBatchRecord;
use crate::wal::recovery::streaming::apply_record_with_memory;
use crate::wal::recovery::RecoveryStats;
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeResult, OperationDeadline};
use cntryl_midge_core::io::ReadFs;
use cntryl_midge_table::memtable::SkipListMemtable;
use std::collections::HashMap;
use std::sync::Arc;

pub struct RecoveredWal {
    pub root: Root,
    pub stats: RecoveryStats,
    pub memtables: HashMap<u32, Arc<SkipListMemtable>>,
    /// Age of each active family in the verified shared chain at takeover.
    /// Local replay has no shared segment pressure.
    pub sealed_segments: HashMap<u32, u64>,
    /// Highest commit represented by recovery. Local writer startup also
    /// includes verified commits filtered out of replay. The reservation
    /// separately bounds the next writer's starting sequence.
    pub through: u64,
}

pub(super) fn materialize(
    memory: &ResourceBudget,
    replay: impl FnOnce(
        &mut dyn FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Root>,
) -> MidgeResult<RecoveredWal> {
    materialize_bounded(memory, usize::MAX, replay)
}

pub(super) fn materialize_bounded(
    memory: &ResourceBudget,
    target: usize,
    replay: impl FnOnce(
        &mut dyn FnMut(Transaction, TxnBatchRecord) -> MidgeResult<()>,
    ) -> MidgeResult<Root>,
) -> MidgeResult<RecoveredWal> {
    let mut memtables = HashMap::new();
    let mut stats = RecoveryStats::default();
    let mut through = 0;
    let mut first = None;
    let root = replay(&mut |txn, row| {
        let record = row.into_record(Some(txn.id));
        apply_record_with_memory(&record, &mut memtables, Some(memory))?;
        // A single admitted transaction may exceed the soft flush target.
        // Keep it in the charged live pool if it fits. Encoded V12 estimates
        // include repeated index keys that are not resident in a memtable.
        if *first.get_or_insert(txn.commit) != txn.commit && memory.used() > target {
            return Err(cntryl_midge_core::common::MidgeError::resource_limit(
                ResourceLimitReason::OverCapacity,
                "recovery needs a checkpoint".into(),
            ));
        }
        stats.record(&record);
        through = through.max(txn.commit);
        Ok(())
    })?;
    Ok(RecoveredWal {
        root,
        stats,
        memtables,
        sealed_segments: HashMap::new(),
        through,
    })
}

/// Recover selected local rows without modifying the source. The caller pins
/// the selection until recovery completes.
///
/// # Errors
/// Fails on invalid history or insufficient memory. Discards all staged rows.
pub fn recover_memtables(
    fs: &dyn ReadFs,
    database: Identity,
    memory: &ResourceBudget,
) -> MidgeResult<RecoveredWal> {
    materialize(memory, |visit| local::replay(fs, database, visit))
}

impl ControlStore {
    /// Recover the selected shared rows and, when supplied, the verified
    /// unpublished suffix of this writer's private cache.
    ///
    /// # Errors
    /// Rejects invalid selections, changed ownership and insufficient memory.
    pub fn recover_memtables(
        &self,
        cache: Option<&dyn ReadFs>,
        deadline: &OperationDeadline,
        memory: &ResourceBudget,
    ) -> MidgeResult<RecoveredWal> {
        match cache {
            Some(fs) => materialize(memory, |visit| self.replay_with_cache(fs, deadline, visit)),
            None => self.recover_shared_memtables(memory, deadline),
        }
    }
}
