//! Bounded recovery partitions. Only complete transactions reach publication.
use super::{invalid, wal::Transaction};
use crate::wal::{
    encoding::TxnBatchRecord,
    recovery::{
        streaming::{
            apply_record_with_memory, pending_record_bytes, record_memtable_bytes,
            StreamingReplayLimits,
        },
        RecoveryStats,
    },
    WalRecord,
};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeError, MidgeResult};
use cntryl_midge_table::memtable::{size_bound::FIXED_SST_BYTES, SkipListMemtable};
use std::{collections::HashMap, sync::Arc};

pub(super) type Parts = Vec<Arc<SkipListMemtable>>;
pub(super) type Publish<'a> =
    dyn FnMut(u32, u64, Arc<SkipListMemtable>, Parts) -> MidgeResult<()> + 'a;

#[derive(Default)]
pub(super) struct Batch {
    pending: Vec<WalRecord>,
    bounds: TransactionBounds,
    growth: usize,
    tables: HashMap<u32, Arc<SkipListMemtable>>,
    pub(super) through: u64,
    pub(super) stats: RecoveryStats,
}

/// Check the same bounds during read-only verification and replay. Only
/// replay keeps the decoded rows until the transaction is complete.
#[derive(Default)]
pub(super) struct TransactionBounds {
    pending_bytes: usize,
}

impl TransactionBounds {
    pub(super) fn admit(
        &mut self,
        txn: Transaction,
        row: TxnBatchRecord,
        limits: StreamingReplayLimits,
    ) -> MidgeResult<(WalRecord, usize)> {
        let row = row.into_record(Some(txn.id));
        let size = record_memtable_bytes(&row);
        if size.saturating_add(FIXED_SST_BYTES) > limits.max_memtable_encoded_bytes {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::TransactionTooLarge {
                    bytes: size.saturating_add(FIXED_SST_BYTES),
                    limit: limits.max_memtable_encoded_bytes,
                },
                "selected WAL row exceeds the recovery checkpoint limit".into(),
            ));
        }
        self.pending_bytes = self.pending_bytes.saturating_add(pending_record_bytes(
            row.key.len(),
            row.value.as_ref().map_or(0, bytes::Bytes::len),
            row.range_end.as_ref().map_or(0, bytes::Bytes::len),
        ));
        if self.pending_bytes > limits.max_pending_txn_bytes {
            return Err(MidgeError::resource_limit(
                ResourceLimitReason::TransactionTooLarge {
                    bytes: self.pending_bytes,
                    limit: limits.max_pending_txn_bytes,
                },
                "selected WAL transaction exceeds the recovery buffer".into(),
            ));
        }
        if row.seq.checked_add(1) == Some(txn.commit) {
            self.pending_bytes = 0;
        }
        Ok((row, size))
    }
}

impl Batch {
    pub(super) fn visit(
        &mut self,
        txn: Transaction,
        row: TxnBatchRecord,
        memory: &ResourceBudget,
        limits: StreamingReplayLimits,
        publish: &mut Publish<'_>,
    ) -> MidgeResult<()> {
        let complete = row.seq.checked_add(1) == Some(txn.commit);
        let (row, size) = self.bounds.admit(txn, row, limits)?;
        self.growth = self.growth.saturating_add(size);
        self.pending.push(row);
        if complete {
            self.apply(txn.family, txn.commit, memory, limits, publish)?;
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, publish: &mut Publish<'_>) -> MidgeResult<()> {
        if !self.pending.is_empty() {
            return Err(invalid("incomplete checkpoint transaction"));
        }
        self.emit(publish)
    }

    fn apply(
        &mut self,
        family: u32,
        commit: u64,
        memory: &ResourceBudget,
        limits: StreamingReplayLimits,
        publish: &mut Publish<'_>,
    ) -> MidgeResult<()> {
        // A selected transaction belongs to just one family. Keep one
        // accumulated family and never split a transaction at the target.
        let target = limits
            .target_memtable_encoded_bytes
            .min(limits.max_memtable_encoded_bytes);
        if self.tables.get(&family).is_none_or(|table| {
            table.encoded_size_upper_bound().saturating_add(self.growth) > target
        }) {
            self.emit(publish)?;
        }
        // Only a complete decoded transaction may span outputs. Apply the
        // same soft target inside a transaction so two large adjacent rows
        // don't exhaust the encoder's scratch. A single row can exceed the
        // target, subject to the hard bound checked at admission.
        let mut earlier = Vec::new();
        for row in self.pending.drain(..) {
            if self.tables.get(&family).is_some_and(|table| {
                table
                    .encoded_size_upper_bound()
                    .saturating_add(record_memtable_bytes(&row))
                    > target
            }) {
                earlier.push(
                    self.tables
                        .remove(&family)
                        .ok_or_else(|| invalid("missing recovery partition"))?,
                );
            }
            apply_record_with_memory(&row, &mut self.tables, Some(memory))?;
            self.stats.record(&row);
        }
        self.through = commit;
        self.growth = 0;
        if !earlier.is_empty() {
            let last = self
                .tables
                .remove(&family)
                .ok_or_else(|| invalid("missing final partition"))?;
            publish(family, self.through, last, earlier)?;
        }
        Ok(())
    }

    fn emit(&mut self, publish: &mut Publish<'_>) -> MidgeResult<()> {
        for (family, table) in self.tables.drain() {
            publish(family, self.through, table, Vec::new())?;
        }
        Ok(())
    }
}
