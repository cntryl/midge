//! Memory limits and accounting for bounded replay.

use super::apply_record;
use crate::wal::{types::WalOpRole, WalRecord};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_table::memtable::{size_bound, SkipListMemtable};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) type Memtables = HashMap<u32, Arc<SkipListMemtable>>;

// Explicit byte units distinguish allocation bounds from sequence/record limits.
#[allow(clippy::struct_field_names)]
#[derive(Clone, Copy)]
pub struct StreamingReplayLimits {
    pub max_frame_bytes: usize,
    pub max_pending_txn_bytes: usize,
    pub max_memtable_encoded_bytes: usize,
    pub target_memtable_encoded_bytes: usize,
}

impl StreamingReplayLimits {
    /// Local recovery: no frame bound beyond the WAL record limit (which the
    /// frame header already enforces) and no memory checkpoints. Split-marker
    /// transactions spill to disk instead (`ReplayOptions::spill_pending_txns`).
    #[must_use]
    pub fn local() -> Self {
        Self {
            max_frame_bytes: crate::wal::frame::WAL_MAX_RECORD_LEN,
            max_pending_txn_bytes: usize::MAX,
            max_memtable_encoded_bytes: usize::MAX,
            target_memtable_encoded_bytes: usize::MAX,
        }
    }

    /// Largest transaction WAL footprint these limits can replay, whether it
    /// is one batch frame or a split-marker transaction buffered until commit.
    #[must_use]
    pub fn max_replayable_txn_bytes(self) -> usize {
        self.max_frame_bytes.min(self.max_pending_txn_bytes)
    }
}

pub(crate) fn record_memtable_bytes(record: &WalRecord) -> usize {
    match record.op.role() {
        WalOpRole::RangeDelete => size_bound::range_bytes(
            record.key.len(),
            record.range_end.as_ref().map_or(0, bytes::Bytes::len),
        ),
        _ => size_bound::point_bytes(
            record.key.len(),
            record.value.as_ref().map_or(0, bytes::Bytes::len),
        ),
    }
}

pub(crate) fn apply_record_with_memory(
    record: &WalRecord,
    tables: &mut Memtables,
    budget: Option<&ResourceBudget>,
) -> MidgeResult<()> {
    let Some(budget) = budget else {
        return apply_record(record, tables);
    };
    let bytes = match record.op.role() {
        WalOpRole::RangeDelete => {
            let endpoints = record
                .key
                .len()
                .saturating_add(record.range_end.as_ref().map_or(0, bytes::Bytes::len));
            tables.get(&record.cf_id).map_or_else(
                || {
                    endpoints
                        .saturating_add(4 * size_of::<cntryl_midge_core::types::RangeTombstone>())
                },
                |table| table.range_growth_bound(1, endpoints),
            )
        }
        _ => SkipListMemtable::point_growth_bound(
            record.key.len(),
            record.value.as_ref().map_or(0, bytes::Bytes::len),
        ),
    };
    let admitted = budget.reserve(bytes, "recovered memtable growth")?;
    let result = apply_record(record, tables);
    if let Some(table) = tables.get(&record.cf_id) {
        table.retain_applied_memory(admitted);
    }
    result
}

/// Replay buffer charge for one record of a split-marker transaction. The
/// writer uses the same accounting to reject transactions replay cannot hold.
#[must_use]
pub fn pending_record_bytes(key_len: usize, value_len: usize, range_end_len: usize) -> usize {
    size_of::<WalRecord>()
        .saturating_mul(2)
        .saturating_add(key_len)
        .saturating_add(value_len)
        .saturating_add(range_end_len)
}

/// Replay buffer charge for opening one split-marker transaction.
#[must_use]
pub fn pending_txn_overhead_bytes() -> usize {
    size_of::<Vec<WalRecord>>()
        .saturating_add(size_of::<Option<ResourceReservation>>())
        .saturating_add(size_of::<[u64; 4]>())
        .saturating_mul(2)
}
