//! Bounded transaction intent storage and CRC-framed spill runs.
//!
//! Runs are key-sorted for lookup and carry a separate ordinal table. The
//! runtime can therefore replay a spilled transaction in caller order without
//! reconstructing its complete write set in memory.
use super::memory::{CheckpointLimit, MemtableGrowthBound};
use super::TransactionOp;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::ResourceLimitReason;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::io::{Fs, FsError, FsPath};
use cntryl_midge_durability::wal::encoding::TxnBatchSize;
use cntryl_midge_durability::wal::recovery::streaming;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

mod format;
mod range;
mod resident_index;
mod scan;

#[cfg(test)]
use format::u64_to_usize;
#[cfg(test)]
use format::{
    for_each_run_ordinal, peak_run_files, read_header, read_op_frame, reset_peak_run_files,
    reset_sparse_index_decodes, sparse_index_decodes, write_run, write_run_with_budget, RunFile,
};
use format::{
    lookup_run_key, lookup_run_points, write_run_with_reader_cache, RunHeader, RunReader,
};
#[cfg(test)]
use range::read_range_header;
use resident_index::ResidentIndex;
#[cfg(test)]
use scan::RunKeyCursor;
pub(crate) use scan::{IntentEntry, IntentKeyScan};
/// Spill runs live in this directory below the database root.
const SPILL_DIR: &str = "txn";
/// Private runs of ordered scratch queries, below [`SPILL_DIR`].
const ORDERED_SCRATCH_DIR: &str = "ordered-scratch";
const RUN_MAGIC: &[u8; 8] = b"MDGTXN01";
const RUN_VERSION: u32 = 3;
const RUN_HEADER_LEN: usize = 56;
const SPARSE_INDEX_STRIDE: usize = 16;
const MAX_FRAME_BYTES: usize = cntryl_midge_durability::wal::frame::WAL_MAX_RECORD_LEN;
const RANGE_MAGIC: &[u8; 8] = b"MDGRNG01";
const RANGE_VERSION: u32 = 2;
const RANGE_HEADER_LEN: usize = 32;
const RANGE_TABLE_ENTRY_LEN: usize = 12;
const NO_RANGE_CHILD: u64 = u64::MAX;
/// Each cached reader owns one data handle and one range-index handle.
const MAX_CACHED_SPILL_READERS: usize = 8;
// Covers resident Vec capacity, the latest-intent index entries (one point
// entry, or at most two painted range intervals, per operation), plus
// temporary ordinal, sparse-key, and range interval-tree metadata built while
// freezing a run. Key/value bytes and the enum allocation itself are charged
// separately below.
const INTENT_ACCOUNTING_OVERHEAD: usize = 256;
/// The engine can retain this much spill staging while its resident pool is held.
const MAX_SPILL_STAGING_BYTES: usize = 128 * 1024;

/// One bounded pool shared by every transaction opened by an engine.
#[derive(Debug)]
pub(crate) struct TransactionMemoryPool {
    budget: ResourceBudget,
    spill_memory: ResourceBudget,
    spill_staging: ResourceBudget,
    local_disk: SpillDiskBudget,
    /// Replay memory for one batch record, when recovery bounds it.
    batch_replay_limit: Option<usize>,
    /// What recovery's checkpoint bound charges a commit, when it has one.
    checkpoint_limit: Option<CheckpointLimit>,
}

impl TransactionMemoryPool {
    #[cfg(test)]
    #[must_use]
    pub(crate) fn new(capacity: usize) -> Self {
        Self::with_budget(
            ResourceBudget::new(capacity),
            ResourceBudget::new(usize::MAX),
            u64::MAX,
        )
    }

    pub(crate) fn with_budget(
        budget: ResourceBudget,
        spill_memory: ResourceBudget,
        disk_limit: u64,
    ) -> Self {
        let spill_staging = spill_memory.child(budget.limit().min(MAX_SPILL_STAGING_BYTES));
        Self {
            budget,
            spill_memory,
            spill_staging,
            local_disk: SpillDiskBudget::Local(Arc::new(LocalSpillDiskBudget {
                limit: disk_limit,
                reserved: AtomicU64::new(0),
            })),
            batch_replay_limit: None,
            checkpoint_limit: None,
        }
    }

    pub(crate) fn with_local_storage(
        mut self,
        budget: Option<cntryl_midge_storage::LocalStorageBudget>,
    ) -> Self {
        if let Some(budget) = budget {
            self.local_disk = SpillDiskBudget::Selected(budget);
        }
        self
    }

    /// Bound the replay memory of a transaction that is logged as one record.
    /// Separate records need about half as much for the same payload.
    pub(crate) fn with_batch_replay_limit(mut self, limit: Option<usize>) -> Self {
        self.batch_replay_limit = limit;
        self
    }

    pub(crate) fn with_checkpoint_limit(mut self, limit: Option<CheckpointLimit>) -> Self {
        self.checkpoint_limit = limit;
        self
    }

    /// The largest staged size that no commit is refused for, when storage
    /// limits transactions at all.
    pub(crate) fn max_transaction_bytes(&self) -> Option<usize> {
        let replay = self.batch_replay_limit?;
        Some(
            self.checkpoint_limit
                .map_or(replay, |limit| replay.min(limit.max_bytes())),
        )
    }

    /// Whether a transaction of this size can be logged as one WAL record.
    fn accepts_one_record(&self, batch: TxnBatchSize) -> bool {
        batch.fits_one_record()
            && self
                .batch_replay_limit
                .is_none_or(|limit| batch.replay_bound() <= limit)
    }

    #[cfg(feature = "otel")]
    pub(crate) fn capacity_bytes(&self) -> usize {
        self.budget.limit()
    }

    #[cfg(feature = "otel")]
    pub(crate) fn resident_bytes(&self) -> usize {
        self.budget.used()
    }

    pub(crate) fn reserve(
        &self,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<ResourceReservation> {
        self.budget.reserve(bytes, resource)
    }

    pub(crate) fn ordered_scratch_budgets(
        &self,
        memory_bytes: usize,
    ) -> (ResourceBudget, SpillDiskBudget) {
        (
            self.spill_memory.child(memory_bytes),
            self.local_disk.clone(),
        )
    }

    pub(crate) fn grow(
        &self,
        charge: &mut Option<ResourceReservation>,
        bytes: usize,
        resource: &'static str,
    ) -> MidgeResult<()> {
        grow_reservation(&self.budget, charge, bytes, resource)
    }
}

fn grow_reservation(
    budget: &ResourceBudget,
    charge: &mut Option<ResourceReservation>,
    bytes: usize,
    resource: &'static str,
) -> MidgeResult<()> {
    if let Some(charge) = charge {
        charge.resize(charge.bytes().saturating_add(bytes), resource)
    } else {
        *charge = Some(budget.reserve(bytes, resource)?);
        Ok(())
    }
}

/// A resident commit's existing staging charge, transferred with its payload.
#[derive(Debug)]
pub struct TransactionMemoryCharge {
    _resident: Option<ResourceReservation>,
    _assertions: Option<ResourceReservation>,
}

#[derive(Debug, Clone)]
struct OrdinalOp {
    ordinal: u64,
    op: TransactionOp,
}

impl OrdinalOp {
    fn primary_key(&self) -> &[u8] {
        op_primary_key(&self.op)
    }

    fn estimated_resident_bytes(&self) -> usize {
        size_of::<Self>()
            .saturating_add(op_heap_bytes(&self.op))
            .saturating_add(INTENT_ACCOUNTING_OVERHEAD)
    }
}

/// Root key of the spill file named `name`.
fn spill_path(name: &str) -> FsPath {
    FsPath::new(format!("{SPILL_DIR}/{name}"))
}

/// The database root a write set spills into, below [`SPILL_DIR`].
#[derive(Clone)]
pub(super) struct SpillRoot(Arc<dyn Fs>);

impl std::ops::Deref for SpillRoot {
    type Target = dyn Fs;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl std::fmt::Debug for SpillRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillRoot").finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct SpillReaderCache {
    readers: Mutex<VecDeque<(FsPath, RunReader)>>,
}

impl SpillReaderCache {
    fn with_reader<T>(
        &self,
        run: &SpillRun,
        action: impl FnOnce(&mut RunReader) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut readers = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
        let mut reader = if let Some(index) = readers.iter().position(|(path, _)| path == &run.path)
        {
            readers
                .remove(index)
                .expect("cached spill reader index must remain valid")
                .1
        } else {
            if readers.len() == MAX_CACHED_SPILL_READERS {
                readers.pop_front();
            }
            RunReader::open(run)?
        };
        let result = action(&mut reader);
        readers.push_back((run.path.clone(), reader));
        result
    }

    fn remove(&self, path: &FsPath) {
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|(cached, _)| cached != path);
    }
}

#[derive(Debug)]
struct SpillRun {
    root: SpillRoot,
    path: FsPath,
    range_path: FsPath,
    record_count: usize,
    max_operation_bytes: usize,
    max_key_bytes: usize,
    frame_limit: usize,
    /// Smallest and largest primary key in the run; point probes outside the
    /// bounds cannot hit and skip the run.
    key_bounds: Option<(Bytes, Bytes)>,
    range_count: usize,
    pool: Arc<TransactionMemoryPool>,
    reader_cache: Arc<SpillReaderCache>,
    _disk_charge: SpillDiskCharge,
    _descriptor_charge: ResourceReservation,
}

impl SpillRun {
    /// Whether a point intent for `key` can be in this run.
    fn holds_point_key(&self, key: &[u8]) -> bool {
        self.key_bounds
            .as_ref()
            .is_some_and(|(smallest, largest)| key >= smallest.as_ref() && key <= largest.as_ref())
    }

    /// Whether a lookup for `key` can find any intent in this run.
    fn may_hold(&self, key: &[u8]) -> bool {
        self.range_count != 0 || self.holds_point_key(key)
    }

    fn with_reader<T>(
        &self,
        action: impl FnOnce(&mut RunReader) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        self.reader_cache.with_reader(self, action)
    }

    fn with_reader_bounded<T>(
        &self,
        budget: Option<&ResourceBudget>,
        action: impl FnOnce(&mut RunReader) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        if let Some(budget) = budget {
            // Detached passes do not leave budget-owned buffers in the
            // caller's cached readers after the job has completed.
            let mut reader = RunReader::open_bounded(self, Some(budget))?;
            action(&mut reader)
        } else {
            self.with_reader(action)
        }
    }

    fn header(&self) -> MidgeResult<RunHeader> {
        self.with_reader(|reader| Ok(reader.header()))
    }

    fn sparse_start(&self, target: Option<&[u8]>) -> MidgeResult<u64> {
        self.with_reader(|reader| reader.sparse_start(target))
    }

    /// Release the run's handles and pooled index before its files are removed.
    fn close_reader(&self) {
        self.reader_cache.remove(&self.path);
    }
}

#[derive(Clone)]
pub(crate) enum SpillDiskBudget {
    Selected(cntryl_midge_storage::LocalStorageBudget),
    Local(Arc<LocalSpillDiskBudget>),
}

pub(crate) struct LocalSpillDiskBudget {
    limit: u64,
    reserved: AtomicU64,
}

impl SpillDiskBudget {
    pub(crate) fn admit(&self, bytes: u64) -> MidgeResult<()> {
        match self {
            Self::Selected(storage) => storage.admit_local_scratch_bytes(bytes),
            Self::Local(disk) => disk.reserved.try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(bytes).filter(|total| *total <= disk.limit)
            }).map(|_| ()).map_err(|current| MidgeError::NoSpace(format!(
                "transaction spill needs {bytes} bytes with {current} of {} scratch bytes reserved", disk.limit
            ))),
        }
    }

    pub(crate) fn release(&self, bytes: u64) {
        match self {
            Self::Selected(storage) => storage.release_local_scratch_bytes(bytes),
            Self::Local(disk) => {
                let previous = disk.reserved.fetch_sub(bytes, Ordering::AcqRel);
                debug_assert!(previous >= bytes, "spill scratch reservation underflow");
            }
        }
    }
}

impl std::fmt::Debug for SpillDiskBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillDiskBudget").finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
pub(super) struct OwnedSpillPaths(parking_lot::Mutex<Vec<FsPath>>);

impl OwnedSpillPaths {
    pub(super) fn track(&self, path: &FsPath) {
        let mut paths = self.0.lock();
        if !paths.contains(path) {
            paths.push(path.clone());
        }
    }

    pub(super) fn forget(&self, path: &FsPath) {
        self.0.lock().retain(|owned| owned != path);
    }

    fn remove_all(&self, root: &dyn Fs) -> bool {
        let mut paths = self.0.lock();
        let owned = std::mem::take(&mut *paths);
        let mut failed = Vec::new();
        for path in owned {
            match root.remove_file(&path) {
                Ok(()) | Err(FsError::NotFound(_)) => {}
                Err(error) => {
                    tracing::warn!(path = %path.0.as_str(), %error, "failed to remove owned transaction spill file");
                    failed.push(path);
                }
            }
        }
        let removed = failed.is_empty();
        *paths = failed;
        removed
    }
}

#[derive(Debug)]
struct SpillDiskCharge {
    budget: SpillDiskBudget,
    bytes: u64,
    root: SpillRoot,
    owned_paths: OwnedSpillPaths,
}

impl Drop for SpillDiskCharge {
    fn drop(&mut self) {
        if self.owned_paths.remove_all(&*self.root) {
            self.budget.release(self.bytes);
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum IntentLookup {
    Present(Bytes),
    Deleted,
}

/// The size of `batch` with `op` as its next operation.
fn batch_with(batch: TxnBatchSize, op: &TransactionOp) -> TxnBatchSize {
    match op {
        TransactionOp::Put {
            key,
            value,
            ttl_seconds,
            ..
        } => batch.with_operation(key.len(), Some(value.len()), None, ttl_seconds.is_some()),
        TransactionOp::Delete { key, .. } => batch.with_operation(key.len(), None, None, false),
        TransactionOp::DeleteRange {
            start_key, end_key, ..
        } => batch.with_operation(start_key.len(), None, Some(end_key.len()), false),
    }
}

/// Replay buffer bytes one operation needs when it is logged as its own record.
pub(crate) fn pending_op_bytes(op: &TransactionOp) -> usize {
    let (key_len, value_len, range_end_len) = match op {
        TransactionOp::Put { key, value, .. } => (key.len(), value.len(), 0),
        TransactionOp::Delete { key, .. } => (key.len(), 0, 0),
        TransactionOp::DeleteRange {
            start_key, end_key, ..
        } => (start_key.len(), 0, end_key.len()),
    };
    streaming::pending_record_bytes(key_len, value_len, range_end_len)
}

/// Running sums over every staged operation, so that sizing a transaction
/// never rereads it. An overwrite is logged too, so nothing is subtracted.
#[derive(Debug, Default)]
struct StagedTotals {
    /// [`pending_op_bytes`] of each operation.
    records: usize,
    growth: MemtableGrowthBound,
}

/// Mutable transaction-local write set.
#[derive(Debug)]
pub(crate) struct TransactionWriteSet {
    pool: Arc<TransactionMemoryPool>,
    /// Created by the first spill, so a transaction that never spills
    /// allocates nothing for it.
    reader_cache: Option<Arc<SpillReaderCache>>,
    spill_root: Option<SpillRoot>,
    txn_id: u64,
    resident: Vec<OrdinalOp>,
    /// Built from `resident` by the first read, so a transaction that only
    /// writes never pays for it.
    resident_index: OnceLock<ResidentIndex>,
    resident_charge: Option<ResourceReservation>,
    /// Size of the WAL record that would hold the resident operations.
    resident_batch: TxnBatchSize,
    resident_from_spill_allowance: bool,
    runs: Vec<SpillRun>,
    next_ordinal: u64,
    totals: StagedTotals,
    /// Whether an insert-only operation was staged. One that was then refused
    /// may set it too, which only costs a check at commit.
    insert_only: bool,
    #[cfg(feature = "otel")]
    operation_bytes: usize,
    disk_budget: Option<SpillDiskBudget>,
    lookup_work: AtomicU64,
}

impl TransactionWriteSet {
    #[must_use]
    /// A write set that spills to `root` when the pool is full or the
    /// transaction outgrows one WAL record, or holds every intent in memory
    /// for an in-memory database.
    pub(crate) fn new(
        pool: Arc<TransactionMemoryPool>,
        root: &Arc<dyn Fs>,
        memory_mode: bool,
        txn_id: u64,
    ) -> Self {
        Self {
            pool,
            reader_cache: None,
            spill_root: (!memory_mode).then(|| SpillRoot(Arc::clone(root))),
            txn_id,
            resident: Vec::new(),
            resident_index: OnceLock::new(),
            resident_charge: None,
            resident_batch: TxnBatchSize::default(),
            resident_from_spill_allowance: false,
            runs: Vec::new(),
            next_ordinal: 0,
            totals: StagedTotals::default(),
            insert_only: false,
            #[cfg(feature = "otel")]
            operation_bytes: 0,
            disk_budget: None,
            lookup_work: AtomicU64::new(0),
        }
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.next_ordinal == 0
    }

    #[must_use]
    pub(crate) fn has_spills(&self) -> bool {
        !self.runs.is_empty()
    }

    /// Operations staged so far, resident and spilled.
    #[cfg(feature = "otel")]
    #[must_use]
    pub(crate) fn operation_count(&self) -> u64 {
        self.next_ordinal
    }

    /// Estimated bytes staged, including operations that spilled.
    #[cfg(feature = "otel")]
    #[must_use]
    pub(crate) fn operation_bytes(&self) -> u64 {
        u64::try_from(self.operation_bytes).unwrap_or(u64::MAX)
    }

    /// The bytes the transaction limit counts: the larger of what replay and
    /// the recovery checkpoint charge. Until the first spill, replay may
    /// charge the operations as one record or as separate ones, so this is
    /// the larger of both. A spilled transaction only has separate records.
    pub(crate) fn staged_bytes(&self) -> usize {
        if self.is_empty() {
            return 0;
        }
        let mut replay =
            streaming::pending_txn_overhead_bytes().saturating_add(self.totals.records);
        if self.runs.is_empty() {
            replay = replay.max(self.resident_batch.replay_bound());
        }
        let checkpoint = self
            .pool
            .checkpoint_limit
            .map_or(0, |limit| limit.bytes(&self.totals.growth));
        replay.max(checkpoint)
    }

    pub(crate) fn push(&mut self, op: TransactionOp) -> MidgeResult<()> {
        // Reject unflushable entries before allocating reservations or writing
        // spill files, so failed admission leaves the transaction unchanged.
        match &op {
            TransactionOp::Put { key, value, .. } => {
                cntryl_midge_table::sst::encoding::validate_entry_size(key.len(), value.len())?;
            }
            TransactionOp::Delete { key, .. } => {
                cntryl_midge_table::sst::encoding::validate_entry_size(key.len(), 0)?;
            }
            TransactionOp::DeleteRange {
                start_key, end_key, ..
            } => {
                cntryl_midge_table::sst::types::validate_range_tombstone_size(
                    start_key.len(),
                    end_key.len(),
                )?;
            }
        }
        self.insert_only |= matches!(
            &op,
            TransactionOp::Put {
                insert_only: true,
                ..
            }
        );
        let ordinal_op = OrdinalOp {
            ordinal: self.next_ordinal,
            op,
        };
        let bytes = ordinal_op.estimated_resident_bytes();
        if self.outgrows_one_record(&ordinal_op.op) {
            if let Some(spill_root) = self.spill_root.clone() {
                if self.resident.is_empty() {
                    return self.spill_operation(&spill_root, ordinal_op, bytes);
                }
                self.spill_resident(&spill_root)?;
            }
        }
        let resident_budget = if self.resident_from_spill_allowance {
            &self.pool.spill_staging
        } else {
            &self.pool.budget
        };
        if grow_reservation(
            resident_budget,
            &mut self.resident_charge,
            bytes,
            "transaction write set",
        )
        .is_ok()
        {
            self.admit_resident(ordinal_op, bytes);
            return Ok(());
        }

        let Some(spill_root) = self.spill_root.clone() else {
            // Only an excess that is this write set's own can never clear.
            let own = self
                .resident_charge
                .as_ref()
                .map_or(0, ResourceReservation::bytes)
                .saturating_add(bytes);
            let limit = resident_budget.limit();
            let reason = if own > limit {
                ResourceLimitReason::TransactionTooLarge { bytes: own, limit }
            } else {
                ResourceLimitReason::Memory
            };
            return Err(MidgeError::resource_limit(
                reason,
                format!("transaction memory pool cannot admit {bytes} additional bytes"),
            ));
        };
        // Freezing this write set's pool-charged intents is what frees pool
        // space, so try admission again afterwards.
        self.spill_resident(&spill_root)?;
        if self
            .pool
            .grow(&mut self.resident_charge, bytes, "transaction write set")
            .is_ok()
        {
            self.admit_resident(ordinal_op, bytes);
            return Ok(());
        }

        if bytes <= self.pool.spill_staging.limit() {
            // Keep a short charged tail when another transaction holds the
            // resident pool. Once full, it freezes as a single run.
            match grow_reservation(
                &self.pool.spill_staging,
                &mut self.resident_charge,
                bytes,
                "transaction spill staging",
            ) {
                Ok(()) => {
                    self.resident_from_spill_allowance = true;
                    self.admit_resident(ordinal_op, bytes);
                    return Ok(());
                }
                Err(error) if !self.is_empty() => return Err(error),
                // A new writer can make progress with one direct spill while
                // both pools are held. Further small writes require staging.
                Err(_) => {}
            }
        }

        self.spill_operation(&spill_root, ordinal_op, bytes)
    }

    /// Whether the transaction with `op` needs more than one WAL record. Only
    /// a transaction that has spilled is logged as several.
    fn outgrows_one_record(&self, op: &TransactionOp) -> bool {
        self.runs.is_empty()
            && !self
                .pool
                .accepts_one_record(batch_with(self.resident_batch, op))
    }

    fn spill_operation(
        &mut self,
        spill_root: &SpillRoot,
        ordinal_op: OrdinalOp,
        bytes: usize,
    ) -> MidgeResult<()> {
        // Stream an individual value to its own run with its input and
        // temporary index workspace admitted.
        let _direct_charge = self
            .pool
            .spill_memory
            .reserve(bytes, "direct transaction spill operation")?;
        let mut direct = [ordinal_op];
        let run = write_run_with_reader_cache(
            spill_root,
            self.txn_id,
            self.runs.len(),
            &mut direct,
            self.disk_budget.as_ref(),
            &self.pool,
            self.reader_cache.get_or_insert_with(Arc::default),
        )?;
        self.runs.push(run);
        self.record_staged_operation(&direct[0].op, bytes);
        Ok(())
    }

    fn admit_resident(&mut self, ordinal_op: OrdinalOp, bytes: usize) {
        if let Some(index) = self.resident_index.get_mut() {
            index.record(&ordinal_op);
        }
        self.resident_batch = batch_with(self.resident_batch, &ordinal_op.op);
        self.record_staged_operation(&ordinal_op.op, bytes);
        self.resident.push(ordinal_op);
    }

    fn record_staged_operation(&mut self, op: &TransactionOp, bytes: usize) {
        self.totals.records = self.totals.records.saturating_add(pending_op_bytes(op));
        self.totals.growth.add(op);
        self.next_ordinal = self.next_ordinal.saturating_add(1);
        #[cfg(feature = "otel")]
        {
            self.operation_bytes = self.operation_bytes.saturating_add(bytes);
        }
        #[cfg(not(feature = "otel"))]
        let _ = bytes;
    }

    fn spill_resident(&mut self, spill_root: &SpillRoot) -> MidgeResult<()> {
        if self.resident.is_empty() {
            return Ok(());
        }
        let run = write_run_with_reader_cache(
            spill_root,
            self.txn_id,
            self.runs.len(),
            self.resident.as_mut_slice(),
            self.disk_budget.as_ref(),
            &self.pool,
            self.reader_cache.get_or_insert_with(Arc::default),
        )?;
        self.runs.push(run);
        self.release_resident();
        Ok(())
    }

    fn resident_index(&self) -> &ResidentIndex {
        self.resident_index.get_or_init(|| {
            // A failed spill leaves `resident` sorted by key, and the index
            // must see operations in the order they were staged.
            let mut staged = self.resident.iter().collect::<Vec<_>>();
            staged.sort_unstable_by_key(|entry| entry.ordinal);
            let mut index = ResidentIndex::default();
            for ordinal_op in staged {
                index.record(ordinal_op);
            }
            index
        })
    }

    /// Newest intent for `key`: a resident index probe plus one probe per spill
    /// run whose key bounds or range index can hold it.
    pub(crate) fn latest_for_key(&self, key: &[u8]) -> MidgeResult<Option<IntentLookup>> {
        self.record_work(1);
        let mut latest = self.resident_index().latest(key);
        for run in &self.runs {
            if run.may_hold(key) {
                self.record_work(1);
                lookup_run_key(run, key, u64::MAX, &mut latest)?;
            }
        }
        Ok(latest.map(|(_, lookup)| lookup))
    }

    fn record_work(&self, units: u64) {
        self.lookup_work.fetch_add(units, Ordering::Relaxed);
    }

    /// Deterministic count of resident entries examined plus spill runs probed
    /// by point and scan lookups.
    #[cfg(test)]
    fn lookup_work(&self) -> u64 {
        self.lookup_work.load(Ordering::Relaxed)
    }

    pub(crate) fn key_scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        reverse: bool,
    ) -> MidgeResult<IntentKeyScan> {
        IntentKeyScan::new(self, start, end, reverse)
    }

    pub(crate) fn take_in_memory_ops(
        &mut self,
        assertions: Option<ResourceReservation>,
    ) -> (Vec<TransactionOp>, TransactionMemoryCharge) {
        debug_assert!(self.runs.is_empty());
        self.resident_index.take();
        self.resident.sort_unstable_by_key(|entry| entry.ordinal);
        let ops = std::mem::take(&mut self.resident)
            .into_iter()
            .map(|entry| entry.op)
            .collect();
        let charge = TransactionMemoryCharge {
            _resident: self.resident_charge.take(),
            _assertions: assertions,
        };
        self.resident_batch = TxnBatchSize::default();
        self.resident_from_spill_allowance = false;
        self.next_ordinal = 0;
        self.insert_only = false;
        #[cfg(feature = "otel")]
        {
            self.operation_bytes = 0;
        }
        (ops, charge)
    }

    pub(crate) fn take_source(&mut self) -> TransactionOpSource {
        self.resident_index.take();
        let source = TransactionOpSource {
            runs: std::mem::take(&mut self.runs),
            resident: std::mem::take(&mut self.resident),
            _resident_charge: self.resident_charge.take().map(Box::new),
            assertion_charge: None,
            family: UNKNOWN_FAMILY,
            op_count: usize::try_from(self.next_ordinal).unwrap_or(usize::MAX),
            insert_only: std::mem::take(&mut self.insert_only),
        };
        self.resident_batch = TxnBatchSize::default();
        self.resident_from_spill_allowance = false;
        self.next_ordinal = 0;
        source
    }

    fn cleanup(&mut self) {
        self.release_resident();
        for run in self.runs.drain(..) {
            run.close_reader();
        }
        self.next_ordinal = 0;
    }

    fn release_resident(&mut self) {
        self.resident = Vec::new();
        self.resident_index.take();
        self.resident_charge = None;
        self.resident_batch = TxnBatchSize::default();
        self.resident_from_spill_allowance = false;
    }
}

impl Drop for TransactionWriteSet {
    fn drop(&mut self) {
        self.cleanup();
    }
}

/// A family ID that no column family gets.
const UNKNOWN_FAMILY: u32 = u32::MAX;

/// Reopenable source transferred to the event-loop thread for commit.
#[derive(Debug)]
pub(crate) struct TransactionOpSource {
    runs: Vec<SpillRun>,
    resident: Vec<OrdinalOp>,
    _resident_charge: Option<Box<ResourceReservation>>,
    /// The pool charge for the assertions submitted with this source.
    assertion_charge: Option<Box<ResourceReservation>>,
    /// The one column family of the transaction, or [`UNKNOWN_FAMILY`] when
    /// its owner did not say. A plain `u32` keeps `RuntimeMsg` small.
    family: u32,
    op_count: usize,
    insert_only: bool,
}

impl TransactionOpSource {
    pub(crate) fn set_family(&mut self, cf_id: u32) {
        self.family = cf_id;
    }

    pub(crate) fn family(&self) -> Option<u32> {
        (self.family != UNKNOWN_FAMILY).then_some(self.family)
    }

    /// Keep the charge for the commit's assertions as long as the source, so
    /// a caller that times out does not release it under a pending check.
    pub(crate) fn own_assertion_charge(&mut self, charge: Option<ResourceReservation>) {
        self.assertion_charge = charge.map(Box::new);
    }

    pub(crate) fn owns_assertion_charge(&self) -> bool {
        self.assertion_charge.is_some()
    }

    pub(crate) fn has_insert_only(&self) -> bool {
        self.insert_only
    }

    /// Proportional ceiling for one streamed pass. Actual allocations below
    /// are reserved individually and Bytes clones retain their own charge.
    /// The range walk keeps only indices on a fixed stack, never ancestor
    /// key buffers. The source's resident intents remain separately owned.
    pub(crate) fn streaming_memory_bound(&self) -> MidgeResult<usize> {
        self.max_operation_bytes()
            .checked_mul(8)
            .and_then(|bytes| bytes.checked_add(128 * 1024))
            .ok_or_else(|| {
                MidgeError::resource_limit(
                    ResourceLimitReason::OverCapacity,
                    "spill streaming memory bound overflow".into(),
                )
            })
    }

    fn max_operation_bytes(&self) -> usize {
        self.runs
            .iter()
            .map(|run| run.max_operation_bytes)
            .chain(self.resident.iter().map(|entry| op_heap_bytes(&entry.op)))
            .max()
            .unwrap_or(0)
    }

    /// The worker can still own its row when the caller decodes the next.
    /// Reserve both decoder frames and encoder capacity before allocating
    /// sequences. Decoded Bytes draw on a sub-budget inside this charge.
    pub(crate) fn reserve_append_workspace(
        &self,
        wal: &ResourceBudget,
    ) -> MidgeResult<(ResourceReservation, ResourceBudget)> {
        // Only range-index nodes may repeat a key from another row. The
        // worker always holds a data row, possibly from a different run.
        let mut worker_row = 0;
        let mut decoder = 0;
        for run in &self.runs {
            worker_row = worker_row.max(run.max_operation_bytes);
            // Checking the sparse index compares two adjacent keys. A single
            // row has one index key, and no other row to decode.
            decoder = decoder.max(if self.op_count == 1 {
                run.max_key_bytes
            } else {
                run.max_operation_bytes
                    .max(run.max_key_bytes.saturating_mul(2))
            });
            if run.range_count != 0 {
                decoder = decoder.max(run.frame_limit);
            }
        }
        let decode_bytes = worker_row.saturating_add(decoder).saturating_add(64 * 1024);
        let append_bytes = self
            .max_operation_bytes()
            .saturating_add(128)
            .saturating_mul(2)
            .saturating_add(decode_bytes);
        let reservation = wal.reserve(append_bytes, "spill WAL append workspace")?;
        Ok((reservation, ResourceBudget::new(decode_bytes)))
    }

    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.op_count
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.op_count == 0
    }

    pub(crate) fn for_each<F>(&self, mut visitor: F) -> MidgeResult<()>
    where
        F: FnMut(u64, TransactionOp) -> MidgeResult<()>,
    {
        self.for_each_bounded(None, &mut visitor)
    }

    pub(crate) fn for_each_bounded<F>(
        &self,
        budget: Option<&ResourceBudget>,
        mut visitor: F,
    ) -> MidgeResult<()>
    where
        F: FnMut(u64, TransactionOp) -> MidgeResult<()>,
    {
        for run in &self.runs {
            format::for_each_run_ordinal_bounded(run, budget, |ordinal_op| {
                visitor(ordinal_op.ordinal, ordinal_op.op)
            })?;
        }
        let mut resident = self.resident.iter().collect::<Vec<_>>();
        resident.sort_unstable_by_key(|entry| entry.ordinal);
        for ordinal_op in resident {
            visitor(ordinal_op.ordinal, ordinal_op.op.clone())?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn latest_before(
        &self,
        ordinal: u64,
        key: &[u8],
    ) -> MidgeResult<Option<IntentLookup>> {
        self.latest_before_bounded(ordinal, key, None)
    }

    pub(crate) fn latest_before_bounded(
        &self,
        ordinal: u64,
        key: &[u8],
        budget: Option<&ResourceBudget>,
    ) -> MidgeResult<Option<IntentLookup>> {
        let mut latest = None;
        for run in &self.runs {
            format::lookup_run_key_bounded(run, key, ordinal, &mut latest, budget)?;
        }
        for candidate in &self.resident {
            if candidate.ordinal < ordinal {
                consider_lookup(candidate, key, &mut latest);
            }
        }
        Ok(latest.map(|(_, lookup)| lookup))
    }

    pub(crate) fn touched_cf_ids(
        &self,
    ) -> MidgeResult<Vec<cntryl_midge_core::types::ColumnFamilyId>> {
        let mut cfs = Vec::new();
        self.for_each(|_, op| {
            let cf_id = op_cf_id(&op);
            if !cfs.contains(&cf_id) {
                cfs.push(cf_id);
            }
            Ok(())
        })?;
        Ok(cfs)
    }
}

impl Drop for TransactionOpSource {
    fn drop(&mut self) {
        for run in self.runs.drain(..) {
            run.close_reader();
        }
    }
}

fn is_run_id(id: &str, width: usize) -> bool {
    id.len() == width && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Match the transaction and run numbers emitted by `write_run_with_reader_cache`.
fn is_spill_file(name: &str) -> bool {
    let name = name.strip_suffix(".tmp").unwrap_or(name);
    name.strip_suffix(".run")
        .or_else(|| name.strip_suffix(".ranges"))
        .and_then(|stem| stem.split_once('-'))
        .is_some_and(|(txn, run)| is_run_id(txn, 16) && is_run_id(run, 8))
}

/// Ordered queries write numbered runs under a private query directory.
/// Remove an entire directory only if every child was accounted for.
fn cleanup_ordered_runs(root: &dyn Fs, dir: &FsPath) -> cntryl_midge_core::io::FsResult<()> {
    let mut keep_parent = false;
    for query in root.list_dir(dir)? {
        if !query.is_dir
            || (query.name.parse::<u64>().is_err() && uuid::Uuid::parse_str(&query.name).is_err())
        {
            keep_parent = true;
            continue;
        }
        let path = FsPath::new(format!("{dir}/{}", query.name));
        let mut keep_query = false;
        for entry in root.list_dir(&path)? {
            if !entry.is_dir
                && entry
                    .name
                    .strip_suffix(".run")
                    .is_some_and(|id| is_run_id(id, 16))
            {
                root.remove_file(&FsPath::new(format!("{path}/{}", entry.name)))?;
            } else {
                keep_query = true;
            }
        }
        if keep_query {
            keep_parent = true;
        } else {
            root.remove_dir_all(&path)?;
        }
    }
    if !keep_parent {
        root.remove_dir_all(dir)?;
    }
    Ok(())
}

/// Remove only spill runs a previous process could have written (#1357, #1390).
pub(crate) fn cleanup_orphaned_runs(root: &dyn Fs) -> MidgeResult<()> {
    let ignore_missing = |result| match result {
        Ok(()) | Err(FsError::NotFound(_)) => Ok(()),
        Err(error) => Err(FsError::into_midge(error)),
    };
    let entries = match root.list_dir(&FsPath::new(SPILL_DIR)) {
        Ok(entries) => entries,
        Err(FsError::NotFound(_)) => return Ok(()),
        Err(error) => return Err(error.into_midge()),
    };
    for entry in entries {
        if entry.is_dir && entry.name == ORDERED_SCRATCH_DIR {
            ignore_missing(cleanup_ordered_runs(root, &spill_path(&entry.name)))?;
        } else if !entry.is_dir && is_spill_file(&entry.name) {
            ignore_missing(root.remove_file(&spill_path(&entry.name)))?;
        }
    }
    Ok(())
}

fn consider_lookup(ordinal_op: &OrdinalOp, key: &[u8], latest: &mut Option<(u64, IntentLookup)>) {
    let lookup = match &ordinal_op.op {
        TransactionOp::Put {
            key: candidate,
            value,
            ..
        } if candidate.as_ref() == key => Some(IntentLookup::Present(value.clone())),
        TransactionOp::Delete { key: candidate, .. } if candidate.as_ref() == key => {
            Some(IntentLookup::Deleted)
        }
        TransactionOp::DeleteRange {
            start_key, end_key, ..
        } if key >= start_key.as_ref() && key < end_key.as_ref() => Some(IntentLookup::Deleted),
        _ => None,
    };
    if let Some(lookup) = lookup {
        if latest
            .as_ref()
            .is_none_or(|(ordinal, _)| ordinal_op.ordinal > *ordinal)
        {
            *latest = Some((ordinal_op.ordinal, lookup));
        }
    }
}

pub(crate) fn op_cf_id(op: &TransactionOp) -> cntryl_midge_core::types::ColumnFamilyId {
    match op {
        TransactionOp::Put { cf_id, .. }
        | TransactionOp::Delete { cf_id, .. }
        | TransactionOp::DeleteRange { cf_id, .. } => *cf_id,
    }
}

fn op_primary_key(op: &TransactionOp) -> &[u8] {
    match op {
        TransactionOp::Put { key, .. } | TransactionOp::Delete { key, .. } => key.as_ref(),
        TransactionOp::DeleteRange { start_key, .. } => start_key.as_ref(),
    }
}

pub(super) fn op_primary_key_bytes(op: &TransactionOp) -> Bytes {
    match op {
        TransactionOp::Put { key, .. } | TransactionOp::Delete { key, .. } => key.clone(),
        TransactionOp::DeleteRange { start_key, .. } => start_key.clone(),
    }
}

fn op_heap_bytes(op: &TransactionOp) -> usize {
    match op {
        TransactionOp::Put { key, value, .. } => key.len().saturating_add(value.len()),
        TransactionOp::Delete { key, .. } => key.len(),
        TransactionOp::DeleteRange {
            start_key, end_key, ..
        } => start_key.len().saturating_add(end_key.len()),
    }
}

#[cfg(test)]
mod tests;
