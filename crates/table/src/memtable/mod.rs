//! Ordered in-memory state shared by the WAL recovery and SST publication layers.
//!
//! This module owns the concrete skiplist memtable and its conservative encoded
//! bounds.

pub(crate) mod range_tombstone_index;
mod rebuild;
#[doc(hidden)]
pub mod size_bound;
pub(crate) mod skiplist;

/// Validated memory allocations used by the memtable and transaction writer.
#[derive(Debug, Clone)]
pub struct MemtableConfig {
    pub size_limit: usize,
    pub flush_threshold: usize,
    pub transaction_pool_size: usize,
}

/// Caller overrides are kept separate from derived allocations until build.
#[derive(Debug, Clone, Default)]
pub struct MemtableConfigInput {
    pub size_limit: Option<usize>,
    pub flush_threshold: Option<usize>,
    pub transaction_pool_size: Option<usize>,
}

/// Raw skiplist access for this crate's benchmark harnesses only.
#[cfg(feature = "internal-testing")]
#[doc(hidden)]
pub mod bench {
    pub use super::skiplist::SkipList;

    /// Conservative staging bound for a fresh transaction of uniform point writes.
    #[must_use]
    pub fn point_flush_staging_bytes(points: usize, key_len: usize, value_len: usize) -> u64 {
        super::size_bound::flush_staging_bytes(super::size_bound::FIXED_SST_BYTES.saturating_add(
            super::size_bound::point_bytes(key_len, value_len).saturating_mul(points),
        ))
    }
}

pub use rebuild::RebuildPlan;

use crate::memtable::range_tombstone_index::FragmentedRangeTombstones;
use crate::memtable::skiplist::{OpType, SkipList};
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use cntryl_midge_core::common::resource_budget::ResourceReservation;
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use cntryl_midge_core::types::{EntryType, KeyState, RangeTombstone};
use parking_lot::{Mutex, RwLock};
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};

/// The SST entry type for a memtable version.
///
/// Spelled out rather than reusing the encoded byte, so the two numbering
/// schemes are never conflated.
#[must_use]
pub fn entry_type_of(op: OpType) -> EntryType {
    match op {
        OpType::Put => EntryType::Put,
        OpType::Delete => EntryType::Delete,
    }
}

#[cfg(any(test, feature = "internal-testing"))]
type MemtableEntryWithMeta = (Vec<u8>, Option<Vec<u8>>, u64, Option<u64>, EntryType);

/// SkipList-based Memtable (lock-free, MVCC-aware)
pub struct SkipListMemtable {
    skiplist: Arc<SkipList>,
    size_bytes: std::sync::atomic::AtomicUsize,
    encoded_size_bound: std::sync::atomic::AtomicUsize,
    range_tombstone_count: std::sync::atomic::AtomicUsize,
    /// Append-only: the index cache below treats `built_for == count` as
    /// "built from exactly these tombstones", which holds only while nothing
    /// removes or reorders entries.
    range_tombstones: RwLock<Vec<RangeTombstone>>,
    /// Fragmented view of `range_tombstones` for point lookups, rebuilt lazily
    /// after the next `delete_range` (#921). Readers load it without locking.
    range_tombstone_index: ArcSwapOption<TombstoneIndexCache>,
    /// Tombstone entries inspected by covering lookups, so tests can pin the
    /// lookup cost (#921).
    #[cfg(test)]
    tombstones_examined: std::sync::atomic::AtomicUsize,
    /// Outlives publication when a snapshot still owns the retired table.
    retired_charge: OnceLock<ResourceReservation>,
    memory_charge: Mutex<Option<ResourceReservation>>,
    /// Only the engine's single writer asks whether a rebuild pays.
    last_walk: Mutex<Option<rebuild::LastWalk>>,
}

/// The fragmented index for a tombstone count; `index` is `None` when the
/// tombstones nest too deeply for the index's memory bound, in which case
/// lookups keep scanning linearly until the next `delete_range`.
struct TombstoneIndexCache {
    built_for: usize,
    index: Option<FragmentedRangeTombstones>,
}

/// A scan whose visible rows need no merge or range coverage checks.
pub struct SingleSourceRows {
    cursor: skiplist::cursor::VisibleCursor,
    read_time_millis: u64,
    // Retain the table's memory charge for as long as the cursor is live.
    _table: Arc<SkipListMemtable>,
}

impl SingleSourceRows {
    /// Borrow the stable key and retain just the value. The caller may run
    /// arbitrary code or trigger reclamation after the version guard drops.
    fn next_for_fold(&mut self) -> Option<(&[u8], Bytes)> {
        self.cursor.next_live(self.read_time_millis, |key, value| {
            (key.as_ref(), value.clone())
        })
    }

    /// Fold at most `limit` live rows in cursor order. `before_row` runs ahead
    /// of each `step`, so the caller can refuse a row it may no longer expose.
    /// The key and value slices are valid only during that call.
    ///
    /// # Errors
    /// Returns the first error from `before_row` or `step`.
    pub fn try_fold_visible<A, E>(
        mut self,
        limit: Option<usize>,
        init: A,
        mut before_row: impl FnMut() -> Result<(), E>,
        mut step: impl FnMut(A, &[u8], &[u8]) -> Result<ControlFlow<A, A>, E>,
    ) -> Result<A, E> {
        let mut state = init;
        let mut folded = 0;
        while limit != Some(folded) {
            let Some((key, value)) = self.next_for_fold() else {
                break;
            };
            before_row()?;
            match step(state, key, &value)? {
                ControlFlow::Continue(next) => state = next,
                ControlFlow::Break(done) => return Ok(done),
            }
            folded += 1;
        }
        Ok(state)
    }

    /// Count live keys without cloning either part of the row. The count is
    /// bounded by the number of distinct nodes in this in-memory list.
    #[must_use]
    pub fn count_visible(mut self, limit: Option<usize>) -> usize {
        let mut count = 0;
        while limit != Some(count)
            && self
                .cursor
                .next_live(self.read_time_millis, |_, _| ())
                .is_some()
        {
            count += 1;
        }
        count
    }
}

impl Iterator for SingleSourceRows {
    type Item = (Bytes, Bytes);

    fn next(&mut self) -> Option<Self::Item> {
        self.cursor.next_live(self.read_time_millis, |key, value| {
            (key.clone(), value.clone())
        })
    }
}

impl SkipListMemtable {
    #[must_use]
    pub fn new() -> Self {
        Self::with_skiplist(SkipList::new())
    }

    /// Build a table for an engine that keeps its data in memory.
    #[must_use]
    pub fn with_version_reclamation() -> Self {
        Self::with_skiplist(SkipList::new().with_version_reclamation())
    }

    fn with_skiplist(skiplist: SkipList) -> Self {
        Self {
            skiplist: Arc::new(skiplist),
            size_bytes: std::sync::atomic::AtomicUsize::new(0),
            encoded_size_bound: std::sync::atomic::AtomicUsize::new(
                crate::memtable::size_bound::FIXED_SST_BYTES,
            ),
            range_tombstone_count: std::sync::atomic::AtomicUsize::new(0),
            range_tombstones: RwLock::new(Vec::new()),
            range_tombstone_index: ArcSwapOption::empty(),
            #[cfg(test)]
            tombstones_examined: std::sync::atomic::AtomicUsize::new(0),
            retired_charge: OnceLock::new(),
            memory_charge: Mutex::new(None),
            last_walk: Mutex::new(None),
        }
    }

    /// Keep a retired generation accounted until its last owner drops it.
    pub fn retain_retired_charge(&self, charge: ResourceReservation) {
        let result = self.retired_charge.set(charge);
        debug_assert!(result.is_ok(), "memtable retired more than once");
    }

    /// Upper bound for inserting a point version and, if absent, its key.
    #[must_use]
    pub fn point_growth_bound(key_len: usize, value_len: usize) -> usize {
        SkipList::point_growth_bound(key_len, value_len)
    }

    /// Upper bound for a burst of new range tombstones and their vector growth.
    #[must_use]
    pub fn range_growth_bound(&self, count: usize, endpoint_bytes: usize) -> usize {
        if count == 0 {
            return 0;
        }
        endpoint_bytes.saturating_add(
            self.range_tombstones
                .read()
                .capacity()
                .saturating_add(count.saturating_mul(4))
                .saturating_mul(std::mem::size_of::<RangeTombstone>()),
        )
    }

    /// Settle a pre-admitted write. Multiple detached units can update the
    /// same table. Each permit transfers at most its own bytes, and the table's
    /// already retained charge is subtracted under the same lock.
    pub fn retain_applied_memory(&self, mut admitted: ResourceReservation) {
        let mut retained = self.memory_charge.lock();
        let previously_held = retained.as_ref().map_or(0, ResourceReservation::bytes);
        let appended = self
            .size_bytes()
            .saturating_sub(previously_held)
            .min(admitted.bytes());
        admitted
            .resize(appended, "settled memtable bytes")
            .expect("shrinking admitted memory");
        if let Some(retained) = &mut *retained {
            retained.merge(admitted).expect("memtable uses one pool");
        } else if appended > 0 {
            *retained = Some(admitted);
        }
    }

    /// End startup accounting after replay and all workers have drained.
    /// The runtime must charge the retained table before opening admission.
    pub fn release_memory_after_replay(&self) {
        drop(self.memory_charge.lock().take());
    }

    /// Reclaim point versions older than the version visible at `horizon`.
    /// The engine must provide a nondecreasing horizon no newer than any
    /// current or future reader of this table.
    pub fn reclaim_versions(&self, horizon: u64) -> usize {
        let freed = self.skiplist.reclaim_versions(horizon);
        if freed > 0 {
            if let Some(charge) = self.memory_charge.lock().as_mut() {
                charge
                    .resize(charge.bytes().min(self.size_bytes()), "reclaimed memtable")
                    .expect("shrinking admitted memory");
            }
        }
        freed
    }

    #[cfg(test)]
    pub(crate) fn tombstones_examined(&self) -> usize {
        self.tombstones_examined
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Skiplist nodes visited by range scans over this memtable (#920) and by
    /// version reclamation (#1359).
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn scan_nodes_visited(&self) -> usize {
        self.skiplist.nodes_visited()
    }

    #[must_use]
    pub fn contains_key_sequence(&self, key: &[u8], sequence: u64) -> bool {
        self.skiplist.contains_sequence(key, sequence)
    }

    pub fn encoded_size_upper_bound(&self) -> usize {
        self.encoded_size_bound
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn add_encoded_size_bound(&self, bytes: usize) {
        let _ = self.encoded_size_bound.try_update(
            std::sync::atomic::Ordering::Release,
            std::sync::atomic::Ordering::Relaxed,
            |current| Some(current.saturating_add(bytes)),
        );
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn is_expired(expiration: Option<u64>) -> bool {
        Self::is_expired_at(expiration, Self::current_time_millis())
    }

    #[cfg(any(test, feature = "internal-testing"))]
    fn current_time_millis() -> u64 {
        cntryl_midge_core::common::time::unix_time_millis()
    }

    fn is_expired_at(expiration: Option<u64>, now_millis: u64) -> bool {
        cntryl_midge_core::common::time::is_expired_at(expiration, now_millis)
    }

    pub fn visit_frozen_versions(
        &self,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
        mut visit: impl FnMut(&[u8], Option<&[u8]>, u64, Option<u64>, OpType) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        self.visit_frozen_version_handles(budget, |key, value, sequence, expiration, op| {
            visit(key, value.map(AsRef::as_ref), sequence, expiration, op)
        })
    }

    /// Visit frozen rows with shared handles so verification can retain
    /// references without copying their payloads.
    ///
    /// # Errors
    /// Returns a memory reservation error or the visitor's error.
    #[doc(hidden)]
    pub fn visit_frozen_version_handles(
        &self,
        budget: &cntryl_midge_core::common::resource_budget::ResourceBudget,
        visit: impl FnMut(&Bytes, Option<&Bytes>, u64, Option<u64>, OpType) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        self.skiplist.visit_versions(budget, visit)
    }

    pub fn visit_frozen_ranges(
        &self,
        mut visit: impl FnMut(&RangeTombstone) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        for range in self.range_tombstones.read().iter() {
            visit(range)?;
        }
        Ok(())
    }

    /// Iterate over all entries in the memtable.
    ///
    /// Returns every version in sorted key order and newest-first sequence
    /// order per key so flush/compaction paths can preserve metadata exactly.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn iter_all_with_meta(&self) -> Vec<MemtableEntryWithMeta> {
        self.skiplist
            .drain_with_meta_with_exp()
            .into_iter()
            .map(|(key, value, seq, _, exp, op)| {
                (
                    key.to_vec(),
                    value.map(|vb| vb.to_vec()),
                    seq,
                    exp,
                    entry_type_of(op),
                )
            })
            .collect()
    }

    /// Iterate over all entries in the memtable.
    /// Returns (key, value, sequence) tuples in sorted order.
    #[must_use]
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn iter_all(&self) -> Vec<(Vec<u8>, Option<Vec<u8>>, u64)> {
        self.iter_all_with_meta()
            .into_iter()
            .map(|(key, value, seq, _, _)| (key, value, seq))
            .collect()
    }

    /// Get visible value at or before `snapshot_seq` (respecting expirations).
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot service the lookup.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn get_at_seq(&self, key: &[u8], snapshot_seq: u64) -> MidgeResult<Option<Vec<u8>>> {
        let visible = self.skiplist.get_visible_with_exp(key, snapshot_seq);

        Ok(match visible {
            Some(Some((bytes, exp))) => {
                if Self::is_expired(exp) {
                    None
                } else {
                    Some(bytes.to_vec())
                }
            }
            Some(None) | None => None,
        })
    }

    /// Get key state at a specific snapshot sequence.
    ///
    /// Expired visible values are surfaced as tombstones so older versions do
    /// not reappear through lower layers during snapshot reads.
    /// Get the full presence state for a key at `snapshot_seq`.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot service the lookup.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn get_key_state_at(&self, key: &[u8], snapshot_seq: u64) -> MidgeResult<KeyState> {
        self.get_key_state_at_with_time(key, snapshot_seq, Self::current_time_millis())
    }

    /// Get key state using the caller's fixed snapshot clock.
    // Benchmarks exercise this precise lookup, but the library-only dead-code
    // gate cannot see their external use.
    #[allow(dead_code)]
    pub fn get_key_state_at_with_time(
        &self,
        key: &[u8],
        snapshot_seq: u64,
        now_millis: u64,
    ) -> MidgeResult<KeyState> {
        Ok(Self::normalize_expired_state(
            self.get_raw_key_state_at(key, snapshot_seq),
            now_millis,
        ))
    }

    pub fn get_raw_key_state_at(&self, key: &[u8], snapshot_seq: u64) -> KeyState {
        self.skiplist
            .get_visible_entry_with_exp(key, snapshot_seq)
            .map_or(KeyState::Absent, |entry| {
                match (entry.value, entry.is_tombstone) {
                    (_, true) | (None, _) => KeyState::Tombstone(entry.seq),
                    (Some(value), false) => {
                        KeyState::Value(value, entry.seq, entry.expiration, entry_type_of(entry.op))
                    }
                }
            })
    }

    fn normalize_expired_state(state: KeyState, now_millis: u64) -> KeyState {
        match state {
            KeyState::Value(_, sequence, expiration, _)
                if Self::is_expired_at(expiration, now_millis) =>
            {
                KeyState::Tombstone(sequence)
            }
            other => other,
        }
    }

    /// Get value as Bytes (zero-copy, for performance-critical paths).
    ///
    /// Returns Bytes instead of `Vec<u8>`, avoiding allocation for callers
    /// that can work with the Arc-based Bytes type.
    /// Get the latest visible value as `Bytes`.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot service the lookup.
    #[cfg(any(test, feature = "internal-testing"))]
    pub fn get_bytes(&self, key: &[u8]) -> MidgeResult<Option<Bytes>> {
        let visible = self.skiplist.get_visible_with_exp(key, u64::MAX);

        Ok(match visible {
            Some(Some((bytes, exp))) => {
                if Self::is_expired(exp) {
                    None
                } else {
                    Some(bytes)
                }
            }
            Some(None) | None => None,
        })
    }

    /// Get value at sequence as Bytes (zero-copy, for snapshot reads).
    /// Get the visible value at `snapshot_seq` as `Bytes`.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot service the lookup.
    #[cfg(test)]
    pub fn get_bytes_at_seq(&self, key: &[u8], snapshot_seq: u64) -> MidgeResult<Option<Bytes>> {
        let visible = self.skiplist.get_visible_with_exp(key, snapshot_seq);

        Ok(match visible {
            Some(Some((bytes, exp))) => {
                if Self::is_expired(exp) {
                    None
                } else {
                    Some(bytes)
                }
            }
            Some(None) | None => None,
        })
    }

    /// Scan visible key state in `[start, end)` at the provided snapshot sequence.
    ///
    /// Expired visible values are surfaced as tombstones so they suppress older
    /// values during cross-layer merges.
    /// Scan the key-state view across a range at `snapshot_seq`.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot service the scan.
    #[cfg(test)]
    pub fn range_state_at(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
    ) -> Vec<(Vec<u8>, KeyState)> {
        self.range_state_at_with_time(start, end, snapshot_seq, Self::current_time_millis())
    }

    /// Scan key state using the caller's fixed snapshot clock.
    pub fn range_state_at_with_time(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
        now_millis: u64,
    ) -> Vec<(Vec<u8>, KeyState)> {
        self.range_raw_state_at(start, end, snapshot_seq)
            .into_iter()
            .map(|(key, state)| (key, Self::normalize_expired_state(state, now_millis)))
            .collect()
    }

    pub fn range_raw_state_at(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
    ) -> Vec<(Vec<u8>, KeyState)> {
        self.range_state_cursor(start, end, snapshot_seq, false)
            .map(|(key, state)| (key.to_vec(), state))
            .collect()
    }

    /// Yield live rows when this table is the only source. With other
    /// sources, dropping a point tombstone or an expired version here could
    /// expose an older value. Ranges require the snapshot's coverage sweep.
    /// The caller must keep the published snapshot sequence pinned while
    /// iterating so reclamation retains all versions visible to the reader.
    pub fn single_source_rows(
        self: &Arc<Self>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
        read_time_millis: u64,
        reverse: bool,
    ) -> Option<SingleSourceRows> {
        if self
            .range_tombstone_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
        {
            return None;
        }
        Some(SingleSourceRows {
            cursor: self
                .skiplist
                .visible_cursor(start, end, snapshot_seq, reverse),
            read_time_millis,
            _table: Arc::clone(self),
        })
    }

    /// Lazily yield `(key, state)` visible at `snapshot_seq` in `[start, end)`,
    /// forward or reverse; a scan's cost follows the rows it takes (#920).
    pub fn range_state_cursor(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        snapshot_seq: u64,
        reverse: bool,
    ) -> impl Iterator<Item = (Bytes, KeyState)> + Send + 'static {
        self.skiplist
            .visible_cursor(start, end, snapshot_seq, reverse)
            .map(|(key, value, seq, is_tombstone, exp, op)| {
                let state = match (value, is_tombstone) {
                    (_, true) | (None, _) => KeyState::Tombstone(seq),
                    (Some(value), false) => KeyState::Value(value, seq, exp, entry_type_of(op)),
                };
                (key, state)
            })
    }

    /// Put with explicit sequence and optional expiration (Unix millis)
    /// Insert or update a value using an explicit sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot record the write.
    pub fn put_with_seq(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        seq: u64,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        self.put_bytes_with_seq(Bytes::from(key), Bytes::from(value), seq, expiration)
    }

    /// Put with explicit sequence, accepting pre-allocated Bytes (zero-copy fast path).
    /// Insert or update a `Bytes` value using an explicit sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot record the write.
    pub fn put_bytes_with_seq(
        &self,
        key: Bytes,
        value: Bytes,
        seq: u64,
        expiration: Option<u64>,
    ) -> MidgeResult<()> {
        let encoded_delta = crate::memtable::size_bound::point_bytes(key.len(), value.len());
        if !self
            .skiplist
            .upsert_exp(key, Some(value), seq, expiration, OpType::Put)
        {
            return Err(MidgeError::Corruption(format!(
                "duplicate memtable key/sequence pair at sequence {seq}"
            )));
        }
        self.add_encoded_size_bound(encoded_delta);
        Ok(())
    }

    /// Delete with explicit sequence (tombstone)
    /// Record a tombstone using an explicit sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot record the tombstone.
    pub fn delete_with_seq(&self, key: Vec<u8>, seq: u64) -> MidgeResult<()> {
        self.delete_bytes_with_seq(Bytes::from(key), seq)
    }

    /// Delete with explicit sequence, accepting pre-allocated Bytes (zero-copy fast path).
    /// Record a tombstone using an explicit sequence number and `Bytes` key.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot record the tombstone.
    pub fn delete_bytes_with_seq(&self, key: Bytes, seq: u64) -> MidgeResult<()> {
        let encoded_delta = crate::memtable::size_bound::point_bytes(key.len(), 0);
        if !self.skiplist.delete(key, seq) {
            return Err(MidgeError::Corruption(format!(
                "duplicate memtable key/sequence pair at sequence {seq}"
            )));
        }
        self.add_encoded_size_bound(encoded_delta);
        Ok(())
    }

    /// Delete range with explicit sequence [`start_key`, `end_key`)
    /// Record a range tombstone using an explicit sequence number.
    ///
    /// # Errors
    ///
    /// Returns an error when the underlying memtable cannot record the tombstone.
    pub fn delete_range_with_seq(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        seq: u64,
    ) -> MidgeResult<()> {
        if start_key >= end_key {
            return Ok(());
        }

        let mut range_tombstones = self.range_tombstones.write();
        let old_capacity = range_tombstones.capacity();
        range_tombstones.push(RangeTombstone::new(
            start_key.to_vec(),
            end_key.to_vec(),
            seq,
        ));
        let capacity_bytes = range_tombstones
            .capacity()
            .saturating_sub(old_capacity)
            .saturating_mul(std::mem::size_of::<RangeTombstone>());
        let size_delta = capacity_bytes
            .saturating_add(start_key.len())
            .saturating_add(end_key.len());
        self.size_bytes
            .fetch_add(size_delta, std::sync::atomic::Ordering::Relaxed);
        self.range_tombstone_count
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        drop(range_tombstones);
        self.add_encoded_size_bound(crate::memtable::size_bound::range_bytes(
            start_key.len(),
            end_key.len(),
        ));
        // Keep the estimate bounded by the tombstone itself. The range marker,
        // rather than one point tombstone per currently resident key, is the
        // durable representation.
        Ok(())
    }

    /// Return range tombstones visible at `snapshot_seq` in insertion order.
    #[must_use]
    pub fn range_tombstones_at(&self, snapshot_seq: u64) -> Vec<RangeTombstone> {
        if self
            .range_tombstone_count
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return Vec::new();
        }
        self.range_tombstones
            .read()
            .iter()
            .filter(|tombstone| snapshot_seq == u64::MAX || tombstone.seq <= snapshot_seq)
            .cloned()
            .collect()
    }

    /// The highest sequence of a range tombstone visible at `snapshot_seq`
    /// that covers `key`, without copying any tombstone. A point read only
    /// needs this maximum: a key is hidden when it is at least the key's own
    /// sequence (#495).
    #[must_use]
    pub fn max_covering_tombstone_seq(&self, key: &[u8], snapshot_seq: u64) -> Option<u64> {
        let count = self
            .range_tombstone_count
            .load(std::sync::atomic::Ordering::Acquire);
        if count == 0 {
            return None;
        }
        let cache = match self.range_tombstone_index.load_full() {
            Some(cache) if cache.built_for == count => cache,
            _ => self.rebuild_tombstone_index(),
        };
        if let Some(index) = &cache.index {
            #[cfg(test)]
            self.tombstones_examined
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return index.max_covering_seq(key, snapshot_seq);
        }
        let tombstones = self.range_tombstones.read();
        #[cfg(test)]
        self.tombstones_examined
            .fetch_add(tombstones.len(), std::sync::atomic::Ordering::Relaxed);
        max_covering_seq(tombstones.iter(), key, snapshot_seq)
    }

    /// Fragment the current tombstones and publish the result. Concurrent
    /// readers may build the same index twice; either copy is correct.
    fn rebuild_tombstone_index(&self) -> Arc<TombstoneIndexCache> {
        let tombstones = self.range_tombstones.read();
        let cache = Arc::new(TombstoneIndexCache {
            built_for: tombstones.len(),
            index: FragmentedRangeTombstones::build(&tombstones),
        });
        drop(tombstones);
        self.range_tombstone_index.store(Some(Arc::clone(&cache)));
        cache
    }

    /// Return all range tombstones for flush/compaction publication.
    #[cfg(any(test, feature = "internal-testing"))]
    #[must_use]
    pub fn range_tombstones(&self) -> Vec<RangeTombstone> {
        if self
            .range_tombstone_count
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return Vec::new();
        }
        self.range_tombstones.read().clone()
    }

    /// Resident bytes of the range tombstones alone. A flush writes them into
    /// one block that every reader of the file has to hold.
    #[must_use]
    pub fn range_tombstone_bytes(&self) -> usize {
        self.size_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Return the conservatively accounted resident bytes retained by this
    /// memtable.
    #[must_use]
    pub fn size_bytes(&self) -> usize {
        self.skiplist
            .retained_bytes()
            .saturating_add(self.range_tombstone_bytes())
    }
}

impl Default for SkipListMemtable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "internal-testing"))]
impl SkipListMemtable {
    pub fn get(&self, key: &[u8]) -> MidgeResult<Option<Vec<u8>>> {
        let visible = self.skiplist.get_visible_with_exp(key, u64::MAX);

        Ok(match visible {
            Some(Some((bytes, exp))) => {
                if Self::is_expired(exp) {
                    None
                } else {
                    Some(bytes.to_vec())
                }
            }
            Some(None) | None => None,
        })
    }
}

/// The highest sequence among `tombstones` visible at `snapshot_seq` that
/// cover `key`.
pub fn max_covering_seq<'a>(
    tombstones: impl IntoIterator<Item = &'a RangeTombstone>,
    key: &[u8],
    snapshot_seq: u64,
) -> Option<u64> {
    tombstones
        .into_iter()
        .filter(|tombstone| tombstone.visible_at(snapshot_seq) && tombstone.covers(key))
        .map(|tombstone| tombstone.seq)
        .max()
}

#[cfg(test)]
mod tests {
    use super::SkipListMemtable;
    use crate::MidgeError;
    use bytes::Bytes;
    use cntryl_midge_core::types::{EntryType, KeyState};
    use std::sync::Arc;

    #[test]
    fn should_allow_reclamation_while_a_fold_uses_the_selected_row() {
        // Arrange
        let table = Arc::new(SkipListMemtable::with_version_reclamation());
        table
            .put_with_seq(b"k".to_vec(), b"old".to_vec(), 1, None)
            .unwrap();
        table
            .put_with_seq(b"k".to_vec(), b"selected".to_vec(), 2, None)
            .unwrap();
        let mut rows = table.single_source_rows(None, None, 2, 0, false).unwrap();

        // Act
        let (key, value) = rows.next_for_fold().unwrap();
        table
            .put_with_seq(b"k".to_vec(), b"new".to_vec(), 3, None)
            .unwrap();
        let freed = table.reclaim_versions(2);

        // Assert
        assert!(freed > 0);
        assert_eq!(key, b"k");
        assert_eq!(value.as_ref(), b"selected");
        assert!(rows.next_for_fold().is_none());
    }

    #[test]
    fn should_visit_keys_for_reclamation_only_when_an_old_version_exists(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        const KEYS: u64 = 1_000;
        let table = SkipListMemtable::with_version_reclamation();
        for sequence in 1..=KEYS {
            table.put_with_seq(sequence.to_be_bytes().to_vec(), vec![1], sequence, None)?;
        }

        // Act: the horizon moves with every new key, then one key is overwritten
        // and another one is deleted.
        let new_keys_only = (1..=KEYS)
            .map(|horizon| table.reclaim_versions(horizon))
            .sum::<usize>();
        let visited_for_new_keys = table.scan_nodes_visited();
        table.put_with_seq(1_u64.to_be_bytes().to_vec(), vec![2], KEYS + 1, None)?;
        table.delete_bytes_with_seq(Bytes::copy_from_slice(&2_u64.to_be_bytes()), KEYS + 2)?;
        let first = table.reclaim_versions(KEYS + 1);
        let second = table.reclaim_versions(KEYS + 2);
        let visited_for_old_versions = table.scan_nodes_visited();
        let done = table.reclaim_versions(KEYS + 3);

        // Assert: each walk that can free something visits every key once.
        assert_eq!((new_keys_only, visited_for_new_keys), (0, 0));
        assert!(first > 0 && second > 0, "{first} and {second} bytes freed");
        assert_eq!(visited_for_old_versions as u64, 2 * KEYS);
        assert_eq!(done, 0);
        assert_eq!(table.scan_nodes_visited() as u64, 2 * KEYS);
        Ok(())
    }

    #[test]
    fn should_return_newest_visible_state_per_key_only_within_range(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange
        let memtable = SkipListMemtable::new();
        memtable.put_with_seq(b"a".to_vec(), b"before-range".to_vec(), 1, None)?;
        memtable.put_with_seq(b"b".to_vec(), b"old".to_vec(), 2, None)?;
        memtable.put_with_seq(b"b".to_vec(), b"new".to_vec(), 5, None)?;
        memtable.put_with_seq(b"c".to_vec(), b"live".to_vec(), 3, None)?;
        memtable.delete_bytes_with_seq(Bytes::from_static(b"c"), 6)?;
        memtable.put_with_seq(b"d".to_vec(), b"expired".to_vec(), 4, Some(10))?;
        memtable.put_with_seq(b"z".to_vec(), b"after-range".to_vec(), 7, None)?;

        // Act
        let latest = memtable.range_state_at_with_time(Some(b"b"), Some(b"z"), u64::MAX, 100);
        let at_seq_4 = memtable.range_state_at_with_time(Some(b"b"), Some(b"z"), 4, 100);

        // Assert
        assert_eq!(
            latest,
            vec![
                (
                    b"b".to_vec(),
                    KeyState::Value(Bytes::from_static(b"new"), 5, None, EntryType::Put)
                ),
                (b"c".to_vec(), KeyState::Tombstone(6)),
                (b"d".to_vec(), KeyState::Tombstone(4)),
            ]
        );
        assert_eq!(
            at_seq_4,
            vec![
                (
                    b"b".to_vec(),
                    KeyState::Value(Bytes::from_static(b"old"), 2, None, EntryType::Put)
                ),
                (
                    b"c".to_vec(),
                    KeyState::Value(Bytes::from_static(b"live"), 3, None, EntryType::Put)
                ),
                (b"d".to_vec(), KeyState::Tombstone(4)),
            ]
        );
        Ok(())
    }

    #[test]
    fn should_bound_the_flush_output_when_points_have_retained_versions_with_ranges() {
        // Arrange
        let memtable = SkipListMemtable::new();
        memtable
            .put_with_seq(b"key".to_vec(), vec![b'a'; 4096], 10, None)
            .expect("first version");
        memtable
            .put_with_seq(b"key".to_vec(), vec![b'b'; 8192], 11, Some(200))
            .expect("second version");
        memtable
            .delete_with_seq(b"removed".to_vec(), 12)
            .expect("point tombstone");
        memtable
            .delete_range_with_seq(b"start", b"stop", 13)
            .expect("range tombstone");
        let before_duplicate = memtable.encoded_size_upper_bound();
        let duplicate = memtable.put_with_seq(b"key".to_vec(), vec![b'c'; 16], 10, None);
        // Act
        let expected = memtable
            .iter_all_with_meta()
            .into_iter()
            .map(|(key, value, ..)| {
                crate::memtable::size_bound::point_bytes(
                    key.len(),
                    value.map_or(0, |value| value.len()),
                )
            })
            .chain(memtable.range_tombstones().iter().map(|range| {
                crate::memtable::size_bound::range_bytes(range.start.len(), range.end.len())
            }))
            .fold(
                crate::memtable::size_bound::FIXED_SST_BYTES,
                usize::saturating_add,
            );

        // Assert
        assert!(duplicate.is_err());
        assert_eq!(memtable.encoded_size_upper_bound(), before_duplicate);
        assert_eq!(memtable.encoded_size_upper_bound(), expected);
    }

    #[test]
    fn should_get_memtable_key_state_with_direct_lookup() {
        // Arrange
        let memtable = SkipListMemtable::new();
        memtable
            .put_with_seq(b"key".to_vec(), b"old".to_vec(), 10, None)
            .expect("put old value");
        memtable
            .put_with_seq(b"key".to_vec(), b"new".to_vec(), 20, None)
            .expect("put new value");

        // Act
        let at_15 = memtable.get_key_state_at(b"key", 15).expect("state at 15");
        let at_25 = memtable.get_key_state_at(b"key", 25).expect("state at 25");

        // Assert
        assert!(matches!(
            at_15,
            KeyState::Value(value, 10, None, EntryType::Put) if value == Bytes::from_static(b"old")
        ));
        assert!(matches!(
            at_25,
            KeyState::Value(value, 20, None, EntryType::Put) if value == Bytes::from_static(b"new")
        ));
    }

    #[test]
    fn should_get_memtable_tombstone_key_state_with_direct_lookup() {
        // Arrange
        let memtable = SkipListMemtable::new();
        memtable
            .put_with_seq(b"key".to_vec(), b"value".to_vec(), 10, None)
            .expect("put value");
        memtable
            .delete_with_seq(b"key".to_vec(), 20)
            .expect("delete value");

        // Act
        let before_delete = memtable
            .get_key_state_at(b"key", 15)
            .expect("state before delete");
        let after_delete = memtable
            .get_key_state_at(b"key", 25)
            .expect("state after delete");

        // Assert
        assert!(matches!(
            before_delete,
            KeyState::Value(value, 10, None, EntryType::Put) if value == Bytes::from_static(b"value")
        ));
        assert!(matches!(after_delete, KeyState::Tombstone(20)));
    }

    #[test]
    fn should_preserve_exact_size_when_duplicate_sequence_rejected() {
        // Arrange
        let memtable = SkipListMemtable::new();

        // Act
        memtable
            .put_bytes_with_seq(
                Bytes::from_static(b"key"),
                Bytes::from_static(b"value"),
                1,
                None,
            )
            .expect("first put");
        let after_put = memtable.size_bytes();
        let duplicate = memtable.put_bytes_with_seq(
            Bytes::from_static(b"key"),
            Bytes::from_static(b"other"),
            1,
            None,
        );
        memtable
            .delete_bytes_with_seq(Bytes::from_static(b"dead"), 2)
            .expect("delete");
        memtable
            .delete_range_with_seq(b"a", b"z", 3)
            .expect("range delete");

        // Assert
        assert!(after_put > 3 + 5);
        assert!(matches!(duplicate, Err(MidgeError::Corruption(_))));
        assert!(memtable.size_bytes() > after_put + 4 + 1 + 1);
    }

    #[test]
    fn should_grow_accounted_bytes_given_repeated_versions_of_same_key() {
        // Arrange
        let memtable = SkipListMemtable::new();
        let mut previous = 0;

        // Act
        for sequence in 1..=3 {
            memtable
                .put_bytes_with_seq(
                    Bytes::from_static(b"key"),
                    Bytes::from_static(b"v"),
                    sequence,
                    None,
                )
                .expect("version put");
            let current = memtable.size_bytes();
            assert!(current > previous);
            previous = current;
        }

        // Assert
        assert!(memtable.size_bytes() > 3 * (3 + 1));
    }

    #[test]
    fn should_never_expose_write_before_its_size_reservation() {
        // Arrange
        let memtable = Arc::new(SkipListMemtable::new());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let writer_memtable = Arc::clone(&memtable);
        let writer_barrier = Arc::clone(&barrier);
        let writer = std::thread::spawn(move || {
            writer_barrier.wait();
            writer_memtable
                .put_bytes_with_seq(
                    Bytes::from_static(b"visible-key"),
                    Bytes::from_static(b"visible-value"),
                    1,
                    None,
                )
                .expect("put visible value");
        });

        // Act
        barrier.wait();
        while memtable
            .get_bytes_at_seq(b"visible-key", u64::MAX)
            .expect("read memtable")
            .is_none()
        {
            std::hint::spin_loop();
        }

        // Assert
        assert!(memtable.size_bytes() >= b"visible-key".len() + b"visible-value".len() + 16);
        writer.join().expect("join writer");
    }

    #[test]
    fn should_return_max_covering_tombstone_seq_when_key_is_in_range(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange: three tombstones cover "cat"; one is above the snapshot.
        let memtable = SkipListMemtable::new();
        memtable.delete_range_with_seq(b"b", b"d", 4)?;
        memtable.delete_range_with_seq(b"c", b"e", 7)?;
        memtable.delete_range_with_seq(b"a", b"z", 12)?;
        memtable.delete_range_with_seq(b"x", b"y", 20)?;

        // Act
        let at_ten = memtable.max_covering_tombstone_seq(b"cat", 10);
        let unbounded = memtable.max_covering_tombstone_seq(b"cat", u64::MAX);
        let below_all = memtable.max_covering_tombstone_seq(b"cat", 3);
        let end_is_exclusive = memtable.max_covering_tombstone_seq(b"z", u64::MAX);

        // Assert
        assert_eq!(at_ten, Some(7));
        assert_eq!(unbounded, Some(12));
        assert_eq!(below_all, None);
        assert_eq!(end_is_exclusive, None);
        Ok(())
    }

    #[test]
    fn should_examine_few_tombstones_given_ten_thousand_disjoint_ranges_when_looking_up_cover(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange: one range per tenant, none overlapping (#921).
        let memtable = SkipListMemtable::new();
        for i in 0..10_000_u64 {
            let start = format!("tenant_{i:06}_a").into_bytes();
            let end = format!("tenant_{i:06}_z").into_bytes();
            memtable.delete_range_with_seq(&start, &end, i + 1)?;
        }

        // Act
        let covered = memtable.max_covering_tombstone_seq(b"tenant_004242_m", u64::MAX);
        let uncovered = memtable.max_covering_tombstone_seq(b"tenant_004242_zz", u64::MAX);

        // Assert: two lookups touch a handful of index entries, not 20,000.
        assert_eq!(covered, Some(4243));
        assert_eq!(uncovered, None);
        assert!(
            memtable.tombstones_examined() <= 8,
            "examined {} tombstone entries",
            memtable.tombstones_examined()
        );
        Ok(())
    }

    #[test]
    fn should_see_new_tombstone_given_cached_index_when_delete_range_follows_lookup(
    ) -> cntryl_midge_core::common::MidgeResult<()> {
        // Arrange: a lookup builds the index from one tombstone.
        let memtable = SkipListMemtable::new();
        memtable.delete_range_with_seq(b"a", b"c", 4)?;
        assert_eq!(memtable.max_covering_tombstone_seq(b"m", u64::MAX), None);

        // Act: a later range covers the key; the cached index is stale.
        memtable.delete_range_with_seq(b"k", b"p", 9)?;
        let covering = memtable.max_covering_tombstone_seq(b"m", u64::MAX);

        // Assert
        assert_eq!(covering, Some(9));
        Ok(())
    }

    #[test]
    fn should_return_no_covering_tombstone_when_memtable_has_none() {
        // Arrange
        let memtable = SkipListMemtable::new();

        // Act
        let covering = memtable.max_covering_tombstone_seq(b"key", u64::MAX);

        // Assert
        assert_eq!(covering, None);
    }
}
