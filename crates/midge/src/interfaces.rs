//! Interfaces for using Midge through a consumer-provided implementation.
//!
//! Generic callers use static dispatch; implementing these traits does not
//! require boxing an engine or transaction.

use cntryl_midge_core::common::ResourceLimitReason;
mod dynamic;
pub use dynamic::{DynEngine, DynTransaction, ErasedEngine};

use std::ops::ControlFlow;
use std::time::Duration;

use bytes::Bytes;

use crate::{
    ColumnFamilyHandle, ColumnFamilyId, ConflictPolicy, Engine, MidgeError, MidgeResult, Query,
    ScanIterator, Transaction, TransactionMode, WriteOptions, WriterState,
};

pub(crate) fn batch_result_buffer(len: usize) -> MidgeResult<Vec<Option<Bytes>>> {
    let mut result = Vec::new();
    result.try_reserve_exact(len).map_err(|_| {
        MidgeError::resource_limit(
            ResourceLimitReason::ReadMemory,
            "batch get result allocation".into(),
        )
    })?;
    Ok(result)
}

fn collect_point_reads(
    keys: &[&[u8]],
    mut get: impl FnMut(&[u8]) -> MidgeResult<Option<Bytes>>,
) -> MidgeResult<Vec<Option<Bytes>>> {
    let mut result = batch_result_buffer(keys.len())?;
    for key in keys {
        result.push(get(key)?);
    }
    Ok(result)
}

/// The values that a bounded batch read has accepted so far.
pub(crate) struct BoundedBatch {
    values: Vec<Option<Bytes>>,
    remaining: usize,
    largest: usize,
}

impl BoundedBatch {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            values: Vec::new(),
            remaining: max_bytes,
            largest: 0,
        }
    }

    /// Add the next value if the limit allows it. Returns whether the batch
    /// can take another one.
    pub(crate) fn push(&mut self, value: Option<Bytes>) -> MidgeResult<bool> {
        let bytes = value.as_ref().map_or(0, Bytes::len);
        if bytes > self.remaining && !self.values.is_empty() {
            return Ok(false);
        }
        self.values.try_reserve(1).map_err(|_| {
            MidgeError::resource_limit(
                ResourceLimitReason::ReadMemory,
                "batch get result allocation".into(),
            )
        })?;
        self.values.push(value);
        self.remaining = self.remaining.saturating_sub(bytes);
        self.largest = self.largest.max(bytes);
        Ok(self.remaining != 0)
    }

    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    /// How many more values fit if none is larger than those seen so far.
    pub(crate) fn expected_room(&self) -> usize {
        self.remaining / self.largest.max(1)
    }

    pub(crate) fn into_values(self) -> Vec<Option<Bytes>> {
        self.values
    }
}

fn collect_bounded_point_reads(
    keys: &[&[u8]],
    max_bytes: usize,
    mut get: impl FnMut(&[u8]) -> MidgeResult<Option<Bytes>>,
) -> MidgeResult<Vec<Option<Bytes>>> {
    let mut batch = BoundedBatch::new(max_bytes);
    for key in keys {
        if !batch.push(get(key)?)? {
            break;
        }
    }
    Ok(batch.into_values())
}

/// The operational interface of an open Midge engine.
///
/// [`Engine`] is the production implementation. Consumers can implement
/// this trait and [`TransactionApi`] to supply a test double without starting an
/// engine. Constructors, backup, verification, and metrics remain operations
/// of the concrete engine and their respective concrete types.
pub trait EngineApi {
    /// The transaction returned by this engine.
    type Transaction: TransactionApi;

    /// Find a column family by name.
    fn get_column_family(&self, name: &str) -> Option<ColumnFamilyHandle>;

    /// Start a transaction on a column family.
    ///
    /// # Errors
    /// Returns an error when the transaction cannot be started.
    fn begin_tx(
        &self,
        cf_id: ColumnFamilyId,
        mode: TransactionMode,
    ) -> MidgeResult<Self::Transaction>;
}

/// Administrative and durability operations for an open engine.
///
/// Consumers that only read and write data need implement only [`EngineApi`].
pub trait EngineAdministration: EngineApi {
    /// Create a column family.
    ///
    /// # Errors
    /// Returns an error when creation fails.
    fn create_column_family(&self, name: &str) -> MidgeResult<ColumnFamilyHandle>;

    /// Drop a column family without discarding unflushed committed data.
    ///
    /// # Errors
    /// Returns an error when the family cannot be dropped safely.
    fn drop_column_family(&self, cf_id: ColumnFamilyId) -> MidgeResult<()>;

    /// Drop a column family, allowing unflushed committed data to be discarded.
    ///
    /// # Errors
    /// Returns an error when the family cannot be dropped.
    fn drop_column_family_discarding_unflushed(&self, cf_id: ColumnFamilyId) -> MidgeResult<()>;

    /// List the current column families.
    ///
    /// # Errors
    /// Returns an error when the engine is unavailable.
    fn list_column_families(&self) -> MidgeResult<Vec<ColumnFamilyHandle>>;

    /// Flush a column family.
    ///
    /// # Errors
    /// Returns an error when the flush fails.
    fn flush_cf(&self, cf: &ColumnFamilyHandle) -> MidgeResult<()>;

    /// Request compaction of all column families.
    ///
    /// # Errors
    /// Returns an error when compaction cannot be requested.
    fn compact_all(&self) -> MidgeResult<()>;

    /// Return the latest cloud-durable sequence.
    ///
    /// # Errors
    /// Returns an error when cloud durability is unavailable.
    fn cloud_durable_sequence(&self) -> MidgeResult<u64>;

    /// Wait for a sequence to become cloud durable. A commit that skipped the
    /// WAL does so with the published flush that covers it.
    ///
    /// # Errors
    /// Returns an error when the wait cannot be completed.
    fn wait_cloud_durable(&self, sequence: u64, timeout: Duration) -> MidgeResult<bool>;

    /// Wait for a column family's write stall to clear.
    ///
    /// # Errors
    /// Returns an error when the wait cannot be completed.
    fn wait_for_write_stall_clear(
        &self,
        cf_id: ColumnFamilyId,
        timeout: Duration,
    ) -> MidgeResult<bool>;

    /// Whether the primary lease is healthy.
    fn is_primary_lease_healthy(&self) -> bool;

    /// Return the current writer handoff state.
    fn writer_state(&self) -> WriterState;

    /// Shut down the engine within the supplied timeout.
    ///
    /// # Errors
    /// Returns an error when shutdown fails or times out.
    fn shutdown(&mut self, timeout: Duration) -> MidgeResult<()>;
}

/// An isolated Midge transaction.
///
/// Commit and rollback consume the transaction, as on [`Transaction`].
pub trait TransactionApi: Sized {
    /// Add or replace a value.
    ///
    /// # Errors
    /// Returns an error when the write cannot be staged.
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>, ttl_seconds: Option<u64>) -> MidgeResult<()>;

    /// Delete a key.
    ///
    /// # Errors
    /// Returns an error when the deletion cannot be staged.
    fn delete(&mut self, key: Vec<u8>) -> MidgeResult<()>;

    /// Read a key, including this transaction's writes.
    ///
    /// # Errors
    /// Returns an error when the read fails.
    fn get(&self, key: &[u8]) -> MidgeResult<Option<Bytes>>;

    /// Read keys in input order, preserving duplicates and returning `None` for misses.
    ///
    /// # Errors
    /// Returns an error if any read fails or the result cannot be allocated.
    fn batch_get(&self, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
        collect_point_reads(keys, |key| self.get(key))
    }

    /// Read an input prefix with the value byte limit and progress rule of
    /// [`Transaction::batch_get_bounded`]. Resume at the returned vector's length.
    ///
    /// # Errors
    /// Returns an error if an attempted read fails or the result cannot be allocated.
    fn batch_get_bounded(
        &self,
        keys: &[&[u8]],
        max_bytes: usize,
    ) -> MidgeResult<Vec<Option<Bytes>>> {
        collect_bounded_point_reads(keys, max_bytes, |key| self.get(key))
    }

    /// Scan this transaction's snapshot, including its writes.
    ///
    /// # Errors
    /// Returns an error when the scan cannot be started. Iteration can also fail.
    fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>>;

    /// Fold the visible rows of [`Self::scan`] in query order.
    ///
    /// Each call to `step` borrows the key and value for that call only.
    /// [`ControlFlow::Continue`] supplies the next accumulator and
    /// [`ControlFlow::Break`] returns its value immediately. An empty scan
    /// returns `init`.
    ///
    /// # Errors
    /// Stops at the first scan or callback error, converting scan errors to `E`.
    fn try_fold_scan<A, E>(
        &self,
        query: &Query,
        init: A,
        step: impl FnMut(A, &[u8], &[u8]) -> Result<ControlFlow<A, A>, E>,
    ) -> Result<A, E>
    where
        E: From<MidgeError>,
    {
        self.scan(query)?.try_fold_rows(init, step)
    }

    /// Count the visible rows returned by [`Self::scan`] after applying the query limit.
    ///
    /// # Errors
    /// Returns an error if the scan fails or the count exceeds [`u64::MAX`].
    fn count_scan(&self, query: &Query) -> MidgeResult<u64> {
        self.scan(query)?.count_rows()
    }

    /// Commit with the requested durability.
    ///
    /// # Errors
    /// Returns an error when the commit fails or its outcome is unknown.
    fn commit(self, opts: WriteOptions) -> MidgeResult<()>;

    /// Commit and return the sequence used by cloud durability waits.
    ///
    /// # Errors
    /// Returns an error when the commit fails or its outcome is unknown.
    fn commit_with_sequence(self, opts: WriteOptions) -> MidgeResult<u64>;

    /// Discard the transaction.
    ///
    /// # Errors
    /// Returns an error when rollback cannot be completed.
    fn rollback(self) -> MidgeResult<()>;
}

/// Conditional writes, range deletion, and conflict policy for a transaction.
pub trait TransactionConditions: TransactionApi {
    /// Add a value only if the key does not exist.
    ///
    /// # Errors
    /// Returns an error when the write cannot be staged.
    fn insert(&mut self, key: Vec<u8>, value: Vec<u8>, ttl_seconds: Option<u64>)
        -> MidgeResult<()>;

    /// Delete a half-open key range.
    ///
    /// # Errors
    /// Returns an error when the range or transaction is invalid.
    fn delete_range(&mut self, start_key: Vec<u8>, end_key: Vec<u8>) -> MidgeResult<()>;

    /// Assert the value observed at commit time.
    ///
    /// # Errors
    /// Returns an error when the assertion cannot be staged.
    fn assert_value(&mut self, key: Vec<u8>, expected: Option<Vec<u8>>) -> MidgeResult<()>;

    /// Return the conflict policy.
    fn conflict_policy(&self) -> ConflictPolicy;

    /// Set the conflict policy.
    fn set_conflict_policy(&mut self, conflict_policy: ConflictPolicy);
}

impl EngineApi for Engine {
    type Transaction = Transaction;

    fn get_column_family(&self, name: &str) -> Option<ColumnFamilyHandle> {
        Self::get_column_family(self, name)
    }
    fn begin_tx(
        &self,
        cf_id: ColumnFamilyId,
        mode: TransactionMode,
    ) -> MidgeResult<Self::Transaction> {
        Self::begin_tx(self, cf_id, mode)
    }
}

impl EngineAdministration for Engine {
    fn create_column_family(&self, name: &str) -> MidgeResult<ColumnFamilyHandle> {
        Self::create_column_family(self, name)
    }
    fn drop_column_family(&self, cf_id: ColumnFamilyId) -> MidgeResult<()> {
        Self::drop_column_family(self, cf_id)
    }
    fn drop_column_family_discarding_unflushed(&self, cf_id: ColumnFamilyId) -> MidgeResult<()> {
        Self::drop_column_family_discarding_unflushed(self, cf_id)
    }
    fn list_column_families(&self) -> MidgeResult<Vec<ColumnFamilyHandle>> {
        Self::list_column_families(self)
    }
    fn flush_cf(&self, cf: &ColumnFamilyHandle) -> MidgeResult<()> {
        Self::flush_cf(self, cf)
    }
    fn compact_all(&self) -> MidgeResult<()> {
        Self::compact_all(self)
    }
    fn cloud_durable_sequence(&self) -> MidgeResult<u64> {
        Self::cloud_durable_sequence(self)
    }
    fn wait_cloud_durable(&self, sequence: u64, timeout: Duration) -> MidgeResult<bool> {
        Self::wait_cloud_durable(self, sequence, timeout)
    }
    fn wait_for_write_stall_clear(
        &self,
        cf_id: ColumnFamilyId,
        timeout: Duration,
    ) -> MidgeResult<bool> {
        Self::wait_for_write_stall_clear(self, cf_id, timeout)
    }
    fn is_primary_lease_healthy(&self) -> bool {
        Self::is_primary_lease_healthy(self)
    }
    fn writer_state(&self) -> WriterState {
        Self::writer_state(self)
    }
    fn shutdown(&mut self, timeout: Duration) -> MidgeResult<()> {
        Self::shutdown(self, timeout)
    }
}

impl TransactionApi for Transaction {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>, ttl_seconds: Option<u64>) -> MidgeResult<()> {
        Self::put(self, key, value, ttl_seconds)
    }
    fn delete(&mut self, key: Vec<u8>) -> MidgeResult<()> {
        Self::delete(self, key)
    }
    fn get(&self, key: &[u8]) -> MidgeResult<Option<Bytes>> {
        Self::get(self, key)
    }
    fn batch_get(&self, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
        Self::batch_get(self, keys)
    }
    fn batch_get_bounded(
        &self,
        keys: &[&[u8]],
        max_bytes: usize,
    ) -> MidgeResult<Vec<Option<Bytes>>> {
        Self::batch_get_bounded(self, keys, max_bytes)
    }
    fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>> {
        Self::scan(self, query)
    }
    fn try_fold_scan<A, E>(
        &self,
        query: &Query,
        init: A,
        step: impl FnMut(A, &[u8], &[u8]) -> Result<ControlFlow<A, A>, E>,
    ) -> Result<A, E>
    where
        E: From<MidgeError>,
    {
        Self::try_fold_scan(self, query, init, step)
    }
    fn count_scan(&self, query: &Query) -> MidgeResult<u64> {
        Self::count_scan(self, query)
    }
    fn commit(self, opts: WriteOptions) -> MidgeResult<()> {
        Self::commit(self, opts)
    }
    fn commit_with_sequence(self, opts: WriteOptions) -> MidgeResult<u64> {
        Self::commit_with_sequence(self, opts)
    }
    fn rollback(self) -> MidgeResult<()> {
        Self::rollback(self)
    }
}

impl TransactionConditions for Transaction {
    fn insert(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_seconds: Option<u64>,
    ) -> MidgeResult<()> {
        Self::insert(self, key, value, ttl_seconds)
    }
    fn delete_range(&mut self, start_key: Vec<u8>, end_key: Vec<u8>) -> MidgeResult<()> {
        Self::delete_range(self, start_key, end_key)
    }
    fn assert_value(&mut self, key: Vec<u8>, expected: Option<Vec<u8>>) -> MidgeResult<()> {
        Self::assert_value(self, key, expected)
    }
    fn conflict_policy(&self) -> ConflictPolicy {
        Self::conflict_policy(self)
    }
    fn set_conflict_policy(&mut self, conflict_policy: ConflictPolicy) {
        Self::set_conflict_policy(self, conflict_policy);
    }
}
