//! The transaction interface that a consumer can implement as a test double.

use cntryl_midge_core::common::ResourceLimitReason;

use std::ops::ControlFlow;

use bytes::Bytes;

use crate::{MidgeError, MidgeResult, Query, ScanIterator, Transaction, WriteOptions};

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

    /// Commit and return the sequence used by cloud durability waits.
    ///
    /// # Errors
    /// Returns an error when the commit fails or its outcome is unknown.
    fn commit(self, opts: WriteOptions) -> MidgeResult<u64>;

    /// Discard the transaction.
    ///
    /// # Errors
    /// Returns an error when rollback cannot be completed.
    fn rollback(self) -> MidgeResult<()>;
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
    fn commit(self, opts: WriteOptions) -> MidgeResult<u64> {
        Self::commit(self, opts)
    }
    fn rollback(self) -> MidgeResult<()> {
        Self::rollback(self)
    }
}
