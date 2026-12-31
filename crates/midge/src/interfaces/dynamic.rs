//! Opt-in type erasure for applications that choose an engine at runtime.

use bytes::Bytes;

use crate::{
    ColumnFamilyHandle, ColumnFamilyId, EngineApi, MidgeResult, Query, ScanIterator,
    TransactionApi, TransactionMode, WriteOptions,
};

/// An object-safe engine interface for runtime-selected implementations.
///
/// [`ErasedEngine`] adapts a regular [`EngineApi`] and boxes each returned
/// transaction. Use [`EngineApi`] directly when static dispatch is preferred.
/// It covers data operations only; administration and conditional writes
/// remain on the generic traits.
pub trait DynEngine {
    /// Find a column family by name.
    fn get_column_family(&self, name: &str) -> Option<ColumnFamilyHandle>;

    /// Start a boxed transaction.
    ///
    /// # Errors
    /// Returns an error when the transaction cannot be started.
    fn begin_tx(
        &self,
        cf_id: ColumnFamilyId,
        mode: TransactionMode,
    ) -> MidgeResult<Box<dyn DynTransaction>>;
}

/// Adapts an [`EngineApi`] for use as a [`DynEngine`] trait object.
pub struct ErasedEngine<T>(T);

impl<T> ErasedEngine<T> {
    /// Wrap an engine for runtime selection.
    pub fn new(engine: T) -> Self {
        Self(engine)
    }

    /// Return the wrapped engine.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> DynEngine for ErasedEngine<T>
where
    T: EngineApi,
    T::Transaction: Send + 'static,
{
    fn get_column_family(&self, name: &str) -> Option<ColumnFamilyHandle> {
        EngineApi::get_column_family(&self.0, name)
    }

    fn begin_tx(
        &self,
        cf_id: ColumnFamilyId,
        mode: TransactionMode,
    ) -> MidgeResult<Box<dyn DynTransaction>> {
        EngineApi::begin_tx(&self.0, cf_id, mode)
            .map(|tx| Box::new(ErasedTransaction(tx)) as Box<dyn DynTransaction>)
    }
}

/// An object-safe transaction with consuming commit and rollback.
///
/// The boxed receiver preserves the transaction's single-use lifecycle.
pub trait DynTransaction: Send {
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
        super::collect_point_reads(keys, |key| self.get(key))
    }

    /// Read an input prefix with the value byte limit and progress rule of
    /// [`crate::Transaction::batch_get_bounded`]. Resume at the returned vector's length.
    ///
    /// # Errors
    /// Returns an error if an attempted read fails or the result cannot be allocated.
    fn batch_get_bounded(
        &self,
        keys: &[&[u8]],
        max_bytes: usize,
    ) -> MidgeResult<Vec<Option<Bytes>>> {
        super::collect_bounded_point_reads(keys, max_bytes, |key| self.get(key))
    }

    /// Scan the transaction's snapshot, including its writes.
    ///
    /// # Errors
    /// Returns an error when the scan cannot start. Iteration can also fail.
    fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>>;

    /// Commit with the requested durability.
    ///
    /// # Errors
    /// Returns an error when the commit fails or its outcome is unknown.
    fn commit(self: Box<Self>, options: WriteOptions) -> MidgeResult<()>;

    /// Commit and return the cloud durability sequence.
    ///
    /// # Errors
    /// Returns an error when the commit fails or its outcome is unknown.
    fn commit_with_sequence(self: Box<Self>, options: WriteOptions) -> MidgeResult<u64>;

    /// Discard the transaction.
    ///
    /// # Errors
    /// Returns an error when rollback cannot be completed.
    fn rollback(self: Box<Self>) -> MidgeResult<()>;
}

struct ErasedTransaction<T>(T);

impl<T: TransactionApi + Send> DynTransaction for ErasedTransaction<T> {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>, ttl_seconds: Option<u64>) -> MidgeResult<()> {
        TransactionApi::put(&mut self.0, key, value, ttl_seconds)
    }

    fn delete(&mut self, key: Vec<u8>) -> MidgeResult<()> {
        TransactionApi::delete(&mut self.0, key)
    }

    fn get(&self, key: &[u8]) -> MidgeResult<Option<Bytes>> {
        TransactionApi::get(&self.0, key)
    }

    fn batch_get(&self, keys: &[&[u8]]) -> MidgeResult<Vec<Option<Bytes>>> {
        TransactionApi::batch_get(&self.0, keys)
    }

    fn batch_get_bounded(
        &self,
        keys: &[&[u8]],
        max_bytes: usize,
    ) -> MidgeResult<Vec<Option<Bytes>>> {
        TransactionApi::batch_get_bounded(&self.0, keys, max_bytes)
    }

    fn scan(&self, query: &Query) -> MidgeResult<ScanIterator<'_>> {
        TransactionApi::scan(&self.0, query)
    }

    fn commit(self: Box<Self>, options: WriteOptions) -> MidgeResult<()> {
        TransactionApi::commit(self.0, options)
    }

    fn commit_with_sequence(self: Box<Self>, options: WriteOptions) -> MidgeResult<u64> {
        TransactionApi::commit_with_sequence(self.0, options)
    }

    fn rollback(self: Box<Self>) -> MidgeResult<()> {
        TransactionApi::rollback(self.0)
    }
}
