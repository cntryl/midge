//! Query-owned ordered records with bounded memory and private local spill.

mod runs;
mod sort;

use super::Engine;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::{MidgeError, MidgeResult};
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use uuid::Uuid;

use self::runs::ScratchFiles;
use self::sort::ScratchSort;

/// Admission limits for one ordered scratch writer and its resulting reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderedScratchLimits {
    /// Bytes available for records, sorting, and run readers. The engine's
    /// shared memory allowance also applies.
    pub memory_bytes: usize,
    /// Bytes of private run data, including overlapping merge output. Zero
    /// permits in-memory sorting only. The engine's local disk allowance also applies.
    pub disk_bytes: u64,
}

/// A record yielded by an ordered scratch reader. Drop it to release its
/// memory reservation. Keys and values are the original caller-supplied bytes.
#[derive(Debug)]
pub struct OrderedScratchRecord {
    data: bytes::Bytes,
    key_len: usize,
    _memory: ResourceReservation,
}

impl OrderedScratchRecord {
    /// Encoded key used for bytewise ordering.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.data[..self.key_len]
    }

    /// The value associated with this record.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        &self.data[self.key_len..]
    }
}

/// Collects individual records for a finite ordered result. Dropping the
/// writer discards its data and cleans up its private runs.
pub struct OrderedScratchWriter {
    owner: OwnerHandle,
}

impl OrderedScratchWriter {
    /// Copies one encoded record into scratch. Equal keys are kept in input order.
    ///
    /// # Errors
    ///
    /// Memory or disk refusal, cancellation, and local I/O errors are terminal.
    pub fn push(&mut self, key: &[u8], value: &[u8]) -> MidgeResult<()> {
        self.owner
            .0
            .apply(|sort, cancelled| sort.push(key, value, cancelled))
    }

    /// Finish input and open a forward reader in bytewise key order.
    ///
    /// # Errors
    ///
    /// Returns a terminal error if scratch is cancelled or cannot create or
    /// open the runs within the configured limits.
    pub fn finish(self) -> MidgeResult<OrderedScratchReader> {
        self.owner.0.apply(ScratchSort::finish)?;
        Ok(OrderedScratchReader {
            owner: self.owner,
            exhausted: false,
        })
    }

    /// Obtain a cancellation handle that also covers the reader after finishing.
    #[must_use]
    pub fn cancellation_handle(&self) -> OrderedScratchCancellation {
        OrderedScratchCancellation(Arc::downgrade(&self.owner.0))
    }
}

/// Forward-only result of an ordered scratch writer. Exhaustion or drop
/// closes remaining run handles and removes the owner's private files.
pub struct OrderedScratchReader {
    owner: OwnerHandle,
    exhausted: bool,
}

impl OrderedScratchReader {
    /// Read the next ordered key/value pair. Consume records as they arrive to
    /// keep their charged allocations available for later reads.
    ///
    /// # Errors
    ///
    /// Returns a terminal error on cancellation, memory refusal, or I/O failure.
    pub fn next_record(&mut self) -> MidgeResult<Option<OrderedScratchRecord>> {
        if self.exhausted {
            return Ok(None);
        }
        let record = self.owner.0.apply(ScratchSort::next_record)?;
        if record.is_none() {
            self.exhausted = true;
            self.owner.0.close();
        }
        Ok(record)
    }
}

/// Cancels a scratch writer or its reader without extending their lifetime.
#[derive(Clone)]
pub struct OrderedScratchCancellation(Weak<Owner>);

impl OrderedScratchCancellation {
    /// Request cancellation, wait for the current scratch I/O to return, and
    /// clean up the owner's files. Calling this more than once is safe.
    pub fn cancel(&self) {
        if let Some(owner) = self.0.upgrade() {
            owner.cancelled.store(true, Ordering::Release);
            #[cfg(feature = "failpoints")]
            cntryl_midge_core::failpoints::evaluate_owned_callback(
                "midge::ordered_scratch::cancel_requested",
            );
            owner.close();
        }
    }
}

#[derive(Default)]
pub(super) struct OrderedScratchOwners(Mutex<BTreeMap<Uuid, Weak<Owner>>>);

impl OrderedScratchOwners {
    fn open(
        self: &Arc<Self>,
        engine: &Engine,
        limits: OrderedScratchLimits,
    ) -> MidgeResult<OrderedScratchWriter> {
        let mut active = self.0.lock();
        engine.runtime_handle.lifecycle.ensure_open()?;
        if engine
            .runtime_handle
            .lifecycle
            .draining_handoff
            .load(Ordering::SeqCst)
        {
            return Err(MidgeError::Busy(
                "writer handoff is draining ordered scratch".into(),
            ));
        }
        let (memory, disk) = engine
            .transaction_memory_pool
            .ordered_scratch_budgets(limits.memory_bytes, engine.lease_state.storage.as_ref());
        let handle = memory.reserve(size_of::<Owner>() + 256, "ordered scratch owner handle")?;
        let charge = memory.reserve(size_of::<ScratchSort>() + 768, "ordered scratch workspace")?;
        let id = Uuid::new_v4();
        let files = ScratchFiles::new(Arc::clone(&engine.root), id, disk, limits.disk_bytes);
        let owner = Arc::new(Owner {
            id,
            registry: Arc::downgrade(self),
            cancelled: AtomicBool::new(false),
            work: Mutex::new(Some(Box::new(ScratchSort::new(memory, files, charge)))),
            _memory: handle,
        });
        active.insert(id, Arc::downgrade(&owner));
        Ok(OrderedScratchWriter {
            owner: OwnerHandle(owner),
        })
    }

    /// The caller has already stopped admitting new owners. Signal all active
    /// owners before waiting on any individual filesystem effect.
    pub(super) fn drain(&self, timeout: Option<Duration>) -> MidgeResult<()> {
        let started = Instant::now();
        let owners: Vec<_> = self.0.lock().values().filter_map(Weak::upgrade).collect();
        for owner in &owners {
            owner.cancelled.store(true, Ordering::Release);
        }
        for owner in owners {
            if let Some(timeout) = timeout {
                let mut work = owner
                    .work
                    .try_lock_for(timeout.saturating_sub(started.elapsed()))
                    .ok_or_else(|| {
                        MidgeError::Timeout(
                            "ordered scratch I/O did not drain before handoff".into(),
                        )
                    })?;
                drop(work.take());
            } else {
                owner.close();
            }
        }
        Ok(())
    }
}

struct Owner {
    id: Uuid,
    registry: Weak<OrderedScratchOwners>,
    cancelled: AtomicBool,
    work: Mutex<Option<Box<ScratchSort>>>,
    _memory: ResourceReservation,
}

impl Owner {
    fn apply<T>(
        &self,
        operation: impl FnOnce(&mut ScratchSort, &AtomicBool) -> MidgeResult<T>,
    ) -> MidgeResult<T> {
        let mut work = self.work.lock();
        let result = (|| {
            check_cancelled(&self.cancelled)?;
            let scratch = work
                .as_mut()
                .ok_or_else(|| MidgeError::Aborted("ordered scratch is closed".into()))?;
            let result = operation(scratch, &self.cancelled)?;
            check_cancelled(&self.cancelled)?;
            Ok(result)
        })();
        if result.is_err() {
            drop(work.take());
        }
        result
    }

    fn close(&self) {
        // Keep the lock through unlink so lease release cannot pass cleanup.
        let mut work = self.work.lock();
        drop(work.take());
    }
}

struct OwnerHandle(Arc<Owner>);

impl Drop for OwnerHandle {
    fn drop(&mut self) {
        self.0.close();
        if let Some(registry) = self.0.registry.upgrade() {
            registry.0.lock().remove(&self.0.id);
        }
    }
}

fn check_cancelled(cancelled: &AtomicBool) -> MidgeResult<()> {
    if cancelled.load(Ordering::Acquire) {
        return Err(MidgeError::Aborted("ordered scratch was cancelled".into()));
    }
    Ok(())
}

fn reserve_record(memory: &ResourceBudget, bytes: usize) -> MidgeResult<ResourceReservation> {
    // Retain the Bytes allocation and its ownership metadata through the
    // final public record. The sort vector and cursor slots have their own charges.
    memory.reserve(bytes.saturating_add(64), "ordered scratch record")
}

impl Engine {
    /// Open a temporary ordered store for one query on a local or cloud-backed
    /// engine. Scratch occupies local working storage and is removed when the
    /// query completes, is cancelled, or the engine shuts down.
    ///
    /// # Errors
    ///
    /// Returns a resource error if the owner cannot fit, a lifecycle error if
    /// the engine is closing, or `NotSupported` for an in-memory engine.
    pub fn open_ordered_scratch(
        &self,
        limits: OrderedScratchLimits,
    ) -> MidgeResult<OrderedScratchWriter> {
        if self.memory_mode {
            return Err(MidgeError::NotSupported(
                "ordered scratch requires a persistent engine".into(),
            ));
        }
        let Some(owners) = self.lease_state.ordered_scratch.as_ref() else {
            // Shutdown has taken the owners. The runtime may still be closing.
            self.runtime_handle.ensure_open()?;
            return Err(MidgeError::Busy("engine is shutting down".into()));
        };
        owners.open(self, limits)
    }
}

#[cfg(test)]
mod tests;
