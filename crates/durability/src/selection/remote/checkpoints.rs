//! Verify a bounded checkpoint plan before acquiring the cache grant. Replay
//! the same immutable cut after acquisition, with no public admission between
//! checkpoints. The writer independently proves each flush against its WAL.

use super::{
    history, invalid, Arc, BlockingCloud, Catalog, CloudSelection, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, Root, Snapshot, WalReadWindow,
};
use crate::selection::checkpoints::{Batch, Parts, Publish};
use crate::wal::recovery::{streaming::StreamingReplayLimits, RecoveryStats};
use cntryl_midge_table::memtable::SkipListMemtable;

/// An explicit startup allowance requires full checkpointing. A default
/// open can keep a small tail charged directly to the live memtable pool.
#[derive(Clone, Copy)]
pub struct ReplayBudget<'a> {
    pub memory: &'a ResourceBudget,
    pub resident: Option<&'a ResourceBudget>,
    pub limits: StreamingReplayLimits,
    pub window: Option<&'a WalReadWindow>,
    pub working_bytes: u64,
}

#[derive(Clone, Copy)]
pub(super) struct CacheRead<'a> {
    pub(super) memory: &'a ResourceBudget,
    pub(super) limits: StreamingReplayLimits,
    pub(super) window: Option<&'a WalReadWindow>,
}

pub enum CacheReplay {
    Resident(crate::selection::RecoveredWal),
    Checkpoint(CheckpointReplay),
}

impl<'a> ReplayBudget<'a> {
    pub(super) fn read(self) -> CacheRead<'a> {
        CacheRead {
            memory: self.memory,
            limits: self.limits,
            window: self.window,
        }
    }

    pub(super) fn prepare(
        self,
        snapshot: &Snapshot,
        io: &BlockingCloud<'_>,
    ) -> MidgeResult<CacheReplay> {
        if let Some(resident) = self.resident {
            let target = self.limits.target_memtable_encoded_bytes;
            // The next live append must merge its reservation into this
            // memtable, so recovery uses the exact same pool identity.
            match snapshot.materialize(io, resident, self.window) {
                Ok(replay)
                    if replay
                        .memtables
                        .values()
                        .all(|table| table.encoded_size_upper_bound() <= target) =>
                {
                    return Ok(CacheReplay::Resident(replay));
                }
                // Discard all partially materialized rows before streaming
                // the same verified selection in bounded transactions.
                Ok(_) | Err(MidgeError::ResourceLimit(_)) => {}
                Err(error) => return Err(error),
            }
        }
        CheckpointReplay::prepare(snapshot, io, self).map(CacheReplay::Checkpoint)
    }
}

#[must_use]
pub struct CheckpointReplay {
    root: Root,
    stats: RecoveryStats,
    through: u64,
    memory: ResourceBudget,
    limits: StreamingReplayLimits,
    window: Option<WalReadWindow>,
}

impl CheckpointReplay {
    fn prepare(
        snapshot: &Snapshot,
        io: &BlockingCloud<'_>,
        budget: ReplayBudget<'_>,
    ) -> MidgeResult<Self> {
        let mut batch = Batch::default();
        let tip = batch.walk(
            io,
            &snapshot.root,
            &snapshot.catalog,
            budget.read(),
            &mut |_, _, last, earlier| {
                // Reserve room for the whole atomic set and one build in
                // progress, just as for an ordinary single-table flush.
                let mut largest = last.encoded_size_upper_bound();
                let mut bytes = largest;
                for part in earlier {
                    let size = part.encoded_size_upper_bound();
                    largest = largest.max(size);
                    bytes = bytes.saturating_add(size);
                }
                if bytes.saturating_add(largest) as u64 > budget.working_bytes {
                    return Err(MidgeError::NoSpace(
                        "cloud recovery checkpoint exceeds local storage budget".into(),
                    ));
                }
                Ok(())
            },
        )?;
        if tip != snapshot.tip {
            return Err(invalid("checkpoint WAL tip changed during recovery"));
        }
        Ok(Self {
            root: snapshot.root.clone(),
            stats: batch.stats,
            through: batch.through,
            memory: budget.memory.clone(),
            limits: budget.limits,
            window: budget.window.cloned(),
        })
    }

    #[must_use]
    pub fn root(&self) -> &Root {
        &self.root
    }

    #[must_use]
    pub fn stats(&self) -> &RecoveryStats {
        &self.stats
    }

    #[must_use]
    pub fn through(&self) -> u64 {
        self.through
    }

    /// Stream complete transactions from this exact writer selection. Publish
    /// each frozen family before returning from the callback.
    ///
    /// # Errors
    /// Any mismatch or publication failure prevents admission. Already
    /// committed family frontiers remain authoritative on the next recovery.
    pub fn publish(
        self,
        selected: &CloudSelection,
        deadline: &OperationDeadline,
        mut publish: impl FnMut(u32, u64, Arc<SkipListMemtable>, Parts) -> MidgeResult<()>,
    ) -> MidgeResult<()> {
        if &self.root != selected.root() || selected.has_pending_intents() {
            return Err(MidgeError::Fenced("checkpoint recovery cut changed".into()));
        }
        let io = BlockingCloud::new(&selected.stores.wal, deadline);
        let mut batch = Batch::default();
        let tip = batch.walk(
            &io,
            &self.root,
            selected.catalog(),
            CacheRead {
                memory: &self.memory,
                limits: self.limits,
                window: self.window.as_ref(),
            },
            &mut publish,
        )?;
        if tip.map_or(self.root.anchor_sequence, |link| link.last_sequence)
            != selected.wal_through()
            || batch.through != self.through
            || batch.stats.record_count != self.stats.record_count
        {
            return Err(invalid("checkpoint replay differs from verified WAL"));
        }
        Ok(())
    }
}

impl Batch {
    fn walk(
        &mut self,
        io: &BlockingCloud<'_>,
        root: &Root,
        catalog: &Catalog,
        read: CacheRead<'_>,
        publish: &mut Publish<'_>,
    ) -> MidgeResult<Option<super::Link>> {
        let tip = history::verify_bounded(
            io,
            root,
            catalog,
            read.limits.max_frame_bytes,
            read.window,
            |txn, row, age| {
                if age.is_some() {
                    self.visit(txn, row, read.memory, read.limits, publish)?;
                }
                Ok(())
            },
        )?;
        self.finish(publish)?;
        Ok(tip)
    }
}
