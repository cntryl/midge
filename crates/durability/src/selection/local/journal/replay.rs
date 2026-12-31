//! Verify the replay plan before taking ownership. Once the lease heartbeat
//! starts, checkpoint only complete transactions from that verified history.
use super::{invalid, Arc, Fs, Identity, Journal, MidgeError, MidgeResult, ResourceBudget, Root};
use crate::selection::{
    checkpoints::{Batch, Publish},
    history::replay_with_frontier,
    local::{replay, TableFactory},
    recovery::materialize_bounded,
    RecoveredWal,
};
use crate::wal::recovery::streaming::StreamingReplayLimits;
use cntryl_midge_core::{codec::CompressionPolicy, common::DeadlineScope};
use cntryl_midge_table::memtable::SkipListMemtable;

pub struct LocalReplay {
    rows: RecoveredWal,
    limits: Option<StreamingReplayLimits>,
}

impl LocalReplay {
    pub(in crate::selection::local) fn resident(rows: RecoveredWal) -> Self {
        Self { rows, limits: None }
    }

    pub(in crate::selection::local) fn into_resident(self) -> MidgeResult<RecoveredWal> {
        if self.limits.is_some() {
            return Err(invalid("unpublished local recovery checkpoints"));
        }
        Ok(self.rows)
    }

    pub(in crate::selection::local) fn root(&self) -> &Root {
        &self.rows.root
    }

    pub(in crate::selection::local) fn prepare(
        fs: &dyn Fs,
        database: Identity,
        memory: &ResourceBudget,
        limits: Option<StreamingReplayLimits>,
    ) -> MidgeResult<Self> {
        let target = limits.map_or(usize::MAX, |l| l.target_memtable_encoded_bytes);
        let mut frontier = 0;
        let attempt = materialize_bounded(memory, target, |visit| {
            let (root, through) = replay_with_frontier(fs, database, visit)?;
            frontier = through;
            Ok(root)
        });
        let mut limits = match (attempt, limits) {
            (Ok(mut rows), _) => {
                rows.through = frontier;
                return Ok(Self::resident(rows));
            }
            (Err(MidgeError::ResourceLimit(_)), Some(limits)) => limits,
            (Err(error), _) => return Err(error),
        };
        // A single local row can exceed the checkpoint target. The live
        // memtable pool and V12 workspace enforce their own hard limits.
        limits.max_memtable_encoded_bytes = limits.max_memtable_encoded_bytes.max(memory.limit());
        // Discard each partition immediately. Any corrupt or over-budget
        // transaction must fail before the claim changes the durable cut.
        let (rows, _) = stream(fs, database, memory, limits, &mut |_, _, _, _| Ok(()))?;
        Ok(Self {
            rows,
            limits: Some(limits),
        })
    }

    /// Finish startup before allowing the writer to admit any new appends.
    ///
    /// # Errors
    /// Fails on a changed cut, missing coverage or failed SST publication.
    pub fn finish(
        self,
        journal: &mut Journal,
        memory: &ResourceBudget,
        workspace: &ResourceBudget,
        compression: &CompressionPolicy,
        scope: Option<&DeadlineScope>,
    ) -> MidgeResult<RecoveredWal> {
        let Some(limits) = self.limits else {
            return Ok(self.rows);
        };
        let initial = journal.selector.selected.clone();
        if self.rows.root.database != initial.database
            || self.rows.root.manifest != initial.manifest
            || self.rows.root.intents != initial.intents
            || journal.catalog.pending_count() != 0
        {
            return Err(MidgeError::Fenced("local recovery catalog changed".into()));
        }
        let fs = journal.selector.fs.clone();
        let (mut rows, verified_through) = stream(
            fs.as_ref(),
            initial.database,
            memory,
            limits,
            &mut |family, through, last, mut parts| {
                if let Some(scope) = scope {
                    scope.check("local recovery checkpoint")?;
                }
                parts.push(last);
                journal.publish_recovery(family, through, &parts, workspace, compression)
            },
        )?;
        if rows.root != initial
            || rows.through != self.rows.through
            || rows.stats.record_count != self.rows.stats.record_count
        {
            return Err(invalid(
                "checkpoint replay differs from verified local history",
            ));
        }
        // Compare the work actually replayed before carrying forward the
        // complete verified commit frontier, including dropped families.
        rows.through = verified_through;
        rows.root = journal.selector.selected.clone();
        Ok(rows)
    }
}

fn stream(
    fs: &dyn Fs,
    database: Identity,
    memory: &ResourceBudget,
    limits: StreamingReplayLimits,
    publish: &mut Publish<'_>,
) -> MidgeResult<(RecoveredWal, u64)> {
    let mut batch = Batch::default();
    let (root, through) = replay_with_frontier(fs, database, |txn, row| {
        batch.visit(txn, row, memory, limits, publish)
    })?;
    batch.finish(publish)?;
    let rows = RecoveredWal {
        root,
        through: batch.through,
        stats: batch.stats,
        memtables: std::collections::HashMap::new(),
        sealed_segments: std::collections::HashMap::new(),
    };
    Ok((rows, through))
}

impl Journal {
    // The private startup owner cannot accept appends or retire WAL files
    // during this scan. All partitions share one verified intent and frontier.
    fn publish_recovery(
        &mut self,
        family: u32,
        through: u64,
        sources: &[Arc<SkipListMemtable>],
        workspace: &ResourceBudget,
        compression: &CompressionPolicy,
    ) -> MidgeResult<()> {
        let factory = TableFactory::new(
            self,
            family,
            TableFactory::DEFAULT_PAGE_BYTES,
            compression.clone(),
        )?;
        let mut proofs = sources
            .iter()
            .map(|table| factory.flush(table, through, workspace))
            .collect::<MidgeResult<Vec<_>>>()?;
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_manifest_persist");
        let intent = *uuid::Uuid::new_v4().as_bytes();
        if proofs.len() == 1 {
            self.prepare_flush(intent, proofs.remove(0))?;
        } else {
            if proofs.is_empty()
                || proofs
                    .windows(2)
                    .any(|pair| pair[0].max_sequence() >= pair[1].max_sequence())
            {
                return Err(invalid("unordered recovery partitions"));
            }
            let current = &self.selector.selected;
            let checked = replay(self.selector.fs.as_ref(), current.database, |txn, row| {
                let slot = proofs.partition_point(|part| part.max_sequence() < row.seq);
                proofs[slot.min(proofs.len() - 1)].check(&self.catalog, txn, &row)
            })?;
            if checked != *current {
                return Err(MidgeError::Fenced("local recovery WAL changed".into()));
            }
            self.edit_catalog(intent, |catalog| {
                let outputs = proofs
                    .into_iter()
                    .map(super::FrozenFlush::into_verified)
                    .collect::<MidgeResult<Vec<_>>>()?;
                catalog.stage(intent, vec![], 0, Some(through), outputs)
            })?;
        }
        self.commit_intent(intent, *uuid::Uuid::new_v4().as_bytes())?;
        cntryl_midge_core::failpoints::fail_point!("midge::recovery::after_checkpoint");
        Ok(())
    }
}
