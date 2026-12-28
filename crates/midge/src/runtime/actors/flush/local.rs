//! Build once on the bounded flush worker, then order prepare and commit
//! through the same journal worker as the engine's WAL barriers.
use super::{Arc, AtomicBool, FlushIdentity, FlushWorkerResult, MidgeError, MidgeResult, Ordering};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, OperationDeadline},
    io::Fs,
};
use cntryl_midge_durability::selection::{
    local::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, TableFactory},
    table::TableId,
    Identity,
};
use cntryl_midge_table::memtable::SkipListMemtable;
use crossbeam::channel::Sender;
use std::time::Duration;

#[cfg(test)]
mod tests;

pub(crate) struct LocalFlushTask {
    pub identity: FlushIdentity,
    pub memtable: Arc<SkipListMemtable>,
    pub catalog: CatalogHandle,
    pub installed: Arc<LocalSelection>,
    pub page_bytes: usize,
    pub compression: CompressionPolicy,
    pub timeout: Duration,
}

pub(crate) struct LocalFlushCompletion {
    pub identity: FlushIdentity,
    pub result: MidgeResult<(Arc<LocalSelection>, TableId)>,
}

pub(super) struct Submission {
    task: LocalFlushTask,
    fs: Arc<dyn Fs>,
    deadline: OperationDeadline,
}

impl Submission {
    pub(super) fn new(task: LocalFlushTask, fs: Arc<dyn Fs>) -> MidgeResult<Self> {
        if task.timeout.is_zero() {
            return Err(MidgeError::Timeout("local flush admission expired".into()));
        }
        let deadline = OperationDeadline::from_budget(task.timeout);
        Ok(Self { task, fs, deadline })
    }

    pub(super) fn run(
        self,
        finished: &AtomicBool,
        output: &Sender<FlushWorkerResult>,
        budget: &ResourceBudget,
    ) {
        let identity = self.task.identity;
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.execute(budget)))
                .unwrap_or_else(|panic| {
                    tracing::error!(?panic, "local flush worker panicked");
                    Err(MidgeError::OutcomeUnknown(
                        "interrupted local flush publication".into(),
                    ))
                });
        drop(self);
        finished.store(true, Ordering::Release);
        let _ = output.send(FlushWorkerResult::Local(Box::new(LocalFlushCompletion {
            identity,
            result,
        })));
    }

    fn selected(&self) -> MidgeResult<LocalSelection> {
        let current = self.task.catalog.selected(self.deadline.remaining())?;
        let expected = self.task.installed.root();
        let root = current.root();
        if !current.belongs_to(&self.fs)
            || !self.task.installed.belongs_to(&self.fs)
            || root.epoch != self.task.identity.writer_epoch
            || root.epoch != expected.epoch
            || root.database != expected.database
            || root.owner != expected.owner
            || root.generation < expected.generation
        {
            return Err(MidgeError::Fenced("foreign local flush selection".into()));
        }
        current.catalog().validate_root(root)?;
        Ok(current)
    }

    fn execute(&self, budget: &ResourceBudget) -> MidgeResult<(Arc<LocalSelection>, TableId)> {
        let task = &self.task;
        let current = self.selected()?;
        let expected = task.installed.root();
        let root = current.root();
        let family = task.identity.cf_id;
        let through = task.identity.sequence;
        if root.manifest != expected.manifest
            || root.intents != expected.intents
            || current.catalog().family_frontier(family)? >= through
            || through > root.sequence_limit
        {
            return Err(MidgeError::WriteConflict("stale local flush cut".into()));
        }
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_build");
        let factory = TableFactory::from_selection(
            &current,
            family,
            task.page_bytes,
            task.compression.clone(),
        )?;
        let table = factory.flush(&task.memtable, through, budget)?.id();
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let edit = CatalogEdit::PrepareFlush {
            table,
            source: task.memtable.clone(),
            through,
        };
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_publication");
        let prepared = task
            .catalog
            .publish(root, intent, edit, self.deadline.remaining())?;
        drop(current);
        // Every failure after prepare retains the frozen source. A restart
        // must reconcile the exact intent before another build is attempted.
        self.commit(prepared, intent, table)
            .map(|selection| (Arc::new(selection), table))
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!(
                    "prepared local flush requires reconciliation ({error})"
                ))
            })
    }

    fn commit(
        &self,
        prepared: CatalogOutcome,
        intent: Identity,
        table: TableId,
    ) -> MidgeResult<LocalSelection> {
        let pending = self.selected()?;
        if prepared != CatalogOutcome::Published
            || pending.root().manifest.id != intent
            || pending.root().intents.id != intent
            || !pending.catalog().pending(intent)
        {
            return Err(MidgeError::Fenced("local flush intent changed".into()));
        }
        let publication = *uuid::Uuid::new_v4().as_bytes();
        let committed = self.task.catalog.publish(
            pending.root(),
            publication,
            CatalogEdit::CommitIntent(intent),
            self.deadline.remaining(),
        )?;
        drop(pending);
        let selected = self.selected()?;
        if committed != CatalogOutcome::Published
            || selected.root().manifest.id != publication
            || selected.root().intents.id != publication
            || selected.catalog().pending(intent)
            || selected.catalog().family_frontier(table.family)? != self.task.identity.sequence
            || !selected
                .catalog()
                .tables()
                .any(|(level, file)| level == 0 && file.id() == table)
        {
            return Err(MidgeError::Fenced("local flush selection changed".into()));
        }
        Ok(selected)
    }
}
