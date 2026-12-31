//! Build once on the bounded flush worker, then order prepare and commit
//! through the same journal worker as the engine's WAL barriers.
use super::{
    run_selected, Arc, AtomicBool, FlushIdentity, FlushWorkerResult, MidgeError, MidgeResult,
};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, OperationDeadline},
    io::Fs,
};
use cntryl_midge_durability::selection::{
    local::{CatalogEdit, CatalogHandle, CatalogOutcome, LocalSelection, TableFactory},
    table::{DurableTable, TableId, VerifiedTable},
    Identity,
};
use cntryl_midge_table::memtable::SkipListMemtable;
use crossbeam::channel::Sender;
use std::time::Duration;

#[cfg(test)]
mod tests;

pub(crate) struct LocalBuildTask {
    pub identity: FlushIdentity,
    pub builds: super::FlushBuildMetrics,
    pub memtable: Arc<SkipListMemtable>,
    pub installed: Arc<LocalSelection>,
    pub page_bytes: usize,
    pub compression: CompressionPolicy,
    pub limiter: Option<Arc<cntryl_midge_core::common::write_rate::BackgroundWriteLimiter>>,
}

pub(crate) struct LocalBuildCompletion {
    pub identity: FlushIdentity,
    pub result: MidgeResult<Arc<VerifiedTable>>,
}

impl LocalBuildTask {
    pub(super) fn run(
        self,
        finished: &AtomicBool,
        output: &Sender<FlushWorkerResult>,
        budget: &ResourceBudget,
    ) {
        let identity = self.identity;
        let builds = self.builds.clone();
        run_selected(
            finished,
            output,
            Some(&builds),
            move |_| self.build(budget),
            |result, _| {
                FlushWorkerResult::LocalBuilt(Box::new(LocalBuildCompletion { identity, result }))
            },
        );
    }

    fn build(self, budget: &ResourceBudget) -> MidgeResult<Arc<VerifiedTable>> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_build");
        let factory = TableFactory::from_selection(
            &self.installed,
            self.identity.cf_id,
            self.page_bytes,
            self.compression,
        )?
        .with_write_limiter(self.limiter);
        let output = factory.flush(&self.memtable, self.identity.sequence, budget)?;
        output.into_verified().map(Arc::new)
    }
}

pub(crate) struct LocalFlushTask {
    pub identity: FlushIdentity,
    pub table: Arc<VerifiedTable>,
    pub memtable: Arc<SkipListMemtable>,
    pub catalog: CatalogHandle,
    pub installed: Arc<LocalSelection>,
    pub timeout: Duration,
}

pub(crate) struct LocalFlushReceipt {
    pub selection: Arc<LocalSelection>,
    pub table: TableId,
    pub pins: Vec<DurableTable>,
}

pub(crate) struct LocalFlushCompletion {
    pub identity: FlushIdentity,
    pub publish_ns: Option<u64>,
    pub result: MidgeResult<LocalFlushReceipt>,
}

pub(super) struct Submission {
    task: LocalFlushTask,
    fs: Arc<dyn Fs>,
    deadline: OperationDeadline,
}

impl Submission {
    pub(super) fn new(task: LocalFlushTask, fs: Arc<dyn Fs>, deadline: OperationDeadline) -> Self {
        Self { task, fs, deadline }
    }

    pub(super) fn run(
        self,
        finished: &AtomicBool,
        output: &Sender<FlushWorkerResult>,
        budget: &ResourceBudget,
    ) {
        let identity = self.task.identity;
        run_selected(
            finished,
            output,
            None,
            move |on_staged| {
                on_staged();
                self.execute(budget)
            },
            |result, publish_ns| {
                FlushWorkerResult::Local(Box::new(LocalFlushCompletion {
                    identity,
                    publish_ns,
                    result,
                }))
            },
        );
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

    fn execute(&self, budget: &ResourceBudget) -> MidgeResult<LocalFlushReceipt> {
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
        // Verify the complete file and selected WAL against this same frozen
        // source before submitting the prepare to the journal.
        let table = task.table.id();
        if table.family != family || table.database != root.database {
            return Err(MidgeError::Fenced("foreign retained local flush".into()));
        }
        // The one hash of the finished file: the journal accepts this proof and
        // installation serves queries through the handle that was hashed.
        let pins = task.catalog.make_durable([task.table.as_ref()])?;
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let edit = CatalogEdit::PrepareFlush {
            table,
            source: task.memtable.clone(),
            through,
        };
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_publication");
        let prepared = task.catalog.publish_proven(
            root,
            intent,
            edit,
            &pins,
            self.deadline.remaining(),
            Some(budget),
        )?;
        drop(current);
        // Every failure after prepare retains the frozen source. A restart
        // must reconcile the exact intent before another build is attempted.
        self.commit(prepared, intent, table)
            .map(|selection| LocalFlushReceipt {
                pins,
                selection: Arc::new(selection),
                table,
            })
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
                .any(|(level, file)| level == 0 && file == self.task.table.as_ref())
        {
            return Err(MidgeError::Fenced("local flush selection changed".into()));
        }
        Ok(selected)
    }
}
