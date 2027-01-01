//! Build once on the bounded flush worker, then publish through the same
//! journal worker as the engine's WAL barriers.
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
    table::{BuiltFlush, DurableTable, TableId},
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
    pub result: MidgeResult<Arc<BuiltFlush>>,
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

    fn build(self, budget: &ResourceBudget) -> MidgeResult<Arc<BuiltFlush>> {
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_build");
        let factory = TableFactory::from_selection(
            &self.installed,
            self.identity.cf_id,
            self.page_bytes,
            self.compression,
        )?
        .with_write_limiter(self.limiter);
        let output = factory.flush(&self.memtable, self.identity.sequence, budget)?;
        output.retain(self.memtable.clone()).map(Arc::new)
    }
}

pub(crate) struct LocalFlushTask {
    pub identity: FlushIdentity,
    pub table: Arc<BuiltFlush>,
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

    fn checked(&self, current: LocalSelection) -> MidgeResult<LocalSelection> {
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
        let current = self.checked(task.catalog.selected(self.deadline.remaining())?)?;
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
        // The build compared the file with this frozen source. Publication
        // hashes it again and checks the selected WAL against the source.
        let table = task.table.table().id();
        if table.family != family || table.database != root.database {
            return Err(MidgeError::Fenced("foreign retained local flush".into()));
        }
        // The one hash of the finished file: the journal accepts this proof and
        // installation serves queries through the handle that was hashed.
        let pins = task.catalog.make_durable([task.table.table()])?;
        let publication = *uuid::Uuid::new_v4().as_bytes();
        let edit = CatalogEdit::Flush {
            built: task.table.as_ref().clone(),
            through,
        };
        cntryl_midge_core::failpoints::fail_point!("midge::flush_worker::before_publication");
        let outcome = task.catalog.publish_proven(
            root,
            publication,
            edit,
            &pins,
            self.deadline.remaining(),
            Some(budget),
        )?;
        drop(current);
        // ROOT already selects the table. Retain the frozen source until a
        // receipt proves it, or until a restart reads the same selection.
        self.receipt(publication, outcome, table)
            .map(|selection| LocalFlushReceipt {
                pins,
                selection: Arc::new(selection),
                table,
            })
            .map_err(|error| {
                MidgeError::OutcomeUnknown(format!("missing local flush receipt: {error}"))
            })
    }

    fn receipt(
        &self,
        publication: Identity,
        outcome: CatalogOutcome,
        table: TableId,
    ) -> MidgeResult<LocalSelection> {
        let selected = self.checked(self.task.catalog.published(self.deadline.remaining())?)?;
        if outcome != CatalogOutcome::Published
            || selected.root().manifest.id != publication
            || selected.root().intents.id != publication
            || selected.catalog().family_frontier(table.family)? != self.task.identity.sequence
            || !selected
                .catalog()
                .tables()
                .any(|(level, file)| level == 0 && file == self.task.table.table())
        {
            return Err(MidgeError::Fenced("local flush selection changed".into()));
        }
        Ok(selected)
    }
}
