//! Build and upload on the flush worker. Only the control worker can turn
//! the verified generation into a selected table.
use super::{
    tables::TableHandle, Arc, CacheOwner, CloudSelection, Command, Fs, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, Writer,
};
use crate::selection::{
    invalid,
    local::TableFactory,
    table::{FrozenFlush, TableId},
};
use cntryl_midge_core::{codec::CompressionPolicy, io::FsPath};
use cntryl_midge_table::memtable::SkipListMemtable;

pub struct CloudFlush {
    pub installed: Arc<CloudSelection>,
    pub fs: Arc<dyn Fs>,
    pub family: u32,
    pub through: u64,
    pub memtable: Arc<SkipListMemtable>,
    pub page_bytes: usize,
    pub compression: CompressionPolicy,
}

#[derive(Clone)]
pub struct CloudFlushHandle {
    control: TableHandle,
}

pub(super) struct Staged {
    installed: Arc<CloudSelection>,
    proof: FrozenFlush<'static>,
    deadline: OperationDeadline,
}

pub(super) type Receipt = (Arc<CloudSelection>, TableId);

impl CacheOwner {
    /// A flush worker can submit a proof without prolonging the owner's life.
    #[must_use]
    pub fn flush_handle(&self) -> CloudFlushHandle {
        CloudFlushHandle {
            control: self.table_handle(),
        }
    }
}

impl CloudFlushHandle {
    /// Build a frozen output and await its exact selected receipt. Call on a
    /// flush worker after draining logged transactions through the frozen cut.
    ///
    /// # Errors
    /// Refuses pressure, stale selections, incomplete WAL coverage, or an
    /// unverified upload. A missing publication receipt requires recovery.
    pub fn publish(
        &self,
        task: CloudFlush,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(Arc<CloudSelection>, TableId)> {
        self.control.check(&task.installed, &task.fs, deadline)?;
        if task.installed.catalog().family_frontier(task.family)? >= task.through {
            return Err(MidgeError::WriteConflict("stale cloud flush cut".into()));
        }
        let staged = task.stage(memory, deadline)?;
        self.control
            .submit(deadline, |reply| Command::Flush(Box::new(staged), reply))
    }
}

impl CloudFlush {
    fn stage(self, memory: &ResourceBudget, deadline: &OperationDeadline) -> MidgeResult<Staged> {
        let factory = TableFactory::bind(
            self.fs.clone(),
            self.installed.catalog(),
            self.installed.root().database,
            self.family,
            self.page_bytes,
            self.compression,
        )?;
        let flush = factory.flush(&self.memtable, self.through, memory)?;
        let path = FsPath::new(flush.id().name());
        let proof = flush.upload(
            self.memtable.clone(),
            self.fs.clone(),
            self.installed.cloud.clone(),
            deadline,
        );
        // This exclusive scratch file is never selected by the private
        // journal. Remote objects, including uncertain uploads, stay intact.
        let _ = self.fs.remove_file(&path);
        Ok(Staged {
            installed: self.installed,
            proof: proof?,
            deadline: *deadline,
        })
    }
}

impl Writer {
    pub(super) fn publish_flush(
        &mut self,
        staged: Staged,
        timeout: OperationDeadline,
    ) -> MidgeResult<Receipt> {
        let deadline = timeout.earlier(staged.deadline);
        let id = staged.proof.id();
        let through = staged.proof.through();
        // Only the WAL walk and the private family pin can prove the logged
        // subset. Unlogged writes and grant gaps may exceed the shared tip.
        let selected = self.publish_table_edit(
            &staged.installed,
            &deadline,
            |writer, intent| writer.prepare_flush(intent, staged.proof, &deadline),
            |selected| {
                if selected.catalog().family_frontier(id.family)? != through {
                    return Err(invalid("cloud flush receipt mismatch"));
                }
                selected.catalog().live_table(id)?;
                Ok(())
            },
        )?;
        Ok((selected, id))
    }
}
