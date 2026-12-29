//! Build and upload on the flush worker. Only the control worker can turn
//! the verified generation into a selected table.
use super::{
    stopped, Arc, CacheOwner, CloudSelection, Command, Fs, Mailbox, MidgeError, MidgeResult,
    OperationDeadline, ResourceBudget, Weak, Writer,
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
    mailbox: Weak<Mailbox>,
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
            mailbox: self
                .mailbox
                .as_ref()
                .map(Arc::downgrade)
                .unwrap_or_default(),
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
        self.check(&task, deadline)?;
        let staged = task.stage(memory, deadline)?;
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush staging expired".into()));
        }
        // Keep the sender only during the nonblocking enqueue. Neither
        // staging nor waiting for the reply can hold shutdown open.
        let receipt = self
            .mailbox
            .upgrade()
            .ok_or_else(stopped)?
            .submit(|reply| Command::Flush(Box::new(staged), reply))?;
        receipt.recv_timeout(deadline.remaining()).map_err(|_| {
            MidgeError::OutcomeUnknown("cloud flush publication receipt unavailable".into())
        })?
    }

    fn check(&self, task: &CloudFlush, deadline: &OperationDeadline) -> MidgeResult<()> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud flush expired".into()));
        }
        let mailbox = self.mailbox.upgrade().ok_or_else(stopped)?;
        let installed = &task.installed;
        mailbox.check(&task.fs, installed.writer_epoch())?;
        if mailbox.database != installed.root().database
            || !mailbox.cloud.ptr_eq(&Arc::downgrade(&installed.cloud))
        {
            return Err(MidgeError::Fenced("foreign cloud flush selection".into()));
        }
        if installed.has_pending_intents()
            || installed.catalog().family_frontier(task.family)? >= task.through
        {
            return Err(MidgeError::WriteConflict("stale cloud flush cut".into()));
        }
        Ok(())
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
        self.cache_worker(&deadline)?;
        if !staged.installed.matches_catalog(self) {
            return Err(MidgeError::WriteConflict(
                "cloud flush catalog changed".into(),
            ));
        }
        let id = staged.proof.id();
        let through = staged.proof.through();
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let publication = *uuid::Uuid::new_v4().as_bytes();
        // Only the WAL walk and the private family pin can prove the logged
        // subset. Unlogged writes and grant gaps may exceed the shared tip.
        if let Err(error) = self.prepare_flush(intent, staged.proof, &deadline) {
            return Err(if self.fenced {
                self.unresolved_flush(&error)
            } else {
                error
            });
        }
        self.commit_intent(intent, publication, &deadline)
            .and_then(|()| self.read_selection())
            .and_then(|selected| {
                let root = selected.root();
                if root.publication != publication
                    || root.manifest.id != publication
                    || root.intents.id != publication
                    || selected.has_pending_intents()
                    || selected.catalog().family_frontier(id.family)? != through
                {
                    return Err(invalid("cloud flush receipt mismatch"));
                }
                selected.catalog().live_table(id)?;
                Ok((selected, id))
            })
            .map_err(|error| self.unresolved_flush(&error))
    }

    fn unresolved_flush(&mut self, error: &MidgeError) -> MidgeError {
        self.fenced = true;
        if let Some(cache) = &self.cache {
            cache.fence();
        }
        MidgeError::OutcomeUnknown(format!("unresolved cloud flush publication: {error}"))
    }
}
