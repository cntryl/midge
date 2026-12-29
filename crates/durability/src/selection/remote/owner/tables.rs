//! Flushes and compactions share one admission path and one ordered
//! prepare/commit protocol. Only the live writer can select staged outputs.
use super::{
    stopped, Arc, CacheOwner, CloudSelection, Command, Fs, Identity, Mailbox, MidgeError,
    MidgeResult, OperationDeadline, Sender, Weak, Writer,
};
use crate::selection::invalid;

#[derive(Clone)]
pub(super) struct TableHandle {
    mailbox: Weak<Mailbox>,
}

impl CacheOwner {
    pub(super) fn table_handle(&self) -> TableHandle {
        TableHandle {
            mailbox: self
                .mailbox
                .as_ref()
                .map(Arc::downgrade)
                .unwrap_or_default(),
        }
    }
}

impl TableHandle {
    pub(super) fn check(
        &self,
        installed: &CloudSelection,
        fs: &Arc<dyn Fs>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout(
                "cloud table publication expired".into(),
            ));
        }
        let mailbox = self.mailbox.upgrade().ok_or_else(stopped)?;
        mailbox.check(fs, installed.writer_epoch())?;
        if mailbox.database != installed.root().database
            || mailbox.namespace != installed.namespace
            || !mailbox.stores.same_handles(&installed.stores)
        {
            return Err(MidgeError::Fenced("foreign cloud table selection".into()));
        }
        if installed.has_pending_intents() {
            return Err(MidgeError::WriteConflict(
                "unresolved cloud table intent".into(),
            ));
        }
        // A provider read must not keep the control worker alive during shutdown.
        drop(mailbox);
        installed.stores.check_prefix(
            &installed.stores.sst,
            installed.root().database,
            installed.namespace,
            deadline,
        )
    }

    pub(super) fn submit<T>(
        &self,
        deadline: &OperationDeadline,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<T> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud table staging expired".into()));
        }
        // A sender exists only during nonblocking enqueue. Neither staging
        // nor waiting for the reply can hold shutdown open.
        let receipt = self
            .mailbox
            .upgrade()
            .ok_or_else(stopped)?
            .submit(command)?;
        receipt.recv_timeout(deadline.remaining()).map_err(|_| {
            MidgeError::OutcomeUnknown("cloud table publication receipt unavailable".into())
        })?
    }
}

impl Writer {
    pub(super) fn publish_table_edit(
        &mut self,
        installed: &CloudSelection,
        deadline: &OperationDeadline,
        prepare: impl FnOnce(&mut Self, Identity) -> MidgeResult<()>,
        verify: impl FnOnce(&CloudSelection) -> MidgeResult<()>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.cache_worker(deadline)?;
        if !installed.matches_catalog(self) {
            return Err(MidgeError::WriteConflict(
                "cloud table catalog changed".into(),
            ));
        }
        let intent = *uuid::Uuid::new_v4().as_bytes();
        let publication = *uuid::Uuid::new_v4().as_bytes();
        if let Err(error) = prepare(self, intent) {
            return Err(if self.fenced {
                self.unresolved_table_edit(&error)
            } else {
                error
            });
        }
        // Once prepare may be selected, any missing final proof requires
        // recovery before either the writer or its private cache can advance.
        let flush = self.catalog.is_flush(intent);
        let remove_only = self.catalog.remove_only(intent);
        self.publish_catalog(publication, deadline, flush, |catalog| {
            catalog.settle(intent)
        })
        .and_then(|()| {
            if remove_only {
                cntryl_midge_core::failpoints::fail_point!(
                    "midge::compaction::remove_only_committed"
                );
            }
            self.read_selection()
        })
        .and_then(|selected| {
            let root = selected.root();
            if root.publication != publication
                || root.manifest.id != publication
                || root.intents.id != publication
                || selected.has_pending_intents()
            {
                return Err(invalid("cloud table receipt mismatch"));
            }
            verify(&selected)?;
            Ok(selected)
        })
        .map_err(|error| self.unresolved_table_edit(&error))
    }

    fn unresolved_table_edit(&mut self, error: &MidgeError) -> MidgeError {
        self.fenced = true;
        if let Some(cache) = &self.cache {
            cache.fence();
        }
        MidgeError::OutcomeUnknown(format!("unresolved cloud table publication: {error}"))
    }
}
