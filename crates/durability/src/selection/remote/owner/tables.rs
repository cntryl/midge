//! Flushes and compactions share one admission path and one ordered
//! prepare/commit protocol. Only the live writer can select staged outputs.
use super::super::WalRetirement;
use super::{
    bounded, stopped, thread, Arc, CacheOwner, CloudSelection, Command, Duration, Fs, Identity,
    Instant, Mailbox, MidgeError, MidgeResult, OperationDeadline, Sender, TrySendError, Weak,
    Writer, DEFAULT_STORAGE_IO_TIMEOUT,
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
    pub(super) fn discard_staging(
        &self,
        fs: &Arc<dyn Fs>,
        installed: &CloudSelection,
        candidate: &crate::selection::table::VerifiedTable,
    ) -> MidgeResult<()> {
        self.check_selection(installed, fs)?;
        installed
            .catalog()
            .discard_candidate(fs.as_ref(), candidate)
    }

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
        self.check_selection(installed, fs)?;
        // A provider read must not keep the control worker alive during shutdown.
        installed.stores.check_prefix(
            &installed.stores.sst,
            installed.root().database,
            installed.namespace,
            deadline,
        )
    }

    pub(super) fn check_selection(
        &self,
        installed: &CloudSelection,
        fs: &Arc<dyn Fs>,
    ) -> MidgeResult<()> {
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
        Ok(())
    }

    pub(super) fn submit<T>(
        &self,
        deadline: &OperationDeadline,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<T> {
        self.request(deadline, command, || {
            MidgeError::OutcomeUnknown("cloud table publication receipt unavailable".into())
        })
    }

    pub(super) fn request<T>(
        &self,
        deadline: &OperationDeadline,
        command: impl FnOnce(Sender<MidgeResult<T>>) -> Command,
        unavailable: impl FnOnce() -> MidgeError,
    ) -> MidgeResult<T> {
        if deadline.is_expired() {
            return Err(MidgeError::Timeout("cloud table staging expired".into()));
        }
        // A sender exists only during nonblocking enqueue. Neither staging
        // nor waiting for the reply can hold shutdown open.
        let (response, receipt) = bounded(1);
        let mut command = command(response);
        loop {
            let mailbox = self.mailbox.upgrade().ok_or_else(stopped)?;
            match mailbox.requests.try_send(command) {
                Ok(()) => break,
                Err(TrySendError::Disconnected(_)) => return Err(stopped()),
                // The output is already uploaded. Another command holds the
                // only slot, so wait for it instead of discarding the work.
                Err(TrySendError::Full(refused)) => command = refused,
            }
            drop(mailbox);
            if deadline.is_expired() {
                return Err(MidgeError::Busy("cloud control queue full".into()));
            }
            thread::sleep(Duration::from_millis(1));
        }
        receipt
            .recv_timeout(deadline.remaining())
            .map_err(|_| unavailable())?
    }
}

impl Writer {
    pub(super) fn check_table_edit(
        &mut self,
        installed: &CloudSelection,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        self.cache_worker(deadline)?;
        if !installed.matches_catalog(self) {
            return Err(MidgeError::WriteConflict(
                "cloud table catalog changed".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn publish_table_edit(
        &mut self,
        installed: &CloudSelection,
        deadline: &OperationDeadline,
        checked: Option<&super::super::history::CheckedWal>,
        prepare: impl FnOnce(&mut Self, Identity) -> MidgeResult<()>,
        verify: impl FnOnce(&CloudSelection) -> MidgeResult<()>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.check_table_edit(installed, deadline)?;
        let intent = *uuid::Uuid::new_v4().as_bytes();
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
        if flush {
            cntryl_midge_core::failpoints::fail_point!(
                "midge::flush::after_publication_intent_before_manifest"
            );
        }
        let remove_only = self.catalog.remove_only(intent);
        let publication = self.settle_table_edit(intent, checked, deadline)?;
        if remove_only {
            cntryl_midge_core::failpoints::fail_point!("midge::compaction::remove_only_committed");
        }
        self.table_receipt(publication, verify)
    }

    /// The selected intent keeps this writer from doing anything else, so
    /// stage its settlement again while no control change is uncertain.
    fn settle_table_edit(
        &mut self,
        intent: Identity,
        checked: Option<&super::super::history::CheckedWal>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Identity> {
        let policy = cntryl_midge_storage::cloud::WalUploadRetryPolicy::default();
        let mut failures = 0_u32;
        loop {
            let publication = *uuid::Uuid::new_v4().as_bytes();
            let retirement = checked.map_or(WalRetirement::Keep, WalRetirement::Checked);
            let result = self.publish_catalog(publication, deadline, retirement, |catalog| {
                catalog.settle(intent)
            });
            let Err(error) = result else {
                return Ok(publication);
            };
            failures = failures.saturating_add(1);
            let delay = policy.delay_after(failures);
            if self.fenced || !super::super::is_temporary(&error) || deadline.remaining() <= delay {
                return Err(self.unresolved_table_edit(&error));
            }
            // Wait like an idle worker, which keeps renewing the lease.
            let idle = crossbeam::channel::never::<()>();
            self.receive_until(
                &idle,
                DEFAULT_STORAGE_IO_TIMEOUT,
                Some(Instant::now() + delay),
            )
            .map_err(|error| self.unresolved_table_edit(&error))?;
        }
    }

    pub(super) fn table_receipt(
        &mut self,
        publication: Identity,
        verify: impl FnOnce(&CloudSelection) -> MidgeResult<()>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.read_selection()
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

    pub(super) fn unresolved_table_edit(&mut self, error: &MidgeError) -> MidgeError {
        self.fenced = true;
        if let Some(cache) = &self.cache {
            cache.fence();
        }
        MidgeError::OutcomeUnknown(format!("unresolved cloud table publication: {error}"))
    }
}
