//! Flushes and compactions share one admission path and one ordered
//! publication. Only the live writer can select staged outputs.
use super::super::{Catalog, WalRetirement};
use super::{
    bounded, stopped, thread, Arc, CacheOwner, CloudSelection, Command, Duration, Fs, Identity,
    Instant, Mailbox, MidgeError, MidgeResult, OperationDeadline, Sender, TrySendError, Weak,
    Writer, DEFAULT_STORAGE_IO_TIMEOUT,
};
use crate::selection::{invalid, table::VerifiedTable};
use cntryl_midge_storage::cloud::{CloudRetryPolicy, WalUploadRetryPolicy};
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone)]
pub(super) struct TableHandle {
    mailbox: Weak<Mailbox>,
}

/// Decides once whether a queued edit runs: the worker starts it, or its
/// caller withdraws it. A withdrawn or refused edit was certainly not
/// published, so its caller can drop the outputs and need not treat the
/// outcome as uncertain.
#[derive(Clone, Default)]
pub(super) struct Turn(Arc<AtomicU8>);

impl Turn {
    const STARTED: u8 = 1;
    const WITHDRAWN: u8 = 2;
    const REFUSED: u8 = 3;

    fn settle(&self, state: u8) -> bool {
        let settled = self
            .0
            .compare_exchange(0, state, Ordering::AcqRel, Ordering::Acquire);
        settled.map_or_else(|earlier| earlier == state, |_| true)
    }

    /// Whether the worker may run the edit. Only the worker calls this, once.
    pub(super) fn start(&self) -> bool {
        self.settle(Self::STARTED)
    }

    /// The worker started the edit, and it ended without a control change.
    pub(super) fn refuse(&self) {
        self.0.store(Self::REFUSED, Ordering::Release);
    }

    /// Whether the edit never ran and never will.
    fn withdraw(&self) -> bool {
        self.settle(Self::WITHDRAWN)
    }

    /// Whether no control change can ever select the edit's outputs.
    pub(super) fn is_unpublished(&self) -> bool {
        self.withdraw() || self.0.load(Ordering::Acquire) == Self::REFUSED
    }
}

/// Delete uploaded outputs that no edit selected. The time is short because a
/// failure only leaves an unreachable object.
pub(super) fn discard_unpublished(installed: &CloudSelection, outputs: &[VerifiedTable]) {
    let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
    for output in outputs {
        output.discard_unsubmitted(&installed.stores.sst, &deadline);
    }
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
        candidate: &VerifiedTable,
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
        turn: &Turn,
        command: impl FnOnce(Turn, Sender<MidgeResult<T>>) -> Command,
    ) -> MidgeResult<T> {
        let queued = turn.clone();
        self.request(
            deadline,
            |reply| command(queued, reply),
            || {
                if turn.withdraw() {
                    MidgeError::Timeout("cloud table publication never got its turn".into())
                } else {
                    MidgeError::OutcomeUnknown("cloud table publication receipt unavailable".into())
                }
            },
        )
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
                Err(TrySendError::Disconnected(_)) => return Err(mailbox.stopped()),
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

    /// Select the result of `stage` with one control change. Until then no
    /// reader can see any part of the edit, so a refused attempt leaves the
    /// writer as it was.
    pub(super) fn publish_table_edit(
        &mut self,
        installed: &CloudSelection,
        deadline: &OperationDeadline,
        checked: Option<&super::super::history::CheckedWal>,
        stage: impl Fn(&mut Catalog, Identity) -> MidgeResult<()>,
        verify: impl FnOnce(&CloudSelection) -> MidgeResult<()>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.check_table_edit(installed, deadline)?;
        let policy = WalUploadRetryPolicy::default();
        let mut failures = 0_u32;
        let (publication, remove_only) = loop {
            let publication = *uuid::Uuid::new_v4().as_bytes();
            let retirement = checked.map_or(WalRetirement::Keep, WalRetirement::Checked);
            let root = self.selected.clone();
            let result = self.publish_catalog(publication, deadline, retirement, |catalog| {
                stage(catalog, publication)?;
                let remove_only = catalog.remove_only(publication);
                catalog.settle_staged(publication, &root)?;
                Ok(remove_only)
            });
            let error = match result {
                Ok(remove_only) => break (publication, remove_only),
                Err(error) if self.fenced => return Err(self.unresolved_table_edit(&error)),
                Err(error) => error,
            };
            // The outputs are already uploaded, so a brief failure should not
            // discard them. A longer one must not hold up this thread, which
            // also publishes the WAL.
            failures = failures.saturating_add(1);
            let delay = policy.delay_after(failures);
            if !super::super::is_temporary(&error)
                || failures > CloudRetryPolicy::default().max_retries
                || deadline.remaining() <= delay
            {
                return Err(error);
            }
            // Wait like an idle worker, which keeps renewing the lease.
            let idle = crossbeam::channel::never::<()>();
            self.receive_until(
                &idle,
                DEFAULT_STORAGE_IO_TIMEOUT,
                Some(Instant::now() + delay),
            )?;
        };
        if remove_only {
            cntryl_midge_core::failpoints::fail_point!("midge::compaction::remove_only_committed");
        }
        self.table_receipt(publication, verify)
    }

    /// Tell the caller when `result` proves that nothing selected its outputs.
    /// `apply` fences this writer before it submits a control change, and only
    /// a confirmed change lifts that. So an error without it came earlier.
    pub(super) fn settle_turn<T>(&self, turn: &Turn, result: &MidgeResult<T>) {
        if result.is_err() && !self.fenced {
            turn.refuse();
        }
    }

    pub(super) fn table_receipt(
        &mut self,
        publication: Identity,
        verify: impl FnOnce(&CloudSelection) -> MidgeResult<()>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.read_edit()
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
        self.loss = Some(format!("unresolved cloud table publication: {error}"));
        if let Some(cache) = &self.cache {
            cache.fence();
        }
        MidgeError::OutcomeUnknown(format!("unresolved cloud table publication: {error}"))
    }
}
