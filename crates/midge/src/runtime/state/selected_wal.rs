//! Transfer the selected journal once. Catalog publication is owned by the
//! local journal or by the cloud control worker, never by both.
use super::{Arc, Duration, Fs, MidgeError, MidgeResult, WalState};
use crate::runtime::wal_history::WalHistory;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::local::{CatalogHandle, Journal};
use cntryl_midge_durability::selection::remote::{CacheOwner, CloudSelection};
use cntryl_midge_durability::wal::WalWriter;
use parking_lot::Mutex;

pub(super) struct SelectedJournal {
    writer: Mutex<Option<Box<dyn WalWriter>>>,
    authority: Authority,
}

enum Authority {
    Local {
        catalog: CatalogHandle,
        memory: ResourceBudget,
    },
    Private(CacheOwner),
}

impl TryFrom<(Journal, ResourceBudget)> for WalState {
    type Error = MidgeError;

    fn try_from((journal, memory): (Journal, ResourceBudget)) -> MidgeResult<Self> {
        let (writer, catalog) = journal.into_writer_with_catalog(memory.clone())?;
        Self::with_journal(writer, Authority::Local { catalog, memory })
    }
}

impl WalState {
    pub(super) fn with_cache(writer: Box<dyn WalWriter>, owner: CacheOwner) -> MidgeResult<Self> {
        Self::with_journal(writer, Authority::Private(owner))
    }

    fn with_journal(writer: Box<dyn WalWriter>, authority: Authority) -> MidgeResult<Self> {
        let prefix = writer
            .selected_prefix()
            .ok_or_else(|| MidgeError::Fenced("journal writer has no selection".into()))?;
        Ok(Self {
            selected: Some(prefix),
            journal: Some(Box::new(SelectedJournal {
                authority,
                writer: Mutex::new(Some(writer)),
            })),
            ..Self::new(WalHistory::in_memory(prefix.writer_epoch))
        })
    }

    pub(crate) fn cloud_owner(&self) -> Option<&CacheOwner> {
        match &self.journal.as_deref()?.authority {
            Authority::Private(owner) => Some(owner),
            Authority::Local { .. } => None,
        }
    }

    pub(crate) fn release_cloud(
        &mut self,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> MidgeResult<()> {
        let private = self
            .journal
            .take_if(|journal| matches!(journal.authority, Authority::Private(_)));
        match private.map(|journal| journal.authority) {
            Some(Authority::Private(owner)) => owner.release(deadline),
            _ => Err(MidgeError::Fenced("no cloud session to release".into())),
        }
    }

    pub(super) fn check_cloud_selection(
        &self,
        fs: &Arc<dyn Fs>,
        selected: &CloudSelection,
    ) -> MidgeResult<()> {
        let epoch = selected.writer_epoch();
        self.check_journal_epoch(epoch)?;
        self.cloud_owner()
            .ok_or_else(|| MidgeError::Fenced("missing private journal".into()))?
            .check(fs, epoch)
    }

    pub(crate) fn local_memory(&self) -> MidgeResult<&ResourceBudget> {
        match self.journal.as_deref().map(|journal| &journal.authority) {
            Some(Authority::Local { memory, .. }) => Ok(memory),
            _ => Err(MidgeError::Fenced(
                "local journal budget unavailable".into(),
            )),
        }
    }

    pub(crate) fn local_catalog(&self) -> MidgeResult<&CatalogHandle> {
        match self.journal.as_deref().map(|journal| &journal.authority) {
            Some(Authority::Local { catalog, .. }) => Ok(catalog),
            _ => Err(MidgeError::Fenced("local catalog unavailable".into())),
        }
    }

    pub(super) fn check_local_epoch(&self, epoch: u64) -> MidgeResult<()> {
        self.check_journal_epoch(epoch)?;
        self.local_catalog()?;
        Ok(())
    }

    pub(super) fn check_journal_epoch(&self, epoch: u64) -> MidgeResult<&SelectedJournal> {
        self.journal
            .as_deref()
            .filter(|_| self.selected.is_some_and(|p| p.writer_epoch == epoch))
            .ok_or_else(|| MidgeError::Fenced("missing or stale journal".into()))
    }

    pub(crate) fn take_selected_writer(
        &self,
        fs: &Arc<dyn Fs>,
        epoch: u64,
        timeout: Duration,
    ) -> MidgeResult<Option<Box<dyn WalWriter>>> {
        if self.selected.is_none() && self.journal.is_none() {
            return Ok(None);
        }
        let journal = self.check_journal_epoch(epoch)?;
        let mut pending = journal.writer.lock();
        let writer = pending
            .as_ref()
            .ok_or_else(|| MidgeError::Fenced("journal writer already transferred".into()))?;
        if writer.selected_prefix() != self.selected {
            return Err(MidgeError::Fenced("journal startup prefix changed".into()));
        }
        // A failed claim leaves the writer available to its rightful owner.
        match &journal.authority {
            Authority::Local { catalog, .. } => {
                let selection = catalog.selected(timeout)?;
                if !selection.belongs_to(fs) || selection.root().epoch != epoch {
                    return Err(MidgeError::Fenced("foreign journal at startup".into()));
                }
            }
            Authority::Private(owner) => owner.check(fs, epoch)?,
        }
        Ok(pending.take())
    }
}
