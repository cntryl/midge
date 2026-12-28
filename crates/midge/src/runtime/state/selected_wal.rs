//! Move a recovered local journal into the WAL actor once. The catalog
//! handle stays with the runtime and observes the worker's exact selection.
use super::{Arc, Duration, Fs, MidgeError, MidgeResult, WalState};
use crate::runtime::wal_history::WalHistory;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::local::{CatalogHandle, Journal};
use cntryl_midge_durability::wal::WalWriter;
use parking_lot::Mutex;

pub(super) struct LocalJournal {
    catalog: CatalogHandle,
    memory: ResourceBudget,
    writer: Mutex<Option<Box<dyn WalWriter>>>,
}

impl TryFrom<(Journal, ResourceBudget)> for WalState {
    type Error = MidgeError;

    fn try_from((journal, memory): (Journal, ResourceBudget)) -> MidgeResult<Self> {
        let (writer, catalog) = journal.into_writer_with_catalog(memory.clone())?;
        let prefix = writer
            .selected_prefix()
            .ok_or_else(|| MidgeError::Fenced("local writer has no selection".into()))?;
        Ok(Self {
            selected: Some(prefix),
            local_journal: Some(Box::new(LocalJournal {
                catalog,
                memory,
                writer: Mutex::new(Some(writer)),
            })),
            ..Self::new(WalHistory::in_memory(prefix.writer_epoch))
        })
    }
}

impl WalState {
    pub(crate) fn local_memory(&self) -> MidgeResult<&ResourceBudget> {
        self.local_journal
            .as_ref()
            .map(|local| &local.memory)
            .ok_or_else(|| MidgeError::Fenced("local journal budget unavailable".into()))
    }

    pub(crate) fn local_catalog(&self) -> MidgeResult<&CatalogHandle> {
        self.local_journal
            .as_ref()
            .map(|local| &local.catalog)
            .ok_or_else(|| MidgeError::Fenced("local catalog unavailable".into()))
    }

    pub(super) fn check_local_epoch(&self, epoch: u64) -> MidgeResult<&LocalJournal> {
        self.local_journal
            .as_deref()
            .filter(|_| self.selected.is_some_and(|p| p.writer_epoch == epoch))
            .ok_or_else(|| MidgeError::Fenced("missing or stale local journal".into()))
    }

    pub(crate) fn take_local_writer(
        &self,
        fs: &Arc<dyn Fs>,
        epoch: u64,
        timeout: Duration,
    ) -> MidgeResult<Option<Box<dyn WalWriter>>> {
        if self.selected.is_none() && self.local_journal.is_none() {
            return Ok(None);
        }
        let journal = self.check_local_epoch(epoch)?;
        let mut pending = journal.writer.lock();
        let writer = pending
            .as_ref()
            .ok_or_else(|| MidgeError::Fenced("journal writer already transferred".into()))?;
        if writer.selected_prefix() != self.selected {
            return Err(MidgeError::Fenced("journal startup prefix changed".into()));
        }
        // Recheck ROOT and the local lease before transferring ownership.
        // A failed claim leaves the writer available to its rightful owner.
        let selection = journal.catalog.selected(timeout)?;
        if !selection.belongs_to(fs) || selection.root().epoch != epoch {
            return Err(MidgeError::Fenced("foreign journal at startup".into()));
        }
        Ok(pending.take())
    }
}
