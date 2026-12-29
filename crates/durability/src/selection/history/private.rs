//! Track only history pages created by this private writer. A staged cut
//! can still reference a superseded head until the entire cut is published.

use super::{history_path, Fs, MidgeResult, Page, Reference, Root};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_storage::LocalStorageBudget;

pub(in crate::selection) struct PrivateHistory {
    storage: LocalStorageBudget,
    memory: ResourceBudget,
    pages: Vec<(Reference, ResourceReservation)>,
}

impl PrivateHistory {
    pub(in crate::selection) fn new(storage: LocalStorageBudget, memory: ResourceBudget) -> Self {
        Self {
            storage,
            memory,
            pages: Vec::new(),
        }
    }

    pub(super) fn admit(&self, bytes: usize) -> MidgeResult<ResourceReservation> {
        let charge = self.memory.reserve(
            2 * size_of::<(Reference, ResourceReservation)>(),
            "private history references",
        )?;
        self.storage.admit_wal_control_bytes(bytes as u64)?;
        Ok(charge)
    }

    pub(super) fn record(&mut self, reference: Reference, charge: ResourceReservation) {
        self.pages.push((reference, charge));
    }

    /// Called under the writer epoch after the exact private ROOT is checked.
    /// Keep the whole chain while any prefix remains outside the shared cut.
    pub(in crate::selection) fn reclaim(&mut self, fs: &dyn Fs, current: &Root) {
        if current.wal.is_some() || current.remote_ancestor.is_none() {
            return;
        }
        for (reference, _charge) in std::mem::take(&mut self.pages) {
            if Page::read(fs, current, &reference).is_ok()
                && fs.remove_file(&history_path(reference.id)).is_ok()
            {
                self.storage.settle_local_wal_admission(reference.length, 0);
            }
        }
    }
}
