//! The owner orders a family edit after the exact published private cut.
//! Only the confirmed catalog can be installed in the runtime.
use super::{
    Arc, CacheOwner, CloudSelection, Command, MidgeError, MidgeResult, OperationDeadline, Receiver,
    SelectedWalPrefix, Writer,
};
use crate::selection::Identity;

pub enum FamilyChange {
    Create(String),
    Drop(u32),
}

pub struct FamilyEdit {
    pub installed: Arc<CloudSelection>,
    pub prefix: SelectedWalPrefix,
    pub cloud_through: u64,
    pub publication: Identity,
    pub change: FamilyChange,
    pub deadline: OperationDeadline,
}

impl CacheOwner {
    /// Submit one conditional catalog change to the control worker.
    ///
    /// # Errors
    /// Refuses a full or closed queue. A lost receipt after submission
    /// requires reconciliation before the caller can admit further writes.
    pub fn edit_family(
        &self,
        edit: FamilyEdit,
    ) -> MidgeResult<Receiver<MidgeResult<Arc<CloudSelection>>>> {
        self.submit(|reply| Command::Family(edit, reply))
    }
}

impl Writer {
    pub(super) fn edit_family(
        &mut self,
        edit: &FamilyEdit,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Arc<CloudSelection>> {
        self.check()?;
        if !edit.installed.matches_catalog(self) {
            return Err(MidgeError::Fenced("cloud family catalog changed".into()));
        }
        // A fresh writer's reservation floor may exceed the published WAL
        // tip. Verify both positions independently. An idle seal consumes
        // no IDs and verifies the cache behind all earlier worker requests.
        let cut = self.seal_cache(deadline)?;
        let through = self
            .wal_tip()
            .map_or(self.selected.anchor_sequence, |tip| tip.last_sequence);
        if cut.next() != edit.prefix || cut.tip != self.wal_tip() || through != edit.cloud_through {
            return Err(MidgeError::Fenced(
                "family edit requires a drained private WAL".into(),
            ));
        }
        let published = match &edit.change {
            FamilyChange::Create(name) => self
                .create_family(name, edit.publication, deadline)
                .map(drop),
            FamilyChange::Drop(id) => self.drop_family(*id, edit.publication, deadline),
        };
        published.map_err(|error| {
            if self.fenced {
                MidgeError::OutcomeUnknown(format!("unresolved cloud family publication: {error}"))
            } else {
                error
            }
        })?;
        self.read_selection().map_err(|error| {
            MidgeError::OutcomeUnknown(format!(
                "cloud family edit committed but its read selection is unavailable: {error}"
            ))
        })
    }
}
