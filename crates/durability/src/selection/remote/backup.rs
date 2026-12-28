//! A backup is a separate namespace with a released control record. Only
//! restore accepts that role. Every copy has its own provider identities.
use super::{
    history, invalid, BlockingCloud, Control, ControlStore, Identity, MidgeResult, Namespace,
    OperationDeadline, Roles, Root, Selected, Snapshot, StoragePrecondition,
};
use crate::selection::objects::CopyObjects;
use cntryl_midge_core::common::resource_budget::ResourceBudget;

impl ControlStore {
    /// Copy exactly the selected remote cut to an exclusive backup prefix.
    /// The caller pins the source against reclamation throughout the copy.
    ///
    /// # Errors
    /// Rejects damaged state, insufficient memory and occupied destinations.
    pub fn backup(
        &self,
        target: &Self,
        attempt: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        let (control, _, snapshot) = self.recover(deadline)?;
        self.copy_selection(
            target,
            Namespace::new(self.database, attempt, Roles::BACKUP)?,
            control.epoch,
            snapshot,
            memory,
            deadline,
        )
    }

    /// Rebind a verified backup to a new store. The first writer must claim
    /// an epoch above all source owners and reserve fresh sequence and segment IDs.
    ///
    /// # Errors
    /// Rejects live namespaces, damaged backups and failed publication.
    pub fn restore(
        &self,
        target: &Self,
        attempt: Identity,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        if !Namespace::read_cloud(&self.cloud, "", deadline)?
            .is_some_and(|ns| ns.matches_backup(self.database))
        {
            return Err(invalid("foreign cloud backup namespace"));
        }
        let (control, _, snapshot) = self.read_selection(deadline)?;
        if control.expires != 0 {
            return Err(invalid("active owner in backup"));
        }
        self.copy_selection(
            target,
            Namespace::new(self.database, attempt, Roles::CONTROL)?,
            control.epoch,
            snapshot,
            memory,
            deadline,
        )
    }

    fn copy_selection(
        &self,
        target: &Self,
        claim: Namespace,
        epoch: u64,
        mut snapshot: Snapshot,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        if self.database != target.database || epoch == u64::MAX {
            return Err(invalid("foreign destination or exhausted epoch"));
        }
        let mut root = Root {
            generation: snapshot
                .root
                .generation
                .checked_add(1)
                .ok_or_else(|| invalid("selection generation overflow"))?,
            predecessor: snapshot.root.identity()?,
            publication: *uuid::Uuid::new_v4().as_bytes(),
            ..snapshot.root.clone()
        };
        let copy = CopyObjects {
            source: BlockingCloud::new(&self.cloud, deadline),
            target: BlockingCloud::new(&target.cloud, deadline),
            memory,
        };
        claim.claim_cloud(&target.cloud, "", deadline)?;
        history::copy_to(&copy, &mut root)?;
        snapshot.catalog.copy_to(&copy, &mut root)?;
        root.validate_after(&snapshot.root)?;
        let catalog = super::Catalog::read_cloud(&copy.target, &root)?;
        let tip = history::walk(&copy.target, &root, &catalog, |_, _| Ok(()))?;
        if tip != snapshot.tip {
            return Err(invalid("copied WAL tip differs from selection"));
        }
        let selected = Selected::stage(&copy.target, &root)?;
        let released = Control {
            database: root.database,
            revision: 1,
            attempt: *uuid::Uuid::new_v4().as_bytes(),
            epoch,
            owner: [0; 16],
            handoff: None,
            recovering_cache: None,
            expires: 0,
            selected,
        };
        target.compare(&released, &StoragePrecondition::IfAbsent, deadline)?;
        Ok(root)
    }
}
