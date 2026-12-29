//! A backup is a separate namespace with a released control record. Only
//! restore accepts that role. Every copy has its own provider identities.
use super::{
    history, invalid, Arc, BlockingCloud, CloudSelection, Control, ControlStore, Identity, Link,
    MidgeError, MidgeResult, Namespace, OperationDeadline, Roles, Root, Selected, Snapshot,
    StoragePrecondition, Writer, MAX_ROOT_BYTES,
};
use crate::selection::{local, objects::CopyObjects, wal::initial_prefix};
use crate::wal::traits::SelectedWalPrefix;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};

/// Positions observed together under the runtime's mutation barrier.
pub struct BackupCapture {
    pub installed: Arc<CloudSelection>,
    pub prefix: SelectedWalPrefix,
    pub cloud_through: u64,
    pub applied: u64,
    pub memory: ResourceBudget,
    pub deadline: OperationDeadline,
}

/// A confirmed immutable selection. Copying it requires no writer authority
/// and never looks up the current control record again.
pub struct CloudBackupCut {
    source: ControlStore,
    selected: Selected,
    root: Root,
    tip: Option<Link>,
    through: u64,
    memory: ResourceBudget,
    _charge: ResourceReservation,
}

impl Writer {
    pub(super) fn capture_backup(
        &self,
        request: &BackupCapture,
        deadline: &OperationDeadline,
    ) -> MidgeResult<CloudBackupCut> {
        self.cache_worker(deadline)?;
        if !request.installed.matches_catalog(self) || request.installed.has_pending_intents() {
            return Err(MidgeError::Fenced("cloud backup catalog changed".into()));
        }
        let root = &self.selected;
        let payload = usize::try_from(root.manifest.length.saturating_add(root.intents.length))
            .map_err(|_| invalid("cloud backup catalog extent"))?;
        let bytes = self
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(2 * MAX_ROOT_BYTES + size_of::<CloudBackupCut>());
        let charge = request.memory.reserve(bytes, "captured cloud backup")?;
        self.check_backup_prefix(request)?;
        let mut through = request.cloud_through;
        for (family, _) in self.catalog.families() {
            through = through.max(self.catalog.family_frontier(family)?);
        }
        if through != request.applied {
            return Err(MidgeError::Fenced(
                "cloud backup does not cover the applied cut".into(),
            ));
        }
        let (control, version) = self
            .store
            .load(&BlockingCloud::new(&self.store.cloud, deadline))?;
        if control != self.current
            || version != self.version
            || control.selected.digest != root.identity()?
        {
            return Err(MidgeError::Fenced("cloud backup writer changed".into()));
        }
        self.cache_worker(deadline)?;
        Ok(CloudBackupCut {
            source: self.store.clone(),
            selected: control.selected,
            root: root.clone(),
            tip: self.tip,
            through,
            memory: request.memory.clone(),
            _charge: charge,
        })
    }

    // A timed-out caller can resume writes before this command runs. Never
    // rotate its private WAL here. The empty header commits to the exact tip.
    fn check_backup_prefix(&self, request: &BackupCapture) -> MidgeResult<()> {
        let cache = self
            .cache
            .as_ref()
            .ok_or_else(|| invalid("missing private cache"))?;
        let private = local::read(cache.fs.as_ref(), self.selected.database)?;
        let prefix = request.prefix;
        let empty = initial_prefix(&private, prefix.segment_id, self.tip)?;
        let wal = self
            .tip
            .map_or(self.selected.anchor_sequence, |tip| tip.last_sequence);
        if private.epoch != self.current.epoch
            || private.owner != self.current.owner
            || private.active != Some(empty)
            || private.sequence_limit != self.selected.sequence_limit
            || prefix.writer_epoch != private.epoch
            || prefix.sequence_limit != private.sequence_limit
            || prefix.end_offset != empty.end
            || prefix.through != wal.max(self.sequence_floor)
            || request.cloud_through != wal
        {
            return Err(MidgeError::Fenced(
                "cloud backup requires a drained private prefix".into(),
            ));
        }
        Ok(())
    }
}

impl CloudBackupCut {
    #[must_use]
    pub fn root(&self) -> &Root {
        &self.root
    }

    #[must_use]
    pub fn through(&self) -> u64 {
        self.through
    }

    /// Copy only the captured generation to a new, exclusive backup prefix.
    /// The catalog and transfer budget remain live through final publication.
    ///
    /// # Errors
    /// Rejects changed source objects, insufficient memory and occupied targets.
    pub fn copy_to(
        self,
        target: &ControlStore,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        let io = BlockingCloud::new(&self.source.cloud, deadline);
        let root = self.selected.read(&io, self.source.database)?;
        if root != self.root {
            return Err(invalid("captured cloud root changed"));
        }
        let catalog = super::Catalog::read_cloud(&io, &root)?;
        self.source.copy_selection(
            target,
            Namespace::new(root.database, attempt, Roles::BACKUP)?,
            root.epoch,
            Snapshot {
                root,
                catalog,
                tip: self.tip,
            },
            &self.memory,
            deadline,
        )
    }
}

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
