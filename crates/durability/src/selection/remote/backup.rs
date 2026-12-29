//! Backup namespaces share a creation attempt and a released control record.
//! Only restore accepts those roles. Every copy has its own provider identities.
use super::{
    history, invalid, Catalog, CloudCheckpoint, Control, ControlStore, Identity, Link, MidgeResult,
    OperationDeadline, Purpose, Root, Selected, Snapshot, StoragePrecondition, Writer,
    MAX_ROOT_BYTES,
};
use crate::selection::{local::BackupCut, objects::CopyObjects};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::{common::time::calendar::rfc3339, io::Fs};
use cntryl_midge_storage::cloud::CloudStorage;
use std::sync::Arc;
use time::UtcDateTime;

/// Retain a verified runtime checkpoint in the caller's backup budget.
pub struct BackupCapture {
    pub checkpoint: CloudCheckpoint,
    pub memory: ResourceBudget,
}

/// A confirmed immutable selection. Copying it requires no writer authority
/// and never looks up the current control record again.
pub struct CloudBackupCut {
    _pin: Arc<super::CloudSelection>,
    source: ControlStore,
    namespace: Identity,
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
        let root = &self.selected;
        let payload = usize::try_from(root.manifest.length.saturating_add(root.intents.length))
            .map_err(|_| invalid("cloud backup catalog extent"))?;
        let bytes = self
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(2 * MAX_ROOT_BYTES + size_of::<CloudBackupCut>());
        let charge = request.memory.reserve(bytes, "captured cloud backup")?;
        let selected = request.checkpoint.verify(self, deadline)?;
        self.cache_worker(deadline)?;
        Ok(CloudBackupCut {
            _pin: request.checkpoint.installed.clone(),
            source: self.store.clone(),
            namespace: self.current.namespace,
            selected,
            root: root.clone(),
            tip: self.tip,
            through: request.checkpoint.applied,
            memory: request.memory.clone(),
            _charge: charge,
        })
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

    /// Capture a colocated host archive using the original clock and budget.
    /// The caller publishes the CUT only after staging the verified objects.
    ///
    /// # Errors
    /// Rejects a changed cut, unverified table or occupied archive.
    pub fn copy_to_store(
        self,
        cloud: Arc<CloudStorage>,
        host: &Arc<dyn Fs>,
        attempt: Identity,
        deadline: &OperationDeadline,
    ) -> MidgeResult<BackupCut> {
        let target = ControlStore {
            stores: super::RemoteStores::new(cloud.clone(), cloud.clone(), cloud),
            ..self.source.clone()
        };
        let memory = self.memory.clone();
        let _window = memory.reserve(64 * 1024, "portable backup identity")?;
        let through = self.through;
        let captured_at = rfc3339(UtcDateTime::now());
        let root = self.copy_to(&target, attempt, deadline)?;
        let cut = BackupCut {
            root,
            attempt,
            through,
            captured_at,
            engine_version: env!("CARGO_PKG_VERSION").into(),
        };
        target.verify_backup(&cut, host, &memory, deadline)?;
        Ok(cut)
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
        self.source
            .check_namespaces(Purpose::Shared, self.namespace, deadline)?;
        let io = self.source.io(deadline);
        let root = self.selected.read(&io.control, self.source.database)?;
        if root != self.root {
            return Err(invalid("captured cloud root changed"));
        }
        let catalog = Catalog::read_cloud(&io.control, &io.sst, &root)?;
        self.source.copy_selection(
            target,
            (Purpose::Backup, attempt),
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
    /// Verify every selected object before admitting a host backup for restore.
    /// A decoded CUT cannot substitute for the released backup control.
    ///
    /// # Errors
    /// Refuses a mismatched claim, frontier, selection or table.
    pub fn verify_backup(
        &self,
        cut: &BackupCut,
        host: &Arc<dyn Fs>,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        let (control, _, snapshot) = self.read_selection(Purpose::Backup, deadline)?;
        if control.expires != 0
            || control.namespace != cut.attempt
            || snapshot.root != cut.root
            || snapshot.catalog.next_pending().is_some()
        {
            return Err(invalid("foreign or incomplete cloud backup"));
        }
        let mut through = snapshot
            .tip
            .map_or(cut.root.anchor_sequence, |tip| tip.last_sequence);
        for (family, _) in snapshot.catalog.families() {
            through = through.max(snapshot.catalog.family_frontier(family)?);
        }
        if through != cut.through {
            return Err(invalid(
                "cloud backup frontier differs from selected history",
            ));
        }
        let memory = memory.clone().into();
        for table in snapshot.catalog.selected_tables() {
            table.inspect_remote(host.clone(), self.stores.sst.clone(), deadline, &memory)?;
        }
        Ok(())
    }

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
            (Purpose::Backup, attempt),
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
        let (control, _, snapshot) = self.read_selection(Purpose::Backup, deadline)?;
        if control.expires != 0 {
            return Err(invalid("active owner in backup"));
        }
        self.copy_selection(
            target,
            (Purpose::Shared, attempt),
            control.epoch,
            snapshot,
            memory,
            deadline,
        )
    }

    fn copy_selection(
        &self,
        target: &Self,
        (purpose, namespace): (Purpose, Identity),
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
        let source = self.io(deadline);
        let destination = target.io(deadline);
        let wal = CopyObjects {
            source: source.wal,
            target: destination.wal,
            memory,
        };
        let sst = CopyObjects {
            source: source.sst,
            target: destination.sst,
            memory,
        };
        target.claim_namespaces(purpose, namespace, deadline)?;
        history::copy_to(&wal, &mut root)?;
        snapshot
            .catalog
            .copy_to(&destination.control, &sst, &mut root)?;
        root.validate_after(&snapshot.root)?;
        // Reopen the destination bindings without retaining two catalogs.
        drop(snapshot.catalog);
        let catalog = Catalog::read_cloud(&destination.control, &sst.target, &root)?;
        let tip = history::walk(&wal.target, &root, &catalog, |_, _| Ok(()))?;
        if tip != snapshot.tip {
            return Err(invalid("copied WAL tip differs from selection"));
        }
        let selected = Selected::stage(&destination.control, &root)?;
        let released = Control {
            database: root.database,
            namespace,
            revision: 1,
            attempt: *uuid::Uuid::new_v4().as_bytes(),
            epoch,
            owner: [0; 16],
            handoff: None,
            recovering_cache: None,
            expires: 0,
            selected,
        };
        target.compare(purpose, &released, &StoragePrecondition::IfAbsent, deadline)?;
        Ok(root)
    }
}
