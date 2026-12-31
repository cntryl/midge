//! Backup namespaces share a creation attempt and a released control record.
//! Only restore accepts those roles. Every copy has its own provider identities.
use super::{
    history, invalid, BlockingCloud, Catalog, CloudCheckpoint, Control, ControlStore, Identity,
    Link, MidgeError, MidgeResult, OperationDeadline, Purpose, Root, Selected, Snapshot,
    StoragePrecondition, Writer, MAX_ROOT_BYTES,
};
use crate::selection::{
    local::BackupCut,
    namespace::Namespace,
    objects::{CopyObjects, CopySource},
};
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
    // The installed view can be older than the root that the copy reads.
    _history: Arc<super::retirement::Cut>,
    source: ControlStore,
    namespace: Identity,
    selected: Selected,
    root: Root,
    tip: Option<Link>,
    through: u64,
    memory: ResourceBudget,
    _charge: ResourceReservation,
}

struct CopyCut {
    root: Root,
    catalog: Catalog,
    binding: CopySource,
    expected_tip: Option<Link>,
}

impl From<Snapshot> for CopyCut {
    fn from(snapshot: Snapshot) -> Self {
        Self {
            root: snapshot.root,
            catalog: snapshot.catalog,
            binding: CopySource::Selected,
            expected_tip: snapshot.tip,
        }
    }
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
            _history: self.retirement.pin(self.selected.generation, true)?,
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
            }
            .into(),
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
            snapshot.into(),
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
            snapshot.into(),
            memory,
            deadline,
        )
    }

    /// Verify a provider-restored object set whose version IDs were reassigned
    /// and publish it into a distinct, empty topology. The restored objects
    /// are read-only during this operation.
    ///
    /// # Errors
    /// Rejects live ownership, incomplete recovery or handoff, a damaged cut,
    /// insufficient memory, and occupied destinations.
    pub fn restore_provider_copy(
        source: super::RemoteStores,
        target: super::RemoteStores,
        clock: Arc<dyn super::Clock>,
        lease: (super::Duration, super::Duration),
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<Root> {
        let claim = Namespace::read_cloud(&source.control, "", deadline)?
            .ok_or_else(|| invalid("missing provider restore namespace"))?;
        let source = Self::with_stores(source, claim.database(), clock.clone(), lease.0, lease.1)?;
        let target = Self::with_stores(target, claim.database(), clock, lease.0, lease.1)?;
        let (epoch, cut, _metadata) = source.read_provider_copy(memory, deadline)?;
        source.copy_selection(
            &target,
            (Purpose::Shared, *uuid::Uuid::new_v4().as_bytes()),
            epoch,
            cut,
            memory,
            deadline,
        )
    }

    fn read_provider_copy(
        &self,
        memory: &ResourceBudget,
        deadline: &OperationDeadline,
    ) -> MidgeResult<(u64, CopyCut, Arc<ResourceReservation>)> {
        let roots = Arc::new(memory.reserve(4 * MAX_ROOT_BYTES, "provider restore roots")?);
        let io = BlockingCloud::new(&self.stores.control, deadline).with_reservation(roots);
        let (control, _) = self.load(&io)?;
        if control.expires != 0
            && self.clock.now_millis() <= control.expires.saturating_add(self.skew)
        {
            return Err(MidgeError::LeaseHeld(
                "provider restore has a live writer".into(),
            ));
        }
        if control.handoff.is_some() || control.recovering_cache.is_some() {
            return Err(invalid(
                "provider restore contains an incomplete writer transition",
            ));
        }
        self.check_namespaces(Purpose::Shared, control.namespace, deadline)?;
        let root = control.selected.read_restored(&io, self.database)?;
        if root.epoch > control.epoch
            || (root.epoch == control.epoch && control.expires != 0 && root.owner != control.owner)
        {
            return Err(invalid("provider restore root exceeds selected ownership"));
        }
        let binding = CopySource::ProviderRestore;
        let bytes = usize::try_from(root.manifest.length.saturating_add(root.intents.length))
            .map_err(|_| invalid("provider restore catalog extent"))?;
        let metadata =
            Arc::new(memory.reserve(bytes.saturating_mul(4), "provider restore catalog")?);
        let io = io.with_reservation(metadata.clone());
        let catalog = Catalog::read_cloud_source(&io, &root, binding)?;
        Ok((
            control.epoch,
            CopyCut {
                root,
                catalog,
                binding,
                expected_tip: None,
            },
            metadata,
        ))
    }

    fn copy_selection(
        &self,
        target: &Self,
        (purpose, namespace): (Purpose, Identity),
        epoch: u64,
        mut snapshot: CopyCut,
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
            binding: snapshot.binding,
        };
        let sst = CopyObjects {
            source: source.sst,
            target: destination.sst,
            memory,
            binding: snapshot.binding,
        };
        target.claim_namespaces(purpose, namespace, deadline)?;
        let source_tip = history::copy_to(&wal, &mut root)?;
        if snapshot.binding.requires_original_versions() && source_tip != snapshot.expected_tip {
            return Err(invalid("copied WAL tip differs from selection"));
        }
        snapshot
            .catalog
            .copy_to(&destination.control, &sst, &mut root)?;
        root.validate_after(&snapshot.root)?;
        // Reopen the destination bindings without retaining two catalogs.
        drop(snapshot.catalog);
        let catalog = Catalog::read_cloud(&destination.control, &sst.target, &root)?;
        let tip = history::walk(&wal.target, &root, &catalog, |_, _| Ok(()))?;
        if tip != source_tip {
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
