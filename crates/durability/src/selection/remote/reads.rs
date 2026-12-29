//! A read cut outlives its writer without retaining any publication authority.
use super::{
    Arc, Catalog, CloudStorage, MidgeResult, OperationDeadline, Root, Writer, MAX_ROOT_BYTES,
};
use crate::selection::table::{PinnedTable, TableId};
use cntryl_midge_core::{common::resource_budget::ResourceReservation, io::Fs};
use cntryl_midge_table::sst::read_memory::ReadMemory;

pub struct CloudSelection {
    pub(super) cloud: Arc<CloudStorage>,
    root: Root,
    catalog: Catalog,
    writer_epoch: u64,
    wal_through: u64,
    _charge: ResourceReservation,
}

impl Writer {
    /// Capture the exact catalog and provider verified by this writer.
    ///
    /// # Errors
    /// Refuses expired or fenced writers and insufficient catalog memory.
    pub fn read_selection(&self) -> MidgeResult<Arc<CloudSelection>> {
        self.check()?;
        let root = &self.selected;
        let payload = usize::try_from(root.manifest.length.saturating_add(root.intents.length))
            .map_err(|_| super::invalid("cloud catalog extent"))?;
        let retained = self
            .catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(size_of::<CloudSelection>() + MAX_ROOT_BYTES);
        let charge = self
            .store
            .edit_memory
            .reserve(retained, "selected cloud catalog")?;
        let selected = Arc::new(CloudSelection {
            cloud: self.store.cloud.clone(),
            root: root.clone(),
            catalog: self.catalog.clone(),
            writer_epoch: self.current.epoch,
            wal_through: self
                .wal_tip()
                .map_or(root.anchor_sequence, |tip| tip.last_sequence),
            _charge: charge,
        });
        self.check()?;
        Ok(selected)
    }
}

impl CloudSelection {
    /// A WAL publication or grant may advance the root between catalog edits.
    pub(super) fn matches_catalog(&self, writer: &Writer) -> bool {
        Arc::ptr_eq(&self.cloud, &writer.store.cloud)
            && self.writer_epoch == writer.current.epoch
            && self.root.database == writer.selected.database
            && self.root.owner == writer.selected.owner
            && self.root.epoch == writer.selected.epoch
            && self.root.manifest == writer.selected.manifest
            && self.root.intents == writer.selected.intents
    }

    #[must_use]
    pub fn root(&self) -> &Root {
        &self.root
    }

    #[must_use]
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The current writer can have taken over a predecessor's selected root.
    #[must_use]
    pub fn writer_epoch(&self) -> u64 {
        self.writer_epoch
    }

    /// Last transaction in the selected remote WAL, including its retired
    /// prefix. A private cache and a reservation cannot advance this proof.
    #[must_use]
    pub fn wal_through(&self) -> u64 {
        self.wal_through
    }

    #[must_use]
    pub fn has_pending_intents(&self) -> bool {
        self.catalog.pending_count() != 0
    }

    /// Pin one live generation from this selection's provider. A copy at the
    /// same local path cannot substitute for a failed remote read.
    ///
    /// # Errors
    /// Refuses foreign, retired, missing or changed tables before any page I/O.
    pub fn pin(
        &self,
        id: TableId,
        local: Arc<dyn Fs>,
        deadline: &OperationDeadline,
    ) -> MidgeResult<PinnedTable> {
        self.catalog
            .live_table(id)?
            .remote_view(local, self.cloud.clone(), deadline)?
            .into_pin()
    }

    /// Unlike a snapshot, a manual compaction shares one deadline across the
    /// initial generation check and all subsequent conditional range reads.
    pub(in crate::selection) fn pin_compaction(
        &self,
        id: TableId,
        staging: Arc<dyn Fs>,
        deadline: OperationDeadline,
        memory: &ReadMemory,
    ) -> MidgeResult<PinnedTable> {
        let table = self.catalog.live_table(id)?;
        let bytes = table
            .remote_pin_bytes()
            .saturating_add(size_of::<ResourceReservation>() + 2 * size_of::<usize>());
        let charge = memory.reserve(bytes, "cloud compaction input")?;
        table
            .remote_view(staging, self.cloud.clone(), &deadline)?
            .into_compaction_pin(deadline, charge)
    }
}
