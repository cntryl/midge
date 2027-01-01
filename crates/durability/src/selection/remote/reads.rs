//! A read cut outlives its writer without retaining any publication authority.
use super::{
    Arc, Catalog, Identity, MidgeResult, OperationDeadline, RemoteStores, Root, Writer,
    MAX_ROOT_BYTES,
};
use crate::selection::table::{PinnedTable, TableId};
use cntryl_midge_core::io::traits::ReadObserver;
use cntryl_midge_core::{common::resource_budget::ResourceReservation, io::Fs};
use cntryl_midge_storage::remote_block_cache::RemoteBlockCache;
use cntryl_midge_table::sst::read_memory::ReadMemory;

pub struct CloudSelection {
    pub(super) stores: RemoteStores,
    pub(super) namespace: Identity,
    root: Root,
    catalog: Catalog,
    writer_epoch: u64,
    wal_through: u64,
    read_cache: Option<Arc<RemoteBlockCache>>,
    read_observer: Option<Arc<dyn ReadObserver>>,
    _cut: Arc<super::retirement::Cut>,
    _charge: ResourceReservation,
}

impl Writer {
    /// Share an advisory range cache across this writer's read snapshots.
    /// Every pin still checks the selected generation against the provider.
    #[must_use]
    pub fn with_read_cache(mut self, cache: Arc<RemoteBlockCache>) -> Self {
        self.read_cache = Some(cache);
        self
    }

    /// Attribute this writer's snapshot and compaction SST reads to its engine.
    #[must_use]
    pub fn with_read_observer(mut self, observer: Arc<dyn ReadObserver>) -> Self {
        self.read_observer = Some(observer);
        self
    }

    /// Capture the exact catalog and provider verified by this writer.
    ///
    /// # Errors
    /// Refuses expired or fenced writers and insufficient catalog memory.
    pub fn read_selection(&self) -> MidgeResult<Arc<CloudSelection>> {
        self.capture_selection(false)
    }

    /// A capture for a holder that will also walk the selected history.
    pub(super) fn read_history_selection(&self) -> MidgeResult<Arc<CloudSelection>> {
        self.capture_selection(true)
    }

    /// The selection that the last catalog edit of this writer published.
    /// Its memory was reserved before the edit, so it cannot be refused now.
    pub(super) fn read_edit(&mut self) -> MidgeResult<Arc<CloudSelection>> {
        self.check()?;
        match self.edit_receipt.take() {
            Some(receipt) if receipt.publication == self.selected.publication => {
                self.view(receipt.charge, receipt.cut)
            }
            _ => self.read_selection(),
        }
    }

    pub(super) fn reserve_receipt(
        &self,
        root: &Root,
        catalog: &Catalog,
    ) -> MidgeResult<EditReceipt> {
        Ok(EditReceipt {
            publication: root.publication,
            charge: self.reserve_view(root, catalog)?,
            cut: self.retirement.pin(root.generation, false)?,
        })
    }

    fn capture_selection(&self, history: bool) -> MidgeResult<Arc<CloudSelection>> {
        self.check()?;
        let charge = self.reserve_view(&self.selected, &self.catalog)?;
        let cut = self.retirement.pin(self.selected.generation, history)?;
        self.view(charge, cut)
    }

    fn reserve_view(&self, root: &Root, catalog: &Catalog) -> MidgeResult<ResourceReservation> {
        let payload = usize::try_from(root.manifest.length.saturating_add(root.intents.length))
            .map_err(|_| super::invalid("cloud catalog extent"))?;
        let retained = catalog
            .edit_slots()
            .saturating_add(payload)
            .saturating_add(size_of::<CloudSelection>() + MAX_ROOT_BYTES);
        self.store
            .edit_memory
            .reserve(retained, "selected cloud catalog")
    }

    fn view(
        &self,
        charge: ResourceReservation,
        cut: Arc<super::retirement::Cut>,
    ) -> MidgeResult<Arc<CloudSelection>> {
        let selected = Arc::new(CloudSelection {
            stores: self.store.stores.clone(),
            namespace: self.current.namespace,
            root: self.selected.clone(),
            catalog: Catalog::clone(&self.catalog),
            writer_epoch: self.current.epoch,
            read_cache: self.read_cache.clone(),
            read_observer: self.read_observer.clone(),
            _cut: cut,
            wal_through: self
                .wal_tip()
                .map_or(self.selected.anchor_sequence, |tip| tip.last_sequence),
            _charge: charge,
        });
        self.check()?;
        Ok(selected)
    }
}

/// What the view of an edit needs, held from before its publication.
pub(super) struct EditReceipt {
    publication: Identity,
    charge: ResourceReservation,
    cut: Arc<super::retirement::Cut>,
}

impl CloudSelection {
    /// The largest compaction output that a pool of this size can upload.
    #[must_use]
    pub fn compaction_output_limit(&self, pool: usize) -> usize {
        crate::selection::table::remote::output_limit(&self.stores.sst, pool)
    }

    /// A WAL publication or grant may advance the root between catalog edits.
    pub(super) fn matches_catalog(&self, writer: &Writer) -> bool {
        self.stores.same_handles(&writer.store.stores)
            && self.namespace == writer.current.namespace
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

    /// Whether these cuts share the same provider handles and writer authority.
    #[must_use]
    pub fn same_read_authority(&self, other: &Self) -> bool {
        self.stores.same_handles(&other.stores)
            && self.namespace == other.namespace
            && self.writer_epoch == other.writer_epoch
            && self.root.database == other.root.database
            && self.root.owner == other.root.owner
            && self.root.epoch == other.root.epoch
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
        let mut view =
            self.catalog
                .live_table(id)?
                .remote_view(local, self.stores.sst.clone(), deadline)?;
        if let Some(cache) = &self.read_cache {
            view = view.with_block_cache(cache.clone());
        }
        view.into_pin(self.read_observer.clone())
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
            .remote_view(staging, self.stores.sst.clone(), &deadline)?
            .into_compaction_pin(deadline, charge, self.read_observer.clone())
    }
}
