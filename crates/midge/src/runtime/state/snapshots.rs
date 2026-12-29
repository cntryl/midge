//! Snapshot views, pins, range-delete retention, and dropped-CF reclamation.

use super::{
    Arc, HashMap, HashSet, MidgeError, MidgeResult, RecentDeleteRange, RuntimeState,
    MAX_RECENT_DELETE_RANGES,
};
use crate::runtime::{
    read_snapshot::{PreparedCloudView, SelectedTables},
    sst_read_view::SstReadView,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_core::common::OperationDeadline;
use cntryl_midge_durability::{
    metadata::{ColumnFamilyMeta, FileMeta, ManifestEdit},
    selection::{local::LocalSelection, remote::CloudSelection, table::VerifiedTable, Catalog},
};

enum Selection {
    Local(Arc<LocalSelection>),
    Cloud(Arc<CloudSelection>),
}

impl Selection {
    fn local(&self) -> MidgeResult<&Arc<LocalSelection>> {
        match self {
            Self::Local(local) => Ok(local),
            Self::Cloud(_) => Err(MidgeError::Fenced(
                "local edit against a cloud selection".into(),
            )),
        }
    }
}

/// A generation is installed only after every referenced family is readable.
/// Snapshots retain their own view Arcs when the next generation replaces it.
pub(super) struct SelectedViews {
    selection: Selection,
    families: HashMap<u32, Arc<SstReadView>>,
    _projection: ResourceReservation,
}

impl SelectedViews {
    pub(super) fn view_for(&self, family: u32) -> Arc<SstReadView> {
        // The caller has already resolved this family in the live runtime.
        // Never consult the legacy path cache for an unknown incarnation.
        self.families
            .get(&family)
            .expect("live family has a selected read view")
            .clone()
    }

    fn check_successor(&self, next: &LocalSelection) -> MidgeResult<()> {
        let current = self.selection.local()?.root();
        let proposed = next.root();
        if current.database != proposed.database
            || current.owner != proposed.owner
            || current.epoch != proposed.epoch
        {
            return Err(MidgeError::Fenced("foreign local read selection".into()));
        }
        if proposed.generation < current.generation
            || (proposed.generation == current.generation && proposed != current)
        {
            return Err(MidgeError::WriteConflict(
                "stale local read selection".into(),
            ));
        }
        Ok(())
    }

    fn reusable(&self, new: &Catalog, family: u32) -> Option<Arc<SstReadView>> {
        let view = self.families.get(&family)?;
        let old = match &self.selection {
            Selection::Local(local) => local.catalog(),
            Selection::Cloud(cloud) => cloud.catalog(),
        };
        let belongs = |(_, table): &(u32, &VerifiedTable)| table.id().family == family;
        (old.family_frontier(family).ok()? == new.family_frontier(family).ok()?
            && old
                .tables()
                .filter(belongs)
                .eq(new.tables().filter(belongs)))
        .then(|| Arc::clone(view))
    }
}

impl RuntimeState {
    pub(crate) fn local_selection(&self) -> MidgeResult<&Arc<LocalSelection>> {
        self.manifest
            .selected_views
            .as_ref()
            .ok_or_else(|| MidgeError::Fenced("no installed local selection".into()))?
            .selection
            .local()
    }

    /// The installed view of one family and the catalog it was opened from.
    fn installed_local_view(&self, family: u32) -> Option<(&SstReadView, &Catalog)> {
        let views = self.manifest.selected_views.as_ref()?;
        let Selection::Local(selection) = &views.selection else {
            return None;
        };
        Some((views.families.get(&family)?, selection.catalog()))
    }

    /// A DDL transaction stages its next family set without touching the
    /// visible memtables. Only the one expected family may appear or disappear.
    fn check_view_families(
        &self,
        catalog: &Catalog,
        ddl: Option<&ManifestEdit>,
    ) -> MidgeResult<usize> {
        let current = &self.column_families;
        let mut count = current.len();
        let (added, removed) = match ddl {
            Some(ManifestEdit::CreateColumnFamily { id, name, .. })
                if !current.contains_key(id) && catalog.family_id(name) == Some(*id) =>
            {
                count = count.saturating_add(1);
                (Some(*id), None)
            }
            Some(ManifestEdit::DropColumnFamilyAt { id, .. }) if current.contains_key(id) => {
                count -= 1;
                (None, Some(*id))
            }
            None => (None, None),
            Some(_) => {
                return Err(MidgeError::WriteConflict(
                    "unexpected local family edit".into(),
                ))
            }
        };
        if count != catalog.families().count()
            || catalog.families().any(|(id, _)| {
                Some(id) == removed || (Some(id) != added && !current.contains_key(&id))
            })
        {
            return Err(MidgeError::WriteConflict(
                "selected family catalog changed".into(),
            ));
        }
        Ok(count)
    }

    /// Pin a complete local metadata cut before retiring any immutable
    /// memtables it covers. Ordinary writes continue to use the same views.
    pub(crate) fn install_local_views(
        &mut self,
        selection: Arc<LocalSelection>,
        budget: &ResourceBudget,
    ) -> MidgeResult<()> {
        self.install_local_change(selection, budget, None)
    }

    pub(crate) fn install_local_change(
        &mut self,
        selection: Arc<LocalSelection>,
        budget: &ResourceBudget,
        ddl: Option<&ManifestEdit>,
    ) -> MidgeResult<()> {
        let root = selection.root();
        if !selection.belongs_to(&self.fs) || root.epoch != self.writer_epoch {
            return Err(MidgeError::Fenced(
                "local read selection belongs to another writer".into(),
            ));
        }
        self.wal.check_local_epoch(root.epoch)?;
        if let Some(old) = self.manifest.selected_views.as_ref() {
            old.check_successor(&selection)?;
        }
        selection.catalog().validate_root(root)?;
        self.install_views(
            Selection::Local(selection.clone()),
            budget,
            ddl,
            move |state, family| {
                if let Some(view) = state
                    .manifest
                    .selected_views
                    .as_ref()
                    .and_then(|views| views.reusable(selection.catalog(), family))
                {
                    return Ok(view);
                }
                if let Some(previous) = state
                    .manifest
                    .selected_views
                    .as_ref()
                    .and_then(|views| views.families.get(&family))
                {
                    if let Some(view) = SelectedTables::promote(
                        previous,
                        state.local_selection()?.catalog(),
                        selection.catalog(),
                        family,
                        budget,
                    )? {
                        selection.protect_view(&view.pinned_sst_names())?;
                        return Ok(view);
                    }
                }
                let view = SelectedTables::open(
                    state.fs.as_ref(),
                    selection.catalog(),
                    family,
                    0,
                    budget,
                    state.memory.as_ref(),
                    state.installed_local_view(family),
                )?;
                selection.protect_view(&view.pinned_sst_names())?;
                Ok(view)
            },
        )
    }

    /// Startup owns a checked, replayed cloud selection. Admission is atomic
    /// across all its families, including those with no resident WAL rows.
    pub(super) fn install_cloud_views(
        &mut self,
        selection: Arc<CloudSelection>,
        memory: &crate::runtime::memory::EngineMemory,
        deadline: &OperationDeadline,
    ) -> MidgeResult<()> {
        if self.manifest.selected_views.is_some() {
            return Err(MidgeError::Fenced("cloud startup already installed".into()));
        }
        self.install_views(
            Selection::Cloud(selection.clone()),
            &memory.foreground,
            None,
            move |state, family| {
                SelectedTables::open_cloud(&state.fs, &selection, family, 0, memory, deadline)
            },
        )
    }

    pub(crate) fn cloud_selection(&self) -> MidgeResult<&Arc<CloudSelection>> {
        match self
            .manifest
            .selected_views
            .as_ref()
            .map(|views| &views.selection)
        {
            Some(Selection::Cloud(selection)) => Ok(selection),
            _ => Err(MidgeError::Fenced("no installed cloud selection".into())),
        }
    }

    fn check_cloud_edit(&self, selection: &CloudSelection) -> MidgeResult<()> {
        let installed = self.cloud_selection()?;
        let current = installed.root();
        let next = selection.root();
        self.wal.check_cloud_selection(&self.fs, selection)?;
        if current.owner != next.owner
            || current.database != next.database
            || current.epoch != next.epoch
            || next.epoch != self.writer_epoch
            || next.generation <= current.generation
            || next.manifest.id != next.publication
            || next.intents.id != next.publication
            || selection.has_pending_intents()
            || selection.wal_through() < installed.wal_through()
            // A newer WAL publication can precede the flush on the owner
            // while its acknowledgement is still waiting in the mailbox.
            // Installing a catalog never acknowledges that publication.
            || selection.wal_through() > self.applied_sequence
        {
            return Err(MidgeError::Fenced(
                "cloud catalog selection mismatch".into(),
            ));
        }
        Ok(())
    }

    /// The worker verified the replacement and every unchanged family
    /// against the exact installed cut. Later WAL acks need no view refresh.
    pub(crate) fn install_cloud_view(&mut self, receipt: PreparedCloudView) -> MidgeResult<()> {
        self.check_cloud_edit(receipt.selected())?;
        let selection = Arc::clone(receipt.selected());
        let changed = receipt.family();
        let view = receipt.into_view(self.cloud_selection()?)?;
        let budget = self.local_view_budget()?;
        self.install_views(
            Selection::Cloud(selection),
            &budget,
            None,
            move |state, family| {
                if family == changed {
                    return Ok(Arc::clone(&view));
                }
                state
                    .manifest
                    .selected_views
                    .as_ref()
                    .and_then(|views| views.families.get(&family))
                    .cloned()
                    .ok_or_else(|| MidgeError::Fenced("missing cloud family view".into()))
            },
        )
    }

    /// Catalog-only changes cannot replace a surviving family's SST handles.
    /// Reuse their verified views without any provider work on the runtime.
    pub(crate) fn install_cloud_family_change(
        &mut self,
        selection: Arc<CloudSelection>,
        edit: &ManifestEdit,
        publication: cntryl_midge_durability::selection::Identity,
    ) -> MidgeResult<()> {
        self.check_cloud_edit(&selection)?;
        if selection.root().publication != publication
            || selection.wal_through() != self.wal.frontiers.cloud_durable()
        {
            return Err(MidgeError::Fenced("cloud family selection mismatch".into()));
        }
        let budget = self.local_view_budget()?;
        self.install_views(
            Selection::Cloud(selection.clone()),
            &budget,
            Some(edit),
            move |state, family| {
                if matches!(edit, ManifestEdit::CreateColumnFamily { id, .. } if *id == family) {
                    let memory = state
                        .memory
                        .as_ref()
                        .ok_or_else(|| MidgeError::Fenced("missing cloud memory".into()))?;
                    return SelectedTables::empty_family(selection.catalog(), family, memory);
                }
                state
                    .manifest
                    .selected_views
                    .as_ref()
                    .and_then(|views| views.reusable(selection.catalog(), family))
                    .ok_or_else(|| {
                        MidgeError::Fenced("family edit changed an existing table view".into())
                    })
            },
        )
    }

    fn install_views(
        &mut self,
        selection: Selection,
        budget: &ResourceBudget,
        ddl: Option<&ManifestEdit>,
        open: impl Fn(&Self, u32) -> MidgeResult<Arc<SstReadView>>,
    ) -> MidgeResult<()> {
        let (root, catalog) = match &selection {
            Selection::Local(cut) => (cut.root(), cut.catalog()),
            Selection::Cloud(cut) => (cut.root(), cut.catalog()),
        };
        let count = self.check_view_families(catalog, ddl)?;
        // The runtime owns a separate projection for compaction planning.
        // Charge the family slots, names and file metadata before cloning.
        let tables = catalog.tables().count();
        let slot = 3 * size_of::<(u32, Arc<SstReadView>)>() + 2 * size_of::<ColumnFamilyMeta>();
        let bytes = count
            .saturating_mul(slot)
            .saturating_add(usize::try_from(root.manifest.length).unwrap_or(usize::MAX))
            .saturating_add(tables.saturating_mul(size_of::<FileMeta>()));
        let mut projection = budget.reserve(bytes, "selected runtime manifest")?;
        let mut projected = match &selection {
            Selection::Local(cut) => cut.runtime_manifest()?,
            Selection::Cloud(cut) => cut.runtime_manifest(),
        };
        let mut families = HashMap::with_capacity(count);
        let mut files = Vec::with_capacity(tables);
        for (family, _) in catalog.families() {
            if catalog.family_frontier(family)? > self.applied_sequence {
                return Err(MidgeError::WriteConflict(
                    "flush exceeds the applied cut".into(),
                ));
            }
            let view = open(self, family)?;
            for file in view.files() {
                let extra = file
                    .name
                    .len()
                    .saturating_add(file.smallest_key.as_ref().map_or(0, Vec::len))
                    .saturating_add(file.largest_key.as_ref().map_or(0, Vec::len));
                projection.resize(
                    projection.bytes().saturating_add(extra),
                    "selected SST bounds",
                )?;
                files.push(file.clone());
            }
            families.insert(family, view);
        }
        projected.files = files;
        self.manifest.manifest = projected;
        self.manifest.selected_views = Some(SelectedViews {
            selection,
            families,
            _projection: projection,
        });
        Ok(())
    }

    /// Register a new snapshot to prevent SST garbage collection
    /// while the snapshot is active and performing range scans.
    ///
    /// Returns true if snapshot was registered successfully.
    /// Returns false if `snapshot_id` already exists (duplicate registration).
    #[cfg(test)]
    pub fn register_snapshot(
        &mut self,
        snapshot_id: u64,
        sequence: u64,
        pinned_sst_names: Vec<String>,
    ) -> bool {
        if !self
            .snapshot_pins
            .register(snapshot_id, sequence, pinned_sst_names)
        {
            tracing::warn!(snapshot_id, "Attempted to register duplicate snapshot ID");
            return false;
        }

        self.prune_recent_delete_ranges_by_snapshot_horizon();

        tracing::trace!(snapshot_id, sequence, "Snapshot registered for SST pinning");

        true
    }

    /// Unregister a snapshot, allowing SSTs referenced by it to be garbage collected.
    #[cfg(test)]
    pub fn unregister_snapshot(&mut self, snapshot_id: u64) {
        if self.snapshot_pins.unregister(snapshot_id) {
            self.prune_recent_delete_ranges_by_snapshot_horizon();
            tracing::trace!(snapshot_id, "Snapshot unregistered; SSTs eligible for GC");
        }
    }

    /// Get list of SSTs referenced by active snapshots.
    /// These SSTs must NOT be deleted during garbage collection.
    #[cfg(test)]
    pub fn get_pinned_sst_names(&self) -> HashSet<String> {
        self.snapshot_pins
            .pinned_sst_names(self.snapshots.max_snapshot_lifetime)
    }

    /// Non-blocking pin sample for the event loop; `None` while a snapshot
    /// acquisition is in progress.
    pub(crate) fn try_get_pinned_sst_names(&self) -> Option<HashSet<String>> {
        self.snapshot_pins
            .try_pinned_sst_names(self.snapshots.max_snapshot_lifetime)
    }

    /// Warn about snapshots that exceeded max lifetime and return the number observed.
    ///
    /// Timed-out snapshots remain pinned until the owning transaction unregisters.
    /// Retaining data is safer than allowing compaction or GC to invalidate a live
    /// transaction snapshot.
    pub fn warn_timed_out_snapshots(&self) -> usize {
        self.snapshot_pins
            .warn_timed_out(self.snapshots.max_snapshot_lifetime)
    }

    /// Return the oldest active snapshot sequence, if any snapshots are pinned.
    pub fn oldest_active_snapshot_sequence(&self) -> Option<u64> {
        self.snapshot_pins.oldest_sequence()
    }

    /// Durably remove SSTs belonging to dropped column families once no
    /// active snapshot can observe the pre-drop frontier.  The returned names
    /// are safe for the GC actor to delete only after the caller publishes the
    /// updated manifest to any remote authority.
    pub fn reclaim_dropped_column_families(&mut self) -> MidgeResult<Vec<String>> {
        // Selected catalogs retire tables in the same edit as the drop.
        // Only their owning publisher can verify and unlink a retired file.
        if self.manifest.is_selected() {
            return Ok(Vec::new());
        }
        let candidates = self
            .manifest
            .reclaimable_column_family_files(self.oldest_active_snapshot_sequence());
        let edits = candidates
            .iter()
            .map(|(cf_id, names)| {
                cntryl_midge_durability::metadata::ManifestEdit::ReclaimColumnFamily {
                    id: *cf_id,
                    names: names.clone(),
                }
            })
            .collect::<Vec<_>>();
        let memory_mode = self.is_memory_mode();
        let batch = cntryl_midge_durability::metadata::ManifestEdit::Batch(edits);
        let prepared = self.manifest.prepare_edit(&batch)?;
        let journaled_id = if !memory_mode && !candidates.is_empty() {
            Some(self.manifest_store.append_for(
                cntryl_midge_durability::metadata::accounting::Origin::Administration,
                &batch,
            )?)
        } else {
            None
        };
        prepared.commit();
        let reclaimed_names = candidates
            .into_iter()
            .flat_map(|(_, names)| names)
            .collect();
        if let Some(edit_id) = journaled_id {
            self.manifest.note_applied_journal_edit(edit_id);
        }
        Ok(reclaimed_names)
    }

    pub fn record_delete_range(
        &mut self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start_key: &[u8],
        end_key: &[u8],
        sequence: u64,
    ) {
        self.recent_delete_ranges.push(RecentDeleteRange {
            cf_id,
            start_key: start_key.to_vec(),
            end_key: end_key.to_vec(),
            sequence,
        });

        let overflow = self
            .recent_delete_ranges
            .len()
            .saturating_sub(MAX_RECENT_DELETE_RANGES);
        if overflow > 0 {
            self.recent_delete_ranges.drain(0..overflow);
        }

        self.prune_recent_delete_ranges_by_snapshot_horizon();
    }

    pub(super) fn prune_recent_delete_ranges_by_snapshot_horizon(&mut self) {
        let Some(oldest_snapshot_seq) = self.oldest_active_snapshot_sequence() else {
            self.recent_delete_ranges.clear();
            return;
        };

        self.recent_delete_ranges
            .retain(|entry| entry.sequence > oldest_snapshot_seq);
    }

    pub fn latest_covering_delete_range_sequence(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        key: &[u8],
    ) -> Option<u64> {
        self.recent_delete_ranges
            .iter()
            .rev()
            .find(|entry| {
                entry.cf_id == cf_id
                    && key >= entry.start_key.as_slice()
                    && key < entry.end_key.as_slice()
            })
            .map(|entry| entry.sequence)
    }

    pub fn latest_overlapping_delete_range_sequence(
        &self,
        cf_id: cntryl_midge_core::types::ColumnFamilyId,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Option<u64> {
        self.recent_delete_ranges
            .iter()
            .rev()
            .find(|entry| {
                entry.cf_id == cf_id
                    && entry.start_key.as_slice() < end_key
                    && entry.end_key.as_slice() > start_key
            })
            .map(|entry| entry.sequence)
    }
}
