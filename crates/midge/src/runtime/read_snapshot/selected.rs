//! A selected family is bound to one verified catalog. Its readers never
//! consult the path-keyed cache or enumerate files outside that selection.
use super::{
    Arc, FileMeta, Fs, KeyState, MidgeError, MidgeResult, ReadSnapshot, SkipListMemtable,
    SstReadView,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_durability::selection::{
    remote::{until_answered, CloudSelection},
    table::{DurableTable, PinnedTable, VerifiedTable},
    Catalog, RecoveredWal,
};
use cntryl_midge_table::sst::{
    read_memory::{IdleReadMemory, ReadMemory, ReadShare},
    v12::Reader,
};
use std::borrow::Cow;

mod cache;

/// A publication worker opens the changed family before returning to
/// the event loop. Both cuts are retained until the view is installed.
pub(crate) struct PreparedCloudView {
    installed: Arc<CloudSelection>,
    selected: Arc<CloudSelection>,
    family: u32,
    view: Arc<SstReadView>,
}

impl PreparedCloudView {
    pub(crate) fn promote(
        installed: Arc<CloudSelection>,
        selected: Arc<CloudSelection>,
        family: u32,
        previous: &SstReadView,
        budget: &ResourceBudget,
    ) -> MidgeResult<Self> {
        check_read_authority(&installed, &selected)?;
        let view = SelectedTables::promote(
            previous,
            installed.catalog(),
            selected.catalog(),
            family,
            budget,
        )?
        .ok_or_else(|| MidgeError::Fenced("promotion changed cloud object generations".into()))?;
        Ok(Self {
            installed,
            selected,
            family,
            view,
        })
    }

    pub(crate) fn open(
        installed: Arc<CloudSelection>,
        selected: Arc<CloudSelection>,
        family: u32,
        previous: &SstReadView,
        fs: &Arc<dyn Fs>,
        memory: &crate::runtime::memory::EngineMemory,
        deadline: &cntryl_midge_core::common::OperationDeadline,
    ) -> MidgeResult<Self> {
        let old = installed.catalog();
        let next = selected.catalog();
        if !old.families().eq(next.families()) {
            return Err(MidgeError::Fenced(
                "publication changed live families".into(),
            ));
        }
        for (other, _) in old.families() {
            if other != family && old.family_frontier(other)? != next.family_frontier(other)? {
                return Err(MidgeError::Fenced(
                    "publication changed another frontier".into(),
                ));
            }
        }
        // The publication is already selected, and only this view can show it.
        let view = until_answered(deadline, || {
            SelectedTables::open_cloud(
                fs,
                &selected,
                family,
                0,
                memory,
                deadline,
                Some((previous, &installed)),
            )
        })?;
        Ok(Self {
            installed,
            selected,
            family,
            view,
        })
    }

    pub(crate) fn selected(&self) -> &Arc<CloudSelection> {
        &self.selected
    }

    pub(crate) fn family(&self) -> u32 {
        self.family
    }

    pub(crate) fn into_view(self, current: &Arc<CloudSelection>) -> MidgeResult<Arc<SstReadView>> {
        if !Arc::ptr_eq(&self.installed, current) {
            return Err(MidgeError::WriteConflict(
                "stale cloud publication receipt".into(),
            ));
        }
        Ok(self.view)
    }
}

fn check_read_authority(installed: &CloudSelection, selected: &CloudSelection) -> MidgeResult<()> {
    if installed.same_read_authority(selected) {
        Ok(())
    } else {
        Err(MidgeError::Fenced(
            "cloud table read authority changed".into(),
        ))
    }
}

/// New outputs already hashed through the handle that will serve them.
pub(crate) type OutputPins = [DurableTable];

/// Tables that need not be read again: those an installed view holds from its
/// own catalog, and those their publisher already hashed.
#[derive(Default)]
pub(crate) struct KnownTables<'a> {
    pub previous: Option<(&'a SstReadView, &'a Catalog)>,
    pub outputs: &'a OutputPins,
}

pub(crate) struct SelectedTables {
    readers: Arc<cache::Readers>,
    pub(super) memory: ReadMemory,
    /// A single family's V12 table names sort in catalog identity order.
    files: Box<[Arc<FileMeta>]>,
    through: u64,
    index: ResourceReservation,
}

impl std::fmt::Debug for SelectedTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectedTables")
            .field("through", &self.through)
            .finish_non_exhaustive()
    }
}

/// One table of an installed view with the verified handle that serves it.
/// Holding it also keeps a cloud object of that generation.
pub(crate) struct SelectedTable {
    file: Arc<FileMeta>,
    pin: PinnedTable,
    /// The average index charge of a table in the view it came from.
    index_bytes: usize,
}

impl SelectedTable {
    pub(crate) fn name(&self) -> &str {
        &self.file.name
    }
}

/// Tables that an installed view has already verified and pinned.
struct Pinned<'a> {
    catalog: &'a Catalog,
    selected: &'a SelectedTables,
}

impl<'a> Pinned<'a> {
    fn new(view: &'a SstReadView, catalog: &'a Catalog) -> Option<Self> {
        Some(Self {
            catalog,
            selected: view.selected.as_ref()?,
        })
    }

    /// Match the whole verified identity, not just the name.
    fn get(&self, name: &str, table: &VerifiedTable) -> Option<(&FileMeta, PinnedTable)> {
        if !self.catalog.contains_live_table(table) {
            return None;
        }
        let files = &self.selected.files;
        let slot = files
            .binary_search_by(|file| file.name.as_str().cmp(name))
            .ok()?;
        Some((files[slot].as_ref(), self.selected.readers.pin(name)?))
    }
}

impl SelectedTables {
    /// A level change rebuilds only the ordering index. Keep the exact pinned
    /// readers shared with old snapshots, including remote version handles.
    pub(crate) fn promote(
        previous: &SstReadView,
        old: &Catalog,
        new: &Catalog,
        family: u32,
        budget: &ResourceBudget,
    ) -> MidgeResult<Option<Arc<SstReadView>>> {
        let belongs = |(_, table): &(u32, &VerifiedTable)| table.id().family == family;
        if old.family_frontier(family)? != new.family_frontier(family)?
            || !old
                .tables()
                .filter(belongs)
                .map(|(_, table)| table)
                .eq(new.tables().filter(belongs).map(|(_, table)| table))
        {
            return Ok(None);
        }
        let pinned = previous
            .selected
            .as_ref()
            .ok_or_else(|| MidgeError::Fenced("promotion lost pinned readers".into()))?;
        let index = budget.reserve(pinned.index.bytes(), "promoted SST index")?;
        let mut files = Vec::with_capacity(pinned.files.len());
        let mut placements = new.tables().filter(belongs);
        for file in &pinned.files {
            let (level, _) = placements
                .next()
                .filter(|(_, table)| table.id().name() == file.name)
                .ok_or_else(|| {
                    MidgeError::Fenced("promotion changed pinned SST identity".into())
                })?;
            files.push(Arc::new(FileMeta {
                level,
                ..file.as_ref().clone()
            }));
        }
        if placements.next().is_some() {
            return Err(MidgeError::Fenced("promotion missing pinned SST".into()));
        }
        Ok(Some(
            Self {
                readers: pinned.readers.clone(),
                memory: pinned.memory.clone(),
                files: files.into_boxed_slice(),
                through: pinned.through,
                index,
            }
            .into_view(),
        ))
    }

    /// A family created by a catalog-only edit has no tables to fetch.
    pub(crate) fn empty_family(
        catalog: &Catalog,
        family: u32,
        memory: &crate::runtime::memory::EngineMemory,
    ) -> MidgeResult<Arc<SstReadView>> {
        Self::open_pinned(
            catalog,
            family,
            0,
            &memory.foreground.committed(),
            Some(memory),
            None,
            |_, _| {
                Err(MidgeError::Fenced(
                    "new family unexpectedly contains a table".into(),
                ))
            },
        )
    }

    #[cfg(test)]
    pub(super) fn opened_reader_bytes(&self) -> usize {
        self.readers.idle_bytes(ReadShare::Metadata)
    }

    /// The table called `name`, if this view serves it.
    pub(crate) fn table(&self, name: &str) -> Option<SelectedTable> {
        let slot = self
            .files
            .binary_search_by(|file| file.name.as_str().cmp(name))
            .ok()?;
        Some(SelectedTable {
            file: Arc::clone(&self.files[slot]),
            pin: self.readers.pin(name)?,
            index_bytes: self.index.bytes().div_ceil(self.files.len()),
        })
    }

    /// The tables of `previous` and `added`, served by the handles that both
    /// already hold. Nothing is read: a reader opens on its first lookup.
    pub(crate) fn with_tables(
        previous: &SstReadView,
        added: &[SelectedTable],
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let old = previous.selected.as_deref();
        if old.is_none() && previous.file_count() != 0 {
            return Err(ReadSnapshot::unselected_tables());
        }
        let old_files = old.map_or(&[][..], |old| &old.files);
        let base = old.map_or(size_of::<Self>() + size_of::<SstReadView>(), |old| {
            old.index.bytes()
        });
        let index = budget.reserve(
            added
                .iter()
                .fold(base, |bytes, table| bytes.saturating_add(table.index_bytes)),
            "switched SST index",
        )?;
        let (readers, memory) = Self::reader_cache(old_files.len() + added.len(), budget, pools);
        let mut files = Vec::with_capacity(old_files.len() + added.len());
        for file in old_files {
            let pin = old
                .and_then(|old| old.readers.pin(&file.name))
                .ok_or_else(ReadSnapshot::unselected_tables)?;
            readers.retain(file.name.clone(), pin);
            files.push(Arc::clone(file));
        }
        let mut through = old.map_or(0, |old| old.through);
        for table in added {
            through = through.max(table.file.sst_seq);
            if let Err(slot) = files.binary_search_by(|file| file.name.cmp(&table.file.name)) {
                readers.retain(table.file.name.clone(), table.pin.clone());
                files.insert(slot, Arc::clone(&table.file));
            }
        }
        Ok(Self {
            readers,
            memory,
            files: files.into_boxed_slice(),
            through,
            index,
        }
        .into_view())
    }

    fn reader_cache(
        count: usize,
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
    ) -> (Arc<cache::Readers>, ReadMemory) {
        let readers = Arc::new(cache::Readers::new(count));
        let idle: Arc<dyn IdleReadMemory> = readers.clone();
        let reads = pools.map_or(budget, |pools| &pools.reads);
        let memory = ReadMemory::new(
            ReadShare::Metadata,
            reads.clone(),
            reads.clone(),
            pools.map(|pools| pools.read_overflow.clone()),
            Arc::downgrade(&idle),
        );
        (readers, memory)
    }

    pub(super) fn reader(
        &self,
        file: &FileMeta,
        diagnostics: &Arc<crate::diagnostics::RuntimeDiagnostics>,
    ) -> MidgeResult<Arc<Reader<'static>>> {
        let reader = self.readers.get(&file.name, &self.memory, diagnostics)?;
        reader.observe_reads(diagnostics);
        Ok(reader)
    }
    /// The caller has verified that the catalog belongs to the pinned root.
    /// Building this shared view performs all potentially failing table opens.
    /// `known` tables are not read again.
    pub(crate) fn open(
        fs: &dyn Fs,
        catalog: &Catalog,
        family: u32,
        replayed_through: u64,
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
        known: &KnownTables<'_>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let pinned = known
            .previous
            .and_then(|(view, old)| Pinned::new(view, old));
        Self::open_pinned(
            catalog,
            family,
            replayed_through,
            budget,
            pools,
            pinned.as_ref(),
            |table, memory| match known.outputs.iter().find(|proof| proof.table() == table) {
                Some(proof) => Ok(proof.pin().clone()),
                None => table.pin_local(fs, memory),
            },
        )
    }

    pub(crate) fn open_cloud(
        fs: &Arc<dyn Fs>,
        selected: &cntryl_midge_durability::selection::remote::CloudSelection,
        family: u32,
        replayed_through: u64,
        memory: &crate::runtime::memory::EngineMemory,
        deadline: &cntryl_midge_core::common::OperationDeadline,
        previous: Option<(&SstReadView, &CloudSelection)>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let check = || {
            if deadline.is_expired() {
                return Err(MidgeError::Timeout(
                    "cloud snapshot admission expired".into(),
                ));
            }
            Ok(())
        };
        check()?;
        // With a previous view, this one shows a publication that is already
        // selected, and a shortage of memory must not hide it.
        let (pinned, budget) = if let Some((view, old)) = previous {
            check_read_authority(old, selected)?;
            (
                Pinned::new(view, old.catalog()),
                memory.foreground.committed(),
            )
        } else {
            (None, memory.foreground.clone())
        };
        let view = Self::open_pinned(
            selected.catalog(),
            family,
            replayed_through,
            &budget,
            Some(memory),
            pinned.as_ref(),
            |table, _| selected.pin(table.id(), fs.clone(), deadline),
        )?;
        check()?;
        Ok(view)
    }

    fn open_pinned(
        catalog: &Catalog,
        family: u32,
        replayed_through: u64,
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
        previous: Option<&Pinned<'_>>,
        pin: impl Fn(&VerifiedTable, &ReadMemory) -> MidgeResult<PinnedTable>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let mut through = replayed_through.max(catalog.family_frontier(family)?);
        let tables = || {
            catalog
                .tables()
                .filter(|(_, table)| table.id().family == family)
        };
        let (count, handles) = tables().fold((0_usize, 0_usize), |(count, bytes), (_, table)| {
            (count + 1, bytes.saturating_add(table.remote_pin_bytes()))
        });
        // Include the reader, shared file metadata, and index slots. The
        // tail and all decoded pages charge themselves when a reader opens.
        let fixed = std::mem::size_of::<Reader<'static>>()
            + std::mem::size_of::<FileMeta>()
            + std::mem::size_of::<Arc<FileMeta>>()
            + cache::Readers::slot_bytes()
            + 16 * std::mem::size_of::<usize>();
        let bytes = count
            .saturating_mul(fixed)
            .saturating_add(handles)
            .saturating_add(size_of::<Self>() + size_of::<SstReadView>());
        let mut index = budget.reserve(bytes, "selected SST index")?;
        let (readers, memory) = Self::reader_cache(count, budget, pools);
        let mut files = Vec::with_capacity(count);
        for (level, table) in tables() {
            let name = table.id().name();
            let pinned = previous.and_then(|pinned| pinned.get(&name, table));
            let (file, pin, reader) = if let Some((file, pin)) = pinned {
                (Cow::Borrowed(file), pin, None)
            } else {
                let pin = pin(table, &memory)?;
                match pin.reader(memory.clone()) {
                    // Only the bounds are needed to show a table that is
                    // already published. Its reader opens on the first lookup.
                    Err(MidgeError::ResourceLimit(_)) if budget.is_committed() => {
                        let reader = pin.reader(budget.clone().into())?;
                        let file = file_meta(&name, family, level, &reader)?;
                        (Cow::Owned(file), pin, None)
                    }
                    reader => {
                        let reader = reader?;
                        let file = file_meta(&name, family, level, &reader)?;
                        (Cow::Owned(file), pin, Some(reader))
                    }
                }
            };
            // The reader slot, immutable FileMeta and GC pin set each own a name.
            let key = |key: &Option<Vec<u8>>| key.as_ref().map_or(0, Vec::len);
            let bytes = key(&file.smallest_key)
                .saturating_add(key(&file.largest_key))
                .saturating_add(name.capacity())
                .saturating_add(name.len().saturating_mul(2));
            // Index entries live with the view, independent of evictable reader pages.
            index.resize(index.bytes().saturating_add(bytes), "selected SST bounds")?;
            through = through.max(file.sst_seq);
            files.push(Arc::new(FileMeta {
                level,
                ..file.into_owned()
            }));
            match reader {
                Some(reader) => readers.insert(name, pin, reader),
                None => readers.retain(name, pin),
            }
        }
        Ok(Self {
            readers,
            memory,
            files: files.into_boxed_slice(),
            through,
            index,
        }
        .into_view())
    }

    fn into_view(self) -> Arc<SstReadView> {
        let mut view = SstReadView::from_shared(self.files.iter().cloned());
        view.selected = Some(Box::new(self));
        Arc::new(view)
    }
}

fn file_meta(name: &str, family: u32, level: u32, reader: &Reader<'_>) -> MidgeResult<FileMeta> {
    let properties = reader.properties()?;
    Ok(FileMeta {
        name: name.to_owned(),
        cf_id: family,
        level,
        size_bytes: properties.file_bytes,
        sst_seq: properties.max_sequence,
        smallest_key: Some(properties.lower.to_vec()),
        largest_key: Some(properties.upper.to_vec()),
        smallest_seq: Some(properties.min_sequence),
        largest_seq: Some(properties.max_sequence),
        key_bounds_complete: true,
        earliest_expiration_millis: properties.earliest_expiry,
        ..FileMeta::default()
    })
}

impl TryFrom<super::CloudSnapshot<'_>> for ReadSnapshot {
    type Error = MidgeError;

    fn try_from(input: super::CloudSnapshot<'_>) -> MidgeResult<Self> {
        let super::CloudSnapshot {
            fs,
            selected,
            recovered,
            family,
            read_time_millis,
            deadline,
            memory,
        } = input;
        if selected.root() != &recovered.root {
            return Err(MidgeError::WriteConflict(
                "cloud replay and table selections differ".into(),
            ));
        }
        let view = SelectedTables::open_cloud(
            &fs,
            selected,
            family,
            recovered.through,
            memory,
            deadline,
            None,
        )?;
        Ok(Self::from_recovered_view(
            recovered,
            family,
            read_time_millis,
            view,
        ))
    }
}

impl ReadSnapshot {
    /// Reconstruct the immutable view from the same root used for WAL replay.
    /// The caller pins that cut until the selected file handles are open.
    // Callers hand over their handle; the view keeps only the opened files.
    #[allow(clippy::needless_pass_by_value)]
    pub(crate) fn from_selected_local(
        fs: Arc<dyn Fs>,
        recovered: &RecoveredWal,
        catalog: &Catalog,
        family: u32,
        read_time_millis: u64,
        budget: &ResourceBudget,
    ) -> MidgeResult<Self> {
        catalog.validate_root(&recovered.root)?;
        let view = SelectedTables::open(
            fs.as_ref(),
            catalog,
            family,
            recovered.through,
            budget,
            None,
            &KnownTables::default(),
        )?;
        Ok(Self::from_recovered_view(
            recovered,
            family,
            read_time_millis,
            view,
        ))
    }

    fn from_recovered_view(
        recovered: &RecoveredWal,
        family: u32,
        read_time_millis: u64,
        view: Arc<SstReadView>,
    ) -> Self {
        let memtable = recovered
            .memtables
            .get(&family)
            .cloned()
            .unwrap_or_else(|| Arc::new(SkipListMemtable::new()));
        Self::new_with_view_resources(
            family,
            memtable,
            Vec::new(),
            view,
            false,
            read_time_millis,
            None,
        )
    }

    pub(crate) fn selected_through(&self) -> u64 {
        self.sst_view
            .selected
            .as_ref()
            .map_or(0, |tables| tables.through)
    }

    /// Every persistent view is built from a selected catalog, so a view that
    /// names files without one is never read by path.
    pub(super) fn selected_tables(&self) -> MidgeResult<&SelectedTables> {
        self.sst_view
            .selected
            .as_deref()
            .ok_or_else(Self::unselected_tables)
    }

    pub(super) fn unselected_tables() -> MidgeError {
        MidgeError::Fenced("SST view has no selected tables".into())
    }

    pub(super) fn scan_reader(&self, file: &FileMeta) -> MidgeResult<Arc<Reader<'static>>> {
        self.selected_tables()?.reader(file, &self.diagnostics)
    }

    pub(super) fn newer_range_tombstone_seq(
        reader: &Reader<'_>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        threshold: u64,
    ) -> MidgeResult<Option<u64>> {
        let mut found = None;
        reader.visit_ranges(false, |range| {
            if range.seq > threshold && Self::range_tombstone_overlaps_query(range, start, end) {
                found = Some(range.seq);
            }
            Ok(found.is_none())
        })?;
        Ok(found)
    }
}

pub(super) type TableScan = Box<dyn Iterator<Item = MidgeResult<(bytes::Bytes, KeyState)>> + Send>;
