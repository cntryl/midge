//! A selected family is bound to one verified catalog. Its readers never
//! consult the path-keyed cache or enumerate files outside that selection.
use super::{
    Arc, FileMeta, Fs, KeyState, MidgeError, MidgeResult, RangeTombstone, ReadSnapshot,
    SkipListMemtable, SstFileIo, SstReadView,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_durability::selection::{
    remote::{until_answered, CloudSelection},
    table::{PinnedTable, VerifiedTable},
    Catalog, RecoveredWal,
};
use cntryl_midge_table::sst::{
    cache::CacheFill,
    read_memory::{IdleReadMemory, ReadMemory, ReadShare},
    v6::Reader,
};
use std::collections::HashMap;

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
            SelectedTables::open_cloud(fs, &selected, family, 0, memory, deadline)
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

pub(crate) struct SelectedTables {
    readers: Arc<cache::Readers>,
    pub(super) memory: ReadMemory,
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

/// Tables that an installed view has already verified and pinned.
struct Pinned<'a> {
    tables: HashMap<String, &'a VerifiedTable>,
    files: HashMap<&'a str, &'a FileMeta>,
    readers: &'a cache::Readers,
}

impl<'a> Pinned<'a> {
    fn new(view: &'a SstReadView, catalog: &'a Catalog, family: u32) -> Option<Self> {
        Some(Self {
            tables: catalog
                .tables()
                .filter(|(_, table)| table.id().family == family)
                .map(|(_, table)| (table.id().name(), table))
                .collect(),
            files: view
                .files()
                .map(|file| (file.name.as_str(), file))
                .collect(),
            readers: &view.selected.as_ref()?.readers,
        })
    }

    /// Match the whole verified identity, not just the name.
    fn get(&self, name: &str, table: &VerifiedTable) -> Option<(FileMeta, PinnedTable)> {
        if **self.tables.get(name)? != *table {
            return None;
        }
        Some(((*self.files.get(name)?).clone(), self.readers.pin(name)?))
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
        // A family's V6 names sort by table ID, the catalog's iteration key.
        let mut files: Vec<_> = previous.files().cloned().collect();
        files.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        let mut placements = new.tables().filter(belongs);
        for file in &mut files {
            let (level, _) = placements
                .next()
                .filter(|(_, table)| table.id().name() == file.name)
                .ok_or_else(|| {
                    MidgeError::Fenced("promotion changed pinned SST identity".into())
                })?;
            file.level = level;
        }
        if placements.next().is_some() {
            return Err(MidgeError::Fenced("promotion missing pinned SST".into()));
        }
        let mut view = SstReadView::new(family, files);
        view.selected = Some(Box::new(Self {
            readers: pinned.readers.clone(),
            memory: pinned.memory.clone(),
            through: pinned.through,
            index,
        }));
        Ok(Some(Arc::new(view)))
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
            &memory.foreground,
            Some(memory),
            None,
            |_, _| {
                Err(MidgeError::Fenced(
                    "new family unexpectedly contains a table".into(),
                ))
            },
        )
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
    /// Tables that `previous` holds from its own catalog are not read again.
    pub(crate) fn open(
        fs: &dyn Fs,
        catalog: &Catalog,
        family: u32,
        replayed_through: u64,
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
        previous: Option<(&SstReadView, &Catalog)>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let pinned = previous.and_then(|(view, old)| Pinned::new(view, old, family));
        Self::open_pinned(
            catalog,
            family,
            replayed_through,
            budget,
            pools,
            pinned.as_ref(),
            |table, memory| table.pin_local(fs, memory),
        )
    }

    pub(crate) fn open_cloud(
        fs: &Arc<dyn Fs>,
        selected: &cntryl_midge_durability::selection::remote::CloudSelection,
        family: u32,
        replayed_through: u64,
        memory: &crate::runtime::memory::EngineMemory,
        deadline: &cntryl_midge_core::common::OperationDeadline,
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
        let view = Self::open_pinned(
            selected.catalog(),
            family,
            replayed_through,
            &memory.foreground,
            Some(memory),
            None,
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
            + cache::Readers::slot_bytes()
            + 16 * std::mem::size_of::<usize>();
        let bytes = count
            .saturating_mul(fixed)
            .saturating_add(handles)
            .saturating_add(size_of::<Self>() + size_of::<SstReadView>());
        let mut index = budget.reserve(bytes, "selected SST index")?;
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
        let mut files = Vec::with_capacity(count);
        for (level, table) in tables() {
            let name = table.id().name();
            let pinned = previous.and_then(|pinned| pinned.get(&name, table));
            let (file, pin, reader) = if let Some((file, pin)) = pinned {
                (FileMeta { level, ..file }, pin, None)
            } else {
                let pin = pin(table, &memory)?;
                let reader = pin.reader(memory.clone())?;
                (file_meta(&name, family, level, &reader)?, pin, Some(reader))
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
            files.push(file);
            match reader {
                Some(reader) => readers.insert(name, pin, reader),
                None => readers.retain(name, pin),
            }
        }
        let mut view = SstReadView::new(family, files);
        view.selected = Some(Box::new(Self {
            readers,
            memory,
            through,
            index,
        }));
        Ok(Arc::new(view))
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
        let view =
            SelectedTables::open_cloud(&fs, selected, family, recovered.through, memory, deadline)?;
        Ok(Self::from_recovered_view(
            fs,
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
            None,
        )?;
        Ok(Self::from_recovered_view(
            fs,
            recovered,
            family,
            read_time_millis,
            view,
        ))
    }

    fn from_recovered_view(
        fs: Arc<dyn Fs>,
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
            fs,
            std::path::PathBuf::new(),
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

    pub(super) fn scan_reader(&self, file: &FileMeta) -> MidgeResult<ScanReader> {
        match &self.sst_view.selected {
            Some(tables) => tables
                .reader(file, &self.diagnostics)
                .map(ScanReader::Selected),
            None => self.scan_sst_reader(file).map(ScanReader::File),
        }
    }
}

pub(super) type TableScan = Box<dyn Iterator<Item = MidgeResult<(bytes::Bytes, KeyState)>> + Send>;

pub(super) enum ScanReader {
    File(Arc<SstFileIo>),
    Selected(Arc<Reader<'static>>),
}

impl ScanReader {
    pub(super) fn newer_overlapping_range_tombstone_seq(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        threshold: u64,
    ) -> MidgeResult<Option<u64>> {
        if let Self::File(reader) = self {
            return Ok(reader.newer_overlapping_range_tombstone_seq(start, end, threshold));
        }
        let mut found = None;
        self.visit_ranges(|range| {
            if range.seq > threshold
                && ReadSnapshot::range_tombstone_overlaps_query(range, start, end)
            {
                found = Some(range.seq);
            }
            Ok(found.is_none())
        })?;
        Ok(found)
    }

    pub(super) fn visit_ranges(
        &self,
        mut visit: impl FnMut(&RangeTombstone) -> MidgeResult<bool>,
    ) -> MidgeResult<()> {
        match self {
            Self::Selected(reader) => reader.visit_ranges(false, visit),
            Self::File(reader) => {
                for range in reader.range_tombstones_ref() {
                    if !visit(range)? {
                        break;
                    }
                }
                Ok(())
            }
        }
    }

    pub(super) fn raw_state_scan(
        &self,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
        sequence: u64,
        cache_fill: CacheFill,
    ) -> MidgeResult<TableScan> {
        match self {
            Self::File(reader) => Ok(Box::new(
                reader.raw_state_scan(start, end, reverse, sequence, cache_fill),
            )),
            Self::Selected(reader) => Ok(Box::new(
                reader
                    .raw_state_scan(start, end, reverse, sequence)?
                    .with_cache_fill(cache_fill),
            )),
        }
    }
}
