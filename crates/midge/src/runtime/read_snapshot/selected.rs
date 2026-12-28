//! A selected family is bound to one verified catalog. Its readers never
//! consult the path-keyed cache or enumerate files outside that selection.
use super::{
    Arc, FileMeta, Fs, KeyState, MidgeError, MidgeResult, RangeTombstone, ReadSnapshot,
    SkipListMemtable, SstFileIo, SstReadView,
};
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use cntryl_midge_durability::selection::{Catalog, RecoveredWal};
use cntryl_midge_table::sst::{
    cache::CacheFill,
    read_memory::{IdleReadMemory, ReadMemory, ReadShare},
    v6::Reader,
};
use std::collections::HashMap;

mod cache;

pub(crate) struct SelectedTables {
    readers: Arc<cache::Readers>,
    pub(super) memory: ReadMemory,
    through: u64,
    _index: ResourceReservation,
}

impl std::fmt::Debug for SelectedTables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectedTables")
            .field("through", &self.through)
            .finish_non_exhaustive()
    }
}

impl SelectedTables {
    pub(super) fn reader(&self, file: &FileMeta) -> MidgeResult<Arc<Reader<'static>>> {
        self.readers.get(&file.name, &self.memory)
    }
    /// The caller has verified that the catalog belongs to the pinned root.
    /// Building this shared view performs all potentially failing table opens.
    pub(crate) fn open(
        fs: &dyn Fs,
        catalog: &Catalog,
        family: u32,
        replayed_through: u64,
        budget: &ResourceBudget,
        pools: Option<&crate::runtime::memory::EngineMemory>,
    ) -> MidgeResult<Arc<SstReadView>> {
        let mut through = replayed_through.max(catalog.family_frontier(family)?);
        let tables = || {
            catalog
                .tables()
                .filter(|(_, table)| table.id().family == family)
        };
        let count = tables().count();
        // Include the reader, shared file metadata, and index slots. The
        // tail and all decoded pages charge themselves when a reader opens.
        let fixed = std::mem::size_of::<Reader<'static>>()
            + std::mem::size_of::<FileMeta>()
            + cache::Readers::slot_bytes()
            + 16 * std::mem::size_of::<usize>();
        let bytes = count
            .saturating_mul(fixed)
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
            let pin = table.pin_local(fs, &memory)?;
            let reader = pin.reader(memory.clone())?;
            let properties = reader.properties()?;
            let name = table.id().name();
            // The reader slot, immutable FileMeta and GC pin set each own a name.
            let bytes = properties
                .lower
                .len()
                .saturating_add(properties.upper.len())
                .saturating_add(name.capacity())
                .saturating_add(name.len().saturating_mul(2));
            // Index entries live with the view, independent of evictable reader pages.
            index.resize(index.bytes().saturating_add(bytes), "selected SST bounds")?;
            through = through.max(properties.max_sequence);
            files.push(FileMeta {
                name: name.clone(),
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
            });
            readers.insert(name, pin, reader);
        }
        let mut view = SstReadView::new(family, files);
        view.selected = Some(Box::new(Self {
            readers,
            memory,
            through,
            _index: index,
        }));
        Ok(Arc::new(view))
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
        )?;
        let memtable = recovered
            .memtables
            .get(&family)
            .cloned()
            .unwrap_or_else(|| Arc::new(SkipListMemtable::new()));
        Ok(Self::new_with_view_resources(
            family,
            memtable,
            Vec::new(),
            view,
            fs,
            std::path::PathBuf::new(),
            false,
            read_time_millis,
            None,
        ))
    }

    pub(crate) fn selected_through(&self) -> u64 {
        self.sst_view
            .selected
            .as_ref()
            .map_or(0, |tables| tables.through)
    }

    pub(super) fn scan_reader(&self, file: &FileMeta) -> MidgeResult<ScanReader> {
        match &self.sst_view.selected {
            Some(tables) => tables.reader(file).map(ScanReader::Selected),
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
                reader.raw_state_scan(start, end, reverse, sequence)?,
            )),
        }
    }
}
