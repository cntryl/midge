//! Move a snapshot from a flushed memtable to the table that holds its rows.
//!
//! The replacement keeps every other source, and above all the reader's own
//! SST view: a later view can hold a compaction that dropped rows which
//! expired after the reader's fixed read time. It shows the same rows because
//! a flush writes every version and range tombstone of the memtable.

use super::{
    Arc, MidgeResult, ReadSnapshot, ReadSnapshotSources, SelectedTable, SelectedTables,
    SkipListMemtable,
};
use crate::runtime::memory::EngineMemory;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::local::ViewProtector;
use std::collections::HashSet;
use std::sync::Weak;

/// The sources of one transaction. Readers load them once per operation.
pub(crate) type SnapshotCell = arc_swap::ArcSwap<ReadSnapshot>;

/// One published flush, as a replacement for its memtable.
pub(crate) struct FlushSwitch {
    memtable: Weak<SkipListMemtable>,
    /// Every table the flush wrote: together they hold the memtable's rows.
    tables: Vec<SelectedTable>,
    budget: ResourceBudget,
    pools: Option<EngineMemory>,
    /// Local storage only. A cloud object stays while its handle is held.
    protector: Option<ViewProtector>,
    /// Keeps the tables for a reader that has not registered yet.
    _table_pin: Arc<HashSet<String>>,
}

/// What a flush makes of one set of sources. The old sources are retained so
/// that their identity stays unique while replacements are shared.
pub(crate) struct Replacement(Option<(Arc<ReadSnapshotSources>, Arc<ReadSnapshotSources>)>);

impl Replacement {
    /// The new snapshot for a reader of the replaced sources, at its own read
    /// time. `None` if the replacement could not be built.
    pub(crate) fn apply(&self, reader: &ReadSnapshot) -> Option<ReadSnapshot> {
        let (old, new) = self.0.as_ref()?;
        debug_assert!(Arc::ptr_eq(old, &reader.sources));
        Some(ReadSnapshot {
            sources: Arc::clone(new),
            read_time_millis: reader.read_time_millis,
        })
    }
}

impl ReadSnapshot {
    /// Identifies the shared sources while someone holds them.
    pub(crate) fn sources_id(&self) -> usize {
        Arc::as_ptr(&self.sources) as usize
    }
}

impl FlushSwitch {
    /// The installed view must still protect `tables`.
    pub(crate) fn new(
        memtable: &Arc<SkipListMemtable>,
        tables: Vec<SelectedTable>,
        budget: ResourceBudget,
        pools: Option<EngineMemory>,
        protector: Option<ViewProtector>,
    ) -> MidgeResult<Self> {
        let table_pin = Arc::new(
            tables
                .iter()
                .map(|table| table.name().to_owned())
                .collect::<HashSet<_>>(),
        );
        if let Some(protector) = &protector {
            protector.protect(&table_pin)?;
        }
        Ok(Self {
            memtable: Arc::downgrade(memtable),
            tables,
            budget,
            pools,
            protector,
            _table_pin: table_pin,
        })
    }

    /// Whether any reader can still hold the memtable.
    pub(crate) fn is_live(&self) -> bool {
        self.memtable.strong_count() != 0
    }

    fn holds(&self, memtable: &Arc<SkipListMemtable>) -> bool {
        std::ptr::eq(Arc::as_ptr(memtable), self.memtable.as_ptr())
    }

    pub(crate) fn applies_to(&self, snapshot: &ReadSnapshot) -> bool {
        self.holds(&snapshot.memtable)
            || snapshot
                .immutable_memtables
                .iter()
                .any(|memtable| self.holds(memtable))
    }

    pub(crate) fn replacement(&self, snapshot: &ReadSnapshot) -> Replacement {
        match self.replace(&snapshot.sources) {
            Ok(sources) => Replacement(Some((Arc::clone(&snapshot.sources), sources))),
            Err(error) => {
                tracing::warn!(%error, "a reader keeps a flushed memtable");
                Replacement(None)
            }
        }
    }

    fn replace(&self, old: &ReadSnapshotSources) -> MidgeResult<Arc<ReadSnapshotSources>> {
        let sst_view = SelectedTables::with_tables(
            &old.sst_view,
            &self.tables,
            &self.budget,
            self.pools.as_ref(),
        )?;
        // Tracked while the old view and the table pin still protect each name.
        if let Some(protector) = &self.protector {
            protector.protect(&sst_view.pinned_sst_names())?;
        }
        let memtable = if self.holds(&old.memtable) {
            Arc::new(SkipListMemtable::new())
        } else {
            Arc::clone(&old.memtable)
        };
        let immutable_memtables = old
            .immutable_memtables
            .iter()
            .filter(|memtable| !self.holds(memtable))
            .cloned()
            .collect();
        Ok(Arc::new(ReadSnapshotSources {
            cf_id: old.cf_id,
            memtable,
            immutable_memtables,
            sst_view,
            memory_mode: old.memory_mode,
            diagnostics: Arc::clone(&old.diagnostics),
        }))
    }
}
