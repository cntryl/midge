//! Move a snapshot from a replaced memtable to what now holds its rows: the
//! tables that its flush wrote or, in memory mode, its copy without dead keys.
//!
//! The replacement keeps every other source, and above all the reader's own
//! SST view: a later view can hold a compaction that dropped rows which
//! expired after the reader's fixed read time. It shows the same rows because
//! a flush writes every version and range tombstone of the memtable.

use super::{
    Arc, MidgeError, MidgeResult, ReadSnapshot, ReadSnapshotSources, SelectedTable, SelectedTables,
    SkipListMemtable,
};
use crate::runtime::memory::EngineMemory;
use crate::runtime::sst_read_view::SstReadView;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_durability::selection::local::ViewProtector;
use std::collections::HashSet;
use std::sync::Weak;

/// The sources of one transaction. Readers load them once per operation.
pub(crate) type SnapshotCell = arc_swap::ArcSwap<ReadSnapshot>;

/// What takes the place of one memtable.
pub(crate) struct MemtableSwitch {
    memtable: Weak<SkipListMemtable>,
    target: Target,
}

enum Target {
    Flushed(Box<FlushedTables>),
    /// The copy must hold every row that a switched reader can see. Weak, so
    /// that a copy which was itself replaced is not kept alive.
    Rebuilt(Weak<SkipListMemtable>),
}

/// One published flush.
struct FlushedTables {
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

impl MemtableSwitch {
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
            target: Target::Flushed(Box::new(FlushedTables {
                tables,
                budget,
                pools,
                protector,
                _table_pin: table_pin,
            })),
        })
    }

    /// `copy` was built from `memtable` for a horizon and an expiry time that
    /// are not newer than those of any reader.
    pub(crate) fn rebuilt(memtable: &Arc<SkipListMemtable>, copy: &Arc<SkipListMemtable>) -> Self {
        Self {
            memtable: Arc::downgrade(memtable),
            target: Target::Rebuilt(Arc::downgrade(copy)),
        }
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
                tracing::warn!(%error, "a reader keeps a replaced memtable");
                Replacement(None)
            }
        }
    }

    fn replace(&self, old: &ReadSnapshotSources) -> MidgeResult<Arc<ReadSnapshotSources>> {
        let (sst_view, replacement) = match &self.target {
            Target::Flushed(flush) => (
                flush.view_for(&old.sst_view)?,
                Arc::new(SkipListMemtable::new()),
            ),
            Target::Rebuilt(copy) => (
                Arc::clone(&old.sst_view),
                copy.upgrade().ok_or_else(|| {
                    MidgeError::Internal("the copy of a memtable was replaced".into())
                })?,
            ),
        };
        let memtable = if self.holds(&old.memtable) {
            replacement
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

impl FlushedTables {
    fn view_for(&self, old: &SstReadView) -> MidgeResult<Arc<SstReadView>> {
        let view =
            SelectedTables::with_tables(old, &self.tables, &self.budget, self.pools.as_ref())?;
        // Tracked while the old view and the table pin still protect each name.
        if let Some(protector) = &self.protector {
            protector.protect(&view.pinned_sst_names())?;
        }
        Ok(view)
    }
}
