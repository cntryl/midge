//! Per-family snapshot publication. The event loop is the sole publisher.
//!
//! A family slot is stored before the global applied cut is released. A reader
//! first acquires that cut, then the family slot. An untouched family's sources
//! remain valid at the newer cut; a slot ahead of the cut is already fully
//! applied and carries its own sequence. No reader uses an allocated-only cut.

use crate::runtime::{read_resources::ReadResources, read_snapshot::ReadSnapshot, RuntimeState};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct FamilySnapshot {
    sequence: u64,
    snapshot: Arc<ReadSnapshot>,
}

pub(crate) struct SnapshotCache {
    families: DashMap<u32, ArcSwap<FamilySnapshot>>,
    applied_sequence: AtomicU64,
    family_catalog: ArcSwap<HashMap<u32, String>>,
}

impl SnapshotCache {
    pub fn new() -> Self {
        Self {
            families: DashMap::new(),
            applied_sequence: AtomicU64::new(0),
            family_catalog: ArcSwap::from_pointee(HashMap::new()),
        }
    }

    pub fn publish_family(&self, cf_id: u32, sequence: u64, snapshot: Arc<ReadSnapshot>) {
        let published = Arc::new(FamilySnapshot { sequence, snapshot });
        match self.families.entry(cf_id) {
            dashmap::mapref::entry::Entry::Occupied(slot) => slot.get().store(published),
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                slot.insert(ArcSwap::from(published));
            }
        }
    }

    /// Publish only applied data. A freeze replaces the memtable list, while
    /// the selected files and their pinned handles remain one shared view
    /// until a complete catalog change has been installed.
    pub(crate) fn publish_from_state(
        &self,
        state: &RuntimeState,
        cf_id: u32,
        resources: Option<&Arc<ReadResources>>,
    ) {
        let Some(family) = state.column_families.get(&cf_id) else {
            return;
        };
        let view = state.manifest.read_view_for(cf_id);
        let snapshot = self
            .load_family(cf_id)
            .map(|(_, snapshot)| snapshot)
            .filter(|snapshot| {
                snapshot.has_sources(&family.memtable, &family.immutable_memtables, &view)
            })
            .unwrap_or_else(|| {
                Arc::new(ReadSnapshot::new_with_view_resources(
                    cf_id,
                    family.memtable.clone(),
                    family.immutable_memtables.clone(),
                    view,
                    Arc::clone(&state.fs),
                    std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
                    state.is_memory_mode(),
                    state.observed_time_millis(),
                    resources.cloned(),
                ))
            });
        self.publish_family(cf_id, state.applied_sequence, snapshot);
    }

    pub(crate) fn applied_sequence(&self) -> u64 {
        self.applied_sequence.load(Ordering::Acquire)
    }

    pub fn finish_publication(&self, sequence: u64) {
        self.applied_sequence.store(sequence, Ordering::Release);
    }

    pub fn retain_families(&self, is_live: impl Fn(u32) -> bool) {
        self.families.retain(|cf_id, _| is_live(*cf_id));
    }

    /// Publish the runtime's committed family catalog, independent of any
    /// caller waiting for a DDL response.
    pub fn publish_family_catalog(&self, families: HashMap<u32, String>) {
        self.family_catalog.store(Arc::new(families));
    }

    pub fn family_catalog(&self) -> Arc<HashMap<u32, String>> {
        self.family_catalog.load_full()
    }

    /// The published SST catalog of every live family. It copies only the
    /// handles, so a slow caller does not hold up the publisher.
    #[cfg(feature = "otel")]
    pub(crate) fn sst_views(&self) -> Vec<Arc<crate::runtime::sst_read_view::SstReadView>> {
        self.families
            .iter()
            .map(|slot| Arc::clone(&slot.load().snapshot.sst_view))
            .collect()
    }

    pub fn load_family(&self, cf_id: u32) -> Option<(u64, Arc<ReadSnapshot>)> {
        let applied = self.applied_sequence.load(Ordering::Acquire);
        let slot = self.families.get(&cf_id)?;
        let published = slot.load();
        Some((
            applied.max(published.sequence),
            Arc::clone(&published.snapshot),
        ))
    }
}

impl std::fmt::Debug for SnapshotCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotCache").finish_non_exhaustive()
    }
}
