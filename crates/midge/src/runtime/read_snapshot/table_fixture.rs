//! Selected tables for tests. Rows go through the local catalog, so the view
//! under test is the one production installs from a selection.
use super::{Arc, Fs, ReadSnapshot, SkipListMemtable, SstReadView};
use crate::runtime::{snapshot_cache::SnapshotCache, state::LocalStartup, RuntimeState};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT},
    simulation::crash_fs::CrashDevice,
};
use cntryl_midge_durability::selection::local::{CatalogEdit, CatalogOutcome, TableFactory};

/// Key, value (`None` is a delete), sequence and expiration.
pub(crate) type Row<'a> = (&'a [u8], Option<&'a [u8]>, u64, Option<u64>);
/// Start, end and sequence of one range delete.
pub(crate) type Range<'a> = (&'a [u8], &'a [u8], u64);

/// A FORMAT 11 database held in memory.
pub(crate) struct Database {
    pub(crate) state: RuntimeState,
}

impl Database {
    pub(crate) fn new() -> Self {
        let memory = ResourceBudget::new(256 * 1024 * 1024);
        let state = RuntimeState::try_from(LocalStartup {
            db_path: std::path::Path::new("/table-fixture"),
            fs: Arc::new(CrashDevice::new().fs()),
            owner: [1; 16],
            memory: &memory,
            timeout: DEFAULT_STORAGE_IO_TIMEOUT,
        })
        .expect("open the fixture database");
        Self { state }
    }

    pub(crate) fn publish(&mut self, level: u32, rows: &[Row<'_>], ranges: &[Range<'_>]) -> String {
        publish_table(&mut self.state, 0, level, rows, ranges)
    }

    pub(crate) fn snapshot(&self) -> Arc<ReadSnapshot> {
        snapshot_of(&self.state, 0)
    }
}

/// Publish one immutable table through the local catalog and install it.
pub(crate) fn publish_table(
    state: &mut RuntimeState,
    cf_id: u32,
    level: u32,
    rows: &[Row<'_>],
    ranges: &[Range<'_>],
) -> String {
    let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
    let catalog = state.wal.local_catalog().expect("local catalog").clone();
    let cut = catalog.selected(timeout).expect("selected catalog");
    let source = Arc::new(SkipListMemtable::new());
    let mut through = state.sequence + 1;
    for (key, value, sequence, expiration) in rows {
        match value {
            Some(value) => {
                source.put_with_seq(key.to_vec(), value.to_vec(), *sequence, *expiration)
            }
            None => source.delete_with_seq(key.to_vec(), *sequence),
        }
        .expect("table row");
        through = through.max(*sequence);
    }
    for (start, end, sequence) in ranges {
        source
            .delete_range_with_seq(start, end, *sequence)
            .expect("table range");
        through = through.max(*sequence);
    }
    let budget = state.local_view_budget().expect("view budget");
    let table = TableFactory::from_selection(&cut, cf_id, 4096, CompressionPolicy::None)
        .and_then(|factory| factory.flush(&source, through, &budget))
        .expect("build table")
        .id();
    let publish = |edit| {
        let id = *uuid::Uuid::new_v4().as_bytes();
        let current = catalog.selected(timeout).expect("current catalog");
        let outcome = catalog
            .publish(current.root(), id, edit, timeout)
            .expect("publish table");
        assert_eq!(outcome, CatalogOutcome::Published);
        id
    };
    let intent = publish(CatalogEdit::PrepareFlush {
        table,
        source,
        through,
    });
    publish(CatalogEdit::CommitIntent(intent));
    for target in 1..=level {
        publish(CatalogEdit::Promote {
            inputs: vec![table.table],
            family: cf_id,
            level: target,
        });
    }
    let installed = Arc::new(catalog.selected(timeout).expect("published catalog"));
    state.sequence = through;
    state.applied_sequence = through;
    state
        .install_local_views(installed, &budget)
        .expect("install published table");
    table.name()
}

/// The snapshot the runtime would publish for this family.
pub(crate) fn snapshot_of(state: &RuntimeState, cf_id: u32) -> Arc<ReadSnapshot> {
    let cache = SnapshotCache::new();
    cache.publish_from_state(state, cf_id, None);
    cache.finish_publication(state.applied_sequence);
    cache.load_family(cf_id).expect("published family").1
}

/// A snapshot with memtables only.
pub(crate) fn memory_snapshot(
    memtable: Arc<SkipListMemtable>,
    immutable_memtables: Vec<Arc<SkipListMemtable>>,
) -> Arc<ReadSnapshot> {
    let fs: Arc<dyn Fs> = Arc::new(cntryl_midge_core::io::MockFs::new());
    Arc::new(ReadSnapshot::new_with_view_resources(
        0,
        memtable,
        immutable_memtables,
        Arc::new(SstReadView::new(0, Vec::new())),
        fs,
        std::path::PathBuf::new(),
        true,
        0,
        None,
    ))
}

/// How many tables the reads on this snapshot have consulted.
pub(crate) fn tables_consulted(snapshot: &ReadSnapshot) -> u64 {
    snapshot.diagnostics.snapshot().candidate_sst_files_checked
}
