use super::{Arc, Fs, MidgeError, MidgeResult, ReadSnapshot, SkipListMemtable};
use crate::runtime::{snapshot_cache::SnapshotCache, state::LocalStartup, RuntimeState};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT},
    io::{FsError, RealFs},
};
use cntryl_midge_durability::selection::{
    local::{self, Catalog, CatalogEdit, Journal, TableFactory},
    wal::Transaction,
};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};

fn local_runtime(
    directory: &tempfile::TempDir,
    memory: &ResourceBudget,
) -> MidgeResult<RuntimeState> {
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    RuntimeState::try_from(LocalStartup {
        db_path: directory.path(),
        fs,
        owner: [1; 16],
        memory,
        timeout: DEFAULT_STORAGE_IO_TIMEOUT,
    })
}

#[test]
fn should_reuse_live_readers_when_a_frozen_memtable_is_flushed() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
    let mut state = local_runtime(&directory, &memory)?;
    let handle = state.wal.local_catalog()?.clone();
    let cache = SnapshotCache::new();
    let publish = |state: &RuntimeState| {
        cache.publish_from_state(state, 0, None);
        cache.finish_publication(state.applied_sequence);
        cache.load_family(0).unwrap()
    };
    let frozen = state.column_families[&0].memtable.clone();
    frozen.put_with_seq(b"a".to_vec(), b"old".to_vec(), 1, None)?;
    frozen.put_with_seq(b"d".to_vec(), b"retained".to_vec(), 2, None)?;
    state.applied_sequence = 2;
    let (earlier, pinned) = publish(&state);
    frozen.delete_range_with_seq(b"a", b"c", 3)?;
    let family = state.get_cf_mut(0).unwrap();
    family.immutable_memtables.push(frozen.clone());
    family.memtable = Arc::new(SkipListMemtable::new());
    family
        .memtable
        .put_with_seq(b"b".to_vec(), b"live".to_vec(), 5, None)?;
    state.applied_sequence = 6;
    let (_, freezing) = publish(&state);
    let selected = handle.selected(timeout)?;
    let factory = TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None)?;
    let built = factory.flush(&frozen, 4, &memory)?.retain(frozen.clone())?;
    let table = built.table().id();
    let edit = CatalogEdit::PrepareFlush { built, through: 4 };
    handle.publish(selected.root(), [10; 16], edit, timeout)?;
    let pending = Arc::new(handle.selected(timeout)?);
    state.install_local_views(pending.clone(), &memory)?;
    let (_, preparing) = publish(&state);

    // Act
    handle.publish(
        pending.root(),
        [11; 16],
        CatalogEdit::CommitIntent([10; 16]),
        timeout,
    )?;
    let committed = Arc::new(handle.selected(timeout)?);
    let pressure = memory.reserve(memory.limit() - memory.used(), "test pressure")?;
    let denied = state.install_local_views(committed.clone(), &memory);
    drop(pressure);
    let (_, unchanged) = publish(&state);
    state.install_local_views(committed, &memory)?;
    state.get_cf_mut(0).unwrap().immutable_memtables.clear();
    let (through, current) = publish(&state);
    let regressed = state.install_local_views(pending, &memory);
    state.column_families[&0]
        .memtable
        .put_with_seq(b"d".to_vec(), b"new".to_vec(), 7, None)?;
    state.applied_sequence = 8;
    let (latest, updated) = publish(&state);

    // Assert
    assert!(Arc::ptr_eq(&freezing, &preparing));
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert!(Arc::ptr_eq(&preparing, &unchanged));
    assert!(matches!(regressed, Err(MidgeError::WriteConflict(_))));
    assert_eq!(state.manifest.files[0].name, table.name());
    assert_eq!(pinned.get(b"a", earlier)?, Some(b"old".to_vec()));
    assert_eq!(freezing.get(b"a", through)?, None);
    assert_eq!(freezing.get(b"d", through)?, Some(b"retained".to_vec()));
    assert_eq!(current.get(b"b", through)?, Some(b"live".to_vec()));
    assert_eq!(current.get(b"d", through)?, Some(b"retained".to_vec()));
    assert_eq!(current.get(b"a", through)?, None);
    assert_eq!(current.pinned_sst_names().len(), 1);
    assert!(Arc::ptr_eq(&current, &updated));
    assert_eq!(updated.get(b"d", latest)?, Some(b"new".to_vec()));
    assert_eq!(
        updated.range_scan(b"d", b"z", through)?,
        [(b"d".to_vec(), b"retained".to_vec())]
    );
    let keys = updated
        .state_scan(None, None, true, latest)
        .map(|row| row.map(|(key, _)| key.to_vec()))
        .collect::<MidgeResult<Vec<_>>>()?;
    assert_eq!(keys, [b"d".to_vec(), b"b".to_vec()]);
    Ok(())
}

#[test]
fn should_preserve_family_views_when_a_selected_handle_fails_verification() -> MidgeResult<()> {
    use crate::runtime::state::ColumnFamilyState;

    // Arrange
    let directory = tempfile::tempdir()?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
    let mut state = local_runtime(&directory, &memory)?;
    let handle = state.wal.local_catalog()?.clone();
    let default = state.manifest.read_view_for(0);
    let initial = handle.selected(timeout)?;
    let create = CatalogEdit::CreateFamily("events".into());
    handle.publish(initial.root(), [10; 16], create, timeout)?;
    let created = Arc::new(handle.selected(timeout)?);
    let mismatch = state.install_local_views(created.clone(), &memory);
    state
        .column_families
        .insert(1, ColumnFamilyState::new(1, "events".into()));
    state.install_local_views(created.clone(), &memory)?;
    let before = state.manifest.read_view_for(1);
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"a".to_vec(), b"row".to_vec(), 1, None)?;
    let factory = TableFactory::from_selection(&created, 1, 4096, CompressionPolicy::None)?;
    let built = factory.flush(&source, 2, &memory)?.retain(source.clone())?;
    let table = built.table().id();
    let prepare = CatalogEdit::PrepareFlush { built, through: 2 };
    handle.publish(created.root(), [11; 16], prepare, timeout)?;
    let pending = handle.selected(timeout)?;
    let commit = CatalogEdit::CommitIntent([11; 16]);
    handle.publish(pending.root(), [12; 16], commit, timeout)?;
    let selected = Arc::new(handle.selected(timeout)?);
    let path = directory.path().join(table.name());
    let original = std::fs::read(&path)?;
    let mut damaged = original.clone();
    damaged[16] ^= 1;

    // Act
    let future = state.install_local_views(selected.clone(), &memory);
    state.applied_sequence = 2;
    std::fs::write(&path, damaged)?;
    let failed = state.install_local_views(selected.clone(), &memory);
    let retained = state.manifest.read_view_for(1);
    let old_inventory = state.manifest.files.len();
    std::fs::write(&path, original)?;
    state.install_local_views(selected, &memory)?;
    let cache = SnapshotCache::new();
    cache.publish_from_state(&state, 1, None);
    let (through, snapshot) = cache.load_family(1).unwrap();

    // Assert
    assert!(matches!(mismatch, Err(MidgeError::WriteConflict(_))));
    assert!(matches!(future, Err(MidgeError::WriteConflict(_))));
    assert!(matches!(failed, Err(MidgeError::Corruption(_))));
    assert!(Arc::ptr_eq(&before, &retained));
    assert_eq!(old_inventory, 0);
    assert!(Arc::ptr_eq(&default, &state.manifest.read_view_for(0)));
    assert!(!Arc::ptr_eq(&before, &state.manifest.read_view_for(1)));
    assert_eq!(snapshot.get(b"a", through)?, Some(b"row".to_vec()));
    Ok(())
}

#[test]
fn should_keep_pinned_snapshots_stable_when_refreshing_a_worker_selection() -> MidgeResult<()> {
    use local::LocalSelection;

    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
    let (journal, initial) = local::open(fs.clone(), [1; 16], &memory, timeout)?;
    let (_writer, handle) = journal.into_writer_with_catalog(memory.clone())?;
    let cache = SnapshotCache::new();
    let prepare = |source: Arc<SkipListMemtable>, through, id| -> MidgeResult<LocalSelection> {
        let selected = handle.selected(timeout)?;
        let factory = TableFactory::from_selection(&selected, 0, 4096, CompressionPolicy::None)?;
        let built = factory
            .flush(&source, through, &memory)?
            .retain(source.clone())?;
        let edit = CatalogEdit::PrepareFlush { built, through };
        handle.publish(selected.root(), id, edit, timeout)?;
        handle.selected(timeout)
    };
    let refresh = |selected: &LocalSelection| -> MidgeResult<()> {
        let replay = local::recover_memtables(fs.as_ref(), initial.root.database, &memory)?;
        let snapshot = ReadSnapshot::from_selected_local(
            fs.clone(),
            &replay,
            selected.catalog(),
            0,
            100,
            &memory,
        )?;
        let through = snapshot.selected_through();
        cache.publish_family(0, through, Arc::new(snapshot));
        cache.finish_publication(through);
        Ok(())
    };
    let rows = Arc::new(SkipListMemtable::new());
    rows.put_with_seq(b"k".to_vec(), b"live".to_vec(), 1, None)?;
    let prepared = prepare(rows, 2, [10; 16])?;
    handle.publish(
        prepared.root(),
        [11; 16],
        CatalogEdit::CommitIntent([10; 16]),
        timeout,
    )?;
    let deletes = Arc::new(SkipListMemtable::new());
    deletes.delete_range_with_seq(b"a", b"z", 3)?;
    let pending = prepare(deletes, 4, [12; 16])?;
    refresh(&pending)?;
    let (earlier, pinned) = cache.load_family(0).unwrap();

    // Act
    handle.publish(
        pending.root(),
        [13; 16],
        CatalogEdit::CommitIntent([12; 16]),
        timeout,
    )?;
    let stale = refresh(&pending);
    let unchanged = cache.load_family(0).unwrap();
    refresh(&handle.selected(timeout)?)?;
    let (later, current) = cache.load_family(0).unwrap();

    // Assert
    assert!(matches!(stale, Err(MidgeError::Corruption(_))));
    assert_eq!(unchanged.0, earlier);
    assert!(Arc::ptr_eq(&unchanged.1, &pinned));
    assert_eq!(earlier, 2);
    assert_eq!(later, 4);
    assert_eq!(pinned.pinned_sst_names().len(), 1);
    assert_eq!(current.pinned_sst_names().len(), 2);
    assert_eq!(pinned.get(b"k", earlier)?, Some(b"live".to_vec()));
    assert_eq!(current.get(b"k", later)?, None);
    assert!(current.state_scan(None, None, true, later).next().is_none());
    Ok(())
}

fn install(
    journal: &mut Journal,
    source: &SkipListMemtable,
    through: u64,
    memory: &ResourceBudget,
    intent: u8,
) -> MidgeResult<String> {
    let factory = TableFactory::new(journal, 0, 4096, CompressionPolicy::None)?;
    let output = factory.flush(source, through, memory)?;
    let name = output.id().name();
    journal.prepare_flush([intent; 16], output)?;
    journal.commit_intent([intent; 16], [intent + 1; 16])?;
    Ok(name)
}

#[test]
fn should_match_transaction_point_reads_when_a_version_run_spans_selected_partitions(
) -> MidgeResult<()> {
    // Arrange: build a selected 4 KiB SST whose version run fills many leaf
    // directories, then open it through the transaction facade.
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let memory = ResourceBudget::new(16 * 1024 * 1024);
    let options = crate::OpenOptions::local(directory.path()).build()?;
    let mut writer = local::open_leased(
        fs,
        &memory,
        local::LeaseOptions {
            ttl: options.lease_ttl(),
            clock_skew_tolerance: options.lease_clock_skew_tolerance(),
            clock: options.lease_clock(),
            storage_io_timeout: options.storage_io_timeout(),
        },
        None,
    )?;
    let points = SkipListMemtable::new();
    for seq in 1..=4096_u64 {
        points.put_with_seq(b"hot".to_vec(), vec![seq.to_le_bytes()[0]; 1024], seq, None)?;
    }
    points.put_with_seq(b"next".to_vec(), b"neighbor".to_vec(), 4097, None)?;
    install(&mut writer.journal, &points, 4097, &memory, 10)?;
    drop(writer);
    let engine = crate::Engine::open(options)?;
    let tx = engine.begin_tx(0, crate::TransactionMode::ReadOnly)?;
    let keys: [&[u8]; 4] = [b"next", b"hot", b"nex", b"hot"];

    // Act
    let actual = tx.batch_get(&keys)?;

    // Assert
    let scalar: MidgeResult<Vec<_>> = keys.iter().map(|key| tx.get(key)).collect();
    assert_eq!(actual, scalar?);
    assert_eq!(actual[0].as_deref(), Some(b"neighbor".as_slice()));
    assert_eq!(actual[1].as_deref(), Some([0; 1024].as_slice()));
    assert_eq!(actual[2], None);
    Ok(())
}

#[test]
fn should_merge_selected_tables_with_replayed_rows_when_recovering_a_family() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, initial) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let points = SkipListMemtable::new();
    for (seq, key) in (1..).zip(b"abcdef") {
        points.put_with_seq(vec![*key], vec![*key], seq, None)?;
    }
    points.put_with_seq(b"a".to_vec(), b"new".to_vec(), 7, Some(100))?;
    install(&mut journal, &points, 8, &memory, 10)?;
    let deletes = SkipListMemtable::new();
    deletes.delete_range_with_seq(b"b", b"d", 9)?;
    deletes.delete_range_with_seq(b"c", b"e", 10)?;
    install(&mut journal, &deletes, 11, &memory, 12)?;
    journal.append(
        Transaction {
            id: 1,
            family: 0,
            begin: 12,
            commit: 14,
        },
        [Ok([TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: bytes::Bytes::from_static(b"d"),
            value: Some(bytes::Bytes::from_static(b"back")),
            seq: 13,
            expiration: None,
            range_end: None,
        }])],
    )?;
    journal.sync_group([14; 16])?;
    drop(journal);
    let recovered = local::recover_memtables(fs.as_ref(), initial.root.database, &memory)?;
    let catalog = Catalog::read(fs.as_ref(), &recovered.root)?;

    // Act
    let snapshot = Arc::new(ReadSnapshot::from_selected_local(
        fs, &recovered, &catalog, 0, 100, &memory,
    )?);
    drop(recovered);
    let rows = |reverse| {
        snapshot
            .state_scan(None, None, reverse, 14)
            .map(|row| row.map(|(key, value)| (key.to_vec(), value.to_vec())))
            .collect::<MidgeResult<Vec<_>>>()
    };

    // Assert
    assert_eq!(snapshot.selected_through(), 14);
    assert_eq!(snapshot.get(b"a", 6)?, Some(b"a".to_vec()));
    assert_eq!(snapshot.get(b"a", 7)?, None);
    assert_eq!(snapshot.get(b"c", 8)?, Some(b"c".to_vec()));
    assert_eq!(snapshot.get(b"c", 9)?, None);
    assert_eq!(snapshot.latest_state_sequence(b"c")?, Some(10));
    assert_eq!(
        snapshot.any_sequence_after_in_range(b"c", b"d", 9)?,
        Some(10)
    );
    assert_eq!(snapshot.get(b"d", 11)?, None);
    assert_eq!(snapshot.get(b"d", 14)?, Some(b"back".to_vec()));
    assert_eq!(snapshot.get(b"e", 14)?, Some(b"e".to_vec()));
    let mut expected = vec![
        (b"d".to_vec(), b"back".to_vec()),
        (b"e".to_vec(), b"e".to_vec()),
        (b"f".to_vec(), b"f".to_vec()),
    ];
    assert_eq!(rows(false)?, expected);
    expected.reverse();
    assert_eq!(rows(true)?, expected);
    drop(snapshot);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_damaged_selected_tables_before_serving_an_older_value() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, initial) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let points = SkipListMemtable::new();
    points.put_with_seq(b"k".to_vec(), b"old".to_vec(), 1, None)?;
    install(&mut journal, &points, 2, &memory, 10)?;
    let deletes = SkipListMemtable::new();
    deletes.delete_range_with_seq(b"a", b"z", 3)?;
    let name = install(&mut journal, &deletes, 4, &memory, 12)?;
    drop(journal);
    let recovered = local::recover_memtables(fs.as_ref(), initial.root.database, &memory)?;
    let catalog = Catalog::read(fs.as_ref(), &recovered.root)?;
    let path = directory.path().join(name);
    let mut bytes = std::fs::read(&path)?;
    bytes[16] ^= 1;
    std::fs::write(path, bytes)?;

    // Act
    let result = ReadSnapshot::from_selected_local(fs, &recovered, &catalog, 0, 100, &memory);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_a_stale_catalog_when_a_new_family_cut_is_selected() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, initial) =
        local::open(fs.clone(), [1; 16], &memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let rows = SkipListMemtable::new();
    rows.put_with_seq(b"k".to_vec(), b"selected".to_vec(), 1, None)?;
    install(&mut journal, &rows, 2, &memory, 10)?;
    let prior = local::read(fs.as_ref(), initial.root.database)?;
    let stale = Catalog::read(fs.as_ref(), &prior)?;
    let deletes = SkipListMemtable::new();
    deletes.delete_range_with_seq(b"a", b"z", 3)?;
    let factory = TableFactory::new(&journal, 0, 4096, CompressionPolicy::None)?;
    let output = factory.flush(&deletes, 4, &memory)?;
    journal.prepare_flush([12; 16], output)?;
    let pending = local::recover_memtables(fs.as_ref(), initial.root.database, &memory)?;
    let preparing = Catalog::read(fs.as_ref(), &pending.root)?;
    journal.commit_intent([12; 16], [13; 16])?;
    drop(journal);
    let current = local::recover_memtables(fs.as_ref(), initial.root.database, &memory)?;

    // Act
    let snapshot =
        ReadSnapshot::from_selected_local(fs.clone(), &pending, &preparing, 0, 0, &memory)?;
    let foreign = ReadSnapshot::from_selected_local(fs, &current, &stale, 0, 0, &memory);

    // Assert
    assert_eq!(snapshot.selected_through(), 2);
    assert_eq!(snapshot.get(b"k", u64::MAX)?, Some(b"selected".to_vec()));
    assert_eq!(snapshot.pinned_sst_names().len(), 1);
    assert!(matches!(foreign, Err(MidgeError::Corruption(_))));
    drop(snapshot);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_keep_the_verified_handle_when_selected_tails_exceed_the_read_pool() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(directory.path()).map_err(FsError::into_midge)?);
    let source = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, initial) =
        local::open(fs.clone(), [1; 16], &source, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let mut names = Vec::new();
    for key in 1..=10_u8 {
        let rows = SkipListMemtable::new();
        rows.put_with_seq(vec![key], vec![key; 40 * 1024], u64::from(key), None)?;
        names.push(install(
            &mut journal,
            &rows,
            u64::from(key),
            &source,
            key * 2,
        )?);
    }
    drop(journal);
    let recovered = local::recover_memtables(fs.as_ref(), initial.root.database, &source)?;
    let catalog = Catalog::read(fs.as_ref(), &recovered.root)?;
    let reads = ResourceBudget::new(256 * 1024);
    assert!(
        catalog
            .tables()
            .map(|(_, table)| table.length())
            .sum::<u64>()
            > reads.limit() as u64
    );

    // Act
    let snapshot = Arc::new(ReadSnapshot::from_selected_local(
        fs, &recovered, &catalog, 0, 100, &reads,
    )?);
    for name in names {
        let path = directory.path().join(name);
        std::fs::rename(&path, path.with_extension("retired"))?;
    }
    for key in (1..=10_u8).chain((1..=10).rev()) {
        assert_eq!(snapshot.get(&[key], 10)?, Some(vec![key; 40 * 1024]));
    }
    let keys = snapshot
        .state_scan(Some(vec![3]), Some(vec![9]), true, 10)
        .map(|row| row.map(|(key, _)| key[0]))
        .collect::<MidgeResult<Vec<_>>>()?;

    // Assert
    assert_eq!(keys, [8, 7, 6, 5, 4, 3]);
    assert_eq!(snapshot.selected_through(), 10);
    drop(snapshot);
    assert_eq!(reads.used(), 0);
    Ok(())
}
