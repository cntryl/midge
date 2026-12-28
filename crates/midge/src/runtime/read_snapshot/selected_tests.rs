use super::{Arc, Fs, MidgeError, MidgeResult, ReadSnapshot, SkipListMemtable};
use cntryl_midge_core::{
    codec::CompressionPolicy,
    common::{resource_budget::ResourceBudget, DEFAULT_STORAGE_IO_TIMEOUT},
    io::{FsError, RealFs},
};
use cntryl_midge_durability::selection::{
    local::{self, Catalog, Journal, TableFactory},
    wal::Transaction,
};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};

#[test]
fn should_keep_pinned_snapshots_stable_when_refreshing_a_worker_selection() -> MidgeResult<()> {
    use crate::runtime::snapshot_cache::SnapshotCache;
    use local::{CatalogEdit, LocalSelection};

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
        let table = factory.flush(&source, through, &memory)?.id();
        let edit = CatalogEdit::PrepareFlush {
            table,
            source,
            through,
        };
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
