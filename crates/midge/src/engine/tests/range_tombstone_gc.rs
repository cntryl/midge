use super::*;
#[test]
fn should_reclaim_covered_history_after_snapshot_release() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let cf = engine.get_column_family("default").expect("default CF");
    put_and_flush(&engine, &cf, b"h", b"old")?;
    engine.compact_all()?;
    put_and_flush(&engine, &cf, b"z", b"outside")?;
    engine.compact_all()?;
    let disjoint_sst = find_sst_containing(&engine, b"z")?;
    assert!(
        manifest_file(&engine, &disjoint_sst)
            .expect("disjoint SST is published")
            .key_bounds_complete
    );
    let old_snapshot = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(old_snapshot.get(b"h")?.as_deref(), Some(b"old".as_slice()));

    // Act: compact the range delete while the old snapshot is still active.
    let mut delete = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    delete.delete_range(b"b".to_vec(), b"m".to_vec())?;
    delete.commit(WriteOptions::buffered())?;
    engine.flush_cf(&cf)?;
    engine.compact_all()?;

    // Assert the old and new snapshots observe their respective states, while
    // physical output retains the history required by SST-6.
    assert_eq!(old_snapshot.get(b"h")?.as_deref(), Some(b"old".as_slice()));
    let deleted_snapshot = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(deleted_snapshot.get(b"h")?, None);
    drop(deleted_snapshot);
    assert!(manifest_file(&engine, &disjoint_sst).is_some());
    let retained = inspect_published_ssts(&engine)?;
    assert!(retained
        .range_markers
        .iter()
        .any(|marker| { marker.start == b"b" && marker.end == b"m" }));
    assert!(retained
        .versions
        .iter()
        .any(|version| { version.key == b"h" && version.value.as_deref() == Some(b"old") }));
    assert!(retained
        .versions
        .iter()
        .any(|version| { version.key == b"z" && version.value.as_deref() == Some(b"outside") }));

    // Release the pre-delete horizon, then create later L0 work in the same
    // span to drive another real bottommost compaction.
    drop(old_snapshot);
    put_and_flush(&engine, &cf, b"h", b"new")?;
    engine.compact_all()?;

    // Assert physical reclamation, the newer value, and unchanged disjoint SST.
    let reclaimed = inspect_published_ssts(&engine)?;
    assert!(!reclaimed
        .range_markers
        .iter()
        .any(|marker| { marker.start == b"b" && marker.end == b"m" }));
    assert!(!reclaimed
        .versions
        .iter()
        .any(|version| version.value.as_deref() == Some(b"old")));
    assert!(reclaimed
        .versions
        .iter()
        .any(|version| { version.key == b"z" && version.value.as_deref() == Some(b"outside") }));
    assert!(manifest_file(&engine, &disjoint_sst).is_some());
    assert_eq!(
        reclaimed
            .versions
            .iter()
            .find(|version| version.key == b"h")
            .map(|version| version.value.as_deref()),
        Some(Some(b"new".as_slice()))
    );
    let latest = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(latest.get(b"h")?.as_deref(), Some(b"new".as_slice()));
    assert_eq!(latest.get(b"z")?.as_deref(), Some(b"outside".as_slice()));
    drop(latest);
    engine.shutdown(Duration::from_secs(5))
}

fn put_and_flush(
    engine: &Engine,
    cf: &ColumnFamilyHandle,
    key: &[u8],
    value: &[u8],
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value.to_vec(), None)?;
    tx.commit(WriteOptions::buffered())?;
    engine.flush_cf(cf)
}

fn find_sst_containing(engine: &Engine, key: &[u8]) -> MidgeResult<String> {
    for file in default_view(engine).files() {
        let reader = open_table(engine, &file.name)?;
        let cursor = reader.raw_version_cursor(None, None)?;
        if cursor
            .collect::<MidgeResult<Vec<_>>>()?
            .iter()
            .any(|version| version.key == key)
        {
            return Ok(file.name.clone());
        }
    }
    Err(MidgeError::Internal(format!(
        "no published SST contains key {:?}",
        String::from_utf8_lossy(key)
    )))
}

fn manifest_file(
    engine: &Engine,
    name: &str,
) -> Option<cntryl_midge_durability::metadata::FileMeta> {
    default_view(engine)
        .files()
        .find(|file| file.name == name)
        .cloned()
}

#[derive(Default)]
struct PublishedSstState {
    versions: Vec<cntryl_midge_table::sst::traits::RawSstVersion>,
    range_markers: Vec<cntryl_midge_core::types::RangeTombstone>,
}

fn inspect_published_ssts(engine: &Engine) -> MidgeResult<PublishedSstState> {
    let mut state = PublishedSstState::default();
    for file in default_view(engine).files() {
        let reader = open_table(engine, &file.name)?;
        reader.visit_ranges(false, |range| {
            state.range_markers.push(range.clone());
            Ok(true)
        })?;
        state.versions.extend(
            reader
                .raw_version_cursor(None, None)?
                .collect::<MidgeResult<Vec<_>>>()?,
        );
    }
    Ok(state)
}

fn open_table<'a>(
    engine: &'a Engine,
    name: &str,
) -> MidgeResult<cntryl_midge_table::sst::v12::Reader<'a>> {
    let memory = cntryl_midge_core::common::resource_budget::ResourceBudget::new(4 * 1024 * 1024);
    let table = selected_table_id(name, 0).verify(engine.root.as_ref(), memory.clone().into())?;
    table.open_local(engine.root.as_ref(), memory.into())
}
