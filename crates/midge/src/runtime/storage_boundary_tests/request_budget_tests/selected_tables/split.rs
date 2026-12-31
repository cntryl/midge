use super::*;
use cntryl_midge_core::{common::MidgeResult, simulation::clock::SimulatedClock};
use cntryl_midge_durability::selection::remote::RemoteStores;

pub(super) fn cloud(fixture: &Fixture) -> Arc<CloudStorage> {
    Arc::new(CloudStorage::new(fixture.backend(), "db".into()))
}

pub(super) fn store(
    control: &Fixture,
    wal: &Fixture,
    tables: &Fixture,
) -> MidgeResult<ControlStore> {
    let meta = cloud(control);
    let journal = if std::ptr::eq(control, wal) {
        meta.clone()
    } else {
        cloud(wal)
    };
    ControlStore::with_stores(
        RemoteStores::new(meta, journal, cloud(tables)),
        ID.database,
        Arc::new(SimulatedClock::new()),
        Duration::from_secs(60),
        Duration::from_secs(1),
    )
}

#[test]
fn should_refuse_a_table_present_only_in_the_control_store() -> MidgeResult<()> {
    // Arrange
    let meta = Fixture::new(Dialect::GcsXml);
    let data = Fixture::new(Dialect::GcsXml);
    let source = store(&meta, &meta, &data)?;
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let mut writer = source.initialize([3; 16], genesis(), &deadline)?;
    let rows = frozen_rows();
    let table = remote_flush(&meta, &cloud(&meta), &deadline, &rows, 3);
    let before = source.read(&deadline)?;

    // Act
    let result = writer.prepare_flush([6; 16], table, &deadline);

    // Assert
    assert!(result.is_err(), "accepted an SST outside the table store");
    assert_eq!(source.read(&deadline)?, before);
    assert!(!writer.read_selection()?.has_pending_intents());
    Ok(())
}

#[test]
fn should_reject_a_flush_proof_from_another_store_with_the_same_generation() -> MidgeResult<()> {
    // Arrange
    let meta = Fixture::new(Dialect::GcsXml);
    let data = Fixture::new(Dialect::GcsXml);
    let source = store(&meta, &meta, &data)?;
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let mut writer = source.initialize([3; 16], genesis(), &deadline)?;
    let rows = frozen_rows();
    let table = remote_flush(&meta, &cloud(&meta), &deadline, &rows, 3);
    let id = table.id();
    let different = Point {
        key: b"k".to_vec(),
        value: Some(b"x".to_vec()),
        op_type: EntryType::Put,
        sequence: 2,
        expiration: None,
    };
    stage_table(&data, id, std::iter::once(different));
    let (verified, generation) = meta.object(&id.remote_key());
    let (unverified, other_generation) = data.object(&id.remote_key());
    assert_eq!(
        (verified.len(), generation),
        (unverified.len(), other_generation)
    );
    assert_ne!(verified, unverified);
    let before = source.read(&deadline)?;

    // Act
    let result = writer.prepare_flush([6; 16], table, &deadline);

    // Assert
    assert!(
        result.is_err(),
        "the issuing store alone verified the content"
    );
    assert_eq!(source.read(&deadline)?, before);
    assert!(!writer.read_selection()?.has_pending_intents());
    Ok(())
}

#[test]
fn should_rebind_a_selected_table_to_the_split_restore_destination() -> MidgeResult<()> {
    // Arrange
    let source_meta = Fixture::new(Dialect::GcsXml);
    let source_data = Fixture::new(Dialect::GcsXml);
    let backup = Fixture::new(Dialect::GcsXml);
    let restored_meta = Fixture::new(Dialect::GcsXml);
    let restored_data = Fixture::new(Dialect::GcsXml);
    let source = store(&source_meta, &source_meta, &source_data)?;
    let (archive, _) = control(cloud(&backup));
    let target = store(&restored_meta, &restored_meta, &restored_data)?;
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let mut writer = source.initialize([3; 16], genesis(), &deadline)?;
    let rows = frozen_rows();
    let table = remote_flush(&source_data, &cloud(&source_data), &deadline, &rows, 3);
    let id = table.id();
    let key = id.remote_key();
    writer.prepare_flush([6; 16], table, &deadline)?;
    writer.commit_intent([6; 16], [7; 16], &deadline)?;
    source.backup(&archive, [8; 16], &memory, &deadline)?;
    let path = source_data.dialect.path(&key);
    source_data.state.lock().unwrap().objects.remove(&path);

    // Act
    archive.restore(&target, [9; 16], &memory, &deadline)?;
    let next = target.acquire([10; 16], &deadline)?;
    let local = Arc::new(RealFs::new(restored_meta.directory.path()).unwrap());
    let pin = next.read_selection()?.pin(id, local, &deadline)?;
    let state = pin.reader(memory.clone().into())?.get(b"k", 3, 0)?;

    // Assert
    assert!(matches!(state, KeyState::Value(v, 2, ..) if v.as_ref() == b"v"));
    assert_eq!(restored_data.object(&key).0, backup.object(&key).0);
    assert!(!restored_meta
        .state
        .lock()
        .unwrap()
        .objects
        .contains_key(&path));
    assert_eq!(memory.used(), 0);
    Ok(())
}
