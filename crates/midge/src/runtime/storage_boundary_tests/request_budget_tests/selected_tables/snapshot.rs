use super::{
    control, frozen_rows, remote_flush, stage_table, Arc, CloudStorage, Dialect, Duration,
    EntryType, Fixture, Fs, MidgeError, OperationDeadline, Point, RealFs, SegmentWriter,
    SkipListMemtable, TableId, Transaction, TxnBatchRecord, WalOpKind, ID,
};
use crate::runtime::{memory::EngineMemory, read_snapshot::CloudSnapshot, ReadSnapshot};
use cntryl_midge_core::common::MidgeResult;

#[test]
fn should_pin_one_cloud_generation_when_the_snapshot_outlives_its_writer() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, mut genesis) = control(cloud.clone());
    let store = store.with_catalog_budget(&memory.foreground);
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    genesis.sequence_limit = 512;
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let id = TableId { family: 0, ..ID };
    let source = SkipListMemtable::new();
    let rows = (0..256_u32).map(|n| {
        let key = n.to_be_bytes().to_vec();
        let value = vec![1; 1024];
        let sequence = u64::from(n) + 1;
        let expiration = (n == 1).then_some(50);
        source
            .put_with_seq(key.clone(), value.clone(), sequence, expiration)
            .unwrap();
        Point {
            key,
            value: Some(value),
            op_type: EntryType::Put,
            sequence,
            expiration,
        }
    });
    let local = stage_table(&fixture, id, rows);
    let output = id
        .verify_flush(local.as_ref(), &source, 257, &memory.flush)?
        .bind_remote(local.clone(), cloud, &deadline, &memory.flush)?;
    writer.prepare_flush([6; 16], output, &deadline)?;
    writer.commit_intent([6; 16], [7; 16], &deadline)?;
    let selected = writer.read_selection()?;
    let recovered = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    writer.release(&deadline)?;
    std::fs::write(
        fixture.directory.path().join(id.name()),
        b"untrusted local copy",
    )?;
    fixture.state.lock().unwrap().requests.clear();

    // Act
    let snapshot = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                ReadSnapshot::try_from(CloudSnapshot {
                    fs: local,
                    selected: &selected,
                    recovered: &recovered,
                    family: 0,
                    read_time_millis: 50,
                    memory: &memory,
                    deadline: &deadline,
                })
            })
            .join()
            .unwrap()
    })?;
    drop(selected);
    let through = snapshot.selected_through();
    let first = snapshot.get(&0_u32.to_be_bytes(), through)?;
    let expired = snapshot.get(&1_u32.to_be_bytes(), through)?;
    let path = fixture.dialect.path(&id.remote_key());
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .get_mut(&path)
        .unwrap()
        .1 += 1;
    let changed = snapshot.get(&100_u32.to_be_bytes(), through);

    // Assert
    assert_eq!(through, 257);
    assert_eq!(first, Some(vec![1; 1024]));
    assert_eq!(expired, None);
    assert!(changed.is_err());
    assert!(memory.snapshot().read_bytes > 0);
    drop(snapshot);
    assert_eq!(memory.snapshot().read_bytes, 0);
    let requests = &fixture.state.lock().unwrap().requests;
    assert_eq!(
        requests
            .iter()
            .filter(|(method, _)| method == "HEAD")
            .count(),
        1
    );
    assert!(requests
        .iter()
        .any(|(method, key)| method == "GET" && key == &path));
    Ok(())
}

#[test]
fn should_merge_the_cloud_wal_only_when_replay_and_table_selection_match() -> MidgeResult<()> {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let memory = EngineMemory::new(&crate::OpenOptions::local(fixture.directory.path()).build()?);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = control(cloud.clone());
    let store = store.with_catalog_budget(&memory.foreground);
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let mut writer = store.initialize([3; 16], genesis, &deadline)?;
    let source = frozen_rows();
    let table = remote_flush(&fixture, cloud, &deadline, &source, 3);
    writer.prepare_flush([6; 16], table, &deadline)?;
    writer.commit_intent([6; 16], [7; 16], &deadline)?;
    let before = writer.read_selection()?;
    let mut segment = SegmentWriter::start(Vec::new(), before.root(), 1, None)?;
    segment.append(
        Transaction {
            id: 4,
            family: 0,
            begin: 4,
            commit: 6,
        },
        [Ok([TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: b"w".as_slice().into(),
            value: Some(b"later".as_slice().into()),
            seq: 5,
            expiration: None,
            range_end: None,
        }])],
    )?;
    let (bytes, prefix, _) = segment.seal()?;
    let staged = writer
        .upload_plan()?
        .stage(&bytes, prefix, None, &deadline)?;
    writer.publish_wal([8; 16], &staged, &deadline)?;
    let after = writer.read_selection()?;
    let recovered = store.recover_memtables(None, &deadline, memory.recovery_memtables())?;
    let fs: Arc<dyn Fs> = Arc::new(RealFs::new(fixture.directory.path()).unwrap());
    let open = |selected| {
        ReadSnapshot::try_from(CloudSnapshot {
            fs: fs.clone(),
            selected,
            recovered: &recovered,
            family: 0,
            read_time_millis: 0,
            deadline: &deadline,
            memory: &memory,
        })
    };
    fixture.state.lock().unwrap().requests.clear();

    // Act
    let stale = open(&before);
    let pool = &memory.foreground;
    let pressure = pool.reserve(pool.limit() - pool.used(), "snapshot admission pressure")?;
    let refused = open(&after);
    drop(pressure);
    let before_pin = fixture.state.lock().unwrap().requests.len();
    let snapshot = open(&after)?;

    // Assert
    assert!(matches!(stale, Err(MidgeError::WriteConflict(_))));
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(before_pin, 0);
    assert_eq!(before.writer_epoch(), after.writer_epoch());
    assert_eq!(snapshot.selected_through(), 6);
    assert_eq!(snapshot.get(b"w", 3)?, None);
    assert_eq!(
        snapshot.range_scan(b"k", b"z", 6)?,
        [
            (b"k".to_vec(), b"v".to_vec()),
            (b"w".to_vec(), b"later".to_vec()),
        ]
    );
    Ok(())
}
