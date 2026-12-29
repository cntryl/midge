use super::{CloudStorage, Dialect, Fixture, OperationDeadline};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_core::common::{resource_budget::ResourceBudget, MidgeError};
use cntryl_midge_core::io::{Fs, RealFs};
use cntryl_midge_core::types::{EntryType, KeyState};
use cntryl_midge_durability::selection::table::TableId;
use cntryl_midge_durability::selection::{
    remote::ControlStore,
    table::FrozenFlush,
    wal::{SegmentWriter, Transaction},
    Genesis,
};
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, WalOpKind};
use cntryl_midge_table::{
    memtable::SkipListMemtable,
    sst::v6::{Builder, Point},
};
use std::sync::Arc;
use std::time::Duration;

mod compute;
mod live;
mod reconcile;
mod snapshot;
mod split;

const ID: TableId = TableId {
    database: [9; 16],
    family: 4,
    table: [7; 16],
};

fn candidate(fixture: &Fixture) -> Arc<dyn Fs> {
    let rows = (0..256_u32).map(|n| Point {
        key: n.to_be_bytes().to_vec(),
        value: Some(vec![1; 1024]),
        op_type: EntryType::Put,
        sequence: 1,
        expiration: None,
    });
    stage_table(fixture, ID, rows)
}

fn stage_table(fixture: &Fixture, id: TableId, rows: impl Iterator<Item = Point>) -> Arc<dyn Fs> {
    let mut bytes = Vec::new();
    Builder {
        table: id.table,
        family: id.family,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    }
    .write(&mut bytes, rows, &[])
    .unwrap();
    let path = fixture.dialect.path(&id.remote_key());
    std::fs::write(fixture.directory.path().join(id.name()), &bytes).unwrap();
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .insert(path, (bytes, 1));
    Arc::new(RealFs::new(fixture.directory.path()).unwrap())
}

fn control(cloud: Arc<CloudStorage>) -> (ControlStore, Genesis) {
    control_with_clock(
        cloud,
        cntryl_midge_core::simulation::clock::SimulatedClock::new(),
    )
}

fn control_with_clock(
    cloud: Arc<CloudStorage>,
    clock: cntryl_midge_core::simulation::clock::SimulatedClock,
) -> (ControlStore, Genesis) {
    let store = ControlStore::new(
        cloud,
        ID.database,
        Arc::new(clock),
        Duration::from_secs(60),
        Duration::from_secs(1),
    )
    .unwrap();
    (store, genesis())
}

fn genesis() -> Genesis {
    Genesis {
        database: ID.database,
        owner: [1; 16],
        epoch: 1,
        publication: [2; 16],
        sequence_limit: 16,
        segment_limit: 8,
    }
}

#[test]
fn should_rebind_selected_v6_tables_when_restoring_to_a_new_cloud_namespace() {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let backup = Fixture::new(Dialect::GcsXml);
    let restored = Fixture::new(Dialect::GcsXml);
    let cloud = |fixture: &Fixture| Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (source, genesis) = control(cloud(&fixture));
    let (archive, _) = control(cloud(&backup));
    let (target, _) = control(cloud(&restored));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let memory = ResourceBudget::new(4 * 1024 * 1024);
    let mut writer = source.initialize([3; 16], genesis, &deadline).unwrap();
    let source_rows = frozen_rows();
    let table = remote_flush(&fixture, cloud(&fixture), &deadline, &source_rows, 3);
    let key = table.id().remote_key();
    let path = fixture.dialect.path(&key);
    writer.prepare_flush([6; 16], table, &deadline).unwrap();
    writer.commit_intent([6; 16], [7; 16], &deadline).unwrap();
    source
        .backup(&archive, [8; 16], &memory, &deadline)
        .unwrap();
    fixture.state.lock().unwrap().objects.remove(&path);

    // Act
    archive
        .restore(&target, [9; 16], &memory, &deadline)
        .unwrap();
    let next = target.acquire([10; 16], &deadline).unwrap();
    let (_, table) = next.catalog().tables().next().unwrap();
    let cache = Arc::new(RealFs::new(restored.directory.path()).unwrap());
    let view = table
        .remote_view(cache, cloud(&restored), &deadline)
        .unwrap();
    let reader = view.reader(memory.clone().into()).unwrap();
    let state = reader.get(b"k", 3, 0).unwrap();

    // Assert
    assert!(matches!(state, KeyState::Value(v, 2, ..) if v.as_ref() == b"v"));
    assert!(archive.acquire([11; 16], &deadline).is_err());
    assert_eq!(restored.object(&key).0, backup.object(&key).0);
    drop(reader);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_keep_the_private_suffix_when_a_cloud_flush_omits_a_locally_durable_row() {
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;

    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = control(cloud.clone());
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let mut writer = store.initialize([3; 16], genesis, &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [4; 16]).unwrap();
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: 4,
    };
    let row = |seq, key: &'static [u8]| TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: bytes::Bytes::from_static(key),
        value: Some(bytes::Bytes::from_static(b"v")),
        seq,
        expiration: None,
        range_end: None,
    };
    cache
        .append(txn, [Ok([row(2, b"k"), row(3, b"missing")])])
        .unwrap();
    cache.sync_group([5; 16]).unwrap();
    let before = store.read(&deadline).unwrap();
    let source = frozen_rows();
    let flush = remote_flush(&fixture, cloud, &deadline, &source, 8);

    // Act
    let result = writer.prepare_flush([6; 16], flush, &deadline);
    cache
        .append(
            Transaction {
                id: 2,
                family: 0,
                begin: 5,
                commit: 7,
            },
            [Ok([row(6, b"retry")])],
        )
        .unwrap();
    cache.sync_group([7; 16]).unwrap();
    drop(cache);
    device.power_loss_with(|d| d.options - 1);
    let memory = ResourceBudget::new(1024 * 1024);
    let recovered = store
        .recover_memtables(Some(&device.fs()), &deadline, &memory)
        .unwrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(before, recovered.root);
    assert_eq!(recovered.through, 7);
    assert_eq!(
        recovered.memtables[&0].get_at_seq(b"missing", 4).unwrap(),
        Some(b"v".to_vec())
    );
}

#[test]
fn should_wait_for_the_private_wal_upload_before_preparing_a_matching_cloud_flush() {
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;

    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = control(cloud.clone());
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([3; 16], genesis, &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [4; 16]).unwrap();
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: 3,
    };
    let row = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: bytes::Bytes::from_static(b"k"),
        value: Some(bytes::Bytes::from_static(b"v")),
        seq: 2,
        expiration: None,
        range_end: None,
    };
    cache.append(txn, [Ok([row])]).unwrap();
    cache.rotate([5; 16]).unwrap();
    let worker = cache.into_writer(memory.clone()).unwrap();
    let source = frozen_rows();
    let flush = remote_flush(&fixture, cloud.clone(), &deadline, &source, 3);
    let before = store.read(&deadline).unwrap();

    // Act
    let attempt = writer.prepare_flush([6; 16], flush, &deadline);
    let after = store.read(&deadline).unwrap();
    let drain = writer.drain_cache(&memory, &deadline);

    // Assert
    assert!(
        matches!(attempt, Err(MidgeError::Busy(_))),
        "flush {attempt:?}, subsequent drain {:?}",
        drain.as_ref().err()
    );
    assert_eq!(after, before);
    assert_eq!(drain.unwrap().tip.unwrap().last_sequence, 3);
    let retry = remote_flush(&fixture, cloud, &deadline, &source, 3);
    writer.prepare_flush([7; 16], retry, &deadline).unwrap();
    writer.commit_intent([7; 16], [8; 16], &deadline).unwrap();
    let selected = store
        .replay(&deadline, |_, _| panic!("covered row replayed"))
        .unwrap();
    assert_eq!(selected.publication, [8; 16]);
    assert_eq!(writer.catalog().tables().count(), 1);
    drop(worker);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_admit_new_private_rows_only_above_the_prepared_cloud_flush_cut() {
    use cntryl_midge_core::simulation::crash_fs::CrashDevice;

    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let (store, genesis) = control(cloud.clone());
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let mut writer = store.initialize([3; 16], genesis, &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [4; 16]).unwrap();
    let source = frozen_rows();
    let flush = remote_flush(&fixture, cloud, &deadline, &source, 3);
    writer.prepare_flush([5; 16], flush, &deadline).unwrap();
    let row = |seq| TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Put,
        key: bytes::Bytes::from_static(b"later"),
        value: Some(bytes::Bytes::from_static(b"v")),
        seq,
        expiration: None,
        range_end: None,
    };
    let txn = |begin| Transaction {
        id: begin,
        family: 0,
        begin,
        commit: begin + 2,
    };

    // Act
    let stale = cache.append(txn(1), [Ok([row(2)])]);
    cache.append(txn(4), [Ok([row(5)])]).unwrap();
    cache.sync_group([6; 16]).unwrap();
    writer.commit_intent([5; 16], [7; 16], &deadline).unwrap();
    drop(cache);
    device.power_loss_with(|d| d.options - 1);
    let recovered = store
        .recover_memtables(
            Some(&device.fs()),
            &deadline,
            &ResourceBudget::new(1024 * 1024),
        )
        .unwrap();

    // Assert
    assert!(stale.is_err());
    assert_eq!(recovered.through, 6);
    assert_eq!(
        recovered.memtables[&0].get_at_seq(b"later", 6).unwrap(),
        Some(b"v".to_vec())
    );
}

#[test]
fn should_reject_a_late_segment_when_a_family_flush_crosses_its_first_transaction() {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let (store, genesis) = control(cloud.clone());
    let mut writer = store.initialize([3; 16], genesis, &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let txn = Transaction {
        id: 3,
        family: 0,
        begin: 3,
        commit: 5,
    };
    let row = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Insert,
        key: bytes::Bytes::from_static(b"new"),
        value: Some(bytes::Bytes::from_static(b"data")),
        seq: 4,
        expiration: None,
        range_end: None,
    };
    segment.append(txn, [Ok([row])]).unwrap();
    let (bytes, prefix, _) = segment.seal().unwrap();
    let staged = writer
        .upload_plan()
        .unwrap()
        .stage(&bytes, prefix, None, &deadline)
        .unwrap();
    let source_rows = frozen_rows();
    let table = remote_flush(&fixture, cloud, &deadline, &source_rows, 4);
    writer.prepare_flush([6; 16], table, &deadline).unwrap();

    // Act
    let pending = writer.publish_wal([7; 16], &staged, &deadline);
    writer.commit_intent([6; 16], [8; 16], &deadline).unwrap();
    let installed = writer.publish_wal([9; 16], &staged, &deadline);

    // Assert
    assert!(
        pending.is_err(),
        "accepted a transaction spanning a frozen cut"
    );
    assert!(installed.is_err());
    let selected = store.read(&deadline).unwrap();
    assert_eq!(selected.publication, [8; 16]);
    assert_eq!(selected.wal, None);
}

#[test]
fn should_read_the_compacted_cloud_table_when_the_wal_has_retired() {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(15));
    let (store, genesis) = control(cloud.clone());
    let mut writer = store.initialize([3; 16], genesis, &deadline).unwrap();
    let root = store.read(&deadline).unwrap();
    let mut segment = SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let txn = Transaction {
        id: 1,
        family: 0,
        begin: 1,
        commit: 3,
    };
    let row = TxnBatchRecord {
        cf_id: 0,
        op: WalOpKind::Insert,
        key: bytes::Bytes::from_static(b"k"),
        value: Some(bytes::Bytes::from_static(b"v")),
        seq: 2,
        expiration: None,
        range_end: None,
    };
    segment.append(txn, [Ok([row])]).unwrap();
    let (bytes, prefix, _) = segment.seal().unwrap();
    let staged = writer
        .upload_plan()
        .unwrap()
        .stage(&bytes, prefix, None, &deadline)
        .unwrap();
    writer.publish_wal([4; 16], &staged, &deadline).unwrap();
    let source_rows = frozen_rows();
    let output = remote_flush(&fixture, cloud.clone(), &deadline, &source_rows, 3);
    let split = remote_flush(&fixture, cloud.clone(), &deadline, &source_rows, 2);

    // Act
    assert!(writer.prepare_flush([6; 16], split, &deadline).is_err());
    writer.prepare_flush([7; 16], output, &deadline).unwrap();
    assert_eq!(writer.retire_covered([8; 16], &deadline).unwrap(), 0);
    writer.commit_intent([7; 16], [9; 16], &deadline).unwrap();
    let (id, local) = remote_candidate(&fixture, 10);
    let memory = ResourceBudget::new(1024 * 1024);
    let next = id
        .verify(local.as_ref(), memory.clone().into())
        .unwrap()
        .bind_remote(local, cloud.clone(), &deadline, &memory.into())
        .unwrap();
    writer
        .prepare_compaction([11; 16], vec![[5; 16]], 1, vec![next], &deadline)
        .unwrap();
    writer.commit_intent([11; 16], [12; 16], &deadline).unwrap();
    let retired = writer.retire_covered([13; 16], &deadline).unwrap();
    writer.release(&deadline).unwrap();
    let selected = store
        .replay(&deadline, |_, _| panic!("covered WAL replay"))
        .unwrap();
    let next = store.acquire([14; 16], &deadline).unwrap();

    // Assert
    assert_eq!(retired, 1);
    assert_eq!(selected.anchor, prefix.digest);
    assert!(selected.wal.is_none());
    assert!(next.catalog().retired([5; 16]));
    assert!(!next.catalog().pending([11; 16]));
    let tables = next.catalog().tables().collect::<Vec<_>>();
    assert_eq!(tables.len(), 1);
    let (level, table) = tables[0];
    assert_eq!(level, 1);
    assert_eq!(table.id().table, [10; 16]);
    let local = Arc::new(RealFs::new(fixture.directory.path()).unwrap());
    let view = table.remote_view(local, cloud, &deadline).unwrap();
    let reader = view
        .reader(ResourceBudget::new(1024 * 1024).into())
        .unwrap();
    assert!(
        matches!(reader.get(b"k", 3, 0).unwrap(), KeyState::Value(v, 2, ..) if v.as_ref() == b"v")
    );
}

fn frozen_rows() -> SkipListMemtable {
    let source = SkipListMemtable::new();
    source
        .put_with_seq(b"k".to_vec(), b"v".to_vec(), 2, None)
        .unwrap();
    source
}

fn remote_flush<'a>(
    fixture: &Fixture,
    cloud: Arc<CloudStorage>,
    deadline: &OperationDeadline,
    source: &'a SkipListMemtable,
    through: u64,
) -> FrozenFlush<'a> {
    let (id, local) = remote_candidate(fixture, 5);
    let memory = ResourceBudget::new(1024 * 1024);
    id.verify_flush(local.as_ref(), source, through, &memory)
        .unwrap()
        .bind_remote(local, cloud, deadline, &memory)
        .unwrap()
}

fn remote_candidate(fixture: &Fixture, id: u8) -> (TableId, Arc<dyn Fs>) {
    let table = TableId {
        database: ID.database,
        family: 0,
        table: [id; 16],
    };
    let row = Point {
        key: b"k".to_vec(),
        value: Some(b"v".to_vec()),
        op_type: EntryType::Put,
        sequence: 2,
        expiration: None,
    };
    (table, stage_table(fixture, table, std::iter::once(row)))
}

#[test]
fn should_reopen_a_verified_remote_generation_with_only_a_head_before_any_lookup() {
    // Arrange
    let dialect = Dialect::GcsXml;
    // Act
    let startup = check_reopen(dialect, None, None);
    // Assert
    assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
}

#[test]
fn should_reject_a_changed_version_even_when_size_and_etag_are_unchanged() {
    // Arrange
    for (dialect, first, second) in [
        (Dialect::S3, "v1/abc+=", "v2/abc+="),
        (
            Dialect::Azure,
            "2026-06-01T17:01:05.0000000Z",
            "2026-06-01T17:01:06.0000000Z",
        ),
    ] {
        // Act
        let startup = check_reopen(dialect, Some(first), Some(second));
        // Assert
        assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
    }
}

#[test]
fn should_reject_a_missing_version_on_a_range_after_successful_selection() {
    // Arrange
    for (dialect, first) in [
        (Dialect::S3, "version-1"),
        (Dialect::Azure, "2026-06-01T17:01:05.0000000Z"),
    ] {
        // Act
        let startup = check_reopen(dialect, Some(first), None);
        // Assert
        assert_eq!(startup, [("HEAD".into(), dialect.path(&ID.remote_key()))]);
    }
}

fn check_reopen(
    dialect: Dialect,
    initial: Option<&'static str>,
    replacement: Option<&'static str>,
) -> Vec<(String, String)> {
    // Arrange
    let fixture = Fixture::new(dialect);
    fixture.state.lock().unwrap().version_id = initial;
    let fs = candidate(&fixture);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
    let memory = ResourceBudget::new(1024 * 1024);
    let local = ID.verify(fs.as_ref(), memory.clone().into()).unwrap();
    let selected = local
        .bind_remote(fs.clone(), cloud.clone(), &deadline, &memory.clone().into())
        .unwrap();
    let selected = ID.decode(&selected.encode().unwrap()).unwrap();
    fixture.state.lock().unwrap().requests.clear();

    // Act
    let pinned = selected
        .remote_view(fs.clone(), cloud.clone(), &deadline)
        .unwrap();
    let startup = std::mem::take(&mut fixture.state.lock().unwrap().requests);
    let reader = pinned.reader(memory.clone().into()).unwrap();
    let first = reader.get(&0_u32.to_be_bytes(), 1, 0).unwrap();
    let path = fixture.dialect.path(&ID.remote_key());
    {
        let mut state = fixture.state.lock().unwrap();
        if initial.is_some() {
            state.version_id = replacement;
        } else {
            state.objects.get_mut(&path).unwrap().1 += 1;
        }
    }

    // Assert
    assert!(matches!(first, KeyState::Value(_, 1, ..)));
    assert!(reader.get(&100_u32.to_be_bytes(), 1, 0).is_err());
    assert!(selected.remote_view(fs, cloud, &deadline).is_err());
    startup
}

#[test]
fn should_reject_opaque_etags_without_immutable_generation_evidence() {
    for (dialect, version) in [
        (Dialect::S3, None),
        (Dialect::S3, Some("null")),
        (Dialect::Azure, None),
    ] {
        // Arrange
        let fixture = Fixture::new(dialect);
        fixture.state.lock().unwrap().version_id = version;
        let fs = candidate(&fixture);
        let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
        let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
        let memory = ResourceBudget::new(1024 * 1024);
        let local = ID.verify(fs.as_ref(), memory.clone().into()).unwrap();

        // Act
        let result = local.bind_remote(fs, cloud, &deadline, &memory.into());

        // Assert
        assert!(result.is_err());
        assert_eq!(fixture.state.lock().unwrap().requests.len(), 1);
    }
}

#[test]
fn should_size_upload_readback_ranges_to_available_memory_when_binding_v6_tables() {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let local = candidate(&fixture);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
    let proof = ID
        .verify(local.as_ref(), ResourceBudget::new(1024 * 1024).into())
        .unwrap();
    let key = ID.remote_key();
    let size = fixture.object(&key).0.len();
    let path = fixture.dialect.path(&key);
    let fallback = 64 * 1024;
    assert!(size > fallback);

    for (limit, expected) in [(size, 1), (fallback, size.div_ceil(fallback))] {
        let budget = ResourceBudget::new(limit);
        fixture.state.lock().unwrap().requests.clear();

        // Act
        let selected = proof
            .clone()
            .bind_remote(
                local.clone(),
                cloud.clone(),
                &deadline,
                &budget.clone().into(),
            )
            .unwrap();

        // Assert
        let requests = &fixture.state.lock().unwrap().requests;
        let ranges = requests
            .iter()
            .filter(|(method, object)| method == "GET" && *object == path)
            .count();
        assert_eq!(ranges, expected);
        assert!(selected.same_content(&proof));
        assert_eq!(budget.used(), 0);
    }
}

#[test]
fn should_coalesce_remote_ranges_when_scanning_adjacent_v6_pages_in_both_directions() {
    // Arrange
    let fixture = Fixture::new(Dialect::GcsXml);
    let local = candidate(&fixture);
    let cloud = Arc::new(CloudStorage::new(fixture.backend(), "db".into()));
    let deadline = OperationDeadline::from_budget(Duration::from_secs(10));
    let budget = ResourceBudget::new(2 * 1024 * 1024);
    let memory = budget.clone().into();
    let selected = ID
        .verify(local.as_ref(), budget.clone().into())
        .unwrap()
        .bind_remote(local.clone(), cloud.clone(), &deadline, &memory)
        .unwrap();
    let view = selected.remote_view(local, cloud, &deadline).unwrap();
    let reader = view.reader(memory).unwrap().without_cache();
    let path = fixture.dialect.path(&ID.remote_key());
    let opened = budget.used();

    for reverse in [false, true] {
        fixture.state.lock().unwrap().requests.clear();

        // Act
        let keys = reader
            .state_scan(None, None, reverse, 1, 0)
            .unwrap()
            .map(|row| {
                let (key, state) = row.unwrap();
                assert!(
                    matches!(state, KeyState::Value(value, 1, ..) if value.as_ref() == [1; 1024])
                );
                u32::from_be_bytes(key.as_ref().try_into().unwrap())
            })
            .collect::<Vec<_>>();

        // Assert
        let mut expected = (0..256_u32).collect::<Vec<_>>();
        if reverse {
            expected.reverse();
        }
        assert_eq!(keys, expected);
        let requests = &fixture.state.lock().unwrap().requests;
        let ranges = requests
            .iter()
            .filter(|(method, object)| method == "GET" && *object == path)
            .count();
        assert!((1..=4).contains(&ranges), "{ranges} data range reads");
        assert_eq!(budget.used(), opened);
    }
}
