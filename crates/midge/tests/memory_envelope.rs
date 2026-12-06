use cntryl_midge::{
    ColumnFamilyHandle, Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions,
    SharedMemoryBudget, TransactionMode, WriteOptions,
};

fn overwrite(engine: &Engine, family: &ColumnFamilyHandle, byte: u8) -> MidgeResult<()> {
    let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    transaction.put(b"key".to_vec(), vec![byte; 64 * 1024], None)?;
    transaction.commit(WriteOptions::buffered())
}

#[test]
fn should_reclaim_overwrites_after_the_last_in_memory_snapshot_drops() {
    // Arrange
    let engine = Engine::open(
        OpenOptions::in_memory()
            .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
            .with_memtable_size_limit(512 * 1024)
            .with_memtable_flush_threshold(512 * 1024)
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.create_column_family("versions").unwrap();
    for byte in 0..64 {
        overwrite(&engine, &family, byte).unwrap();
    }
    let snapshot = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();

    // Act
    let pressure = (64..128).find_map(|byte| overwrite(&engine, &family, byte).err());
    let old_value = snapshot.get(b"key").unwrap().unwrap();
    drop(snapshot);
    for byte in 128..192 {
        overwrite(&engine, &family, byte).unwrap();
    }

    // Assert
    assert!(matches!(pressure, Some(MidgeError::WriteStall(_))));
    assert_eq!(old_value.as_ref(), vec![63; 64 * 1024]);
    let current = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        current.get(b"key").unwrap().unwrap().as_ref(),
        vec![191; 64 * 1024]
    );
}

fn verify_pinned_flush_admission(options: cntryl_midge::OpenOptionsBuilder, policy: WriteOptions) {
    // Arrange
    let engine = Engine::open(
        options
            .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
            .with_memtable_size_limit(512 * 1024)
            .with_memtable_flush_threshold(512 * 1024)
            .background_compaction(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.get_column_family("default").unwrap();
    let write = |byte| {
        let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        transaction.put(b"key".to_vec(), vec![byte; 300 * 1024], None)?;
        transaction.commit(policy)
    };

    // Act
    let mut snapshots = Vec::new();
    for byte in 1..=4 {
        write(byte).unwrap();
        snapshots.push(
            engine
                .begin_tx(family.id(), TransactionMode::ReadOnly)
                .unwrap(),
        );
        engine.flush_cf(&family).unwrap();
    }
    let blocked = write(5);
    let retained = engine.metrics().get_runtime_metrics().unwrap();
    let rows = snapshots
        .iter()
        .map(|snapshot| snapshot.get(b"key").unwrap().unwrap())
        .collect::<Vec<_>>();
    drop(snapshots);
    let resumed = write(6);
    let released = engine.metrics().get_runtime_metrics().unwrap();

    // Assert
    assert!(
        matches!(blocked, Err(MidgeError::WriteStall(_))),
        "{blocked:?}"
    );
    assert!(retained.retired_memtable_bytes >= 4 * 300 * 1024);
    let budget = retained.memory_budget.unwrap();
    assert!(budget.memtable_bytes >= retained.retired_memtable_bytes);
    assert!(budget.peak_bytes <= budget.limit_bytes);
    assert_eq!(released.retired_memtable_bytes, 0);
    for (bytes, byte) in rows.iter().zip(1..=4) {
        assert_eq!(bytes.as_ref(), vec![byte; 300 * 1024]);
    }
    resumed.unwrap();
    let current = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    assert_eq!(
        current.get(b"key").unwrap().unwrap().as_ref(),
        vec![6; 300 * 1024]
    );
}

#[test]
fn should_clear_local_flush_pressure_when_retired_generations_are_unpinned() {
    let path = tempfile::tempdir().unwrap();
    verify_pinned_flush_admission(OpenOptions::local(path.path()), WriteOptions::sync());
}

#[test]
fn should_clear_cloud_flush_pressure_when_retired_generations_are_unpinned() {
    // Arrange
    let path = tempfile::tempdir().unwrap();
    let options = OpenOptions::cloud_simulated(path.path(), "bucket", "retired-generations");
    // Act
    // Assert: the fixture checks exact historical rows and resumed admission.
    verify_pinned_flush_admission(options, WriteOptions::cloud_strict());
}

#[test]
fn should_enforce_transaction_caps_when_engines_share_memory() {
    // Arrange
    let shared = SharedMemoryBudget::new(150 * 1024);
    let open = || {
        Engine::open(
            OpenOptions::in_memory()
                .memory_budget(MemoryBudget::Bytes(1024 * 1024))
                .shared_memory_budget(shared.clone())
                .build()
                .unwrap(),
        )
        .unwrap()
    };
    let first = open();
    let second = open();
    let mut first_tx = first.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    let mut second_tx = second.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    first_tx
        .put(b"first".to_vec(), vec![1; 80 * 1024], None)
        .unwrap();

    // Act
    let per_engine = first_tx.put(b"overflow".to_vec(), vec![2; 32 * 1024], None);
    let shared_limit = second_tx.put(b"second".to_vec(), vec![3; 80 * 1024], None);
    let held = shared.used_bytes();
    drop(first_tx);
    let after_drop = shared.used_bytes();
    let resumed = second_tx.put(b"resumed".to_vec(), vec![4; 80 * 1024], None);

    // Assert
    assert!(matches!(per_engine, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(shared_limit, Err(MidgeError::ResourceLimit(_))));
    assert!((80 * 1024..shared.limit_bytes()).contains(&held));
    assert_eq!(after_drop, 0);
    resumed.unwrap();
}

#[test]
fn should_charge_applied_memtables_against_the_shared_budget() {
    // Arrange
    let shared = SharedMemoryBudget::new(208 * 1024);
    let open = || {
        Engine::open(
            OpenOptions::in_memory()
                .memory_budget(MemoryBudget::Bytes(1024 * 1024))
                .shared_memory_budget(shared.clone())
                .build()
                .unwrap(),
        )
        .unwrap()
    };
    let mut first = open();
    let second = open();
    let write = |engine: &Engine, byte| {
        let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        transaction.put(b"key".to_vec(), vec![byte; 80 * 1024], None)?;
        transaction.commit(WriteOptions::buffered())
    };
    write(&first, 1).unwrap();

    // Act
    let admitted = shared.used_bytes();
    let rejected = write(&second, 2);
    first.shutdown(std::time::Duration::from_secs(5)).unwrap();
    drop(first);
    let resumed = write(&second, 3);

    // Assert
    assert!(admitted >= 80 * 1024);
    assert!(matches!(
        rejected,
        Err(MidgeError::ResourceLimit(_) | MidgeError::WriteStall(_))
    ));
    resumed.unwrap();
    let current = second.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    assert_eq!(
        current.get(b"key").unwrap().unwrap().as_ref(),
        vec![3; 80 * 1024]
    );
}

#[test]
fn should_reuse_a_wide_sst_block_during_point_reads() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
            .with_memtable_size_limit(512 * 1024)
            .background_compaction(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.get_column_family("default").unwrap();
    let mut write = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .unwrap();
    let value = vec![9; 768 * 1024];
    write.put(b"wide".to_vec(), value.clone(), None).unwrap();
    write.commit(WriteOptions::buffered()).unwrap();
    engine.flush_cf(&family).unwrap();
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    let blocks_read = || {
        engine
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .sst_data_blocks_read_total
    };

    // Act
    let first = read.get(b"wide").unwrap().unwrap();
    let after_first = blocks_read();
    let second = read.get(b"wide").unwrap().unwrap();
    let after_second = blocks_read();

    // Assert
    assert!(after_first > 0, "the value must be read from an SST");
    assert_eq!(after_first, after_second);
    assert_eq!(first.as_ref(), value);
    assert_eq!(second, first);
}

#[test]
fn should_reject_an_indivisible_spilled_commit_above_the_engine_budget() {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(dir.path())
        .memory_budget(MemoryBudget::Bytes(128 * 1024))
        .build()
        .unwrap();
    let mut engine = Engine::open(options.clone()).unwrap();
    let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
    for byte in 0..160 {
        transaction.put(vec![byte], vec![byte; 1024], None).unwrap();
    }

    // Act
    let result = transaction.commit(WriteOptions::buffered());
    let sequence = engine
        .metrics()
        .get_runtime_metrics()
        .unwrap()
        .current_sequence;
    engine.shutdown(std::time::Duration::from_secs(5)).unwrap();
    drop(engine);
    let reopened = Engine::open(options).unwrap();
    let reader = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();

    // Assert
    assert!(matches!(result, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(
        sequence, 0,
        "admission failed before reserving WAL sequences"
    );
    assert_eq!(reader.get(&[0]).unwrap(), None);
    assert_eq!(reader.get(&[159]).unwrap(), None);
}
