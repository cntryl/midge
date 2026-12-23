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

/// Bytes that no codec can shrink.
fn incompressible(length: usize, seed: u64) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect()
}

fn open_with_memory(path: &std::path::Path, bytes: usize) -> Engine {
    Engine::open(
        OpenOptions::local(path)
            .memory_budget(MemoryBudget::Bytes(bytes))
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn put_synced(engine: &Engine, key: &[u8], value: Vec<u8>) -> MidgeResult<()> {
    let family = engine.get_column_family("default").unwrap();
    let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    transaction.put(key.to_vec(), value, None)?;
    transaction.commit(WriteOptions::sync())
}

fn read_length(engine: &Engine, key: &[u8]) -> Result<Option<usize>, String> {
    let family = engine.get_column_family("default").unwrap();
    engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .and_then(|transaction| transaction.get(key))
        .map(|value| value.map(|value| value.len()))
        .map_err(|error| error.to_string())
}

#[test]
fn should_read_committed_value_when_flush_moved_it_to_an_sst() {
    // Arrange: a value the 64 MiB engine accepts, syncs and flushes.
    const VALUE: usize = 5 * 1024 * 1024;
    let path = tempfile::tempdir().unwrap();
    let mut engine = open_with_memory(path.path(), 64 * 1024 * 1024);
    let family = engine.get_column_family("default").unwrap();
    put_synced(&engine, b"key", incompressible(VALUE, 7)).unwrap();
    put_synced(&engine, b"next", b"small".to_vec()).unwrap();
    let from_memtable = read_length(&engine, b"key");
    engine.flush_cf(&family).unwrap();

    // Act
    let from_sst = read_length(&engine, b"key");
    let snapshot = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .unwrap();
    let scanned = snapshot
        .scan(&cntryl_midge::Query::new())
        .and_then(cntryl_midge::ScanIterator::try_collect)
        .map(|rows| rows.len())
        .map_err(|error| error.to_string());
    drop(snapshot);
    let compacted = engine.compact_all().map_err(|error| error.to_string());
    engine.shutdown(std::time::Duration::from_secs(10)).unwrap();
    drop(engine);
    let mut same = open_with_memory(path.path(), 64 * 1024 * 1024);
    let reopened = read_length(&same, b"key");
    same.shutdown(std::time::Duration::from_secs(10)).unwrap();
    drop(same);
    let larger = read_length(&open_with_memory(path.path(), 256 * 1024 * 1024), b"key");
    println!("reopened with 256 MiB {larger:?}");
    println!("sst {from_sst:?}\nscan {scanned:?}\ncompact {compacted:?}\nreopened {reopened:?}");

    // Assert
    assert_eq!(from_memtable, Ok(Some(VALUE)));
    assert_eq!(from_sst, Ok(Some(VALUE)));
    assert_eq!(scanned, Ok(2));
    assert_eq!(reopened, Ok(Some(VALUE)));
}

#[test]
fn should_read_the_same_value_when_the_block_cache_has_filled() {
    // Arrange: the value is readable while the cache is empty.
    const VALUE: usize = 3 * 1024 * 1024;
    const FILLERS: u64 = 256;
    let path = tempfile::tempdir().unwrap();
    let engine = open_with_memory(path.path(), 64 * 1024 * 1024);
    let family = engine.get_column_family("default").unwrap();
    let filler = |index: u64| format!("filler-{index:05}").into_bytes();
    for index in 0..FILLERS {
        put_synced(
            &engine,
            &filler(index),
            incompressible(60 * 1024, index + 100),
        )
        .unwrap();
    }
    put_synced(&engine, b"key", incompressible(VALUE, 7)).unwrap();
    engine.flush_cf(&family).unwrap();
    let cold = read_length(&engine, b"key");
    for index in 0..FILLERS {
        assert_eq!(read_length(&engine, &filler(index)), Ok(Some(60 * 1024)));
    }

    // Act: nothing else runs, so a retry sees the same budget.
    let warm = [(); 3].map(|()| {
        std::thread::sleep(std::time::Duration::from_millis(200));
        read_length(&engine, b"key")
    });

    // Assert
    assert_eq!(cold, Ok(Some(VALUE)));
    assert_eq!(warm, [(); 3].map(|()| Ok(Some(VALUE))));
}

/// Rows and value bytes of a full scan.
fn scan_totals(engine: &Engine, reverse: bool) -> Result<(usize, usize), String> {
    let family = engine.get_column_family("default").unwrap();
    let query = cntryl_midge::Query::new();
    let query = if reverse { query.reverse() } else { query };
    engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .and_then(|transaction| {
            let mut totals = (0, 0);
            for row in transaction.scan(&query)? {
                let (_, value) = row?;
                totals = (totals.0 + 1, totals.1 + value.len());
            }
            Ok(totals)
        })
        .map_err(|error| error.to_string())
}

#[test]
fn should_read_every_accepted_value_size_when_the_memory_budget_is_small() {
    for budget in [16, 32, 64].map(|mib| mib * 1024 * 1024) {
        // Arrange: values from a sixteenth to a quarter of the budget, each
        // in its own file, until the engine refuses one.
        let path = tempfile::tempdir().unwrap();
        let engine = open_with_memory(path.path(), budget);
        let family = engine.get_column_family("default").unwrap();
        let mut accepted = Vec::new();
        for (index, sixteenths) in (1_u8..=4).enumerate() {
            let length = budget / 16 * usize::from(sixteenths);
            let value = incompressible(length, index as u64 + 1);
            if put_synced(&engine, &[sixteenths], value).is_err() {
                break;
            }
            engine.flush_cf(&family).unwrap();
            accepted.push((sixteenths, length));
        }

        // Act
        let read: Vec<_> = accepted
            .iter()
            .map(|&(key, _)| read_length(&engine, &[key]))
            .collect();
        let scanned = [false, true].map(|reverse| scan_totals(&engine, reverse));

        // Assert
        assert!(accepted.len() >= 2, "accepted {accepted:?} at {budget}");
        let expected: Vec<_> = accepted.iter().map(|&(_, size)| Ok(Some(size))).collect();
        assert_eq!(read, expected, "point reads at {budget}");
        let total = accepted.iter().map(|&(_, size)| size).sum();
        let expected = Ok((accepted.len(), total));
        assert_eq!(scanned, [expected.clone(), expected], "scans at {budget}");
    }
}
