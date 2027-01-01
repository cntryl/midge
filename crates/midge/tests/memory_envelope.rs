use cntryl_midge::{
    ColumnFamilyHandle, Engine, Goal, MemoryBudget, MidgeError, MidgeResult, OpenOptions, Query,
    SharedMemoryBudget, TransactionMode, WorkloadProfile, WriteOptions,
};
use std::ops::ControlFlow;
use std::time::{Duration, Instant};

fn overwrite(engine: &Engine, family: &ColumnFamilyHandle, byte: u8) -> MidgeResult<()> {
    let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    transaction.put(b"key".to_vec(), vec![byte; 64 * 1024], None)?;
    transaction.commit(WriteOptions::buffered())?;
    Ok(())
}

fn commit_cloud_async_when_admitted(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    entries: &[(Vec<u8>, Vec<u8>)],
) -> MidgeResult<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for (key, value) in entries {
            transaction.put(key.clone(), value.clone(), None)?;
        }
        match transaction.commit(WriteOptions::buffered()) {
            Ok(_) => return Ok(()),
            Err(MidgeError::WriteStall(_)) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "cloud write admission never cleared");
                assert!(engine.wait_for_write_stall_clear(family.id(), remaining)?);
            }
            Err(error) => return Err(error),
        }
    }
}

#[test]
fn should_reclaim_overwrites_after_the_last_in_memory_snapshot_drops() {
    // Arrange
    let engine = Engine::open(
        OpenOptions::in_memory()
            .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
            .with_memtable_size_limit(512 * 1024)
            .memtable_flush_threshold_for_testing(512 * 1024)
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
            .memtable_flush_threshold_for_testing(512 * 1024)
            .background_compaction_for_testing(false)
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

    // Act: an open iterator keeps its memtable across the flush. An idle
    // reader would move to the flushed table and release it.
    let query = Query::new();
    let readers: [std::cell::OnceCell<cntryl_midge::Transaction>; 4] = Default::default();
    let scans = (1..=4)
        .zip(&readers)
        .map(|(byte, reader)| {
            write(byte).unwrap();
            let scan = reader
                .get_or_init(|| {
                    engine
                        .begin_tx(family.id(), TransactionMode::ReadOnly)
                        .unwrap()
                })
                .scan(&query)
                .unwrap();
            engine.flush_cf(&family).unwrap();
            scan
        })
        .collect::<Vec<_>>();
    let blocked = write(5);
    let retained = engine.metrics().get_runtime_metrics().unwrap();
    let rows = scans
        .into_iter()
        .map(|mut scan| scan.next().unwrap().unwrap().1)
        .collect::<Vec<_>>();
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
    verify_pinned_flush_admission(OpenOptions::local(path.path()), WriteOptions::strict());
}

#[test]
fn should_clear_cloud_flush_pressure_when_retired_generations_are_unpinned() {
    // Arrange
    let path = tempfile::tempdir().unwrap();
    let options = OpenOptions::cloud_simulated(path.path(), "bucket", "retired-generations");
    // Act
    // Assert: the fixture checks exact historical rows and resumed admission.
    verify_pinned_flush_admission(options, WriteOptions::strict());
}

#[test]
fn should_recover_long_bound_cloud_metadata_at_32_mib() {
    // Arrange: twelve legal files with long bounds produce the same encoded
    // metadata scale as 51 of the Schedule workload's 4 KiB-key files.
    const FILES: usize = 12;
    const KEY_BYTES: usize = 16 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::cloud_simulated(
            directory.path().join("cache"),
            "memory-envelope",
            "long-metadata",
        )
        .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
        .background_compaction_for_testing(false)
        .build()
        .unwrap()
    };
    let mut engine = Engine::open(options()).unwrap();
    let family = engine.get_column_family("default").unwrap();
    for sequence in 0..FILES {
        let mut key = format!("schedule-{sequence:04}-").into_bytes();
        key.resize(KEY_BYTES, b'x');
        let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        transaction
            .put(key, vec![u8::try_from(sequence).unwrap(); 15_000], None)
            .unwrap();
        transaction.commit(WriteOptions::strict()).unwrap();
        engine.flush_cf(&family).unwrap();
    }
    engine.shutdown(std::time::Duration::from_secs(30)).unwrap();
    drop(engine);

    // Act: the same memory profile must capture, publish and compact the
    // recovered metadata without appending duplicate publication authority.
    let mut reopened = Engine::open(options()).unwrap();
    assert!(reopened
        .wait_for_write_stall_clear(0, std::time::Duration::from_secs(10))
        .unwrap());
    reopened.compact_all().unwrap();
    reopened
        .wait_for_write_stall_clear(0, std::time::Duration::from_secs(10))
        .unwrap();
    reopened
        .shutdown(std::time::Duration::from_secs(30))
        .unwrap();
    drop(reopened);
    let recovered = Engine::open(options()).unwrap();

    // Assert: the exact acknowledged rows survive both compaction and reopen.
    for sequence in [0, FILES / 2, FILES - 1] {
        let mut key = format!("schedule-{sequence:04}-").into_bytes();
        key.resize(KEY_BYTES, b'x');
        let reader = recovered.begin_tx(0, TransactionMode::ReadOnly).unwrap();
        assert_eq!(
            reader.get(&key).unwrap().unwrap().as_ref(),
            vec![u8::try_from(sequence).unwrap(); 15_000]
        );
    }
}

#[test]
fn should_finish_shutdown_flush_after_reopening_at_8_mib() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::cloud_simulated(
            directory.path().join("8mib"),
            "memory-envelope",
            "8mib-reopen-flush",
        )
        .goal(Goal::Throughput)
        .workload(WorkloadProfile::WriteHeavy)
        .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
        .build()
        .unwrap()
    };
    let keys: Vec<_> = (0..48)
        .map(|index| format!("jobs\0{index:04}{}\0run", "x".repeat(4096)).into_bytes())
        .collect();
    let mut engine = Engine::open(options()).unwrap();
    let family = engine.get_column_family("default").unwrap();
    for generation in 1..=17_u8 {
        for batch in keys.chunks(8) {
            let mut entries = Vec::new();
            for suffix in batch {
                for (prefix, len) in [(&b"acme\0sc\0\x01"[..], 25), (&b"acme\0sc\0\x02"[..], 30)] {
                    entries.push(([prefix, suffix].concat(), vec![generation; len]));
                }
            }
            commit_cloud_async_when_admitted(&engine, &family, &entries).unwrap();
        }
        engine.flush_cf(&family).unwrap();
    }
    engine.shutdown(std::time::Duration::from_secs(30)).unwrap();
    drop(engine);
    let mut reopened = Engine::open(options()).unwrap();
    assert!(reopened
        .wait_for_write_stall_clear(0, std::time::Duration::from_secs(30))
        .unwrap());
    let update = keys
        .iter()
        .map(|suffix| ([&b"acme\0sc\0\x01"[..], suffix].concat(), vec![18; 25]))
        .collect::<Vec<_>>();
    commit_cloud_async_when_admitted(
        &reopened,
        &reopened.get_column_family("default").unwrap(),
        &update,
    )
    .unwrap();

    // Act
    reopened
        .shutdown(std::time::Duration::from_secs(30))
        .unwrap();
    drop(reopened);

    // Assert
    let recovered = Engine::open(options()).unwrap();
    let transaction = recovered.begin_tx(0, TransactionMode::ReadOnly).unwrap();
    let key = [&b"acme\0sc\0\x01"[..], &keys[24]].concat();
    assert_eq!(transaction.get(&key).unwrap().unwrap().as_ref(), &[18; 25]);
}

#[test]
fn should_scan_overlapping_long_indexes_at_32_mib() {
    // Arrange: every overlapping L0 contains the requested key and owns a
    // roughly 0.9 MiB sparse index, matching the #1405 Schedule layout.
    let directory = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::cloud_simulated(
            directory.path().join("cache"),
            "memory-envelope",
            "overlapping-indexes",
        )
        .goal(Goal::Throughput)
        .workload(WorkloadProfile::WriteHeavy)
        .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
        .background_compaction_for_testing(false)
        .build()
        .unwrap()
    };
    let mut engine = Engine::open(options()).unwrap();
    let family = engine.get_column_family("default").unwrap();
    let keys: Vec<_> = (0..222)
        .map(|index| format!("{index:04}{}", "x".repeat(4092)).into_bytes())
        .collect();
    for generation in 0..17_u8 {
        for batch in keys.chunks(32) {
            let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
            for key in batch {
                transaction
                    .put(key.clone(), vec![generation; 32_768], None)
                    .unwrap();
            }
            transaction.commit(WriteOptions::buffered()).unwrap();
        }
        engine.flush_cf(&family).unwrap();
    }
    engine.shutdown(std::time::Duration::from_secs(30)).unwrap();
    drop(engine);
    let mut reopened = Engine::open(options()).unwrap();
    let transaction = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();

    // Act
    let one = transaction.try_fold_scan::<usize, MidgeError>(
        &Query::new().prefix(keys[100].clone().into()),
        0,
        |rows, _, value| {
            assert_eq!(value[0], 16);
            Ok(ControlFlow::Continue(rows + 1))
        },
    );
    let first = transaction.try_fold_scan::<usize, MidgeError>(
        &Query::new().limit(1),
        0,
        |rows, _, value| {
            assert_eq!(value[0], 16);
            Ok(ControlFlow::Continue(rows + 1))
        },
    );
    let repeated = transaction.try_fold_scan::<usize, MidgeError>(
        &Query::new().prefix(keys[100].clone().into()),
        0,
        |rows, _, value| {
            assert_eq!(value[0], 16);
            Ok(ControlFlow::Continue(rows + 1))
        },
    );
    let all = transaction.try_fold_scan::<usize, MidgeError>(&Query::new(), 0, |rows, _, value| {
        assert_eq!(value[0], 16);
        Ok(ControlFlow::Continue(rows + 1))
    });
    drop(transaction);

    // Assert
    assert_eq!(one.unwrap(), 1);
    assert_eq!(first.unwrap(), 1);
    assert_eq!(repeated.unwrap(), 1);
    assert_eq!(all.unwrap(), 222);
    let compaction = reopened.compact_all();
    compaction.unwrap();
    reopened
        .shutdown(std::time::Duration::from_secs(30))
        .unwrap();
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
            .background_compaction_for_testing(false)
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
    transaction.commit(WriteOptions::strict())?;
    Ok(())
}

fn read_length(engine: &Engine, key: &[u8]) -> Result<Option<usize>, String> {
    let family = engine.get_column_family("default").unwrap();
    engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .and_then(|transaction| transaction.get(key))
        .map(|value| value.map(|value| value.len()))
        .map_err(|error| error.to_string())
}

/// Distinct keys in an order that makes every flushed file overlap.
fn scattered_key(index: u32) -> [u8; 8] {
    let scattered = index.wrapping_mul(0x9E37_79B1);
    let mut key = [0; 8];
    key[..4].copy_from_slice(&scattered.to_be_bytes());
    key[4..].copy_from_slice(&index.to_be_bytes());
    key
}

/// Commit index-like entries: 8-byte keys without a value.
fn put_small_entries(engine: &Engine, entries: u32) {
    const BATCH: u32 = 5_000;
    let family = engine.get_column_family("default").unwrap();
    for batch in 0..entries / BATCH {
        loop {
            let mut transaction = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .unwrap();
            // An unfinished flush may hold the memory for a put or a commit.
            let result = (batch * BATCH..(batch + 1) * BATCH)
                .try_for_each(|index| {
                    transaction.put(scattered_key(index).to_vec(), Vec::new(), None)
                })
                .and_then(|()| transaction.commit(WriteOptions::buffered()));
            match result {
                Ok(_) => break,
                Err(MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_)) => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(error) => panic!("{error}"),
            }
        }
    }
}

fn nested_name(index: u32, suffix: &str) -> Vec<u8> {
    format!("tenant/{index:07}/session/{index:0>38}{suffix}").into_bytes()
}

/// Delete one range for each session. The bounds are 60 bytes long.
fn delete_sessions(engine: &Engine, sessions: std::ops::Range<u32>) -> MidgeResult<()> {
    let family = engine.get_column_family("default").unwrap();
    let mut transaction = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    for index in sessions {
        transaction.delete_range(nested_name(index, "/"), nested_name(index, "0"))?;
    }
    transaction.commit(WriteOptions::buffered())?;
    Ok(())
}

#[test]
fn should_read_small_entries_when_compaction_has_merged_their_files() {
    // Arrange
    const ENTRIES: u32 = 150_000;
    let path = tempfile::tempdir().unwrap();
    let engine = Engine::open(
        OpenOptions::local(path.path())
            .memory_budget(MemoryBudget::Bytes(16 * 1024 * 1024))
            .background_compaction_for_testing(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    let family = engine.get_column_family("default").unwrap();
    put_small_entries(&engine, ENTRIES);
    engine.flush_cf(&family).unwrap();
    let before = read_length(&engine, &scattered_key(77));

    // Act
    let compacted = engine.compact_all().map_err(|error| error.to_string());

    // Assert
    assert_eq!(before, Ok(Some(0)));
    assert_eq!(compacted, Ok(()));
    for index in (0..ENTRIES).step_by(9_973) {
        assert_eq!(
            read_length(&engine, &scattered_key(index)),
            Ok(Some(0)),
            "entry {index}"
        );
    }
    assert_eq!(read_length(&engine, b"absent"), Ok(None));
}

#[test]
fn should_keep_a_family_usable_when_one_flush_held_many_range_deletes() {
    // Arrange: 20,000 range deletes beside one live and one deleted key.
    let path = tempfile::tempdir().unwrap();
    let engine = open_with_memory(path.path(), 64 * 1024 * 1024);
    let family = engine.get_column_family("default").unwrap();
    put_synced(&engine, b"tenant/0000000/live", b"value".to_vec()).unwrap();
    let deleted = nested_name(12_345, "/deleted");
    put_synced(&engine, &deleted, b"value".to_vec()).unwrap();
    for batch in 0..200 {
        delete_sessions(&engine, batch * 100 + 1..(batch + 1) * 100 + 1).unwrap();
    }
    let before = read_length(&engine, b"tenant/0000000/live");

    // Act
    engine.flush_cf(&family).unwrap();
    let after_flush = read_length(&engine, b"tenant/0000000/live");
    let deleted_after_flush = read_length(&engine, &deleted);
    let compacted = engine.compact_all().map_err(|error| error.to_string());

    // Assert
    assert_eq!(before, Ok(Some(5)));
    assert_eq!(after_flush, Ok(Some(5)));
    assert_eq!(deleted_after_flush, Ok(None));
    assert_eq!(compacted, Ok(()));
    assert_eq!(read_length(&engine, b"tenant/0000000/live"), Ok(Some(5)));
    assert_eq!(read_length(&engine, &deleted), Ok(None));
}

#[test]
fn should_read_existing_files_when_the_engine_reopens_with_less_memory() {
    // Arrange: files whose filter and range deletes are far larger than the
    // read memory for file metadata after the reopen, about 0.7 MiB.
    const ENTRIES: u32 = 400_000;
    let path = tempfile::tempdir().unwrap();
    let deleted = nested_name(4_321, "/deleted");
    {
        let mut engine = open_with_memory(path.path(), 512 * 1024 * 1024);
        put_small_entries(&engine, ENTRIES);
        put_synced(&engine, b"tenant/0000000/live", b"value".to_vec()).unwrap();
        put_synced(&engine, &deleted, b"value".to_vec()).unwrap();
        delete_sessions(&engine, 1..10_001).unwrap();
        let family = engine.get_column_family("default").unwrap();
        engine.flush_cf(&family).unwrap();
        engine.compact_all().unwrap();
        engine.shutdown(std::time::Duration::from_secs(30)).unwrap();
    }

    // Act
    let engine = open_with_memory(path.path(), 16 * 1024 * 1024);

    // Assert
    assert_eq!(read_length(&engine, b"tenant/0000000/live"), Ok(Some(5)));
    assert_eq!(read_length(&engine, &deleted), Ok(None));
    for index in (0..ENTRIES).step_by(39_989) {
        assert_eq!(
            read_length(&engine, &scattered_key(index)),
            Ok(Some(0)),
            "entry {index}"
        );
    }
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
        let mut refused = None;
        for (index, sixteenths) in (1_u8..=4).enumerate() {
            let length = budget / 16 * usize::from(sixteenths);
            let value = incompressible(length, index as u64 + 1);
            if let Err(error) = put_synced(&engine, &[sixteenths], value) {
                refused = Some(error);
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
        assert!(
            accepted.len() >= 2,
            "accepted {accepted:?} at {budget}, refusal {refused:?}"
        );
        let expected: Vec<_> = accepted.iter().map(|&(_, size)| Ok(Some(size))).collect();
        assert_eq!(read, expected, "point reads at {budget}");
        let total = accepted.iter().map(|&(_, size)| size).sum();
        let expected = Ok((accepted.len(), total));
        assert_eq!(scanned, [expected.clone(), expected], "scans at {budget}");
    }
}
