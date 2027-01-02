//! Local disk budgets, eviction, and reads from published cloud SSTs.

use crate::cloud_sst_fixture::count_files_recursive;
use crate::common::*;
use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
use std::thread;
use std::time::Duration;

fn staged_tables(root: &std::path::Path) -> usize {
    std::fs::read_dir(root.join("cache"))
        .expect("private cache")
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "sst"))
        .count()
}

/// A value that defeats SST compression, so its on-disk footprint tracks its
/// logical size closely enough to reliably cross a storage budget.
pub(super) fn incompressible_value(len: usize, seed: u8) -> Vec<u8> {
    let mut random = 0x9e37_79b9_u32 ^ u32::from(seed);
    (0..len)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 17;
            random ^= random << 5;
            random.to_le_bytes()[0]
        })
        .collect()
}

// ============================================================================
// TEST GROUP: Memory Budget & Eviction Control
// ============================================================================

#[test]
fn should_apply_simulated_cloud_local_storage_budget_when_opening_simulated_cloud() {
    // Arrange
    let temp_dir = test_temp_dir();
    let budget_bytes = 8 * 1024 * 1024;
    let opts = OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "test-prefix")
        .local_storage_budget(budget_bytes)
        .build()
        .expect("build options");

    // Act
    let engine = Engine::open(opts).expect("open simulated cloud engine");
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");

    // Assert
    assert_eq!(metrics.hybrid_max_local_bytes, budget_bytes);
}

#[test]
fn should_keep_all_large_values_readable_after_cloud_publication_releases_staging() {
    for_each_storage_mode(&["cloud"], |mode, opts| {
        // Arrange: the complete atomic transaction fits the working-disk window.
        let opts = opts.local_storage_budget(128 * 1024 * 1024);
        let engine = open_with_mode(&opts, mode);
        let cf = engine.create_column_family("test").expect("create cf");

        // The complete ten-value batch fits its admitted staging window.
        let large_value = vec![b'X'; 1024 * 1024]; // 1MB value

        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in 0..10 {
            let key = format!("large_key_{i:02}");
            tx.put(key.as_bytes().to_vec(), large_value.clone(), None)
                .expect("stage large value");
        }
        tx.commit(WriteOptions::buffered()).expect("commit");

        // Act: publish the complete SST remotely and release its staging file.
        engine.flush_cf(&cf).expect("flush");
        let StorageMode::CloudBacked { local_cache_path } = &opts.storage_mode else {
            panic!("cloud fixture");
        };
        assert_eq!(staged_tables(local_cache_path), 0);
        assert!(count_files_recursive(&local_cache_path.join("cloud_store/sst")) > 0);

        // Assert: every large value survives publication and staging cleanup.

        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin_tx");
        for index in 0..10 {
            assert_eq!(
                tx.get(format!("large_key_{index:02}").as_bytes())
                    .unwrap()
                    .as_deref(),
                Some(large_value.as_slice()),
                "acknowledged large member {index}"
            );
        }
    });
}

#[test]
fn should_keep_writes_running_when_published_ssts_exceed_local_budget() {
    // Arrange
    let temp_dir = test_temp_dir();
    let budget_bytes = 1024 * 1024;
    let opts = OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "test-prefix")
        .local_storage_budget(budget_bytes)
        .background_compaction_for_testing(false)
        .build()
        .expect("build options");
    let engine = Engine::open(opts).expect("open cloud-simulated engine");
    let cf = engine.create_column_family("test").expect("create cf");

    // Act
    for attempt in 0_u8..12 {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            tx.put(
                format!("budget-key-{attempt:02}").into_bytes(),
                incompressible_value(100 * 1024, attempt),
                None,
            )
            .expect("put");
            match tx.commit(WriteOptions::strict()) {
                Ok(_) => break,
                Err(MidgeError::NoSpace(message))
                    if message == "ephemeral local disk budget cannot admit WAL append" =>
                {
                    let storage = engine
                        .metrics()
                        .get_runtime_metrics()
                        .expect("runtime metrics")
                        .local_storage;
                    assert!(
                        std::time::Instant::now() < deadline,
                        "WAL admission did not recover for write {attempt}: {storage:?}"
                    );
                    thread::sleep(Duration::from_millis(25));
                }
                Err(error) => panic!("cloud commit {attempt} failed: {error:?}"),
            }
        }
        engine
            .flush_cf(&cf)
            .expect("flush and release published local SST");
    }

    // Assert
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        let local_sst_files = staged_tables(temp_dir.path());
        if metrics.hybrid_total_committed_bytes <= budget_bytes && local_sst_files == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "published SSTs did not leave the local budget: committed={} budget={budget_bytes} local_files={local_sst_files}",
            metrics.hybrid_total_committed_bytes
        );
        thread::sleep(Duration::from_millis(25));
    }
    let remote_bytes: u64 = std::fs::read_dir(temp_dir.path().join("cloud_store/sst"))
        .expect("remote SST directory")
        .map(|entry| {
            entry
                .expect("remote SST")
                .metadata()
                .expect("SST metadata")
                .len()
        })
        .sum();
    assert!(remote_bytes > budget_bytes);
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("read transaction");
    for attempt in 0_u8..12 {
        let expected = incompressible_value(100 * 1024, attempt);
        assert_eq!(
            tx.get(format!("budget-key-{attempt:02}").as_bytes())
                .expect("read")
                .as_deref(),
            Some(expected.as_slice())
        );
    }
}

#[test]
fn should_accept_more_writes_after_cloud_flush_releases_staging() {
    for_each_storage_mode(&["cloud"], |mode, opts| {
        // Arrange
        let opts = opts.local_storage_budget(16 * 1024 * 1024);
        let engine = open_with_mode(&opts, mode);
        let cf = engine.create_column_family("test").expect("create cf");

        // Each atomic batch fits the staging window; publication releases it.
        let medium_value = vec![b'Z'; 256 * 1024]; // 256KB

        for batch in 0..5 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            for i in batch * 4..(batch + 1) * 4 {
                let key = format!("pressure_key_{i:02}");
                tx.put(key.as_bytes().to_vec(), medium_value.clone(), None)
                    .expect("stage initial value");
            }
            tx.commit(WriteOptions::buffered()).expect("commit");
            engine.flush_cf(&cf).expect("publish admitted batch");
        }

        // Act: flush releases actual local SST staging before more commits.
        engine.flush_cf(&cf).expect("flush");
        let StorageMode::CloudBacked { local_cache_path } = &opts.storage_mode else {
            panic!("cloud fixture");
        };
        assert_eq!(staged_tables(local_cache_path), 0);

        // Resume writes after eviction
        for i in 0..5 {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            let key = format!("resume_key_{i:02}");
            tx.put(key.as_bytes().to_vec(), medium_value.clone(), None)
                .expect("stage subsequent value");
            tx.commit(WriteOptions::strict())
                .expect("acknowledge subsequent write");
        }

        // Assert: publication preserves every initial and subsequent member.
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        for (prefix, count) in [("pressure_key", 20), ("resume_key", 5)] {
            for index in 0..count {
                assert_eq!(
                    read.get(format!("{prefix}_{index:02}").as_bytes())
                        .unwrap()
                        .as_deref(),
                    Some(medium_value.as_slice())
                );
            }
        }
    });
}

#[test]
fn should_read_published_cloud_ssts_without_local_replica() {
    // Arrange
    // A large working budget still does not require a permanent SST replica.
    let temp_dir = test_temp_dir();
    let budget_bytes = 64 * 1024 * 1024; // comfortably above the data written
    let opts = OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "test-prefix")
        .local_storage_budget(budget_bytes)
        .build()
        .expect("build options");
    let engine = Engine::open(opts).expect("open cloud-simulated engine");
    let cf = engine.create_column_family("test").expect("create cf");

    let small_value = b"cached_value";

    let mut tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadWrite)
        .expect("begin_tx");
    for i in 0..50 {
        let key = format!("local_pref_key_{i:04}");
        tx.put(key.as_bytes().to_vec(), small_value.to_vec(), None)
            .expect("put");
    }
    tx.commit(WriteOptions::buffered()).expect("commit");
    engine.flush_cf(&cf).expect("flush");

    // Act: Read published SST blocks through the cloud-backed reader.
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin_tx");

    // Assert
    for i in 0..50 {
        let key = format!("local_pref_key_{i:04}");
        assert_eq!(
            tx.get(key.as_bytes())
                .expect("read published key")
                .as_deref(),
            Some(small_value.as_slice()),
            "published member {i}"
        );
    }

    assert_eq!(staged_tables(temp_dir.path()), 0);
    assert!(count_files_recursive(&temp_dir.path().join("cloud_store/sst")) > 0);
}

#[test]
fn should_fetch_from_cloud_after_local_eviction() {
    // Arrange
    // Verify published SSTs remain readable after their local staging files are removed.
    let temp_dir = test_temp_dir();
    let budget_bytes = 8 * 1024 * 1024; // Each transaction fits the 4 MiB flush window.
    let opts = OpenOptions::cloud_simulated(temp_dir.path(), "test-bucket", "test-prefix")
        .local_storage_budget(budget_bytes)
        .build()
        .expect("build options");
    let engine = Engine::open(opts).expect("open cloud-simulated engine");
    let cf = engine.create_column_family("test").expect("create cf");

    // Preserve all 20 values while keeping each atomic batch within admission.
    let value = vec![b'V'; 64 * 1024];

    for batch in 0..2 {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in batch * 10..(batch + 1) * 10 {
            let key = format!("evict_fetch_key_{i:02}");
            tx.put(key.as_bytes().to_vec(), value.clone(), None)
                .expect("put");
        }
        tx.commit(WriteOptions::buffered()).expect("commit");
    }
    engine.flush_cf(&cf).expect("publish and evict SST");

    // Act: read from the published cloud SST after local staging is removed.
    assert!(count_files_recursive(&temp_dir.path().join("cloud_store/sst")) > 0);
    assert_eq!(staged_tables(temp_dir.path()), 0);

    // Now read evicted data (must trigger a cloud fetch to succeed)
    let tx = engine
        .begin_tx(cf.id(), TransactionMode::ReadOnly)
        .expect("begin_tx");

    // Assert
    for i in 0..20 {
        let key = format!("evict_fetch_key_{i:02}");
        assert_eq!(
            tx.get(key.as_bytes())
                .expect("read cloud-evicted key")
                .as_deref(),
            Some(value.as_slice()),
            "published member {i}"
        );
    }
}

#[test]
fn should_recover_every_published_cloud_value_without_restoring_local_sst_replicas() {
    for_each_storage_mode(&["cloud"], |mode, opts| {
        eprintln!("\n=== Hybrid: Persist Eviction State (mode: {mode}) ===");

        // Arrange
        // Act: Write, evict, note manifest state
        {
            let mut engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            let value = vec![b'E'; 128 * 1024]; // 128KB

            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            for i in 0..15 {
                let key = format!("persist_evict_key_{i:02}");
                tx.put(key.as_bytes().to_vec(), value.clone(), None)
                    .expect("stage published value");
            }
            tx.commit(WriteOptions::buffered()).expect("commit");
            engine.flush_cf(&cf).expect("flush");

            engine
                .shutdown(Duration::from_secs(5))
                .expect("shutdown before same-path restart");
        }

        // Assert: Restart and verify eviction state
        {
            let engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            // Verify:
            // 1. Manifest loaded correctly
            // 2. Evicted SSTs marked as such
            // 3. Data still accessible (no re-load from cloud into cache)

            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin_tx");

            for i in 0..15 {
                let key = format!("persist_evict_key_{i:02}");
                assert_eq!(
                    tx.get(key.as_bytes())
                        .expect("read recovered cloud value")
                        .as_deref(),
                    Some(vec![b'E'; 128 * 1024].as_slice()),
                    "acknowledged key {key}"
                );
            }
            let StorageMode::CloudBacked { local_cache_path } = &opts.storage_mode else {
                panic!("cloud fixture");
            };
            assert_eq!(staged_tables(local_cache_path), 0);
        }
    });
}

#[test]
fn should_preserve_snapshot_values_when_cloud_publication_removes_local_staging() {
    for_each_storage_mode(&["cloud"], |mode, opts| {
        // Arrange
        let engine = open_with_mode(&opts, mode);
        let cf = engine.create_column_family("test").expect("create cf");

        // Arrange: Write and create snapshot
        let value = vec![b'A'; 64 * 1024]; // 64KB

        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin_tx");
        for i in 0..25 {
            let key = format!("reader_protect_key_{i:02}");
            tx.put(key.as_bytes().to_vec(), value.clone(), None)
                .expect("stage snapshot value");
        }
        tx.commit(WriteOptions::strict()).expect("commit");
        engine.flush_cf(&cf).expect("flush");

        // Create read snapshot (holds reference to SST)
        let snapshot = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin_tx");

        // Act: publish replacements while the old snapshot remains held.
        let replacement = vec![b'B'; 64 * 1024];
        let mut writer = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        for i in 0..25 {
            let key = format!("reader_protect_key_{i:02}");
            writer
                .put(key.into_bytes(), replacement.clone(), None)
                .unwrap();
        }
        writer.commit(WriteOptions::strict()).unwrap();
        engine.flush_cf(&cf).expect("publish replacement SST");
        engine
            .compact_all()
            .expect("compact with pinned cloud reader");
        let StorageMode::CloudBacked { local_cache_path } = &opts.storage_mode else {
            panic!("cloud fixture");
        };
        assert_eq!(staged_tables(local_cache_path), 0);
        assert!(count_files_recursive(&local_cache_path.join("cloud_store/sst")) > 0);

        // Assert: every old/new snapshot member has its exact version.
        let current = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
        for index in 0..25 {
            let key = format!("reader_protect_key_{index:02}");
            assert_eq!(
                snapshot.get(key.as_bytes()).unwrap().as_deref(),
                Some(value.as_slice())
            );
            assert_eq!(
                current.get(key.as_bytes()).unwrap().as_deref(),
                Some(replacement.as_slice())
            );
        }
    });
}

#[test]
fn should_compact_more_than_half_of_the_disk_budget_when_data_compresses_well(
) -> Result<(), MidgeError> {
    // Arrange: compaction reserves disk for the size before compression, twice.
    // Here that is more than the budget, in one table of the usual target size.
    const BUDGET: u64 = 4 * 1024 * 1024;
    let dir = test_temp_dir();
    let opts = OpenOptions::cloud_simulated(dir.path(), "bucket", "compact")
        .local_storage_budget(BUDGET)
        .build()?;
    let mut engine = Engine::open(opts)?;
    let family = engine.create_column_family("rows")?;
    for file in 0..12_u32 {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for row in 0..256_u32 {
            // Every file covers the whole key range, so nothing moves as is.
            let key = (row * 12 + file).to_be_bytes().to_vec();
            tx.put(key, vec![7; 1024], None)?;
        }
        // The budget is small, so a commit may have to wait for disk space.
        tx.commit(WriteOptions::strict().with_admission_timeout(Duration::from_secs(30)))?;
        engine.flush_cf(&family)?;
    }

    // Act
    let compacted = engine.compact_all();

    // Assert
    assert!(compacted.is_ok(), "{compacted:?}");
    let layout = engine.metrics().get_storage_layout()?;
    let l0 = layout.levels.iter().find(|level| level.level == 0);
    assert_eq!(l0.map_or(0, |level| level.file_count), 0);
    let tx = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    let rows = tx.scan(&cntryl_midge::Query::new())?.try_collect()?;
    assert_eq!(rows.len(), 12 * 256);
    drop(tx);
    engine.shutdown(Duration::from_secs(30))?;
    Ok(())
}
