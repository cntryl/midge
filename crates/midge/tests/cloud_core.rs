//! Simulated cloud reads, writes, recovery, and provider configuration.

mod common;

#[path = "cloud_core/cloud_ddl.rs"]
mod cloud_ddl;

#[path = "cloud_core/engine_gc_cloud.rs"]
mod engine_gc_cloud;

#[path = "cloud_core/hybrid_storage.rs"]
mod hybrid_storage;

#[path = "common/cloud_sst_fixture.rs"]
mod cloud_sst_fixture;

#[path = "common/cloud_flush_fixture.rs"]
mod cloud_flush_fixture;

#[path = "cloud_core/cloud_persistence_hardening.rs"]
mod cloud_persistence_hardening;

#[path = "common/cloud_wal_fixture.rs"]
mod cloud_wal_fixture;

#[path = "cloud_core/cloud_durable_wait.rs"]
mod cloud_durable_wait;

#[path = "cloud_core/compaction_outage.rs"]
mod compaction_outage;

#[path = "cloud_core/ddl_outage.rs"]
mod ddl_outage;

#[path = "cloud_core/lease_outage.rs"]
mod lease_outage;

#[path = "cloud_core/metadata_outage.rs"]
mod metadata_outage;

#[path = "cloud_core/remote_block_cache.rs"]
mod remote_block_cache;

#[path = "cloud_core/flush_progress.rs"]
mod flush_progress;

use cloud_flush_fixture::selected_sst_names;
use common::selected_cloud_root;

fn private_cache_root(directory: &std::path::Path) -> cntryl_midge_durability::selection::Root {
    let fs = cntryl_midge_core::io::RealFs::open_existing(directory.join("cache")).unwrap();
    let database = selected_cloud_root(directory).database;
    cntryl_midge_durability::selection::local::read(&fs, database).expect("private cache selection")
}

mod cloud_recovery {
    //! Reopen Consistency After Flush And Background Upload Activity
    //!
    //! These tests cover clean-shutdown reopen behavior after flushes, compaction
    //! requests, and short background-upload windows across durable storage modes.
    //! They do not inject real cloud failures, partial uploads, or process crashes.
    //!
    //! **Storage Modes**: Durable modes only (local, cloud)
    //!
    //! Naming convention:
    //! should_<behavior>_given_<context>_when_<condition>

    use crate::common::*;
    use bytes::Bytes;
    use cntryl_midge::TransactionMode;
    use std::thread;
    use std::time::Duration;

    // ============================================================================
    // TEST GROUP: Cloud Recovery Scenarios
    // ============================================================================

    #[test]
    fn should_preserve_flushed_values_when_reopening_after_short_upload_window() {
        for_each_storage_mode(durable_storage_modes(), |mode, opts| {
            let cloud_cache_path = match &opts.storage_mode {
                StorageMode::CloudBacked { local_cache_path } => Some(local_cache_path.clone()),
                _ => None,
            };
            // Arrange
            // Act (Phase 1)
            {
                let mut engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 0..100 {
                    let key = format!("partial_upload_key_{i:04}");
                    tx.put(
                        key.as_bytes().to_vec(),
                        b"value_before_upload".to_vec(),
                        None,
                    )
                    .expect("put value");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");

                engine.flush_cf(&cf).expect("flush");
                thread::sleep(Duration::from_millis(50));

                engine
                    .shutdown(Duration::from_secs(5))
                    .expect("shutdown before reopen");
            }

            // Assert (Phase 2)
            {
                let engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");
                let tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .expect("begin_tx");

                for i in 0..100 {
                    let key = format!("partial_upload_key_{i:04}");
                    assert_eq!(
                        tx.get(key.as_bytes()).expect("get reopened value"),
                        Some(Bytes::from_static(b"value_before_upload")),
                        "mode: {mode} key: {key}"
                    );
                }
            }

            if let Some(local_cache_path) = cloud_cache_path {
                assert!(
                    !local_cache_path.join("cloud_recovery").exists(),
                    "cloud reopen should not leave recovery staging directories behind"
                );
            }
        });
    }

    #[test]
    fn should_preserve_both_flushed_batches_when_reopening_after_compaction_request() {
        for_each_storage_mode(durable_storage_modes(), |mode, opts| {
            // Arrange
            // Act (Phase 1)
            {
                let mut engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 0..50 {
                    let key = format!("manifest_fail_key_{i:04}");
                    tx.put(key.as_bytes().to_vec(), b"v1".to_vec(), None)
                        .expect("put first flushed batch");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");
                engine.flush_cf(&cf).expect("flush");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 50..100 {
                    let key = format!("manifest_fail_key_{i:04}");
                    tx.put(key.as_bytes().to_vec(), b"v2".to_vec(), None)
                        .expect("put second flushed batch");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");
                engine.flush_cf(&cf).expect("flush");

                engine.compact_all().expect("compact both flushed batches");

                engine
                    .shutdown(Duration::from_secs(5))
                    .expect("shutdown before reopen");
            }

            // Assert (Phase 2)
            {
                let engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");
                let tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .expect("begin_tx");

                for i in 0..100 {
                    let key = format!("manifest_fail_key_{i:04}");
                    let expected = if i < 50 {
                        Bytes::from_static(b"v1")
                    } else {
                        Bytes::from_static(b"v2")
                    };
                    assert_eq!(
                        tx.get(key.as_bytes()).expect("get reopened batch value"),
                        Some(expected),
                        "mode: {mode} key: {key}"
                    );
                }
            }
        });
    }

    #[test]
    fn should_preserve_flushed_values_when_reopening_after_background_upload_delay() {
        for_each_storage_mode(durable_storage_modes(), |mode, opts| {
            // Arrange
            // Act (Phase 1)
            {
                let mut engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 0..75 {
                    let key = format!("retry_key_{i:04}");
                    tx.put(key.as_bytes().to_vec(), b"retry_value".to_vec(), None)
                        .expect("put retry value");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");

                engine.flush_cf(&cf).expect("flush");

                engine
                    .shutdown(Duration::from_secs(5))
                    .expect("shutdown before reopen");
            }

            // Assert (Phase 2)
            {
                let engine = open_with_mode(&opts, mode);
                thread::sleep(Duration::from_millis(200)); // Wait for background retry

                let cf = engine.create_column_family("test").expect("create cf");
                let tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .expect("begin_tx");

                for i in 0..75 {
                    let key = format!("retry_key_{i:04}");
                    assert_eq!(
                        tx.get(key.as_bytes())
                            .expect("get retry value after reopen"),
                        Some(Bytes::from_static(b"retry_value")),
                        "mode: {mode} key: {key}"
                    );
                }
            }
        });
    }

    #[test]
    fn should_preserve_snapshot_visibility_when_flushing_with_snapshot_open() {
        for_each_storage_mode(durable_storage_modes(), |mode, opts| {
            // Arrange
            let engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            // Write data
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin_tx");
            for i in 0..100 {
                let key = format!("exposure_key_{i:04}");
                tx.put(key.as_bytes().to_vec(), b"safe_value".to_vec(), None)
                    .expect("put safe value");
            }
            tx.commit(buffered_write_options(mode)).expect("commit");

            let snapshot = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin_tx");

            // Act
            engine.flush_cf(&cf).expect("flush");

            // Assert
            for i in 0..100 {
                let key = format!("exposure_key_{i:04}");
                assert_eq!(
                    snapshot.get(key.as_bytes()).expect("snapshot get"),
                    Some(Bytes::from_static(b"safe_value")),
                    "snapshot saw unexpected value in mode: {mode} key: {key}"
                );
            }
        });
    }

    #[test]
    fn should_preserve_multiple_flushed_batches_when_reopening_after_short_upload_window() {
        for_each_storage_mode(durable_storage_modes(), |mode, opts| {
            // Arrange
            // Act (Phase 1)
            {
                let mut engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 0..50 {
                    let key = format!("resume_key_{i:04}");
                    tx.put(key.as_bytes().to_vec(), b"batch1".to_vec(), None)
                        .expect("put batch1 value");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");
                engine.flush_cf(&cf).expect("flush");

                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin_tx");
                for i in 50..100 {
                    let key = format!("resume_key_{i:04}");
                    tx.put(key.as_bytes().to_vec(), b"batch2".to_vec(), None)
                        .expect("put batch2 value");
                }
                tx.commit(buffered_write_options(mode)).expect("commit");
                engine.flush_cf(&cf).expect("flush");

                thread::sleep(Duration::from_millis(50));

                engine
                    .shutdown(Duration::from_secs(5))
                    .expect("shutdown before reopen");
            }

            // Assert (Phase 2)
            {
                let engine = open_with_mode(&opts, mode);
                let cf = engine.create_column_family("test").expect("create cf");
                thread::sleep(Duration::from_millis(300));

                let tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadOnly)
                    .expect("begin_tx");

                for i in 0..100 {
                    let key = format!("resume_key_{i:04}");
                    let expected = if i < 50 {
                        Bytes::from_static(b"batch1")
                    } else {
                        Bytes::from_static(b"batch2")
                    };
                    assert_eq!(
                        tx.get(key.as_bytes()).expect("get reopened resume value"),
                        Some(expected),
                        "mode: {mode} key: {key}"
                    );
                }
            }
        });
    }
}

mod cloud_remote_sst {
    //! Cloud SST reads must not turn the ephemeral disk into a database replica.

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::path::Path;
    use std::time::{Duration, Instant};

    fn wait_for_flushed_wal_retirement(engine: &Engine, root: &Path) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("WAL retirement metrics");
            let local = metrics.local_storage.expect("bounded cloud storage");
            assert!(local.total_committed_bytes <= local.max_local_bytes);
            let private = crate::private_cache_root(root);
            let active = private.active.expect("selected private WAL");
            let path = cntryl_midge_durability::selection::local::segment_path(active.segment);
            let file = std::fs::File::open(root.join("cache").join(path.0)).unwrap();
            let through = engine.cloud_durable_sequence().expect("shared frontier");
            if private.wal.is_none()
                && private.anchor_sequence >= through
                && file.metadata().unwrap().len() == active.end
            {
                active.verify(file).expect("exact active WAL prefix");
                return;
            }
            assert!(
                Instant::now() < deadline,
                "flushed WAL did not retire through {through}: private={private:?}, local={local:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait_for_retired_tables(store: &Path) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while super::cloud_sst_fixture::sst_object_names(&store.join("sst")).len() != 1 {
            assert!(Instant::now() < deadline, "retired tables were not deleted");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn should_keep_the_shared_manifest_small_when_compactions_retire_many_tables() {
        // Arrange
        let dir = tempfile::tempdir().expect("tempdir");
        let options = OpenOptions::cloud_simulated(dir.path(), "test-bucket", "retired")
            .background_compaction(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.create_column_family("data").expect("create CF");
        let store = dir.path().join("cloud_store");
        let round = |value: u32| {
            for _ in 0..2 {
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin");
                tx.put(b"key".to_vec(), value.to_be_bytes().to_vec(), None)
                    .expect("put");
                tx.commit(WriteOptions::cloud_async()).expect("commit");
                engine.flush_cf(&cf).expect("flush");
            }
            engine.compact_all().expect("compact");
            wait_for_retired_tables(&store);
            super::selected_cloud_root(dir.path()).manifest.length
        };

        // Act
        let first = round(0);
        for value in 1..=11 {
            round(value);
        }
        // The next catalog edit can remove retirement records after the
        // sweep confirms deletion. The filesystem listing can settle first.
        let last = (12..=15).map(round).min().expect("settled rounds");
        engine.shutdown(Duration::from_secs(10)).expect("shutdown");
        let reopened = Engine::open(options).expect("reopen");
        let family = reopened.get_column_family("data").expect("reopened family");
        let tx = reopened
            .begin_tx(family.id(), TransactionMode::ReadOnly)
            .expect("read after reopen");

        // Assert: only the tables of the latest edits can still be listed.
        assert!(last <= 2 * first, "{first} bytes grew to {last}");
        assert_eq!(
            tx.get(b"key").expect("get latest row").as_deref(),
            Some(15_u32.to_be_bytes().as_slice())
        );
    }

    fn sst_bytes(path: &Path) -> u64 {
        let entries = match std::fs::read_dir(path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
            Err(error) => panic!("observe SST bytes in {}: {error}", path.display()),
        };
        entries
            .map(|entry| entry.expect("SST directory entry"))
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
            .map(|entry| entry.metadata().expect("SST metadata").len())
            .sum()
    }

    #[test]
    fn should_report_remote_read_costs_only_for_the_engine_performing_cold_reads() {
        // Arrange
        let directory = tempfile::tempdir().expect("database directory");
        let other_directory = tempfile::tempdir().expect("independent database directory");
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "read-costs")
            .background_compaction(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("seed engine");
        let cf = engine.create_column_family("data").expect("create CF");
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("write transaction");
        tx.put(b"key".to_vec(), b"value".to_vec(), None)
            .expect("put");
        // Keep the first block outside the V12 tail loaded with the pin.
        let padding = crate::hybrid_storage::incompressible_value(128 * 1024, 7);
        tx.put(b"z".to_vec(), padding, None).unwrap();
        tx.commit(WriteOptions::cloud_strict())
            .expect("cloud commit");
        engine.flush_cf(&cf).expect("flush");
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);
        let mut engine = Engine::open(options).expect("cold engine");
        let mut unrelated = Engine::open(
            OpenOptions::cloud_simulated(other_directory.path(), "bucket", "other-read-costs")
                .background_compaction(false)
                .build()
                .expect("independent options"),
        )
        .expect("independent engine");
        let cf = engine.get_column_family("data").expect("recovered CF");
        let before = engine
            .metrics()
            .get_runtime_metrics()
            .expect("before metrics");
        // Act
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        assert_eq!(
            tx.get(b"key").expect("cold read").as_deref(),
            Some(b"value".as_slice())
        );
        let cold = engine
            .metrics()
            .get_runtime_metrics()
            .expect("cold metrics");
        assert_eq!(
            tx.get(b"key").expect("warm read").as_deref(),
            Some(b"value".as_slice())
        );
        let warm = engine
            .metrics()
            .get_runtime_metrics()
            .expect("warm metrics");
        let other = unrelated
            .metrics()
            .get_runtime_metrics()
            .expect("other metrics");
        // Assert
        assert!(cold.remote_range_requests_total > before.remote_range_requests_total);
        assert!(cold.remote_range_bytes_total > before.remote_range_bytes_total);
        assert!(cold.remote_range_latency_ns_total > before.remote_range_latency_ns_total);
        assert!(cold.remote_range_latency_ns_max > 0);
        assert_eq!(cold.remote_range_failures_total, 0);
        assert_eq!(
            warm.remote_range_requests_total,
            cold.remote_range_requests_total
        );
        assert_eq!(warm.remote_range_bytes_total, cold.remote_range_bytes_total);
        assert_eq!(other.remote_range_requests_total, 0);
        assert_eq!(other.remote_range_bytes_total, 0);
        assert_eq!(sst_bytes(&directory.path().join("cache")), 0);
        drop(tx);
        engine
            .shutdown(Duration::from_secs(30))
            .expect("shutdown reader");
        unrelated
            .shutdown(Duration::from_secs(30))
            .expect("shutdown unrelated");
    }

    #[test]
    fn should_operate_cloud_database_when_inventory_exceeds_local_cache() {
        // Arrange
        let dir = tempfile::tempdir().expect("database directory");
        let local_budget = 1024 * 1024;
        let options = OpenOptions::cloud_simulated(dir.path(), "bucket", "remote-sst")
            .local_storage_budget(local_budget)
            .background_compaction(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.create_column_family("data").expect("create CF");
        // Distinct values prevent repeated-value compression from hiding the
        // relationship between cloud inventory and the ephemeral disk budget.
        let mut random = 0x9e37_79b9_u32;
        let values: Vec<Vec<u8>> = (0..12)
            .map(|_| {
                (0..96 * 1024)
                    .map(|_| {
                        random ^= random << 13;
                        random ^= random >> 17;
                        random ^= random << 5;
                        random.to_le_bytes()[0]
                    })
                    .collect()
            })
            .collect();

        // Act
        for (index, value) in values.iter().enumerate() {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(format!("key-{index}").into_bytes(), value.clone(), None)
                .expect("put");
            tx.commit(WriteOptions::cloud_strict())
                .expect("cloud commit");
            engine.flush_cf(&cf).expect("flush");
            assert_eq!(
                sst_bytes(&dir.path().join("cache")),
                0,
                "published SSTs must be evicted"
            );
            // Flush acknowledgement publishes this row's SST. Optional WAL
            // retirement owns a separate completion and disk charge; observe
            // it before seeding the next row in this SST-inventory fixture.
            wait_for_flushed_wal_retirement(&engine, dir.path());
        }
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);
        assert!(sst_bytes(&dir.path().join("cloud_store/sst")) > local_budget);
        let mut reopened = Engine::open(options).expect("cold reopen");
        assert_eq!(
            sst_bytes(&dir.path().join("cache")),
            0,
            "startup must not hydrate SSTs"
        );
        let cf = reopened.get_column_family("data").expect("recovered CF");
        {
            let tx = reopened
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("read transaction");
            for (index, value) in values.iter().enumerate() {
                assert_eq!(
                    tx.get(format!("key-{index}").as_bytes())
                        .expect("remote read")
                        .as_deref(),
                    Some(value.as_slice())
                );
            }
        }
        reopened.compact_all().expect("remote input compaction");

        // Assert
        assert_eq!(
            sst_bytes(&dir.path().join("cache")),
            0,
            "reads and compaction must leave published SSTs remote"
        );
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        for (index, value) in values.iter().enumerate() {
            assert_eq!(
                tx.get(format!("key-{index}").as_bytes())
                    .expect("compacted read")
                    .as_deref(),
                Some(value.as_slice())
            );
        }
        drop(tx);
        let verification = reopened
            .storage_verifier()
            .verify_storage(Duration::from_secs(30))
            .expect("verify remote-only SSTs");
        assert!(
            !verification.authoritative,
            "cloud verification is scoped to the captured cut"
        );
        assert!(verification.data_blocks_verified > 0);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown reopened engine");
    }

    #[test]
    fn should_report_corrupt_remote_data_block_when_read_after_metadata_only_startup() {
        // Arrange
        let dir = tempfile::tempdir().expect("database directory");
        let options = OpenOptions::cloud_simulated(dir.path(), "bucket", "corrupt-block")
            .background_compaction(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("open");
        let cf = engine.create_column_family("data").expect("CF");
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("transaction");
        tx.put(b"key".to_vec(), b"value".to_vec(), None)
            .expect("put");
        let padding = crate::hybrid_storage::incompressible_value(128 * 1024, 7);
        tx.put(b"z".to_vec(), padding, None).unwrap();
        tx.commit(WriteOptions::cloud_strict()).expect("commit");
        engine.flush_cf(&cf).expect("flush");
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);
        let path = std::fs::read_dir(dir.path().join("cloud_store/sst"))
            .expect("cloud inventory")
            .map(|entry| entry.expect("read cloud SST directory entry"))
            .find(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
            .expect("published SST")
            .path();
        let mut bytes = std::fs::read(&path).expect("fixture SST");
        let mut reopened = Engine::open(options).expect("admit the intact generation");
        let cf = reopened.get_column_family("data").expect("CF");
        bytes[4] ^= 0x80;
        std::fs::write(path, bytes).expect("inject data-block corruption");

        // Act
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        let result = tx.get(b"key");

        // Assert
        assert!(
            result.is_err(),
            "corruption must not be returned as a missing key"
        );
        assert_eq!(sst_bytes(&dir.path().join("cache")), 0);
        drop(tx);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");
    }
}

mod cloud_sst_refusal {
    //! Strict writable startup refuses remote loss and retains a verified cache file.

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;

    #[test]
    fn should_preserve_local_sst_when_strict_startup_refuses_remote_damage() {
        for remote_failure in ["missing", "truncated", "same-size corruption"] {
            // Arrange
            let dir = tempfile::tempdir().expect("database directory");
            let options = OpenOptions::cloud_simulated(dir.path(), "bucket", "salvage-local")
                .background_compaction(false)
                .build()
                .expect("options");
            let mut engine = Engine::open(options).expect("open");
            let cf = engine.create_column_family("data").expect("column family");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(b"key".to_vec(), b"verified local value".to_vec(), None)
                .expect("put");
            tx.commit(WriteOptions::cloud_strict())
                .expect("cloud commit");
            engine.flush_cf(&cf).expect("flush");
            engine.shutdown(Duration::from_secs(30)).expect("shutdown");
            drop(engine);
            let remote = std::fs::read_dir(dir.path().join("cloud_store/sst"))
                .expect("remote files")
                .map(|entry| entry.expect("remote entry").path())
                .find(|path| path.extension().is_some_and(|extension| extension == "sst"))
                .expect("remote SST");
            let local = dir.path().join("cache").join(remote.file_name().unwrap());
            let original = std::fs::read(&remote).unwrap();
            std::fs::write(&local, &original).expect("preserve valid local copy");
            match remote_failure {
                "missing" => std::fs::remove_file(&remote).expect("remove remote"),
                "truncated" => {
                    std::fs::write(&remote, b"invalid remote object").expect("invalidate remote");
                }
                _ => {
                    let mut bytes = std::fs::read(&remote).expect("read remote SST");
                    bytes[0] ^= 1;
                    std::fs::write(&remote, bytes).expect("corrupt remote without changing size");
                }
            }
            // Act
            let result = Engine::open(
                OpenOptions::cloud_simulated(dir.path(), "bucket", "salvage-local")
                    .background_compaction(false)
                    .build()
                    .expect("strict options"),
            );

            // Assert
            assert!(matches!(
                result,
                Err(cntryl_midge::MidgeError::Corruption(_))
            ));
            assert_eq!(std::fs::read(&local).unwrap(), original);
        }
    }
}

mod cloud_provider_validation {
    use cntryl_midge::{CloudProviderConfig, GcsApiStyle, GcsCredentialSource};

    #[test]
    fn should_select_json_api_given_application_default_gcs_credentials() {
        // Arrange
        let provider = CloudProviderConfig::gcs("bucket");

        // Act
        let configured = provider
            .with_gcs_credentials(GcsCredentialSource::application_default())
            .expect("configure GCS credentials");

        // Assert
        assert!(
            matches!(configured, CloudProviderConfig::Gcs(config) if config.api_style() == GcsApiStyle::Json)
        );
    }

    #[cfg(feature = "cloud-oci")]
    mod oci {
        use cntryl_midge::{
            CloudProviderConfig, CloudStorageLocation, MemoryBudget, MidgeError, OpenOptions,
            S3CredentialSource,
        };

        #[test]
        fn should_reject_unsafe_oci_endpoint_given_open_options_when_endpoint_is_overridden() {
            // Arrange
            let invalid_endpoints = [
                "ftp://objectstorage.example.test",
                "https://user:secret@objectstorage.example.test",
                "https://objectstorage.example.test?credential=secret",
                "https://objectstorage.example.test#fragment",
            ];

            // Act
            let errors = invalid_endpoints.map(|endpoint| {
                let cache = tempfile::tempdir().expect("temporary OCI cache");
                let provider = CloudProviderConfig::oci_object_storage(
                    "namespace",
                    "bucket",
                    "us-phoenix-1",
                    S3CredentialSource::access_key("access", "secret"),
                )
                .with_endpoint(endpoint)
                .expect("OCI supports endpoint overrides");
                OpenOptions::cloud(
                    cache.path(),
                    CloudStorageLocation::new(provider, "validation/"),
                )
                .memory_budget(MemoryBudget::Bytes(8 * 1024 * 1024))
                .build()
                .expect_err("unsafe OCI endpoint must fail before engine startup")
            });

            // Assert
            for error in errors {
                assert!(matches!(
                    error,
                    MidgeError::InvalidArgument(message) if message.contains("endpoint")
                ));
            }
        }
    }
}

mod cloud_write_durability {
    //! Cloud visibility and recovery at acknowledged durability boundaries.

    use crate::common::{open_with_mode, opts_for_mode};
    use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};
    use cntryl_midge::{
        CloudProviderConfig, CloudStorageLocation, Engine, OpenOptions, TransactionMode,
        WriteOptions,
    };
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    fn provider_options(
        cache: &Path,
        store: &SimulatedObjectStore,
        clock: &SimulatedClock,
    ) -> OpenOptions {
        OpenOptions::cloud(
            cache,
            CloudStorageLocation::new(
                CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
                "acknowledged/",
            ),
        )
        .object_store_for_testing(Arc::new(store.process()))
        .lease_clock_for_testing(Arc::new(clock.clone()))
        .lease_ttl(Duration::from_secs(18))
        .background_compaction(false)
        .build()
        .expect("provider durability options")
    }

    #[test]
    fn should_read_exact_committed_values_when_using_cloud_async() {
        // Arrange
        let opts = opts_for_mode("cloud");
        let engine = open_with_mode(&opts, "cloud");
        let cf = engine.create_column_family("test").expect("create cf");
        let cf_id = cf.id();

        // Act
        for i in 0..100 {
            let mut tx = engine
                .begin_tx(cf_id, TransactionMode::ReadWrite)
                .expect("begin");
            let key = format!("key_{i:04}");
            let value = format!("value_{i:04}");
            tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)
                .unwrap();
            tx.commit(WriteOptions::cloud_async()).unwrap();
        }

        // Assert
        for i in 0..100 {
            let tx = engine
                .begin_tx(cf_id, TransactionMode::ReadOnly)
                .expect("begin");
            let key = format!("key_{i:04}");
            assert_eq!(
                tx.get(key.as_bytes()).unwrap(),
                Some(bytes::Bytes::from(format!("value_{i:04}")))
            );
        }
    }

    #[test]
    fn should_recover_strictly_acknowledged_value_without_later_flush_or_shutdown() {
        // Arrange
        let cache = tempfile::tempdir().expect("writer cache");
        let fresh_cache = tempfile::tempdir().expect("fresh cache");
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let mut engine =
            Engine::open(provider_options(cache.path(), &store, &clock)).expect("writer");
        let cf = engine.get_column_family("default").expect("default family");
        let cf_id = cf.id();

        // Act: freeze only remote state present at the strict ACK boundary.
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(b"strict_key".to_vec(), b"strict_value".to_vec(), None)
            .unwrap();

        tx.commit(WriteOptions::cloud_strict()).unwrap();
        let acknowledged = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
        engine
            .shutdown(Duration::from_secs(10))
            .expect("close original writer");
        drop(engine);
        clock.advance(Duration::from_secs(36));
        let mut recovered =
            Engine::open(provider_options(fresh_cache.path(), &acknowledged, &clock))
                .expect("recover only acknowledged remote objects");

        // Assert
        let cf = recovered
            .get_column_family("default")
            .expect("recovered family");
        let tx = recovered
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin");
        assert_eq!(
            tx.get(b"strict_key").unwrap(),
            Some(bytes::Bytes::from_static(b"strict_value"))
        );
        let rows = tx
            .scan(&cntryl_midge::Query::new())
            .expect("recovered scan")
            .try_collect()
            .expect("complete recovered state");
        assert_eq!(
            rows,
            vec![(
                bytes::Bytes::from_static(b"strict_key"),
                bytes::Bytes::from_static(b"strict_value")
            )]
        );
        drop(tx);
        recovered
            .shutdown(Duration::from_secs(10))
            .expect("close recovered engine");
    }

    #[test]
    fn should_flush_cloud_segments_on_shutdown() {
        // Arrange
        let cache = tempfile::tempdir().expect("writer cache");
        let fresh_cache = tempfile::tempdir().expect("fresh cache");
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let mut engine =
            Engine::open(provider_options(cache.path(), &store, &clock)).expect("writer");
        let cf = engine.get_column_family("default").expect("default family");
        let cf_id = cf.id();

        // Act: Write data with background CloudAsync
        for i in 0..50 {
            let mut tx = engine
                .begin_tx(cf_id, TransactionMode::ReadWrite)
                .expect("begin");
            let key = format!("shutdown_key_{i:04}");
            let value = format!("shutdown_value_{i:04}");
            tx.put(key.as_bytes().to_vec(), value.as_bytes().to_vec(), None)
                .unwrap();
            tx.commit(WriteOptions::cloud_async()).unwrap();
        }

        engine
            .shutdown(std::time::Duration::from_secs(5))
            .expect("bounded cloud shutdown");

        drop(engine);
        // Assert: a different cache can recover every acknowledged value.
        let mut reopened = Engine::open(provider_options(fresh_cache.path(), &store, &clock))
            .expect("fresh-cache recovery");
        let cf = reopened.get_column_family("default").expect("get cf");
        let cf_id = cf.id();
        let tx = reopened
            .begin_tx(cf_id, TransactionMode::ReadOnly)
            .expect("recovery snapshot");
        for i in 0..50 {
            let key = format!("shutdown_key_{i:04}");
            let value = format!("shutdown_value_{i:04}");
            assert_eq!(
                tx.get(key.as_bytes()).unwrap(),
                Some(bytes::Bytes::from(value.into_bytes())),
                "key {key} must be recovered after a shutdown that flushed cloud segments"
            );
        }
        let rows = tx
            .scan(&cntryl_midge::Query::new())
            .expect("shutdown recovery scan")
            .try_collect()
            .expect("complete shutdown recovery state");
        let expected: Vec<_> = (0..50)
            .map(|i| {
                (
                    bytes::Bytes::from(format!("shutdown_key_{i:04}")),
                    bytes::Bytes::from(format!("shutdown_value_{i:04}")),
                )
            })
            .collect();
        assert_eq!(rows, expected);
        drop(tx);
        reopened
            .shutdown(Duration::from_secs(10))
            .expect("close recovered engine");
    }
}

mod engine_cloud {
    //! Cloud-mode integration tests with real assertions.

    use crate::common::*;
    use bytes::Bytes;
    use cntryl_midge::Query;

    #[test]
    fn should_create_column_family_given_cloud_mode_when_requested() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");

        // Act
        let cf = engine.create_column_family("test").expect("create cf");

        // Assert
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin read transaction");
        assert_eq!(tx.get(b"missing_key").expect("read missing key"), None);
    }

    #[test]
    fn should_read_written_value_given_cloud_mode_when_written_and_read() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin write transaction");
        tx.put(b"cloud_key".to_vec(), b"cloud_value".to_vec(), None)
            .expect("put cloud value");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit cloud write");

        // Assert
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin read transaction");
        assert_eq!(
            tx.get(b"cloud_key").expect("read cloud key"),
            Some(Bytes::from_static(b"cloud_value"))
        );
    }

    #[test]
    fn should_read_committed_transaction_value_given_cloud_mode_when_committed() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        // Act
        let mut txn = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin transaction");
        txn.put(b"tx_key1".to_vec(), b"tx_value1".to_vec(), None)
            .expect("put transaction value");
        txn.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit cloud transaction");

        // Assert
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin read transaction");
        assert_eq!(
            tx.get(b"tx_key1").expect("read transaction key"),
            Some(Bytes::from_static(b"tx_value1"))
        );
    }

    #[test]
    fn should_scan_inserted_keys_given_cloud_mode_when_range_scanned() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        for i in 0..20 {
            let key = format!("cloud_scan_{i:02}");
            let mut tx = engine
                .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
                .expect("begin scan seed transaction");
            tx.put(key.as_bytes().to_vec(), b"value".to_vec(), None)
                .expect("put scan seed value");
            tx.commit(cntryl_midge::WriteOptions::cloud_async())
                .expect("commit scan seed transaction");
        }

        // Act
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin scan transaction");
        let results = tx
            .scan(&Query::new())
            .expect("scan cloud keys")
            .try_collect()
            .expect("collect cloud keys");

        // Assert
        let expected: Vec<_> = (0..20)
            .map(|i| {
                (
                    Bytes::from(format!("cloud_scan_{i:02}")),
                    Bytes::from_static(b"value"),
                )
            })
            .collect();
        assert_eq!(results, expected);
    }

    #[test]
    fn should_preserve_snapshot_value_given_cloud_mode_when_overwritten_after_snapshot() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin seed transaction");
        tx.put(b"snap_key".to_vec(), b"snap_v1".to_vec(), None)
            .expect("put initial snapshot value");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit seed transaction");

        let snapshot = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin snapshot transaction");

        // Act
        let mut tx2 = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin overwrite transaction");
        tx2.put(b"snap_key".to_vec(), b"snap_v2".to_vec(), None)
            .expect("put overwrite value");
        tx2.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit overwrite transaction");

        // Assert
        assert_eq!(
            snapshot.get(b"snap_key").expect("read snapshot key"),
            Some(Bytes::from_static(b"snap_v1"))
        );
        let current = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin current read transaction");
        assert_eq!(
            current.get(b"snap_key").expect("read current key"),
            Some(Bytes::from_static(b"snap_v2"))
        );
    }

    #[test]
    fn should_hide_deleted_key_given_cloud_mode_when_deleted() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin seed transaction");
        tx.put(b"del_key".to_vec(), b"to_delete".to_vec(), None)
            .expect("put delete seed value");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit seed transaction");

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin delete transaction");
        tx.delete(b"del_key".to_vec()).expect("delete cloud key");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit delete transaction");

        // Assert
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin verification transaction");
        assert_eq!(tx.get(b"del_key").expect("read deleted key"), None);
    }

    #[test]
    fn should_apply_last_write_wins_given_cloud_mode_when_multiple_writes() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("cloud"), "cloud");
        let cf = engine.create_column_family("test").expect("create cf");

        // Act
        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin first write transaction");
        tx.put(b"lww_key".to_vec(), b"v1".to_vec(), None)
            .expect("put first value");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit first write");

        let mut tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin second write transaction");
        tx.put(b"lww_key".to_vec(), b"v2".to_vec(), None)
            .expect("put second value");
        tx.commit(cntryl_midge::WriteOptions::cloud_async())
            .expect("commit second write");

        // Assert
        let tx = engine
            .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin read transaction");
        assert_eq!(
            tx.get(b"lww_key").expect("read lww key"),
            Some(Bytes::from_static(b"v2"))
        );
    }
}

mod cloud_snapshot_retirement {
    use super::selected_sst_names;
    use crate::cloud_wal_fixture::reset_dir;
    use cntryl_midge::{Engine, OpenOptions, Transaction, TransactionMode, WriteOptions};
    use std::time::Duration;

    fn publish_version(engine: &Engine, value: &[u8], seed: bool) {
        let cf = engine.get_column_family("default").expect("default CF");
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .unwrap();
        tx.put(b"snapshot-key".to_vec(), value.to_vec(), None)
            .unwrap();
        if seed {
            tx.put(b"shared-key".to_vec(), b"shared".to_vec(), None)
                .unwrap();
        }
        tx.commit(WriteOptions::cloud_strict())
            .expect("strict commit");
        engine.flush_cf(&cf).expect("publish SST");
    }

    fn snapshot(engine: &Engine) -> Transaction {
        let cf = engine.get_column_family("default").expect("default CF");
        engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap()
    }

    fn assert_visible(tx: &Transaction, value: &[u8]) {
        assert_eq!(tx.get(b"snapshot-key").unwrap().as_deref(), Some(value));
        assert_eq!(
            tx.get(b"shared-key").unwrap().as_deref(),
            Some(&b"shared"[..])
        );
    }

    #[test]
    fn should_keep_shared_sst_pinned_across_snapshot_generations_until_final_release() {
        // Arrange: both generations require a key that only the first SST supplies.
        let directory = tempfile::tempdir().expect("database directory");
        let root = directory.path();
        let options = OpenOptions::cloud_simulated(root, "bucket", "snapshot-retirement")
            .background_compaction(false)
            .build()
            .expect("options");
        let mut predecessor = Engine::open(options.clone()).expect("open predecessor");
        publish_version(&predecessor, b"before", true);
        let inputs = selected_sst_names(&predecessor);
        assert_eq!(inputs.len(), 1);
        let old_sst = inputs.first().unwrap();
        let path = root.join("cloud_store/sst").join(old_sst);
        let original = std::fs::read(&path).expect("predecessor SST");
        predecessor.shutdown(Duration::from_secs(30)).unwrap();
        drop(predecessor);
        let mut successor = Engine::open(options.clone()).expect("open successor");
        let first = snapshot(&successor);
        assert_visible(&first, b"before");
        publish_version(&successor, b"after", false);
        let second = snapshot(&successor);
        assert_visible(&second, b"after");
        let shared = selected_sst_names(&successor);
        assert!(shared.contains(old_sst));
        assert_eq!(shared.len(), 2);

        // Act: retire both input tables from the current selection.
        successor.compact_all().expect("compact successor SSTs");

        // Assert: both snapshots still need the predecessor after publication.
        let live = selected_sst_names(&successor);
        assert!(!live.is_empty());
        assert!(live.is_disjoint(&shared));
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert_visible(&first, b"before");
        assert_visible(&second, b"after");
        drop(first);
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert_visible(&second, b"after");
        drop(second);

        // The final release lets the writer delete the inherited table.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while path.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "{} remains",
                path.display()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        successor.shutdown(Duration::from_secs(30)).unwrap();
        drop(successor);

        reset_dir(&root.join("cache"));
        let mut reopened = Engine::open(options).expect("cold reopen after release");
        assert_eq!(selected_sst_names(&reopened), live);
        assert_visible(&snapshot(&reopened), b"after");
        reopened.shutdown(Duration::from_secs(30)).unwrap();
    }
}

mod cloud_wal_strict_refusal {
    //! Strict writable startup refuses a damaged published cloud WAL chain.
    use crate::cloud_wal_fixture::put_default;
    use cntryl_midge::__internal::simulation::StoreImage;
    use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    fn options(path: &Path, store: &SimulatedObjectStore, clock: &SimulatedClock) -> OpenOptions {
        OpenOptions::cloud_simulated(path, "bucket", "chain")
            .object_store_for_testing(Arc::new(store.clone()))
            .lease_clock_for_testing(Arc::new(clock.clone()))
            .background_compaction(false)
            .lease_ttl(Duration::from_secs(18))
            .lease_clock_skew_tolerance(Duration::from_millis(100))
            .build()
            .expect("options")
    }

    fn crashed_store(clock: &SimulatedClock) -> SimulatedObjectStore {
        let live = tempfile::tempdir().expect("live cache");
        let store = SimulatedObjectStore::versioned(Schedule::Eager);
        let process = store.process();
        let mut engine = Engine::open(options(live.path(), &process, clock)).expect("open");
        for key in [b"x", b"y", b"z"] {
            put_default(&engine, key, b"value", WriteOptions::cloud_strict());
        }
        process.process_crash();
        let _ = engine.shutdown(Duration::from_millis(200));
        drop(engine);
        clock.advance(Duration::from_mins(1));
        store
    }

    fn intact_chain(clock: &SimulatedClock) -> (StoreImage, String) {
        let store = crashed_store(clock);
        let image = store.image();
        let segments = image
            .objects
            .keys()
            .filter(|key| key.starts_with("wal/"))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            segments.len(),
            3,
            "each strict commit seals one WAL segment"
        );

        // A fresh cache can recover the intact image before losing the middle link.
        let intact = SimulatedObjectStore::from_image(Schedule::Eager, &image);
        let good_cache = tempfile::tempdir().expect("control cache");
        let mut recovered =
            Engine::open(options(good_cache.path(), &intact, clock)).expect("intact chain");
        let tx = recovered
            .begin_tx(0, TransactionMode::ReadOnly)
            .expect("read");
        for key in [b"x", b"y", b"z"] {
            assert_eq!(tx.get(key).unwrap().as_deref(), Some(b"value".as_slice()));
        }
        drop(tx);
        recovered
            .shutdown(Duration::from_secs(10))
            .expect("release");
        (image, segments[1].clone())
    }

    fn assert_chain_refused(image: &StoreImage, clock: &SimulatedClock) {
        let cache = tempfile::tempdir().expect("private cache");
        let broken = SimulatedObjectStore::from_image(Schedule::Eager, image);
        let opened = Engine::open(options(cache.path(), &broken, clock));
        let Err(error) = opened else {
            panic!("admitted incomplete cloud WAL");
        };
        assert!(matches!(error, MidgeError::Corruption(_)), "{error:?}");
        assert_eq!(
            broken.image().objects,
            image.objects,
            "refusal changed shared data"
        );
    }

    #[test]
    fn should_refuse_a_lost_cloud_segment_during_writable_startup() {
        // Arrange
        let clock = SimulatedClock::new();
        let (mut image, middle) = intact_chain(&clock);

        // Act
        image
            .objects
            .remove(&middle)
            .expect("remove the middle segment");

        // Assert
        assert_chain_refused(&image, &clock);
    }

    #[test]
    fn should_refuse_a_corrupt_cloud_segment_during_writable_startup() {
        // Arrange
        let clock = SimulatedClock::new();
        let (mut image, middle) = intact_chain(&clock);

        // Act
        let segment = image.objects.get_mut(&middle).expect("middle segment");
        *segment.last_mut().expect("nonempty sealed segment") ^= 1;

        // Assert
        assert_chain_refused(&image, &clock);
    }
}
