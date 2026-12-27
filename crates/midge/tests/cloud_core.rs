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

#[path = "cloud_core/format10_outage.rs"]
mod format10_outage;

#[path = "cloud_core/remote_block_cache.rs"]
mod remote_block_cache;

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
            let active =
                cntryl_midge::__internal::wal::segment_file_name(metrics.wal_current_segment_id);
            let sealed_remains = std::fs::read_dir(root.join("wal"))
                .expect("local WAL directory")
                .map(|entry| entry.expect("local WAL entry"))
                .any(|entry| {
                    entry.path().extension().is_some_and(|ext| ext == "wal")
                        && entry.file_name().to_str() != Some(active.as_str())
                });
            let empty_active = std::fs::metadata(root.join("wal").join(active)).is_ok_and(|file| {
                file.len() == cntryl_midge::__internal::wal::segment::HEADER_LEN as u64
            });
            if !sealed_remains && empty_active {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "flushed WAL must retire before the next independent row: sealed={sealed_remains}, local={local:?}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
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
        assert_eq!(sst_bytes(&directory.path().join("sst")), 0);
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
                sst_bytes(&dir.path().join("sst")),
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
            sst_bytes(&dir.path().join("sst")),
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
            sst_bytes(&dir.path().join("sst")),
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
            "cloud-mode verification must not claim full remote authority"
        );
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
        bytes[4] ^= 0x80;
        std::fs::write(path, bytes).expect("inject data-block corruption");

        // Act
        let mut reopened = Engine::open(options).expect("startup only validates metadata");
        let cf = reopened.get_column_family("data").expect("CF");
        let tx = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        let result = tx.get(b"key");

        // Assert
        assert!(
            result.is_err(),
            "corruption must not be returned as a missing key"
        );
        assert_eq!(sst_bytes(&dir.path().join("sst")), 0);
        drop(tx);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");
    }
}

mod cloud_salvage_local {
    //! Explicit salvage may read a verified local SST when cloud authority is lost.

    use cntryl_midge::{
        Engine, EngineHealth, OpenOptions, RecoveryPolicy, TransactionMode, WriteOptions,
    };
    use std::time::Duration;

    #[test]
    fn should_read_verified_local_sst_during_salvage_when_remote_object_is_missing_or_invalid() {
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
            let local = dir.path().join("sst").join(remote.file_name().unwrap());
            std::fs::create_dir_all(local.parent().unwrap()).expect("local cache directory");
            std::fs::copy(&remote, &local).expect("preserve valid local copy");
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
            let salvage_options =
                OpenOptions::cloud_simulated(dir.path(), "bucket", "salvage-local")
                    .background_compaction(false)
                    .recovery_policy(RecoveryPolicy::Salvage)
                    .build()
                    .expect("salvage options");
            // Act
            let mut reopened = Engine::open(salvage_options).expect("salvage reopen");
            let cf = reopened.get_column_family("data").expect("recovered CF");
            let tx = reopened
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("read transaction");
            let actual = tx.get(b"key").expect("verified salvage read");
            // Assert
            assert_eq!(actual.as_deref(), Some(b"verified local value".as_slice()));
            assert!(
                local.exists(),
                "salvage must preserve the only verified SST copy"
            );
            assert_eq!(
                reopened
                    .metrics()
                    .get_runtime_metrics()
                    .expect("metrics")
                    .health,
                EngineHealth::SalvageMode
            );
            drop(tx);
            reopened
                .storage_verifier()
                .verify_storage(Duration::from_secs(30))
                .expect("verify salvage local copy");
            reopened
                .shutdown(Duration::from_secs(30))
                .expect("salvage shutdown");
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
        let store = SimulatedObjectStore::new(Schedule::Eager);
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
        let store = SimulatedObjectStore::new(Schedule::Eager);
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

mod cloud_snapshot_orphan_sweep {
    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::path::Path;
    use std::time::{Duration, Instant};

    fn remote_sst_names(root: &Path) -> Vec<String> {
        let directory = root.join("cloud_store/sst");
        let mut names = std::fs::read_dir(directory)
            .expect("remote SST inventory")
            .map(|entry| {
                entry
                    .expect("remote SST entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| {
                Path::new(name)
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("sst"))
            })
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    fn wait_for_sweep(engine: &Engine, previous_attempts: u64) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("read sweep metrics");
            if metrics.cloud_orphan_list_attempts > previous_attempts {
                return metrics.cloud_orphan_list_attempts;
            }
            assert!(Instant::now() < deadline, "idle sweeper did not run");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_for_remote_reclaim(engine: &Engine, root: &Path, sst_name: &str) {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            if !root.join("cloud_store/sst").join(sst_name).exists() {
                return;
            }
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("read reclaim metrics");
            assert!(
                Instant::now() < deadline,
                "sweeper did not reclaim {sst_name}; metrics={metrics:?}"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn wait_for_retained_sweep(engine: &Engine, previous_retained: u64) {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("read retained sweep metrics");
            if metrics.cloud_orphan_retained > previous_retained {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "idle sweeper did not observe the remaining snapshot SST protection"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn assert_cold_reopen_after_reclaim(options: OpenOptions, root: &Path, old_sst: &str) {
        let mut reopened = Engine::open(options).expect("reopen after scheduled sweep");
        let cf = reopened
            .get_column_family("default")
            .expect("default CF after reopen");
        let read = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin recovery read");
        assert_eq!(
            read.get(b"snapshot-key").expect("read recovered value"),
            Some(bytes::Bytes::from_static(b"after"))
        );
        drop(read);
        assert!(
            !root.join("cloud_store/sst").join(old_sst).exists(),
            "cold reopen must not restore the reclaimed predecessor SST"
        );
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown reopened engine");
    }

    fn seed_predecessor_sst(options: &OpenOptions, root: &Path) -> String {
        let mut predecessor = Engine::open(options.clone()).expect("open predecessor");
        let cf = predecessor
            .get_column_family("default")
            .expect("default CF");
        let mut seed = predecessor
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin seed transaction");
        seed.put(b"snapshot-key".to_vec(), b"before".to_vec(), None)
            .expect("seed value");
        seed.commit(WriteOptions::cloud_strict())
            .expect("strict seed commit");
        predecessor.flush_cf(&cf).expect("publish predecessor SST");
        let old_sst = remote_sst_names(root)
            .into_iter()
            .next()
            .expect("predecessor SST");
        predecessor
            .shutdown(Duration::from_secs(30))
            .expect("shutdown predecessor");
        drop(predecessor);
        old_sst
    }

    fn publish_compacted_successor(
        options: &OpenOptions,
        old_sst: &str,
        root: &Path,
    ) -> (
        Engine,
        cntryl_midge::Transaction,
        cntryl_midge::Transaction,
        (u64, u64, u64),
    ) {
        let successor = Engine::open(options.clone()).expect("open successor");
        let cf = successor.get_column_family("default").expect("default CF");
        let snapshot = successor
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin public snapshot");
        assert_eq!(
            snapshot.get(b"snapshot-key").expect("read old value"),
            Some(bytes::Bytes::from_static(b"before"))
        );
        let mut overwrite = successor
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin overwrite transaction");
        overwrite
            .put(b"snapshot-key".to_vec(), b"after".to_vec(), None)
            .expect("overwrite value");
        overwrite
            .commit(WriteOptions::cloud_strict())
            .expect("strict overwrite commit");
        successor.flush_cf(&cf).expect("publish successor SST");
        let later_snapshot = successor
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("begin later snapshot generation");
        assert_eq!(
            later_snapshot
                .get(b"snapshot-key")
                .expect("read later snapshot value"),
            Some(bytes::Bytes::from_static(b"after"))
        );
        let later_layout = successor
            .metrics()
            .get_storage_layout()
            .expect("read later generation layout");
        assert!(
            later_layout
                .levels
                .iter()
                .flat_map(|level| &level.files)
                .any(|file| file.name == old_sst),
            "later snapshot generation must still include the shared predecessor SST"
        );
        successor.compact_all().expect("compact successor SSTs");
        let layout = successor
            .metrics()
            .get_storage_layout()
            .expect("read successor layout");
        assert!(
            layout
                .levels
                .iter()
                .flat_map(|level| &level.files)
                .all(|file| file.name != old_sst),
            "compaction must retire the predecessor SST"
        );
        assert!(root.join("cloud_store/sst").join(old_sst).exists());
        let before_sweep = successor
            .metrics()
            .get_runtime_metrics()
            .expect("read initial sweep metrics");
        (
            successor,
            snapshot,
            later_snapshot,
            (
                before_sweep.cloud_orphan_list_attempts,
                before_sweep.cloud_orphan_delete_attempts,
                before_sweep.cloud_orphan_retained,
            ),
        )
    }

    fn assert_pinned_snapshots_survive_sweep(
        successor: &Engine,
        root: &Path,
        old_sst: &str,
        before_sweep: (u64, u64, u64),
        current_lists: u64,
        snapshot: &cntryl_midge::Transaction,
        later_snapshot: &cntryl_midge::Transaction,
    ) {
        let while_pinned = successor
            .metrics()
            .get_runtime_metrics()
            .expect("read pinned sweep metrics");
        assert!(while_pinned.cloud_orphan_retained > before_sweep.2);
        assert_eq!(
            while_pinned.cloud_orphan_delete_attempts, before_sweep.1,
            "a sweep must not attempt to delete the pinned predecessor SST"
        );
        assert!(root.join("cloud_store/sst").join(old_sst).exists());
        assert_eq!(
            snapshot.get(b"snapshot-key").expect("read pinned value"),
            Some(bytes::Bytes::from_static(b"before"))
        );
        assert_eq!(
            later_snapshot
                .get(b"snapshot-key")
                .expect("read later pinned value"),
            Some(bytes::Bytes::from_static(b"after"))
        );
        assert!(
            current_lists > before_sweep.0,
            "the idle sweeper must run at least once"
        );
    }

    fn release_snapshot_generations_and_reclaim(
        successor: &Engine,
        root: &Path,
        old_sst: &str,
        current_lists: u64,
        snapshot: cntryl_midge::Transaction,
        later_snapshot: cntryl_midge::Transaction,
    ) {
        drop(snapshot);
        let after_first_release = successor
            .metrics()
            .get_runtime_metrics()
            .expect("read partial-release metrics");
        wait_for_retained_sweep(successor, after_first_release.cloud_orphan_retained);
        assert!(
            root.join("cloud_store/sst").join(old_sst).exists(),
            "shared SST must remain while the later source generation is pinned"
        );

        drop(later_snapshot);
        let metrics = successor
            .metrics()
            .get_runtime_metrics()
            .expect("read post-release sweep metrics");
        wait_for_sweep(
            successor,
            metrics.cloud_orphan_list_attempts.max(current_lists),
        );
        wait_for_remote_reclaim(successor, root, old_sst);
    }

    #[test]
    fn should_keep_shared_sst_pinned_across_snapshot_generations_until_final_release() {
        // Arrange: predecessor epoch publishes an SST that the successor may sweep.
        let directory = tempfile::tempdir().expect("database directory");
        let root = directory.path();
        let options = OpenOptions::cloud_simulated(root, "bucket", "snapshot-sweep")
            .background_compaction(false)
            .build()
            .expect("options");
        let old_sst = seed_predecessor_sst(&options, root);

        // Act: successor compacts while both snapshot generations are pinned.
        let (mut successor, snapshot, later_snapshot, (prior_lists, prior_deletes, prior_retained)) =
            publish_compacted_successor(&options, &old_sst, root);
        let current_lists = wait_for_sweep(&successor, prior_lists);

        // Assert: the idle sweep retains both the SST and each public read.
        assert_pinned_snapshots_survive_sweep(
            &successor,
            root,
            &old_sst,
            (prior_lists, prior_deletes, prior_retained),
            current_lists,
            &snapshot,
            &later_snapshot,
        );

        // Release generations in order; reclaim only after the last pin drops.
        release_snapshot_generations_and_reclaim(
            &successor,
            root,
            &old_sst,
            current_lists,
            snapshot,
            later_snapshot,
        );
        successor
            .shutdown(Duration::from_secs(30))
            .expect("shutdown successor");
        drop(successor);

        // Reopen from the selected cloud metadata after both collectors have
        // run; the reclaimed predecessor must not be needed for current data.
        assert_cold_reopen_after_reclaim(options, root, &old_sst);
    }
}

mod cloud_wal_salvage_prefix {
    //! Cloud WAL salvage recovers a consistent prefix of history.

    use cntryl_midge::{
        Engine, MidgeError, OpenOptions, RecoveryPolicy, TransactionMode, WriteOptions,
    };
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    fn options(path: &Path, policy: RecoveryPolicy) -> OpenOptions {
        OpenOptions::cloud_simulated(path, "bucket", "salvage-prefix")
            .background_compaction(false)
            .lease_ttl(Duration::from_secs(18))
            .lease_clock_skew_tolerance(Duration::from_millis(100))
            .recovery_policy(policy)
            .build()
            .expect("options")
    }

    /// The crash image still holds the live writer's lease until it expires.
    fn open_after_lease_expiry(path: &Path, policy: RecoveryPolicy) -> Engine {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match Engine::open(options(path, policy)) {
                Err(MidgeError::LeaseHeld(_)) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(100));
                }
                result => return result.expect("open after lease expiry"),
            }
        }
    }

    fn put(engine: &Engine, cf_id: u32, key: &[u8]) {
        let mut tx = engine
            .begin_tx(cf_id, TransactionMode::ReadWrite)
            .expect("transaction");
        tx.put(key.to_vec(), b"value".to_vec(), None).expect("put");
        tx.commit(WriteOptions::cloud_strict())
            .expect("cloud commit");
    }

    fn visible(engine: &Engine, keys: &[&[u8]]) -> Vec<bool> {
        let cf = engine.get_column_family("data").expect("column family");
        let tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        keys.iter()
            .map(|key| tx.get(key).expect("read").is_some())
            .collect()
    }

    fn files(root: &Path) -> Vec<PathBuf> {
        let entries = match std::fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
            Err(error) => panic!("list cloud fixture files {}: {error}", root.display()),
        };
        let mut out = Vec::new();
        for entry in entries {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                out.extend(files(&path));
            } else {
                out.push(path);
            }
        }
        out.sort();
        out
    }

    /// Copy a live engine's files as a crash would leave them.
    ///
    /// The engine writes a manifest object and then moves the pointer to it.
    /// A copy that overlaps this can hold the new pointer without its object,
    /// which no crash leaves behind, so such a copy is taken again.
    fn crash_image(source: &Path, destination: &Path) {
        let committed = || {
            std::fs::read(source.join("cloud_store/metadata/committed-pointer.v1"))
                .expect("committed pointer")
        };
        let give_up = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            assert!(
                std::time::Instant::now() < give_up,
                "manifest publications never paused for a copy"
            );
            let before = committed();
            copy_dir(source, destination);
            if committed() == before {
                return;
            }
            std::fs::remove_dir_all(destination).expect("drop the torn image");
        }
    }

    fn copy_dir(source: &Path, destination: &Path) {
        for path in files(source) {
            // A lease renewal in flight leaves this lock behind, which a real
            // restart must clear by hand; it is not what this image tests.
            if path
                .file_name()
                .is_some_and(|name| name == ".midge_leader.lock")
            {
                continue;
            }
            let target = destination.join(path.strip_prefix(source).expect("prefix"));
            std::fs::create_dir_all(target.parent().expect("parent")).expect("mkdir");
            // The live engine may remove a file mid-copy; the image then
            // matches a crash taken just after that removal.
            match std::fs::copy(&path, &target) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                result => {
                    result.expect("copy");
                }
            }
        }
    }

    #[test]
    fn should_recover_consistent_prefix_when_cloud_salvage_finds_lost_segment() {
        // Arrange: a crash image with three published WAL segments, the
        // middle one corrupted and no local copy left to fill the hole.
        let live = tempfile::tempdir().expect("live directory");
        let image = tempfile::tempdir().expect("crash image");
        let mut engine = Engine::open(options(live.path(), RecoveryPolicy::Strict)).expect("open");
        let cf = engine.create_column_family("data").expect("column family");
        for key in [b"x", b"y", b"z"] {
            put(&engine, cf.id(), key);
        }
        crash_image(live.path(), image.path());
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        let segments: Vec<_> = files(&image.path().join("cloud_store/wal/epochs"))
            .into_iter()
            .filter(|path| path.extension().is_some_and(|extension| extension == "wal"))
            .collect();
        assert!(segments.len() >= 3, "each strict commit seals a segment");
        let mut bytes = std::fs::read(&segments[1]).expect("read segment");
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&segments[1], bytes).expect("corrupt segment");
        for path in files(&image.path().join("wal")) {
            std::fs::remove_file(path).expect("drop local WAL copy");
        }

        // Act
        let mut salvaged = open_after_lease_expiry(image.path(), RecoveryPolicy::Salvage);
        let after_salvage = visible(&salvaged, &[b"x", b"y", b"z"]);
        let cf = salvaged.get_column_family("data").expect("column family");
        put(&salvaged, cf.id(), b"w");
        salvaged
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");
        let mut reopened =
            Engine::open(options(image.path(), RecoveryPolicy::Strict)).expect("strict reopen");
        let after_reopen = visible(&reopened, &[b"x", b"y", b"z", b"w"]);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");

        // Assert
        assert_eq!(
            after_salvage,
            [true, false, false],
            "no writes past the hole"
        );
        assert_eq!(after_reopen, [true, false, false, true]);
        // Segment 1 was replayed and flushed, so normal pruning may remove it.
        let kept: Vec<bool> = segments.iter().map(|path| path.exists()).collect();
        assert!(
            kept[1..].iter().all(|kept| *kept),
            "salvage keeps unreplayed WAL objects: {kept:?}"
        );
    }

    #[test]
    fn should_not_reuse_set_aside_sequences_when_salvage_open_crashes_before_flush() {
        // Arrange: the same lost-middle-segment crash image as above.
        let live = tempfile::tempdir().expect("live directory");
        let image = tempfile::tempdir().expect("crash image");
        let second_image = tempfile::tempdir().expect("salvage crash image");
        let mut engine = Engine::open(options(live.path(), RecoveryPolicy::Strict)).expect("open");
        let cf = engine.create_column_family("data").expect("column family");
        for key in [b"x", b"y", b"z"] {
            put(&engine, cf.id(), key);
        }
        let set_aside_max = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics")
            .current_sequence;
        crash_image(live.path(), image.path());
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        let segments: Vec<_> = files(&image.path().join("cloud_store/wal/epochs"))
            .into_iter()
            .filter(|path| path.extension().is_some_and(|extension| extension == "wal"))
            .collect();
        assert!(segments.len() >= 3, "each strict commit seals a segment");
        let mut bytes = std::fs::read(&segments[1]).expect("read segment");
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&segments[1], bytes).expect("corrupt segment");
        for path in files(&image.path().join("wal")) {
            std::fs::remove_file(path).expect("drop local WAL copy");
        }
        // The salvage open sets segments 2 and 3 aside, then crashes before
        // anything it accepts is flushed.
        let mut salvaged = open_after_lease_expiry(image.path(), RecoveryPolicy::Salvage);
        crash_image(image.path(), second_image.path());
        salvaged
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");

        // Act
        let mut reopened = open_after_lease_expiry(second_image.path(), RecoveryPolicy::Salvage);
        let cf = reopened.get_column_family("data").expect("column family");
        put(&reopened, cf.id(), b"w");
        let new_sequence = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics")
            .current_sequence;
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown");

        // Assert
        assert!(
            new_sequence > set_aside_max,
            "new write took sequence {new_sequence}, reusing set-aside WAL up to {set_aside_max}"
        );
    }
}
