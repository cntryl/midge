//! Cloud write admission, local disk accounting, and flush progress under pressure.

mod common;

/// The simulator's provider objects are siblings of its private cache.
/// Comparing file identities and lengths catches both rotation and append.
fn private_wal_files(directory: &std::path::Path) -> std::collections::BTreeMap<u64, u64> {
    let cache = directory.join("cache");
    assert!(cache.join("ROOT").is_file(), "missing private selection");
    let files: std::collections::BTreeMap<_, _> = common::wal_segment_files(&cache)
        .into_iter()
        .filter_map(|(id, path)| match path.metadata() {
            Ok(metadata) => Some((id, metadata.len())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("observe private WAL {}: {error}", path.display()),
        })
        .collect();
    assert!(!files.is_empty(), "missing private WAL");
    files
}

mod transaction_spill {
    use cntryl_midge::{
        Engine, HybridStorageBudgetSnapshot, LocalStorageUsage, MidgeError, OpenOptions,
        StorageAdmissionBlock, StorageAdmissionKind, StorageAdmissionReason, TransactionMode,
    };
    use std::time::Duration;

    #[test]
    fn should_expose_typed_storage_pressure_when_transaction_spill_exceeds_local_capacity() {
        // Arrange
        let directory = tempfile::tempdir().expect("database directory");
        let local_budget = 1024 * 1024;
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "typed-metrics")
            .local_storage_budget(local_budget)
            .transaction_memory_pool_size_for_testing(8 * 1024)
            .background_compaction_for_testing(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options).expect("engine");
        let cf = engine.create_column_family("data").expect("column family");
        let mut transaction = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("transaction");

        // Act
        let result = transaction.put(b"oversized".to_vec(), vec![1; 2 * 1024 * 1024], None);
        let snapshot = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        let storage: HybridStorageBudgetSnapshot =
            snapshot.local_storage.expect("cloud disk budget");
        let usage: LocalStorageUsage = storage.usage;
        let pressure: StorageAdmissionBlock =
            storage.blocked_admission.expect("rejected admission");
        drop(transaction);
        engine.shutdown(Duration::from_secs(10)).expect("shutdown");

        // Assert
        assert!(matches!(result, Err(MidgeError::NoSpace(_))));
        assert_eq!(pressure.operation, StorageAdmissionKind::TransactionSpill);
        assert_eq!(pressure.reason, StorageAdmissionReason::LocalCapacity);
        assert!(pressure.requested_bytes > pressure.free_bytes_at_rejection);
        assert!(pressure.attempts > 0);
        assert!(storage.admission_rejections_total >= pressure.attempts);
        assert_eq!(storage.max_local_bytes, local_budget);
        assert_eq!(
            storage.total_committed_bytes,
            usage.wal_bytes
                + usage.transaction_spill_bytes
                + usage.resident_sst_bytes
                + usage.startup_residue_bytes
                + usage.flush_staging_reserved_bytes
                + usage.flush_headroom_reserved_bytes
                + usage.compaction_staging_reserved_bytes
                + usage.wal_headroom_reserved_bytes
        );
        assert_eq!(usage.transaction_spill_bytes, 0);
        assert_eq!(
            storage.free_bytes,
            local_budget.saturating_sub(storage.total_committed_bytes)
        );
    }
}

mod cloud_eventual_flush {
    use crate::common::{opts_for_mode, MidgeOptions};
    #[cfg(feature = "failpoints")]
    use cntryl_midge::OpenOptions;
    use cntryl_midge::{
        CloudWritePolicy, Engine, RuntimeMetricsSnapshot, TransactionMode, WriteOptions,
    };
    use std::thread;
    use std::time::{Duration, Instant};

    const LARGE_MEMTABLE_BYTES: usize = 512 * 1024 * 1024;
    const BUFFERED_TEST_GAP: u64 = 4;

    fn buffered_cloud_policy() -> CloudWritePolicy {
        CloudWritePolicy {
            eventual_flush_segment_gap: BUFFERED_TEST_GAP,
            wal_seal_min_segment_bytes: usize::MAX,
            wal_seal_max_flush_delay: Duration::from_hours(1),
            wal_seal_max_pending_writes: 1,
            ..CloudWritePolicy::default()
        }
    }

    fn open_large_cloud_engine(opts: &MidgeOptions) -> Engine {
        let mut opts = opts.clone();
        opts.memtable_size = LARGE_MEMTABLE_BYTES;
        Engine::open(opts.to_open_options()).expect("open cloud engine")
    }

    fn default_cf(engine: &Engine) -> cntryl_midge::ColumnFamilyHandle {
        engine
            .get_column_family("default")
            .expect("default column family")
    }

    fn commit_small_write(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
        value: &[u8],
        opts: WriteOptions,
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(key.to_vec(), value.to_vec(), None)
            .expect("put small value");
        tx.commit(opts).expect("commit small value");
    }

    /// Buffered commits share segments, so wait for each to get its own.
    fn commit_own_segment(
        engine: &Engine,
        cf: &cntryl_midge::ColumnFamilyHandle,
        key: &[u8],
        value: &[u8],
    ) {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        tx.put(key.to_vec(), value.to_vec(), None)
            .expect("put small value");
        let sequence = tx
            .commit_with_sequence(WriteOptions::buffered())
            .expect("commit small value");
        let published = engine.wait_cloud_durable(sequence, Duration::from_secs(20));
        assert!(published.expect("wait for the segment"));
    }

    fn wait_for_metrics<F>(
        engine: &Engine,
        timeout: Duration,
        predicate: F,
    ) -> RuntimeMetricsSnapshot
    where
        F: Fn(&RuntimeMetricsSnapshot) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            if predicate(&metrics) {
                return metrics;
            }

            assert!(
                Instant::now() < deadline,
                "timed out waiting for runtime condition; last metrics: sst_count={} persisted_seq={} wal_segment={} current_seq={} cloud_seq={} gap={}",
                metrics.sst_count,
                metrics.manifest_flush_frontiers[&0].expect("default family remains live"),
                metrics.wal_current_segment_id,
                metrics.current_sequence,
                metrics.wal_cloud_durable_seq,
                metrics.max_memtable_wal_segment_gap
            );
            thread::sleep(Duration::from_millis(25));
        }
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_report_pending_upload_when_locally_durable_wal_is_held() {
        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "pending-metrics")
            .cloud_write_policy_for_testing(buffered_cloud_policy())
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let mut engine = Engine::open(options).unwrap();
        let metrics = engine.metrics();
        let initial = metrics.get_runtime_metrics().unwrap();
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded::<()>(0);
        let hook = "midge::cloud::before_wal_upload";
        let timeout = Duration::from_secs(10);
        fail::cfg_callback(hook, move || {
            let _ = entered_tx.try_send(());
            let _ = release_rx.recv_timeout(timeout);
        })
        .unwrap();

        // Act
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
        tx.put(b"pending".to_vec(), b"value".to_vec(), None)
            .unwrap();
        let sequence = tx.commit_with_sequence(WriteOptions::buffered()).unwrap();
        entered_rx.recv_timeout(timeout).expect("WAL upload held");
        let pending = metrics.get_runtime_metrics().unwrap();
        let published_pending = metrics.get_pending_cloud_uploads();
        drop(release_tx);
        fail::remove(hook);
        let settled = wait_for_metrics(&engine, timeout, |snapshot| {
            snapshot.wal_cloud_durable_seq >= sequence
        });
        let published_settled = metrics.get_pending_cloud_uploads();
        engine.shutdown(timeout).unwrap();

        // Assert
        assert_eq!(initial.pending_cloud_uploads, 0);
        assert_eq!(pending.pending_cloud_uploads, 1);
        assert_eq!(published_pending, pending.pending_cloud_uploads);
        assert!(pending.wal_local_durable_seq >= sequence);
        assert!(pending.wal_cloud_durable_seq < sequence);
        assert_eq!(settled.pending_cloud_uploads, 0);
        assert_eq!(published_settled, 0);
    }

    #[test]
    fn should_eventually_publish_sst_given_many_strict_cloud_writes_when_memtable_never_reaches_size_threshold(
    ) {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let engine = open_large_cloud_engine(&opts_for_mode("cloud"));
        let cf = default_cf(&engine);

        for i in 0..160 {
            let key = format!("strict-gap-key-{i:04}");
            commit_small_write(
                &engine,
                &cf,
                key.as_bytes(),
                b"strict-gap-value",
                WriteOptions::strict(),
            );
        }

        let pre_flush_metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        // Act
        // Assert
        assert!(
            pre_flush_metrics.max_memtable_wal_segment_gap > 0,
            "cloud segment gap metric should grow while WAL segments rotate ahead of SST publication"
        );

        let metrics = wait_for_metrics(&engine, Duration::from_secs(3), |metrics| {
            metrics.sst_count >= 1
                && metrics.manifest_flush_frontiers[&0].expect("default family remains live") > 0
        });

        assert!(
            metrics.wal_current_segment_id > 100,
            "expected many sealed WAL segments before the first SST publish; saw segment {}",
            metrics.wal_current_segment_id
        );
        assert!(
            metrics.max_memtable_wal_segment_gap < 128,
            "automatic flush should reset the active memtable segment gap below the production threshold; saw {}",
            metrics.max_memtable_wal_segment_gap
        );

        let layout = engine
            .metrics()
            .get_storage_layout()
            .expect("storage layout");
        assert!(
            layout
                .levels
                .iter()
                .map(|level| level.file_count)
                .sum::<usize>()
                >= 1,
            "storage layout should report the eventually published SST"
        );
    }

    #[test]
    fn should_eventually_publish_sst_given_many_buffered_cloud_writes_when_memtable_never_reaches_size_threshold(
    ) {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let opts = opts_for_mode("cloud").with_cloud_write_policy(buffered_cloud_policy());
        let engine = open_large_cloud_engine(&opts);
        let cf = default_cf(&engine);

        for i in 0..(BUFFERED_TEST_GAP - 1) {
            let key = format!("buffered-gap-preflush-key-{i:04}");
            commit_own_segment(&engine, &cf, key.as_bytes(), b"buffered-gap-value");
        }

        let pre_flush_metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        // Act
        // Assert
        assert!(
            pre_flush_metrics.max_memtable_wal_segment_gap > 0
                && pre_flush_metrics.max_memtable_wal_segment_gap < BUFFERED_TEST_GAP,
            "buffered cloud writes should grow the memtable segment gap without reaching the automatic flush threshold: gap={} threshold={}",
            pre_flush_metrics.max_memtable_wal_segment_gap,
            BUFFERED_TEST_GAP
        );

        for i in (BUFFERED_TEST_GAP - 1)..16 {
            let key = format!("buffered-gap-key-{i:04}");
            commit_own_segment(&engine, &cf, key.as_bytes(), b"buffered-gap-value");
        }

        let metrics = wait_for_metrics(&engine, Duration::from_secs(3), |metrics| {
            metrics.sst_count >= 1
                && metrics.manifest_flush_frontiers[&0].expect("default family remains live") > 0
        });

        assert!(
            metrics.wal_current_segment_id > BUFFERED_TEST_GAP,
            "buffered cloud writes should seal multiple WAL segments in the background; saw segment {}",
            metrics.wal_current_segment_id
        );
        assert!(
            metrics.max_memtable_wal_segment_gap < BUFFERED_TEST_GAP,
            "automatic flush should reset the cloud segment gap after buffered publication; saw {}",
            metrics.max_memtable_wal_segment_gap
        );
    }

    #[test]
    fn should_publish_lightly_written_column_family_given_busy_neighbor_when_cloud_segment_gap_flush_runs(
    ) {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let opts = opts_for_mode("cloud").with_cloud_write_policy(buffered_cloud_policy());
        let engine = open_large_cloud_engine(&opts);
        let light_cf = engine
            .create_column_family("light")
            .expect("create light cf");
        let busy_cf = engine.create_column_family("busy").expect("create busy cf");

        for i in 0..(BUFFERED_TEST_GAP - 1) {
            let key = format!("light-gap-key-{i:04}");
            commit_own_segment(&engine, &light_cf, key.as_bytes(), b"light-gap-value");
        }

        for i in 0..24 {
            let key = format!("busy-gap-key-{i:04}");
            commit_own_segment(&engine, &busy_cf, key.as_bytes(), b"busy-gap-value");
        }

        let deadline = Instant::now() + Duration::from_secs(3);
        let layout = loop {
            let layout = engine
                .metrics()
                .get_storage_layout()
                .expect("storage layout");
            let light_has_sst = layout
                .levels
                .iter()
                .flat_map(|level| level.files.iter())
                .any(|file| file.cf_id == light_cf.id());
            if light_has_sst {
                break layout;
            }

            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            // Act
            // Assert
            assert!(
                Instant::now() < deadline,
                "timed out waiting for a lightly written CF SST; last metrics: sst_count={} gap={} segment={}",
                metrics.sst_count,
                metrics.max_memtable_wal_segment_gap,
                metrics.wal_current_segment_id
            );
            thread::sleep(Duration::from_millis(25));
        };

        assert!(
            layout
                .levels
                .iter()
                .flat_map(|level| level.files.iter())
                .any(|file| file.cf_id == light_cf.id()),
            "lightly written column family should receive its own SST publication"
        );
    }

    #[test]
    fn should_reset_memtable_wal_gap_given_graceful_checkpoint_reopen() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let opts = opts_for_mode("cloud").with_cloud_write_policy(CloudWritePolicy {
            eventual_flush_segment_gap: CloudWritePolicy::default().eventual_flush_segment_gap,
            wal_seal_min_segment_bytes: usize::MAX,
            wal_seal_max_flush_delay: Duration::from_hours(1),
            wal_seal_max_pending_writes: 1,
            ..CloudWritePolicy::default()
        });

        {
            let mut engine = open_large_cloud_engine(&opts);
            let cf = default_cf(&engine);
            for i in 0..16 {
                let key = format!("reopen-gap-key-{i:04}");
                commit_small_write(
                    &engine,
                    &cf,
                    key.as_bytes(),
                    b"reopen-gap-value",
                    WriteOptions::buffered(),
                );
                // Each write must cross a seal before the next one can join it.
                wait_for_metrics(&engine, Duration::from_secs(5), |metrics| {
                    metrics.wal_cloud_durable_seq >= metrics.current_sequence
                });
            }

            let metrics = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics before reopen");
            // Act
            // Assert
            assert_eq!(
                metrics.sst_count, 0,
                "pre-restart workload should remain WAL-backed"
            );
            assert!(
                metrics.wal_current_segment_id > 10,
                "pre-restart workload should build historical WAL segment churn; saw {}",
                metrics.wal_current_segment_id
            );

            engine
                .shutdown(Duration::from_secs(5))
                .expect("shutdown before reopen");
        }

        let reopened = open_large_cloud_engine(&opts);
        let reopened_metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics after reopen");
        assert_eq!(
            reopened_metrics.max_memtable_wal_segment_gap, 0,
            "reopened non-empty memtables should start counting segment churn from the new runtime"
        );
        assert_eq!(
            reopened_metrics.sst_count, 1,
            "graceful shutdown should checkpoint the WAL-backed memtable exactly once"
        );
    }
}

mod cloud_local_disk_admission {
    use super::private_wal_files;
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;

    fn random_value(length: usize, random: &mut u32) -> Vec<u8> {
        (0..length)
            .map(|_| {
                *random ^= *random << 13;
                *random ^= *random >> 17;
                *random ^= *random << 5;
                random.to_le_bytes()[0]
            })
            .collect()
    }

    #[test]
    fn should_keep_ordinary_cloud_commits_flushable_when_local_budget_is_smaller_than_memtable_limit(
    ) {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        for (lengths, spill_pool) in [
            ([96, 96, 96, 96], None),
            ([40, 96, 96, 96], None),
            ([40, 96, 96, 96], Some(1)),
        ] {
            // Arrange
            let directory = tempfile::tempdir().expect("database directory");
            let mut builder =
                OpenOptions::cloud_simulated(directory.path(), "bucket", "bounded-commits")
                    .local_storage_budget(1024 * 1024)
                    .background_compaction_for_testing(false);
            if let Some(pool) = spill_pool {
                builder = builder.transaction_memory_pool_size_for_testing(pool);
            }
            let options = builder.build().expect("options");
            let mut engine = Engine::open(options.clone()).expect("open");
            let cf = engine.create_column_family("data").expect("column family");
            let mut random = 0x9e37_79b9_u32;
            let values: Vec<_> = lengths
                .into_iter()
                .map(|length| random_value(length * 1024, &mut random))
                .collect();

            // Act
            for (index, value) in values.iter().enumerate() {
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("transaction");
                tx.put(index.to_be_bytes().to_vec(), value.clone(), None)
                    .expect("put");
                tx.commit(WriteOptions::strict()).expect("cloud commit");
            }
            let flush = engine.flush_cf(&cf);
            let shutdown = engine.shutdown(Duration::from_secs(10));

            // Assert
            assert!(
                flush.is_ok(),
                "accepted commits must remain flushable: {flush:?}"
            );
            shutdown.expect("shutdown");
            drop(engine);
            let mut reopened = Engine::open(options).expect("reopen");
            let cf = reopened
                .get_column_family("data")
                .expect("recovered column family");
            let tx = reopened
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("reader");
            for (index, value) in values.iter().enumerate() {
                assert_eq!(
                    tx.get(&index.to_be_bytes())
                        .expect("recovered value")
                        .as_deref(),
                    Some(value.as_slice())
                );
            }
            drop(tx);
            reopened
                .shutdown(Duration::from_secs(10))
                .expect("recovered shutdown");
        }
    }

    #[test]
    fn should_reject_atomic_cloud_work_before_wal_append_when_its_flush_cannot_fit() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        for (value_lengths, spill_pool) in [
            (vec![160 * 1024], None),
            (vec![96 * 1024, 96 * 1024], None),
            (vec![96 * 1024, 96 * 1024], Some(1)),
        ] {
            // Arrange
            let directory = tempfile::tempdir().expect("database directory");
            let mut builder =
                OpenOptions::cloud_simulated(directory.path(), "bucket", "oversized-atomic")
                    .local_storage_budget(1024 * 1024)
                    .background_compaction_for_testing(false);
            if let Some(pool) = spill_pool {
                builder = builder.transaction_memory_pool_size_for_testing(pool);
            }
            let mut engine = Engine::open(builder.build().expect("options")).expect("open");
            let cf = engine.create_column_family("data").expect("column family");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            let mut random = 0x9e37_79b9_u32;
            for (index, length) in value_lengths.iter().enumerate() {
                tx.put(
                    index.to_be_bytes().to_vec(),
                    random_value(*length, &mut random),
                    None,
                )
                .expect("put");
            }
            let before_wal = private_wal_files(directory.path());

            // Act
            let result = tx.commit(WriteOptions::strict());
            let after_wal = private_wal_files(directory.path());
            let reader = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("reader");
            let visible = reader
                .get(&0_usize.to_be_bytes())
                .expect("read after rejected commit");
            drop(reader);
            let shutdown = engine.shutdown(Duration::from_secs(10));

            // Assert
            assert!(
                matches!(result, Err(MidgeError::NoSpace(_))),
                "atomic work must be rejected before commit: {result:?}; spill={spill_pool:?}"
            );
            assert_eq!(after_wal, before_wal);
            assert!(visible.is_none());
            shutdown.expect("shutdown after rejected work");
        }
    }

    #[test]
    fn should_reject_oversized_cloud_tombstones_before_wal_append() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        for range in [false, true] {
            // Arrange
            let directory = tempfile::tempdir().expect("database directory");
            let options =
                OpenOptions::cloud_simulated(directory.path(), "bucket", "oversized-delete")
                    .local_storage_budget(1024 * 1024)
                    .build()
                    .expect("options");
            let mut engine = Engine::open(options).expect("open");
            let cf = engine.create_column_family("data").expect("column family");
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            if range {
                tx.delete_range(vec![b'a'; 24 * 1024], vec![b'z'; 24 * 1024])
                    .expect("range tombstone");
            } else {
                tx.delete(vec![b'a'; 32 * 1024]).expect("point tombstone");
            }
            let before = private_wal_files(directory.path());

            // Act
            let result = tx.commit(WriteOptions::strict());
            let after = private_wal_files(directory.path());
            engine.shutdown(Duration::from_secs(10)).expect("shutdown");

            // Assert
            assert!(
                matches!(result, Err(MidgeError::NoSpace(_))),
                "oversized tombstone must be rejected: {result:?}"
            );
            assert_eq!(before, after);
        }
    }
}

mod cloud_many_families {
    //! Shared staging must keep accepted work flushable across small column families.

    use super::private_wal_files;
    use cntryl_midge::{
        ColumnFamilyHandle, Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions,
    };
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    fn collect_file_sizes(path: &Path, files: &mut BTreeMap<PathBuf, u64>) {
        let entries = match std::fs::read_dir(path) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => panic!("observe file bytes in {}: {error}", path.display()),
        };
        for entry in entries {
            let entry = entry.expect("observed directory entry");
            let path = entry.path();
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => panic!("observe {}: {error}", path.display()),
            };
            if metadata.is_dir() {
                collect_file_sizes(&path, files);
            } else {
                files.insert(path, metadata.len());
            }
        }
    }

    fn file_bytes(path: &Path) -> u64 {
        let mut files = BTreeMap::new();
        collect_file_sizes(path, &mut files);
        files.values().sum()
    }

    fn working_bytes(path: &Path) -> u64 {
        let cache = path.join("cache");
        assert!(cache.join("ROOT").is_file(), "missing private selection");
        file_bytes(&cache)
    }

    fn stable_working_bytes(path: &Path) -> u64 {
        let scan = || {
            let mut files = BTreeMap::new();
            collect_file_sizes(&path.join("cache"), &mut files);
            assert!(!files.is_empty(), "missing private working files");
            files
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut previous = scan();
        loop {
            let current = scan();
            if previous == current {
                return current.values().sum();
            }
            assert!(
                Instant::now() < deadline,
                "working files remained in motion"
            );
            previous = current;
            std::thread::yield_now();
        }
    }

    fn capture_lease_diagnostics() {
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::INFO)
            .try_init()
            .expect("install lease and persistence failure diagnostics");
    }

    /// Build `count` values of `len` xorshift bytes each, so the flush path
    /// cannot compress them away and the local budget is exercised for real.
    fn incompressible_values(count: usize, len: usize) -> Vec<Vec<u8>> {
        let mut random = 0x1f37_9945_u32;
        (0..count)
            .map(|_| {
                (0..len)
                    .map(|_| {
                        random ^= random << 13;
                        random ^= random >> 17;
                        random ^= random << 5;
                        random.to_le_bytes()[0]
                    })
                    .collect()
            })
            .collect()
    }

    fn commit_after_reclaiming_wal(
        engine: &Engine,
        family: &ColumnFamilyHandle,
        value: &[u8],
        accepted: &[ColumnFamilyHandle],
    ) {
        let mut retry_deadline = None;
        loop {
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("transaction");
            tx.put(b"key".to_vec(), value.to_vec(), None).expect("put");
            let error = match tx.commit(WriteOptions::strict()) {
                Ok(()) => return,
                Err(error @ (MidgeError::NoSpace(_) | MidgeError::WriteStall(_))) => error,
                Err(error) => panic!("cloud commit: {error}"),
            };
            let deadline = *retry_deadline.get_or_insert_with(|| {
                for family in accepted {
                    engine
                        .flush_cf(family)
                        .expect("accepted work must retain flush capacity");
                }
                Instant::now() + Duration::from_secs(10)
            });
            if Instant::now() >= deadline {
                let storage = engine
                    .metrics()
                    .get_runtime_metrics()
                    .unwrap()
                    .local_storage;
                panic!(
                    "family {} remained blocked after flushing accepted work: {error}, {storage:?}",
                    family.id()
                );
            }
            // WAL retirement can return capacity after the flush acknowledgement.
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn assert_unflushable_write_rejected(
        engine: &Engine,
        family: &ColumnFamilyHandle,
        path: &Path,
    ) {
        let wal_before = private_wal_files(path);
        let mut oversized = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("oversized transaction");
        oversized
            .put(b"too-large".to_vec(), vec![1; 64 * 1024], None)
            .expect("buffer put");
        assert!(matches!(
            oversized.commit(WriteOptions::strict()),
            Err(MidgeError::NoSpace(_))
        ));
        assert_eq!(
            private_wal_files(path),
            wal_before,
            "unflushable indivisible transactions must fail before WAL growth"
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_stall_when_retiring_cloud_wal_will_return_flush_headroom() {
        check_retry_after_cloud_wal_retirement(cntryl_midge::StorageAdmissionKind::FlushHeadroom);
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_stall_when_retiring_cloud_wal_will_admit_an_append() {
        check_retry_after_cloud_wal_retirement(cntryl_midge::StorageAdmissionKind::Wal);
    }

    #[cfg(feature = "failpoints")]
    fn check_retry_after_cloud_wal_retirement(operation: cntryl_midge::StorageAdmissionKind) {
        use cntryl_midge::StorageAdmissionKind;
        use cntryl_midge_table::memtable::size_bound::{
            flush_staging_bytes, point_bytes, FIXED_SST_BYTES,
        };

        // Arrange: keep sealed, cloud-durable segment files in the private cache.
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let limit = 256 * 1024;
        let options = OpenOptions::cloud_simulated(path, "bucket", "stalled-wal-retirement")
            .local_storage_budget(limit)
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let new_family = engine.create_column_family("new").unwrap();
        fail::cfg("midge::cloud::before_local_wal_retirement", "return").unwrap();
        let candidate_key = b"candidate";
        let seed = incompressible_values(1, 12 * 1024).pop().unwrap();
        let storage = || {
            engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .local_storage
                .unwrap()
        };
        let mut families = Vec::new();
        while storage().free_bytes > 102 * 1024 {
            let family = engine
                .create_column_family(&format!("seed-{}", families.len()))
                .unwrap();
            commit_after_reclaiming_wal(&engine, &family, &seed, &[]);
            engine.flush_cf(&family).unwrap();
            families.push(family);
        }
        let before = storage();
        let fixed = flush_staging_bytes(FIXED_SST_BYTES + point_bytes(candidate_key.len(), 0));
        let available_for_value = before.free_bytes.checked_sub(fixed).unwrap();
        let staging_delta = if operation == StorageAdmissionKind::Wal {
            -2048
        } else {
            2048
        };
        let value_len =
            usize::try_from(available_for_value.saturating_add_signed(staging_delta) / 4).unwrap();
        let candidate = vec![0x5a; value_len];
        let commit = |engine: &Engine| {
            let mut tx = engine
                .begin_tx(new_family.id(), TransactionMode::ReadWrite)
                .unwrap();
            tx.put(candidate_key.to_vec(), candidate.clone(), None)
                .unwrap();
            tx.commit(WriteOptions::buffered())
        };
        let wal_before = private_wal_files(path);
        let metrics = engine.metrics();
        let before_stall = metrics.get_runtime_metrics().unwrap();

        // Act: attempt the write while maintenance cannot release the proven capacity.
        let rejected = commit(&engine);

        // Assert: distinguish the admission boundaries and observe no transaction effect.
        let expected_boundary = if operation == StorageAdmissionKind::Wal {
            "WAL append"
        } else {
            "flush staging"
        };
        assert!(
            matches!(rejected, Err(MidgeError::WriteStall(ref stall))
                if stall.reason() == cntryl_midge::WriteStallReason::LocalDisk
                    && stall.message().contains(expected_boundary)),
            "{rejected:?} {before:?}"
        );
        assert_eq!(private_wal_files(path), wal_before);
        assert!(engine
            .begin_tx(new_family.id(), TransactionMode::ReadOnly)
            .unwrap()
            .get(candidate_key)
            .unwrap()
            .is_none());
        assert!(!engine
            .wait_for_write_stall_clear(new_family.id(), Duration::from_millis(20))
            .unwrap());
        let stalled = metrics.get_runtime_metrics().unwrap();

        fail::remove("midge::cloud::before_local_wal_retirement");
        assert!(engine
            .wait_for_write_stall_clear(new_family.id(), Duration::from_secs(10))
            .unwrap());
        commit(&engine).expect("retry after WAL retirement");
        engine.flush_cf(&new_family).unwrap();
        assert_stall_metrics(
            &before_stall,
            &stalled,
            &metrics.get_runtime_metrics().unwrap(),
        );
        assert!(stable_working_bytes(path) <= limit);
        engine.shutdown(Duration::from_secs(10)).unwrap();
        drop(engine);
        let reopened = Engine::open(options).unwrap();
        assert_cloud_seed_values(&reopened, &families, &seed);
        assert_cloud_value(&reopened, &new_family, candidate_key, &candidate);
    }

    #[cfg(feature = "failpoints")]
    fn assert_stall_metrics(
        before: &cntryl_midge::RuntimeMetricsSnapshot,
        stalled: &cntryl_midge::RuntimeMetricsSnapshot,
        cleared: &cntryl_midge::RuntimeMetricsSnapshot,
    ) {
        assert_eq!(before.write_stall_active_ns, 0);
        assert!(stalled.write_stall_active_ns > 0);
        assert_eq!(cleared.write_stall_active_ns, 0);
        assert_eq!(
            cleared.write_stalls_cloud_total,
            before.write_stalls_cloud_total + 1
        );
        assert!(cleared.write_stall_ns_total >= stalled.write_stall_ns_total);
        assert!(cleared.write_stall_ns_total > before.write_stall_ns_total);
        assert!(cleared.write_stall_ns_max >= stalled.write_stall_active_ns);
    }

    #[cfg(feature = "failpoints")]
    fn assert_cloud_seed_values(reopened: &Engine, families: &[ColumnFamilyHandle], seed: &[u8]) {
        for family in families {
            assert_cloud_value(reopened, family, b"key", seed);
        }
    }

    #[cfg(feature = "failpoints")]
    fn assert_cloud_value(engine: &Engine, family: &ColumnFamilyHandle, key: &[u8], value: &[u8]) {
        let tx = engine
            .begin_tx(family.id(), TransactionMode::ReadOnly)
            .unwrap();
        assert_eq!(tx.get(key).unwrap().as_deref(), Some(value));
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_charge_cloud_compaction_outputs_until_the_private_scratch_is_removed() {
        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let options = OpenOptions::cloud_simulated(path, "bucket", "compaction-staging")
            .local_storage_budget(1024 * 1024)
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let cf = engine.get_column_family("default").unwrap();
        let values = incompressible_values(4, 16 * 1024);
        for value in &values {
            commit_after_reclaiming_wal(&engine, &cf, value, &[]);
            engine.flush_cf(&cf).unwrap();
        }
        let (entered, waiting) = crossbeam::channel::bounded(1);
        let (release, resume) = crossbeam::channel::bounded(1);
        let timeout = Duration::from_secs(15);
        let hook = "midge::compaction::after_remote_partition_verified";
        fail::cfg_callback(hook, move || {
            entered.send(()).unwrap();
            let _ = resume.recv_timeout(timeout);
        })
        .unwrap();
        let staging = || {
            engine
                .metrics()
                .get_runtime_metrics()
                .unwrap()
                .local_storage
                .unwrap()
                .usage
                .compaction_staging_reserved_bytes
        };
        let scratch = || {
            let mut files = BTreeMap::new();
            collect_file_sizes(&path.join("cache"), &mut files);
            files
                .into_iter()
                .filter(|(name, _)| {
                    name.extension()
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("sst"))
                })
                .map(|(_, bytes)| bytes)
                .sum::<u64>()
        };

        // Act
        let (physical, reserved) = std::thread::scope(|scope| {
            let compact = scope.spawn(|| engine.compact_all());
            waiting
                .recv_timeout(timeout)
                .expect("uploaded compaction output");
            let observation = (scratch(), staging());
            fail::remove(hook);
            release.send(()).unwrap();
            compact.join().unwrap().unwrap();
            observation
        });

        // Assert
        assert!(physical > 0);
        assert!(
            reserved >= physical,
            "staging {reserved} below actual file bytes {physical}"
        );
        assert_eq!(scratch(), 0);
        assert_eq!(staging(), 0);
        engine.shutdown(timeout).unwrap();
        drop(engine);
        let reopened = Engine::open(options).unwrap();
        let read = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
        assert_eq!(
            read.get(b"key").unwrap().as_deref(),
            Some(values[3].as_slice())
        );
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn should_keep_accepted_cloud_flush_waiters_when_another_worker_holds_staging() {
        use cntryl_midge::{RuntimeMetricsSnapshot, StorageAdmissionKind};

        // Arrange
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let limit = 256 * 1024;
        let options = OpenOptions::cloud_simulated(path, "bucket", "overlapping-flushes")
            .local_storage_budget(limit)
            .flush_concurrency_for_testing(2)
            .background_compaction_for_testing(false)
            .build()
            .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let families = ["first", "second"].map(|name| engine.create_column_family(name).unwrap());
        let values = incompressible_values(families.len(), 23 * 1024);
        assert_unflushable_write_rejected(&engine, &families[0], path);
        fail::cfg("midge::cloud::before_local_wal_retirement", "return").unwrap();
        let oldest_wal = || *private_wal_files(path).first_key_value().unwrap().0;
        let initial_segment = oldest_wal();
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded(1);
        let held = std::sync::atomic::AtomicBool::new(false);
        let timeout = Duration::from_secs(10);
        fail::cfg_callback("midge::flush_worker::after_sst_finalization", move || {
            if !held.swap(true, std::sync::atomic::Ordering::Relaxed) {
                entered_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(timeout);
            }
        })
        .unwrap();

        // Act
        commit_after_reclaiming_wal(&engine, &families[0], &values[0], &[]);
        entered_rx
            .recv_timeout(timeout)
            .expect("first worker holds staging");
        commit_after_reclaiming_wal(&engine, &families[1], &values[1], &[]);
        let (blocked, retained, physical, flushes) = std::thread::scope(|scope| {
            let waiters = families.each_ref().map(|family| {
                let engine = &engine;
                scope.spawn(move || engine.flush_cf(family))
            });
            let deadline = Instant::now() + Duration::from_secs(5);
            let blocked: RuntimeMetricsSnapshot = loop {
                let observed = engine.metrics().get_runtime_metrics().unwrap();
                if observed
                    .local_storage
                    .unwrap()
                    .blocked_admission
                    .is_some_and(|block| block.operation == StorageAdmissionKind::Flush)
                    || Instant::now() >= deadline
                {
                    break observed;
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            let retained = oldest_wal();
            let physical = working_bytes(path);
            fail::remove("midge::cloud::before_local_wal_retirement");
            release_tx.send(()).unwrap();
            let flushes = waiters.map(|waiter| waiter.join().unwrap());
            (blocked, retained, physical, flushes)
        });

        // Assert
        let storage = blocked.local_storage.unwrap();
        eprintln!(
            "blocked flush with oldest private WAL {retained}, physical bytes {physical}, {storage:?}"
        );
        assert_eq!(
            storage.blocked_admission.unwrap().operation,
            StorageAdmissionKind::Flush
        );
        assert_eq!(storage.usage.reservations, 1);
        assert!(storage.usage.flush_staging_reserved_bytes > 0);
        assert!(storage.usage.wal_bytes >= 2 * 23 * 1024);
        assert_eq!(retained, initial_segment);
        assert!(physical <= limit && storage.total_committed_bytes <= limit);
        assert_eq!(blocked.flush_failures_total, 0);
        for flush in flushes {
            flush.expect("the original flush waiter must complete after staging returns");
        }
        assert!(stable_working_bytes(path) <= limit);
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let reopened = Engine::open(options).unwrap();
        for (family, value) in families.iter().zip(&values) {
            let tx = reopened
                .begin_tx(family.id(), TransactionMode::ReadOnly)
                .unwrap();
            assert_eq!(tx.get(b"key").unwrap().as_deref(), Some(value.as_slice()));
        }
    }

    #[test]
    fn should_charge_local_wal_files_when_strict_cloud_commits_rotate_and_checkpoint() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let directory = tempfile::tempdir().unwrap();
        let options =
            OpenOptions::cloud_simulated(directory.path(), "bucket", "wal-rotation-budget")
                .local_storage_budget(256 * 1024)
                .background_compaction_for_testing(false)
                .build()
                .unwrap();
        let mut engine = Engine::open(options.clone()).unwrap();
        let initial = engine.metrics().get_runtime_metrics().unwrap();

        // Act
        for byte in 0..=u8::MAX {
            let mut transaction = engine.begin_tx(0, TransactionMode::ReadWrite).unwrap();
            transaction.put(vec![byte], vec![byte; 512], None).unwrap();
            transaction.commit(WriteOptions::strict()).unwrap();
        }
        let observed = engine.metrics().get_runtime_metrics().unwrap();
        let files = private_wal_files(directory.path());

        // Assert
        assert!(observed.wal_current_segment_id > initial.wal_current_segment_id);
        assert!(observed.wal_root_directory_syncs > initial.wal_root_directory_syncs);
        let history_bytes = || {
            std::fs::read_dir(directory.path().join("cache"))
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| entry.file_name().to_string_lossy().starts_with("HISTORY-"))
                // The engine may retire a page after the listing.
                .filter_map(|entry| match entry.metadata() {
                    Ok(metadata) => Some(metadata.len()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                    Err(error) => panic!("observe history: {error}"),
                })
                .sum::<u64>()
        };
        let physical = files.values().sum::<u64>() + history_bytes();
        let local = observed.local_storage.unwrap();
        assert!(
            local.usage.wal_bytes >= physical,
            "WAL growth must remain charged through rotation: {files:?}, {local:?}"
        );
        assert!(local.usage.wal_headroom_reserved_bytes > 0);
        assert!(local.total_committed_bytes <= local.max_local_bytes);
        assert!(stable_working_bytes(directory.path()) <= local.max_local_bytes);
        engine.shutdown(Duration::from_secs(30)).unwrap();
        drop(engine);
        let reopened = Engine::open(options).unwrap();
        let after = reopened
            .metrics()
            .get_runtime_metrics()
            .unwrap()
            .local_storage
            .unwrap();
        let wal = private_wal_files(directory.path()).values().sum::<u64>();
        assert!(after.usage.wal_bytes >= wal + history_bytes());
        assert!(stable_working_bytes(directory.path()) <= after.max_local_bytes);
        let tx = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
        assert_eq!(
            tx.get(&[255]).unwrap().as_deref(),
            Some([255; 512].as_slice())
        );
    }

    #[test]
    fn should_flush_many_small_cloud_families_without_exhausting_shared_wal_staging() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        capture_lease_diagnostics();
        let directory = tempfile::tempdir().expect("database directory");
        let db_path = directory.path();
        let limit = 256 * 1024;
        let options = OpenOptions::cloud_simulated(db_path, "bucket", "many-small-families")
            .local_storage_budget(limit)
            .flush_concurrency_for_testing(2)
            .background_compaction_for_testing(false)
            .build()
            .expect("options");
        let mut engine = Engine::open(options.clone()).expect("engine");
        let families: Vec<_> = (0..160)
            .map(|index| {
                engine
                    .create_column_family(&format!("cf-{index}"))
                    .expect("family")
            })
            .collect();
        let values = incompressible_values(families.len(), 2048);

        assert_unflushable_write_rejected(&engine, &families[0], db_path);

        // Act
        for (index, (family, value)) in families.iter().zip(&values).enumerate() {
            commit_after_reclaiming_wal(&engine, family, value, &families[..index]);
            let observed_bytes = working_bytes(directory.path());
            if observed_bytes > limit {
                // WAL retirement can return space to a flush while an
                // unlocked directory walk still includes the retired bytes.
                let stable_bytes = stable_working_bytes(directory.path());
                assert!(
                    stable_bytes <= limit,
                    "physical working files at family {index} exceeded budget: {stable_bytes} > {limit}; initial scan {observed_bytes}"
                );
            }
        }
        for family in &families {
            engine.flush_cf(family).expect("flush accepted family");
        }
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);
        let mut reopened = Engine::open(options).expect("reopen");

        // Assert
        for (index, value) in values.iter().enumerate() {
            let family = reopened
                .get_column_family(&format!("cf-{index}"))
                .expect("recovered family");
            let tx = reopened
                .begin_tx(family.id(), TransactionMode::ReadOnly)
                .expect("read");
            assert_eq!(
                tx.get(b"key").expect("get").as_deref(),
                Some(value.as_slice())
            );
        }
        assert!(working_bytes(directory.path()) <= limit);
        assert!(file_bytes(&directory.path().join("cloud_store/sst")) > limit);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("reopened shutdown");
    }
}

mod cloud_small_memory {
    //! Small public memory configurations must still provide bounded cold reads.

    use cntryl_midge::{Engine, MemoryBudget, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;

    #[test]
    fn should_read_cold_cloud_sst_when_default_memory_budget_is_eight_mebibytes() {
        let _gate = cntryl_midge_core::failpoints::GateScope::enter();
        // Arrange
        let directory = tempfile::tempdir().expect("database directory");
        let database = directory.path().join("nested-cache-".repeat(12));
        let budget = 8 * 1024 * 1024;
        let options = OpenOptions::cloud_simulated(database, "bucket", "small-memory")
            .memory_budget(MemoryBudget::Bytes(budget))
            .background_compaction_for_testing(false)
            .build()
            .expect("small cloud options");
        let mut engine = Engine::open(options.clone()).expect("seed engine");
        let cf = engine.create_column_family("data").expect("create CF");
        let mut transaction = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("write transaction");
        transaction
            .put(b"key".to_vec(), b"value".to_vec(), None)
            .expect("put");
        transaction
            .commit(WriteOptions::strict())
            .expect("cloud acknowledgement");
        engine.flush_cf(&cf).expect("publish SST");
        engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        drop(engine);

        // Act
        let mut reopened = Engine::open(options.clone()).expect("cold engine");
        let cf = reopened.get_column_family("data").expect("recovered CF");
        let transaction = reopened
            .begin_tx(cf.id(), TransactionMode::ReadOnly)
            .expect("read transaction");
        let value = transaction.get(b"key").expect("bounded cold SST read");
        let metrics = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("read metrics");

        // Assert
        assert_eq!(value.as_deref(), Some(b"value".as_slice()));
        assert!(metrics.remote_range_requests_total > 0);
        assert!(options.block_cache_size() > 0);
        let public_pools = options
            .memtable_size_limit()
            .saturating_mul(2)
            .saturating_add(options.transaction_memory_pool_size())
            .saturating_add(options.block_cache_size());
        assert!(public_pools <= budget);
        drop(transaction);
        reopened
            .shutdown(Duration::from_secs(30))
            .expect("shutdown reader");
    }
}

mod commit_and_flush_order {
    use cntryl_midge::{Engine, MidgeError, OpenOptions, TransactionMode, WriteOptions};
    use std::time::{Duration, Instant};

    /// Alternate a small and a large commit, so that the large one replaces
    /// the active memtable while its own append is still to come.
    #[test]
    fn should_accept_every_commit_when_one_fills_the_flush_staging_window() {
        for memory_pool in [8 * 1024, 4 * 1024 * 1024] {
            // Arrange: the small pool spills each commit, the large one does not.
            let directory = tempfile::tempdir().expect("database directory");
            let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "commit-order")
                .local_storage_budget(1024 * 1024)
                .transaction_memory_pool_size_for_testing(memory_pool)
                .build()
                .expect("options");
            let mut engine = Engine::open(options).expect("engine");
            let family = engine.create_column_family("data").expect("family");
            let deadline = Instant::now() + Duration::from_secs(60);
            let value = |round: u32| {
                vec![round.to_le_bytes()[0]; if round.is_multiple_of(2) { 24 } else { 96 } * 1024]
            };

            // Act: only backpressure may refuse a commit.
            for round in 0_u32..40 {
                loop {
                    let mut write = engine
                        .begin_tx(family.id(), TransactionMode::ReadWrite)
                        .expect("begin write");
                    let result = write
                        .put(round.to_be_bytes().to_vec(), value(round), None)
                        .and_then(|()| write.commit(WriteOptions::buffered()));
                    match result {
                        Ok(()) => break,
                        Err(MidgeError::WriteStall(_) | MidgeError::NoSpace(_))
                            if Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("pool={memory_pool} round={round}: {error:?}"),
                    }
                }
            }

            // Assert
            let read = engine
                .begin_tx(family.id(), TransactionMode::ReadOnly)
                .expect("begin read");
            for round in 0_u32..40 {
                assert_eq!(
                    read.get(&round.to_be_bytes()).expect("read"),
                    Some(value(round).into())
                );
            }
            drop(read);
            engine.shutdown(Duration::from_secs(30)).expect("shutdown");
        }
    }
}
