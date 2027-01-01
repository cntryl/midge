//! Engine metrics, read diagnostics, and tracing.

mod common;
#[path = "common/selected_history.rs"]
mod fixture;

#[path = "observability/runtime_metrics.rs"]
mod runtime_metrics;

#[path = "observability/latency_histograms.rs"]
mod latency_histograms;

#[path = "observability/spans.rs"]
mod spans;

#[path = "observability/first_hit_reads.rs"]
mod first_hit_reads;

#[path = "observability/scan_cache_fill.rs"]
mod scan_cache_fill;

mod telemetry_integration {
    //! Operation-integrity checks for code paths that are expected to emit
    //! telemetry when instrumentation is available, plus direct assertions
    //! against the real runtime-metrics/telemetry API (`engine.metrics().get_runtime_metrics()`,
    //! `Engine::flush_cf`'s flush counters, `Engine::compact_all`'s compaction
    //! counters) where such an API exists.

    use crate::common::*;
    use bytes::Bytes;
    use cntryl_midge::{TransactionMode, WriteOptions};

    #[test]
    fn should_preserve_host_subscriber_given_concurrent_metrics_only_initialization() {
        // Arrange
        tracing::subscriber::set_global_default(tracing_subscriber::registry())
            .expect("the caller owns its tracing subscriber");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let callers = (0..2)
            .map(|_| {
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    cntryl_midge::init_benchmark_telemetry()
                })
            })
            .collect::<Vec<_>>();

        // Act
        barrier.wait();
        let concurrent_results = callers
            .into_iter()
            .map(|caller| caller.join().expect("telemetry caller must not panic"))
            .collect::<Vec<_>>();
        let later = cntryl_midge::init_benchmark_telemetry();

        // Assert
        for result in concurrent_results {
            result.expect("concurrent public telemetry initialization should be idempotent");
        }
        later.expect("later public telemetry initialization should replay success");
    }

    #[test]
    fn should_preserve_all_values_given_repeated_reads_when_values_accessed_repeatedly() {
        cntryl_midge::init_benchmark_telemetry().expect("enable test-visible cache metrics");

        for_each_storage_mode(&["local", "cloud"], |mode, opts| {
            // Arrange
            let engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin write transaction");
            for i in 0..50 {
                let key = format!("metrics_read_key_{i:04}");
                tx.put(key.as_bytes().to_vec(), b"metric_value".to_vec(), None)
                    .expect("put read-path value");
            }
            tx.commit(WriteOptions::buffered()).expect("commit");
            engine.flush_cf(&cf).expect("flush");

            // Act: first read pass is expected to miss the block cache (data was
            // just flushed to disk), the repeated second pass should hit it.
            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin first-pass read transaction");
            for i in 0..50 {
                let key = format!("metrics_read_key_{i:04}");
                assert_eq!(
                    tx.get(key.as_bytes()).expect("read repeated-read key"),
                    Some(Bytes::from_static(b"metric_value")),
                    "mode: {mode} key: {key}"
                );
            }
            drop(tx);

            let before = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");

            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin repeated-read transaction");
            for i in 0..50 {
                let key = format!("metrics_read_key_{i:04}");
                assert_eq!(
                    tx.get(key.as_bytes()).expect("read repeated-read key"),
                    Some(Bytes::from_static(b"metric_value")),
                    "mode: {mode} key: {key}"
                );
            }

            // Assert: repeatedly accessing the same values must register block
            // cache hits in the telemetry runtime metrics.
            let after = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            assert!(
                after.cache_hits > before.cache_hits,
                "mode: {mode} repeated reads should register block cache hits (before: {}, after: {})",
                before.cache_hits,
                after.cache_hits
            );
        });
    }

    #[test]
    fn should_preserve_all_values_given_compaction_when_requested() {
        cntryl_midge::init_benchmark_telemetry().expect("enable test-visible compaction metrics");

        for_each_storage_mode(&["local", "cloud"], |mode, mut opts| {
            // Arrange
            opts.enable_compaction = false;
            let engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            // Flush enough separate L0 files (default l0_file_count_threshold is
            // 4) that compact_all() actually has work to schedule instead of
            // observing only two files and deciding no compaction is needed.
            let batches = 5;
            let keys_per_batch = 50;
            for batch in 0..batches {
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin batch transaction");
                for i in 0..keys_per_batch {
                    let key = format!("compact_metric_key_{:04}", batch * keys_per_batch + i);
                    let value = format!("gen{batch}").into_bytes();
                    tx.put(key.as_bytes().to_vec(), value, None)
                        .expect("put compaction batch value");
                }
                tx.put(
                    b"shared-compaction-key".to_vec(),
                    format!("gen{batch}").into_bytes(),
                    None,
                )
                .expect("overlap real inputs so compaction rewrites bytes");
                tx.commit(WriteOptions::buffered()).expect("commit");
                engine.flush_cf(&cf).expect("flush batch");
            }

            let before = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");

            // Act
            engine.compact_all().expect("compact flushed generations");

            // Assert: compaction must be recorded in the telemetry runtime
            // metrics, not just leave the data intact.
            let after = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            assert!(
                after.compactions_run > before.compactions_run,
                "mode: {mode} compact_all should increment compactions_run (before: {}, after: {})",
                before.compactions_run,
                after.compactions_run
            );

            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin verification transaction");
            for batch in 0..batches {
                for i in 0..keys_per_batch {
                    let key = format!("compact_metric_key_{:04}", batch * keys_per_batch + i);
                    let expected = Bytes::from(format!("gen{batch}").into_bytes());
                    assert_eq!(
                        tx.get(key.as_bytes()).expect("read compacted key"),
                        Some(expected),
                        "mode: {mode} key: {key}"
                    );
                }
            }
        });
    }

    #[test]
    fn should_preserve_large_values_given_wal_backed_write_batch_when_flushed() {
        for_each_storage_mode(&["local", "cloud"], |mode, opts| {
            // Arrange
            let engine = open_with_mode(&opts, mode);
            let cf = engine.create_column_family("test").expect("create cf");

            let value = vec![b'W'; 1024];

            let before = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");

            // Act
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("begin wal-sized write transaction");
            for i in 0..100 {
                let key = format!("wal_metric_key_{i:04}");
                tx.put(key.as_bytes().to_vec(), value.clone(), None)
                    .expect("put wal-sized value");
            }
            tx.commit(WriteOptions::buffered()).expect("commit");
            engine.flush_cf(&cf).expect("flush");

            // Assert: flushing the WAL-backed write batch to an SST must be
            // recorded by the flush build/publish runtime metrics.
            let after = engine
                .metrics()
                .get_runtime_metrics()
                .expect("runtime metrics");
            assert_eq!(
                after.flush_build_count,
                before.flush_build_count + 1,
                "{mode}"
            );
            assert_eq!(
                after.flush_publish_count,
                before.flush_publish_count + 1,
                "{mode}"
            );
            assert_eq!(
                after.latency.flush.count,
                before.latency.flush.count + 1,
                "{mode}"
            );
            assert!(
                after.flush_build_ns_total > before.flush_build_ns_total,
                "{mode}"
            );
            assert!(
                after.flush_publish_ns_total > before.flush_publish_ns_total,
                "{mode}"
            );
            assert!(
                after.flush_build_ns_max > 0 && after.flush_publish_ns_max > 0,
                "{mode}"
            );
            engine.flush_cf(&cf).expect("already flushed");
            let idle = engine.metrics().get_runtime_metrics().unwrap();
            assert_eq!(idle.flush_build_count, after.flush_build_count, "{mode}");
            assert_eq!(
                idle.flush_publish_count, after.flush_publish_count,
                "{mode}"
            );
            assert_eq!(
                idle.latency.flush.count, after.latency.flush.count,
                "{mode}"
            );

            let tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadOnly)
                .expect("begin verification transaction");
            assert_eq!(
                tx.get(b"wal_metric_key_0000").expect("read first wal key"),
                Some(Bytes::from(value.clone()))
            );
            assert_eq!(
                tx.get(b"wal_metric_key_0099").expect("read last wal key"),
                Some(Bytes::from(value))
            );
        });
    }
}

#[path = "../benches/bench_support/read_amp.rs"]
mod read_amp_bench_fixture;

mod read_amplification_benchmark {
    use super::read_amp_bench_fixture::{
        metrics_delta, run_workload, ReadAmpFixture, ReadWorkload,
    };

    #[test]
    fn should_record_engine_read_metrics_when_ssts_are_flushed() {
        // Arrange
        let fixture = ReadAmpFixture::new();
        let workload = ReadWorkload::new(64, 4);
        let read_before = fixture.engine.metrics().get_read_amp_metrics().unwrap();
        let runtime_before = fixture.engine.metrics().get_runtime_metrics().unwrap();
        let path_before = fixture
            .engine
            .read_path_diagnostics_snapshot_for_benchmarks();

        // Act
        let result = run_workload(&fixture, &workload);
        let read_after = fixture.engine.metrics().get_read_amp_metrics().unwrap();
        let runtime_after = fixture.engine.metrics().get_runtime_metrics().unwrap();
        let path_after = fixture
            .engine
            .read_path_diagnostics_snapshot_for_benchmarks();
        let delta = metrics_delta(&read_before, &read_after, &runtime_before, &runtime_after);

        // Assert
        assert_eq!(result.point_reads, workload.expected_point_reads());
        assert_eq!(result.point_hits, 48);
        assert_eq!(result.point_misses, 16);
        assert_eq!(result.scans, workload.expected_scans());
        assert_eq!(result.scan_rows, 32);
        assert_eq!(delta.reads, result.point_reads);
        assert!(delta.ssts_touched >= result.point_hits);
        assert!(delta.l0_ssts_touched >= result.point_hits);
        assert!(delta.blocks_read > 0);
        assert!(delta.cache_hits > 0);
        assert!(delta.cache_misses > 0);
        assert!(path_after.bloom_checks > path_before.bloom_checks);
        assert!(path_after.bloom_rejects > path_before.bloom_rejects);
    }

    #[test]
    fn should_measure_bloom_work_for_point_misses_separately() {
        // Arrange
        let fixture = ReadAmpFixture::new();
        let workload = ReadWorkload::misses_only(64);
        assert_eq!(workload.expected_point_hits(), 0);
        assert_eq!(workload.expected_point_misses(), 64);
        let path_before = fixture
            .engine
            .read_path_diagnostics_snapshot_for_benchmarks();

        // Act
        let result = run_workload(&fixture, &workload);
        let path_after = fixture
            .engine
            .read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(result.point_reads, 64);
        assert_eq!(result.point_hits, 0);
        assert_eq!(result.point_misses, 64);
        assert_eq!(result.scans, 0);
        assert!(path_after.bloom_checks > path_before.bloom_checks);
        assert!(path_after.bloom_rejects > path_before.bloom_rejects);
        assert!(path_after.candidate_sst_files_checked > path_before.candidate_sst_files_checked);
    }
}

mod read_amp_api {
    use cntryl_midge::{
        ColumnFamilyHandle, Engine, MidgeResult, OpenOptions, TransactionMode, WriteOptions,
    };
    use tempfile::TempDir;

    fn open_local_without_compaction(temp_dir: &TempDir) -> Engine {
        Engine::open(
            OpenOptions::local(temp_dir.path())
                .background_compaction_for_testing(false)
                .build()
                .expect("build local options"),
        )
        .expect("open local engine")
    }

    fn flush_hot_key_generation(
        engine: &Engine,
        cf: &ColumnFamilyHandle,
        generation: usize,
    ) -> MidgeResult<()> {
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        tx.put(
            b"hot-key".to_vec(),
            format!("value-{generation:02}").into_bytes(),
            None,
        )?;
        tx.commit(WriteOptions::buffered())?;
        engine.flush_cf(cf)
    }

    #[test]
    fn should_expose_exact_read_amp_metrics_for_local_sst_reads() -> MidgeResult<()> {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_without_compaction(&temp_dir);
        let cf = engine.create_column_family("read-amp")?;
        flush_hot_key_generation(&engine, &cf, 0)?;
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        for _ in 0..5 {
            assert_eq!(tx.get(b"hot-key")?.as_deref(), Some(b"value-00".as_slice()));
        }
        let metrics = engine.metrics().get_read_amp_metrics()?;

        // Assert
        assert_eq!(metrics.reads_total, 5);
        assert_eq!(metrics.ssts_touched_total, 5);
        assert_eq!(metrics.l0_ssts_touched_total, 5);
        assert_eq!(metrics.blocks_read_total, 10);
        assert!((metrics.avg_ssts_per_read - 1.0).abs() <= f64::EPSILON);
        assert!((metrics.avg_l0_ssts_per_read - 1.0).abs() <= f64::EPSILON);
        assert!((metrics.avg_blocks_per_read - 2.0).abs() <= f64::EPSILON);
        assert!((metrics.l0_overlap_rate - 1.0).abs() <= f64::EPSILON);
        Ok(())
    }

    #[test]
    fn should_track_exact_l0_overlap_across_overlapping_ssts() -> MidgeResult<()> {
        // Arrange: three L0 files span the key; none holds it, so no source
        // decides the read early (#903) and every candidate is touched.
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_without_compaction(&temp_dir);
        let cf = engine.create_column_family("l0-overlap")?;
        for generation in 0..3_u8 {
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(b"hot-key-a".to_vec(), vec![generation], None)?;
            tx.put(b"hot-key-z".to_vec(), vec![generation], None)?;
            tx.commit(WriteOptions::buffered())?;
            engine.flush_cf(&cf)?;
        }
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let value = tx.get(b"hot-key-m")?;
        let metrics = engine.metrics().get_read_amp_metrics()?;

        // Assert
        assert_eq!(value, None);
        assert_eq!(metrics.reads_total, 1);
        assert_eq!(metrics.ssts_touched_total, 3);
        assert_eq!(metrics.l0_ssts_touched_total, 3);
        assert!((metrics.avg_ssts_per_read - 3.0).abs() <= f64::EPSILON);
        assert!((metrics.avg_l0_ssts_per_read - 3.0).abs() <= f64::EPSILON);
        assert!((metrics.l0_overlap_rate - 1.0).abs() <= f64::EPSILON);
        Ok(())
    }

    #[test]
    fn should_show_zero_read_amp_metrics_for_fresh_engine() -> MidgeResult<()> {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_without_compaction(&temp_dir);

        // Act
        let metrics = engine.metrics().get_read_amp_metrics()?;

        // Assert
        assert_eq!(metrics.reads_total, 0);
        assert_eq!(metrics.ssts_touched_total, 0);
        assert_eq!(metrics.l0_ssts_touched_total, 0);
        assert_eq!(metrics.blocks_read_total, 0);
        assert!(metrics.avg_ssts_per_read.abs() <= f64::EPSILON);
        assert!(metrics.avg_l0_ssts_per_read.abs() <= f64::EPSILON);
        assert!(metrics.avg_blocks_per_read.abs() <= f64::EPSILON);
        assert!(metrics.l0_overlap_rate.abs() <= f64::EPSILON);
        assert!(metrics.sst_budget_violation_rate.abs() <= f64::EPSILON);
        assert!(metrics.block_budget_violation_rate.abs() <= f64::EPSILON);
        Ok(())
    }

    #[test]
    fn should_accumulate_exact_average_across_multiple_local_sst_reads() -> MidgeResult<()> {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_without_compaction(&temp_dir);
        let cf = engine.create_column_family("read-average")?;
        for generation in 0..2 {
            flush_hot_key_generation(&engine, &cf, generation)?;
        }
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act: the newest L0 file decides every read, so each touches one SST
        // (#903).
        for _ in 0..10 {
            let _ = tx.get(b"hot-key")?;
        }
        let metrics = engine.metrics().get_read_amp_metrics()?;

        // Assert
        assert_eq!(metrics.reads_total, 10);
        assert_eq!(metrics.ssts_touched_total, 10);
        assert_eq!(metrics.l0_ssts_touched_total, 10);
        assert!((metrics.avg_ssts_per_read - 1.0).abs() <= f64::EPSILON);
        assert!((metrics.avg_l0_ssts_per_read - 1.0).abs() <= f64::EPSILON);
        Ok(())
    }

    #[test]
    fn should_report_sst_budget_violation_for_one_high_amplification_miss() -> MidgeResult<()> {
        // Arrange: eleven L0 files span the key and none holds it, so the read
        // is decided by no source and touches every file (#903); each costs
        // its index block and a bloom rejection.
        let temp_dir = TempDir::new().expect("temp dir");
        let engine = open_local_without_compaction(&temp_dir);
        let cf = engine.create_column_family("budget-violation")?;
        for generation in 0..11_u8 {
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(b"hot-key-a".to_vec(), vec![generation], None)?;
            tx.put(b"hot-key-z".to_vec(), vec![generation], None)?;
            tx.commit(WriteOptions::buffered())?;
            engine.flush_cf(&cf)?;
        }
        let tx = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;

        // Act
        let value = tx.get(b"hot-key-m")?;
        let metrics = engine.metrics().get_read_amp_metrics()?;

        // Assert
        assert_eq!(value, None);
        assert_eq!(metrics.reads_total, 1);
        assert_eq!(metrics.ssts_touched_total, 11);
        assert_eq!(metrics.l0_ssts_touched_total, 11);
        assert_eq!(metrics.blocks_read_total, 11);
        assert!((metrics.sst_budget_violation_rate - 1.0).abs() <= f64::EPSILON);
        assert!(metrics.block_budget_violation_rate.abs() <= f64::EPSILON);
        Ok(())
    }
}

mod read_path_diagnostics {
    //! Regression coverage for benchmark read-path diagnostics.

    use crate::common::{open_with_mode, opts_for_mode};
    use cntryl_midge::{MidgeResult, Query, TransactionMode, WriteOptions};

    #[test]
    fn should_report_flushed_sst_read_deltas_without_setup_leakage() -> MidgeResult<()> {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("diagnostics")?;
        let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        write.put(b"key".to_vec(), b"value".to_vec(), None)?;
        write.commit(WriteOptions::best_effort())?;
        engine.flush_cf(&cf)?;
        let start = engine.read_path_diagnostics_snapshot_for_benchmarks();
        let runtime_start = engine.metrics().get_runtime_metrics()?;

        // Act - the first read opens/populates caches; the second verifies hits.
        for _ in 0..2 {
            let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
            assert_eq!(read.get(b"key")?.as_deref(), Some(b"value".as_slice()));
        }
        let end = engine.read_path_diagnostics_snapshot_for_benchmarks();
        let runtime_end = engine.metrics().get_runtime_metrics()?;

        // Assert - only the measured window contributes to each delta.
        assert!(end.read_only_begin_tx_count > start.read_only_begin_tx_count);
        assert!(end.read_only_snapshot_cache_hits > start.read_only_snapshot_cache_hits);
        assert!(end.sst_reader_cache_hits > start.sst_reader_cache_hits);
        assert!(end.sst_block_cache_hits > start.sst_block_cache_hits);
        assert_eq!(
            runtime_end.cache_hits - runtime_start.cache_hits,
            end.sst_block_cache_hits - start.sst_block_cache_hits,
        );
        assert_eq!(
            runtime_end.cache_misses - runtime_start.cache_misses,
            end.sst_block_cache_misses - start.sst_block_cache_misses,
        );
        assert!(end.candidate_blocks_checked > start.candidate_blocks_checked);
        assert!(end.data_blocks_read > start.data_blocks_read);
        Ok(())
    }

    #[test]
    fn should_isolate_read_path_diagnostics_between_engines() -> MidgeResult<()> {
        // Arrange
        let idle_engine = open_with_mode(&opts_for_mode("local"), "local");
        let busy_engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = busy_engine.create_column_family("diagnostics")?;
        let mut write = busy_engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        write.put(b"key".to_vec(), b"value".to_vec(), None)?;
        write.commit(WriteOptions::best_effort())?;
        busy_engine.flush_cf(&cf)?;

        let idle_start = idle_engine.read_path_diagnostics_snapshot_for_benchmarks();
        let busy_start = busy_engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Act
        for _ in 0..2 {
            let read = busy_engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
            assert_eq!(read.get(b"key")?.as_deref(), Some(b"value".as_slice()));
        }

        let idle_end = idle_engine.read_path_diagnostics_snapshot_for_benchmarks();
        let busy_end = busy_engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(
            idle_end, idle_start,
            "another engine leaked into idle metrics"
        );
        assert!(
            busy_end.read_only_begin_tx_count > busy_start.read_only_begin_tx_count,
            "the owning engine did not observe its read-only transactions"
        );
        assert!(
            busy_end.sst_block_cache_hits > busy_start.sst_block_cache_hits,
            "the owning engine did not observe its block-cache activity"
        );
        Ok(())
    }

    #[test]
    fn should_report_zero_delta_for_an_idle_engine_window() {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");

        // Act
        let start = engine.read_path_diagnostics_snapshot_for_benchmarks();
        let end = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(end, start);
    }

    #[test]
    fn should_reject_absent_key_with_bloom_without_reading_data_block() -> MidgeResult<()> {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("bloom-observability")?;
        let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        for index in (0..400).step_by(2) {
            write.put(
                format!("key-{index:04}").into_bytes(),
                b"present".to_vec(),
                None,
            )?;
        }
        write.commit(WriteOptions::best_effort())?;
        engine.flush_cf(&cf)?;

        // Act: find a deterministic in-range miss that the persisted bloom rejects.
        let mut observed_reject = false;
        for index in (1..399).step_by(2) {
            let before = engine.metrics().get_runtime_metrics()?;
            let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
            assert!(read.get(format!("key-{index:04}").as_bytes())?.is_none());
            let after = engine.metrics().get_runtime_metrics()?;
            if after.sst_bloom_rejects_total > before.sst_bloom_rejects_total {
                assert!(after.sst_bloom_checks_total > before.sst_bloom_checks_total);
                assert_eq!(
                    after.sst_data_blocks_read_total, before.sst_data_blocks_read_total,
                    "a definite bloom rejection must avoid data-block I/O"
                );
                observed_reject = true;
                break;
            }
        }

        // Assert
        assert!(
            observed_reject,
            "expected at least one persisted-bloom rejection"
        );
        Ok(())
    }

    #[test]
    fn should_count_flushed_range_scan_work_in_its_own_window() -> MidgeResult<()> {
        // Arrange
        let engine = open_with_mode(&opts_for_mode("local"), "local");
        let cf = engine.create_column_family("diagnostics")?;
        let mut write = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        write.put(b"a".to_vec(), b"one".to_vec(), None)?;
        write.put(b"b".to_vec(), b"two".to_vec(), None)?;
        write.put(b"c".to_vec(), b"three".to_vec(), None)?;
        write.commit(WriteOptions::best_effort())?;

        let mut delete = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        delete.delete_range(b"b".to_vec(), b"c".to_vec())?;
        delete.commit(WriteOptions::best_effort())?;
        engine.flush_cf(&cf)?;
        let start = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Act
        let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
        let rows = read.scan(&Query::new())?.try_collect()?;
        let end = engine.read_path_diagnostics_snapshot_for_benchmarks();

        // Assert
        assert_eq!(rows.len(), 2);
        assert!(end.candidate_sst_files_checked > start.candidate_sst_files_checked);
        assert!(end.candidate_blocks_checked > start.candidate_blocks_checked);
        assert!(end.data_blocks_read > start.data_blocks_read);
        assert!(end.range_tombstone_scans > start.range_tombstone_scans);
        Ok(())
    }
}

mod recovery_metrics_api {
    //! Integration tests for recovery metrics API.
    //!
    //! Validates engine-level visibility into startup recovery work.

    use cntryl_midge::{Engine, OpenOptions, TransactionMode, WriteOptions};
    use std::time::Duration;
    use tempfile::TempDir;

    #[test]
    fn should_report_wal_recovery_counters_when_engine_replays_wal() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        {
            let mut engine =
                Engine::open(OpenOptions::local(db_path).build().expect("build options"))
                    .expect("open engine");
            let cf = engine
                .get_column_family("default")
                .expect("default column family exists");

            // Commit without explicit flush to force WAL replay on reopen.
            for i in 0..20 {
                let key = format!("recovery-key-{i}").into_bytes();
                let value = format!("recovery-value-{i}").into_bytes();
                let mut tx = engine
                    .begin_tx(cf.id(), TransactionMode::ReadWrite)
                    .expect("begin tx");
                tx.put(key, value, None).expect("put");
                tx.commit(WriteOptions::buffered()).expect("commit");
            }
            engine
                .shutdown(Duration::from_secs(2))
                .expect("shutdown before reopen");
        }

        // Act
        let reopened = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
            .expect("reopen engine");
        let recovery = reopened
            .metrics()
            .get_recovery_metrics()
            .expect("get recovery metrics");
        let runtime = reopened
            .metrics()
            .get_runtime_metrics()
            .expect("get runtime metrics");

        // Assert
        assert!(
            recovery.wal_recovery_records_replayed > 0,
            "expected WAL recovery to replay at least one record"
        );
        assert!(
            recovery.wal_recovery_bytes_replayed > 0,
            "expected WAL recovery to replay at least one byte"
        );
        assert_eq!(
            runtime.wal_recovery_records_replayed,
            recovery.wal_recovery_records_replayed,
        );
        assert_eq!(
            runtime.wal_recovery_bytes_replayed,
            recovery.wal_recovery_bytes_replayed,
        );
        assert!(
            recovery.intent_log_replay_runs <= 1,
            "startup performs at most one intent replay run"
        );
    }

    #[test]
    fn should_expose_zero_recovery_metrics_on_fresh_engine_when_no_replay_needed() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();

        // Act
        let engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
            .expect("open engine");
        let recovery = engine
            .metrics()
            .get_recovery_metrics()
            .expect("get recovery metrics");

        // Assert
        assert_eq!(recovery.wal_recovery_records_replayed, 0);
        assert_eq!(recovery.wal_recovery_bytes_replayed, 0);
        assert_eq!(recovery.intent_log_replay_runs, 0);
        assert_eq!(recovery.intent_log_entries_replayed, 0);
    }

    #[test]
    fn should_report_one_intent_replay_when_reopening_a_prepared_flush() {
        // Arrange
        let temp_dir = TempDir::new().expect("temp dir");
        let db_path = temp_dir.path();
        let (_, table) = super::fixture::selected_history(db_path, false);
        // The fixture stops before the prepared writer releases its lease.
        let clock = cntryl_midge::__internal::simulation::SimulatedClock::new();
        clock.advance(Duration::from_mins(5));
        let options = OpenOptions::local(db_path)
            .lease_clock_for_testing(std::sync::Arc::new(clock))
            .build()
            .unwrap();

        // Act
        let mut engine = Engine::open(options.clone()).expect("reconcile selected intent");
        let recovery = engine.metrics().get_recovery_metrics().unwrap();
        let runtime = engine.metrics().get_runtime_metrics().unwrap();
        let selected = engine.metrics().get_storage_layout().unwrap();
        engine.shutdown(Duration::from_secs(10)).unwrap();
        drop(engine);
        let reopened = Engine::open(options).expect("reopen settled selection");
        let second = reopened.metrics().get_recovery_metrics().unwrap();

        // Assert
        assert_eq!(recovery.intent_log_replay_runs, 1);
        assert_eq!(recovery.intent_log_entries_replayed, 1);
        assert_eq!(runtime.intent_log_replay_runs, 1);
        assert_eq!(runtime.intent_log_entries_replayed, 1);
        assert!(selected
            .levels
            .iter()
            .flat_map(|level| &level.files)
            .any(|file| file.name == table));
        assert_eq!(second.intent_log_replay_runs, 0);
        assert_eq!(second.intent_log_entries_replayed, 0);
        let read = reopened.begin_tx(0, TransactionMode::ReadOnly).unwrap();
        assert_eq!(
            read.get(b"key").unwrap().as_deref(),
            Some(b"old".as_slice())
        );
    }
}
