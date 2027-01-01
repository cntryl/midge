//! Public runtime metrics, storage layout, and request deadlines.

use cntryl_midge::{Engine, EngineHealth, MidgeError, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;
use tempfile::TempDir;

#[test]
fn should_expose_local_engine_observability_surfaces() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path();

    let engine = Engine::open(OpenOptions::local(db_path).build().expect("build options"))
        .expect("open engine");
    let default_cf = engine
        .get_column_family("default")
        .expect("default column family");

    let mut tx = engine
        .begin_tx(default_cf.id(), TransactionMode::ReadWrite)
        .expect("begin tx");
    tx.put(b"alpha".to_vec(), b"value-alpha".to_vec(), None)
        .expect("put alpha");
    tx.put(b"bravo".to_vec(), b"value-bravo".to_vec(), None)
        .expect("put bravo");
    tx.commit(WriteOptions::best_effort())
        .expect("commit best effort");
    engine.flush_cf(&default_cf).expect("flush default cf");

    // Act
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    let layout = engine
        .metrics()
        .get_storage_layout()
        .expect("storage layout");
    let report = engine
        .storage_verifier()
        .verify_storage(Duration::from_secs(5))
        .expect("verify storage");
    let offline_report =
        cntryl_midge::StorageVerifier::verify_path(db_path).expect("offline verify path");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Healthy);
    assert!(
        metrics.sst_count >= 1,
        "flush should publish at least one SST"
    );
    assert!(
        metrics.manifest_flush_frontiers[&0].expect("default family remains live")
            >= metrics.current_sequence,
        "flush should advance manifest durability frontier"
    );
    assert_eq!(
        metrics.max_memtable_wal_segment_gap, 0,
        "local explicit flush should leave no outstanding WAL segment gap"
    );
    assert_eq!(
        metrics.wal_append_count, 0,
        "a best-effort commit does not append to this engine's WAL"
    );
    assert!(metrics.flush_build_count >= 1);
    assert!(metrics.flush_publish_count >= 1);
    assert!(metrics.flush_enqueued_total >= metrics.flush_build_count);
    assert!(metrics.flush_build_ns_total >= metrics.flush_build_ns_max);
    assert!(metrics.flush_publish_ns_total >= metrics.flush_publish_ns_max);
    assert_eq!(metrics.flush_queue_depth, 0);
    assert_eq!(metrics.flush_inflight, 0);
    assert_eq!(metrics.flush_failures_total, 0);
    assert_eq!(metrics.flush_retries_total, 0);
    if metrics.wal_fsync_count > 0 {
        assert!(metrics.wal_fsync_ns_max > 0);
        assert!(metrics.wal_fsync_ns_total >= metrics.wal_fsync_ns_max);
    }
    assert_eq!(metrics.cache_hits + metrics.cache_misses, 0);
    assert_eq!(metrics.cloud_async_wal_uploads_failed, 0);
    assert_eq!(metrics.hybrid_pending_evictions, 0);
    let sealed_local_wal = crate::common::sealed_wal_segment_files(db_path);
    assert!(
        sealed_local_wal.is_empty(),
        "manifest-covered sealed local WAL segments should be pruned: {sealed_local_wal:?}"
    );
    assert_eq!(layout.health, EngineHealth::Healthy);
    assert!(
        layout
            .levels
            .iter()
            .map(|level| level.file_count)
            .sum::<usize>()
            >= 1,
        "layout should report the flushed SST"
    );
    assert!(
        layout
            .levels
            .iter()
            .flat_map(|level| level.files.iter())
            .all(|file| file.smallest_key.is_some()
                && file.largest_key.is_some()
                && file.smallest_seq.is_some()
                && file.largest_seq.is_some()
                && file.size_bytes > 0),
        "published SSTs must have complete metadata"
    );
    assert!(report.manifest_files_verified >= 1);
    assert!(report.sst_files_verified >= 1);
    assert_eq!(report.health, EngineHealth::Healthy);
    assert_eq!(offline_report.health, EngineHealth::Healthy);
    assert!(offline_report.manifest_files_verified >= 1);
}

#[test]
fn should_install_explicit_memtable_size_in_runtime_metrics() {
    // Arrange
    let memtable_size = 128 * 1024;

    let engine = Engine::open(
        OpenOptions::in_memory()
            .with_memtable_size_limit(memtable_size)
            .build()
            .expect("build options"),
    )
    .expect("open in-memory engine");

    // Act
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");

    // Assert
    assert_eq!(metrics.memtable_size_limit, memtable_size);
    assert_eq!(metrics.memtable_flush_threshold, memtable_size);
    assert_eq!(metrics.max_memtable_wal_segment_gap, 0);
}

#[test]
fn should_install_explicit_memtable_limits_in_runtime_metrics_when_both_are_set() {
    // Arrange
    let memtable_size = 256 * 1024;
    let flush_threshold = 128 * 1024;

    let engine = Engine::open(
        OpenOptions::in_memory()
            .with_memtable_size_limit(memtable_size)
            .memtable_flush_threshold_for_testing(flush_threshold)
            .build()
            .expect("build options"),
    )
    .expect("open in-memory engine");

    // Act
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");

    // Assert
    assert_eq!(metrics.memtable_size_limit, memtable_size);
    assert_eq!(metrics.memtable_flush_threshold, flush_threshold);
    assert_eq!(metrics.max_memtable_wal_segment_gap, 0);
}

#[test]
fn should_return_runtime_metrics_within_generous_timeout() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let engine = Engine::open(
        OpenOptions::local(temp_dir.path())
            .build()
            .expect("build options"),
    )
    .expect("open engine");

    // Act
    let metrics = engine
        .metrics()
        .get_runtime_metrics_with_timeout(Duration::from_secs(2))
        .expect("runtime metrics within timeout");

    // Assert
    assert_eq!(metrics.health, EngineHealth::Healthy);
}

#[test]
fn should_reject_zero_deadline_for_runtime_metrics_without_sending_a_request() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let engine = Engine::open(
        OpenOptions::local(temp_dir.path())
            .build()
            .expect("build options"),
    )
    .expect("open engine");

    // Act
    let result = engine
        .metrics()
        .get_runtime_metrics_with_timeout(Duration::ZERO);

    // Assert
    assert!(
        matches!(result, Err(MidgeError::Timeout(_))),
        "expected an immediate Timeout for a zero deadline, got: {result:?}"
    );

    // A zero deadline must fail fast without ever registering a response
    // slot, so the runtime must still answer a normal request afterward.
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");
    assert_eq!(metrics.health, EngineHealth::Healthy);
}

#[test]
fn should_reject_runtime_metrics_request_after_engine_shutdown() {
    // Arrange
    let temp_dir = TempDir::new().expect("temp dir");
    let mut engine = Engine::open(
        OpenOptions::local(temp_dir.path())
            .build()
            .expect("build options"),
    )
    .expect("open engine");
    engine
        .shutdown(Duration::from_secs(2))
        .expect("shutdown engine");

    // Act
    let result = engine
        .metrics()
        .get_runtime_metrics_with_timeout(Duration::from_secs(2));

    // Assert: a closed engine must reject the request rather than hang until
    // the deadline.
    assert!(
        matches!(result, Err(MidgeError::Closed(_))),
        "expected a closed-runtime rejection, got: {result:?}"
    );
}
