//! Public API behavior that does not depend on repository source layout.

use std::time::Duration;

use cntryl_midge::{
    CloudProviderConfig, Engine, GcsApiStyle, GcsCredentialSource, HybridStorageBudgetSnapshot,
    LocalStorageUsage, MemoryBudget, MidgeError, OpenOptions, SharedMemoryBudget,
    StorageAdmissionBlock, StorageAdmissionKind, StorageAdmissionReason, TransactionMode,
};

#[test]
fn should_size_cloud_recovery_memory_independently_of_runtime() {
    // Arrange
    const MIB: usize = 1024 * 1024;
    let open = |name, runtime, recovery| {
        let directory = tempfile::tempdir().unwrap();
        let options = OpenOptions::cloud_simulated(directory.path(), "bucket", name)
            .memory_budget(MemoryBudget::Bytes(runtime * MIB))
            .cloud_wal_recovery_memory_budget(recovery * MIB)
            .shared_memory_budget(SharedMemoryBudget::new(256 * MIB))
            .build()
            .unwrap();
        assert_eq!(
            options.cloud_wal_recovery_memory_budget_bytes(),
            Some(recovery * MIB)
        );
        let mut engine = Engine::open(options).unwrap();
        let metrics = engine.metrics();
        let replay = metrics.cloud_wal_recovery_memory().unwrap();
        let runtime = metrics
            .get_runtime_metrics()
            .unwrap()
            .memory_budget
            .unwrap();
        engine.shutdown(Duration::from_secs(10)).unwrap();
        (replay, runtime)
    };

    // Act
    let (replay, runtime) = open("baseline", 32, 64);
    let (same_replay, larger_runtime) = open("larger-runtime", 96, 64);
    let (larger_replay, same_runtime) = open("larger-recovery", 32, 128);

    // Assert
    assert_eq!(
        replay,
        cntryl_midge::CloudWalRecoveryMemorySnapshot {
            peak_accounted_bytes: replay.peak_accounted_bytes,
            ..same_replay
        }
    );
    assert_eq!(runtime.limit_bytes, same_runtime.limit_bytes);
    assert_eq!(runtime.limit_bytes, 32 * MIB);
    assert_eq!(larger_runtime.limit_bytes, 96 * MIB);
    assert!(larger_replay.read_window_bytes > replay.read_window_bytes);
    assert!(larger_replay.max_frame_bytes > replay.max_frame_bytes);
    assert!(larger_replay.max_pending_transaction_bytes > replay.max_pending_transaction_bytes);
    assert!(larger_replay.max_memtable_encoded_bytes > replay.max_memtable_encoded_bytes);
    assert!(larger_replay.checkpoint_workspace_bytes > replay.checkpoint_workspace_bytes);
}

#[test]
fn should_reject_cloud_recovery_limits_that_cannot_be_used() {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let cloud = OpenOptions::cloud_simulated(directory.path(), "bucket", "invalid-recovery");

    // Act
    let local = OpenOptions::local(directory.path())
        .cloud_wal_recovery_memory_budget(16 * 1024 * 1024)
        .build();
    let zero = cloud.clone().cloud_wal_recovery_memory_budget(0).build();
    let tiny = cloud.clone().cloud_wal_recovery_memory_budget(1).build();
    let beyond_host = cloud
        .shared_memory_budget(SharedMemoryBudget::new(32 * 1024 * 1024))
        .cloud_wal_recovery_memory_budget(64 * 1024 * 1024)
        .build();

    // Assert
    assert!(matches!(local, Err(MidgeError::InvalidArgument(_))));
    assert!(matches!(zero, Err(MidgeError::InvalidArgument(_))));
    assert!(matches!(tiny, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(beyond_host, Err(MidgeError::ResourceLimit(_))));
}

#[test]
fn should_expose_typed_storage_pressure_when_transaction_spill_exceeds_local_capacity() {
    // Arrange
    let directory = tempfile::tempdir().expect("database directory");
    let local_budget = 1024 * 1024;
    let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "typed-metrics")
        .local_storage_budget(local_budget)
        .transaction_memory_pool_size(8 * 1024)
        .background_compaction(false)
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
    let storage: HybridStorageBudgetSnapshot = snapshot.local_storage.expect("cloud disk budget");
    let usage: LocalStorageUsage = storage.usage;
    let pressure: StorageAdmissionBlock = storage.blocked_admission.expect("rejected admission");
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
