use super::*;
use crate::engine::verification::{StorageVerifier, VerificationBarrierGuard};
use crate::runtime::{
    next_request_id, state::LocalStartup, ConflictPolicy, Runtime, RuntimeConfig, RuntimeHandle,
    RuntimeResponse, RuntimeState, TransactionOp, TransactionSubmission,
};
use cntryl_midge_core::common::{OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT};
use cntryl_midge_core::io::Fs;
use cntryl_midge_durability::selection::wal::Transaction;
use cntryl_midge_durability::wal::{encoding::TxnBatchRecord, DurabilityPolicy, WalOpKind};

fn local_cut(barrier: &mut VerificationBarrierGuard) -> Box<LocalSelection> {
    let Some(crate::engine::CapturedSelection::Local(selection, _)) = barrier.take_backup() else {
        panic!("expected a local backup cut");
    };
    selection
}

fn reopened(path: &Path, fs: &Arc<dyn Fs>) -> MidgeResult<(Runtime, RuntimeHandle)> {
    let timeout = DEFAULT_STORAGE_IO_TIMEOUT;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let (mut journal, _) = local::open(fs.clone(), [1; 16], &memory, timeout)?;
    journal.append(
        Transaction {
            id: 1,
            family: 0,
            begin: 1,
            commit: 3,
        },
        [Ok([TxnBatchRecord {
            cf_id: 0,
            op: WalOpKind::Put,
            key: b"first".as_slice().into(),
            value: Some(b"old".as_slice().into()),
            seq: 2,
            expiration: None,
            range_end: None,
        }])],
    )?;
    journal.sync_group([2; 16])?;
    drop(journal);
    let state = RuntimeState::try_from(LocalStartup {
        db_path: path,
        fs: fs.clone(),
        owner: [3; 16],
        memory: &memory,
        timeout,
    })?;
    let config = RuntimeConfig {
        writer_epoch: state.writer_epoch,
        // Keep the periodic sync out of tests of explicit barrier behavior.
        wal_batch_config: cntryl_midge_durability::wal::policy::BatchConfig {
            max_delay_ms: 3_600_000,
            ..Default::default()
        },
        ..RuntimeConfig::default()
    };
    Runtime::new().0.start_with_config(state, config)
}

fn write(handle: &RuntimeHandle, key: &'static [u8], policy: DurabilityPolicy) -> MidgeResult<u64> {
    let write = TransactionSubmission {
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: key.into(),
            value: b"value".as_slice().into(),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(policy),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
        charge: None,
    };
    match handle.send_apply_transaction_and_wait(next_request_id()?, write)? {
        RuntimeResponse::TransactionApplied { last_sequence, .. } => Ok(last_sequence),
        RuntimeResponse::Error { error, .. } => Err(error),
        other => panic!("unexpected transaction response {other:?}"),
    }
}

#[test]
fn should_verify_online_without_syncing_the_buffered_tail() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let verifier = StorageVerifier::new(handle.clone(), fs, source.path().to_owned(), false, false);
    let buffered = write(&handle, b"buffered", DurabilityPolicy::Batched)?;
    let before = inventory(source.path())?;

    // Act
    let report = verifier.verify_storage(DEFAULT_STORAGE_IO_TIMEOUT)?;
    let after = inventory(source.path())?;
    let synced = write(&handle, b"after", DurabilityPolicy::Strict)?;
    let next = verifier.verify_storage(DEFAULT_STORAGE_IO_TIMEOUT)?;

    // Assert
    assert_eq!(before, after);
    assert!(report.authoritative);
    assert_eq!(report.wal_boundary, Some(3));
    assert_eq!(report.wal_recovery_records_replayed, 1);
    assert!(synced > buffered);
    assert!(next.manifest_epoch > report.manifest_epoch);
    assert_eq!(next.wal_boundary, Some(synced));
    assert_eq!(next.wal_recovery_records_replayed, 3);
    Ok(())
}

#[test]
fn should_verify_flushed_v6_pages_at_the_same_cut_as_offline_inspection() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let response = handle.send_and_wait(crate::runtime::RuntimeMsg::FlushMemtable {
        request_id: next_request_id()?,
        cf_id: 0,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::capture_for_family(0),
    })?;
    crate::engine::Engine::finish_flush_response(response)?;
    let verifier = StorageVerifier::new(handle, fs, source.path().to_owned(), false, false);

    // Act
    let online = verifier.verify_storage(DEFAULT_STORAGE_IO_TIMEOUT)?;
    let offline = StorageVerifier::verify_path(source.path())?;

    // Assert
    assert_eq!(online.manifest_epoch, offline.manifest_epoch);
    assert_eq!(online.manifest_files_verified, 1);
    assert_eq!(online.sst_files_verified, 1);
    assert!(online.data_blocks_verified > 0);
    assert_eq!(online.data_blocks_verified, offline.data_blocks_verified);
    assert_eq!(online.bytes_verified, offline.bytes_verified);
    assert_eq!(online.wal_boundary, offline.wal_boundary);
    Ok(())
}

#[test]
fn should_release_the_online_barrier_when_rejecting_a_foreign_root() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let other = tempfile::tempdir()?;
    let other_fs = crate::engine::startup::existing_host_root(other.path())?;
    let (_other_runtime, _other_handle) = reopened(other.path(), &other_fs)?;
    let verifier = StorageVerifier::new(
        handle.clone(),
        other_fs,
        other.path().to_owned(),
        false,
        false,
    );

    // Act
    let result = verifier.verify_storage(DEFAULT_STORAGE_IO_TIMEOUT);
    let next = write(&handle, b"after", DurabilityPolicy::Strict)?;

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert!(next > 3);
    Ok(())
}

#[test]
fn should_report_damaged_selected_wal_online_without_repair() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    write(&handle, b"committed", DurabilityPolicy::Strict)?;
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let selection = local_cut(&mut barrier);
    barrier.release()?;
    let active = selection.root().active.unwrap();
    let path = source.path().join(local::segment_path(active.segment).0);
    let mut bytes = std::fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &bytes)?;
    let verifier = StorageVerifier::new(handle, fs, source.path().to_owned(), false, false);

    // Act
    let result = verifier.verify_storage(DEFAULT_STORAGE_IO_TIMEOUT);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(std::fs::read(path)?, bytes);
    Ok(())
}

#[test]
fn should_refuse_inspection_when_the_deadline_has_expired() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let selection = local_cut(&mut barrier);
    barrier.release()?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);

    // Act
    let expired = selection.inspect(
        &memory,
        OperationDeadline::from_budget(std::time::Duration::ZERO),
    );

    // Assert
    assert!(matches!(expired, Err(MidgeError::Timeout(_))));
    Ok(())
}

#[test]
fn should_refuse_inspection_when_a_write_has_superseded_the_cut() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let selection = local_cut(&mut barrier);
    barrier.release()?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);

    // Act
    write(&handle, b"after", DurabilityPolicy::Strict)?;
    let stale = selection.inspect(
        &memory,
        OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT),
    );

    // Assert
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    Ok(())
}

#[test]
fn should_capture_the_applied_frontier_when_reopening_skips_unused_sequences() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;

    // Act
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let through = barrier.sequence();
    let selection = local_cut(&mut barrier);
    barrier.release()?;
    let destination = tempfile::tempdir()?;
    let artifact = destination.path().join("backup");
    let manifest = capture(&selection, through, &artifact)?;

    // Assert
    assert_eq!(through, 3);
    assert_eq!(manifest.durability_frontier, through);
    Ok(())
}

#[test]
fn should_restore_only_the_synced_prefix_when_writes_continue_after_barrier_release(
) -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let destination = tempfile::tempdir()?;
    let artifact = paths::prepare_target(source.path(), &destination.path().join("backup"))?;
    let target = destination.path().join("restore");
    let first = write(&handle, b"buffered", DurabilityPolicy::Batched)?;

    // Act
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let through = barrier.sequence();
    let selection = local_cut(&mut barrier);
    barrier.release()?;
    let later = write(&handle, b"after", DurabilityPolicy::Strict)?;
    let manifest = capture(&selection, through, &artifact)?;
    let restored = crate::engine::Engine::restore_backup(
        &artifact,
        OpenOptions::local(target.clone()).build()?,
    )?;
    let copy = crate::engine::startup::existing_host_root(&target)?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let rows = local::recover_memtables(copy.as_ref(), selection.root().database, &memory)?;

    // Assert
    assert!(selection.belongs_to(&fs));
    assert!(later > first);
    assert_eq!(through, first);
    assert_eq!(manifest, restored);
    assert_eq!(manifest.database_format_version, 11);
    assert_eq!(manifest.durability_frontier, first);
    assert_eq!(rows.root, *selection.root());
    assert_eq!(rows.through, first);
    assert_eq!(
        rows.memtables[&0].get_at_seq(b"buffered", later)?,
        Some(b"value".to_vec())
    );
    assert_eq!(rows.memtables[&0].get_at_seq(b"after", later)?, None);
    Ok(())
}

#[test]
fn should_select_the_first_strict_commit_before_any_backup_or_periodic_sync() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let initial = local::inspect(fs.as_ref(), &memory)?.unwrap();

    // Act
    let first = write(&handle, b"before", DurabilityPolicy::Strict)?;
    let selected = local::inspect(fs.as_ref(), &memory)?.unwrap();
    let second = write(&handle, b"after", DurabilityPolicy::Strict)?;
    let next = local::inspect(fs.as_ref(), &memory)?.unwrap();

    // Assert
    assert!(second > first);
    assert_eq!(selected.wal_records, initial.wal_records + 1);
    assert_eq!(next.wal_records, selected.wal_records + 1);
    assert!(next.generation > selected.generation);
    Ok(())
}

#[test]
fn should_refuse_a_backup_when_a_later_wal_sync_passes_an_unlogged_write() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    write(&handle, b"unlogged", DurabilityPolicy::BestEffort)?;
    let synced = write(&handle, b"logged", DurabilityPolicy::Strict)?;

    // Act
    let barrier = VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT);
    let next = write(&handle, b"after", DurabilityPolicy::Strict)?;

    // Assert
    assert!(matches!(barrier, Err(MidgeError::WriteStall(_))));
    assert!(next > synced);
    Ok(())
}

#[test]
fn should_leave_the_destination_absent_when_the_cut_cannot_prove_the_frontier() -> MidgeResult<()> {
    // Arrange
    let source = tempfile::tempdir()?;
    let fs = crate::engine::startup::existing_host_root(source.path())?;
    let (_runtime, handle) = reopened(source.path(), &fs)?;
    let destination = tempfile::tempdir()?;
    let artifact = destination.path().join("backup");
    let mut barrier =
        VerificationBarrierGuard::acquire_for_backup(&handle, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let through = barrier.sequence();
    let selection = local_cut(&mut barrier);
    barrier.release()?;

    // Act
    let result = capture(&selection, through + 1, &artifact);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert!(!artifact.exists());
    Ok(())
}
