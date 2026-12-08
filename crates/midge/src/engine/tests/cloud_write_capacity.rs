use super::*;

#[test]
fn should_release_write_waiters_when_the_only_reclaimable_flush_becomes_retained() -> MidgeResult<()>
{
    // Arrange: only the live flush could free enough space for the larger admission.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "write-capacity", "retained-flush")
            .local_storage_budget(512 * 1024)
            .background_compaction(false)
            .build()?,
    )?;
    let storage = engine.lease_state.storage.as_ref().expect("hybrid storage");
    let flush = storage
        .reserve_for_flush_with_token(128 * 1024)
        .expect("live flush reservation");
    let scratch_bytes = storage
        .budget_snapshot()
        .free_bytes
        .checked_sub(64 * 1024)
        .expect("room for the smaller write");
    storage.admit_local_scratch_bytes(scratch_bytes)?;
    let before = engine.metrics().get_runtime_metrics()?;
    let charged = storage.budget_snapshot().total_committed_bytes;
    assert!(matches!(
        storage.admit_write_wal(96 * 1024, || 0),
        Err(MidgeError::WriteStall(_))
    ));
    assert!(!engine.wait_for_write_stall_clear(0, Duration::from_millis(25))?);

    // Act: the failed unlink keeps its charge without a remaining producer of free space.
    storage.retain_failed_flush(flush);
    let cleared = engine.wait_for_write_stall_clear(0, Duration::from_secs(2))?;
    let retry = storage.admit_write_wal(96 * 1024, || 0);

    // Assert: the wait ends before any write retries or releases the retained bytes.
    assert!(cleared, "the obsolete capacity wait remained registered");
    assert!(matches!(retry, Err(MidgeError::NoSpace(_))));
    assert_eq!(storage.budget_snapshot().total_committed_bytes, charged);
    let after = engine.metrics().get_runtime_metrics()?;
    assert_eq!(after.current_sequence, before.current_sequence);
    assert_eq!(after.wal_append_count, before.wal_append_count);

    let mut writer = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    writer.put(b"fit".to_vec(), b"writable".to_vec(), None)?;
    writer.commit(WriteOptions::cloud_strict())?;
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"fit")?.as_deref(), Some(b"writable".as_slice()));
    Ok(())
}
