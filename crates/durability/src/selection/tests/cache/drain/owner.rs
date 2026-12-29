use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT;

#[test]
fn should_retry_every_unpublished_segment_when_the_upload_pool_recovers() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let device = CrashDevice::new();
    let cache = writer.start_cache(Arc::new(device.fs()), [8; 16])?;
    let worker = cache.into_writer(ResourceBudget::new(1024 * 1024))?;
    let uploads = ResourceBudget::new(1024 * 1024);
    let owner = writer.into_cache_owner(uploads.clone(), TIMEOUT)?;
    let held = uploads.reserve(uploads.limit(), "occupied upload pool")?;
    let original = store.read(&deadline)?;
    append_one(worker.as_ref(), 1);

    // Act
    let first = owner.seal()?.recv_timeout(TIMEOUT).unwrap()?;
    let denied = first.publication.recv_timeout(TIMEOUT).unwrap();
    let after_refusal = store.read(&deadline)?;
    append_one(worker.as_ref(), 4);
    drop(held);
    let second = owner.seal()?.recv_timeout(TIMEOUT).unwrap()?;
    let committed = second.publication.recv_timeout(TIMEOUT).unwrap()?;
    drop(worker);
    owner.release(&deadline)?;
    let mut rows = vec![];
    let recovered = store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert_eq!(first.next.through, 3);
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(after_refusal, original);
    assert_eq!(second.next.through, 6);
    assert_eq!(committed.next, second.next);
    assert_eq!(committed.tip.unwrap().last_sequence, 6);
    assert_eq!(recovered, committed.selected);
    assert_eq!(rows, [2, 5]);
    assert_eq!(uploads.used(), 0);
    Ok(())
}

#[test]
fn should_complete_an_admitted_seal_when_its_waiter_disconnects() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?;
    let worker = cache.into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    append_one(worker.as_ref(), 1);

    // Act
    let cut = owner.seal()?.recv_timeout(TIMEOUT).unwrap()?;
    let first = cut.next;
    drop(cut);
    // Reservation is ordered behind publication but cannot publish a segment.
    let extended = owner
        .reserve(first.sequence_limit + 1, first.segment_id + 1)?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    let mut rows = vec![];
    store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;
    let idle = owner.seal()?.recv_timeout(TIMEOUT).unwrap()?;
    let barrier = idle.publication.recv_timeout(TIMEOUT).unwrap()?;
    drop(worker);
    owner.release(&deadline)?;

    // Assert
    assert_eq!(rows, [2]);
    assert_eq!(extended.segment_id, first.segment_id);
    assert_eq!(extended.through, first.through);
    assert!(extended.sequence_limit > first.sequence_limit);
    assert_eq!(barrier.next, extended);
    assert_eq!(wal_puts(&cloud), 1);
    Ok(())
}

#[test]
fn should_refuse_control_release_when_private_writes_have_no_remote_receipt() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(device.fs()), [8; 16])?;
    let worker = cache.into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    worker.sync_with_timeout(TIMEOUT)?;
    drop(worker);

    // Act
    let released = owner.release(&deadline);
    let mut rows = vec![];
    store.replay_with_cache(&device.fs(), &deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert!(matches!(released, Err(MidgeError::Busy(_))));
    assert_eq!(rows, [2]);
    assert_eq!(wal_puts(&cloud), 0);
    Ok(())
}
