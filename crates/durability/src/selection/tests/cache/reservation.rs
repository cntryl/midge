use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
use std::time::Duration;

#[test]
fn should_preserve_the_exact_selected_prefix_when_extending_a_busy_cache() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    let shared = writer.drain_cache(&memory, &deadline).unwrap();
    append_one(worker.as_ref(), 4);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    worker
        .rotate_selected(
            worker.selected_prefix().unwrap(),
            DEFAULT_STORAGE_IO_TIMEOUT,
        )
        .unwrap()
        .unwrap();
    append_one(worker.as_ref(), 7);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let private = local::read(&device.fs(), DATABASE).unwrap();
    append_one(worker.as_ref(), 10);

    // Act
    let next = writer.reserve_cache(32, 8, &deadline).unwrap();
    let confirmed = store.read(&deadline).unwrap();
    let extended = local::read(&device.fs(), DATABASE).unwrap();
    let same = writer.reserve_cache(32, 8, &deadline).unwrap();
    let repeated = local::read(&device.fs(), DATABASE).unwrap();
    let mut selected = vec![];
    let restart = device.fork();
    restart.power_loss_with(|d| d.options - 1);
    store
        .replay_with_cache(&restart.fs(), &deadline, |_, row| {
            selected.push(row.seq);
            Ok(())
        })
        .unwrap();
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    append_one(worker.as_ref(), 17);
    writer.drain_cache(&memory, &deadline).unwrap();
    append_one(worker.as_ref(), 20);
    let final_cut = writer.drain_cache(&memory, &deadline).unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(next.sequence_limit, 32);
    assert_eq!(next.through, 9);
    assert_eq!(next.end_offset, private.active.unwrap().end);
    assert_eq!(extended.active, private.active);
    assert_eq!(
        extended.remote_ancestor,
        Some(confirmed.identity().unwrap())
    );
    assert_eq!(history::anchor(&extended), shared.tip);
    assert_eq!(extended.segment_limit, 8);
    assert_eq!(same, next);
    assert_eq!(repeated, extended);
    assert_eq!(selected, [2, 5, 8]);
    assert_eq!(final_cut.next.segment_id, 5);
    assert_eq!(rows, [2, 5, 8, 11, 18, 21]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_leave_the_grant_usable_when_a_cache_request_expires_before_admission() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    let original = store.read(&deadline).unwrap();

    // Act
    let denied = writer.reserve_cache(16, 4, &OperationDeadline::from_budget(Duration::ZERO));
    let unchanged = store.read(&deadline).unwrap();
    let barrier = writer.drain_cache(&memory, &deadline).unwrap();
    drop(worker);
    let closed = writer.reserve_cache(32, 8, &deadline);
    writer.release(&deadline).unwrap();

    // Assert
    assert!(matches!(denied, Err(MidgeError::Timeout(_))));
    assert_eq!(original, unchanged);
    assert!(matches!(closed, Err(MidgeError::Fenced(_))));
    assert_eq!(store.read(&deadline).unwrap(), barrier.selected);
    assert_eq!(barrier.tip.unwrap().last_sequence, 3);
}

#[test]
fn should_withhold_extended_ids_when_the_control_reply_is_unresolved() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let original = local::read(&device.fs(), DATABASE).unwrap();
    cloud.set_schedule(control_fault(Fate::Late));

    // Act
    let attempt = writer.reserve_cache(32, 8, &deadline);
    cloud.set_schedule(Schedule::Eager);
    let retry = writer.reserve_cache(32, 8, &deadline);
    let late = cloud.land_late_effects();
    let remote = store.read(&deadline).unwrap();
    let mut rows = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(attempt, Err(MidgeError::OutcomeUnknown(_))));
    assert!(matches!(retry, Err(MidgeError::Fenced(_))));
    assert_eq!(late, 1);
    assert_eq!(remote.sequence_limit, 32);
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), original);
    assert_eq!(rows, [2]);
}

#[test]
fn should_recover_the_durable_cache_when_local_grant_publication_fails_after_remote_selection() {
    for (op, path, effect) in [
        (FaultOp::Rename, "ROOT.tmp", FaultEffect::Before),
        (FaultOp::SyncDir, "", FaultEffect::After),
    ] {
        // Arrange
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let store = control(&cloud, &clock);
        let deadline = OperationDeadline::unbounded();
        let memory = ResourceBudget::new(1024 * 1024);
        let device = CrashDevice::new();
        let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
        let worker = writer
            .start_cache(Arc::new(device.fs()), [8; 16])
            .unwrap()
            .into_writer(memory.clone())
            .unwrap();
        append_one(worker.as_ref(), 1);
        worker
            .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
            .unwrap();
        let original = local::read(&device.fs(), DATABASE).unwrap();
        let fault = device.inject(Fault {
            op,
            path: path.into(),
            nth: 1,
            effect,
            error: FaultError::Io,
        });

        // Act
        let attempt = writer.reserve_cache(32, 8, &deadline);
        let retry = writer.reserve_cache(32, 8, &deadline);
        drop((worker, writer));
        device.power_loss_with(|_| 0);
        let remote = store.read(&deadline).unwrap();
        let local = local::read(&device.fs(), DATABASE).unwrap();
        clock.advance(Duration::from_secs(34));
        let (_next, fresh, recovered) = store
            .resume_cache(Arc::new(device.fs()), [9; 16], &memory, &deadline)
            .unwrap();

        // Assert
        assert!(device.fired(fault));
        assert!(attempt.is_err());
        assert!(matches!(retry, Err(MidgeError::Fenced(_))));
        assert_eq!(remote.sequence_limit, 32);
        if effect == FaultEffect::After {
            assert_eq!(local.remote_ancestor, Some(remote.identity().unwrap()));
            assert_eq!(local.sequence_limit, 32);
            assert_eq!(local.active, original.active);
        } else {
            assert_eq!(local, original);
        }
        assert_eq!(recovered.through, 3);
        assert!(fresh.selected().unwrap().active.unwrap().segment > 8);
    }
}

#[test]
fn should_refuse_to_advance_the_anchor_when_the_remote_segment_has_a_different_digest() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    let original = writer.seal_cache(&deadline).unwrap();
    let remote = store.read(&deadline).unwrap();
    let mut log =
        crate::selection::wal::SegmentWriter::start(Vec::new(), &remote, 1, None).unwrap();
    log.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let (body, prefix, _) = log.seal().unwrap();
    assert_ne!(prefix.digest, original.tip.unwrap().digest);
    let staged = writer
        .upload_plan()
        .unwrap()
        .stage(&body, prefix, None, &deadline)
        .unwrap();
    writer.publish_wal([9; 16], &staged, &deadline).unwrap();

    // Act
    let attempt = writer.reserve_cache(32, 8, &deadline);
    let retry = writer.drain_cache(&memory, &deadline);

    // Assert
    assert!(matches!(attempt, Err(MidgeError::Corruption(_))));
    assert!(matches!(retry, Err(MidgeError::Fenced(_))));
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), original.root);
}

#[test]
fn should_recover_the_private_suffix_when_remote_publications_exceed_the_ancestor_window() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline).unwrap();
    append_one(worker.as_ref(), 4);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();

    // Act
    for n in 1_u128..=1025 {
        writer.reserve(n.to_le_bytes(), 1, 1, &deadline).unwrap();
    }
    drop((worker, writer));
    device.power_loss_with(|_| 0);
    clock.advance(Duration::from_secs(34));
    let (writer, cache, recovered) = store
        .resume_cache(Arc::new(device.fs()), [9; 16], &memory, &deadline)
        .unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(rows, [2, 5]);
    assert_eq!(recovered.through, 6);
    assert_eq!(writer.wal_tip().unwrap().last_sequence, 6);
    assert!(cache.selected().unwrap().active.unwrap().segment > 1029);
    drop((cache, writer, recovered));
    assert_eq!(memory.used(), 0);
}
