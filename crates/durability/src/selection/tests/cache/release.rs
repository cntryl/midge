use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;

fn release_cache(
    store: &remote::ControlStore,
    device: &CrashDevice,
    memory: &ResourceBudget,
    deadline: &OperationDeadline,
) -> (Root, CrashDevice) {
    let mut writer = store.initialize([7; 16], cloud_root(), deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let before_drain = CrashDevice::with_files(&device.files());
    let drained = writer.drain_cache(memory, deadline).unwrap();
    drop(worker);
    writer.release(deadline).unwrap();
    (drained.selected, before_drain)
}

#[test]
fn should_continue_above_the_shared_wal_reservation_when_opening_a_fresh_cache() -> MidgeResult<()>
{
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let old = CrashDevice::new();
    let (previous, _) = release_cache(&store, &old, &memory, &deadline);
    let reopened = control(&cloud, &clock);
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let before = cloud.image();
    let limited =
        reopened.start_fresh_cache(fs.clone(), [9; 16], &ResourceBudget::new(1), &deadline);
    assert!(matches!(limited, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(cloud.image().objects, before.objects);
    assert!(device.files().is_empty());
    cloud.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));

    // Act
    let (mut writer, cache, recovered) =
        reopened.start_fresh_cache(fs.clone(), [10; 16], &memory, &deadline)?;
    cloud.set_schedule(Schedule::Eager);
    writer.check_cache_binding(&cache, &fs)?;
    let worker = cache.into_writer(memory.clone())?;
    let prefix = worker.selected_prefix().unwrap();
    append_one(worker.as_ref(), prefix.through + 1);
    writer.drain_cache(&memory, &deadline)?;
    drop(worker);
    writer.release(&deadline)?;
    let mut rows = vec![];
    reopened.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert_eq!(recovered.root.generation, previous.generation + 1);
    assert_eq!(recovered.root.epoch, previous.epoch + 1);
    assert_eq!(recovered.root.wal, previous.wal);
    assert_eq!(recovered.through, 3);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 2));
    assert_eq!(prefix.through, previous.sequence_limit);
    assert!(prefix.segment_id > previous.segment_limit);
    assert_eq!(rows, [2, previous.sequence_limit + 2]);
    drop(recovered);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_nonempty_caches_or_live_grants_before_fresh_takeover() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16])?;
    let fresh = CrashDevice::new();
    let before = cloud.image();
    let foreign = CrashDevice::new();
    Namespace::new([99; 16], [7; 16], Roles::CACHE)?.claim_local(&foreign.fs())?;

    // Act
    let denied = store.start_fresh_cache(Arc::new(fresh.fs()), [9; 16], &memory, &deadline);
    assert!(matches!(denied, Err(MidgeError::LeaseHeld(_))));
    assert!(fresh.files().is_empty());
    cache.append(batch(1, 1), [Ok([row(2)])])?;
    cache.sync_group([10; 16])?;
    drop((cache, writer));
    clock.advance(std::time::Duration::from_secs(34));
    let mut mixed = device.files();
    mixed.insert("FORMAT".into(), b"midge-format-version=10\n".to_vec());
    for image in [
        device.files(),
        mixed,
        foreign.files(),
        [("residue".into(), vec![1])].into(),
    ] {
        let occupied = CrashDevice::with_files(&image);
        let refused =
            store.start_fresh_cache(Arc::new(occupied.fs()), [11; 16], &memory, &deadline);

        // Assert
        assert!(matches!(refused, Err(MidgeError::CompatibilityError(_))));
        assert_eq!(occupied.files(), image);
    }
    assert_eq!(cloud.image().objects, before.objects);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_keep_the_winning_cache_when_an_earlier_fresh_claim_lands_late() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let (previous, _) = release_cache(&store, &CrashDevice::new(), &memory, &deadline);
    let loser = CrashDevice::new();
    let winner = CrashDevice::new();
    cloud.set_schedule(control_fault(Fate::Late));

    // Act
    let pending = store.start_fresh_cache(Arc::new(loser.fs()), [9; 16], &memory, &deadline);
    cloud.set_schedule(Schedule::Eager);
    let partial = loser.files();
    let (writer, cache, replay) =
        store.start_fresh_cache(Arc::new(winner.fs()), [10; 16], &memory, &deadline)?;
    let delayed = cloud.land_late_effects();
    let retry = store.start_fresh_cache(Arc::new(loser.fs()), [11; 16], &memory, &deadline);
    let selected = store.read(&deadline)?;

    // Assert
    assert!(matches!(pending, Err(MidgeError::OutcomeUnknown(_))));
    assert_eq!(delayed, 1);
    assert_eq!(selected.owner, [10; 16]);
    assert_eq!(selected.epoch, previous.epoch + 1);
    assert_eq!(selected, replay.root);
    assert_eq!(
        cache.selected()?.remote_ancestor,
        Some(selected.identity()?)
    );
    assert!(replay.memtables[&0].contains_key_sequence(b"key", 2));
    assert!(matches!(retry, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(loser.files(), partial);
    drop((writer, cache, replay));
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_keep_the_shared_cut_when_fresh_cache_root_installation_fails() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let (previous, _) = release_cache(&store, &CrashDevice::new(), &memory, &deadline);
    let interrupted = CrashDevice::new();
    let fault = interrupted.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let failed = store.start_fresh_cache(Arc::new(interrupted.fs()), [9; 16], &memory, &deadline);
    assert!(failed.is_err() && interrupted.fired(fault));
    interrupted.power_loss_with(|_| 0);
    let claimed = store.read(&deadline)?;
    clock.advance(std::time::Duration::from_secs(34));
    let partial = interrupted.files();
    let retry = store.start_fresh_cache(Arc::new(interrupted.fs()), [10; 16], &memory, &deadline);
    let fresh = CrashDevice::new();
    let (_, _, replay) =
        store.start_fresh_cache(Arc::new(fresh.fs()), [11; 16], &memory, &deadline)?;

    // Assert
    assert_eq!(claimed.owner, [9; 16]);
    assert!(matches!(retry, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(interrupted.files(), partial);
    assert_eq!(replay.root.epoch, claimed.epoch + 1);
    assert_eq!(replay.root.wal, previous.wal);
    assert_eq!(replay.through, 3);
    assert!(replay.memtables[&0].contains_key_sequence(b"key", 2));
    Ok(())
}

#[test]
fn should_resume_the_same_drained_cache_immediately_after_release() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let (before, _) = release_cache(&store, &device, &memory, &deadline);
    device.power_loss_with(|d| d.options - 1);
    let reopened = control(&cloud, &clock);

    // Act
    let mut rows = vec![];
    let replay = reopened.replay_with_cache(&device.fs(), &deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    });
    let claim = reopened.resume_cache(Arc::new(device.fs()), [9; 16], &memory, &deadline);

    // Assert
    assert!(
        replay.is_ok() && claim.is_ok(),
        "replay {:?}, resume {:?}",
        replay.as_ref().err(),
        claim.as_ref().err()
    );
    assert_eq!(replay.unwrap(), before);
    assert_eq!(rows, [2]);
    let (mut writer, cache, recovered) = claim.unwrap();
    assert_eq!(recovered.through, 3);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 2));
    assert_eq!(recovered.root.owner, [9; 16]);
    assert_eq!(recovered.root.epoch, before.epoch + 1);
    let worker = cache.into_writer(memory.clone()).unwrap();
    let prefix = worker.selected_prefix().unwrap();
    assert!(prefix.segment_id > before.segment_limit);
    assert_eq!(prefix.through, before.sequence_limit);
    append_one(worker.as_ref(), prefix.through + 1);
    writer.drain_cache(&memory, &deadline).unwrap();
    drop((worker, recovered));
    writer.release(&deadline).unwrap();
    let mut shared = vec![];
    store
        .replay(&deadline, |_, row| {
            shared.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(shared, [2, before.sequence_limit + 2]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_refuse_the_pre_drain_copy_when_only_the_active_wal_matches_the_released_tip() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let (_, old) = release_cache(&store, &CrashDevice::new(), &memory, &deadline);
    let before = old.files();
    let remote = cloud.image();

    // Act
    let read = store.replay_with_cache(&old.fs(), &deadline, |_, _| panic!("stale replay"));
    let claim = store.resume_cache(Arc::new(old.fs()), [9; 16], &memory, &deadline);

    // Assert
    assert!(matches!(read, Err(MidgeError::Fenced(_))));
    assert!(matches!(claim, Err(MidgeError::Fenced(_))));
    assert_eq!(before, old.files());
    assert_eq!(remote.objects, cloud.image().objects);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_refuse_an_unpublished_suffix_under_a_cleanly_released_reservation() {
    for sealed in [false, true] {
        // Arrange
        let clock = SimulatedClock::new();
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let store = control(&cloud, &clock);
        let deadline = OperationDeadline::unbounded();
        let memory = ResourceBudget::new(1024 * 1024);
        let mut clean = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
        let original = CrashDevice::new();
        drop(clean.start_cache(Arc::new(original.fs()), [8; 16]).unwrap());
        clean.release(&deadline).unwrap();

        // The other image has the same reservation and owner. Even an empty
        // active segment cannot prove that its sealed predecessor was drained.
        let other = SimulatedObjectStore::versioned(Schedule::Eager);
        let fork = control(&other, &clock);
        let mut writer = fork.initialize([7; 16], cloud_root(), &deadline).unwrap();
        assert_eq!(
            store.read(&deadline).unwrap(),
            fork.read(&deadline).unwrap()
        );
        let device = CrashDevice::new();
        let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
        cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
        if sealed {
            cache.rotate([9; 16]).unwrap();
        } else {
            cache.sync_group([9; 16]).unwrap();
        }
        drop((cache, writer));
        let before = device.files();
        let remote = cloud.image();

        // Act
        let read = store.replay_with_cache(&device.fs(), &deadline, |_, _| panic!("private row"));
        let claim = store.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);

        // Assert
        assert!(matches!(read, Err(MidgeError::Fenced(_))));
        assert!(matches!(claim, Err(MidgeError::Fenced(_))));
        assert_eq!(before, device.files());
        assert_eq!(remote.objects, cloud.image().objects);
        let (_, _, recovered) = store
            .resume_cache(Arc::new(original.fs()), [11; 16], &memory, &deadline)
            .unwrap();
        assert_eq!(recovered.through, 0);
        assert!(recovered.memtables.is_empty());
        assert_eq!(memory.used(), 0);
    }
}

#[test]
fn should_refuse_the_old_drained_cache_after_an_intervening_owner_releases_control() {
    for change_root in [false, true] {
        // Arrange
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let store = control(&cloud, &SimulatedClock::new());
        let deadline = OperationDeadline::unbounded();
        let memory = ResourceBudget::new(1024 * 1024);
        let device = CrashDevice::new();
        let (drained, _) = release_cache(&store, &device, &memory, &deadline);
        let mut next = store.acquire([9; 16], &deadline).unwrap();
        if change_root {
            next.reserve([10; 16], 32, 8, &deadline).unwrap();
        }
        next.release(&deadline).unwrap();
        assert_eq!(store.read(&deadline).unwrap() != drained, change_root);
        let before = device.files();
        let remote = cloud.image();

        // Act
        let read = store.replay_with_cache(&device.fs(), &deadline, |_, _| panic!("stale replay"));
        let claim = store.resume_cache(Arc::new(device.fs()), [11; 16], &memory, &deadline);

        // Assert
        assert!(matches!(read, Err(MidgeError::Fenced(_))));
        assert!(matches!(claim, Err(MidgeError::Fenced(_))));
        assert_eq!(before, device.files());
        assert_eq!(remote.objects, cloud.image().objects);
        assert_eq!(memory.used(), 0);
    }
}
