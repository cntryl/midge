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
fn should_resume_the_same_drained_cache_immediately_after_release() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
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
    let cloud = SimulatedObjectStore::eager();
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
        let cloud = SimulatedObjectStore::eager();
        let store = control(&cloud, &clock);
        let deadline = OperationDeadline::unbounded();
        let memory = ResourceBudget::new(1024 * 1024);
        let mut clean = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
        let original = CrashDevice::new();
        drop(clean.start_cache(Arc::new(original.fs()), [8; 16]).unwrap());
        clean.release(&deadline).unwrap();

        // The other image has the same reservation and owner. Even an empty
        // active segment cannot prove that its sealed predecessor was drained.
        let other = SimulatedObjectStore::eager();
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
        let cloud = SimulatedObjectStore::eager();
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
