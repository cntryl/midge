use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
use cntryl_midge_storage::object_store::Operation;
use std::time::Duration;

mod faults;
mod flush;
mod owner;
mod split;

fn wal_puts(cloud: &SimulatedObjectStore) -> usize {
    cloud
        .trace()
        .iter()
        .filter(|(request, _)| {
            request.operation == Operation::Put && request.key.starts_with("db/wal/")
        })
        .count()
}

#[test]
fn should_preserve_the_exact_handoff_offer_when_the_replacement_cache_is_occupied(
) -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let drained = store.read(&deadline)?;
    writer.offer_handoff([9; 16], &drained, &deadline)?;
    let target = control(&cloud, &clock);
    let offer = target.pending_handoff([9; 16], &deadline)?;
    let occupied = CrashDevice::with_files(&[("residue".into(), vec![1])].into());
    let before = occupied.files();
    let remote = cloud.image();

    // Act
    let rejected = offer.accept_fresh_cache(
        Arc::new(occupied.fs()),
        &ResourceBudget::new(1024 * 1024),
        &deadline,
    );

    // Assert
    assert!(matches!(rejected, Err(MidgeError::CompatibilityError(_))));
    assert_eq!(occupied.files(), before);
    assert!(
        target.pending_handoff([9; 16], &deadline).is_ok(),
        "rejected cache consumed the handoff offer"
    );
    assert_eq!(remote.objects, cloud.image().objects);
    Ok(())
}

#[test]
fn should_refuse_an_expired_handoff_after_the_private_namespace_claim() -> MidgeResult<()> {
    use cntryl_midge_core::Clock;
    use cntryl_midge_storage::cloud::CloudStorage;

    // Advance to the exact skew cutoff as soon as the cache is claimed.
    struct ExpireOnClaim(CrashDevice);
    impl Clock for ExpireOnClaim {
        fn now_millis(&self) -> u64 {
            if self.0.files().is_empty() {
                1_000
            } else {
                29_000
            }
        }
    }

    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let device = CrashDevice::new();
    let store = remote::ControlStore::new(
        Arc::new(CloudStorage::new(Arc::new(cloud.process()), "db".into())),
        DATABASE,
        Arc::new(ExpireOnClaim(device.clone())),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )?;
    let deadline = OperationDeadline::unbounded();
    let writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let drained = store.read(&deadline)?;
    writer.offer_handoff([9; 16], &drained, &deadline)?;
    let offer = store.pending_handoff([9; 16], &deadline)?;
    let before = cloud.image();

    // Act
    let result = offer.accept_fresh_cache(
        Arc::new(device.fs()),
        &ResourceBudget::new(1024 * 1024),
        &deadline,
    );

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert!(Namespace::read_local(&device.fs())?.is_some());
    assert!(!device.files().contains_key("ROOT"));
    let key = "db/midge_primary_lease.json";
    assert_eq!(cloud.image().objects[key], before.objects[key]);
    assert_eq!(store.read(&deadline)?, drained);
    Ok(())
}

#[test]
fn should_never_reacquire_a_released_grant_with_a_stale_handoff() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let drained = store.read(&deadline)?;
    writer.offer_handoff([9; 16], &drained, &deadline)?;
    let stale = store.pending_handoff([9; 16], &deadline)?;
    let delayed = store.pending_handoff([9; 16], &deadline)?;
    let winner = store.pending_handoff([9; 16], &deadline)?;
    let abandoned = CrashDevice::new();
    let unused = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(unused.fs());
    let ordinary = store.start_fresh_cache(fs.clone(), [9; 16], &memory, &deadline);
    assert!(matches!(ordinary, Err(MidgeError::LeaseHeld(_))));

    // Act
    cloud.set_schedule(control_fault(Fate::Late));
    let unknown = delayed.accept_fresh_cache(Arc::new(abandoned.fs()), &memory, &deadline);
    cloud.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));
    let (writer, cache, replay) =
        winner.accept_fresh_cache(Arc::new(CrashDevice::new().fs()), &memory, &deadline)?;
    cloud.set_schedule(Schedule::Eager);
    let late = cloud.land_late_effects();
    drop(cache);
    writer.release(&deadline)?;
    let before = cloud.image();
    let rejected = stale.accept_fresh_cache(fs.clone(), &memory, &deadline);

    // Assert
    assert!(matches!(unknown, Err(MidgeError::OutcomeUnknown(_))));
    assert!(!abandoned.files().contains_key("ROOT"));
    assert_eq!(late, 1);
    assert_eq!(store.read(&deadline)?, replay.root);
    assert!(matches!(rejected, Err(MidgeError::Fenced(_))));
    assert!(unused.files().is_empty());
    assert_eq!(cloud.image().objects, before.objects);
    let (_, _, resumed) = store.start_fresh_cache(fs, [9; 16], &memory, &deadline)?;
    assert_eq!(resumed.root.epoch, replay.root.epoch + 1);
    Ok(())
}

#[test]
fn should_replay_the_offered_wal_before_granting_a_new_cache_on_handoff() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    let drained = writer.drain_cache(&memory, &deadline)?.selected;
    drop(worker);
    writer.offer_handoff([9; 16], &drained, &deadline)?;
    let target = control(&cloud, &clock);
    let device = CrashDevice::new();
    let fs: Arc<dyn Fs> = Arc::new(device.fs());
    let before = cloud.image();
    let limited = target
        .pending_handoff([9; 16], &deadline)?
        .accept_fresh_cache(fs.clone(), &ResourceBudget::new(1), &deadline);
    assert!(matches!(limited, Err(MidgeError::ResourceLimit(_))));
    assert!(device.files().is_empty());
    assert_eq!(before.objects, cloud.image().objects);

    // Act
    let (mut next, cache, replay) = target
        .pending_handoff([9; 16], &deadline)?
        .accept_fresh_cache(fs.clone(), &memory, &deadline)?;
    next.check_cache_binding(&cache, &fs)?;
    let active = cache.into_writer(memory.clone())?;
    let prefix = active.selected_prefix().unwrap();
    append_one(active.as_ref(), prefix.through + 1);
    next.drain_cache(&memory, &deadline)?;
    drop(active);
    next.release(&deadline)?;
    let mut rows = vec![];
    store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert_eq!(replay.root.predecessor, drained.identity()?);
    assert_eq!(replay.root.generation, drained.generation + 1);
    assert_eq!(replay.root.epoch, drained.epoch + 1);
    assert_eq!(replay.root.owner, [9; 16]);
    assert_eq!(replay.root.wal, drained.wal);
    assert_eq!(replay.through, 3);
    assert!(replay.memtables[&0].contains_key_sequence(b"key", 2));
    assert_eq!(prefix.through, drained.sequence_limit);
    assert!(prefix.segment_id > drained.segment_limit);
    assert_eq!(rows, [2, drained.sequence_limit + 2]);
    drop(replay);
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_transfer_the_exact_logged_cut_when_handoff_follows_a_cache_drain() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let cache = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])
        .unwrap();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = cache.into_writer(memory.clone()).unwrap();
    append_one(worker.as_ref(), 1);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let selected = worker.selected_prefix().unwrap();
    worker
        .rotate_selected(selected, DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()
        .unwrap();
    append_one(worker.as_ref(), 4);

    // Act
    let cut = writer.seal_cache(&deadline).unwrap();
    // The next append arrives before the uploader publishes the sealed cut.
    append_one(worker.as_ref(), 7);
    let barrier = writer.publish_cache(&cut, &memory, &deadline).unwrap();
    let first = store.recover_memtables(None, &deadline, &memory).unwrap();
    let end = writer.drain_cache(&memory, &deadline).unwrap();
    let before = cloud.image();
    let idle = writer.drain_cache(&memory, &deadline).unwrap();
    let after = cloud.image();
    drop(worker);
    writer
        .offer_handoff([9; 16], &end.selected, &deadline)
        .unwrap();
    let replacement = control(&cloud, &clock);
    let mut next = replacement
        .pending_handoff([9; 16], &deadline)
        .unwrap()
        .accept(&deadline)
        .unwrap();
    next.reserve([10; 16], 32, 8, &deadline).unwrap();
    let fresh = CrashDevice::new();
    let new_cache = next.start_cache(Arc::new(fresh.fs()), [11; 16]).unwrap();
    let mut rows = vec![];
    replacement
        .replay_with_cache(&fresh.fs(), &deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(barrier.tip.unwrap().last_sequence, 6);
    assert_eq!(barrier.next.segment_id, 3);
    assert_eq!(first.root, barrier.selected);
    assert_eq!(first.through, 6);
    assert!(!first.memtables[&0].contains_key_sequence(b"key", 8));
    assert_eq!(end.tip.unwrap().last_sequence, 9);
    assert_eq!(end.selected, idle.selected);
    assert_eq!(end.next, idle.next);
    assert_eq!(before.objects, after.objects);
    assert_eq!(wal_puts(&cloud), 3);
    assert_eq!(new_cache.selected().unwrap().owner, [9; 16]);
    assert_eq!(rows, [2, 5, 8]);
    drop(first);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reuse_a_verified_cache_upload_when_its_reply_was_lost() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    cloud.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailAfter(Failure::Timeout)],
        scope: vec!["db/wal/".into()],
        operations: vec![Operation::Put],
    });

    // Act
    let lost = writer.drain_cache(&memory, &deadline);
    let private = worker.selected_prefix().unwrap();
    let before = store.read(&deadline).unwrap();
    cloud.set_schedule(Schedule::Eager);
    let retry = writer.drain_cache(&memory, &deadline).unwrap();
    drop(worker);
    writer.release(&deadline).unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, record| {
            rows.push(record.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(lost, Err(MidgeError::OutcomeUnknown(_))));
    assert!(before.wal.is_none());
    assert_eq!(retry.next, private);
    assert_eq!(retry.tip.unwrap().last_sequence, 3);
    assert_eq!(wal_puts(&cloud), 1);
    assert_eq!(rows, [2]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_withhold_a_strict_barrier_when_its_delayed_selection_loses_to_takeover() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    let cut = writer.seal_cache(&deadline).unwrap();
    cloud.set_schedule(control_fault(Fate::Late));

    // Act
    let pending = writer.publish_cache(&cut, &memory, &outage());
    cloud.set_schedule(Schedule::Eager);
    let fenced = writer.drain_cache(&memory, &deadline);
    clock.advance(Duration::from_secs(34));
    let mut winner = store.acquire([9; 16], &deadline).unwrap();
    let late = cloud.land_late_effects();
    winner.reserve([10; 16], 32, 8, &deadline).unwrap();
    let stale = winner.publish_cache(&cut, &memory, &deadline);
    let root = store
        .replay(&deadline, |_, _| panic!("stale cache selected"))
        .unwrap();

    // Assert
    assert!(matches!(pending, Err(MidgeError::OutcomeUnknown(_))));
    assert!(matches!(fenced, Err(MidgeError::Fenced(_))));
    assert!(late > 1, "no repeated copy may displace the successor");
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert_eq!(root.owner, [9; 16]);
    assert!(root.wal.is_none());
    assert_eq!(wal_puts(&cloud), 1);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_keep_the_sealed_tip_private_when_the_upload_cannot_be_admitted() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_one(worker.as_ref(), 1);
    let old = store.read(&deadline).unwrap();

    // Act
    let refused = writer.drain_cache(&ResourceBudget::new(1), &deadline);
    drop(worker);
    let handoff = writer.offer_handoff([9; 16], &old, &deadline);
    let mut rows = vec![];
    let selected = store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(handoff, Err(MidgeError::Busy(_))));
    assert_eq!(selected, old);
    assert_eq!(rows, [2]);
    assert_eq!(wal_puts(&cloud), 0);
    assert_eq!(memory.used(), 0);
}
