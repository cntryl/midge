use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
use cntryl_midge_storage::object_store::Operation;
use std::time::Duration;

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
fn should_transfer_the_exact_logged_cut_when_handoff_follows_a_cache_drain() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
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
    let cloud = SimulatedObjectStore::eager();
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
    let cloud = SimulatedObjectStore::eager();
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
    let pending = writer.publish_cache(&cut, &memory, &deadline);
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
    assert_eq!(late, 1);
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert_eq!(root.owner, [9; 16]);
    assert!(root.wal.is_none());
    assert_eq!(wal_puts(&cloud), 1);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_keep_the_sealed_tip_private_when_the_upload_cannot_be_admitted() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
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
#[test]
fn should_preserve_the_exact_handoff_offer_when_the_replacement_cache_is_occupied() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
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
    let mut accepted = offer.accept(&deadline)?;
    accepted.reserve([10; 16], 1024, 1024, &deadline)?;
    let rejected = accepted.start_cache(Arc::new(occupied.fs()), [11; 16]);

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
