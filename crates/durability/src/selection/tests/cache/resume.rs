use super::*;
use std::time::Duration;

const EXPIRED: Duration = Duration::from_secs(34);

#[test]
fn should_resume_the_exact_private_suffix_when_remote_publication_lost_its_reply() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let first = cache.rotate([9; 16]).unwrap();
    let uploaded = writer
        .upload_plan()
        .unwrap()
        .stage_cached(&device.fs(), first.segment, &memory, &deadline)
        .unwrap();
    cloud.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));
    writer.publish_wal([10; 16], &uploaded, &deadline).unwrap();
    cloud.set_schedule(Schedule::Eager);
    cache.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    let second = cache.rotate([11; 16]).unwrap();
    // A worker uploaded the next segment but the writer never selected it.
    let _unselected = writer
        .upload_plan()
        .unwrap()
        .stage_cached(&device.fs(), second.segment, &memory, &deadline)
        .unwrap();
    cache.append(batch(7, 1), [Ok([row(8)])]).unwrap();
    let old = cache.sync_group([12; 16]).unwrap().clone();
    cache.append(batch(10, 1), [Ok([row(11)])]).unwrap();
    drop((cache, writer));
    device.power_loss_with(|d| d.options - 1);
    clock.advance(EXPIRED);

    // Act
    let (writer, mut cache, recovered) = store
        .resume_cache(Arc::new(device.fs()), [13; 16], &memory, &deadline)
        .unwrap();
    let fresh = cache.selected().unwrap().clone();
    let reused = cache.append(
        batch(old.sequence_limit - 2, 1),
        [Ok([row(old.sequence_limit - 1)])],
    );
    let next = old.sequence_limit + 1;
    cache.append(batch(next, 1), [Ok([row(next + 1)])]).unwrap();
    cache.sync_group([14; 16]).unwrap();
    drop((cache, writer));
    device.power_loss_with(|_| 0);
    let mut local = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, record| {
            local.push(record.seq);
            Ok(())
        })
        .unwrap();
    let mut remote = vec![];
    store
        .replay(&deadline, |_, record| {
            remote.push(record.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(fresh.owner, [13; 16]);
    assert!(fresh.epoch > old.epoch);
    assert!(fresh.active.unwrap().segment > old.segment_limit);
    assert_eq!(
        fresh.remote_ancestor,
        Some(recovered.root.identity().unwrap())
    );
    assert_eq!(recovered.through, 9);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 8));
    assert!(reused.is_err());
    assert_eq!(remote, [2, 5, 8]);
    assert_eq!(local, [2, 5, 8, next + 1]);
    drop(recovered);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reconcile_the_selected_suffix_when_restarting_after_a_failed_cache_root_rename() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let old = cache.sync_group([9; 16]).unwrap().clone();
    drop((cache, writer));
    clock.advance(EXPIRED);
    let fault = device.inject(Fault {
        op: FaultOp::Rename,
        path: "ROOT.tmp".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let failed = store.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);
    assert!(failed.is_err());
    assert!(device.fired(fault));
    device.power_loss_with(|_| 0);
    let private = local::read(&device.fs(), DATABASE).unwrap();
    let shared = store.read(&deadline).unwrap();
    let interrupted = CrashDevice::with_files(&device.files());
    let mut before_retry = vec![];
    store
        .replay_with_cache(&interrupted.fs(), &deadline, |_, record| {
            before_retry.push(record.seq);
            Ok(())
        })
        .unwrap();
    clock.advance(EXPIRED);
    let (writer, cache, recovered) = store
        .resume_cache(Arc::new(device.fs()), [11; 16], &memory, &deadline)
        .unwrap();
    let mut rows = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, record| {
            rows.push(record.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(private, old);
    assert_eq!(shared.owner, [10; 16]);
    assert_eq!(before_retry, [2]);
    let stale = store.replay_with_cache(&interrupted.fs(), &deadline, |_, _| panic!("stale proof"));
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert!(cache.selected().unwrap().active.unwrap().segment > shared.segment_limit);
    assert_eq!(writer.wal_tip().unwrap().digest, old.active.unwrap().digest);
    assert_eq!(recovered.through, 3);
    assert_eq!(rows, [2]);
    drop((cache, writer, recovered));
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_fence_a_cloud_renewal_when_the_private_cache_lock_is_lost() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    let before = cloud.image();

    // Act
    device.power_loss_with(|_| 0);
    let renewal = writer.renew(&deadline);
    let append = cache.append(batch(1, 1), [Ok([row(2)])]);

    // Assert
    assert!(matches!(renewal, Err(MidgeError::Fenced(_))));
    assert!(matches!(append, Err(MidgeError::Fenced(_))));
    assert_eq!(before.objects, cloud.image().objects);
}

#[test]
fn should_exclude_a_second_cache_owner_even_after_the_remote_grant_expires() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    clock.advance(EXPIRED);
    let files = device.files();
    let objects = cloud.image().objects;

    // Act
    let blocked = store.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);

    // Assert
    let err = blocked
        .err()
        .expect("second writer acquired a cache still in use");
    assert!(matches!(err, MidgeError::LeaseHeld(_)), "{err}");
    assert_eq!(files, device.files());
    assert_eq!(objects, cloud.image().objects);
    drop((cache, writer));
    let (_, _, recovered) = store
        .resume_cache(Arc::new(device.fs()), [11; 16], &memory, &deadline)
        .unwrap();
    assert_eq!(recovered.through, 3);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 2));
}

#[test]
fn should_leave_both_selections_untouched_when_the_cache_cannot_be_claimed() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    let before = device.files();
    let current = cloud.image();

    // Act
    let busy = store.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);
    clock.advance(EXPIRED);
    // The lifetime lock must be free to reach replay memory admission.
    drop((cache, writer));
    let limited = store.resume_cache(
        Arc::new(device.fs()),
        [10; 16],
        &ResourceBudget::new(1),
        &deadline,
    );
    let after = cloud.image();
    let _winner = store.acquire([11; 16], &deadline).unwrap();
    clock.advance(EXPIRED);
    let taken = cloud.image();
    let stale = store.resume_cache(Arc::new(device.fs()), [12; 16], &memory, &deadline);

    // Assert
    assert!(matches!(busy, Err(MidgeError::LeaseHeld(_))));
    assert!(matches!(limited, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert_eq!(before, device.files());
    assert_eq!(current.objects, after.objects);
    assert_eq!(taken.objects, cloud.image().objects);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reject_a_staged_wal_with_the_right_length_but_a_different_transaction() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let prefix = cache.rotate([9; 16]).unwrap();
    writer
        .upload_plan()
        .unwrap()
        .stage_cached(&device.fs(), prefix.segment, &memory, &deadline)
        .unwrap();
    drop((cache, writer));
    let root = store.read(&deadline).unwrap();
    let mut log = crate::selection::wal::SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    let mut different = row(2);
    different.key = bytes::Bytes::from_static(b"bad");
    log.append(batch(1, 1), [Ok([different])]).unwrap();
    let (bytes, wrong, _) = log.seal().unwrap();
    assert_eq!(wrong.end, prefix.end);
    assert_ne!(wrong.digest, prefix.digest);
    let key = format!("db/{}", crate::selection::history::cloud::key(prefix));
    let mut image = cloud.image();
    *image.objects.get_mut(&key).unwrap() = bytes;
    let damaged = SimulatedObjectStore::from_image(Schedule::Eager, &image);
    let restarted = control(&damaged, &clock);
    let before = device.files();
    clock.advance(EXPIRED);

    // Act
    let result = restarted.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);

    // Assert
    assert!(matches!(result, Err(MidgeError::Corruption(_))));
    assert_eq!(before, device.files());
    assert_eq!(image.objects, damaged.image().objects);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_refuse_a_foreign_local_lease_before_staging_a_cache_takeover() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    drop((cache, writer));
    clock.advance(EXPIRED);
    // A different cache's lease can have the same epoch.
    let other = CrashDevice::new();
    FsLeaderStore::new(Arc::new(other.fs()), LeaseClock::default())
        .acquire_leadership(&hex::encode([11; 16]))
        .unwrap();
    let mut before = device.files();
    before.insert(
        ".midge_leader".into(),
        other.files()[".midge_leader"].clone(),
    );
    let mismatched = CrashDevice::with_files(&before);
    let shared = cloud.image();

    // Act
    let result = store.resume_cache(Arc::new(mismatched.fs()), [10; 16], &memory, &deadline);

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert_eq!(before, mismatched.files());
    assert_eq!(shared.objects, cloud.image().objects);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_fence_a_late_cache_claim_when_an_unrelated_writer_wins() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let device = CrashDevice::new();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let cut = cache.sync_group([9; 16]).unwrap().clone();
    drop((cache, writer));
    clock.advance(EXPIRED);
    cloud.set_schedule(control_fault(Fate::Late));

    // Act
    let pending = store.resume_cache(Arc::new(device.fs()), [10; 16], &memory, &deadline);
    cloud.set_schedule(Schedule::Eager);
    let mut successor = store.acquire([11; 16], &deadline).unwrap();
    let late = cloud.land_late_effects();
    successor.reserve([12; 16], 32, 16, &deadline).unwrap();
    let selected = store
        .replay(&deadline, |_, _| panic!("stale private row"))
        .unwrap();
    let stale = store.replay_with_cache(&device.fs(), &deadline, |_, _| panic!("stale replay"));

    // Assert
    assert!(matches!(pending, Err(MidgeError::OutcomeUnknown(_))));
    assert_eq!(late, 1);
    assert_eq!(selected.owner, [11; 16]);
    assert!(selected.wal.is_none());
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert_eq!(local::read(&device.fs(), DATABASE).unwrap(), cut);
    assert_eq!(memory.used(), 0);
}
