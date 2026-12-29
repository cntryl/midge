use super::*;
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;

#[test]
fn should_replay_writes_to_a_family_created_after_the_cache_worker_started() {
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

    // Act
    let family = writer.create_family("events", [9; 16], &deadline).unwrap();
    append_family(worker.as_ref(), family, 1).unwrap();
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let mut private = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            private.push((row.cf_id, row.seq));
            Ok(())
        })
        .unwrap();
    writer.drain_cache(&memory, &deadline).unwrap();
    let mut shared = vec![];
    store
        .replay(&deadline, |_, row| {
            shared.push((row.cf_id, row.seq));
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(private, [(family, 2)]);
    assert_eq!(shared, private);
}

#[test]
fn should_refuse_a_family_drop_before_publishing_its_private_segment() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let family = writer.create_family("events", [8; 16], &deadline).unwrap();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(Arc::new(device.fs()), [9; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    append_family(worker.as_ref(), family, 1).unwrap();
    append_one(worker.as_ref(), 4);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let before = store.read(&deadline).unwrap();

    // Act
    let drop_attempt = writer.drop_family(family, [10; 16], &deadline);
    let after = store.read(&deadline).unwrap();
    let drain = writer.drain_cache(&memory, &deadline);

    // Assert
    assert!(
        matches!(drop_attempt, Err(MidgeError::Busy(_))),
        "drop {drop_attempt:?}, subsequent upload {:?}",
        drain.as_ref().err()
    );
    assert_eq!(after, before);
    assert_eq!(drain.unwrap().tip.unwrap().last_sequence, 6);
    writer.drop_family(family, [11; 16], &deadline).unwrap();
    let next = writer.create_family("events", [12; 16], &deadline).unwrap();
    assert_ne!(next, family);
    append_family(worker.as_ref(), next, 7).unwrap();
    writer.drain_cache(&memory, &deadline).unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push((row.cf_id, row.seq));
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, [(0, 5), (next, 8)]);
}

#[test]
fn should_charge_the_pending_family_view_until_the_direct_cache_adopts_it() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let store = control(&cloud, &clock).with_catalog_budget(&memory);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    let initial = memory.used();
    let before = cloud.image();
    let pressure = memory
        .reserve(memory.limit() - initial - 128, "family admission pressure")
        .unwrap();

    // Act
    let denied = writer.create_family("events", [9; 16], &deadline);
    let after = cloud.image();
    drop(pressure);
    let family = writer.create_family("events", [10; 16], &deadline).unwrap();
    let pending = memory.used();
    let mut txn = batch(1, 1);
    txn.family = family;
    let mut record = row(2);
    record.cf_id = family;
    cache.append(txn, [Ok([record])]).unwrap();
    cache.sync_group([11; 16]).unwrap();
    let active = memory.used();
    drop(cache);
    drop(writer);
    device.power_loss_with(|d| d.options - 1);
    let mut rows = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            rows.push((row.cf_id, row.seq));
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(before.objects, after.objects);
    assert!(initial > 0 && active > initial && pending > active);
    assert_eq!(memory.used(), 0);
    assert_eq!(rows, [(family, 2)]);
}

#[test]
fn should_refuse_old_family_writes_when_a_drop_reply_is_lost() {
    for queued in [false, true] {
        for fate in [Fate::Late, Fate::FailAfter(Failure::Timeout)] {
            // Arrange
            let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
            let clock = SimulatedClock::new();
            let store = control(&cloud, &clock);
            let deadline = OperationDeadline::unbounded();
            let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
            let device = CrashDevice::new();
            let family = writer.create_family("events", [8; 16], &deadline).unwrap();
            let mut direct = Some(writer.start_cache(Arc::new(device.fs()), [9; 16]).unwrap());
            let worker = queued.then(|| {
                direct
                    .take()
                    .unwrap()
                    .into_writer(ResourceBudget::new(1024 * 1024))
                    .unwrap()
            });
            let before = device.files();
            cloud.set_schedule(control_fault(fate));

            // Act
            let retirement = writer.drop_family(family, [10; 16], &deadline);
            let write = if let Some(worker) = &worker {
                append_family(worker.as_ref(), family, 1)
            } else {
                let mut txn = batch(1, 1);
                txn.family = family;
                let mut record = row(2);
                record.cf_id = family;
                direct.as_mut().unwrap().append(txn, [Ok([record])])
            };
            cloud.set_schedule(Schedule::Eager);
            let applied = cloud.land_late_effects();
            let root = store.read(&deadline).unwrap();

            // Assert
            if fate == Fate::Late {
                assert!(matches!(retirement, Err(MidgeError::OutcomeUnknown(_))));
                assert!(matches!(write, Err(MidgeError::Fenced(_))));
                assert_eq!(applied, 1);
            } else {
                retirement.unwrap();
                assert!(matches!(write, Err(MidgeError::Corruption(_))));
                assert_eq!(applied, 0);
            }
            assert_eq!(device.files(), before);
            assert_eq!(root.manifest.id, [10; 16]);
        }
    }
}
