use super::cloud::{cloud_root, control, control_fault};
use super::wal::{batch, row};
use super::*;
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::{common::OperationDeadline, simulation::clock::SimulatedClock};
use cntryl_midge_storage::object_store::{Failure, Fate, Schedule, SimulatedObjectStore};

#[test]
fn should_recover_only_the_unpublished_cache_suffix_when_a_remote_reply_is_lost() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let selected = cache.rotate([9; 16]).unwrap();
    cache.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    cache.sync_group([10; 16]).unwrap();
    cache.append(batch(7, 1), [Ok([row(8)])]).unwrap();
    let plan = writer.upload_plan().unwrap();
    let memory = ResourceBudget::new(1024 * 1024);
    let staged = plan
        .stage_cached(&device.fs(), selected.segment, &memory, &deadline)
        .unwrap();
    cloud.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));
    writer.publish_wal([11; 16], &staged, &deadline).unwrap();
    cloud.set_schedule(Schedule::Eager);
    drop(cache);
    device.power_loss_with(|d| d.options - 1);
    let restarted = control(&cloud, &clock);

    // Act
    let mut rows = vec![];
    let cut = restarted
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(rows, [row(2), row(5)]);
    assert_eq!(cut.publication, [11; 16]);
    let mut fresh = vec![];
    restarted
        .replay(&deadline, |_, row| {
            fresh.push(row);
            Ok(())
        })
        .unwrap();
    assert_eq!(fresh, [row(2)]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reject_an_active_or_unbudgeted_cache_upload_before_remote_publication() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let first = cache.rotate([9; 16]).unwrap();
    cache.append(batch(4, 1), [Ok([row(5)])]).unwrap();
    cache.sync_group([10; 16]).unwrap();
    let active = cache.selected().unwrap().active.unwrap();
    let plan = writer.upload_plan().unwrap();
    let memory = ResourceBudget::new(1024 * 1024);

    // Act
    let premature = plan.stage_cached(&device.fs(), active.segment, &memory, &deadline);
    let limited = plan.stage_cached(
        &device.fs(),
        first.segment,
        &ResourceBudget::new(1),
        &deadline,
    );
    let second = cache.rotate([11; 16]).unwrap();
    let later = plan
        .stage_cached(&device.fs(), second.segment, &memory, &deadline)
        .unwrap();
    let gap = writer.publish_wal([12; 16], &later, &deadline);
    let earlier = plan
        .stage_cached(&device.fs(), first.segment, &memory, &deadline)
        .unwrap();
    writer.publish_wal([13; 16], &earlier, &deadline).unwrap();
    writer.publish_wal([14; 16], &later, &deadline).unwrap();

    // Assert
    assert!(premature.is_err());
    assert!(limited.is_err());
    assert!(gap.is_err());
    assert_eq!(memory.used(), 0);
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, [row(2), row(5)]);
}

#[test]
fn should_withhold_a_local_acknowledgement_when_cloud_ownership_expires() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    let before = local::read(&device.fs(), DATABASE).unwrap();
    clock.advance(std::time::Duration::from_secs(34));
    let _winner = store.acquire([10; 16], &deadline).unwrap();

    // Act
    let sync = cache.sync_group([11; 16]).map(|_| ());
    let second = cache.append(batch(4, 1), [Ok([row(5)])]);

    // Assert
    assert!(matches!(sync, Err(MidgeError::Fenced(_))));
    assert!(matches!(second, Err(MidgeError::Fenced(_))));
    assert_eq!(before, local::read(&device.fs(), DATABASE).unwrap());
}

#[test]
fn should_leave_a_private_cache_untouched_when_another_writer_owns_the_control_record() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    drop(cache);
    let before = device.files();
    clock.advance(std::time::Duration::from_secs(34));
    let successor = store.acquire([10; 16], &deadline).unwrap();

    // Act
    let result = store.replay_with_cache(&device.fs(), &deadline, |_, _| panic!("stale cache"));

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))));
    assert_eq!(before, device.files());
    assert_eq!(successor.wal_tip(), None);
}

#[test]
fn should_refuse_a_divergent_cache_before_emitting_a_remote_row() {
    // Arrange
    let cloud = SimulatedObjectStore::eager();
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    let root = store.read(&deadline).unwrap();
    let mut different = row(2);
    different.key = bytes::Bytes::from_static(b"other");
    let mut log = crate::selection::wal::SegmentWriter::start(Vec::new(), &root, 1, None).unwrap();
    log.append(batch(1, 1), [Ok([different])]).unwrap();
    let (bytes, prefix, _) = log.seal().unwrap();
    let plan = writer.upload_plan().unwrap();
    let staged = plan.stage(&bytes, prefix, None, &deadline).unwrap();
    writer.publish_wal([10; 16], &staged, &deadline).unwrap();
    let before = device.files();

    // Act
    let result = store.replay_with_cache(&device.fs(), &deadline, |_, _| panic!("divergent cache"));

    // Assert
    assert!(result.is_err());
    assert_eq!(before, device.files());
}
