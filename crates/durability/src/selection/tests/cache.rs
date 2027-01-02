use super::cloud::{cloud_root, control, control_fault, outage};
use super::wal::{batch, row};
use super::*;
use crate::wal::{
    append_completion::WalAppendPrefix, sequenced::SequencedWalUnit, types::WalOpKind, WalRecord,
    WalWriter,
};
use cntryl_midge_core::common::resource_budget::ResourceBudget;
use cntryl_midge_core::{common::OperationDeadline, simulation::clock::SimulatedClock};
use cntryl_midge_storage::object_store::{Failure, Fate, Schedule, SimulatedObjectStore};

mod ddl;
mod drain;
mod release;
mod reservation;
mod resume;

pub(in crate::selection) fn append_one(writer: &dyn WalWriter, begin: u64) {
    append_family(writer, 0, begin).unwrap();
}

pub(in crate::selection) fn append_family(
    writer: &dyn WalWriter,
    family: u32,
    begin: u64,
) -> MidgeResult<()> {
    let segment = writer.selected_prefix().unwrap().segment_id;
    append_to(writer, segment, family, begin)
}

/// Append to `segment`, which a seal in flight has not selected yet.
pub(super) fn append_to(
    writer: &dyn WalWriter,
    segment: u64,
    family: u32,
    begin: u64,
) -> MidgeResult<()> {
    let prefix = writer.selected_prefix().unwrap();
    let mut txn = batch(begin, 1);
    txn.family = family;
    let mut op = WalRecord::new_cf(
        txn.family,
        WalOpKind::Insert,
        bytes::Bytes::from_static(b"key"),
        Some(bytes::Bytes::new()),
        begin + 1,
    );
    op.txn_id = Some(txn.id);
    let unit = SequencedWalUnit {
        txn_id: txn.id,
        begin_sequence: begin,
        commit_sequence: txn.commit,
        cf_id: txn.family,
        operations: vec![op],
    };
    let timeout = cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
    let pending = writer
        .submit_sequenced_batch(
            WalAppendPrefix {
                barrier_id: begin,
                writer_epoch: prefix.writer_epoch,
                segment_id: segment,
                first_sequence: begin,
                last_sequence: txn.commit,
            },
            vec![unit],
            timeout,
            None,
        )
        .unwrap()
        .map_err(|failure| failure.error)?;
    let mut select = crossbeam::channel::Select::new();
    pending.register_receipt(&mut select);
    select.ready_timeout(timeout).unwrap();
    pending
        .try_complete()
        .unwrap()
        .map_err(|failure| failure.error)?;
    Ok(())
}

#[test]
fn should_extend_the_local_worker_reservation_without_selecting_a_buffered_append() {
    // Arrange
    let device = CrashDevice::new();
    let journal = super::wal::journal(&device);
    let worker = journal
        .into_writer(ResourceBudget::new(1024 * 1024))
        .unwrap();
    let before = worker.selected_prefix().unwrap();
    append_one(worker.as_ref(), 1);
    let timeout = cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;

    // Act
    let extended = worker.reserve_sequences(32, timeout).unwrap().unwrap();
    device.power_loss_with(|d| d.options - 1);
    let root = local::replay(&device.fs(), DATABASE, |_, _| {
        panic!("buffered row selected")
    })
    .unwrap();

    // Assert
    assert_eq!(extended.sequence_limit, 32);
    assert_eq!(extended.through, before.through);
    assert_eq!(extended.end_offset, before.end_offset);
    assert_eq!(root.sequence_limit, 32);
    assert_eq!(root.active.unwrap().end, before.end_offset);
}

#[test]
fn should_refuse_handoff_when_the_private_cache_has_unpublished_durable_rows() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
    cache.sync_group([9; 16]).unwrap();
    drop(cache);
    let remote = store.read(&deadline).unwrap();
    let before = cloud.image();

    // Act
    let result = writer.offer_handoff([10; 16], &remote, &deadline);

    // Assert
    assert!(result.is_err());
    assert_eq!(before.objects, cloud.image().objects);
    let mut recovered = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            recovered.push(row);
            Ok(())
        })
        .unwrap();
    assert_eq!(recovered, [row(2)]);
}

#[test]
fn should_refuse_release_when_the_cache_is_live_or_its_sealed_tip_is_missing_remotely() {
    for closed in [false, true] {
        // Arrange
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let clock = SimulatedClock::new();
        let store = control(&cloud, &clock);
        let deadline = OperationDeadline::unbounded();
        let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
        let device = CrashDevice::new();
        let mut cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
        cache.append(batch(1, 1), [Ok([row(2)])]).unwrap();
        let prefix = cache.rotate([9; 16]).unwrap();
        let mut live = Some(cache);
        if closed {
            drop(live.take());
        } else {
            let plan = writer.upload_plan().unwrap();
            let memory = ResourceBudget::new(1024 * 1024);
            let staged = plan
                .stage_cached(&device.fs(), prefix.segment, &memory, &deadline)
                .unwrap();
            writer.publish_wal([10; 16], &staged, &deadline).unwrap();
        }
        let before = cloud.image();

        // Act
        let result = writer.release(&deadline);

        // Assert
        assert!(result.is_err());
        assert_eq!(before.objects, cloud.image().objects);
        drop(live);
    }
}

#[test]
fn should_transfer_the_published_tip_when_the_private_cache_is_closed() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    let worker = cache.into_writer(memory.clone()).unwrap();
    let timeout = cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
    append_one(worker.as_ref(), 1);
    worker.sync_with_timeout(timeout).unwrap();
    let prefix = worker.selected_prefix().unwrap();
    let plan = writer.upload_plan().unwrap();

    // Act
    let next = worker.rotate_selected(prefix, timeout).unwrap().unwrap();
    drop(worker);
    let staged = plan
        .stage_cached(&device.fs(), prefix.segment_id, &memory, &deadline)
        .unwrap();
    writer.publish_wal([10; 16], &staged, &deadline).unwrap();
    let selected = store.read(&deadline).unwrap();

    writer
        .offer_handoff([11; 16], &selected, &deadline)
        .unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row);
            Ok(())
        })
        .unwrap();

    // Assert
    assert_eq!(next.segment_id, prefix.segment_id + 1);
    assert_eq!(next.through, prefix.through);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, bytes::Bytes::from_static(b"key"));
    assert!(store.pending_handoff([11; 16], &deadline).is_ok());
}

#[test]
fn should_fence_the_cache_worker_when_ownership_changes_before_sync() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let cache = writer.start_cache(Arc::new(device.fs()), [8; 16]).unwrap();
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = cache.into_writer(memory.clone()).unwrap();
    let timeout = cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT;
    append_one(worker.as_ref(), 1);
    worker.sync_with_timeout(timeout).unwrap();
    let selected = worker.selected_prefix().unwrap();
    append_one(worker.as_ref(), 4);
    drop(writer);

    // Act
    let failed = worker.sync_with_timeout(timeout);
    let after = worker.selected_prefix().unwrap();
    drop(worker);
    device.power_loss_with(|d| d.options - 1);
    let mut rows = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, record| {
            rows.push(record.key);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(failed, Err(MidgeError::Fenced(_))));
    assert_eq!(selected, after);
    assert_eq!(selected.through, 3);
    assert_eq!(rows, [bytes::Bytes::from_static(b"key")]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_keep_the_original_selection_when_the_worker_loses_the_fsync_reply() {
    // Arrange
    let device = CrashDevice::new();
    let journal = super::wal::journal(&device);
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = journal.into_writer(memory.clone()).unwrap();
    let before = worker.selected_prefix().unwrap();
    append_one(worker.as_ref(), 1);
    let fault = device.inject(Fault {
        op: FaultOp::Sync,
        path: local::segment_path(1).0,
        nth: 1,
        effect: FaultEffect::After,
        error: FaultError::Io,
    });

    // Act
    let failed = worker.sync_with_timeout(cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT);
    let after = worker.selected_prefix().unwrap();
    drop(worker);
    device.power_loss_with(|d| d.options - 1);
    let root = local::replay(&device.fs(), DATABASE, |_, _| panic!("unselected row")).unwrap();

    // Assert
    assert!(device.fired(fault));
    assert!(failed.is_err());
    assert_eq!(after, before);
    assert_eq!(root.active.unwrap().end, before.end_offset);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_recover_only_the_unpublished_cache_suffix_when_a_remote_reply_is_lost() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
    let recovered = restarted
        .recover_memtables(Some(&device.fs()), &deadline, &memory)
        .unwrap();
    let shared = restarted
        .recover_memtables(None, &deadline, &memory)
        .unwrap();
    assert_eq!(recovered.through, 6);
    assert_eq!(shared.through, 3);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 5));
    assert!(!shared.memtables[&0].contains_key_sequence(b"key", 5));
    assert!(!recovered.memtables[&0].contains_key_sequence(b"key", 8));
    drop((recovered, shared));
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_reject_an_active_or_unbudgeted_cache_upload_before_remote_publication() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
