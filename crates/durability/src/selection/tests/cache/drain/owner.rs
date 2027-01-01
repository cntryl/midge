use super::*;
use crate::selection::remote::{BackupCapture, CacheOwner, CloudCheckpoint, ControlStore};
use cntryl_midge_core::common::DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT;

struct DrainedOwner {
    owner: CacheOwner,
    worker: Box<dyn WalWriter>,
    checkpoint: CloudCheckpoint,
}

fn drained_owner(store: &ControlStore, deadline: OperationDeadline) -> MidgeResult<DrainedOwner> {
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?;
    let installed = writer.read_selection()?;
    let worker = cache.into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    let sealed = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    let published = sealed.publication.recv_timeout(TIMEOUT).unwrap()?;
    assert_eq!(published.next, sealed.next);
    let checkpoint = CloudCheckpoint {
        installed,
        prefix: sealed.next,
        cloud_through: published.tip.unwrap().last_sequence,
        applied: 3,
        deadline,
    };
    Ok(DrainedOwner {
        owner,
        worker,
        checkpoint,
    })
}

#[cfg(feature = "failpoints")]
#[test]
fn should_reclaim_replaced_cloud_metadata_when_control_publications_stay_queued() -> MidgeResult<()>
{
    use std::time::Instant;

    const HOLD: &str = "midge::selection::after_control_put";

    // Arrange: replace a manifest owned by this writer, then keep its old
    // cut pinned until the first real control update is in flight.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    writer.create_family("before", [10; 16], &deadline)?;
    let pinned = writer.read_selection()?;
    let retired = format!(
        "db/{}",
        crate::selection::catalog::metadata_path(&pinned.root().manifest)?.0
    );
    writer.create_family("after", [11; 16], &deadline)?;
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?;
    let worker = cache.into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    let (entered, publishing) = crossbeam::channel::bounded(1);
    fail::cfg_callback(HOLD, move || {
        let (release, released) = crossbeam::channel::bounded(1);
        if entered.send(release).is_ok() {
            let _ = released.recv_timeout(TIMEOUT);
        }
    })
    .unwrap();

    // Act: every transition has another real reservation waiting in the
    // mailbox. Keep the first publication held past the retirement interval.
    let first = owner.reserve(32, 4)?;
    let finish_first = publishing.recv_timeout(TIMEOUT).unwrap();
    let second = owner.reserve(64, 4)?;
    assert!(cloud.keys().contains(&retired));
    drop(pinned);
    std::thread::sleep(Duration::from_millis(120));
    finish_first.send(()).unwrap();
    let first = first.recv_timeout(TIMEOUT).unwrap()?;
    let finish_second = publishing.recv_timeout(TIMEOUT).unwrap();
    let third = owner.reserve(96, 4)?;
    let until = Instant::now() + Duration::from_secs(2);
    while cloud.keys().contains(&retired) && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(5));
    }
    let reclaimed_under_load = !cloud.keys().contains(&retired);
    assert!(third.is_empty());
    finish_second.send(()).unwrap();
    let second = second.recv_timeout(TIMEOUT).unwrap()?;
    publishing.recv_timeout(TIMEOUT).unwrap().send(()).unwrap();
    let third = third.recv_timeout(TIMEOUT).unwrap()?;
    fail::remove(HOLD);
    let selected = store.read(&deadline)?;
    drop(worker);
    owner.release(&deadline)?;

    // Assert: retirement progressed before the queue drained, and all
    // reservations and their currently selected metadata remain usable.
    assert!(
        reclaimed_under_load,
        "the retired manifest waited for an empty mailbox"
    );
    assert_eq!(
        [
            first.sequence_limit,
            second.sequence_limit,
            third.sequence_limit
        ],
        [32, 64, 96]
    );
    assert_eq!(selected.sequence_limit, third.sequence_limit);
    Ok(())
}

#[test]
fn should_fence_snapshot_admission_when_the_control_owner_stops_before_the_wal_worker(
) -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let cache = writer.start_cache(fs.clone(), [8; 16])?;
    let worker = cache.into_writer(memory.clone())?;
    let epoch = worker.selected_prefix().unwrap().writer_epoch;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    let lease = owner.read_lease(&fs, epoch)?;
    lease.check()?;

    // Act
    let stale = owner.read_lease(&fs, epoch + 1);
    let foreign: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let wrong_cache = owner.read_lease(&foreign, epoch);
    drop(owner);

    // Assert
    assert!(matches!(stale, Err(MidgeError::Fenced(_))));
    assert!(matches!(wrong_cache, Err(MidgeError::Fenced(_))));
    assert!(matches!(lease.check(), Err(MidgeError::Fenced(_))));
    drop(worker);
    Ok(())
}

#[test]
fn should_offer_the_live_backup_cut_after_closing_the_private_wal() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let DrainedOwner {
        owner,
        worker,
        checkpoint,
    } = drained_owner(&store, deadline)?;
    let memory = ResourceBudget::new(1024 * 1024);
    let backup = owner
        .capture_backup(BackupCapture {
            checkpoint: CloudCheckpoint {
                installed: checkpoint.installed.clone(),
                ..checkpoint
            },
            memory: memory.clone(),
        })?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    drop(worker);
    cloud.set_schedule(control_fault(Fate::FailAfter(Failure::Timeout)));

    // Act
    let offered = owner.offer_handoff([9; 16], checkpoint)?;
    cloud.set_schedule(Schedule::Eager);
    let replacement = control(&cloud, &clock);
    let pending = replacement.pending_handoff([9; 16], &deadline)?;
    assert_eq!(pending.selected(), &offered);
    let (writer, cache, recovered) =
        pending.accept_fresh_cache(Arc::new(CrashDevice::new().fs()), &memory, &deadline)?;

    // Assert
    assert_eq!(backup.root(), &offered);
    assert_eq!(backup.through(), 3);
    assert_eq!(recovered.root.predecessor, offered.identity()?);
    assert_eq!(recovered.through, 3);
    assert!(recovered.memtables[&0].contains_key_sequence(b"key", 2));
    assert_eq!(wal_puts(&cloud), 1);
    drop((backup, cache, writer, recovered));
    assert_eq!(memory.used(), 0);
    Ok(())
}

#[test]
fn should_refuse_a_predecessor_backup_when_the_new_owner_has_deleted_its_inherited_wal(
) -> MidgeResult<()> {
    use crate::selection::remote::CloudFlush;
    use cntryl_midge_core::codec::CompressionPolicy;

    // Arrange: a predecessor cut may outlive both its cache and writer.
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let DrainedOwner {
        owner,
        worker,
        checkpoint,
    } = drained_owner(&store, deadline)?;
    let cut = owner
        .capture_backup(BackupCapture {
            checkpoint,
            memory: memory.clone(),
        })?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    drop(worker);
    owner.release(&deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let (writer, cache, recovered) =
        store.start_fresh_cache(fs.clone(), [9; 16], &memory, &deadline)?;
    let installed = writer.read_selection()?;
    let worker = cache.into_writer(memory.clone())?;
    let successor = writer.into_cache_owner(memory.clone(), TIMEOUT)?;

    // Act: the successor has no way to observe the predecessor's live pins.
    successor.flush_handle().publish(
        CloudFlush {
            installed,
            fs,
            family: 0,
            through: recovered.through,
            memtable: recovered.memtables[&0].clone(),
            page_bytes: 4096,
            compression: CompressionPolicy::None,
        },
        &memory,
        &deadline,
    )?;
    successor.reclaim_before_close(&deadline);
    drop(worker);
    successor.release(&deadline)?;
    let selected = store.read(&deadline)?;
    assert!(selected.wal.is_none());
    assert_eq!(selected.anchor_sequence, cut.through());

    // Assert: the old cut fails closed and publishes no backup.
    assert!(!cloud.keys().iter().any(|key| key.starts_with("db/wal/0")));
    let archive_objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let archive = control(&archive_objects, &clock);
    let target = control(&SimulatedObjectStore::versioned(Schedule::Eager), &clock);
    assert!(cut.copy_to(&archive, [10; 16], &deadline).is_err());
    assert!(archive
        .restore(&target, [11; 16], &memory, &deadline)
        .is_err());
    Ok(())
}

#[test]
fn should_refuse_a_handoff_when_the_captured_positions_disagree() -> MidgeResult<()> {
    let mismatches: [fn(&mut CloudCheckpoint); 4] = [
        |cut| cut.applied += 1,
        |cut| cut.applied -= 1,
        |cut| cut.cloud_through -= 1,
        |cut| cut.prefix.end_offset += 1,
    ];
    for mismatch in mismatches {
        // Arrange
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let store = control(&cloud, &SimulatedClock::new());
        let deadline = OperationDeadline::from_budget(TIMEOUT);
        let DrainedOwner {
            owner,
            worker,
            mut checkpoint,
        } = drained_owner(&store, deadline)?;
        drop(worker);
        mismatch(&mut checkpoint);
        let before = cloud.image();

        // Act
        let refused = owner.offer_handoff([9; 16], checkpoint);

        // Assert
        assert!(matches!(refused, Err(MidgeError::Fenced(_))));
        assert_eq!(cloud.image().objects, before.objects);
        assert!(store.pending_handoff([9; 16], &deadline).is_err());
    }
    Ok(())
}

#[test]
fn should_reject_an_earlier_catalog_after_an_ordered_family_edit_before_handoff() -> MidgeResult<()>
{
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let DrainedOwner {
        owner,
        worker,
        checkpoint,
    } = drained_owner(&store, deadline)?;
    let edited = owner
        .edit_family(remote::FamilyEdit {
            installed: checkpoint.installed.clone(),
            prefix: checkpoint.prefix,
            cloud_through: checkpoint.cloud_through,
            publication: [10; 16],
            change: remote::FamilyChange::Create("orders".into()),
            deadline,
        })?
        .recv_timeout(TIMEOUT)
        .unwrap()?;
    drop(worker);
    let before = cloud.image();

    // Act
    let refused = owner.offer_handoff([9; 16], checkpoint);

    // Assert
    assert_eq!(edited.catalog().family_id("orders"), Some(1));
    assert!(matches!(refused, Err(MidgeError::Fenced(_))));
    assert_eq!(cloud.image().objects, before.objects);
    Ok(())
}

#[test]
fn should_refuse_a_handoff_when_the_private_worker_is_open_or_undrained() -> MidgeResult<()> {
    for unselected in [false, true] {
        // Arrange
        let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
        let store = control(&cloud, &SimulatedClock::new());
        let deadline = OperationDeadline::from_budget(TIMEOUT);
        let DrainedOwner {
            owner,
            worker,
            checkpoint,
        } = drained_owner(&store, deadline)?;
        if unselected {
            append_one(worker.as_ref(), 4);
            worker.sync_with_timeout(TIMEOUT)?;
            drop(worker);
        }
        let before = cloud.image();

        // Act
        let refused = owner.offer_handoff([9; 16], checkpoint);

        // Assert
        assert!(matches!(refused, Err(MidgeError::Busy(_))));
        assert_eq!(cloud.image().objects, before.objects);
    }
    Ok(())
}

#[test]
fn should_never_release_a_cloud_writer_when_the_handoff_reply_is_unresolved() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let DrainedOwner {
        owner,
        worker,
        mut checkpoint,
    } = drained_owner(&store, deadline)?;
    drop(worker);
    let drained = store.read(&deadline)?;
    let before = cloud.image();
    checkpoint.deadline = outage();
    cloud.set_schedule(control_fault(Fate::Late));

    // Act
    let unresolved = owner.offer_handoff([9; 16], checkpoint);
    cloud.set_schedule(Schedule::Eager);
    let competing = store.acquire([10; 16], &deadline);
    let after = cloud.image();
    let landed = cloud.land_late_effects();

    // Assert
    assert!(matches!(unresolved, Err(MidgeError::OutcomeUnknown(_))));
    assert!(matches!(competing, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(after.objects, before.objects);
    assert!(landed > 1);
    assert_eq!(
        store.pending_handoff([9; 16], &deadline)?.selected(),
        &drained
    );
    Ok(())
}

#[test]
fn should_retry_every_unpublished_segment_when_the_upload_pool_recovers() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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
    let first = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    while !owner.retrying_upload() && !deadline.is_expired() {
        std::thread::yield_now();
    }
    let retrying = owner.retrying_upload();
    let unpublished = first.publication.try_recv();
    let after_refusal = store.read(&deadline)?;
    append_one(worker.as_ref(), 4);
    drop(held);
    let recovered_first = first.publication.recv_timeout(TIMEOUT).unwrap()?;
    let second = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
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
    assert!(retrying, "the refused cut must stay with its owner");
    assert!(unpublished.is_err(), "a refused cut must not be published");
    assert_eq!(recovered_first.next, first.next);
    assert_eq!(recovered_first.tip.unwrap().last_sequence, 3);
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
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let memory = ResourceBudget::new(1024 * 1024);
    let cache = writer.start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?;
    let worker = cache.into_writer(memory.clone())?;
    let owner = writer.into_cache_owner(memory, TIMEOUT)?;
    append_one(worker.as_ref(), 1);

    // Act
    let cut = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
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
    let idle = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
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
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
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

#[cfg(feature = "failpoints")]
#[test]
fn should_take_over_without_reading_inherited_metadata_after_its_claim() -> MidgeResult<()> {
    use cntryl_midge_storage::object_store::Operation;
    use std::sync::atomic::{AtomicBool, Ordering};

    // Arrange: from the claim on, every read of what the successor inherits
    // fails, as a hung provider request eventually would.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let DrainedOwner { owner, worker, .. } = drained_owner(&store, deadline)?;
    drop(worker);
    owner.release(&deadline)?;
    // Schedules name these objects by kind, not by their random identities.
    let scope = ["db/MANIFEST-", "db/INTENTS-", "db/HISTORY-", "db/roots/"];
    assert!(scope
        .iter()
        .all(|kind| cloud.keys().iter().any(|key| key.starts_with(kind))));
    let provider = cloud.clone();
    let first = AtomicBool::new(true);
    fail::cfg_callback("midge::selection::after_control_put", move || {
        if first.swap(false, Ordering::AcqRel) {
            provider.set_schedule(Schedule::Seeded {
                seed: 0,
                fates: vec![Fate::FailBefore(Failure::Timeout)],
                scope: scope.map(String::from).to_vec(),
                operations: vec![Operation::Head, Operation::Get, Operation::RangeRead],
            });
        }
    })
    .unwrap();

    // Act
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let successor = store.start_fresh_cache(
        Arc::new(CrashDevice::new().fs()),
        [9; 16],
        &memory,
        &deadline,
    );
    fail::remove("midge::selection::after_control_put");

    // Assert: optional bookkeeping never had a request to lose.
    successor?;
    let failed: Vec<_> = cloud
        .trace()
        .into_iter()
        .filter(|(_, fate)| *fate != Fate::Normal)
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
    Ok(())
}
