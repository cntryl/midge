use super::*;
use crate::selection::remote::{CachePublication, CacheUpload, Writer};

fn upload(progress: CachePublication) -> CacheUpload {
    let CachePublication::Stage(job) = progress else {
        panic!("premature coverage of private cut");
    };
    job
}

fn start_worker(
    writer: &mut Writer,
    device: &CrashDevice,
    memory: &ResourceBudget,
) -> Box<dyn WalWriter> {
    writer
        .start_cache(Arc::new(device.fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap()
}

#[test]
fn should_report_a_barrier_only_after_selecting_every_predecessor_of_the_exact_cut() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = start_worker(&mut writer, &CrashDevice::new(), &memory);
    append_one(worker.as_ref(), 1);
    let first = writer.seal_cache(&deadline).unwrap();
    append_one(worker.as_ref(), 4);
    let second = writer.seal_cache(&deadline).unwrap();
    let before = store.read(&deadline).unwrap();

    // Act
    // Both jobs start at the same segment. The first one's proof cannot
    // discharge the second barrier, even for that shared segment.
    let old = upload(writer.cache_publication(&first).unwrap())
        .stage(&memory, &deadline)
        .unwrap();
    let mismatched = writer.publish_cache_upload(&second, &old, &deadline);
    let unchanged = store.read(&deadline).unwrap();
    drop(old);
    let head = upload(writer.cache_publication(&second).unwrap())
        .stage(&memory, &deadline)
        .unwrap();
    let tail = upload(
        writer
            .publish_cache_upload(&second, &head, &deadline)
            .unwrap(),
    );
    let partial = writer.wal_tip();
    let duplicate = writer.publish_cache_upload(&second, &head, &deadline);
    drop(head);
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();
    let last = tail.stage(&memory, &deadline).unwrap();
    let finished = writer
        .publish_cache_upload(&second, &last, &deadline)
        .unwrap();
    drop(last);

    // Assert
    assert!(matches!(mismatched, Err(MidgeError::Fenced(_))));
    assert_eq!(before, unchanged);
    assert_eq!(partial, first.tip());
    assert_eq!(rows, [2]);
    assert!(matches!(duplicate, Err(MidgeError::Fenced(_))));
    let CachePublication::Selected(barrier) = finished else {
        panic!("missing coverage of final cache link");
    };
    assert_eq!(barrier.tip, second.tip());
    assert_eq!(barrier.next, second.next());
    assert_eq!(barrier.selected, store.read(&deadline).unwrap());
    assert!(writer.cache_publication(&first).is_err());
    assert_eq!(wal_puts(&cloud), 2);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_preserve_the_newer_private_prefix_when_a_delayed_upload_outlives_renewal() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let device = CrashDevice::new();
    let worker = start_worker(&mut writer, &device, &memory);
    append_one(worker.as_ref(), 1);
    let cut = writer.seal_cache(&deadline).unwrap();
    let job = upload(writer.cache_publication(&cut).unwrap());
    assert_eq!(worker.selected_prefix(), Some(cut.next()));
    cloud.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::Late],
        scope: vec!["db/wal/".into()],
        operations: vec![Operation::Put],
    });

    // Act
    let slow = std::thread::scope(|scope| {
        scope
            .spawn(|| job.stage(&memory, &deadline))
            .join()
            .unwrap()
    });
    clock.advance(Duration::from_secs(20));
    writer.renew(&deadline).unwrap();
    append_one(worker.as_ref(), 4);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    clock.advance(Duration::from_secs(13));
    cloud.set_schedule(Schedule::Eager);
    let landed = cloud.land_late_effects();
    let proof = std::thread::scope(|scope| {
        scope
            .spawn(|| job.stage(&memory, &deadline))
            .join()
            .unwrap()
            .unwrap()
    });
    let retained = memory.used();
    let before = store.read(&deadline).unwrap();
    append_one(worker.as_ref(), 7);
    worker
        .sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    let newer = worker.selected_prefix().unwrap();
    let selected = writer
        .publish_cache_upload(&cut, &proof, &deadline)
        .unwrap();
    drop(proof);
    let mut rows = vec![];
    store
        .replay_with_cache(&device.fs(), &deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(slow, Err(MidgeError::OutcomeUnknown(_))));
    assert_eq!(landed, 1);
    assert_eq!(wal_puts(&cloud), 1);
    assert!(retained > 0);
    assert!(before.wal.is_none());
    let CachePublication::Selected(barrier) = selected else {
        panic!("delayed upload did not cover its cut");
    };
    assert_eq!(barrier.tip.unwrap().last_sequence, 3);
    assert_eq!(barrier.next, cut.next());
    assert_eq!(newer.through, 9);
    assert_eq!(worker.selected_prefix(), Some(newer));
    assert_eq!(rows, [2, 5, 8]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_fence_a_delayed_upload_when_another_epoch_owns_the_cache() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let store = control(&cloud, &clock);
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = start_worker(&mut writer, &CrashDevice::new(), &memory);
    append_one(worker.as_ref(), 1);
    let cut = writer.seal_cache(&deadline).unwrap();
    let job = upload(writer.cache_publication(&cut).unwrap());
    clock.advance(Duration::from_secs(34));
    let mut next = store.acquire([9; 16], &deadline).unwrap();
    next.reserve([10; 16], 32, 8, &deadline).unwrap();
    let fresh = start_worker(&mut next, &CrashDevice::new(), &memory);
    append_one(fresh.as_ref(), 17);
    let current = next.seal_cache(&deadline).unwrap();

    // Act
    let staged = job.stage(&memory, &deadline).unwrap();
    let before = cloud.image();
    let expired = writer.publish_cache_upload(&cut, &staged, &deadline);
    let foreign = next.cache_publication(&cut);
    let wrong = next.publish_cache_upload(&current, &staged, &deadline);
    let after = cloud.image();
    drop(staged);
    let selected = next.drain_cache(&memory, &deadline).unwrap();
    let mut rows = vec![];
    store
        .replay(&deadline, |_, row| {
            rows.push(row.seq);
            Ok(())
        })
        .unwrap();

    // Assert
    assert!(matches!(expired, Err(MidgeError::Fenced(_))));
    assert!(matches!(foreign, Err(MidgeError::Fenced(_))));
    assert!(matches!(wrong, Err(MidgeError::Fenced(_))));
    assert_eq!(before.objects, after.objects);
    assert_eq!(selected.tip, current.tip());
    assert_eq!(rows, [18]);
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_withhold_the_barrier_when_a_staged_object_changes_before_selection() {
    use cntryl_midge_storage::cloud::CloudWriteCapability;

    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = start_worker(&mut writer, &CrashDevice::new(), &memory);
    append_one(worker.as_ref(), 1);
    let cut = writer.seal_cache(&deadline).unwrap();
    let job = upload(writer.cache_publication(&cut).unwrap());
    let proof = job.stage(&memory, &deadline).unwrap();
    let key = cloud
        .keys()
        .into_iter()
        .find(|key| key.starts_with("db/wal/"))
        .unwrap();
    let mut body = cloud.object(&key).unwrap();
    *body.last_mut().unwrap() ^= 1;
    let (send, reply) = std::sync::mpsc::channel();
    cloud.submit_put(&key, body.clone(), vec![], send);
    reply.recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT).unwrap();
    assert_eq!(cloud.object(&key), Some(body));
    let before = cloud.image();

    // Act
    let changed = writer.publish_cache_upload(&cut, &proof, &deadline);
    drop(proof);
    let retry = job.stage(&memory, &deadline);

    // Assert
    assert!(matches!(changed, Err(MidgeError::Corruption(_))));
    assert!(matches!(retry, Err(MidgeError::Corruption(_))));
    assert_eq!(before.objects, cloud.image().objects);
    assert!(store.read(&deadline).unwrap().wal.is_none());
    assert_eq!(memory.used(), 0);
}

#[test]
fn should_retry_the_same_cut_when_upload_admission_runs_out_of_memory() {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = start_worker(&mut writer, &CrashDevice::new(), &memory);
    append_one(worker.as_ref(), 1);
    let cut = writer.seal_cache(&deadline).unwrap();
    let job = upload(writer.cache_publication(&cut).unwrap());
    let before = cloud.image();
    let pressure = memory
        .reserve(memory.limit() - 1, "upload pressure")
        .unwrap();

    // Act
    let refused = job.stage(&memory, &deadline);
    let unchanged = cloud.image();
    drop(pressure);
    let staged = job.stage(&memory, &deadline).unwrap();
    let finished = writer
        .publish_cache_upload(&cut, &staged, &deadline)
        .unwrap();
    drop(staged);

    // Assert
    assert!(matches!(refused, Err(MidgeError::ResourceLimit(_))));
    assert_eq!(before.objects, unchanged.objects);
    assert!(matches!(finished, CachePublication::Selected(_)));
    assert_eq!(writer.wal_tip(), cut.tip());
    assert_eq!(worker.selected_prefix(), Some(cut.next()));
    assert_eq!(wal_puts(&cloud), 1);
    assert_eq!(memory.used(), 0);
}
