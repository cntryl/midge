//! One temporary provider failure must not disable a healthy writer. Every
//! control change names a unique attempt and an exact predecessor version, so
//! the identical request can be repeated until its outcome is known.
use super::*;
use crate::selection::remote::{CacheOwner, CloudFlush, ControlStore};
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_storage::object_store::RequestId;

const FATES: [Fate; 4] = [
    Fate::FailBefore(Failure::Server),
    Fate::FailBefore(Failure::Timeout),
    Fate::FailAfter(Failure::Timeout),
    Fate::Late,
];

fn unanswered_attempts(first: &RequestId, count: u64) -> Schedule {
    let failed = (0..count)
        .map(|offset| {
            (
                RequestId {
                    occurrence: first.occurrence + offset,
                    ..first.clone()
                },
                Fate::FailBefore(Failure::Server),
            )
        })
        .collect();
    Schedule::Scripted(failed)
}

struct Fixture {
    cloud: SimulatedObjectStore,
    store: ControlStore,
    writer: crate::selection::remote::Writer,
}

fn fixture() -> Fixture {
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let writer = store
        .initialize([7; 16], cloud_root(), &OperationDeadline::unbounded())
        .unwrap();
    Fixture {
        cloud,
        store,
        writer,
    }
}

fn renewal_requests() -> Vec<RequestId> {
    let mut control = fixture();
    let before = control.cloud.trace().len();
    control
        .writer
        .renew(&OperationDeadline::unbounded())
        .unwrap();
    let trace = control.cloud.trace();
    trace[before..].iter().map(|(id, _)| id.clone()).collect()
}

#[test]
fn should_keep_the_lease_when_one_renewal_request_fails_temporarily() -> MidgeResult<()> {
    let requests = renewal_requests();
    assert!(requests.len() >= 4, "control: {requests:?}");
    for request in requests {
        for fate in FATES {
            // Arrange
            let mut fixture = fixture();
            let deadline = OperationDeadline::from_budget(Duration::from_secs(5));
            fixture
                .cloud
                .set_schedule(Schedule::Scripted([(request.clone(), fate)].into()));

            // Act
            let renewed = fixture.writer.renew(&deadline);

            // Assert: a delayed copy of the request cannot undo the renewal.
            assert!(renewed.is_ok(), "{request:?} {fate:?}: {renewed:?}");
            assert!(fixture.cloud.land_late_effects() <= 1);
            fixture.writer.renew(&deadline)?;
            let selected = fixture.store.read(&deadline)?;
            assert_eq!(selected.epoch, 1);
            fixture.writer.release(&deadline)?;
        }
    }
    Ok(())
}

fn sealed_publication(schedule: Option<(RequestId, Fate)>) -> (Publication, Vec<RequestId>) {
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline).unwrap();
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])
        .unwrap()
        .into_writer(memory.clone())
        .unwrap();
    let owner = writer
        .into_cache_owner(memory, DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap();
    append_one(worker.as_ref(), 1);
    let before = cloud.trace().len();
    if let Some(fault) = schedule {
        cloud.set_schedule(Schedule::Scripted([fault].into()));
    }
    let published = owner
        .seal(None)
        .and_then(|seal| seal.recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT).unwrap())
        .and_then(|seal| {
            seal.publication
                .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
                .unwrap()
        })
        .map(drop);
    let requests = cloud.trace()[before..]
        .iter()
        .map(|(id, _)| id.clone())
        .collect();
    let fixture = Publication {
        cloud,
        store,
        owner,
        worker,
        published,
    };
    (fixture, requests)
}

struct Publication {
    cloud: SimulatedObjectStore,
    store: ControlStore,
    owner: CacheOwner,
    worker: Box<dyn WalWriter>,
    published: MidgeResult<()>,
}

#[test]
fn should_publish_the_sealed_wal_when_one_upload_request_fails_temporarily() -> MidgeResult<()> {
    // Arrange: a run without a fault lists the requests to fail.
    let (_, requests) = sealed_publication(None);
    assert!(requests.len() >= 10, "control: {requests:?}");
    for request in requests {
        for fate in FATES {
            // Act
            let (fixture, _) = sealed_publication(Some((request.clone(), fate)));
            let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
            assert!(fixture.cloud.land_late_effects() <= 1);
            append_one(fixture.worker.as_ref(), 4);
            let next = fixture
                .owner
                .seal(None)?
                .recv_timeout(Duration::from_secs(5));

            // Assert
            assert!(
                fixture.published.is_ok(),
                "{request:?} {fate:?}: {:?}",
                fixture.published
            );
            next.unwrap()?
                .publication
                .recv_timeout(Duration::from_secs(5))
                .unwrap()?;
            let mut rows = vec![];
            fixture.store.replay(&deadline, |_, row| {
                rows.push(row.seq);
                Ok(())
            })?;
            assert_eq!(rows, [2, 5], "{request:?} {fate:?}");
        }
    }
    Ok(())
}

struct Flushed {
    cloud: SimulatedObjectStore,
    store: ControlStore,
    owner: CacheOwner,
    worker: Box<dyn WalWriter>,
    result: MidgeResult<()>,
}

struct Ready {
    cloud: SimulatedObjectStore,
    store: ControlStore,
    owner: CacheOwner,
    worker: Box<dyn WalWriter>,
    memory: ResourceBudget,
    task: CloudFlush,
}

/// Publish one WAL segment, and prepare the flush that covers it.
fn ready_to_flush() -> MidgeResult<Ready> {
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    publish(&owner)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: frozen.through,
        memtable: frozen.memtables[&0].clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    Ok(Ready {
        cloud,
        store,
        owner,
        worker,
        memory,
        task,
    })
}

/// Run the flush with at most one failed request.
fn flushed(fault: Option<(RequestId, Fate)>) -> MidgeResult<(Flushed, Vec<RequestId>)> {
    let ready = ready_to_flush()?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let before = ready.cloud.trace().len();
    if let Some(fault) = fault {
        ready.cloud.set_schedule(Schedule::Scripted([fault].into()));
    }
    let result = ready
        .owner
        .flush_handle()
        .publish(ready.task, &ready.memory, &deadline)
        .map(drop);
    let requests = ready.cloud.trace()[before..]
        .iter()
        .map(|(id, _)| id.clone())
        .collect();
    let flushed = Flushed {
        cloud: ready.cloud,
        store: ready.store,
        owner: ready.owner,
        worker: ready.worker,
        result,
    };
    Ok((flushed, requests))
}

#[test]
fn should_publish_a_staged_flush_when_the_control_queue_is_full() -> MidgeResult<()> {
    // Arrange: one reservation is slow and another fills the queue.
    let ready = ready_to_flush()?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    ready
        .cloud
        .delay_requests("db/midge_primary_lease.json", Duration::from_millis(500));
    let mut reservations = vec![ready.owner.reserve(64, 16)?];
    std::thread::sleep(Duration::from_millis(100));
    reservations.push(ready.owner.reserve(128, 16)?);
    let full = ready.owner.reserve(256, 16);

    // Act
    let result = ready
        .owner
        .flush_handle()
        .publish(ready.task, &ready.memory, &deadline);

    // Assert
    assert!(matches!(full, Err(MidgeError::Busy(_))), "control");
    assert!(result.is_ok(), "{:?}", result.err());
    for reservation in reservations {
        reservation.recv_timeout(Duration::from_secs(10)).unwrap()?;
    }
    Ok(())
}

fn publish(owner: &CacheOwner) -> MidgeResult<()> {
    let limit = Duration::from_secs(10);
    let sealed = owner.seal(None)?.recv_timeout(limit).unwrap()?;
    sealed.publication.recv_timeout(limit).unwrap().map(drop)
}

#[test]
fn should_publish_a_cloud_flush_once_when_its_output_is_staged() -> MidgeResult<()> {
    // Arrange
    let ready = ready_to_flush()?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let before = ready.cloud.trace().len();

    // Act
    let (selected, _) = ready
        .owner
        .flush_handle()
        .publish(ready.task, &ready.memory, &deadline)?;

    // Assert: one ROOT, selected by one control change.
    let trace = ready.cloud.trace();
    let puts = |name: &str| {
        trace[before..]
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::Put && request.key.contains(name)
            })
            .count()
    };
    let control = cntryl_midge_core::CloudObjectLayout::LEASE_OBJECT_KEY;
    assert_eq!((puts("roots/"), puts(control)), (1, 1), "{trace:?}");
    assert!(!selected.has_pending_intents());
    assert_eq!(selected.catalog().tables().count(), 1);
    Ok(())
}

#[test]
fn should_accept_the_same_flush_later_when_every_attempt_to_select_it_is_refused() -> MidgeResult<()>
{
    // Arrange
    let ready = ready_to_flush()?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let task = ready.task;
    let retry = CloudFlush {
        installed: task.installed.clone(),
        fs: task.fs.clone(),
        memtable: task.memtable.clone(),
        compression: task.compression.clone(),
        ..task
    };
    ready.cloud.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["db/roots/".into()],
        operations: vec![Operation::Put],
    });

    // Act
    let flushes = ready.owner.flush_handle();
    let refused = flushes.publish(task, &ready.memory, &deadline);
    let attempts = ready
        .cloud
        .trace()
        .iter()
        .filter(|(_, fate)| *fate == Fate::FailBefore(Failure::Server))
        .count();
    ready.cloud.set_schedule(Schedule::Eager);
    append_one(ready.worker.as_ref(), 4);
    publish(&ready.owner)?;
    let (selected, _) = flushes.publish(retry, &ready.memory, &deadline)?;

    // Assert: nothing was selected, so neither the writer nor its private WAL
    // was fenced, and the family could be flushed again.
    let refused = refused.map(drop);
    assert!(matches!(refused, Err(MidgeError::Io(_))), "{refused:?}");
    assert_eq!(attempts, 4, "one attempt and three retries");
    assert_eq!(selected.catalog().tables().count(), 1);
    assert_eq!(selected.catalog().family_frontier(0)?, 3);
    Ok(())
}

#[test]
fn should_keep_the_writer_when_one_flush_request_fails_temporarily() -> MidgeResult<()> {
    // Arrange: a run without a fault lists the requests to fail.
    let (control, requests) = flushed(None)?;
    control.result?;
    assert!(requests.len() >= 20, "control: {requests:?}");
    for request in requests {
        for fate in FATES {
            // Act
            let (flushed, _) = flushed(Some((request.clone(), fate)))?;
            assert!(flushed.cloud.land_late_effects() <= 1);
            append_one(flushed.worker.as_ref(), 4);
            let next = publish(&flushed.owner);

            // Assert: a refused flush can be retried, so it must not fence.
            assert!(
                next.is_ok(),
                "{request:?} {fate:?}: {next:?} after {:?}",
                flushed.result
            );
            assert!(
                !matches!(flushed.result, Err(MidgeError::OutcomeUnknown(_))),
                "{request:?} {fate:?}: {:?}",
                flushed.result
            );
            let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
            let recovered =
                flushed
                    .store
                    .recover_memtables(None, &deadline, &ResourceBudget::new(1 << 23))?;
            assert_eq!(recovered.through, 6, "{request:?} {fate:?}");
        }
    }
    Ok(())
}

#[test]
fn should_stop_retrying_an_unanswered_namespace_when_open_has_no_deadline() {
    // Arrange
    let first = fixture().cloud.trace()[0].0.clone();
    let cloud = SimulatedObjectStore::versioned(unanswered_attempts(&first, 16));
    let storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
        Arc::new(cloud.process()),
        "db".into(),
        Duration::from_millis(200),
    ));
    let store = ControlStore::new(
        storage,
        cloud_root().database,
        Arc::new(SimulatedClock::new()),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )
    .unwrap();

    // Act
    let created = store.initialize([7; 16], cloud_root(), &OperationDeadline::unbounded());

    // Assert
    assert!(
        created.is_err(),
        "the unanswered namespace must exhaust its retries"
    );
    assert!(cloud.image().objects.is_empty());
}

#[test]
fn should_finish_cloud_creation_when_the_initial_control_has_a_brief_outage() -> MidgeResult<()> {
    // Arrange
    let first = fixture()
        .cloud
        .trace()
        .into_iter()
        .map(|(id, _)| id)
        .find(|id| {
            id.operation == Operation::Put
                && id
                    .key
                    .ends_with(cntryl_midge_core::CloudObjectLayout::LEASE_OBJECT_KEY)
        })
        .expect("initial CONTROL write");
    let cloud = SimulatedObjectStore::versioned(unanswered_attempts(&first, 4));
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::unbounded();

    // Act
    let writer = store.initialize([7; 16], cloud_root(), &deadline);
    let opened = store.read(&deadline);

    // Assert
    let writer = writer.expect("the creator must finish its own recoverable publication");
    assert_eq!(&opened?, writer.read_selection()?.root());
    writer.release(&deadline)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retry_wal_upload_pressure_after_provider_errors() -> MidgeResult<()> {
    use std::sync::{
        atomic::{AtomicU32, Ordering},
        Mutex,
    };
    const TIMEOUT: Duration = Duration::from_secs(10);

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let (_, requests) = sealed_publication(None);
    let first = requests
        .into_iter()
        .find(|id| id.operation == Operation::Put && id.key.contains("/wal/"))
        .expect("sealed WAL upload request");
    let cloud = SimulatedObjectStore::versioned(unanswered_attempts(&first, 3));
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
        .into_writer(ResourceBudget::new(1024 * 1024))?;
    let uploads = ResourceBudget::new(1024 * 1024);
    let owner = writer.into_cache_owner(uploads.clone(), TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    let attempts = Arc::new(AtomicU32::new(0));
    let calls = attempts.clone();
    let held = Mutex::new(None);
    fail::cfg_callback("midge::cloud::before_wal_upload", move || {
        match calls.fetch_add(1, Ordering::AcqRel) {
            3 => {
                *held.lock().unwrap() =
                    Some(uploads.reserve(uploads.limit(), "upload pressure").unwrap());
            }
            4 => drop(held.lock().unwrap().take()),
            _ => {}
        }
    })
    .unwrap();

    // Act
    let seal = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    let publication = seal.publication.recv_timeout(TIMEOUT).unwrap();
    fail::remove("midge::cloud::before_wal_upload");

    // Assert
    assert_eq!(
        cloud
            .trace()
            .iter()
            .filter(|(_, fate)| *fate == Fate::FailBefore(Failure::Server))
            .count(),
        3
    );
    let committed = publication.expect("the original cut must survive the temporary pressure");
    assert_eq!(committed.next, seal.next);
    assert_eq!(committed.tip.unwrap().last_sequence, 3);
    assert_eq!(attempts.load(Ordering::Acquire), 5);
    append_one(worker.as_ref(), 4);
    let next = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    let next = next.publication.recv_timeout(TIMEOUT).unwrap()?;
    assert_eq!(next.tip.unwrap().last_sequence, 6);
    drop(worker);
    owner.release(&deadline)?;
    let mut rows = Vec::new();
    store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;
    assert_eq!(rows, [2, 5]);
    Ok(())
}

/// Other work can hold the shared memory for longer than any number of tries.
/// The writer must not give up a cut that it can still publish (#1601).
#[cfg(feature = "failpoints")]
#[test]
fn should_publish_the_cut_when_upload_memory_stays_busy_for_many_attempts() -> MidgeResult<()> {
    use std::sync::{
        atomic::{AtomicU32, Ordering},
        Mutex,
    };
    const TIMEOUT: Duration = Duration::from_mins(1);
    const BUSY_ATTEMPTS: u32 = 5;

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
        .into_writer(ResourceBudget::new(1024 * 1024))?;
    let uploads = ResourceBudget::new(1024 * 1024);
    let owner = writer.into_cache_owner(uploads.clone(), TIMEOUT)?;
    append_one(worker.as_ref(), 1);
    let held = Mutex::new(Some(uploads.reserve(uploads.limit(), "other work")?));
    let attempts = Arc::new(AtomicU32::new(0));
    let calls = attempts.clone();
    fail::cfg_callback("midge::cloud::before_wal_upload", move || {
        if calls.fetch_add(1, Ordering::AcqRel) == BUSY_ATTEMPTS {
            drop(held.lock().unwrap().take());
        }
    })
    .unwrap();

    // Act
    let seal = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    let publication = seal.publication.recv_timeout(TIMEOUT).unwrap();
    fail::remove("midge::cloud::before_wal_upload");

    // Assert
    let committed = publication.expect("a passing shortage must not end the publication");
    assert_eq!(committed.next, seal.next);
    assert_eq!(attempts.load(Ordering::Acquire), BUSY_ATTEMPTS + 1);
    drop(worker);
    owner.release(&deadline)
}

#[test]
fn should_create_the_database_when_one_creation_request_fails_temporarily() -> MidgeResult<()> {
    let requests: Vec<_> = {
        let trace = fixture().cloud.trace();
        trace.iter().map(|(id, _)| id.clone()).collect()
    };
    assert!(requests.len() >= 10, "control: {requests:?}");
    for request in requests {
        for fate in FATES {
            // Arrange
            let cloud = SimulatedObjectStore::versioned(Schedule::Scripted(
                [(request.clone(), fate)].into(),
            ));
            let store = control(&cloud, &SimulatedClock::new());
            let deadline = OperationDeadline::from_budget(Duration::from_secs(5));

            // Act
            let created = store.initialize([7; 16], cloud_root(), &deadline);

            // Assert: later opens refuse a half-created database, so the
            // creator has to finish its own attempt.
            let mut writer = created.map_err(|error| {
                MidgeError::Internal(format!("{request:?} {fate:?}: {error:?}"))
            })?;
            assert!(cloud.land_late_effects() <= 1);
            writer.renew(&deadline)?;
            writer.release(&deadline)?;
        }
    }
    Ok(())
}

/// Segments sealed behind a slow upload stay publishable in order, and the
/// open segment keeps taking writes (#1601).
#[cfg(feature = "failpoints")]
#[test]
fn should_publish_every_segment_in_order_when_the_log_sealed_twice_behind_an_upload(
) -> MidgeResult<()> {
    use std::sync::{mpsc, Mutex};
    const TIMEOUT: Duration = Duration::from_mins(1);

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(Arc::new(CrashDevice::new().fs()), [8; 16])?
        .into_writer(ResourceBudget::new(1024 * 1024))?;
    let owner = writer.into_cache_owner(ResourceBudget::new(4 * 1024 * 1024), TIMEOUT)?;
    let (reached, upload) = mpsc::sync_channel(8);
    let (release, gate) = mpsc::sync_channel::<()>(1);
    let gate = Mutex::new(Some(gate));
    fail::cfg_callback("midge::cloud::before_wal_upload", move || {
        let _ = reached.try_send(());
        if let Some(gate) = gate.lock().unwrap().take() {
            let _ = gate.recv_timeout(TIMEOUT);
        }
    })
    .unwrap();
    let sealed = |owner: &CacheOwner| {
        let receipt = owner.seal_private(TIMEOUT)?;
        let mut select = crossbeam::channel::Select::new();
        receipt.register(&mut select);
        select.ready_timeout(TIMEOUT).expect("a private seal");
        receipt.try_recv().expect("its receipt")
    };
    append_one(worker.as_ref(), 1);
    let first = owner.seal(None)?.recv_timeout(TIMEOUT).unwrap()?;
    upload.recv_timeout(TIMEOUT).expect("the upload starts");

    // Act
    append_one(worker.as_ref(), 4);
    let middle = sealed(&owner)?;
    append_one(worker.as_ref(), 7);
    let last = sealed(&owner)?;
    append_one(worker.as_ref(), 10);
    let waited = first.publication.try_recv().is_err();
    release.send(()).unwrap();
    let before = first.publication.recv_timeout(TIMEOUT).unwrap()?;
    let after = owner.publish(last.clone(), Vec::new())?;
    let after = after.recv_timeout(TIMEOUT).unwrap()?;
    fail::remove("midge::cloud::before_wal_upload");

    // Assert
    assert!(waited, "the first upload was still pending");
    let tip = |barrier: &crate::selection::remote::CacheBarrier| {
        barrier.tip.map(|link| (link.segment, link.last_sequence))
    };
    let first_segment = tip(&before).unwrap().0;
    assert_eq!(tip(&before), Some((first_segment, 3)));
    assert_eq!(middle.next().segment_id, first_segment + 2);
    assert_eq!(tip(&after), Some((first_segment + 2, 9)));
    assert_eq!(after.next, last.next());
    assert_eq!(wal_puts(&cloud), 3);
    drop(worker);
    Ok(())
}
