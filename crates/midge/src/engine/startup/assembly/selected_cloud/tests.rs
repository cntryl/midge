use super::SelectedCloudStartup;
use crate::{runtime::StartupAdmission, Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::{
    common::{MidgeError, MidgeResult, OperationDeadline, DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT},
    simulation::{clock::SimulatedClock, crash_fs::CrashDevice},
};
use cntryl_midge_durability::{
    lease::LeaseGuard,
    selection::{remote::ControlStore, Genesis},
};
use cntryl_midge_storage::{cloud::CloudStorage, simulation::SimulatedObjectStore};
use std::{
    path::Path,
    sync::{mpsc, Arc},
    time::Instant,
};

fn options(path: &Path) -> MidgeResult<OpenOptions> {
    OpenOptions::cloud_simulated(path, "shared", "db")
        .background_compaction(false)
        .build()
}

fn released_store(path: &Path, clock: &SimulatedClock) -> MidgeResult<(OpenOptions, ControlStore)> {
    let opts = options(path)?;
    let objects = SimulatedObjectStore::eager();
    let cloud = CloudStorage::new(Arc::new(objects.process()), "db".into());
    let database = [1; 16];
    let store = ControlStore::new(
        Arc::new(cloud),
        database,
        Arc::new(clock.clone()),
        opts.lease_ttl(),
        opts.lease_clock_skew_tolerance(),
    )?;
    let genesis = Genesis {
        database,
        owner: [2; 16],
        epoch: 1,
        publication: [3; 16],
        sequence_limit: 16,
        segment_limit: 8,
    };
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    store
        .initialize([4; 16], genesis, &deadline)?
        .release(&deadline)?;
    Ok((opts, store))
}

fn open(
    opts: &OpenOptions,
    store: &ControlStore,
    device: &CrashDevice,
    cache_guard: Option<LeaseGuard>,
) -> MidgeResult<Engine> {
    let (engine, admission): (Engine, Option<StartupAdmission>) = SelectedCloudStartup {
        opts,
        scope: None,
        start: Instant::now(),
        fs: Arc::new(device.fs()),
        store,
        cache_guard,
    }
    .try_into()?;
    assert!(admission.is_none());
    Ok(engine)
}

fn commit(engine: &Engine, family: u32) -> MidgeResult<u64> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    write.put(b"order".to_vec(), b"ready".to_vec(), None)?;
    write.commit_with_sequence(WriteOptions::cloud_strict())
}

fn tracked_guard() -> (LeaseGuard, mpsc::Receiver<()>) {
    let (release, released) = mpsc::channel();
    let guard = LeaseGuard::new(move || {
        let _ = release.send(());
    });
    (guard, released)
}

#[test]
fn should_recover_strict_family_writes_when_reopening_a_selected_cloud_engine() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let (opts, store) = released_store(directory.path(), &SimulatedClock::new())?;
    let device = CrashDevice::new();
    let (guard, released) = tracked_guard();
    let mut engine = open(&opts, &store, &device, Some(guard)).expect("open empty cache");
    let family = engine
        .create_column_family("orders")
        .expect("create family");

    // Act
    let through = commit(&engine, family.id()).expect("strict family commit");
    let mut remote = Vec::new();
    store.replay(&OperationDeadline::from_budget(TIMEOUT), |txn, row| {
        remote.push((txn.family, txn.commit, row.key, row.value));
        Ok(())
    })?;
    let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    assert!(engine.is_primary_lease_healthy());
    assert_eq!(released.try_recv(), Err(mpsc::TryRecvError::Empty));
    engine.shutdown(TIMEOUT).expect("release original cache");
    assert_eq!(released.try_recv(), Ok(()));
    device.power_loss_with(|_| 0);
    let mut reopened = open(&opts, &store, &device, None).expect("reopen same cache");

    // Assert
    assert!(!engine.is_primary_lease_healthy());
    assert!(reopened.is_primary_lease_healthy());
    assert_eq!(remote.len(), 1);
    let (id, commit, key, value) = &remote[0];
    assert_eq!((*id, *commit), (family.id(), through));
    assert_eq!(key.as_ref(), b"order");
    assert_eq!(value.as_deref(), Some(b"ready".as_slice()));
    let restored = reopened.get_column_family("orders").unwrap();
    assert_eq!(restored.id(), family.id());
    let read = reopened.begin_tx(restored.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    let verified = reopened
        .storage_verifier()
        .verify_storage(TIMEOUT)
        .expect("verify restored cut");
    assert_eq!(verified.wal_boundary, Some(through));
    assert!(!verified.authoritative);
    reopened.shutdown(TIMEOUT).expect("release recovered cache");
    Ok(())
}

#[test]
fn should_release_a_contenders_cache_guard_when_the_shared_grant_is_live() -> MidgeResult<()> {
    // Arrange
    let current = tempfile::tempdir()?;
    let (opts, store) = released_store(current.path(), &SimulatedClock::new())?;
    let mut engine = open(&opts, &store, &CrashDevice::new(), None)?;
    let other = tempfile::tempdir()?;
    let contender = options(other.path())?;
    let device = CrashDevice::new();
    let (guard, released) = tracked_guard();
    let before = store.read(&OperationDeadline::from_budget(TIMEOUT))?;

    // Act
    let refused = open(&contender, &store, &device, Some(guard));
    let after = store.read(&OperationDeadline::from_budget(TIMEOUT))?;

    // Assert
    assert!(matches!(refused, Err(MidgeError::Busy(_))));
    assert_eq!(released.try_recv(), Ok(()));
    assert_eq!(device.files().len(), 0);
    assert_eq!(after, before);
    assert!(engine.is_primary_lease_healthy());
    commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_keep_the_private_cache_until_timed_cloud_startup_is_cancelled() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let (opts, store) = released_store(directory.path(), &clock)?;
    let scope =
        cntryl_midge_core::common::DeadlineScope::new(OperationDeadline::from_budget(TIMEOUT));
    let (guard, released) = tracked_guard();
    let device = CrashDevice::new();
    let (engine, admission): (Engine, Option<StartupAdmission>) = SelectedCloudStartup {
        opts: &opts,
        scope: Some(&scope),
        start: Instant::now(),
        fs: Arc::new(device.fs()),
        store: &store,
        cache_guard: Some(guard),
    }
    .try_into()?;
    let gate = admission.expect("timed open must defer startup admission");
    assert_eq!(released.try_recv(), Err(mpsc::TryRecvError::Empty));

    // Act
    clock.advance(opts.lease_ttl() + opts.lease_clock_skew_tolerance());
    let result = gate.accept();
    gate.cancel();
    drop(engine);

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    assert_eq!(released.recv_timeout(TIMEOUT), Ok(()));
    Ok(())
}

#[test]
fn should_fence_snapshot_access_when_the_selected_cloud_grant_expires() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let (opts, store) = released_store(directory.path(), &clock)?;
    let device = CrashDevice::new();
    let engine = open(&opts, &store, &device, None)?;
    commit(&engine, 0)?;
    let pinned = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(pinned.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    assert!(engine.is_primary_lease_healthy());

    // Act
    clock.advance(opts.lease_ttl() + opts.lease_clock_skew_tolerance());
    let previous = pinned.get(b"order");
    let fresh = engine.begin_tx(0, TransactionMode::ReadOnly);

    // Assert
    assert!(
        matches!(previous, Err(MidgeError::Fenced(_))),
        "{previous:?}"
    );
    assert!(matches!(fresh, Err(MidgeError::Fenced(_))));
    assert!(!engine.is_primary_lease_healthy());
    Ok(())
}
