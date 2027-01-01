use super::SelectedCloudStartup;
use crate::{runtime::StartupAdmission, Engine, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_core::{
    common::{
        DeadlineScope, MidgeError, MidgeResult, OperationDeadline,
        DEFAULT_STORAGE_IO_TIMEOUT as TIMEOUT,
    },
    io::{Fs, FsError, FsPath, RealFs},
    simulation::{
        clock::SimulatedClock,
        crash_fs::{CrashDevice, Fault, FaultEffect, FaultError, FaultOp},
    },
};
use cntryl_midge_durability::selection::{
    remote::{ControlStore, PRIVATE_CACHE_LOCK},
    Genesis,
};
use cntryl_midge_storage::{
    cloud::CloudStorage,
    simulation::{Schedule, SimulatedObjectStore},
};
use std::{fs, path::Path, sync::Arc, time::Instant};

mod configured;

fn options(path: &Path) -> MidgeResult<OpenOptions> {
    OpenOptions::cloud_simulated(path, "shared", "db")
        .background_compaction_for_testing(false)
        .build()
}

fn released_store(
    path: &Path,
    clock: &SimulatedClock,
) -> MidgeResult<(OpenOptions, ControlStore, SimulatedObjectStore)> {
    let opts = options(path)?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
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
    Ok((opts, store, objects))
}

fn start(
    opts: &OpenOptions,
    store: &ControlStore,
    fs: Arc<dyn Fs>,
    scope: Option<&DeadlineScope>,
) -> MidgeResult<(Engine, Option<StartupAdmission>)> {
    SelectedCloudStartup {
        opts,
        scope,
        start: Instant::now(),
        fs,
        store,
    }
    .try_into()
}

fn open(opts: &OpenOptions, store: &ControlStore, fs: Arc<dyn Fs>) -> MidgeResult<Engine> {
    let (engine, admission) = start(opts, store, fs, None)?;
    assert!(admission.is_none());
    Ok(engine)
}

fn host_cache(path: &Path) -> Arc<dyn Fs> {
    Arc::new(RealFs::open_existing(path).expect("open existing cache directory"))
}

fn assert_cache_held(path: &Path) {
    assert!(matches!(
        host_cache(path).try_lock_exclusive(&FsPath::new(PRIVATE_CACHE_LOCK)),
        Err(FsError::AlreadyExists(_))
    ));
}

fn commit(engine: &Engine, family: u32) -> MidgeResult<u64> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    write.put(b"order".to_vec(), b"ready".to_vec(), None)?;
    write.commit_with_sequence(WriteOptions::strict())
}

#[test]
fn should_release_the_cloud_lease_when_startup_cannot_clean_spill_runs() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let (opts, store, _) = released_store(directory.path(), &SimulatedClock::new())?;
    let device = CrashDevice::new();
    let fault = device.inject(Fault {
        op: FaultOp::ListDir,
        path: "txn".into(),
        nth: 1,
        effect: FaultEffect::Before,
        error: FaultError::Io,
    });

    // Act
    let failed = start(&opts, &store, Arc::new(device.fs()), None);

    // Assert
    assert!(matches!(failed, Err(MidgeError::Io(_))));
    assert!(device.fired(fault));
    let deadline = OperationDeadline::from_budget(TIMEOUT);
    let replacement = store.acquire([7; 16], &deadline)?;
    replacement.release(&deadline)?;
    Ok(())
}

#[test]
fn should_recover_strict_family_writes_when_reopening_a_selected_cloud_engine() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let (opts, store, _) = released_store(directory.path(), &SimulatedClock::new())?;
    let device = CrashDevice::new();
    let mut engine = open(&opts, &store, Arc::new(device.fs())).expect("open empty cache");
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
    engine.shutdown(TIMEOUT).expect("release original cache");
    device.power_loss_with(|_| 0);
    let mut reopened = open(&opts, &store, Arc::new(device.fs())).expect("reopen same cache");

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
    // The strict receipt was replayed above. Shutdown then retired the WAL
    // after selecting the sole table for this family.
    assert_eq!(verified.sst_files_verified, 1);
    assert_eq!(verified.wal_boundary, None);
    assert_eq!(verified.wal_recovery_records_replayed, 0);
    assert!(!verified.authoritative);
    reopened.shutdown(TIMEOUT).expect("release recovered cache");
    Ok(())
}

#[test]
fn should_require_an_exclusive_cache_lock_on_every_cloud_open() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let (opts, store, objects) = released_store(path, &SimulatedClock::new())?;
    let mut engine = open(&opts, &store, host_cache(path))?;
    assert_cache_held(path);
    let first = commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)?;

    // Act
    let lock = FsPath::new(PRIVATE_CACHE_LOCK);
    let contender = host_cache(path).try_lock_exclusive(&lock).unwrap();
    let before = objects.image();
    let refused = open(&opts, &store, host_cache(path));
    assert!(matches!(refused, Err(MidgeError::LeaseHeld(_))));
    assert_eq!(objects.image().objects, before.objects);
    drop(contender);
    let mut reopened = open(&opts, &store, host_cache(path))?;

    // Assert
    assert_cache_held(path);
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"order")?.as_deref(), Some(b"ready".as_slice()));
    drop(read);
    assert!(commit(&reopened, 0)? > first);
    reopened.shutdown(TIMEOUT)?;
    drop(host_cache(path).try_lock_exclusive(&lock).unwrap());
    Ok(())
}

#[test]
fn should_leave_the_fresh_cache_empty_when_the_shared_grant_is_live() -> MidgeResult<()> {
    // Arrange
    let current = tempfile::tempdir()?;
    let (opts, store, objects) = released_store(current.path(), &SimulatedClock::new())?;
    let mut engine = open(&opts, &store, host_cache(current.path()))?;
    let other = tempfile::tempdir()?;
    let contender = options(other.path())?;
    let before = objects.image();

    // Act
    let refused = open(&contender, &store, host_cache(other.path()));

    // Assert
    assert!(matches!(refused, Err(MidgeError::LeaseHeld(_))));
    assert!(fs::read_dir(other.path())?.next().is_none());
    assert_eq!(objects.image().objects, before.objects);
    assert!(engine.is_primary_lease_healthy());
    commit(&engine, 0)?;
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_leave_incompatible_cloud_caches_untouched_before_claiming_the_lock() -> MidgeResult<()> {
    for (name, bytes) in [
        ("FORMAT", b"midge-format-version=10\n".as_slice()),
        ("NAMESPACE", b"torn".as_slice()),
        (PRIVATE_CACHE_LOCK, b"orphan".as_slice()),
    ] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let path = directory.path();
        let (opts, store, objects) = released_store(path, &SimulatedClock::new())?;
        let residue = path.join(name);
        fs::write(&residue, bytes)?;
        let before = objects.image();

        // Act
        let refused = open(&opts, &store, host_cache(path));

        // Assert
        assert!(matches!(
            refused,
            Err(MidgeError::CompatibilityError(_) | MidgeError::Corruption(_))
        ));
        assert_eq!(fs::read_dir(path)?.count(), 1);
        assert_eq!(fs::read(&residue)?, bytes);
        assert_eq!(objects.image().objects, before.objects);
    }
    Ok(())
}

#[test]
fn should_keep_the_private_cache_until_timed_cloud_startup_is_cancelled() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let (opts, store, _) = released_store(directory.path(), &clock)?;
    let scope = DeadlineScope::new(OperationDeadline::from_budget(TIMEOUT));
    let (mut engine, admission) = start(&opts, &store, host_cache(directory.path()), Some(&scope))?;
    let gate = admission.expect("timed open must defer startup admission");
    assert_cache_held(directory.path());

    // Act
    clock.advance(opts.lease_ttl() + opts.lease_clock_skew_tolerance());
    let result = gate.accept();
    gate.cancel();
    // Timed startup joins the dormant runtime before releasing fencing resources.
    drop(engine.runtime.take());
    assert_cache_held(directory.path());
    engine.lease_state.release_owned_synchronously()?;

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    drop(
        host_cache(directory.path())
            .try_lock_exclusive(&FsPath::new(PRIVATE_CACHE_LOCK))
            .unwrap(),
    );
    Ok(())
}

#[test]
fn should_fence_snapshot_access_when_the_selected_cloud_grant_expires() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let (opts, store, _) = released_store(directory.path(), &clock)?;
    let device = CrashDevice::new();
    let engine = open(&opts, &store, Arc::new(device.fs()))?;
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
