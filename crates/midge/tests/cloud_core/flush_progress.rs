use super::cloud_flush_fixture::{value, MIB, PREFIX};
use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, Goal, MemoryBudget, MidgeResult,
    OpenOptions, TransactionMode, WorkloadProfile, WriteOptions,
};
use std::{path::Path, sync::Arc, time::Duration};

fn options(
    cache: &Path,
    store: &SimulatedObjectStore,
    clock: &SimulatedClock,
    memory: usize,
) -> cntryl_midge::OpenOptionsBuilder {
    OpenOptions::cloud(
        cache,
        CloudStorageLocation::new(
            CloudProviderConfig::s3_compatible_static("bucket", "http://localhost", "id", "key"),
            PREFIX,
        ),
    )
    .object_store_for_testing(Arc::new(store.process()))
    .lease_clock_for_testing(Arc::new(clock.clone()))
    .memory_budget(MemoryBudget::Bytes(memory))
    .goal(Goal::Throughput)
    .workload(WorkloadProfile::WriteHeavy)
    .background_compaction(false)
}

#[test]
fn should_retain_an_oversized_cloud_record_when_repeated_flushes_cannot_upload_it(
) -> MidgeResult<()> {
    fn assert_size_limit(result: &MidgeResult<()>) {
        assert!(
            matches!(result, Err(cntryl_midge::MidgeError::ResourceLimit(message))
            if message.message().contains("single cloud flush record")),
            "{result:?}"
        );
    }

    // Arrange
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir()?;
    let fresh = tempfile::tempdir()?;
    let mut engine = Engine::open(
        options(cache.path(), &store, &clock, 32 * MIB)
            .with_memtable_size_limit(MIB)
            .build()?,
    )?;
    let family = engine.get_column_family("default").expect("default family");
    let data = value(0, 7 * MIB / 4);
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(b"large".to_vec(), data.clone(), None)?;
    tx.commit(WriteOptions::cloud_strict())?;

    // Act
    let first = engine.flush_cf(&family);
    let second = engine.flush_cf(&family);

    // Assert
    assert_size_limit(&first);
    assert_size_limit(&second);
    assert!(super::selected_sst_names(&engine).is_empty());
    assert_size_limit(&engine.shutdown(Duration::from_secs(5)));
    drop(engine);
    clock.advance(Duration::from_secs(90));
    let reopened = Engine::open(options(fresh.path(), &store, &clock, 128 * MIB).build()?)?;
    let family = reopened
        .get_column_family("default")
        .expect("default family");
    assert_eq!(
        reopened
            .begin_tx(family.id(), TransactionMode::ReadOnly)?
            .get(b"large")?
            .as_deref(),
        Some(data.as_slice())
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_acknowledge_a_later_strict_commit_while_cloud_flush_verifies_hot_key_versions(
) -> MidgeResult<()> {
    use cntryl_midge_core::failpoints::test_failpoint_guard;
    const CHECK: &str = "midge::selection::before_cloud_flush_wal_check";
    const WATCHDOG: Duration = Duration::from_secs(10);

    // Arrange
    let _guard = test_failpoint_guard();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir()?;
    let fresh = tempfile::tempdir()?;
    let mut engine = Engine::open(options(cache.path(), &store, &clock, 32 * MIB).build()?)?;
    let family = engine.get_column_family("default").expect("default family");
    let mut seed = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    for version in 0..1024_u32 {
        seed.put(b"hot".to_vec(), version.to_le_bytes().to_vec(), None)?;
    }
    seed.commit(WriteOptions::cloud_strict())?;
    let (entered, checking) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    fail::cfg_callback(CHECK, move || {
        entered.send(()).unwrap();
        resume.recv_timeout(WATCHDOG).unwrap();
    })
    .unwrap();

    // Act
    let (flushed, sealed) = std::thread::scope(|scope| {
        let flush = scope.spawn(|| engine.flush_cf(&family));
        let entered = checking.recv_timeout(WATCHDOG);
        let (done, receipt) = crossbeam::channel::bounded(1);
        let engine = &engine;
        let family = &family;
        scope.spawn(move || {
            let result = (|| {
                let mut later = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
                later.put(b"later".to_vec(), b"sealed".to_vec(), None)?;
                later.commit(WriteOptions::cloud_strict())
            })();
            let _ = done.send(result);
        });
        let sealed = receipt.recv_timeout(Duration::from_secs(4));
        let _ = release.send(());
        entered.expect("flush reached the cloud coverage walk");
        (flush.join().unwrap(), sealed)
    });
    fail::remove(CHECK);

    // Assert
    sealed.expect("later WAL must seal before releasing coverage verification")?;
    flushed?;
    // Recover only the remote state left by this flush. A clean shutdown
    // would flush the later write and could hide a wrongly retired WAL suffix.
    let published = SimulatedObjectStore::from_image(Schedule::Eager, &store.image());
    engine.shutdown(Duration::from_secs(30))?;
    clock.advance(Duration::from_secs(90));
    let reopened = Engine::open(options(fresh.path(), &published, &clock, 32 * MIB).build()?)?;
    let read = reopened.begin_tx(
        reopened
            .get_column_family("default")
            .expect("default family")
            .id(),
        TransactionMode::ReadOnly,
    )?;
    assert_eq!(
        read.get(b"hot")?.as_deref(),
        Some(1023_u32.to_le_bytes().as_slice())
    );
    assert_eq!(read.get(b"later")?.as_deref(), Some(b"sealed".as_slice()));
    Ok(())
}

/// Build and upload may use almost all of the storage budget. Proving and
/// publishing the uploaded output must not inherit what is left of it.
#[cfg(feature = "failpoints")]
#[test]
fn should_publish_a_cloud_flush_when_staging_leaves_no_budget_for_coverage() -> MidgeResult<()> {
    use cntryl_midge_core::failpoints::test_failpoint_guard;
    // Open, commit and publication do real local fsyncs, so only the
    // injected delay may be able to use up a budget.
    const BUDGET: Duration = Duration::from_secs(10);

    // Arrange
    let _guard = test_failpoint_guard();
    let store = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let cache = tempfile::tempdir()?;
    let mut engine = Engine::open(
        options(cache.path(), &store, &clock, 32 * MIB)
            .storage_io_timeout(BUDGET)
            .build()?,
    )?;
    let family = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::cloud_strict())?;
    // Outlasts the budget that staging started with.
    let delay = format!(
        "sleep({})",
        (BUDGET + Duration::from_millis(500)).as_millis()
    );
    let failpoint = fail::FailGuard::new("midge::flush_worker::after_cloud_sst_upload", &delay)
        .expect("configure upload delay");

    // Act
    let flushed = engine.flush_cf(&family);
    drop(failpoint);

    // Assert
    flushed?;
    assert!(!super::selected_sst_names(&engine).is_empty());
    engine.shutdown(Duration::from_secs(30))
}
