use cntryl_midge::__internal::simulation::{Schedule, SimulatedClock, SimulatedObjectStore};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, Goal, MemoryBudget, MidgeResult,
    OpenOptions, TransactionMode, WorkloadProfile, WriteOptions,
};
use std::{path::Path, sync::Arc, time::Duration};

const MIB: usize = 1024 * 1024;
const PREFIX: &str = "flush-progress/";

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

fn value(index: u32, len: usize) -> Vec<u8> {
    // Keep the actual upload large even when background compression is enabled.
    let mut state = index.wrapping_add(1);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[0]
        })
        .collect()
}

#[test]
fn should_publish_bounded_ssts_when_default_cloud_memtables_outgrow_whole_body_uploads(
) -> MidgeResult<()> {
    // Arrange
    const ROW: usize = MIB / 2;
    const MEMORY: usize = 256 * MIB;
    const BATCH: u32 = 16;
    let cache = tempfile::tempdir()?;
    // Use the filesystem provider here. The in-memory fault simulator hashes
    // the entire WAL object on every ranged read.
    let options = || {
        OpenOptions::cloud_simulated(cache.path(), "bucket", PREFIX)
            .memory_budget(MemoryBudget::Bytes(MEMORY))
            .goal(Goal::Throughput)
            .workload(WorkloadProfile::WriteHeavy)
            .background_compaction(false)
            .build()
    };
    let opts = options()?;
    let rows = u32::try_from((opts.memtable_size_limit() * 2).div_ceil(ROW)).unwrap();
    let mut engine = Engine::open(opts)?;
    let family = engine.get_column_family("default").expect("default family");

    // Act
    // Batches exercise the default automatic freeze under sustained admission.
    for first in (0..rows).step_by(BATCH as usize) {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for index in first..(first + BATCH).min(rows) {
            tx.put(index.to_be_bytes().to_vec(), value(index, ROW), None)?;
        }
        tx.commit(WriteOptions::cloud_strict())?;
    }
    engine.flush_cf(&family)?;

    // Assert
    let names = super::selected_sst_names(&engine);
    assert!(
        names.len() >= 4,
        "expected multiple partitions per freeze: {names:?}"
    );
    for name in names {
        let bytes = std::fs::metadata(cache.path().join("cloud_store/sst").join(&name))?.len();
        assert!(bytes * 3 <= (MEMORY / 4) as u64, "{name}: {bytes} bytes");
    }
    engine.shutdown(Duration::from_secs(30))?;
    drop(engine);
    std::fs::remove_dir_all(cache.path().join("cache"))?;
    let reopened = Engine::open(options()?)?;
    let family = reopened
        .get_column_family("default")
        .expect("default family");
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for index in 0..rows {
        assert_eq!(
            read.get(&index.to_be_bytes())?.as_deref(),
            Some(value(index, ROW).as_slice())
        );
    }
    Ok(())
}

#[test]
fn should_retain_an_oversized_cloud_record_when_repeated_flushes_cannot_upload_it(
) -> MidgeResult<()> {
    fn assert_size_limit(result: &MidgeResult<()>) {
        assert!(
            matches!(result, Err(cntryl_midge::MidgeError::ResourceLimit(message))
            if message.contains("single cloud flush record")),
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
