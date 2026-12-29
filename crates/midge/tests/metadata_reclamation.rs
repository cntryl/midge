//! Superseded selection metadata must not accumulate with every commit.

use cntryl_midge::{Engine, MemoryBudget, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use cntryl_midge_storage::object_store::{Schedule, SimulatedObjectStore};
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(20);

fn put(engine: &Engine, key: u32, options: WriteOptions) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.commit(options)
}

fn assert_rows(engine: &Engine, count: u32) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let tx = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for key in 0..count {
        assert_eq!(tx.get(&key.to_be_bytes())?.as_deref(), Some(&b"value"[..]));
    }
    Ok(())
}

fn starting_with(names: &[String], prefix: &str) -> usize {
    names.iter().filter(|name| name.starts_with(prefix)).count()
}

fn settles(mut within_bound: impl FnMut() -> bool) -> bool {
    let until = Instant::now() + TIMEOUT;
    while Instant::now() < until {
        if within_bound() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

#[test]
fn should_remove_superseded_local_metadata_when_flushes_repeat() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let family = engine.get_column_family("default").expect("default family");
    let files = || -> Vec<String> {
        std::fs::read_dir(directory.path())
            .expect("list database")
            .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
            .collect()
    };

    // Act
    for key in 0..40 {
        put(&engine, key, WriteOptions::sync())?;
        engine.flush_cf(&family)?;
    }
    let settled = settles(|| {
        let names = files();
        ["MANIFEST-", "INTENTS-", "HISTORY-"]
            .iter()
            .all(|kind| starting_with(&names, kind) <= 8)
    });

    // Assert
    assert!(settled, "{:?}", files());
    engine.shutdown(TIMEOUT)?;
    let reopened = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    assert_rows(&reopened, 40)
}

fn check_cloud(objects: &SimulatedObjectStore, delay: Duration, commits: u32) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let open = |cache: &str| {
        Engine::open(
            OpenOptions::cloud_simulated(directory.path().join(cache), "bucket", "db")
                .object_store_for_testing(std::sync::Arc::new(objects.process()))
                .build()?,
        )
    };
    let mut engine = open("cache")?;
    let family = engine.get_column_family("default").expect("default family");
    objects.delay_requests("", delay);

    // Act
    for key in 0..commits {
        put(&engine, key, WriteOptions::cloud_strict())?;
        if key % 10 == 9 {
            engine.flush_cf(&family)?;
        }
    }
    let settled = settles(|| {
        let names = objects.keys();
        starting_with(&names, "roots/") <= 80
            && starting_with(&names, "HISTORY-") <= 80
            && starting_with(&names, "MANIFEST-") <= 8
            && starting_with(&names, "wal/") <= 12
    });

    // Assert
    assert!(settled, "{:#?}", objects.keys());
    objects.delay_requests("", Duration::ZERO);
    engine.shutdown(TIMEOUT)?;
    let closed = objects.keys();
    assert!(starting_with(&closed, "roots/") <= 4, "{closed:#?}");
    let reopened = open("fresh-cache")?;
    assert_rows(&reopened, commits)
}

#[test]
fn should_remove_superseded_cloud_metadata_when_strict_commits_repeat() {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    // Act
    let outcome = check_cloud(&objects, Duration::ZERO, 200);
    // Assert
    outcome.expect("strict commit reclamation");
}

#[test]
fn should_remove_superseded_cloud_metadata_when_deletes_can_only_name_an_etag() {
    // Arrange
    let objects = SimulatedObjectStore::versioned_by_etag(Schedule::Eager);
    // Act
    let outcome = check_cloud(&objects, Duration::ZERO, 120);
    // Assert
    outcome.expect("ETag-conditional reclamation");
}

#[test]
fn should_remove_superseded_cloud_objects_when_each_request_takes_time() {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    // Act
    let outcome = check_cloud(&objects, Duration::from_millis(20), 60);
    // Assert
    outcome.expect("reclamation under provider latency");
}

#[test]
fn should_read_a_complete_selection_when_the_live_writer_deletes_replaced_objects(
) -> MidgeResult<()> {
    use cntryl_midge_core::common::{time::SystemClock, OperationDeadline};
    use cntryl_midge_durability::selection::remote::{ControlStore, RemoteStores};
    use cntryl_midge_storage::cloud::CloudStorage;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "db")
            .object_store_for_testing(Arc::new(objects.process()))
            .build()?,
    )?;
    let family = engine.get_column_family("default").expect("default family");
    let finished = AtomicBool::new(false);
    let read = || -> MidgeResult<u64> {
        let cloud = Arc::new(CloudStorage::new(
            Arc::new(objects.process()),
            String::new(),
        ));
        let deadline = OperationDeadline::from_budget(TIMEOUT);
        let store = ControlStore::probe(
            RemoteStores::new(cloud.clone(), cloud.clone(), cloud),
            Arc::new(SystemClock),
            Duration::from_mins(1),
            Duration::ZERO,
            &deadline,
        )?
        .expect("selected database");
        Ok(store.read(&deadline)?.generation)
    };

    // Act
    let generations = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut generations = Vec::new();
            while !finished.load(Ordering::Acquire) {
                generations.push(read()?);
            }
            MidgeResult::Ok(generations)
        });
        let written = (0..150).try_for_each(|key| {
            put(&engine, key, WriteOptions::cloud_strict())?;
            if key % 5 == 4 {
                engine.flush_cf(&family)?;
            }
            MidgeResult::Ok(())
        });
        finished.store(true, Ordering::Release);
        written.and(reader.join().expect("reader thread"))
    })?;

    // Assert
    assert!(generations.len() > 10, "{}", generations.len());
    assert!(generations.windows(2).all(|pair| pair[0] <= pair[1]));
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_compact_cloud_tables_when_outputs_reach_the_partition_limit() -> MidgeResult<()> {
    use std::sync::Arc;

    // Arrange: incompressible rows fill whole compaction partitions.
    const ROWS: u32 = 120;
    let value = |key: u32| {
        let mut state = u64::from(key) + 1;
        (0..64 * 1024 / 8)
            .flat_map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()
            })
            .collect::<Vec<u8>>()
    };
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let open = |cache: &std::path::Path| {
        Engine::open(
            OpenOptions::cloud_simulated(cache, "bucket", "db")
                .object_store_for_testing(Arc::new(objects.process()))
                .memory_budget(MemoryBudget::Bytes(24 * 1024 * 1024))
                .background_compaction(false)
                .build()?,
        )
    };
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let family = engine.get_column_family("default").expect("default family");
    for batch in 0..10 {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for key in (batch..ROWS).step_by(10) {
            tx.put(key.to_be_bytes().to_vec(), value(key), None)?;
        }
        tx.commit(WriteOptions::cloud_strict())?;
        engine.flush_cf(&family)?;
    }

    // Act
    engine.compact_all()?;
    engine.shutdown(TIMEOUT)?;

    // Assert: a fresh cache reads every row back from the bucket.
    let fresh = tempfile::tempdir()?;
    let mut engine = open(fresh.path())?;
    let family = engine.get_column_family("default").expect("default family");
    let tx = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for key in 0..ROWS {
        assert_eq!(tx.get(&key.to_be_bytes())?, Some(value(key).into()));
    }
    drop(tx);
    engine.shutdown(TIMEOUT)
}
