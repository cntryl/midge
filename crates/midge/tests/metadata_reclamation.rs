//! Superseded selection metadata must not accumulate with every commit.

use cntryl_midge::__internal::simulation::SimulatedClock;
use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions,
};
use cntryl_midge_storage::object_store::{Operation, Schedule, SimulatedObjectStore};
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(20);

fn put(engine: &Engine, key: u32, options: WriteOptions) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.commit(options)?;
    Ok(())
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
        put(&engine, key, WriteOptions::strict())?;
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

#[test]
fn should_bound_local_files_when_a_database_restarts_between_compactions() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let open = || {
        Engine::open(
            OpenOptions::local(directory.path())
                .background_compaction_for_testing(false)
                .build()?,
        )
    };
    let files = || -> Vec<String> {
        std::fs::read_dir(directory.path())
            .expect("list database")
            .map(|entry| entry.expect("entry").file_name().into_string().unwrap())
            .collect()
    };
    let mut engine = open()?;

    // Act: each round leaves SSTs and WAL that only the next writer replaces.
    for _ in 0..4 {
        let family = engine.get_column_family("default").expect("default family");
        for key in 0..3 {
            put(&engine, key, WriteOptions::strict())?;
            engine.flush_cf(&family)?;
        }
        put(&engine, 3, WriteOptions::strict())?;
        engine.shutdown(TIMEOUT)?;
        engine = open()?;
        let family = engine.get_column_family("default").expect("default family");
        engine.flush_cf(&family)?;
        engine.compact_all()?;
    }
    let layout = engine.metrics().get_storage_layout()?;
    let live: usize = layout.levels.iter().map(|level| level.file_count).sum();
    let settled = settles(|| {
        let names = files();
        names
            .iter()
            .filter(|name| name.rsplit('.').next() == Some("sst"))
            .count()
            == live
            && ["WAL-", "MANIFEST-", "INTENTS-", "HISTORY-"]
                .iter()
                .all(|kind| starting_with(&names, kind) <= 2)
    });

    // Assert
    assert!(settled, "{:#?}", files());
    engine.shutdown(TIMEOUT)?;
    assert_rows(&open()?, 4)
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
        put(&engine, key, WriteOptions::strict())?;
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
            put(&engine, key, WriteOptions::strict())?;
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
                .background_compaction_for_testing(false)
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
        tx.commit(WriteOptions::strict())?;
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

fn cloud_options(
    cache: &std::path::Path,
    objects: &SimulatedObjectStore,
) -> MidgeResult<OpenOptions> {
    OpenOptions::cloud_simulated(cache, "bucket", "db")
        .object_store_for_testing(std::sync::Arc::new(objects.process()))
        .background_compaction_for_testing(false)
        .build()
}

#[test]
fn should_remove_superseded_cloud_metadata_when_strict_commits_run_without_a_flush(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(cloud_options(directory.path(), &objects)?)?;

    // Act: nothing flushes, so the view installed at open stays pinned.
    for key in 0..120 {
        put(&engine, key, WriteOptions::strict())?;
    }
    let settled = settles(|| {
        let names = objects.keys();
        starting_with(&names, "roots/") <= 40 && starting_with(&names, "HISTORY-") <= 40
    });

    // Assert
    assert!(settled, "{:#?}", objects.keys());
    assert_rows(&engine, 120)?;
    engine.shutdown(TIMEOUT)
}

/// Objects of one kind in a directory-backed simulated bucket, by a part of
/// their path. The bucket lives under the engine's own directory.
#[cfg(feature = "failpoints")]
fn objects_under(
    directory: &std::path::Path,
    part: &str,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut found = std::collections::BTreeSet::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        // A sweep can remove a file while this walk runs.
        for entry in std::fs::read_dir(next).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.to_string_lossy().contains(part) {
                found.insert(path);
            }
        }
    }
    found
}

#[cfg(feature = "failpoints")]
#[test]
fn should_complete_a_cloud_backup_when_later_commits_retire_its_history() -> MidgeResult<()> {
    use std::sync::{mpsc, Mutex};

    // The backup's own limit runs while the test holds it and commits, so it
    // must outlast a slow disk. It only ends a hang.
    const HELD: Duration = Duration::from_mins(5);

    // Arrange: fewer pages than one sweep batch are retired before the capture.
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("db");
    let open = |cache: std::path::PathBuf| {
        Engine::open(OpenOptions::cloud_simulated(cache, "bucket", "db").build()?)
    };
    let mut engine = open(source.join("cache"))?;
    for key in 0..10 {
        put(&engine, key, WriteOptions::strict())?;
    }
    let (paused, pause) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    fail::cfg_callback("midge::backup::before_cloud_copy", move || {
        paused.send(()).expect("test waits");
        // A dropped sender also releases the copy.
        let _ = resumed.lock().expect("resume").recv_timeout(HELD);
    })
    .expect("pause the copy");
    let artifact = directory.path().join("backup");

    // Act
    let backup = std::thread::scope(|scope| {
        let backup = scope.spawn(|| engine.backup_to(&artifact, HELD));
        let resume = resume;
        pause.recv_timeout(TIMEOUT).expect("copy started");
        let captured = objects_under(&source, "HISTORY-");
        for key in 10..50 {
            put(&engine, key, WriteOptions::strict())?;
        }
        let swept = settles(|| !captured.is_subset(&objects_under(&source, "HISTORY-")));
        assert!(swept, "no sweep while the copy was paused");
        drop(resume);
        backup.join().expect("backup thread")
    });
    fail::remove("midge::backup::before_cloud_copy");

    // Assert
    backup.expect("backup of the captured history");
    let restored = directory.path().join("restored").join("cache");
    Engine::restore_backup(
        &artifact,
        OpenOptions::cloud_simulated(&restored, "bucket", "db").build()?,
    )?;
    let mut reopened = open(restored)?;
    assert_rows(&reopened, 10)?;
    reopened.shutdown(TIMEOUT)?;
    engine.shutdown(TIMEOUT)
}

const LEASE: Duration = Duration::from_mins(10);

/// Writers share one lease clock, so a test can expire a grant at once.
fn leased(cache: &std::path::Path, clock: &SimulatedClock) -> cntryl_midge::OpenOptionsBuilder {
    OpenOptions::cloud_simulated(cache, "bucket", "db")
        .lease_clock_for_testing(std::sync::Arc::new(clock.clone()))
        .lease_ttl(LEASE)
        .lease_clock_skew_tolerance_for_testing(Duration::from_millis(100))
        .background_compaction_for_testing(false)
}

fn open_writer(
    cache: &std::path::Path,
    objects: &SimulatedObjectStore,
    clock: &SimulatedClock,
) -> MidgeResult<Engine> {
    Engine::open(
        leased(cache, clock)
            .object_store_for_testing(std::sync::Arc::new(objects.clone()))
            .build()?,
    )
}

fn flush_default(engine: &Engine) -> MidgeResult<()> {
    let family = engine.get_column_family("default").expect("default family");
    engine.flush_cf(&family)
}

fn keys_under(objects: &SimulatedObjectStore, part: &str) -> Vec<String> {
    objects
        .keys()
        .into_iter()
        .filter(|name| name.contains(part))
        .collect()
}

/// A writer that stops without releasing its grant, after `commits` commits.
fn crash_after(
    cache: &std::path::Path,
    objects: &SimulatedObjectStore,
    clock: &SimulatedClock,
    commits: u32,
) -> MidgeResult<()> {
    let process = objects.process();
    let mut engine = open_writer(cache, &process, clock)?;
    for key in 0..commits {
        put(&engine, key, WriteOptions::strict())?;
    }
    process.process_crash();
    let _ = engine.shutdown(Duration::from_millis(200));
    clock.advance(LEASE * 2);
    Ok(())
}

#[test]
fn should_delete_a_crashed_writers_wal_segments_when_the_successor_flushes_them() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    crash_after(&directory.path().join("first"), &objects, &clock, 5)?;
    let inherited = keys_under(&objects, "wal/0");
    assert!(inherited.len() >= 5, "{inherited:#?}");

    // Act
    let mut engine = open_writer(&directory.path().join("second"), &objects.process(), &clock)?;
    for key in 5..8 {
        put(&engine, key, WriteOptions::strict())?;
        flush_default(&engine)?;
    }
    let deleted = settles(|| {
        let live = objects.keys();
        inherited.iter().all(|name| !live.contains(name))
    });

    // Assert
    assert!(deleted, "{:#?}", keys_under(&objects, "wal/0"));
    assert_rows(&engine, 8)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open_writer(&directory.path().join("third"), &objects.process(), &clock)?;
    assert_rows(&reopened, 8)?;
    reopened.shutdown(TIMEOUT)
}

#[test]
fn should_fence_a_replaced_writers_reads_when_the_successor_deletes_its_wal() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut first = open_writer(&directory.path().join("first"), &objects.process(), &clock)?;
    for key in 0..5 {
        put(&first, key, WriteOptions::strict())?;
    }
    let inherited = keys_under(&objects, "wal/0");
    clock.advance(LEASE * 2);

    // Act
    let mut second = open_writer(&directory.path().join("second"), &objects.process(), &clock)?;
    put(&second, 5, WriteOptions::strict())?;
    flush_default(&second)?;
    let deleted = settles(|| {
        let live = objects.keys();
        inherited.iter().all(|name| !live.contains(name))
    });

    // Assert
    assert!(deleted, "{:#?}", keys_under(&objects, "wal/0"));
    let family = first.get_column_family("default").expect("default family");
    let read = first
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .and_then(|tx| tx.get(&0_u32.to_be_bytes()));
    assert!(matches!(read, Err(MidgeError::Fenced(_))), "{read:?}");
    let _ = first.shutdown(Duration::from_millis(200));
    second.shutdown(TIMEOUT)
}

fn put_and_flush(engine: &Engine, key: u32) -> MidgeResult<()> {
    put(engine, key, WriteOptions::strict())?;
    flush_default(engine)
}

fn tables(objects: &SimulatedObjectStore) -> Vec<String> {
    keys_under(objects, ".sst")
}

#[test]
fn should_delete_inherited_tables_when_compaction_replaces_them_after_a_restart() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(&directory.path().join("first"), &objects.process(), &clock)?;
    // Every table holds the same key, so compaction has to rewrite them.
    for _ in 0..6 {
        put_and_flush(&engine, 0)?;
    }
    engine.shutdown(TIMEOUT)?;
    let inherited = tables(&objects);
    assert_eq!(inherited.len(), 6, "{:#?}", objects.keys());

    // Act
    let mut engine = open_writer(&directory.path().join("second"), &objects.process(), &clock)?;
    engine.compact_all()?;
    put_and_flush(&engine, 1)?;
    let deleted = settles(|| {
        let live = objects.keys();
        inherited.iter().all(|name| !live.contains(name))
    });

    // Assert
    assert!(deleted, "{:#?}", tables(&objects));
    assert_rows(&engine, 2)?;
    engine.shutdown(TIMEOUT)?;
    let mut reopened = open_writer(&directory.path().join("third"), &objects.process(), &clock)?;
    assert_rows(&reopened, 2)?;
    reopened.shutdown(TIMEOUT)
}

fn selection_metadata(objects: &SimulatedObjectStore) -> Vec<String> {
    ["roots/", "HISTORY-", "MANIFEST-", "INTENTS-"]
        .iter()
        .flat_map(|kind| keys_under(objects, kind))
        .collect()
}

#[test]
fn should_delete_inherited_selection_metadata_when_each_successor_replaces_it() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let open = |cache: &str| open_writer(&directory.path().join(cache), &objects.process(), &clock);
    let mut engine = open("first")?;
    put_and_flush(&engine, 0)?;
    put(&engine, 1, WriteOptions::strict())?;
    engine.shutdown(TIMEOUT)?;

    // Act: one successor reuses the cache and one starts fresh.
    for (key, cache) in [(2, "first"), (4, "second")] {
        let inherited = selection_metadata(&objects);
        let mut engine = open(cache)?;
        put_and_flush(&engine, key)?;
        put_and_flush(&engine, key + 1)?;
        let deleted = settles(|| {
            let live = objects.keys();
            inherited.iter().all(|name| !live.contains(name))
        });

        // Assert: each deletes what it inherited before the next one opens.
        let left: Vec<_> = inherited
            .iter()
            .filter(|name| objects.keys().contains(name))
            .collect();
        assert!(deleted, "cache {cache} left {left:#?}");
        put(&engine, key + 1, WriteOptions::strict())?;
        engine.shutdown(TIMEOUT)?;
    }

    let mut reopened = open("third")?;
    assert_rows(&reopened, 6)?;
    reopened.shutdown(TIMEOUT)
}

/// A successor deletes the WAL it has flushed once the first writer's lease
/// has lapsed. The durability tests cover that deletion; here the files are
/// removed directly, because two engines cannot share a directory bucket.
#[cfg(feature = "failpoints")]
#[test]
fn should_report_a_fenced_writer_when_its_backup_loses_files_after_its_lease_lapsed(
) -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let source = directory.path().join("db");
    let clock = SimulatedClock::new();
    let mut engine = Engine::open(leased(&source, &clock).build()?)?;
    for key in 0..5 {
        put(&engine, key, WriteOptions::strict())?;
    }
    let captured = objects_under(&source, "cloud_store/wal/0");
    assert!(!captured.is_empty(), "no WAL objects to capture");
    let lapsed = clock.clone();
    fail::cfg_callback("midge::backup::before_cloud_copy", move || {
        lapsed.advance(LEASE * 2);
        for segment in &captured {
            std::fs::remove_file(segment).expect("delete captured WAL");
        }
    })
    .expect("replace the writer");
    let artifact = directory.path().join("backup");

    // Act
    let backup = engine.backup_to(&artifact, TIMEOUT);
    fail::remove("midge::backup::before_cloud_copy");

    // Assert: the caller learns why, and there is nothing to restore.
    assert!(matches!(backup, Err(MidgeError::Fenced(_))), "{backup:?}");
    assert!(!artifact.exists());
    assert!(Engine::restore_backup(
        &artifact,
        OpenOptions::cloud_simulated(directory.path().join("restored"), "bucket", "db").build()?,
    )
    .is_err());
    let _ = engine.shutdown(Duration::from_millis(200));
    Ok(())
}

/// How often each of a few warmed-up strict commits read objects under
/// `prefix`. Too few pages are retired here to start a sweep.
fn reads_per_strict_commit(prefix: &str) -> MidgeResult<Vec<usize>> {
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let mut engine = Engine::open(cloud_options(directory.path(), &objects)?)?;
    put(&engine, 0, WriteOptions::strict())?;
    let mut counts = Vec::new();
    for key in 1..6 {
        let before = objects.trace().len();
        put(&engine, key, WriteOptions::strict())?;
        counts.push(
            objects.trace()[before..]
                .iter()
                .filter(|(request, _)| {
                    matches!(request.operation, Operation::Get | Operation::RangeRead)
                        && request.key.contains(prefix)
                        && !request.key.ends_with("NAMESPACE")
                })
                .count(),
        );
    }
    assert_rows(&engine, 6)?;
    engine.shutdown(TIMEOUT)?;
    Ok(counts)
}

#[test]
fn should_download_a_sealed_segment_at_most_once_when_a_strict_commit_publishes_it(
) -> MidgeResult<()> {
    // Arrange: the simulated provider gives no upload receipt, so proving the
    // upload takes one readback.
    let prefix = "wal/";

    // Act
    let reads = reads_per_strict_commit(prefix)?;

    // Assert
    assert!(reads.iter().all(|&count| count <= 1), "{reads:?}");
    Ok(())
}

#[test]
fn should_not_reread_selected_history_pages_when_a_writer_appends_a_segment() -> MidgeResult<()> {
    // Arrange: a new page is read twice, once to prove its upload and once to
    // verify it before it is selected.
    let prefix = "HISTORY-";

    // Act
    let reads = reads_per_strict_commit(prefix)?;

    // Assert
    assert!(reads.iter().all(|&count| count <= 2), "{reads:?}");
    Ok(())
}

#[test]
fn should_delete_the_uploaded_table_when_its_flush_cannot_check_the_wal() -> MidgeResult<()> {
    use cntryl_midge_storage::object_store::{Failure, Fate};

    // Arrange: the table can be uploaded and checked, but the log cannot.
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    put(&engine, 0, WriteOptions::strict())?;
    let segments = keys_under(&objects, "wal/");
    let (prefix, _) = segments[0].split_once("wal/").expect("segment key");
    objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec![format!("{prefix}wal/")],
        operations: vec![Operation::Head, Operation::RangeRead],
    });
    let before = objects.trace().len();
    let attempts = |operation: Operation, part: &str| {
        objects.trace()[before..]
            .iter()
            .filter(|(request, _)| request.operation == operation && request.key.contains(part))
            .count()
    };
    let tables = || keys_under(&objects, "sst/");

    // Act
    let family = engine.get_column_family("default").expect("default family");
    let deleted = std::thread::scope(|scope| {
        let flush = scope.spawn(|| engine.flush_cf(&family));
        let deleted = settles(|| attempts(Operation::Delete, "sst/") > 0 && tables().is_empty());
        objects.set_schedule(Schedule::Eager);
        let _ = flush.join().expect("flush thread");
        deleted
    });
    flush_default(&engine)?;

    // Assert
    assert!(deleted, "{:#?}", tables());
    assert!(attempts(Operation::Put, "sst/") > 0);
    assert_eq!(tables().len(), 1, "{:#?}", tables());
    assert_rows(&engine, 1)?;
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_delete_the_uploaded_table_when_its_publication_is_refused() -> MidgeResult<()> {
    use cntryl_midge_storage::object_store::{Failure, Fate};

    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    put(&engine, 0, WriteOptions::strict())?;
    let manifest = keys_under(&objects, "MANIFEST-");
    let (prefix, _) = manifest[0].split_once("MANIFEST-").expect("manifest key");
    objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec![format!("{prefix}MANIFEST-")],
        operations: vec![Operation::Put],
    });
    let family = engine.get_column_family("default").expect("default family");

    // Act
    let refused = (0..3).all(|_| engine.flush_cf(&family).is_err());
    let left = settles(|| keys_under(&objects, "sst/").is_empty());
    objects.set_schedule(Schedule::Eager);
    flush_default(&engine)?;

    // Assert
    assert!(
        refused && left,
        "{refused} {:#?}",
        keys_under(&objects, "sst/")
    );
    assert_eq!(keys_under(&objects, "sst/").len(), 1);
    assert_rows(&engine, 1)?;
    engine.shutdown(TIMEOUT)
}

/// Refuse every read of an uploaded SST, as a bucket policy can.
fn refuse_table_checks(objects: &SimulatedObjectStore) {
    use Operation::{Get, Head, RangeRead};
    refuse_on_tables(objects, vec![Head, Get, RangeRead]);
}

fn refuse_on_tables(objects: &SimulatedObjectStore, operations: Vec<Operation>) {
    use cntryl_midge_storage::object_store::{Failure, Fate};

    let manifest = keys_under(objects, "MANIFEST-");
    let (prefix, _) = manifest[0].split_once("MANIFEST-").expect("manifest key");
    objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec![format!("{prefix}sst/")],
        operations,
    });
}

/// Write 2 MiB and flush it. Returns what this downloaded from `part` and how
/// much the tables hold.
fn bytes_read_by_a_flush(objects: &SimulatedObjectStore, part: &str) -> MidgeResult<(u64, u64)> {
    let directory = tempfile::tempdir()?;
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    let family = engine.get_column_family("default").expect("default family");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    let mut noise = 1_u64;
    for key in 0..512_u32 {
        // Values that do not compress.
        let value = (0..512).flat_map(|_| {
            noise ^= noise << 13;
            noise ^= noise >> 7;
            noise ^= noise << 17;
            noise.to_le_bytes()
        });
        tx.put(key.to_be_bytes().to_vec(), value.collect(), None)?;
    }
    tx.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let read = objects.bytes_read_from(part);
    let tables = keys_under(objects, "sst/");
    let stored = tables.iter().filter_map(|key| objects.object(key));
    let stored = stored.map(|bytes| bytes.len() as u64).sum();
    engine.shutdown(TIMEOUT)?;
    Ok((read, stored))
}

#[test]
fn should_flush_without_downloading_the_table_when_the_provider_sends_a_receipt() -> MidgeResult<()>
{
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    objects.send_receipts();

    // Act
    let (read, stored) = bytes_read_by_a_flush(&objects, "sst/")?;

    // Assert: opening the table for readers needs its index.
    assert!(stored > 2 * 1024 * 1024, "{stored}");
    assert!(read < stored / 8, "{read} of {stored}");
    Ok(())
}

#[test]
fn should_not_download_the_log_when_the_writer_that_wrote_it_flushes() -> MidgeResult<()> {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    objects.send_receipts();

    // Act
    let (read, stored) = bytes_read_by_a_flush(&objects, "wal/")?;

    // Assert: history pages are small, and a segment holds every row.
    assert!(read < stored / 8, "{read} of {stored}");
    Ok(())
}

#[test]
fn should_not_publish_a_table_when_the_provider_refuses_to_read_it() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    objects.send_receipts();
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    put(&engine, 0, WriteOptions::strict())?;
    refuse_on_tables(&objects, vec![Operation::Get, Operation::RangeRead]);

    // Act
    let refused = flush_default(&engine);
    objects.set_schedule(Schedule::Eager);
    let recovered = flush_default(&engine);

    // Assert
    assert!(refused.is_err());
    assert!(recovered.is_ok(), "{recovered:?} after {refused:?}");
    put(&engine, 1, WriteOptions::strict())?;
    assert_rows(&engine, 2)?;
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_download_the_table_once_when_the_provider_sends_no_receipt() -> MidgeResult<()> {
    // Arrange
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);

    // Act
    let (read, stored) = bytes_read_by_a_flush(&objects, "sst/")?;

    // Assert
    assert!(stored > 2 * 1024 * 1024, "{stored}");
    assert!(
        (stored..stored + stored / 8).contains(&read),
        "{read} of {stored}"
    );
    Ok(())
}

#[test]
fn should_leave_at_most_one_table_when_its_check_keeps_being_refused() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    put(&engine, 0, WriteOptions::strict())?;
    let family = engine.get_column_family("default").expect("default family");
    refuse_table_checks(&objects);

    // Act
    let refused = (0..4).all(|_| engine.flush_cf(&family).is_err());
    let left = keys_under(&objects, "sst/");
    objects.set_schedule(Schedule::Eager);
    flush_default(&engine)?;

    // Assert: the next attempt deletes the unchecked table first.
    assert!(refused);
    assert!(left.len() <= 1, "{left:#?}");
    assert_eq!(keys_under(&objects, "sst/").len(), 1);
    assert_rows(&engine, 1)?;
    engine.shutdown(TIMEOUT)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_delete_the_unchecked_output_when_a_compaction_runs_again() -> MidgeResult<()> {
    // Arrange: checks fail from the upload of each output on.
    let _failpoints = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    for _ in 0..2 {
        put(&engine, 0, WriteOptions::strict())?;
        put(&engine, 1, WriteOptions::strict())?;
        flush_default(&engine)?;
    }
    let inputs = keys_under(&objects, "sst/").len();
    let store = objects.clone();
    // Tests that run beside this one reach the failpoint too, even while it is
    // being removed.
    let refusing = std::sync::Arc::new(std::sync::Mutex::new(true));
    let armed = refusing.clone();
    fail::cfg_callback("midge::cloud::inject_fail_sst_upload", move || {
        let armed = armed.lock().expect("armed");
        if *armed {
            refuse_table_checks(&store);
        }
    })
    .expect("refuse the output's check");

    // Act
    let refused = (0..3).all(|_| {
        objects.set_schedule(Schedule::Eager);
        engine.compact_all().is_err()
    });
    let left = keys_under(&objects, "sst/");
    *refusing.lock().expect("armed") = false;
    fail::remove("midge::cloud::inject_fail_sst_upload");
    objects.set_schedule(Schedule::Eager);
    engine.compact_all()?;
    let settled = settles(|| keys_under(&objects, "sst/").len() == 1);

    // Assert
    assert!(refused);
    assert!(left.len() <= inputs + 1, "{left:#?}");
    assert!(settled, "{:#?}", keys_under(&objects, "sst/"));
    assert_rows(&engine, 2)?;
    engine.shutdown(TIMEOUT)
}

#[test]
fn should_resume_writes_when_the_provider_accepts_publishing_again() -> MidgeResult<()> {
    use cntryl_midge_storage::object_store::{Failure, Fate};

    // Arrange: uploads are refused long enough for the waits to grow.
    let directory = tempfile::tempdir()?;
    let objects = SimulatedObjectStore::versioned(Schedule::Eager);
    let clock = SimulatedClock::new();
    let mut engine = open_writer(directory.path(), &objects.process(), &clock)?;
    put(&engine, 0, WriteOptions::strict())?;
    let roots = keys_under(&objects, "roots/");
    let (prefix, _) = roots[0].split_once("roots/").expect("root key");
    objects.set_schedule(Schedule::Seeded {
        seed: 1,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec![format!("{prefix}roots/")],
        operations: vec![Operation::Put],
    });

    // Act
    let waited = std::thread::scope(|scope| {
        let strict = scope.spawn(|| {
            let started = std::time::Instant::now();
            put(&engine, 1, WriteOptions::strict()).map(|()| started.elapsed())
        });
        std::thread::sleep(Duration::from_secs(3));
        objects.set_schedule(Schedule::Eager);
        strict.join().expect("strict commit")
    })?;

    // Assert: a waiting caller is served within the shorter limit.
    assert!(waited < Duration::from_secs(12), "{waited:?}");
    assert_rows(&engine, 2)?;
    engine.shutdown(TIMEOUT)
}
