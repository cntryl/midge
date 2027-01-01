//! A WAL upload shares its memory with transactions and memtables. A passing
//! shortage must delay writes, not stop the WAL until a reopen (#1601).
use cntryl_midge::__internal::simulation::{
    Failure, Fate, Operation, Schedule, SimulatedClock, SimulatedObjectStore,
};
use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, Engine, MemoryBudget, MidgeError, MidgeResult,
    OpenOptions, TransactionMode, WriteOptions, WriteStallReason,
};
use std::path::Path;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    mpsc, Arc, Mutex,
};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);
const UPLOAD: &str = "midge::cloud::before_wal_upload";
const ROW: usize = 512 * 1024;

fn open(cache: &std::path::Path) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::cloud_simulated(cache, "bucket", "wal-upload-memory")
            .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
            .lease_ttl(Duration::from_secs(17))
            .build()?,
    )
}

fn commit_row(engine: &Engine, family: u32, key: u32) -> MidgeResult<()> {
    commit_row_with(engine, family, key, WriteOptions::buffered())
}

fn commit_row_with(
    engine: &Engine,
    family: u32,
    key: u32,
    options: WriteOptions,
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(key.to_be_bytes().to_vec(), vec![7; ROW], None)?;
    tx.commit(options)
}

/// Commit as a client does: a refusal for room waits for room.
fn commit_when_room(engine: &Engine, family: u32, key: u32) -> MidgeResult<()> {
    let give_up = Instant::now() + WAIT;
    loop {
        match commit_row(engine, family, key) {
            Err(MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_))
                if Instant::now() < give_up =>
            {
                engine.wait_for_write_stall_clear(family, Duration::from_millis(50))?;
            }
            result => return result,
        }
    }
}

fn assert_rows(engine: &Engine, family: u32, rows: u32) -> MidgeResult<()> {
    let read = engine.begin_tx(family, TransactionMode::ReadOnly)?;
    for key in 0..rows {
        let found = read.get(&key.to_be_bytes())?;
        assert_eq!(found.map(|row| row.len()), Some(ROW), "row {key}");
    }
    Ok(())
}

/// Hold the first upload until the returned gate is opened or dropped.
fn hold_first_upload() -> (mpsc::Receiver<()>, mpsc::SyncSender<()>) {
    let (reached, upload) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::sync_channel::<()>(1);
    let gate = Mutex::new(Some(gate));
    fail::cfg_callback(UPLOAD, move || {
        if let Some(gate) = gate.lock().unwrap().take() {
            reached.send(()).unwrap();
            let _ = gate.recv_timeout(WAIT);
        }
    })
    .unwrap();
    (upload, release)
}

struct Cloud {
    store: SimulatedObjectStore,
    clock: SimulatedClock,
}

impl Cloud {
    fn new() -> Self {
        Self {
            store: SimulatedObjectStore::versioned(Schedule::Eager),
            clock: SimulatedClock::new(),
        }
    }

    fn open(&self, cache: &Path, process: &SimulatedObjectStore) -> MidgeResult<Engine> {
        self.open_with(cache, process, Duration::from_secs(30))
    }

    fn open_with(
        &self,
        cache: &Path,
        process: &SimulatedObjectStore,
        storage_io_timeout: Duration,
    ) -> MidgeResult<Engine> {
        let location = CloudStorageLocation::new(
            CloudProviderConfig::aws_s3_static("bucket", "us-east-1", "access", "secret"),
            "upload/",
        );
        Engine::open(
            OpenOptions::cloud(cache, location)
                .object_store_for_testing(Arc::new(process.clone()))
                .lease_clock_for_testing(Arc::new(self.clock.clone()))
                .lease_ttl(Duration::from_mins(10))
                .storage_io_timeout(storage_io_timeout)
                .shutdown_cloud_drain_timeout_for_testing(WAIT)
                .memory_budget(MemoryBudget::Bytes(32 * 1024 * 1024))
                .build()?,
        )
    }

    fn wal_uploads(&self) -> usize {
        self.store
            .trace()
            .iter()
            .filter(|(id, _)| id.operation == Operation::Put && id.key.contains("/wal/"))
            .count()
    }

    /// Commit rows while the first upload is held, so that later segments
    /// have to wait behind it.
    fn write_behind_a_held_upload(&self, engine: &Engine) -> MidgeResult<mpsc::SyncSender<()>> {
        let (upload, release) = hold_first_upload();
        let family = engine.get_column_family("default").unwrap().id();
        commit_row(engine, family, 0)?;
        upload.recv_timeout(WAIT).expect("the first upload starts");
        // The last segment stays open, and only a synced one survives a crash.
        for row in 1..WAITING_ROWS {
            commit_row_with(
                engine,
                family,
                row,
                WriteOptions::cache_synced_for_testing(),
            )?;
        }
        Ok(release)
    }
}

/// Enough rows for more than two segments at a 32 MiB budget.
const WAITING_ROWS: u32 = 12;

fn present_rows(engine: &Engine) -> MidgeResult<Vec<u32>> {
    let family = engine.get_column_family("default").unwrap().id();
    let read = engine.begin_tx(family, TransactionMode::ReadOnly)?;
    let mut present = Vec::new();
    for key in 0..WAITING_ROWS {
        if read.get(&key.to_be_bytes())?.is_some() {
            present.push(key);
        }
    }
    Ok(present)
}

#[test]
fn should_publish_every_waiting_segment_when_shutdown_drains_the_log() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let (cache, fresh) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let cloud = Cloud::new();
    let mut engine = cloud.open(cache.path(), &cloud.store)?;
    let release = cloud.write_behind_a_held_upload(&engine)?;
    let held = cloud.wal_uploads();

    // Act
    release.send(()).unwrap();
    engine.shutdown(WAIT)?;
    drop(engine);
    let mut successor = cloud.open(fresh.path(), &cloud.store)?;

    // Assert
    assert_eq!(held, 0, "the first upload was held");
    assert!(cloud.wal_uploads() >= 3, "{}", cloud.wal_uploads());
    assert_eq!(
        present_rows(&successor)?,
        (0..WAITING_ROWS).collect::<Vec<_>>()
    );
    successor.shutdown(WAIT)
}

#[test]
fn should_confirm_each_commit_when_its_waiting_segment_is_published() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let mut engine = cloud.open(cache.path(), &cloud.store)?;
    let release = cloud.write_behind_a_held_upload(&engine)?;
    let family = engine.get_column_family("default").unwrap().id();
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(b"last".to_vec(), b"row".to_vec(), None)?;
    let last = tx.commit_with_sequence(WriteOptions::buffered())?;

    // Act
    let early = engine.wait_cloud_durable(last, Duration::from_millis(200))?;
    release.send(()).unwrap();
    let confirmed = engine.wait_cloud_durable(last, WAIT)?;

    // Assert
    assert!(!early, "the log is still held");
    assert!(confirmed);
    assert!(engine.cloud_durable_sequence()? >= last);
    fail::remove(UPLOAD);
    engine.shutdown(WAIT)
}

#[test]
fn should_keep_every_row_when_the_process_crashes_with_waiting_segments() -> MidgeResult<()> {
    for keep_cache in [true, false] {
        // Arrange
        let scenario = fail::FailScenario::setup();
        let (cache, fresh) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let cloud = Cloud::new();
        let process = cloud.store.process();
        let mut engine = cloud.open(cache.path(), &process)?;
        let release = cloud.write_behind_a_held_upload(&engine)?;

        // Act
        process.process_crash();
        cloud.clock.advance(Duration::from_mins(20));
        release.send(()).unwrap();
        let closed = engine.shutdown(WAIT);
        drop(engine);
        fail::remove(UPLOAD);
        let path = if keep_cache { &cache } else { &fresh };
        let mut reopened = cloud.open(path.path(), &cloud.store)?;

        // Assert: the cache holds synced rows that the cloud never received.
        // Without it, only the published prefix exists, and nothing was.
        let expected = if keep_cache { WAITING_ROWS } else { 0 };
        assert!(closed.is_err(), "a crashed process cannot drain");
        assert_eq!(
            present_rows(&reopened)?,
            (0..expected).collect::<Vec<_>>(),
            "keep_cache={keep_cache}"
        );
        reopened.shutdown(WAIT)?;
        scenario.teardown();
    }
    Ok(())
}

/// One transaction can be larger than the memory that is kept free for
/// uploads. New rows must not take what its own upload still needs.
#[test]
fn should_pause_writes_when_a_transaction_outgrows_the_memory_kept_for_uploads() -> MidgeResult<()>
{
    const VALUE: usize = 256 * 1024;
    // Arrange: 31 MiB are kept for an upload, and a transaction can have 32.
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(cache.path(), "bucket", "large-transaction")
            .memory_budget(MemoryBudget::Bytes(512 * 1024 * 1024))
            .lease_ttl(Duration::from_secs(17))
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap().id();
    let (upload, release) = hold_first_upload();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");
    let values = u32::try_from((31 * 1024 * 1024 + VALUE) / VALUE).unwrap();
    let mut large = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    for value in 0..values {
        let key = [b"large".as_slice(), &value.to_be_bytes()].concat();
        large.put(key, vec![7; VALUE], None)?;
    }
    large.commit(WriteOptions::buffered())?;

    // Act
    let give_up = Instant::now() + WAIT;
    let refused = loop {
        match commit_row(&engine, family, 1) {
            Ok(()) if Instant::now() < give_up => std::thread::sleep(Duration::from_millis(5)),
            result => break result,
        }
    };
    release.send(()).unwrap();
    commit_when_room(&engine, family, 2)?;

    // Assert
    assert!(
        matches!(&refused, Err(MidgeError::WriteStall(stall))
            if stall.reason() == WriteStallReason::CloudWal),
        "{refused:?}"
    );
    let read = engine.begin_tx(family, TransactionMode::ReadOnly)?;
    for value in 0..values {
        let key = [b"large".as_slice(), &value.to_be_bytes()].concat();
        assert_eq!(read.get(&key)?.map(|found| found.len()), Some(VALUE));
    }
    drop(read);
    fail::remove(UPLOAD);
    engine.shutdown(WAIT)
}

/// A flush gives memory back, so it must not need any that open
/// transactions and unflushed rows can take.
#[test]
fn should_accept_writes_when_open_transactions_hold_the_memory_a_flush_needs() -> MidgeResult<()> {
    // Arrange: nothing can flush before the first upload ends.
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let mut engine = open(cache.path())?;
    let family = engine.get_column_family("default").unwrap().id();
    let (upload, release) = hold_first_upload();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");
    let mut rows = 1;
    while commit_row(&engine, family, rows).is_ok() {
        rows += 1;
    }
    let mut holder = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    let mut staged = 0_u32;
    while holder
        .put(
            [b"held".as_slice(), &staged.to_be_bytes()].concat(),
            vec![7; 16 * 1024],
            None,
        )
        .is_ok()
    {
        staged += 1;
    }

    // Act
    release.send(()).unwrap();
    for _ in 0..4 {
        commit_when_room(&engine, family, rows)?;
        rows += 1;
    }

    // Assert
    assert!(staged > 0);
    drop(holder);
    assert_rows(&engine, family, rows)?;
    fail::remove(UPLOAD);
    engine.shutdown(WAIT)
}

/// Every segment must fit the memory that is kept free for uploads,
/// also when many callers commit large transactions at once.
#[test]
fn should_keep_segments_uploadable_when_many_callers_commit_behind_a_slow_upload() -> MidgeResult<()>
{
    const CALLERS: u32 = 8;
    const ROWS: u32 = 6;
    // An eighth of the budget is kept for the WAL, less the request's own.
    const UPLOADABLE: usize = 3 * 1024 * 1024;
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let mut engine = cloud.open(cache.path(), &cloud.store)?;
    let family = engine.get_column_family("default").unwrap().id();
    // Keep every uploaded segment for the assertion.
    cloud.store.set_schedule(Schedule::Seeded {
        seed: 7,
        fates: vec![Fate::FailBefore(Failure::Server)],
        scope: vec!["upload/wal/".into()],
        operations: vec![Operation::Delete],
    });
    let (upload, release) = hold_first_upload();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");

    // Act
    let started = std::sync::Barrier::new(CALLERS as usize + 1);
    std::thread::scope(|scope| {
        let callers: Vec<_> = (0..CALLERS)
            .map(|caller| {
                let (engine, started) = (&engine, &started);
                scope.spawn(move || {
                    let first = 1 + caller * ROWS;
                    let written = commit_when_room(engine, family, first);
                    started.wait();
                    written?;
                    (first + 1..first + ROWS)
                        .try_for_each(|row| commit_when_room(engine, family, row))
                })
            })
            .collect();
        started.wait();
        release.send(()).unwrap();
        callers
            .into_iter()
            .try_for_each(|caller| caller.join().unwrap())
    })?;
    assert_rows(&engine, family, 1 + CALLERS * ROWS)?;
    engine.shutdown(WAIT)?;

    // Assert
    let sizes: Vec<_> = cloud
        .store
        .keys()
        .into_iter()
        .filter(|key| key.contains("/wal/"))
        .filter_map(|key| Some(cloud.store.object(&key)?.len()))
        .collect();
    assert!(sizes.len() > 1, "{sizes:?}");
    assert!(sizes.iter().all(|size| *size <= UPLOADABLE), "{sizes:?}");
    Ok(())
}

#[test]
fn should_accept_writes_again_when_a_segment_grew_behind_a_slow_upload() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let mut engine = open(cache.path())?;
    let family = engine.get_column_family("default").unwrap().id();
    let (reached, upload) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::sync_channel::<()>(1);
    let gate = Mutex::new(gate);
    let first = AtomicU32::new(0);
    fail::cfg_callback(UPLOAD, move || {
        if first.fetch_add(1, Ordering::AcqRel) == 0 {
            reached.send(()).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WAIT);
        }
    })
    .unwrap();
    let mut rows = 0;
    commit_row(&engine, family, rows)?;
    rows += 1;
    upload.recv_timeout(WAIT).expect("the first upload starts");

    // Act
    // Fill every memtable that the budget allows into one unsealed segment.
    let refused = loop {
        match commit_row(&engine, family, rows) {
            Ok(()) => rows += 1,
            Err(error) => break error,
        }
        assert!(rows < 200, "the budget must refuse a write");
    };
    release.send(()).unwrap();
    for _ in 0..8 {
        commit_when_room(&engine, family, rows)?;
        rows += 1;
    }

    // Assert
    assert!(
        matches!(
            refused,
            MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_)
        ),
        "{refused:?}"
    );
    assert_rows(&engine, family, rows)?;
    fail::remove(UPLOAD);
    engine.shutdown(WAIT)
}

#[test]
fn should_reopen_with_every_row_when_a_segment_outgrew_the_upload_memory() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let mut engine = open(cache.path())?;
    let family = engine.get_column_family("default").unwrap().id();
    let (reached, upload) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::sync_channel::<()>(1);
    let gate = Mutex::new(gate);
    let first = AtomicU32::new(0);
    fail::cfg_callback(UPLOAD, move || {
        if first.fetch_add(1, Ordering::AcqRel) == 0 {
            reached.send(()).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WAIT);
        }
    })
    .unwrap();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");
    let mut rows = 1;
    while commit_row(&engine, family, rows).is_ok() {
        rows += 1;
        assert!(rows < 200, "the budget must refuse a write");
    }

    // Act
    release.send(()).unwrap();
    let closed = engine.shutdown(Duration::from_secs(5));
    drop(engine);
    fail::remove(UPLOAD);
    let give_up = Instant::now() + 3 * WAIT;
    let mut reopened = loop {
        match open(cache.path()) {
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < give_up => {
                std::thread::sleep(Duration::from_millis(50));
            }
            result => break result,
        }
    }
    .map_err(|error| MidgeError::Internal(format!("closed: {closed:?}; reopen: {error:?}")))?;

    // Assert
    let family = reopened.get_column_family("default").unwrap().id();
    assert_rows(&reopened, family, rows)?;
    reopened.shutdown(WAIT)
}

#[test]
fn should_publish_every_waiting_segment_when_together_they_outlast_one_storage_timeout(
) -> MidgeResult<()> {
    const TIMEOUT: Duration = Duration::from_secs(4);
    const CONTROL_WRITE: Duration = Duration::from_secs(1);
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let mut engine = cloud.open_with(cache.path(), &cloud.store, TIMEOUT)?;
    let family = engine.get_column_family("default").unwrap().id();
    let (upload, release) = hold_first_upload();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");
    let rows = 24;
    for row in 1..rows {
        commit_row(&engine, family, row)?;
    }
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(b"last".to_vec(), b"row".to_vec(), None)?;
    let last = tx.commit_with_sequence(WriteOptions::buffered())?;
    let before = cloud.wal_uploads();

    // Act
    cloud
        .store
        .delay_requests("upload/midge_primary_lease.json", CONTROL_WRITE);
    release.send(()).unwrap();
    let published = engine.wait_cloud_durable(last, WAIT * 3);
    let segments = cloud.wal_uploads() - before;
    cloud.store.delay_requests("upload/", Duration::ZERO);

    // Assert
    assert!(published?, "the waiting segments were never published");
    let waited = CONTROL_WRITE * u32::try_from(segments).unwrap();
    assert!(waited > TIMEOUT, "only {segments} segments waited");
    commit_when_room(&engine, family, rows)?;
    engine.shutdown(WAIT)
}

const SHORT_TIMEOUT: Duration = Duration::from_secs(2);

/// An engine with something to compact in a family of its own, and `rows`
/// waiting behind a held upload.
fn hold_upload_before_compaction(
    cache: &Path,
    cloud: &Cloud,
    rows: u32,
) -> MidgeResult<(Engine, mpsc::SyncSender<()>)> {
    let engine = cloud.open_with(cache, &cloud.store, SHORT_TIMEOUT)?;
    let compacted = engine.create_column_family("compacted")?;
    for version in 0..5_u8 {
        let mut tx = engine.begin_tx(compacted.id(), TransactionMode::ReadWrite)?;
        tx.put(b"key".to_vec(), vec![version], None)?;
        tx.commit(WriteOptions::cloud_strict())?;
        engine.flush_cf(&compacted)?;
    }
    let family = engine.get_column_family("default").unwrap().id();
    let (upload, release) = hold_first_upload();
    commit_row(&engine, family, 0)?;
    upload.recv_timeout(WAIT).expect("the first upload starts");
    for row in 1..rows {
        commit_row(&engine, family, row)?;
    }
    Ok((engine, release))
}

fn assert_still_writable(engine: &Engine, compacted: &MidgeResult<()>) -> MidgeResult<()> {
    assert!(
        !matches!(
            compacted,
            Err(MidgeError::OutcomeUnknown(_) | MidgeError::Fenced(_))
        ),
        "{compacted:?}"
    );
    let family = engine.get_column_family("default").unwrap().id();
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(b"after".to_vec(), b"row".to_vec(), None)?;
    let sequence = tx.commit_with_sequence(WriteOptions::cloud_async())?;
    assert!(engine.wait_cloud_durable(sequence, WAIT * 3)?);
    Ok(())
}

/// Every SST in the cache directory and in the object store.
fn stored_tables(cache: &Path, cloud: &Cloud) -> Vec<String> {
    let local = std::fs::read_dir(cache)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let mut tables: Vec<String> = local
        .chain(cloud.store.keys())
        .filter(|name| {
            Path::new(name)
                .extension()
                .is_some_and(|extension| extension.eq_ignore_ascii_case("sst"))
        })
        .collect();
    tables.sort_unstable();
    tables
}

#[test]
fn should_remove_the_outputs_when_a_compaction_never_gets_its_turn() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let (mut engine, release) = hold_upload_before_compaction(cache.path(), &cloud, 1)?;
    let before = stored_tables(cache.path(), &cloud);
    assert!(!before.is_empty());

    // Act: the first attempt is withdrawn from the queue, and the second
    // finds the queue still full.
    let attempts = [engine.compact_all(), engine.compact_all()];

    // Assert
    assert!(
        matches!(
            attempts,
            [Err(MidgeError::Timeout(_)), Err(MidgeError::Busy(_))]
        ),
        "{attempts:?}"
    );
    assert_eq!(stored_tables(cache.path(), &cloud), before);
    release.send(()).unwrap();
    assert_still_writable(&engine, &attempts[1])?;
    engine.compact_all()?;
    engine.shutdown(WAIT)
}

#[test]
fn should_accept_writes_when_a_compaction_times_out_behind_a_held_upload() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let (mut engine, release) = hold_upload_before_compaction(cache.path(), &cloud, 1)?;

    // Act: the compaction cannot be published before its deadline.
    let compacted = engine.compact_all();
    release.send(()).unwrap();

    // Assert
    assert_still_writable(&engine, &compacted)?;
    engine.shutdown(WAIT)
}

#[test]
fn should_publish_a_compaction_when_many_segments_are_still_waiting() -> MidgeResult<()> {
    // Arrange: the waiting segments together take much longer than a
    // compaction may wait.
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let cloud = Cloud::new();
    let (mut engine, release) = hold_upload_before_compaction(cache.path(), &cloud, 24)?;
    let before = cloud.wal_uploads();
    cloud
        .store
        .delay_requests("upload/wal/", Duration::from_millis(150));
    release.send(()).unwrap();
    let deadline = Instant::now() + WAIT;
    while cloud.wal_uploads() < before + 2 {
        assert!(Instant::now() < deadline, "the second upload never started");
        std::thread::sleep(Duration::from_millis(5));
    }

    // Act
    let compacted = engine.compact_all();

    // Assert
    compacted.as_ref().expect("compact between two segments");
    assert_still_writable(&engine, &compacted)?;
    cloud.store.delay_requests("upload/", Duration::ZERO);
    engine.shutdown(WAIT)
}
