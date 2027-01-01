//! A WAL upload shares its memory with transactions and memtables. A passing
//! shortage must delay writes, not stop the WAL until a reopen (#1601).
use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions,
};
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
    let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    tx.put(key.to_be_bytes().to_vec(), vec![7; ROW], None)?;
    tx.commit(WriteOptions::cloud_async())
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

#[test]
fn should_accept_writes_again_when_transactions_release_the_upload_memory() -> MidgeResult<()> {
    const BUSY_ATTEMPTS: u32 = 5;
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let cache = tempfile::tempdir()?;
    let mut engine = open(cache.path())?;
    let family = engine.get_column_family("default").unwrap().id();
    let (reached, upload) = mpsc::sync_channel(1);
    let (release, gate) = mpsc::sync_channel::<()>(1);
    let gate = Mutex::new(gate);
    let attempts = Arc::new(AtomicU32::new(0));
    let calls = attempts.clone();
    fail::cfg_callback(UPLOAD, move || {
        if calls.fetch_add(1, Ordering::AcqRel) == 0 {
            reached.send(()).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WAIT);
        }
    })
    .unwrap();
    let mut rows = 0;
    for _ in 0..4 {
        commit_row(&engine, family, rows)?;
        rows += 1;
    }
    upload.recv_timeout(WAIT).expect("the first upload starts");

    // Act
    let mut staged = Vec::new();
    for size in [1024 * 1024, 64 * 1024, 4 * 1024] {
        loop {
            let mut tx = engine.begin_tx(family, TransactionMode::ReadWrite)?;
            if tx.put(b"staged".to_vec(), vec![1; size], None).is_err() {
                break;
            }
            staged.push(tx);
        }
    }
    release.send(()).unwrap();
    let limit = Instant::now() + WAIT;
    while attempts.load(Ordering::Acquire) < BUSY_ATTEMPTS && Instant::now() < limit {
        std::thread::yield_now();
    }
    let busy = attempts.load(Ordering::Acquire);
    drop(staged);
    for _ in 0..8 {
        commit_when_room(&engine, family, rows)?;
        rows += 1;
    }

    // Assert
    assert!(
        busy >= BUSY_ATTEMPTS,
        "the shortage never reached the upload: {busy}"
    );
    assert_rows(&engine, family, rows)?;
    fail::remove(UPLOAD);
    engine.shutdown(WAIT)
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
