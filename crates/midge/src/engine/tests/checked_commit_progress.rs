//! A commit must finish while other clients keep writing.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

fn open(directory: &std::path::Path) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(directory)
            .memory_budget(crate::MemoryBudget::Bytes(1024 * 1024 * 1024))
            .transaction_memory_pool_size_for_testing(1024 * 1024)
            // Long enough that only a commit without progress runs into them.
            .storage_io_timeout_for_testing(Duration::from_mins(1))
            .runtime_response_timeout_for_testing(Duration::from_mins(2))
            .build()?,
    )
}

fn put(engine: &Engine, family: u32, key: Vec<u8>) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    write.put(key, b"value".to_vec(), None)?;
    write.commit(WriteOptions::best_effort())?;
    Ok(())
}

/// Runs `commit` while a client overwrites small keys in `busy`, waiting
/// `pause` after every commit.
fn with_steady_writes<T>(
    engine: &Engine,
    busy: u32,
    pause: Duration,
    commit: impl FnOnce() -> T,
) -> T {
    let stop = AtomicBool::new(false);
    let written = AtomicU64::new(0);
    std::thread::scope(|threads| {
        let writer = threads.spawn(|| -> MidgeResult<()> {
            let mut index = 0u32;
            while !stop.load(Ordering::Relaxed) {
                index = (index + 1) % 512;
                put(engine, busy, format!("busy-{index}").into_bytes())?;
                written.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(pause);
            }
            Ok(())
        });
        while written.load(Ordering::Relaxed) < 10 && !writer.is_finished() {
            std::thread::yield_now();
        }
        let result = commit();
        stop.store(true, Ordering::Relaxed);
        writer
            .join()
            .expect("the steady writer does not panic")
            .expect("every steady write is accepted");
        result
    })
}

const BULK_WRITES: u32 = 1024;

/// 4 MiB, well above the 1 MiB transaction pool.
fn bulk_write(engine: &Engine, family: u32, round: u8, checked: bool) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    for index in 0..BULK_WRITES {
        let mut key = vec![b'k', round];
        key.extend_from_slice(&index.to_be_bytes());
        if checked {
            write.insert(key, vec![round; 4096], None)?;
        } else {
            write.put(key, vec![round; 4096], None)?;
        }
    }
    write.commit(WriteOptions::best_effort())?;
    Ok(())
}

/// Commit a bulk write beside a client that writes to `busy_family`, or to the
/// bulk write's own family. Returns the result and the check's passes.
fn commit_beside_steady_writes(
    same_family: bool,
    checked: bool,
) -> MidgeResult<(MidgeResult<()>, u64)> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let bulk = engine.create_column_family("bulk")?;
    let other = engine.create_column_family("busy")?;
    put(&engine, bulk.id(), b"seed".to_vec())?;
    engine.flush_cf(&bulk)?;
    let passes = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&passes);
    fail::cfg_callback(
        "midge::validation::before_spill_snapshot_reads",
        move || {
            count.fetch_add(1, Ordering::Relaxed);
        },
    )
    .expect("count validation passes");

    let busy = if same_family { bulk.id() } else { other.id() };
    let result = with_steady_writes(&engine, busy, Duration::from_millis(2), || {
        bulk_write(&engine, bulk.id(), 1, checked)
    });
    let passes = passes.load(Ordering::Relaxed);

    if result.is_ok() {
        let read = engine.begin_tx(bulk.id(), TransactionMode::ReadOnly)?;
        let mut last = vec![b'k', 1];
        last.extend_from_slice(&(BULK_WRITES - 1).to_be_bytes());
        assert_eq!(read.get(&last)?.map(|value| value.len()), Some(4096));
    }
    engine.shutdown(Duration::from_secs(20))?;
    Ok((result, passes))
}

#[test]
fn should_commit_spilled_writes_when_another_family_keeps_writing() -> MidgeResult<()> {
    // Arrange: the bulk writes are plain, so nothing has to be checked.
    let (same_family, checked) = (false, false);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert_eq!(passes, 0, "a plain write needs no check");
    Ok(())
}

#[test]
fn should_commit_spilled_inserts_when_another_family_keeps_writing() -> MidgeResult<()> {
    // Arrange
    let (same_family, checked) = (false, true);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert_eq!(passes, 1, "another family does not restart the check");
    Ok(())
}

#[test]
fn should_commit_spilled_inserts_when_their_own_family_keeps_writing() -> MidgeResult<()> {
    // Arrange
    let (same_family, checked) = (true, true);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert: writes to the family wait at the latest during the fourth pass.
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert!(passes <= 5, "the check restarted {passes} times");
    Ok(())
}
