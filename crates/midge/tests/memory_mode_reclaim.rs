//! Memory mode frees deleted keys (#1588).
//!
//! An in-memory database never flushes, so memory held by deleted, range
//! deleted or expired keys comes back only when the runtime copies the live
//! rows into a new memtable. Each test uses a 1 MiB flush threshold, which
//! makes the memtable hard limit 2 MiB.

use cntryl_midge::{
    Clock, ConflictPolicy, Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, Transaction,
    TransactionMode, WriteOptions,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const THRESHOLD: usize = 1024 * 1024;
const VALUE: [u8; 128] = [7; 128];
const BATCH: u32 = 100;
/// Rounds of `BATCH` rows: more than five times the hard limit in total.
const SEVERAL_BUDGETS: u32 = 400;
/// Rounds whose deletes nearly fill the memtable.
const DEAD_BEFORE: u32 = 120;
/// Up to here the writes fit only if those deletes are freed: about 60 more
/// rounds fit then, and about 7 while an open transaction holds the old table.
const NEEDS_REBUILD: u32 = 160;

struct ManualClock(AtomicU64);

impl Clock for ManualClock {
    fn now_millis(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn open_with(clock: Option<Arc<ManualClock>>) -> MidgeResult<Engine> {
    let mut builder = OpenOptions::in_memory()
        .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
        .with_memtable_size_limit(THRESHOLD)
        .memtable_flush_threshold_for_testing(THRESHOLD);
    if let Some(clock) = clock {
        builder = builder.ttl_clock(clock);
    }
    Engine::open(builder.build()?)
}

fn open() -> MidgeResult<Engine> {
    open_with(None)
}

fn commit(
    engine: &Engine,
    stage: impl FnOnce(&mut Transaction) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    stage(&mut tx)?;
    tx.commit(WriteOptions::best_effort())?;
    Ok(())
}

fn key(prefix: &str, round: u32, row: u32) -> Vec<u8> {
    format!("{prefix}-{round:06}-{row:04}").into_bytes()
}

fn put_round(engine: &Engine, round: u32, ttl_seconds: Option<u64>) -> MidgeResult<()> {
    commit(engine, |tx| {
        (0..BATCH).try_for_each(|row| tx.put(key("churn", round, row), VALUE.to_vec(), ttl_seconds))
    })
}

fn delete_round(engine: &Engine, round: u32) -> MidgeResult<()> {
    commit(engine, |tx| {
        (0..BATCH).try_for_each(|row| tx.delete(key("churn", round, row)))
    })
}

fn churn(engine: &Engine, rounds: std::ops::Range<u32>) -> MidgeResult<()> {
    for round in rounds {
        put_round(engine, round, None)?;
        delete_round(engine, round)?;
    }
    Ok(())
}

/// Write and delete new keys until the engine refuses, which it must do while
/// an open snapshot keeps the deletes.
fn churn_until_refused(engine: &Engine, from: u32) -> u32 {
    for round in from..from + SEVERAL_BUDGETS {
        if let Err(error) = churn(engine, round..round + 1) {
            assert!(is_memory_pressure(&error), "{error:?}");
            return round + 1;
        }
    }
    panic!("several budgets were accepted while a snapshot kept every delete");
}

/// Small range deletes of nothing until not even one of them fits.
fn fill_with_range_deletes(engine: &Engine) {
    for _ in 0..100_000 {
        if let Err(error) = commit(engine, |tx| tx.delete_range(b"x".to_vec(), b"y".to_vec())) {
            assert!(is_memory_pressure(&error), "{error:?}");
            return;
        }
    }
    panic!("range deletes were accepted without limit while a snapshot was open");
}

fn is_memory_pressure(error: &MidgeError) -> bool {
    matches!(
        error,
        MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_)
    )
}

fn read(tx: &Transaction, key: &[u8]) -> MidgeResult<Option<Vec<u8>>> {
    Ok(tx.get(key)?.map(|value| value.to_vec()))
}

fn latest(engine: &Engine, key: &[u8]) -> MidgeResult<Option<Vec<u8>>> {
    read(&engine.begin_tx(0, TransactionMode::ReadOnly)?, key)
}

#[test]
fn should_keep_accepting_writes_when_new_keys_are_written_and_deleted_for_several_budgets(
) -> MidgeResult<()> {
    // Arrange
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"kept".to_vec(), b"live".to_vec(), None)
    })?;

    // Act
    churn(&engine, 0..SEVERAL_BUDGETS)?;

    // Assert
    assert_eq!(latest(&engine, b"kept")?, Some(b"live".to_vec()));
    assert_eq!(latest(&engine, &key("churn", 0, 0))?, None);
    Ok(())
}

#[test]
fn should_keep_a_deleted_value_visible_when_an_older_snapshot_is_open() -> MidgeResult<()> {
    // Arrange
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"kept".to_vec(), b"old".to_vec(), None)
    })?;
    let older = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    commit(&engine, |tx| tx.delete(b"kept".to_vec()))?;

    // Act
    let next = churn_until_refused(&engine, 0);
    let seen_under_pressure = read(&older, b"kept")?;
    drop(older);
    churn(&engine, next..next + SEVERAL_BUDGETS)?;

    // Assert
    assert_eq!(seen_under_pressure, Some(b"old".to_vec()));
    assert_eq!(latest(&engine, b"kept")?, None);
    Ok(())
}

#[test]
fn should_keep_a_snapshot_unchanged_when_the_memtable_is_rebuilt_after_it_was_taken(
) -> MidgeResult<()> {
    // Arrange: a reader between two stretches of garbage.
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"kept".to_vec(), b"old".to_vec(), None)
    })?;
    churn(&engine, 0..20)?;
    let reader = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    commit(&engine, |tx| {
        tx.put(b"kept".to_vec(), b"new".to_vec(), None)
    })?;

    // Act: the garbage from before the reader is enough to rebuild under it.
    let next = churn_until_refused(&engine, 20);
    let seen = read(&reader, b"kept")?;
    let current = latest(&engine, b"kept")?;
    drop(reader);
    churn(&engine, next..next + SEVERAL_BUDGETS)?;

    // Assert
    assert_eq!(seen, Some(b"old".to_vec()));
    assert_eq!(current, Some(b"new".to_vec()));
    assert_eq!(latest(&engine, b"kept")?, Some(b"new".to_vec()));
    Ok(())
}

#[test]
fn should_detect_a_write_conflict_when_the_delete_was_reclaimed() -> MidgeResult<()> {
    // Arrange: most of the budget is garbage older than the transaction, so
    // it is reclaimed while the transaction is open.
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"contended".to_vec(), b"v".to_vec(), None)
    })?;
    churn(&engine, 0..45)?;
    let mut late = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    late.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
    let mut asserting = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    asserting.assert_value(b"contended".to_vec(), Some(b"v".to_vec()))?;
    commit(&engine, |tx| tx.delete(b"contended".to_vec()))?;
    churn(&engine, 45..65)?;

    // Act
    late.put(b"contended".to_vec(), b"late".to_vec(), None)?;
    let conflict = late.commit(WriteOptions::best_effort());
    asserting.put(b"other".to_vec(), b"x".to_vec(), None)?;
    let assertion = asserting.commit(WriteOptions::best_effort());

    // Assert
    assert!(
        matches!(conflict, Err(MidgeError::WriteConflict(_))),
        "{conflict:?}"
    );
    assert!(
        matches!(assertion, Err(MidgeError::WriteConflict(_))),
        "{assertion:?}"
    );
    churn(&engine, 65..65 + SEVERAL_BUDGETS)?;
    assert_eq!(latest(&engine, b"contended")?, None);
    Ok(())
}

#[test]
fn should_keep_range_deletes_effective_when_keys_are_reclaimed() -> MidgeResult<()> {
    // Arrange
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"kept".to_vec(), b"live".to_vec(), None)?;
        tx.put(b"churn-gone".to_vec(), b"v".to_vec(), None)
    })?;

    // Act: only range deletes remove the rows.
    for round in 0..SEVERAL_BUDGETS {
        put_round(&engine, round, None)?;
        commit(&engine, |tx| {
            tx.delete_range(b"churn-".to_vec(), b"churn.".to_vec())
        })?;
    }
    commit(&engine, |tx| {
        tx.put(b"churn-back".to_vec(), b"again".to_vec(), None)
    })?;

    // Assert
    assert_eq!(latest(&engine, b"kept")?, Some(b"live".to_vec()));
    assert_eq!(latest(&engine, b"churn-gone")?, None);
    assert_eq!(latest(&engine, &key("churn", 0, 0))?, None);
    assert_eq!(latest(&engine, b"churn-back")?, Some(b"again".to_vec()));
    Ok(())
}

#[test]
fn should_accept_a_range_delete_when_the_memtable_is_full_of_deleted_keys() -> MidgeResult<()> {
    // Arrange
    let engine = open()?;
    let older = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let refused = (0..SEVERAL_BUDGETS).find_map(|round| delete_round(&engine, round).err());
    assert!(refused.is_some_and(|error| is_memory_pressure(&error)));
    fill_with_range_deletes(&engine);
    drop(older);

    // Act
    let accepted = commit(&engine, |tx| {
        tx.delete_range(b"churn-".to_vec(), b"churn.".to_vec())
    });

    // Assert
    assert!(accepted.is_ok(), "{accepted:?}");
    assert_eq!(latest(&engine, &key("churn", 0, 0))?, None);
    Ok(())
}

#[test]
fn should_keep_accepting_writes_when_rows_expire_for_several_budgets() -> MidgeResult<()> {
    // Arrange
    let clock = Arc::new(ManualClock(AtomicU64::new(1_000)));
    let engine = open_with(Some(Arc::clone(&clock)))?;
    put_round(&engine, 0, Some(1))?;
    let before_expiry = engine.begin_tx(0, TransactionMode::ReadOnly)?;

    // Act
    clock.0.fetch_add(2_000, Ordering::SeqCst);
    let seen = read(&before_expiry, &key("churn", 0, 0))?;
    drop(before_expiry);
    for round in 1..SEVERAL_BUDGETS {
        put_round(&engine, round, Some(1))?;
        clock.0.fetch_add(2_000, Ordering::SeqCst);
    }

    // Assert
    assert_eq!(seen, Some(VALUE.to_vec()));
    assert_eq!(latest(&engine, &key("churn", 1, 0))?, None);
    Ok(())
}

/// A caller that waits for room before it commits holds its transaction open
/// meanwhile. That transaction must not be what keeps the memory short (#1599).
#[test]
fn should_report_room_when_the_waiting_caller_holds_an_open_transaction() -> MidgeResult<()> {
    // Arrange
    let engine = open()?;

    // Act
    for round in 0..SEVERAL_BUDGETS {
        for delete in [false, true] {
            let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
            for row in 0..BATCH {
                if delete {
                    tx.delete(key("churn", round, row))?;
                } else {
                    tx.put(key("churn", round, row), VALUE.to_vec(), None)?;
                }
            }
            let clear = engine.wait_for_write_stall_clear(0, std::time::Duration::from_secs(5))?;

            // Assert
            assert!(clear, "round {round}, delete {delete}: no room reported");
            tx.commit(WriteOptions::best_effort())?;
        }
    }
    Ok(())
}

/// An open transaction moves to the copy, so the copy must keep a row that
/// expired only after the transaction fixed its read time.
#[test]
fn should_keep_rows_an_open_transaction_sees_when_they_expire_before_the_rebuild() -> MidgeResult<()>
{
    // Arrange: dead rows make a rebuild worthwhile before the reader opens.
    let clock = Arc::new(ManualClock(AtomicU64::new(1_000_000)));
    let engine = open_with(Some(Arc::clone(&clock)))?;
    commit(&engine, |tx| {
        tx.put(b"short".to_vec(), b"value".to_vec(), Some(10))
    })?;
    churn(&engine, 0..DEAD_BEFORE)?;
    let reader = engine.begin_tx(0, TransactionMode::ReadOnly)?;

    // Act: the row expires, then writes need the memory of the dead rows.
    clock.0.fetch_add(60_000, Ordering::SeqCst);
    churn(&engine, DEAD_BEFORE..NEEDS_REBUILD)?;

    // Assert
    assert_eq!(read(&reader, b"short")?, Some(b"value".to_vec()));
    assert_eq!(latest(&engine, b"short")?, None);
    Ok(())
}

#[test]
fn should_still_find_a_conflict_when_the_open_transaction_moved_to_the_copy() -> MidgeResult<()> {
    // Arrange
    let engine = open()?;
    commit(&engine, |tx| {
        tx.put(b"contested".to_vec(), b"old".to_vec(), None)
    })?;
    churn(&engine, 0..DEAD_BEFORE)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
    tx.put(b"contested".to_vec(), b"mine".to_vec(), None)?;

    // Act: another writer wins, then writes need the memory of the dead rows.
    commit(&engine, |tx| tx.delete(b"contested".to_vec()))?;
    churn(&engine, DEAD_BEFORE..NEEDS_REBUILD)?;

    // Assert
    assert_eq!(read(&tx, b"contested")?, Some(b"mine".to_vec()));
    let error = tx
        .commit(WriteOptions::best_effort())
        .expect_err("the other writer committed first");
    // Not the refusal for dropped history: the copy still holds the delete.
    assert!(
        matches!(&error, MidgeError::WriteConflict(message) if !message.contains("reclaimed history")),
        "{error:?}"
    );
    assert_eq!(latest(&engine, b"contested")?, None);
    Ok(())
}
