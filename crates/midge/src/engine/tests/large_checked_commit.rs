//! A checked commit must not get a smaller size limit from its family's SSTs
//! than the transaction pool that admitted it.

use super::*;

const LARGE_VALUE: usize = 9 * 1024 * 1024;
/// Enough entries that 512 bytes for each exceed the 8 MiB check budget.
const MANY_ENTRIES: u32 = 20_000;
const SMALL_POOL: usize = 8 * 1024 * 1024;

fn open(directory: &std::path::Path, transaction_pool: Option<usize>) -> MidgeResult<Engine> {
    let mut options =
        OpenOptions::local(directory).memory_budget(crate::MemoryBudget::Bytes(512 * 1024 * 1024));
    if let Some(bytes) = transaction_pool {
        options = options.transaction_memory_pool_size_for_testing(bytes);
    }
    Engine::open(options.build()?)
}

fn put(engine: &Engine, family: &ColumnFamilyHandle, key: &[u8]) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(key.to_vec(), b"small".to_vec(), None)?;
    write.commit(WriteOptions::strict())?;
    Ok(())
}

fn commit(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    fill: impl FnOnce(&mut Transaction) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    fill(&mut write)?;
    write.commit(WriteOptions::strict())?;
    Ok(())
}

/// Commit the same transaction to a family without an SST and, twice under
/// different keys, to one with an SST. No other work runs.
fn commit_beside_an_sst(
    transaction_pool: Option<usize>,
    fill: impl Fn(&mut Transaction, u8) -> MidgeResult<()>,
) -> MidgeResult<()> {
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path(), transaction_pool)?;
    let empty = engine.create_column_family("without-sst")?;
    let flushed = engine.create_column_family("with-sst")?;
    put(&engine, &flushed, b"seed")?;
    engine.flush_cf(&flushed)?;

    commit(&engine, &empty, |write| fill(write, 1))
        .expect("the engine accepts this commit when the family has no SST");
    let first = commit(&engine, &flushed, |write| fill(write, 1));
    let second = commit(&engine, &flushed, |write| fill(write, 2));

    assert!(
        first.is_ok() && second.is_ok(),
        "first: {first:?}; second: {second:?}"
    );
    engine.shutdown(Duration::from_secs(20))
}

fn numbered_key(round: u8, index: u32) -> Vec<u8> {
    let mut key = vec![b'n', round];
    key.extend_from_slice(&index.to_be_bytes());
    key
}

#[test]
fn should_commit_large_insert_when_family_has_an_sst() -> MidgeResult<()> {
    // Arrange
    let insert =
        |write: &mut Transaction, round| write.insert(vec![round], vec![7; LARGE_VALUE], None);

    // Act
    let result = commit_beside_an_sst(None, insert);

    // Assert
    result
}

#[test]
fn should_commit_large_conflict_checked_write_when_family_has_an_sst() -> MidgeResult<()> {
    // Arrange
    let checked_put = |write: &mut Transaction, round| {
        write.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
        write.put(vec![round], vec![7; LARGE_VALUE], None)
    };

    // Act
    let result = commit_beside_an_sst(None, checked_put);

    // Assert
    result
}

#[test]
fn should_commit_large_write_with_value_assertion_when_family_has_an_sst() -> MidgeResult<()> {
    // Arrange
    let asserted_put = |write: &mut Transaction, round| {
        write.assert_value(vec![round], None)?;
        write.put(vec![round], vec![7; LARGE_VALUE], None)
    };

    // Act
    let result = commit_beside_an_sst(None, asserted_put);

    // Assert
    result
}

#[test]
fn should_commit_many_small_inserts_when_family_has_an_sst() -> MidgeResult<()> {
    // Arrange: the count, not the payload, exceeds the check budget.
    let inserts = |write: &mut Transaction, round| {
        (0..MANY_ENTRIES)
            .try_for_each(|index| write.insert(numbered_key(round, index), vec![round], None))
    };

    // Act
    let result = commit_beside_an_sst(None, inserts);

    // Assert
    result
}

#[test]
fn should_commit_many_value_assertions_when_family_has_an_sst() -> MidgeResult<()> {
    // Arrange
    let assertions = |write: &mut Transaction, round| {
        (0..MANY_ENTRIES).try_for_each(|index| write.assert_value(numbered_key(round, index), None))
    };

    // Act
    let result = commit_beside_an_sst(None, assertions);

    // Assert
    result
}

#[test]
fn should_commit_spilled_write_with_many_value_assertions_when_family_has_an_sst() -> MidgeResult<()>
{
    // Arrange: the pool holds the assertions but not the values beside them.
    let pool = Some(SMALL_POOL);
    let spilled = |write: &mut Transaction, round| {
        for index in 0..MANY_ENTRIES {
            write.assert_value(numbered_key(round, index), None)?;
        }
        for index in 0..8 {
            write.put(vec![round, index], vec![round; 1024 * 1024], None)?;
        }
        Ok(())
    };

    // Act
    let result = commit_beside_an_sst(pool, spilled);

    // Assert
    result
}

/// Commit on an engine that stops for a moment after every answer, and report
/// whether the caller then finds the whole transaction pool free again. With
/// `conflict`, another commit breaks the assertion first.
#[cfg(feature = "failpoints")]
fn commit_with_slow_turns(
    [spilled, with_sst, conflict]: [bool; 3],
    options: WriteOptions,
) -> MidgeResult<(MidgeResult<u64>, MidgeResult<()>)> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let engine = open(directory.path(), Some(SMALL_POOL))?;
    let family = engine.create_column_family("answered")?;
    put(&engine, &family, b"seed")?;
    if with_sst {
        engine.flush_cf(&family)?;
    }
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.assert_value(b"absent".to_vec(), None)?;
    for index in 0..if spilled { 12 } else { 1 } {
        write.put(vec![b'k', index], vec![index; 1024 * 1024], None)?;
    }
    if conflict {
        put(&engine, &family, b"absent")?;
    }
    fail::cfg("midge::runtime::after_response", "sleep(300)").expect("slow turns");

    let committed = write.commit(options);

    let pool = &engine.transaction_memory_pool;
    let free = pool.reserve(SMALL_POOL, "the next transaction").map(drop);
    fail::remove("midge::runtime::after_response");
    Ok((committed, free))
}

#[cfg(feature = "failpoints")]
#[test]
fn should_free_the_transaction_pool_before_the_caller_has_its_answer() -> MidgeResult<()> {
    let mut late = Vec::new();
    for case in 0..8_u8 {
        for options in [WriteOptions::strict(), WriteOptions::buffered()] {
            // Arrange
            let [spilled, with_sst, conflict] = [1, 2, 4].map(|bit| case & bit != 0);
            let name =
                format!("spilled: {spilled}, SST: {with_sst}, conflict: {conflict}, {options:?}");

            // Act
            let (committed, free) = commit_with_slow_turns([spilled, with_sst, conflict], options)?;

            // Assert
            assert_eq!(committed.is_err(), conflict, "{name}: {committed:?}");
            if let Err(error) = free {
                late.push(format!("{name}: {error}"));
            }
        }
    }
    assert!(late.is_empty(), "{}", late.join("\n"));
    Ok(())
}
