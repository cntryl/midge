//! Bulk commits through the public API, around the size of one WAL record.

use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions,
};
use std::time::Duration;

const MIB: usize = 1024 * 1024;
/// The largest WAL record, which a transaction kept in memory has to fit.
const WAL_RECORD: usize = 64 * MIB;

/// Bytes that no compression makes smaller, so sizes are what they seem.
fn incompressible(len: usize, seed: u64) -> Vec<u8> {
    let mut state = seed | 1;
    let mut bytes = Vec::with_capacity(len + 8);
    while bytes.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        bytes.extend_from_slice(&state.to_le_bytes());
    }
    bytes.truncate(len);
    bytes
}

fn options(
    directory: &std::path::Path,
    transaction_pool: Option<usize>,
) -> MidgeResult<OpenOptions> {
    let options = OpenOptions::local(directory).memory_budget(MemoryBudget::Bytes(2048 * MIB));
    match transaction_pool {
        Some(bytes) => options.transaction_memory_pool_size_for_testing(bytes),
        None => options,
    }
    .build()
}

/// Commit one transaction with a row per entry of `sizes`, reopen the
/// database, and count the rows that came back complete.
fn commit_and_reopen(transaction_pool: Option<usize>, sizes: &[usize]) -> MidgeResult<usize> {
    let directory = tempfile::tempdir()?;
    let options = options(directory.path(), transaction_pool)?;
    let mut engine = Engine::open(options.clone())?;
    let row = |index: usize| index.to_be_bytes()[4..].to_vec();
    let value = |index: usize| incompressible(sizes[index], index as u64 * 2 + 1);

    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    for index in 0..sizes.len() {
        tx.put(row(index), value(index), None)?;
    }
    tx.commit(WriteOptions::strict())?;
    engine.shutdown(Duration::from_secs(60))?;
    drop(engine);

    let mut engine = Engine::open(options)?;
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    let mut complete = 0;
    for index in 0..sizes.len() {
        complete += usize::from(tx.get(&row(index))?.as_deref() == Some(&value(index)[..]));
    }
    drop(tx);
    engine.shutdown(Duration::from_secs(60))?;
    Ok(complete)
}

#[test]
fn should_commit_an_80_mib_transaction_when_it_spills() -> MidgeResult<()> {
    // Arrange: a pool smaller than the transaction.
    let pool = Some(32 * MIB);

    // Act
    let found = commit_and_reopen(pool, &[MIB; 80])?;

    // Assert
    assert_eq!(found, 80);
    Ok(())
}

#[test]
fn should_commit_an_80_mib_transaction_when_it_fits_the_transaction_pool() {
    // Arrange: the default pool of a 2 GiB budget holds the whole transaction.
    let pool = None;

    // Act
    let found = commit_and_reopen(pool, &[MIB; 80]);

    // Assert
    assert!(
        matches!(found, Ok(80)),
        "more transaction memory must not turn a valid commit into a failure: {found:?}"
    );
}

#[test]
fn should_commit_when_a_transaction_is_about_the_size_of_one_wal_record() {
    // Arrange: 63 rows of 1 MiB and one that ends the payload near the limit.
    // Every row adds 28 bytes and the record around them 94.
    let framing = 64 * 28 + 94;
    let last_row = WAL_RECORD - 63 * MIB - framing;

    for difference in [-4096_isize, -1, 0, 1, 4096] {
        // Act
        let mut sizes = vec![MIB; 63];
        sizes.push(last_row.saturating_add_signed(difference));
        let found = commit_and_reopen(None, &sizes);

        // Assert
        assert!(
            matches!(found, Ok(64)),
            "{difference} bytes from one record: {found:?}"
        );
    }
}

#[test]
fn should_keep_accepting_writes_when_one_entry_is_too_large_for_a_wal_record() -> MidgeResult<()> {
    // Arrange: the last sizes the entry limit admits leave no room for the
    // header of a WAL record. A value that compresses fits all the same.
    let directory = tempfile::tempdir()?;
    let options = options(directory.path(), None)?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    let put = |engine: &Engine, key: &[u8], value: Vec<u8>| -> MidgeResult<()> {
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), value, None)?;
        tx.commit(WriteOptions::strict())?;
        Ok(())
    };
    let largest_admitted = WAL_RECORD - 3 - 31;

    // Act
    let refused = put(&engine, b"raw", incompressible(largest_admitted, 5));
    let later = put(&engine, b"new", b"value".to_vec());
    // Each large entry is flushed, so that no write meets a full memtable.
    let compressed = put(&engine, b"one", vec![7; largest_admitted]);
    engine.flush_cf(&family)?;
    let fitting = put(&engine, b"fit", incompressible(WAL_RECORD - 3 - 60, 7));
    engine.flush_cf(&family)?;
    engine.shutdown(Duration::from_secs(60))?;
    drop(engine);

    // Assert: the refusal is definite, and nothing else is affected by it.
    assert!(
        matches!(refused, Err(MidgeError::ResourceLimit(_))),
        "{refused:?}"
    );
    compressed?;
    fitting?;
    later?;
    let engine = Engine::open(options)?;
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(tx.get(b"raw")?, None);
    assert_eq!(
        tx.get(b"one")?.map(|value| value.len()),
        Some(largest_admitted)
    );
    assert!(
        tx.get(b"fit")?.as_deref() == Some(&incompressible(WAL_RECORD - 3 - 60, 7)[..]),
        "the entry that just fits came back changed"
    );
    assert_eq!(tx.get(b"new")?.as_deref(), Some(&b"value"[..]));
    Ok(())
}
