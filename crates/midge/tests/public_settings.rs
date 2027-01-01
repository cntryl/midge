//! A location and a memory budget are all that an application must choose.

use std::time::Duration;

use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, OpenOptionsBuilder, Query,
    TransactionMode, WriteOptions,
};

const ROWS: u32 = 96;
const ROW: usize = 256 * 1024;

fn key(row: u32) -> Vec<u8> {
    row.to_be_bytes().to_vec()
}

fn value(row: u32) -> Vec<u8> {
    // Incompressible enough that the data is larger than the memory budget.
    let mut state = u64::from(row) | 1;
    (0..ROW)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn write_rows(engine: &Engine) -> MidgeResult<()> {
    for row in 0..ROWS {
        let options = match row % 3 {
            0 => WriteOptions::strict(),
            1 => WriteOptions::buffered(),
            _ => WriteOptions::best_effort(),
        };
        loop {
            let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
            tx.put(key(row), value(row), None)?;
            match tx.commit(options) {
                Ok(_) => break,
                Err(MidgeError::WriteStall(_)) => {
                    engine.wait_for_write_stall_clear(0, Duration::from_secs(30))?;
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

fn assert_rows(engine: &Engine) -> MidgeResult<()> {
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    assert_eq!(tx.count_scan(&Query::new())?, u64::from(ROWS));
    for row in 0..ROWS {
        assert_eq!(tx.get(&key(row))?.as_deref(), Some(value(row).as_slice()));
    }
    Ok(())
}

fn budgeted(builder: OpenOptionsBuilder) -> MidgeResult<OpenOptions> {
    builder
        .memory_budget(MemoryBudget::Bytes(16 * 1024 * 1024))
        .build()
}

#[test]
fn should_read_back_every_commit_when_an_in_memory_database_only_has_a_budget() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(budgeted(OpenOptions::in_memory())?)?;

    // Act
    for (row, options) in (0..).zip([
        WriteOptions::strict(),
        WriteOptions::buffered(),
        WriteOptions::best_effort(),
    ]) {
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(key(row), value(row), None)?;
        tx.commit(options)?;
    }

    // Assert
    let tx = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    for row in 0..3 {
        assert_eq!(tx.get(&key(row))?.as_deref(), Some(value(row).as_slice()));
    }
    drop(tx);
    engine.shutdown(Duration::from_secs(60))
}

#[test]
fn should_keep_more_data_than_memory_when_only_a_location_and_budget_are_set() -> MidgeResult<()> {
    for cloud in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let options = || {
            budgeted(if cloud {
                OpenOptions::cloud_simulated(directory.path(), "bucket", "settings")
            } else {
                OpenOptions::local(directory.path())
            })
        };
        let mut engine = Engine::open(options()?)?;

        // Act
        write_rows(&engine)?;
        engine.flush_cf(&engine.get_column_family("default").expect("default family"))?;
        engine.compact_all()?;
        engine.shutdown(Duration::from_secs(60))?;
        drop(engine);
        let mut reopened = Engine::open(options()?)?;

        // Assert
        assert_rows(&reopened)?;
        reopened.shutdown(Duration::from_secs(60))?;
    }
    Ok(())
}
