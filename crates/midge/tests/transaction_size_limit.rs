//! The transaction size limit through the public API, on simulated cloud
//! storage, which is the storage that has one.

use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, OpenOptionsBuilder, Transaction,
    TransactionMode, WriteOptions,
};
use std::path::Path;

const MIB: usize = 1024 * 1024;
const KEY_LEN: usize = 1024;
/// The variable part of an ordinary operation.
const EXTRA: usize = 64;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Put,
    PutOneKey,
    Delete,
    DeleteRange,
}

const KINDS: [Kind; 4] = [Kind::Put, Kind::PutOneKey, Kind::Delete, Kind::DeleteRange];

#[derive(Clone, Copy, Debug)]
enum Mode {
    /// Staged in memory. The recovery allowance is the explicit one, whose
    /// checkpoint bound covers the sum of all rows.
    Resident,
    /// A small transaction pool, so the write set goes to spill runs.
    Spilled,
}

const MODES: [Mode; 2] = [Mode::Resident, Mode::Spilled];

fn cloud(directory: &Path) -> OpenOptionsBuilder {
    OpenOptions::cloud_simulated(directory, "bucket", "limit/")
        .memory_budget(MemoryBudget::Bytes(64 * MIB))
}

fn open(directory: &Path, mode: Mode) -> MidgeResult<Engine> {
    let options = match mode {
        Mode::Resident => cloud(directory).cloud_wal_recovery_memory_budget(32 * MIB),
        Mode::Spilled => cloud(directory).transaction_memory_pool_size(256 * 1024),
    };
    Engine::open(options.build()?)
}

fn has_spill_files(directory: &Path) -> bool {
    std::fs::read_dir(directory.join("cache/txn"))
        .is_ok_and(|mut entries| entries.any(|entry| entry.is_ok()))
}

fn padded(index: usize, len: usize) -> Vec<u8> {
    let mut key = format!("{index:08}").into_bytes();
    key.resize(len, b'k');
    key
}

/// Stage one operation whose variable part is `extra` bytes long, and return
/// how much the staged size grew.
fn stage(tx: &mut Transaction, kind: Kind, index: usize, extra: usize) -> MidgeResult<usize> {
    let before = tx.staged_bytes();
    match kind {
        Kind::Put => tx.put(padded(index, KEY_LEN), vec![b'v'; extra], None)?,
        Kind::PutOneKey => tx.put(padded(0, KEY_LEN), vec![b'v'; extra], None)?,
        Kind::Delete => tx.delete(padded(index, KEY_LEN + extra))?,
        Kind::DeleteRange => {
            let mut start = padded(index, KEY_LEN);
            let mut end = start.clone();
            start.push(0);
            end.resize(KEY_LEN + 1 + extra, 1);
            tx.delete_range(start, end)?;
        }
    }
    Ok(tx.staged_bytes().saturating_sub(before))
}

/// Stage operations until the staged size is `target`, or the smallest size
/// above it that an operation of this kind can reach.
fn fill(
    tx: &mut Transaction,
    kind: Kind,
    mode: Mode,
    directory: &Path,
    target: usize,
    above: bool,
) -> MidgeResult<usize> {
    let mut index = 0;
    let mut next = |tx: &mut Transaction, extra| {
        index += 1;
        stage(tx, kind, index, extra)
    };
    // The first operation carries the cost of the transaction itself, and the
    // sizes of a spilled transaction are measured after it has spilled.
    next(tx, EXTRA)?;
    while matches!(mode, Mode::Spilled) && !has_spill_files(directory) {
        next(tx, EXTRA)?;
    }
    let cost = next(tx, EXTRA)?;
    let slope = next(tx, EXTRA + 1)?.saturating_sub(cost);
    assert!(slope > 0, "{kind:?} {mode:?}: staged size ignores length");
    let target = target + if above { slope } else { 0 };

    assert!(tx.staged_bytes() + 8 * cost < target, "{kind:?} {mode:?}");
    while tx.staged_bytes() + 8 * cost < target {
        next(tx, EXTRA)?;
    }
    for _ in 0..8 {
        if (target - tx.staged_bytes() - cost) % slope == 0 {
            break;
        }
        next(tx, EXTRA)?;
    }
    let last = EXTRA + (target - tx.staged_bytes() - cost) / slope;
    next(tx, last)?;
    assert_eq!(tx.staged_bytes(), target, "{kind:?} {mode:?}");
    Ok(target)
}

/// Fill one transaction to the limit, or just above it, and commit it.
fn commit_at_limit(kind: Kind, mode: Mode, above: bool) -> MidgeResult<MidgeResult<()>> {
    let directory = tempfile::tempdir()?;
    let engine = open(directory.path(), mode)?;
    let limit = engine.max_transaction_bytes().expect("cloud has a limit");
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let staged = fill(&mut tx, kind, mode, directory.path(), limit, above)?;
    assert_eq!(staged > limit, above);
    assert_eq!(
        has_spill_files(directory.path()),
        matches!(mode, Mode::Spilled),
        "{kind:?} {mode:?}"
    );
    Ok(tx.commit(WriteOptions::cloud_async()))
}

#[test]
fn should_accept_a_transaction_when_its_staged_size_equals_the_limit() -> MidgeResult<()> {
    for mode in MODES {
        for kind in KINDS {
            // Arrange and Act
            let committed = commit_at_limit(kind, mode, false)?;

            // Assert
            assert!(committed.is_ok(), "{kind:?} {mode:?}: {committed:?}");
        }
    }
    Ok(())
}

#[test]
fn should_refuse_a_transaction_when_its_staged_size_exceeds_the_limit() -> MidgeResult<()> {
    for mode in MODES {
        for kind in KINDS {
            // Arrange and Act
            let committed = commit_at_limit(kind, mode, true)?;

            // Assert
            assert!(
                matches!(committed, Err(MidgeError::ResourceLimit(_))),
                "{kind:?} {mode:?}: {committed:?}"
            );
        }
    }
    Ok(())
}

#[test]
fn should_accept_a_resident_transaction_when_its_staged_size_reaches_the_replay_limit(
) -> MidgeResult<()> {
    // Arrange: the default recovery allowance, where replay memory binds.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(cloud(directory.path()).build()?)?;
    let limit = engine.max_transaction_bytes().expect("cloud has a limit");
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let mut index = 0;
    let cost = stage(&mut tx, Kind::Put, index, EXTRA)?;
    while tx.staged_bytes() + 2 * cost < limit {
        index += 1;
        stage(&mut tx, Kind::Put, index, EXTRA)?;
    }
    let room = limit - tx.staged_bytes();
    let growth = stage(&mut tx, Kind::Put, index + 1, EXTRA)?;
    stage(&mut tx, Kind::Put, index + 2, EXTRA + (room - growth) / 2 - growth / 2)?;

    // Act
    let staged = tx.staged_bytes();
    let resident = !has_spill_files(directory.path());
    let committed = tx.commit(WriteOptions::cloud_async());

    // Assert
    assert!(resident);
    assert!(staged <= limit, "{staged} {limit}");
    assert!(committed.is_ok(), "{committed:?}");
    Ok(())
}

#[test]
fn should_count_a_large_row_as_the_checkpoint_does() -> MidgeResult<()> {
    // Arrange: a row that replay would take, and a checkpoint would not.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(cloud(directory.path()).build()?)?;
    let limit = engine.max_transaction_bytes().expect("cloud has a limit");
    let mut within = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    within.put(b"within".to_vec(), vec![0; limit / 2 - 4096], None)?;
    let mut above = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    above.put(b"above".to_vec(), vec![0; limit - 4096], None)?;

    // Act
    let sizes = (within.staged_bytes(), above.staged_bytes());
    let within = within.commit(WriteOptions::cloud_async());
    let above = above.commit(WriteOptions::cloud_async());

    // Assert
    assert!(sizes.0 <= limit && sizes.1 > limit, "{sizes:?} {limit}");
    assert!(within.is_ok(), "{within:?}");
    assert!(
        matches!(above, Err(MidgeError::ResourceLimit(_))),
        "{above:?}"
    );
    Ok(())
}

#[test]
fn should_count_every_write_when_the_same_key_is_staged_twice() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(cloud(directory.path()).build()?)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    let empty = tx.staged_bytes();

    // Act: enough writes that their sum, not the largest row, sets the size.
    for _ in 0..100 {
        stage(&mut tx, Kind::PutOneKey, 0, EXTRA)?;
    }
    let second = stage(&mut tx, Kind::PutOneKey, 0, EXTRA)?;
    let third = stage(&mut tx, Kind::PutOneKey, 0, EXTRA)?;

    // Assert: no write replaces an earlier one, so each is logged.
    assert_eq!(empty, 0);
    assert!(second >= KEY_LEN + EXTRA, "{second}");
    assert_eq!(second, third);
    assert!(tx.staged_bytes() >= 102 * (KEY_LEN + EXTRA));
    Ok(())
}

#[test]
fn should_report_no_limit_when_storage_has_none() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let memory = Engine::open(OpenOptions::in_memory().build()?)?;
    let local = Engine::open(OpenOptions::local(directory.path()).build()?)?;

    // Act
    let limits = (
        memory.max_transaction_bytes(),
        local.max_transaction_bytes(),
    );

    // Assert
    assert_eq!(limits, (None, None));
    Ok(())
}
