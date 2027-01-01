//! An in-memory database whose memory is full until a held snapshot closes.

use cntryl_midge::{
    ConflictPolicy, Engine, MemoryBudget, MidgeError, OpenOptions, Transaction, TransactionMode,
    WriteOptions,
};

const THRESHOLD: usize = 1024 * 1024;
const VALUE: [u8; 128] = [7; 128];
const BATCH: u32 = 100;

pub const LATE: &[u8] = b"late";

pub struct FullMemory {
    pub engine: Engine,
    /// Closing it lets the engine rebuild the memtable and free room.
    pub holder: Transaction,
    /// A conflict-checking write, begun while half the memory was already dead.
    pub waiting: Transaction,
}

fn commit(engine: &Engine, round: u32, delete: bool) -> Result<(), MidgeError> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    for row in 0..BATCH {
        let key = format!("churn-{round:06}-{row:04}").into_bytes();
        if delete {
            tx.delete(key)?;
        } else {
            tx.put(key, VALUE.to_vec(), None)?;
        }
    }
    tx.commit(WriteOptions::best_effort())
}

/// Write and delete new keys, and report whether the engine still took them.
fn churn(engine: &Engine, round: u32) -> bool {
    match commit(engine, round, false).and_then(|()| commit(engine, round, true)) {
        Ok(()) => true,
        Err(MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_)) => false,
        Err(error) => panic!("unexpected write failure: {error}"),
    }
}

/// Fill memory with deleted rows that the holder keeps. Those written before
/// the waiting transaction began can be freed once the holder closes, and
/// those written after it cannot while it is open.
pub fn fill_memory() -> FullMemory {
    let options = OpenOptions::in_memory()
        .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
        .with_memtable_size_limit(THRESHOLD)
        .with_memtable_flush_threshold(THRESHOLD)
        .build()
        .expect("memory options");
    let engine = Engine::open(options).expect("open");
    let holder = engine
        .begin_tx(0, TransactionMode::ReadOnly)
        .expect("holder");
    for round in 0..20 {
        assert!(churn(&engine, round), "memory filled too early");
    }
    let mut waiting = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("waiting");
    waiting.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
    waiting
        .put(LATE.to_vec(), vec![1; 4096], None)
        .expect("put");
    assert!(
        (20..1000).any(|round| !churn(&engine, round)),
        "memory never filled"
    );
    FullMemory {
        engine,
        holder,
        waiting,
    }
}
