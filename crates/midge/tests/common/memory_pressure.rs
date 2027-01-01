//! An in-memory database whose memory is full until a held snapshot closes.

use cntryl_midge::{
    ConflictPolicy, Engine, MemoryBudget, MidgeError, OpenOptions, Transaction, TransactionMode,
    WriteOptions,
};
use std::time::Duration;

const THRESHOLD: usize = 1024 * 1024;
const BATCH: u32 = 10;
const KEY_BYTES: usize = 1024;
/// About half of what fits before the memtable limit.
const HALF: u32 = 80;

pub const LATE: &[u8] = b"late";

pub struct FullMemory {
    pub engine: Engine,
    /// Closing it lets the engine rebuild the memtable and free room.
    pub holder: Transaction,
    /// A conflict-checking write, begun while half the memory was already dead.
    pub waiting: Transaction,
}

/// Delete keys that were never written. Only a rebuild of the memtable can
/// free such a tombstone, and it raises the oldest sequence that a conflict
/// check may start from. Reports whether the engine took them.
fn bury(engine: &Engine, round: u32) -> bool {
    let mut tx = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("begin");
    for row in 0..BATCH {
        let mut key = format!("gone-{round:06}-{row:04}").into_bytes();
        key.resize(KEY_BYTES, b'-');
        tx.delete(key).expect("delete");
    }
    // A commit with a deadline is refused by admission itself, not by the
    // earlier pressure hint, so this fills all that admission allows.
    let opts = WriteOptions::best_effort().with_admission_timeout(Duration::ZERO);
    match tx.commit(opts) {
        Ok(()) => true,
        Err(MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_)) => false,
        Err(error) => panic!("unexpected write failure: {error}"),
    }
}

/// Fill memory with tombstones that the holder keeps. Those written before
/// the waiting transaction began can be freed once the holder closes, and
/// those written after it cannot while it is open.
pub fn fill_memory() -> FullMemory {
    let options = OpenOptions::in_memory()
        .memory_budget(MemoryBudget::Bytes(64 * 1024 * 1024))
        .with_memtable_size_limit(THRESHOLD)
        .memtable_flush_threshold_for_testing(THRESHOLD)
        .build()
        .expect("memory options");
    let engine = Engine::open(options).expect("open");
    let holder = engine
        .begin_tx(0, TransactionMode::ReadOnly)
        .expect("holder");
    for round in 0..HALF {
        assert!(bury(&engine, round), "memory filled too early");
    }
    let mut waiting = engine
        .begin_tx(0, TransactionMode::ReadWrite)
        .expect("waiting");
    waiting.set_conflict_policy(ConflictPolicy::AbortOnWriteConflict);
    waiting.put(LATE.to_vec(), vec![1; 64], None).expect("put");
    assert!(
        (HALF..1000).any(|round| !bury(&engine, round)),
        "memory never filled"
    );
    FullMemory {
        engine,
        holder,
        waiting,
    }
}
