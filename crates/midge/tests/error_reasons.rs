//! Each refusal a caller can meet says why in its reason, not only in its text.

use cntryl_midge::{
    Engine, MemoryBudget, MidgeError, MidgeResult, OpenOptions, Query, ResourceLimitReason,
    TransactionMode, WriteBackpressureConfig, WriteOptions, WriteStallReason,
};
use std::time::Duration;

const MIB: usize = 1024 * 1024;

fn write(engine: &Engine, ordinal: u32) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(ordinal.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    Ok(())
}

fn stall_of<T: std::fmt::Debug>(result: MidgeResult<T>) -> (WriteStallReason, Option<u32>) {
    match result {
        Err(MidgeError::WriteStall(stall)) => (stall.reason(), stall.family()),
        other => panic!("expected a write stall, got {other:?}"),
    }
}

fn limit_of<T: std::fmt::Debug>(result: MidgeResult<T>) -> (ResourceLimitReason, Option<u32>) {
    match result {
        Err(MidgeError::ResourceLimit(limit)) => (limit.reason(), limit.family()),
        other => panic!("expected a resource limit, got {other:?}"),
    }
}

fn is_absent(engine: &Engine, key: &[u8]) -> MidgeResult<bool> {
    let read = engine.begin_tx(0, TransactionMode::ReadOnly)?;
    Ok(read.get(key)?.is_none())
}

fn memory_engine_with_pool(bytes: usize) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::in_memory()
            .transaction_memory_pool_size_for_testing(bytes)
            .build()?,
    )
}

#[test]
fn should_report_l0_slots_when_a_family_has_no_free_slot() -> MidgeResult<()> {
    // Arrange: nothing compacts, so every flush takes one more L0 slot.
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    let mut ordinal = 0;

    // Act
    let refused: MidgeResult<()> = loop {
        assert!(ordinal < 64, "hard admission must remain bounded");
        match write(&engine, ordinal) {
            Ok(()) => engine.flush_cf(&family)?,
            Err(error) => break Err(error),
        }
        ordinal += 1;
    };
    let definite = refused.as_ref().is_err_and(MidgeError::is_definite_refusal);
    engine.shutdown(Duration::from_secs(60))?;
    drop(engine);
    let reopened = Engine::open(options)?;

    // Assert
    assert_eq!(stall_of(refused), (WriteStallReason::L0Slots, Some(0)));
    assert!(definite);
    assert!(is_absent(&reopened, &ordinal.to_be_bytes())?);
    Ok(())
}

#[test]
fn should_report_compaction_debt_when_pending_bytes_reach_the_hard_limit() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .goal(cntryl_midge::Goal::Economy)
            .background_compaction_for_testing(false)
            .write_backpressure_for_testing(WriteBackpressureConfig {
                pending_compaction_soft_limit: Some(1),
                pending_compaction_hard_limit: Some(2),
                max_admission_delay: Duration::from_millis(1),
                ..Default::default()
            })
            .build()?,
    )?;
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    for ordinal in 0..4 {
        write(&engine, ordinal)?;
        engine.flush_cf(&family)?;
    }

    // Act
    let refused = write(&engine, 5);

    // Assert
    // Debt belongs to the whole engine, so no family is named.
    assert_eq!(stall_of(refused), (WriteStallReason::CompactionDebt, None));
    Ok(())
}

#[test]
fn should_report_memtable_memory_when_open_scans_hold_flushed_memtables() -> MidgeResult<()> {
    // Arrange
    let engine = Engine::open(
        OpenOptions::in_memory()
            .memory_budget(MemoryBudget::Bytes(32 * MIB))
            .with_memtable_size_limit(512 * 1024)
            .memtable_flush_threshold_for_testing(512 * 1024)
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    let large = |byte| {
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(b"key".to_vec(), vec![byte; 300 * 1024], None)?;
        tx.commit(WriteOptions::buffered())
    };
    let transactions: [std::cell::OnceCell<_>; 4] =
        std::array::from_fn(|_| std::cell::OnceCell::new());
    let mut scans = Vec::new();
    for (byte, slot) in (1..).zip(&transactions) {
        large(byte)?;
        // An idle transaction moves to the flushed file. An open scan keeps its memtable.
        let reader = engine.begin_tx(0, TransactionMode::ReadOnly)?;
        scans.push(slot.get_or_init(|| reader).scan(&Query::new())?);
        engine.flush_cf(&family)?;
    }

    // Act
    let refused = large(5);

    // Assert
    assert_eq!(
        stall_of(refused),
        (WriteStallReason::MemtableMemory, Some(0))
    );
    drop(scans);
    Ok(())
}

#[test]
fn should_report_transaction_too_large_when_replay_could_not_hold_the_commit() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .memory_budget(MemoryBudget::Bytes(16 * MIB))
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    for ordinal in 0..256_u32 {
        tx.put(ordinal.to_be_bytes().to_vec(), vec![7; 64 * 1024], None)?;
    }

    // Act
    let refused = tx.commit(WriteOptions::strict());
    let definite = refused.as_ref().is_err_and(MidgeError::is_definite_refusal);
    engine.shutdown(Duration::from_secs(60))?;
    drop(engine);
    let reopened = Engine::open(options)?;

    // Assert
    let (reason, family) = limit_of(refused);
    assert!(
        matches!(reason, ResourceLimitReason::TransactionTooLarge { bytes, limit } if bytes > limit),
        "{reason:?}"
    );
    assert_eq!(family, Some(0));
    assert!(definite);
    assert!(is_absent(&reopened, &0_u32.to_be_bytes())?);
    Ok(())
}

#[test]
fn should_report_transaction_too_large_when_one_write_set_exceeds_the_pool() -> MidgeResult<()> {
    // Arrange: memory mode cannot spill.
    let engine = memory_engine_with_pool(MIB)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;

    // Act
    let refused = tx.put(b"key".to_vec(), vec![7; 2 * MIB], None);

    // Assert
    let (reason, family) = limit_of(refused);
    assert!(
        matches!(reason, ResourceLimitReason::TransactionTooLarge { limit, .. } if limit == MIB),
        "{reason:?}"
    );
    assert_eq!(family, Some(0));
    Ok(())
}

#[test]
fn should_report_memory_when_another_transaction_holds_the_pool() -> MidgeResult<()> {
    // Arrange
    let engine = memory_engine_with_pool(MIB)?;
    let mut holder = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    holder.put(b"held".to_vec(), vec![1; 600 * 1024], None)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;

    // Act
    let refused = tx.put(b"key".to_vec(), vec![7; 600 * 1024], None);

    // Assert
    assert_eq!(limit_of(refused), (ResourceLimitReason::Memory, Some(0)));
    Ok(())
}

#[test]
fn should_report_over_capacity_when_one_assertion_exceeds_the_pool() -> MidgeResult<()> {
    // Arrange
    let engine = memory_engine_with_pool(MIB)?;
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;

    // Act
    let refused = tx.assert_value(b"key".to_vec(), Some(vec![7; 2 * MIB]));

    // Assert
    assert_eq!(
        limit_of(refused),
        (ResourceLimitReason::OverCapacity, Some(0))
    );
    Ok(())
}
