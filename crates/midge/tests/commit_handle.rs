//! `Transaction::submit` hands a commit to the engine without waiting for it.

#[path = "common/spill_fixture.rs"]
#[allow(dead_code)]
mod spill_fixture;

#[path = "common/memory_pressure.rs"]
mod memory_pressure;

use cntryl_midge::{
    CommitHandle, Engine, Goal, MidgeError, OpenOptions, TransactionMode, WriteBackpressureConfig,
    WriteOptions, WriteStallReason,
};
use spill_fixture::{default_cf, fill_transaction, spill_files};
use std::time::Duration;

/// Long enough that only a hang ends it.
const HANG_LIMIT: Duration = Duration::from_mins(1);

fn answer(handle: &mut CommitHandle) -> Result<u64, MidgeError> {
    handle.wait(HANG_LIMIT).expect("commit answered")
}

#[test]
fn should_keep_submission_order_when_one_thread_submits_mixed_commits_to_one_family() {
    // Arrange: a published table makes checked commits leave the event loop.
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::local(directory.path())
        .transaction_memory_pool_size(128 * 1024)
        .background_compaction(false)
        .build()
        .expect("options");
    let mut engine = Engine::open(options).expect("open");
    let family = default_cf(&engine);
    let mut seed = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("seed");
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)
        .expect("seed put");
    seed.commit(WriteOptions::sync()).expect("seed commit");
    engine.flush_cf(&family).expect("flush");
    let transactions = (0..9_u8)
        .map(|ordinal| {
            let mut tx = engine
                .begin_tx(family.id(), TransactionMode::ReadWrite)
                .expect("begin");
            if ordinal % 3 == 1 {
                tx.assert_value(b"seed".to_vec(), Some(b"value".to_vec()))
                    .expect("assert");
            }
            tx.put(b"last".to_vec(), vec![ordinal], None).expect("put");
            if ordinal % 3 == 2 {
                fill_transaction(&mut tx, &format!("fill-{ordinal}"), 4, 64 * 1024);
            }
            tx
        })
        .collect::<Vec<_>>();
    assert_ne!(spill_files(directory.path()), [] as [std::path::PathBuf; 0]);

    // Act
    let mut handles = transactions
        .into_iter()
        .map(|tx| tx.submit(WriteOptions::sync()).expect("submit"))
        .collect::<Vec<_>>();
    let sequences = handles
        .iter_mut()
        .map(|handle| answer(handle).expect("commit"))
        .collect::<Vec<_>>();

    // Assert
    assert!(
        sequences.is_sorted_by(|left, right| left < right),
        "{sequences:?}"
    );
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("read");
    assert_eq!(read.get(b"last").expect("get").expect("row").as_ref(), [8]);
    drop(read);
    engine.shutdown(HANG_LIMIT).expect("shutdown");
}

#[test]
fn should_answer_a_waiting_handle_when_the_engine_shuts_down() {
    // Arrange: compaction debt holds the commit until the shutdown.
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::local(directory.path())
        .goal(Goal::Economy)
        .background_compaction(false)
        .write_backpressure(WriteBackpressureConfig {
            pending_compaction_hard_limit: Some(2),
            ..Default::default()
        })
        .build()
        .expect("options");
    let mut engine = Engine::open(options).expect("open");
    let family = default_cf(&engine);
    let mut stalled = false;
    for ordinal in 0..64_u32 {
        let mut tx = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(ordinal.to_be_bytes().to_vec(), b"value".to_vec(), None)
            .expect("put");
        match tx.commit(WriteOptions::sync()) {
            Ok(_) => engine.flush_cf(&family).expect("flush"),
            Err(error) => {
                assert!(matches!(error, MidgeError::WriteStall(_)), "{error}");
                stalled = true;
                break;
            }
        }
    }
    assert!(stalled, "writes never stalled");
    let mut tx = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(b"late".to_vec(), b"value".to_vec(), None)
        .expect("put");
    let mut handle = tx
        .submit(WriteOptions::sync().with_admission_timeout(HANG_LIMIT))
        .expect("submit");
    assert!(handle.try_result().is_none(), "the commit did not wait");

    // Act
    let busy = engine.shutdown(HANG_LIMIT);
    let refused = answer(&mut handle);

    // Assert
    assert!(matches!(busy, Err(MidgeError::Busy(_))), "{busy:?}");
    match refused {
        Err(MidgeError::WriteStall(stall)) => {
            assert_eq!(stall.reason(), WriteStallReason::ShuttingDown);
        }
        other => panic!("unexpected answer: {other:?}"),
    }
    engine.shutdown(HANG_LIMIT).expect("shutdown");
}

#[test]
fn should_not_sleep_when_submitting_under_soft_pressure() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::local(directory.path())
        .background_compaction(false)
        .write_backpressure(WriteBackpressureConfig {
            l0_soft_limit: Some(1),
            max_admission_delay: Duration::from_millis(20),
            ..Default::default()
        })
        .build()
        .expect("options");
    let mut engine = Engine::open(options).expect("open");
    let family = default_cf(&engine);
    let mut seed = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("seed");
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)
        .expect("seed put");
    seed.commit(WriteOptions::sync()).expect("seed commit");
    engine.flush_cf(&family).expect("flush");
    let before = engine.metrics().get_runtime_metrics().expect("metrics");
    let mut tx = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(b"late".to_vec(), b"value".to_vec(), None)
        .expect("put");

    // Act
    let mut handle = tx.submit(WriteOptions::sync()).expect("submit");
    answer(&mut handle).expect("commit");

    // Assert
    let after = engine.metrics().get_runtime_metrics().expect("metrics");
    assert_eq!(after.write_slowdown_count, before.write_slowdown_count);
    engine.shutdown(HANG_LIMIT).expect("shutdown");
}

#[test]
fn should_apply_without_a_false_conflict_when_a_dropped_handle_waited_for_a_rebuild() {
    // Arrange
    let memory_pressure::FullMemory {
        engine,
        holder,
        waiting,
    } = memory_pressure::fill_memory();
    let handle = waiting
        .submit(WriteOptions::best_effort().with_admission_timeout(HANG_LIMIT))
        .expect("submit");

    // Act: nothing but the engine holds the commit's snapshot from here on.
    drop(handle);
    drop(holder);
    assert!(engine.settle_commits(0, HANG_LIMIT).expect("settle"));

    // Assert
    let read = engine.begin_tx(0, TransactionMode::ReadOnly).expect("read");
    assert!(read.get(memory_pressure::LATE).expect("get").is_some());
}
