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
        .transaction_memory_pool_size_for_testing(128 * 1024)
        .background_compaction_for_testing(false)
        .build()
        .expect("options");
    let mut engine = Engine::open(options).expect("open");
    let family = default_cf(&engine);
    let mut seed = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("seed");
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)
        .expect("seed put");
    seed.commit(WriteOptions::strict()).expect("seed commit");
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
            if ordinal == 5 {
                fill_transaction(&mut tx, &format!("fill-{ordinal}"), 4, 64 * 1024);
            }
            tx
        })
        .collect::<Vec<_>>();
    assert_ne!(spill_files(directory.path()), [] as [std::path::PathBuf; 0]);

    // Act
    let mut handles = transactions
        .into_iter()
        .map(|tx| tx.submit(WriteOptions::strict()).expect("submit"))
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
        .background_compaction_for_testing(false)
        .write_backpressure_for_testing(WriteBackpressureConfig {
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
        match tx.commit(WriteOptions::strict()) {
            Ok(()) => engine.flush_cf(&family).expect("flush"),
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
        .submit(WriteOptions::strict().with_admission_timeout(HANG_LIMIT))
        .expect("submit");
    assert!(handle.try_result().is_none(), "the commit did not wait");
    let (wake, woken) = std::sync::mpsc::channel();
    handle.on_answer(move || wake.send(()).expect("receiver"));

    // Act
    let busy = engine.shutdown(HANG_LIMIT);
    let refused = answer(&mut handle);

    // Assert
    assert!(matches!(busy, Err(MidgeError::Busy(_))), "{busy:?}");
    assert_eq!(woken.iter().count(), 1, "a refusal is an answer too");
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
        .background_compaction_for_testing(false)
        .write_backpressure_for_testing(WriteBackpressureConfig {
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
    seed.commit(WriteOptions::strict()).expect("seed commit");
    engine.flush_cf(&family).expect("flush");
    let before = engine.metrics().get_runtime_metrics().expect("metrics");
    let mut tx = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(b"late".to_vec(), b"value".to_vec(), None)
        .expect("put");

    // Act
    let mut handle = tx.submit(WriteOptions::strict()).expect("submit");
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

fn write(engine: &Engine, key: u32, value: &[u8]) -> cntryl_midge::Transaction {
    let mut tx = engine
        .begin_tx(default_cf(engine).id(), TransactionMode::ReadWrite)
        .expect("begin");
    tx.put(key.to_be_bytes().to_vec(), value.to_vec(), None)
        .expect("put");
    tx
}

#[test]
fn should_wake_one_thread_for_each_commit_when_its_answer_is_there() {
    const COMMITS: u32 = 64;
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let options = OpenOptions::local(directory.path())
        .build()
        .expect("options");
    let engine = Engine::open(options).expect("open");
    let (wake, woken) = std::sync::mpsc::channel();

    // Act
    let mut handles: Vec<_> = (0..COMMITS)
        .map(|key| {
            let handle = write(&engine, key, b"value")
                .submit(WriteOptions::strict())
                .expect("submit");
            let wake = wake.clone();
            handle.on_answer(move || wake.send(key).expect("receiver"));
            handle
        })
        .collect();
    drop(wake);
    let mut answered = Vec::new();
    while let Ok(key) = woken.recv_timeout(HANG_LIMIT) {
        let result = handles[key as usize].try_result();
        result.expect("the answer is there").expect("commit");
        answered.push(key);
    }

    // Assert
    answered.sort_unstable();
    assert_eq!(answered, (0..COMMITS).collect::<Vec<_>>());
}

#[test]
fn should_call_back_at_once_when_the_commit_was_already_answered() {
    // Arrange
    let engine = Engine::open(OpenOptions::in_memory().build().expect("options")).expect("open");
    let mut answered = write(&engine, 1, b"value")
        .submit(WriteOptions::buffered())
        .expect("submit");
    answer(&mut answered).expect("commit");
    let empty = engine
        .begin_tx(default_cf(&engine).id(), TransactionMode::ReadOnly)
        .expect("begin")
        .submit(WriteOptions::buffered())
        .expect("submit");
    let (wake, woken) = std::sync::mpsc::channel();

    // Act
    for handle in [&answered, &empty] {
        let wake = wake.clone();
        handle.on_answer(move || wake.send(()).expect("receiver"));
    }

    // Assert
    drop(wake);
    assert_eq!(woken.iter().count(), 2);
}

#[test]
fn should_keep_serving_commits_when_an_answer_callback_panics() {
    // Arrange: a dropped handle still calls back.
    let engine = Engine::open(OpenOptions::in_memory().build().expect("options")).expect("open");
    let (enter, entered) = std::sync::mpsc::channel();

    // Act
    for key in 0..32 {
        let enter = enter.clone();
        let handle = write(&engine, key, b"value")
            .submit(WriteOptions::buffered())
            .expect("submit");
        let called = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            handle.on_answer(move || {
                enter.send(()).expect("receiver");
                panic!("callback");
            });
        }));
        drop((called, handle));
    }
    drop(enter);
    let calls = entered.iter().count();
    let after = write(&engine, 99, b"value").commit(WriteOptions::buffered());

    // Assert
    assert_eq!(calls, 32);
    after.expect("the engine still commits");
}
