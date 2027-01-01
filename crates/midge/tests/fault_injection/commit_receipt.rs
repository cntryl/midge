//! A caller-owned operation receipt must settle uncertainty without applying
//! the business mutation twice, including across spill, compaction and restart.
use crate::spill_fixture::{default_cf, fill_transaction, spill_files};
use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

const RECEIPT: &[u8] = b"receipts/42";
const RESULT: &[u8] = b"credit-1:balance-1";
const BALANCE: &[u8] = b"balance";

fn credit_once(engine: &Engine, expected: &[u8], spill: bool) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(default_cf(engine).id(), TransactionMode::ReadWrite)?;
    if let Some(applied) = tx.get(RECEIPT)? {
        if applied != expected {
            return Err(MidgeError::InvalidArgument("operation ID reused".into()));
        }
        tx.assert_value(RECEIPT.to_vec(), Some(expected.to_vec()))?;
    } else {
        let balance = tx.get(BALANCE)?.map_or(0, |value| value[0]);
        tx.insert(RECEIPT.to_vec(), expected.to_vec(), None)?;
        tx.put(BALANCE.to_vec(), vec![balance + 1], None)?;
        if spill {
            fill_transaction(&mut tx, "payload", 4, 8 * 1024);
        }
    }
    match tx.commit(WriteOptions::strict()) {
        Err(error @ (MidgeError::InvalidArgument(_) | MidgeError::WriteConflict(_))) => {
            // A competing insert can win after our absence check. Never infer
            // success from an error class or a substring of its message.
            let mut check = engine.begin_tx(default_cf(engine).id(), TransactionMode::ReadWrite)?;
            if check.get(RECEIPT)?.as_deref() != Some(expected) {
                return Err(error);
            }
            check.assert_value(RECEIPT.to_vec(), Some(expected.to_vec()))?;
            check.commit(WriteOptions::strict()).map(drop)
        }
        result => result.map(drop),
    }
}

fn exercise_lost_reply(point: &str, spill: bool) -> MidgeResult<()> {
    // Arrange
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let options = || {
        OpenOptions::local(directory.path())
            .transaction_memory_pool_size_for_testing(8 * 1024)
            .background_compaction_for_testing(false)
            .storage_io_timeout_for_testing(Duration::from_millis(900))
            .runtime_response_timeout_for_testing(Duration::from_secs(1))
            .build()
    };
    let mut engine = Engine::open(options()?)?;
    let (entered, held) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    fail::cfg_callback(point, move || {
        entered.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(30)).unwrap();
    })
    .unwrap();

    // Act: withhold the reply until the public caller has given up.
    let result = std::thread::scope(|scope| {
        let first = scope.spawn(|| credit_once(&engine, RESULT, spill));
        held.recv_timeout(Duration::from_secs(30))
            .expect("strict commit at barrier");
        let spilled = !spill_files(directory.path()).is_empty();
        let result = first.join().unwrap();
        release.send(()).unwrap();
        fail::remove(point);
        assert_eq!(spilled, spill);
        result
    });
    drop(scenario);
    assert!(
        matches!(result, Err(MidgeError::OutcomeUnknown(_))),
        "{result:?}"
    );
    std::thread::scope(|scope| {
        let workers = [(); 2].map(|()| scope.spawn(|| credit_once(&engine, RESULT, spill)));
        for worker in workers {
            worker.join().unwrap().unwrap();
        }
    });
    engine.flush_cf(&default_cf(&engine))?;
    engine.compact_all()?;
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);

    // Assert
    let mut reopened = Engine::open(options()?)?;
    credit_once(&reopened, RESULT, spill)?;
    assert!(matches!(credit_once(&reopened, b"credit-2", spill),
        Err(MidgeError::InvalidArgument(message)) if message == "operation ID reused"));
    let read = reopened.begin_tx(default_cf(&reopened).id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(BALANCE)?.as_deref(), Some(&[1][..]));
    assert_eq!(read.get(RECEIPT)?.as_deref(), Some(RESULT));
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}

#[test]
fn should_credit_once_when_a_strict_commit_reply_is_lost() {
    // Arrange
    let boundaries = [
        "midge::wal::txn_after_commit_append_before_sync",
        "midge::wal::txn_after_sync_before_ack",
    ];
    for spill in [false, true] {
        for point in boundaries {
            // Act
            let result = exercise_lost_reply(point, spill);

            // Assert
            assert!(result.is_ok(), "{point}, spill={spill}: {result:?}");
        }
    }
}
