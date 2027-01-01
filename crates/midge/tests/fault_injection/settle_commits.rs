//! `Engine::settle_commits` waits for the commits that are still open.
use crate::spill_fixture::{default_cf, fill_transaction, spill_files};
use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

/// Long enough that only a hang ends it.
const HANG_LIMIT: Duration = Duration::from_mins(1);
/// Expires while the commit is still held, however slow the machine is.
const SHORT_WAIT: Duration = Duration::from_millis(100);

#[derive(Clone, Copy)]
enum Payload {
    Resident,
    Spilled,
}

#[derive(Clone, Copy, PartialEq)]
enum Caller {
    /// Still waits when the check is released, so the commit applies.
    Waits,
    /// Gave up while the commit was held, which also expires its check.
    GivesUp,
}

/// Holds one commit in its check and checks that settle reports it open until
/// it is released.
fn settle_a_held_commit(payload: Payload, caller: Caller) -> MidgeResult<()> {
    // Arrange: a published SST makes the assertion check leave the event loop.
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let response_timeout = match caller {
        Caller::Waits => HANG_LIMIT,
        Caller::GivesUp => Duration::from_secs(1),
    };
    let options = OpenOptions::local(directory.path())
        .transaction_memory_pool_size_for_testing(8 * 1024)
        .background_compaction_for_testing(false)
        .storage_io_timeout_for_testing(Duration::from_millis(900))
        .runtime_response_timeout_for_testing(response_timeout)
        .build()?;
    let mut engine = Engine::open(options)?;
    let family = default_cf(&engine);
    let mut seed = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)?;
    seed.commit(WriteOptions::strict())?;
    engine.flush_cf(&family)?;
    let hook = match payload {
        Payload::Resident => "midge::validation::before_snapshot_reads",
        Payload::Spilled => "midge::validation::before_spill_snapshot_reads",
    };
    let (entered, held) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded::<()>(1);
    fail::cfg_callback(hook, move || {
        let _ = entered.try_send(());
        let _ = resume.recv_timeout(HANG_LIMIT);
    })
    .unwrap();

    // Act
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.assert_value(b"seed".to_vec(), Some(b"value".to_vec()))?;
    tx.put(b"late".to_vec(), b"value".to_vec(), None)?;
    if matches!(payload, Payload::Spilled) {
        fill_transaction(&mut tx, "payload", 4, 8 * 1024);
        assert!(!spill_files(directory.path()).is_empty());
    }
    let (committed, open, still_open, settled) = std::thread::scope(|scope| {
        let commit = scope.spawn(|| tx.commit(WriteOptions::strict()));
        held.recv_timeout(HANG_LIMIT).expect("commit held");
        let mut commit = Some(commit);
        let gave_up = (caller == Caller::GivesUp).then(|| commit.take().unwrap().join().unwrap());
        let open = engine.settle_commits(family.id(), SHORT_WAIT);
        let still_open = engine.settle_commits(family.id(), SHORT_WAIT);
        release.send(()).unwrap();
        let settled = engine.settle_commits(family.id(), HANG_LIMIT);
        let committed = gave_up.unwrap_or_else(|| commit.take().unwrap().join().unwrap());
        (committed, open, still_open, settled)
    });

    // Assert
    assert!(!open?, "settle answered while a commit was held");
    assert!(!still_open?, "a timed out settle must be repeatable");
    assert!(settled?);
    fail::remove(hook);
    drop(scenario);
    let expected = match caller {
        Caller::Waits => {
            assert!(committed.is_ok(), "{committed:?}");
            Some(b"value".as_slice())
        }
        Caller::GivesUp => {
            assert!(
                matches!(committed, Err(MidgeError::OutcomeUnknown(_))),
                "{committed:?}"
            );
            None
        }
    };
    let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"late")?.as_deref(), expected);
    drop(read);
    engine.shutdown(Duration::from_secs(30))
}

#[test]
fn should_show_every_earlier_commit_when_settle_returns() -> MidgeResult<()> {
    settle_a_held_commit(Payload::Resident, Caller::Waits)
}

#[test]
fn should_show_a_spilled_commit_when_settle_returns() -> MidgeResult<()> {
    settle_a_held_commit(Payload::Spilled, Caller::Waits)
}

#[test]
fn should_report_open_commits_until_they_settle_when_the_timeout_expires() -> MidgeResult<()> {
    settle_a_held_commit(Payload::Resident, Caller::GivesUp)
}
