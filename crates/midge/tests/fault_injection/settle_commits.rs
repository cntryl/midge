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

/// Holds one commit in its check, lets its caller give up, and checks that
/// settle reports it open until it is released.
fn settle_a_held_commit(payload: Payload) -> MidgeResult<()> {
    // Arrange: a published SST makes the assertion check leave the event loop.
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .transaction_memory_pool_size(8 * 1024)
        .background_compaction(false)
        .storage_io_timeout(Duration::from_millis(900))
        .runtime_response_timeout(Duration::from_secs(1))
        .build()?;
    let mut engine = Engine::open(options)?;
    let family = default_cf(&engine);
    let mut seed = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    seed.put(b"seed".to_vec(), b"value".to_vec(), None)?;
    seed.commit(WriteOptions::sync())?;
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

    // Act: the caller of the held commit stops waiting for it.
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.assert_value(b"seed".to_vec(), Some(b"value".to_vec()))?;
    tx.put(b"late".to_vec(), b"value".to_vec(), None)?;
    if matches!(payload, Payload::Spilled) {
        fill_transaction(&mut tx, "payload", 4, 8 * 1024);
        assert!(!spill_files(directory.path()).is_empty());
    }
    let committed = std::thread::scope(|scope| {
        let commit = scope.spawn(|| tx.commit(WriteOptions::sync()));
        held.recv_timeout(HANG_LIMIT).expect("commit held");
        commit.join().unwrap()
    });
    let open = engine.settle_commits(family.id(), SHORT_WAIT)?;
    let still_open = engine.settle_commits(family.id(), SHORT_WAIT)?;
    release.send(()).unwrap();
    let settled = engine.settle_commits(family.id(), HANG_LIMIT)?;

    // Assert
    assert!(
        matches!(committed, Err(MidgeError::OutcomeUnknown(_))),
        "{committed:?}"
    );
    assert!(!open, "settle answered while a commit was held");
    assert!(!still_open, "a timed out settle must be repeatable");
    assert!(settled);
    fail::remove(hook);
    drop(scenario);
    let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"late")?.as_deref(), Some(b"value".as_slice()));
    drop(read);
    engine.shutdown(Duration::from_secs(30))
}

#[test]
fn should_show_every_earlier_commit_when_settle_returns() -> MidgeResult<()> {
    settle_a_held_commit(Payload::Resident)
}

#[test]
fn should_report_open_commits_and_settle_later_when_the_timeout_expires() -> MidgeResult<()> {
    settle_a_held_commit(Payload::Spilled)
}
