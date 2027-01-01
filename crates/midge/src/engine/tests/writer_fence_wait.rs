//! A commit that times out before anything is queued for the WAL must not stop
//! the writes that follow it. One that times out after its append may be in the
//! WAL, so it must.

use super::*;
use cntryl_midge_core::io::{Fs, FsPath, ReadFs};

const WRITER_FENCE: &str = ".midge_writer_effect.v2.lock";

fn open(directory: &std::path::Path, transaction_pool: usize) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(directory)
            .transaction_memory_pool_size_for_testing(transaction_pool)
            .storage_io_timeout_for_testing(Duration::from_secs(1))
            .runtime_response_timeout_for_testing(Duration::from_secs(30))
            .build()?,
    )
}

fn put(engine: &Engine, key: &[u8], options: WriteOptions) -> MidgeResult<()> {
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(key.to_vec(), vec![7; 8 * 1024], None)?;
    write.commit(options)?;
    Ok(())
}

/// Whether each key is present after a reopen.
fn present_after_reopen(directory: &std::path::Path, keys: &[&[u8]]) -> MidgeResult<Vec<bool>> {
    let mut reopened = Engine::open(OpenOptions::local(directory).build()?)?;
    let read = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
    let present = keys
        .iter()
        .map(|key| read.get(key).map(|value| value.is_some()))
        .collect::<MidgeResult<Vec<_>>>()?;
    drop(read);
    reopened.shutdown(Duration::from_secs(20))?;
    Ok(present)
}

/// What one commit that waited for a busy fence got, and what followed it.
struct BusyFence {
    refused: MidgeResult<()>,
    flushed: MidgeResult<()>,
    later: MidgeResult<()>,
    shutdown: MidgeResult<()>,
    present: Vec<bool>,
}

impl BusyFence {
    /// The refusal is definite, and nothing else was affected by it.
    fn assert_only_refused(&self) {
        let Self {
            refused,
            flushed,
            later,
            shutdown,
            present,
        } = self;
        assert!(
            flushed.is_ok() && later.is_ok() && shutdown.is_ok(),
            "refused: {refused:?}; flush: {flushed:?}; later: {later:?}; shutdown: {shutdown:?}"
        );
        assert!(matches!(refused, Err(MidgeError::Busy(_))), "{refused:?}");
        assert_eq!(*present, [true, false, true]);
    }
}

/// Let one commit wait for the fence until its storage budget ends. A lease
/// renewal holds the same lock across its own disk writes.
fn commit_past_a_busy_fence(
    transaction_pool: usize,
    options: WriteOptions,
) -> MidgeResult<BusyFence> {
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path(), transaction_pool)?;
    put(&engine, b"before", WriteOptions::strict())?;
    let root = cntryl_midge_core::io::RealFs::new(directory.path())
        .map_err(cntryl_midge_core::io::FsError::into_midge)?;
    assert!(
        root.exists(&FsPath::new(WRITER_FENCE))
            .map_err(cntryl_midge_core::io::FsError::into_midge)?,
        "the fixture must hold the engine's own fence"
    );
    let held = loop {
        if let Ok(lock) = root.try_lock_exclusive(&FsPath::new(WRITER_FENCE)) {
            break lock;
        }
        std::thread::sleep(Duration::from_millis(1));
    };

    let refused = put(&engine, b"refused", options);
    drop(held);
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    let flushed = engine.flush_cf(&family);
    let later = put(&engine, b"later", WriteOptions::strict());
    let shutdown = engine.shutdown(Duration::from_secs(20));
    drop(engine);
    let present = present_after_reopen(directory.path(), &[b"before", b"refused", b"later"])?;
    Ok(BusyFence {
        refused,
        flushed,
        later,
        shutdown,
        present,
    })
}

/// Large enough for the test's values, and too small for them.
const POOLS: [usize; 2] = [1024 * 1024, 1024];

#[test]
fn should_accept_later_writes_when_the_writer_fence_was_busy_past_the_storage_timeout(
) -> MidgeResult<()> {
    // Arrange: a commit that stays in memory, and one that spills.
    let [resident, spilled] = POOLS;

    // Act
    let resident = commit_past_a_busy_fence(resident, WriteOptions::strict())?;
    let spilled = commit_past_a_busy_fence(spilled, WriteOptions::strict())?;

    // Assert
    resident.assert_only_refused();
    spilled.assert_only_refused();
    Ok(())
}

#[test]
fn should_accept_later_writes_when_the_fence_was_busy_for_a_buffered_commit() -> MidgeResult<()> {
    // Arrange: a commit that stays in memory, and one that spills.
    let [resident, spilled] = POOLS;

    // Act
    let resident = commit_past_a_busy_fence(resident, WriteOptions::buffered())?;
    let spilled = commit_past_a_busy_fence(spilled, WriteOptions::buffered())?;

    // Assert
    resident.assert_only_refused();
    spilled.assert_only_refused();
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_accept_later_writes_when_a_read_for_a_spilled_check_timed_out() -> MidgeResult<()> {
    // Arrange: the insert spills, and reading the family's SST takes too long.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path(), 1024)?;
    put(&engine, b"before", WriteOptions::strict())?;
    let family = engine
        .get_column_family("default")
        .expect("the default family exists");
    engine.flush_cf(&family)?;
    let mut insert = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    insert.insert(b"refused".to_vec(), vec![7; 8 * 1024], None)?;
    fail::cfg(
        "midge::validation::inject_spill_read_timeout",
        "1*return->off",
    )
    .expect("fail one read");

    // Act
    let refused = insert.commit(WriteOptions::strict());
    let later = put(&engine, b"later", WriteOptions::strict());
    engine.shutdown(Duration::from_secs(20))?;
    drop(engine);
    let present = present_after_reopen(directory.path(), &[b"before", b"refused", b"later"])?;

    // Assert: the check runs before the first append.
    assert!(later.is_ok(), "refused: {refused:?}; later: {later:?}");
    assert!(matches!(refused, Err(MidgeError::Busy(_))), "{refused:?}");
    assert_eq!(present, [true, false, true]);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_stop_the_writer_when_a_commit_times_out_after_its_append() -> MidgeResult<()> {
    for pool in POOLS {
        // Arrange: the record is appended, and its sync outlasts the budget.
        let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
        let _scenario = fail::FailScenario::setup();
        let directory = tempfile::tempdir()?;
        let mut engine = open(directory.path(), pool)?;
        put(&engine, b"before", WriteOptions::strict())?;
        fail::cfg("midge::wal::before_physical_sync", "1*sleep(2500)->off")
            .expect("delay the sync");

        // Act
        let unknown = put(&engine, b"unknown", WriteOptions::strict());
        let later = put(&engine, b"later", WriteOptions::strict());
        let _ = engine.shutdown(Duration::from_secs(20));
        drop(engine);
        let present = present_after_reopen(directory.path(), &[b"before", b"later"])?;

        // Assert: the caller must reconcile, and nothing is written behind an
        // append whose fate is unknown.
        assert!(
            matches!(unknown, Err(MidgeError::OutcomeUnknown(_))),
            "{unknown:?}"
        );
        assert!(later.is_err(), "the writer went on after an unknown append");
        assert_eq!(present, [true, false]);
    }
    Ok(())
}
