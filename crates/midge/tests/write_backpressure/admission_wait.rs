//! Commits that wait for room with `WriteOptions::with_admission_timeout`.

use crate::spill_fixture::{assert_spill_members, fill_transaction, spill_files};
use cntryl_midge::{
    ColumnFamilyHandle, Engine, Goal, MidgeError, MidgeResult, OpenOptions, TransactionMode,
    WriteBackpressureConfig, WriteOptions, WriteStallReason,
};
use std::path::Path;
use std::thread::ScopedJoinHandle;
use std::time::Duration;

/// Long enough that only a hang ends it.
const HANG_LIMIT: Duration = Duration::from_mins(1);
/// A settle that finds nothing open answers well within this.
const SETTLE_PROBE: Duration = Duration::from_millis(500);
const LATE: &[u8] = b"late";

/// Compaction debt of any size stops writes, and nothing compacts by itself.
fn debt_limit() -> WriteBackpressureConfig {
    WriteBackpressureConfig {
        pending_compaction_hard_limit: Some(2),
        ..Default::default()
    }
}

fn options(path: &Path) -> OpenOptions {
    OpenOptions::local(path)
        .goal(Goal::Economy)
        .background_compaction_for_testing(false)
        .write_backpressure_for_testing(debt_limit())
        .transaction_memory_pool_size_for_testing(8 * 1024)
        .build()
        .expect("local options")
}

fn waiting() -> WriteOptions {
    WriteOptions::strict().with_admission_timeout(HANG_LIMIT)
}

fn put(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    key: &[u8],
    opts: WriteOptions,
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), b"value".to_vec(), None)?;
    tx.commit(opts)
}

/// Flush L0 files until compaction debt refuses writes. Only `compact_all`
/// clears it.
fn stall(engine: &Engine, family: &ColumnFamilyHandle, opts: WriteOptions) {
    for ordinal in 0..64_u32 {
        match put(engine, family, &ordinal.to_be_bytes(), opts) {
            Ok(()) => engine.flush_cf(family).expect("flush"),
            Err(MidgeError::WriteStall(stall)) => {
                assert_eq!(stall.reason(), WriteStallReason::CompactionDebt);
                return;
            }
            Err(error) => panic!("unexpected write failure: {error}"),
        }
    }
    panic!("writes never stalled");
}

/// Return once the engine holds `commit` open.
fn wait_until_waiting<T>(
    engine: &Engine,
    family: &ColumnFamilyHandle,
    commit: &ScopedJoinHandle<'_, T>,
) {
    while !commit.is_finished() {
        if !engine
            .settle_commits(family.id(), SETTLE_PROBE)
            .expect("settle")
        {
            return;
        }
        std::thread::yield_now();
    }
    panic!("the commit did not wait for room");
}

fn read(engine: &Engine, family: &ColumnFamilyHandle, key: &[u8]) -> Option<bytes::Bytes> {
    engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("begin read")
        .get(key)
        .expect("get")
}

struct Database {
    directory: tempfile::TempDir,
    engine: Engine,
    family: ColumnFamilyHandle,
}

impl Database {
    fn stalled() -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let engine = Engine::open(options(directory.path())).expect("open");
        let family = engine.create_column_family("pressure").expect("family");
        stall(&engine, &family, WriteOptions::strict());
        Self {
            directory,
            engine,
            family,
        }
    }

    /// Shut down, open again and read `key`.
    fn read_after_reopen(mut self, key: &[u8]) -> Option<bytes::Bytes> {
        self.engine.shutdown(HANG_LIMIT).expect("shutdown");
        drop(self.engine);
        let mut reopened = Engine::open(options(self.directory.path())).expect("reopen");
        let family = reopened.get_column_family("pressure").expect("family");
        let value = read(&reopened, &family, key);
        reopened.shutdown(HANG_LIMIT).expect("shutdown");
        value
    }
}

#[test]
fn should_commit_without_a_second_attempt_when_room_appears_before_the_admission_deadline() {
    // Arrange
    let database = Database::stalled();
    let (engine, family) = (&database.engine, &database.family);

    // Act
    let committed = std::thread::scope(|scope| {
        let commit = scope.spawn(|| put(engine, family, LATE, waiting()));
        wait_until_waiting(engine, family, &commit);
        engine.compact_all().expect("compact");
        commit.join().expect("commit thread")
    });

    // Assert
    committed.expect("commit after room appeared");
    assert!(database.read_after_reopen(LATE).is_some());
}

#[test]
fn should_refuse_definitely_when_the_admission_deadline_passes() {
    // Arrange
    let database = Database::stalled();
    let (engine, family) = (&database.engine, &database.family);
    let timeout = Duration::from_millis(300);
    let started = std::time::Instant::now();

    // Act
    let refused = put(
        engine,
        family,
        LATE,
        WriteOptions::strict().with_admission_timeout(timeout),
    );
    let waited = started.elapsed();
    engine.compact_all().expect("compact");
    put(engine, family, b"after", WriteOptions::strict()).expect("room again");

    // Assert
    assert!(waited >= timeout, "refused after {waited:?}: {refused:?}");
    let error = refused.expect_err("no room before the deadline");
    assert!(error.is_definite_refusal(), "{error}");
    assert!(
        matches!(&error, MidgeError::WriteStall(stall)
            if stall.reason() == WriteStallReason::CompactionDebt),
        "{error}"
    );
    assert_eq!(database.read_after_reopen(LATE), None);
}

#[test]
fn should_refuse_at_once_when_the_refusal_can_never_clear() -> MidgeResult<()> {
    // Arrange: one transaction larger than a commit may ever be.
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "never-clears")
            .local_storage_budget(256 * 1024 * 1024)
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let family = engine.get_column_family("default").expect("family");
    let limit = engine.max_transaction_bytes().expect("limit");
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    for ordinal in 0..=u32::try_from(limit >> 20).expect("small limit") {
        tx.put(ordinal.to_be_bytes().to_vec(), vec![b'x'; 1 << 20], None)?;
    }

    // Act: the test would hang if the engine waited for the deadline.
    let refused = tx.commit(WriteOptions::buffered().with_admission_timeout(Duration::MAX));

    // Assert
    // The flush staging window is smaller than the transaction.
    assert!(
        matches!(refused, Err(MidgeError::NoSpace(_))),
        "{refused:?}"
    );
    engine.shutdown(HANG_LIMIT)
}

#[test]
fn should_wait_for_parked_commits_when_settling() {
    // Arrange
    let database = Database::stalled();
    let (engine, family) = (&database.engine, &database.family);

    // Act
    let (open, settled, seen) = std::thread::scope(|scope| {
        let commit = scope.spawn(|| put(engine, family, LATE, waiting()));
        wait_until_waiting(engine, family, &commit);
        let open = engine.settle_commits(family.id(), SETTLE_PROBE);
        engine.compact_all().expect("compact");
        let settled = engine.settle_commits(family.id(), HANG_LIMIT);
        let seen = read(engine, family, LATE);
        commit.join().expect("commit thread").expect("commit");
        (open, settled, seen)
    });

    // Assert
    assert!(!open.expect("settle"), "a parked commit is open");
    assert!(settled.expect("settle"));
    assert!(seen.is_some());
}

#[test]
fn should_answer_every_parked_commit_when_the_engine_shuts_down() {
    // Arrange
    let Database {
        directory,
        mut engine,
        family,
    } = Database::stalled();
    let writers = [b"first".as_slice(), b"second"].map(|key| {
        let mut tx = engine
            .begin_tx(family.id(), TransactionMode::ReadWrite)
            .expect("begin");
        tx.put(key.to_vec(), b"value".to_vec(), None).expect("put");
        std::thread::spawn(move || tx.commit(waiting()))
    });
    while engine
        .settle_commits(family.id(), SETTLE_PROBE)
        .expect("settle")
    {
        assert!(
            writers.iter().all(|writer| !writer.is_finished()),
            "the commits did not wait for room"
        );
    }

    // Act: busy transactions refuse the first call, as without a wait.
    let first = engine.shutdown(HANG_LIMIT);
    let answers = writers.map(|writer| writer.join().expect("commit thread"));
    let second = engine.shutdown(HANG_LIMIT);

    // Assert
    assert!(matches!(first, Err(MidgeError::Busy(_))), "{first:?}");
    for answer in answers {
        assert!(
            matches!(&answer, Err(MidgeError::WriteStall(stall))
                if stall.reason() == WriteStallReason::ShuttingDown),
            "{answer:?}"
        );
    }
    second.expect("shutdown");
    drop(engine);
    let mut reopened = Engine::open(options(directory.path())).expect("reopen");
    let family = reopened.get_column_family("pressure").expect("family");
    assert_eq!(read(&reopened, &family, b"first"), None);
    assert_eq!(read(&reopened, &family, b"second"), None);
    reopened.shutdown(HANG_LIMIT).expect("shutdown");
}

#[test]
fn should_answer_every_parked_commit_when_its_family_is_dropped() {
    // Arrange
    let database = Database::stalled();
    let (engine, family) = (&database.engine, &database.family);

    // Act
    let refused = std::thread::scope(|scope| {
        let commit = scope.spawn(|| put(engine, family, LATE, waiting()));
        wait_until_waiting(engine, family, &commit);
        engine
            .drop_column_family_discarding_unflushed(family.id())
            .expect("drop");
        commit.join().expect("commit thread")
    });

    // Assert
    assert!(
        matches!(&refused, Err(MidgeError::InvalidArgument(message)) if message.contains("dropped")),
        "{refused:?}"
    );
}

#[test]
fn should_apply_a_spilled_commit_once_when_it_waited_for_room() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let mut engine = Engine::open(options(directory.path())).expect("open");
    let family = engine.get_column_family("default").expect("family");
    stall(&engine, &family, WriteOptions::strict());
    let mut tx = engine
        .begin_tx(family.id(), TransactionMode::ReadWrite)
        .expect("begin");
    fill_transaction(&mut tx, "spilled", 4, 8 * 1024);
    assert_ne!(spill_files(directory.path()), [] as [std::path::PathBuf; 0]);

    // Act
    let committed = std::thread::scope(|scope| {
        let commit = scope.spawn(|| tx.commit_with_sequence(waiting()));
        wait_until_waiting(&engine, &family, &commit);
        engine.compact_all().expect("compact");
        commit.join().expect("commit thread")
    });
    let next = {
        let tx = engine
            .begin_tx(family.id(), TransactionMode::ReadOnly)
            .expect("begin");
        tx.commit_with_sequence(WriteOptions::strict())
            .expect("read only")
    };

    // Assert: one application took one sequence range.
    assert_eq!(committed.expect("spilled commit"), next);
    assert_spill_members(&engine, "spilled", 4, Some(&vec![b'x'; 8 * 1024]));
    engine.shutdown(HANG_LIMIT).expect("shutdown");
}

#[test]
fn should_commit_after_waiting_when_the_database_is_cloud_backed() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "admission-wait")
            .goal(Goal::Economy)
            .local_storage_budget(256 * 1024 * 1024)
            .background_compaction_for_testing(false)
            .write_backpressure_for_testing(debt_limit())
            .build()?,
    )?;
    let family = engine.get_column_family("default").expect("family");
    let opts = WriteOptions::strict();
    stall(&engine, &family, opts);

    // Act
    let committed = std::thread::scope(|scope| {
        let commit = scope.spawn(|| {
            put(
                &engine,
                &family,
                LATE,
                opts.with_admission_timeout(HANG_LIMIT),
            )
        });
        wait_until_waiting(&engine, &family, &commit);
        engine.compact_all().expect("compact");
        commit.join().expect("commit thread")
    });

    // Assert
    committed?;
    assert!(read(&engine, &family, LATE).is_some());
    engine.shutdown(HANG_LIMIT)
}

#[test]
fn should_apply_a_checked_commit_when_a_rebuild_makes_room_in_memory_mode() {
    // Arrange
    let crate::memory_pressure::FullMemory {
        engine,
        holder,
        waiting,
    } = crate::memory_pressure::fill_memory();
    let family = engine.get_column_family("default").expect("family");

    // Act
    let committed = std::thread::scope(|scope| {
        let commit = scope.spawn(|| {
            waiting.commit(WriteOptions::best_effort().with_admission_timeout(HANG_LIMIT))
        });
        wait_until_waiting(&engine, &family, &commit);
        drop(holder);
        commit.join().expect("commit thread")
    });

    // Assert
    committed.expect("commit");
    let read = engine
        .begin_tx(family.id(), TransactionMode::ReadOnly)
        .expect("read");
    assert!(read
        .get(crate::memory_pressure::LATE)
        .expect("get")
        .is_some());
}
