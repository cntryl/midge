//! A commit must finish while other clients keep writing.

use super::*;
use cntryl_midge_core::io::{FsPath, ReadFs};
use cntryl_midge_core::simulation::{clock::SimulatedClock, crash_fs::CrashDevice};
use crossbeam::channel::{bounded, Receiver, Sender};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

const LEASE_TTL: Duration = Duration::from_secs(30);
const WAIT: Duration = Duration::from_secs(5);

fn open_crash_device(
    directory: &std::path::Path,
    device: &CrashDevice,
    clock: SimulatedClock,
) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(directory)
            .background_compaction(false)
            .lease_ttl(LEASE_TTL)
            .lease_clock_skew_tolerance(Duration::ZERO)
            .lease_clock_for_testing(Arc::new(clock))
            .filesystem_for_testing(Arc::new(device.fs()))
            .build()?,
    )
}

fn root_bytes(fs: &dyn ReadFs) -> bytes::Bytes {
    let file = fs.open_read(&FsPath::new("ROOT")).expect("open ROOT");
    file.read_at(0, file.len().expect("ROOT length"))
        .expect("read ROOT")
}

fn wal_length(fs: &dyn ReadFs) -> u64 {
    fs.open_read(&cntryl_midge_durability::selection::local::segment_path(1))
        .expect("open first WAL segment")
        .len()
        .expect("first WAL segment length")
}

fn hold_next_root_publication() -> (Receiver<()>, Sender<()>) {
    let (entered, waiting) = bounded(1);
    let (release, held) = bounded(1);
    let first_publication = AtomicBool::new(true);
    fail::cfg_callback("midge::selection::before_root_replace", move || {
        if first_publication.swap(false, Ordering::AcqRel) {
            let _ = entered.send(());
            let _ = held.recv();
        }
    })
    .expect("hold the next WAL publication");
    (waiting, release)
}

#[test]
fn should_enqueue_next_buffered_write_while_earlier_root_publication_is_held() -> MidgeResult<()> {
    exercise_held_buffered_publication(false)?;
    Ok(())
}

#[test]
fn should_prepare_next_buffered_write_while_earlier_root_publication_is_held() -> MidgeResult<()> {
    // Arrange
    let wait_for_preparation = true;

    // Act
    let prepared = exercise_held_buffered_publication(wait_for_preparation)?;

    // Assert
    assert!(
        prepared,
        "the next buffered write was enqueued but did not prepare before ROOT resumed"
    );
    Ok(())
}

fn observe_buffered_submission(
    inbox: &Sender<crate::runtime::RuntimeMsg>,
    prepared: &Receiver<()>,
    wait_for_preparation: bool,
) -> bool {
    if wait_for_preparation {
        let prepared = prepared.recv_timeout(WAIT).is_ok();
        assert!(
            prepared || inbox.len() == 1,
            "second write was not submitted"
        );
        return prepared;
    }
    let deadline = Instant::now() + WAIT;
    loop {
        if prepared.try_recv().is_ok() {
            return true;
        }
        if inbox.len() == 1 {
            return false;
        }
        assert!(Instant::now() < deadline, "second write was not submitted");
        std::thread::yield_now();
    }
}

fn crash_while_root_is_held(
    engine: &Engine,
    device: &CrashDevice,
    family: u32,
    wait_for_preparation: bool,
) -> MidgeResult<(CrashDevice, bool)> {
    let fs = device.fs();
    let selected = root_bytes(&fs);
    let selected_end = wal_length(&fs);

    // Act
    std::thread::scope(|threads| {
        let (root_waiting, release_root) = hold_next_root_publication();
        let (ack_first, first_ack) = bounded(1);
        let (start_second, wait_second) = bounded(1);
        let writer = threads.spawn(move || -> MidgeResult<u64> {
            let mut first = engine.begin_tx(family, TransactionMode::ReadWrite)?;
            // Exceed the default 64 KiB sync threshold with one buffered put.
            first.put(b"first".to_vec(), vec![b'a'; 96 * 1024], None)?;
            let sequence = first.commit_with_sequence(WriteOptions::buffered())?;
            ack_first.send(sequence).expect("report the first ack");
            wait_second
                .recv_timeout(WAIT)
                .expect("start the next write");
            let mut second = engine.begin_tx(family, TransactionMode::ReadWrite)?;
            assert_eq!(second.start_sequence(), sequence);
            second.put(b"second".to_vec(), b"next".to_vec(), None)?;
            second.commit_with_sequence(WriteOptions::buffered())
        });
        let first_sequence = first_ack.recv_timeout(WAIT).expect("first buffered ack");
        root_waiting
            .recv_timeout(WAIT)
            .expect("first WAL reached ROOT");
        let first_end = wal_length(&fs);
        assert!(first_end > selected_end, "first write must be in the WAL");
        let inbox = &engine.runtime_handle.msg_tx;
        assert!(
            inbox.is_empty(),
            "only the second write should enter the inbox"
        );
        let (report_prepared, second_prepared) = bounded(1);
        fail::cfg_callback("midge::wal::after_transaction_preparation", move || {
            let _ = report_prepared.try_send(());
        })
        .expect("observe preparation after the first buffered acknowledgment");
        start_second
            .send(())
            .expect("let the same writer submit again");

        // Assert that submission or preparation has no durable or visible effect.
        let prepared = observe_buffered_submission(inbox, &second_prepared, wait_for_preparation);
        assert!(
            !writer.is_finished(),
            "second write acknowledged before append"
        );
        assert_eq!(
            wal_length(&fs),
            first_end,
            "second write appended too early"
        );
        assert_eq!(
            root_bytes(&fs),
            selected,
            "selected prefix advanced too early"
        );
        let snapshot = engine.begin_tx(family, TransactionMode::ReadOnly)?;
        assert_eq!(snapshot.start_sequence(), first_sequence);
        assert!(snapshot.get(b"second")?.is_none());
        drop(snapshot);
        let crash_image = device.fork();
        crash_image.process_crash();

        release_root.send(()).expect("resume the first publication");
        let second_sequence = writer.join().expect("foreground writer completed")?;
        assert!(second_sequence > first_sequence);
        Ok((crash_image, prepared))
    })
}

fn exercise_held_buffered_publication(wait_for_preparation: bool) -> MidgeResult<bool> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let device = CrashDevice::new();
    let clock = SimulatedClock::new();
    let mut engine = open_crash_device(directory.path(), &device, clock.clone())?;
    let family = engine.get_column_family("default").expect("default").id();
    let mut seed = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    seed.put(b"seed".to_vec(), b"durable".to_vec(), None)?;
    seed.commit(WriteOptions::sync())?;
    let (crashed, prepared) =
        crash_while_root_is_held(&engine, &device, family, wait_for_preparation)?;
    scenario.teardown();
    engine.shutdown(WAIT)?;

    let recovery_clock = clock.fork();
    recovery_clock.advance(LEASE_TTL * 2);
    let mut recovered = open_crash_device(directory.path(), &crashed, recovery_clock)?;
    let snapshot = recovered.begin_tx(family, TransactionMode::ReadOnly)?;
    assert_eq!(
        snapshot.get(b"seed")?.as_deref(),
        Some(b"durable".as_slice())
    );
    assert!(snapshot.get(b"first")?.is_none());
    assert!(snapshot.get(b"second")?.is_none());
    drop(snapshot);
    recovered.shutdown(WAIT)?;
    Ok(prepared)
}

fn open(directory: &std::path::Path) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(directory)
            .memory_budget(crate::MemoryBudget::Bytes(1024 * 1024 * 1024))
            .transaction_memory_pool_size(1024 * 1024)
            // Long enough that only a commit without progress runs into them.
            .storage_io_timeout(Duration::from_mins(1))
            .runtime_response_timeout(Duration::from_mins(2))
            .build()?,
    )
}

fn put(engine: &Engine, family: u32, key: Vec<u8>) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    write.put(key, b"value".to_vec(), None)?;
    write.commit(WriteOptions::best_effort())
}

/// Runs `commit` while a client overwrites small keys in `busy`, waiting
/// `pause` after every commit.
fn with_steady_writes<T>(
    engine: &Engine,
    busy: u32,
    pause: Duration,
    commit: impl FnOnce() -> T,
) -> T {
    let stop = AtomicBool::new(false);
    let written = AtomicU64::new(0);
    std::thread::scope(|threads| {
        let writer = threads.spawn(|| -> MidgeResult<()> {
            let mut index = 0u32;
            while !stop.load(Ordering::Relaxed) {
                index = (index + 1) % 512;
                put(engine, busy, format!("busy-{index}").into_bytes())?;
                written.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(pause);
            }
            Ok(())
        });
        while written.load(Ordering::Relaxed) < 10 && !writer.is_finished() {
            std::thread::yield_now();
        }
        let result = commit();
        stop.store(true, Ordering::Relaxed);
        writer
            .join()
            .expect("the steady writer does not panic")
            .expect("every steady write is accepted");
        result
    })
}

const BULK_WRITES: u32 = 1024;

/// 4 MiB, well above the 1 MiB transaction pool.
fn bulk_write(engine: &Engine, family: u32, round: u8, checked: bool) -> MidgeResult<()> {
    let mut write = engine.begin_tx(family, TransactionMode::ReadWrite)?;
    for index in 0..BULK_WRITES {
        let mut key = vec![b'k', round];
        key.extend_from_slice(&index.to_be_bytes());
        if checked {
            write.insert(key, vec![round; 4096], None)?;
        } else {
            write.put(key, vec![round; 4096], None)?;
        }
    }
    write.commit(WriteOptions::best_effort())
}

/// Commit a bulk write beside a client that writes to `busy_family`, or to the
/// bulk write's own family. Returns the result and the check's passes.
fn commit_beside_steady_writes(
    same_family: bool,
    checked: bool,
) -> MidgeResult<(MidgeResult<()>, u64)> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let mut engine = open(directory.path())?;
    let bulk = engine.create_column_family("bulk")?;
    let other = engine.create_column_family("busy")?;
    put(&engine, bulk.id(), b"seed".to_vec())?;
    engine.flush_cf(&bulk)?;
    let passes = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&passes);
    fail::cfg_callback(
        "midge::validation::before_spill_snapshot_reads",
        move || {
            count.fetch_add(1, Ordering::Relaxed);
        },
    )
    .expect("count validation passes");

    let busy = if same_family { bulk.id() } else { other.id() };
    let result = with_steady_writes(&engine, busy, Duration::from_millis(2), || {
        bulk_write(&engine, bulk.id(), 1, checked)
    });
    let passes = passes.load(Ordering::Relaxed);

    if result.is_ok() {
        let read = engine.begin_tx(bulk.id(), TransactionMode::ReadOnly)?;
        let mut last = vec![b'k', 1];
        last.extend_from_slice(&(BULK_WRITES - 1).to_be_bytes());
        assert_eq!(read.get(&last)?.map(|value| value.len()), Some(4096));
    }
    engine.shutdown(Duration::from_secs(20))?;
    Ok((result, passes))
}

#[test]
fn should_commit_spilled_writes_when_another_family_keeps_writing() -> MidgeResult<()> {
    // Arrange: the bulk writes are plain, so nothing has to be checked.
    let (same_family, checked) = (false, false);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert_eq!(passes, 0, "a plain write needs no check");
    Ok(())
}

#[test]
fn should_commit_spilled_inserts_when_another_family_keeps_writing() -> MidgeResult<()> {
    // Arrange
    let (same_family, checked) = (false, true);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert_eq!(passes, 1, "another family does not restart the check");
    Ok(())
}

#[test]
fn should_commit_spilled_inserts_when_their_own_family_keeps_writing() -> MidgeResult<()> {
    // Arrange
    let (same_family, checked) = (true, true);

    // Act
    let (result, passes) = commit_beside_steady_writes(same_family, checked)?;

    // Assert: writes to the family wait at the latest during the fourth pass.
    assert!(result.is_ok(), "{passes} passes: {result:?}");
    assert!(passes <= 5, "the check restarted {passes} times");
    Ok(())
}
