//! Deterministic public admission rejection while real pressure recovery is held.
use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use std::time::Duration;

const OVERLAP_ANCHOR: &[u8] = b"held-l0-pressure/anchor";

#[test]
fn should_resume_admission_when_the_l0_publisher_is_released() -> MidgeResult<()> {
    // Arrange
    let _scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .memory_budget(cntryl_midge::MemoryBudget::Bytes(64 * 1024 * 1024))
        .compaction_concurrency_for_testing(1)
        .background_compaction_for_testing(true)
        .build()?;
    let trigger = options.derived_for_testing().l0_compaction_trigger;
    let mut engine = Engine::open(options)?;
    let family = engine.create_column_family("pressure")?;
    let hook = "midge::compaction::after_private_output_verified";
    let (entered, held) = crossbeam::channel::bounded(1);
    let (release, wait) = crossbeam::channel::bounded(1);
    fail::cfg_callback(hook, move || {
        entered.send(()).unwrap();
        wait.recv_timeout(Duration::from_secs(60))
            .expect("publication released");
    })
    .unwrap();

    // Act: flush overlapping L0 files until the admission gate rejects a write.
    let mut rejected = None;
    for index in 0..64 {
        match commit_pressure_attempt(&engine, &family, index, b"attempt-value") {
            Ok(()) => engine.flush_cf(&family)?,
            Err(MidgeError::WriteStall(_)) => {
                rejected = Some(index);
                break;
            }
            Err(error) => return Err(error),
        }
    }
    held.recv_timeout(Duration::from_secs(30))
        .expect("held an actual publication");
    let index = rejected.expect("bounded L0 admission");
    let before = engine.metrics().get_runtime_metrics()?;
    assert_eq!(before.active_compactions, 1);
    assert!(before.compacting_ssts > 0);
    release.send(()).unwrap();
    fail::remove(hook);

    // Assert: no manual maintenance is needed to admit the retry or drain the debt.
    assert!(engine.wait_for_write_stall_clear(family.id(), Duration::from_secs(30))?);
    commit_pressure_attempt(&engine, &family, index, b"retry-value")?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let layout = engine.metrics().get_storage_layout()?;
        let l0 = layout
            .levels
            .iter()
            .find(|level| level.level == 0)
            .map_or(0, |level| level.file_count);
        if l0 < trigger && layout.compacting_ssts.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "stalled with {l0} L0 files"
        );
        std::thread::yield_now();
    }
    let after = engine.metrics().get_runtime_metrics()?;
    assert!(after.compactions_run > before.compactions_run);
    let memory = after.memory_budget.unwrap();
    assert!(memory.peak_bytes <= memory.limit_bytes);
    assert_values(&engine, &family, index, true);
    engine.shutdown(Duration::from_secs(10))
}

#[test]
fn should_reject_before_wal_when_l0_pressure_recovery_is_held() {
    // Arrange: the hook defers pressure-compaction admission without blocking
    // the event loop, so every public write and metrics request can complete.
    let scenario = fail::FailScenario::setup();
    let held = "midge::compaction::defer_pressure_recovery";
    fail::cfg(held, "return").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let options = || {
        OpenOptions::local(dir.path())
            .background_compaction_for_testing(false)
            .build()
            .unwrap()
    };
    let mut engine = Engine::open(options()).unwrap();
    let cf = engine.create_column_family("held-l0-pressure").unwrap();
    let mut rejected = None;

    // Act: grow genuine L0 debt until admission deterministically rejects.
    for index in 0_u32..64 {
        let before = engine.metrics().get_runtime_metrics().unwrap();
        match commit_pressure_attempt(&engine, &cf, index, b"attempt-value") {
            Ok(()) => engine.flush_cf(&cf).unwrap(),
            Err(MidgeError::WriteStall(_)) => {
                let after = engine.metrics().get_runtime_metrics().unwrap();
                assert_eq!(after.wal_append_count, before.wal_append_count);
                assert_eq!(after.current_sequence, before.current_sequence);
                let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
                assert_eq!(read.get(&index.to_be_bytes()).unwrap(), None);
                let prior = index.checked_sub(1).map(u32::to_be_bytes);
                assert_eq!(
                    read.get(OVERLAP_ANCHOR).unwrap().as_deref(),
                    prior.as_ref().map(<[u8; 4]>::as_slice)
                );
                rejected = Some(index);
                break;
            }
            Err(error) => panic!("unexpected write rejection: {error}"),
        }
    }
    let index = rejected.expect("held recovery must force public WriteStall coverage on every run");
    let counts = cntryl_midge::__internal::diagnostics::write_admission_snapshot(&engine);
    assert_eq!(counts.commit_write_stall_total, 1);
    assert_eq!(
        counts.l0_total, 1,
        "the runtime L0 gate must reject the commit"
    );
    assert_eq!(counts.ingest_hint_total, 0);
    assert_eq!(
        counts.queue_total + counts.cloud_generation_total + counts.cloud_wal_total,
        0
    );
    let before_recovery = engine.metrics().get_runtime_metrics().unwrap();
    assert_eq!(before_recovery.compactions_run, 0);
    fail::remove(held);
    assert!(engine
        .wait_for_write_stall_clear(cf.id(), Duration::from_secs(10))
        .unwrap());

    // Assert: release publishes actual compaction; recovery must still omit
    // the rejected attempt before any retry could overwrite leaked WAL data.
    wait_for_compaction(&engine);
    engine.shutdown(Duration::from_secs(10)).unwrap();
    drop(engine);
    scenario.teardown();
    let mut reopened = Engine::open(options()).unwrap();
    let cf = reopened.get_column_family("held-l0-pressure").unwrap();
    assert_values(&reopened, &cf, index, false);

    commit_pressure_attempt(&reopened, &cf, index, b"retry-value").unwrap();
    reopened.flush_cf(&cf).unwrap();
    reopened.shutdown(Duration::from_secs(10)).unwrap();
    drop(reopened);
    let mut reopened = Engine::open(options()).unwrap();
    let cf = reopened.get_column_family("held-l0-pressure").unwrap();
    assert_values(&reopened, &cf, index, true);
    reopened.shutdown(Duration::from_secs(10)).unwrap();
}

fn commit_pressure_attempt(
    engine: &Engine,
    cf: &cntryl_midge::ColumnFamilyHandle,
    index: u32,
    value: &[u8],
) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    tx.put(index.to_be_bytes().to_vec(), value.to_vec(), None)?;
    tx.put(OVERLAP_ANCHOR.to_vec(), index.to_be_bytes().to_vec(), None)?;
    tx.commit(WriteOptions::strict()).map(drop)
}

fn wait_for_compaction(engine: &Engine) {
    let started = std::time::Instant::now();
    loop {
        let metrics = engine.metrics().get_runtime_metrics().unwrap();
        if metrics.compactions_run > 0 && metrics.compaction_bytes_rewritten > 0 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "released pressure recovery must publish and account for a real compaction"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn assert_values(
    engine: &Engine,
    cf: &cntryl_midge::ColumnFamilyHandle,
    rejected: u32,
    retried: bool,
) {
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
    for acknowledged in 0..rejected {
        assert_eq!(
            read.get(&acknowledged.to_be_bytes()).unwrap().as_deref(),
            Some(b"attempt-value".as_slice())
        );
    }
    assert_eq!(
        read.get(&rejected.to_be_bytes()).unwrap().as_deref(),
        retried.then_some(b"retry-value".as_slice())
    );
    let anchor = if retried {
        Some(rejected)
    } else {
        rejected.checked_sub(1)
    }
    .map(u32::to_be_bytes);
    assert_eq!(
        read.get(OVERLAP_ANCHOR).unwrap().as_deref(),
        anchor.as_ref().map(<[u8; 4]>::as_slice)
    );
}
