use cntryl_midge::WriteBackpressureConfig;
use cntryl_midge::{Engine, MidgeError, MidgeResult, OpenOptions, TransactionMode, WriteOptions};
use std::time::{Duration, Instant};

#[path = "common/spill_fixture.rs"]
#[allow(dead_code)]
mod spill_fixture;

#[path = "common/memory_pressure.rs"]
mod memory_pressure;

#[path = "write_backpressure/admission_wait.rs"]
mod admission_wait;

fn write(engine: &Engine, ordinal: u32) -> MidgeResult<()> {
    let family = engine.get_column_family("default").unwrap();
    let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    tx.put(ordinal.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.commit(WriteOptions::strict())?;
    Ok(())
}

#[test]
fn should_delay_successful_admission_when_published_l0_reaches_soft_band() -> MidgeResult<()> {
    // Arrange: no concurrent compaction can remove the controlled L0 debt.
    let directory = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .write_backpressure_for_testing(WriteBackpressureConfig {
            l0_soft_limit: Some(1),
            max_admission_delay: Duration::from_millis(20),
            ..Default::default()
        })
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine.get_column_family("default").unwrap();
    write(&engine, 0)?;
    engine.flush_cf(&family)?;
    let before = engine.metrics().get_runtime_metrics()?;

    // Act
    let started = Instant::now();
    write(&engine, 1)?;
    let elapsed = started.elapsed();
    let after = engine.metrics().get_runtime_metrics()?;

    // Assert: admission delay is separately observable; the accepted write
    // remains recoverable and ordinary hard pressure has not been reached.
    assert!(elapsed >= Duration::from_millis(15));
    assert_eq!(after.write_slowdown_count, before.write_slowdown_count + 1);
    assert!(after.write_slowdown_ns_total > before.write_slowdown_ns_total);
    assert!(!after.write_stalled);
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);
    let mut reopened = Engine::open(options)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(&1_u32.to_be_bytes())?.unwrap().as_ref(), b"value");
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}

#[test]
fn should_reject_at_hard_l0_ceiling_when_slowdown_is_enabled() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .write_backpressure_for_testing(WriteBackpressureConfig {
                l0_soft_limit: Some(1),
                max_admission_delay: Duration::from_millis(1),
                ..Default::default()
            })
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    let mut admitted = 0;

    // Act: explicit flushes consume real published generations.
    let rejected = loop {
        assert!(admitted < 64, "hard admission must remain bounded");
        match write(&engine, admitted) {
            Ok(()) => {
                admitted += 1;
                engine.flush_cf(&family)?;
            }
            Err(error) => break error,
        }
    };

    // Assert
    assert!(admitted > 1);
    assert!(
        matches!(rejected, MidgeError::WriteStall(_)),
        "{rejected:?}"
    );
    let metrics = engine.metrics().get_runtime_metrics()?;
    assert!(metrics.write_stalls_compaction_total > 0, "{metrics:?}");
    engine.shutdown(Duration::from_secs(10))
}

#[test]
fn should_preserve_immediate_admission_when_no_soft_limits_are_configured() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    write(&engine, 0)?;
    engine.flush_cf(&family)?;

    // Act
    write(&engine, 1)?;
    let metrics = engine.metrics().get_runtime_metrics()?;

    // Assert
    assert_eq!(metrics.write_slowdown_count, 0);
    assert_eq!(metrics.write_slowdown_ns_total, 0);
    assert_eq!(metrics.background_rate_limited_bytes, 0);
    engine.shutdown(Duration::from_secs(10))
}

/// Bytes that compression cannot shrink, so the written size follows the input.
fn incompressible(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed;
    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    })
    .flatten()
    .take(length)
    .collect()
}

#[test]
fn should_throttle_maintenance_writers_when_background_rate_is_low() -> MidgeResult<()> {
    // Arrange: four rows of 64 KiB per generation at 1 MiB/s.
    const VALUE_BYTES: usize = 64 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let options = OpenOptions::local(directory.path())
        .background_compaction_for_testing(false)
        .write_backpressure_for_testing(WriteBackpressureConfig {
            background_write_bytes_per_second: Some(1024 * 1024),
            ..Default::default()
        })
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let family = engine.get_column_family("default").unwrap();
    let write_generation = |keys: std::ops::Range<u32>| -> MidgeResult<()> {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for key in keys {
            tx.put(
                key.to_be_bytes().to_vec(),
                incompressible(u64::from(key) + 1, VALUE_BYTES),
                None,
            )?;
        }
        tx.commit(WriteOptions::strict())?;
        Ok(())
    };
    let limited = || -> MidgeResult<u64> {
        Ok(engine
            .metrics()
            .get_runtime_metrics()?
            .background_rate_limited_bytes)
    };

    // Act
    write_generation(0..4)?;
    let started = Instant::now();
    engine.flush_cf(&family)?;
    let flush_elapsed = started.elapsed();
    let after_first_flush = limited()?;
    // Overlapping keys make compaction rewrite the rows, not move the files.
    write_generation(2..6)?;
    engine.flush_cf(&family)?;
    let after_flushes = limited()?;
    engine.compact_all()?;
    let after_compaction = limited()?;

    // Assert: both writers are paced, and the rows survive a restart.
    assert!(after_first_flush >= 4 * VALUE_BYTES as u64);
    assert!(
        flush_elapsed >= Duration::from_millis(200),
        "{flush_elapsed:?}"
    );
    assert!(after_compaction > after_flushes, "{after_compaction}");
    engine.shutdown(Duration::from_secs(30))?;
    drop(engine);
    let mut reopened = Engine::open(options)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    for key in 0..6_u32 {
        assert_eq!(
            read.get(&key.to_be_bytes())?.unwrap().as_ref(),
            incompressible(u64::from(key) + 1, VALUE_BYTES).as_slice()
        );
    }
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}
#[test]
fn should_enforce_pending_byte_limit_before_the_l0_hard_ceiling() -> MidgeResult<()> {
    // Arrange: four tiny real SSTs exceed the count trigger but not the L0
    // hard ceiling. The estimate excludes the terminal level from debt.
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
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
    let family = engine.get_column_family("default").unwrap();
    for ordinal in 0..4 {
        write(&engine, ordinal)?;
        engine.flush_cf(&family)?;
    }
    let before = engine.metrics().get_runtime_metrics()?.current_sequence;

    // Act
    let rejected = write(&engine, 5);
    let metrics = engine.metrics().get_runtime_metrics()?;

    // Assert
    assert!(
        matches!(&rejected, Err(MidgeError::WriteStall(stall))
            if stall.reason() == cntryl_midge::WriteStallReason::CompactionDebt),
        "{rejected:?}"
    );
    assert_eq!(metrics.sst_count, 4);
    assert!(metrics.estimated_pending_compaction_bytes >= 2);
    assert_eq!(
        metrics.current_sequence, before,
        "rejection precedes WAL allocation"
    );
    let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert!(read.get(&5_u32.to_be_bytes())?.is_none());
    drop(read);
    engine.compact_all()?;
    write(&engine, 5)?;
    engine.shutdown(Duration::from_secs(10))?;
    drop(engine);
    let mut reopened = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let read = reopened.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(&5_u32.to_be_bytes())?.unwrap().as_ref(), b"value");
    drop(read);
    reopened.shutdown(Duration::from_secs(10))
}

#[test]
fn should_clear_dropped_family_debt_while_an_old_snapshot_pins_its_ssts() -> MidgeResult<()> {
    // Arrange: the dropped family owns all of the global compaction debt, and
    // an older transaction keeps its SSTs available for snapshot reads.
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .goal(cntryl_midge::Goal::Economy)
            .background_compaction_for_testing(false)
            .write_backpressure_for_testing(WriteBackpressureConfig {
                pending_compaction_hard_limit: Some(2),
                ..Default::default()
            })
            .build()?,
    )?;
    let family = engine.create_column_family("pinned-debt")?;
    for ordinal in 0_u32..4 {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        tx.put(ordinal.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
        tx.commit(WriteOptions::strict())?;
        engine.flush_cf(&family)?;
    }
    let snapshot = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert!(
        engine
            .metrics()
            .get_runtime_metrics()?
            .estimated_pending_compaction_bytes
            >= 2
    );

    // Act
    engine.drop_column_family(family.id())?;
    let cleared = engine.wait_for_write_stall_clear(0, Duration::from_millis(500))?;
    let debt = engine
        .metrics()
        .get_runtime_metrics()?
        .estimated_pending_compaction_bytes;
    let retained_value = snapshot.get(&0_u32.to_be_bytes())?;

    // Assert: retaining old data must not charge an uncompactable family to
    // new writers, and the pre-drop snapshot must stay readable.
    assert!(
        cleared,
        "the dropped family no longer creates compaction debt"
    );
    assert_eq!(debt, 0);
    assert_eq!(retained_value.as_deref(), Some(b"value".as_slice()));
    drop(snapshot);
    engine.shutdown(Duration::from_secs(10))
}

#[test]
fn should_clear_aggregate_memtable_pressure_when_local_writers_go_idle() -> MidgeResult<()> {
    let directory = tempfile::tempdir()?;
    verify_idle_aggregate_pressure(OpenOptions::local(directory.path()), WriteOptions::strict())
}

#[test]
fn should_clear_aggregate_memtable_pressure_when_cloud_writers_go_idle() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::cloud_simulated(directory.path(), "bucket", "aggregate-pressure")
        .local_storage_budget(128 * 1024 * 1024);

    // Act
    let outcome = verify_idle_aggregate_pressure(options, WriteOptions::strict());

    // Assert
    outcome.expect("cloud writes should resume and acknowledged values should survive reopen");
    Ok(())
}

fn verify_idle_aggregate_pressure(
    options: cntryl_midge::OpenOptionsBuilder,
    write_options: WriteOptions,
) -> MidgeResult<()> {
    // Arrange: each of three families stays below its own flush threshold.
    const VALUE_BYTES: usize = 32 * 1024;
    const WAIT: Duration = Duration::from_secs(5);
    let options = options
        .memory_budget(cntryl_midge::MemoryBudget::Bytes(64 * 1024 * 1024))
        .memtable_flush_threshold_for_testing(1024 * 1024)
        .background_compaction_for_testing(false)
        .build()?;
    let mut engine = Engine::open(options.clone())?;
    let families = [
        engine.get_column_family("default").unwrap(),
        engine.create_column_family("pressure-one")?,
        engine.create_column_family("pressure-two")?,
    ];
    let mut acknowledged = [None; 3];
    let mut wait_family = families[0].id();

    // Act: overwrite the same key in each family and stop writing at the
    // first stall or after enough writes to cross the aggregate limit.
    for version in 0_u8..72 {
        let index = usize::from(version) % families.len();
        wait_family = families[index].id();
        let result = (|| {
            let mut tx = engine.begin_tx(wait_family, TransactionMode::ReadWrite)?;
            tx.put(b"hot".to_vec(), vec![version; VALUE_BYTES], None)?;
            tx.commit(write_options)
        })();
        match result {
            Ok(_) => acknowledged[index] = Some(version),
            Err(MidgeError::WriteStall(_)) => break,
            Err(error) => return Err(error),
        }
    }

    // Assert: admission reopens without additional writes or an explicit flush.
    assert!(
        engine.wait_for_write_stall_clear(wait_family, WAIT)?,
        "aggregate memtable pressure did not clear while writers were idle"
    );
    assert!(engine.metrics().get_runtime_metrics()?.sst_count > 0);
    let mut tx = engine.begin_tx(families[0].id(), TransactionMode::ReadWrite)?;
    tx.put(0_u32.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
    tx.commit(write_options)?;
    let verify = |engine: &Engine| -> MidgeResult<()> {
        for (family, version) in families.iter().zip(acknowledged) {
            let expected = vec![version.expect("each family accepted writes"); VALUE_BYTES];
            let read = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
            assert_eq!(read.get(b"hot")?.as_deref(), Some(expected.as_slice()));
        }
        let read = engine.begin_tx(families[0].id(), TransactionMode::ReadOnly)?;
        assert_eq!(
            read.get(&0_u32.to_be_bytes())?.as_deref(),
            Some(b"value".as_slice())
        );
        Ok(())
    };
    verify(&engine)?;
    engine.shutdown(WAIT)?;
    drop(engine);
    let mut reopened = Engine::open(options)?;
    verify(&reopened)?;
    reopened.shutdown(WAIT)
}

#[test]
fn should_continue_writing_across_l0_ceiling_when_background_compaction_is_disabled() {
    // Arrange: callers immediately attempt the next commit after each flush.
    let recover_before_commit = false;
    // Act
    let (_, published_compactions, rewritten_bytes) =
        exercise_l0_pressure_recovery(recover_before_commit);
    // Assert: disabled ordinary background work still completes real pressure recovery.
    assert!(published_compactions > 0);
    assert!(rewritten_bytes > 0);
}

#[test]
fn should_continue_writing_when_pressure_recovery_precedes_commit() {
    // Arrange: callers wait for recovery to clear pressure before admitting each write.
    let recover_before_commit = true;
    // Act
    let (rejected, published_compactions, rewritten_bytes) =
        exercise_l0_pressure_recovery(recover_before_commit);
    // Assert: completed recovery can keep every caller from observing a rejection.
    assert_eq!(rejected, 0);
    assert!(published_compactions > 0);
    assert!(rewritten_bytes > 0);
}

const L0_PRESSURE_ANCHOR: &[u8] = b"l0-pressure/anchor";

fn exercise_l0_pressure_recovery(recover_before_commit: bool) -> (u64, u64, u64) {
    // Arrange
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::local(dir.path())
            .background_compaction_for_testing(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    let cf = engine.create_column_family("l0-pressure").unwrap();
    let mut rejected = 0_u64;
    // Act: the common anchor makes every flushed SST overlap. Pressure
    // recovery must physically merge this history instead of moving files.
    for index in 0_u32..32 {
        if recover_before_commit {
            assert!(engine
                .wait_for_write_stall_clear(cf.id(), Duration::from_secs(10))
                .unwrap());
        }
        let before = engine.metrics().get_runtime_metrics().unwrap();
        let commit = || {
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(index.to_be_bytes().to_vec(), b"value".to_vec(), None)?;
            tx.put(
                L0_PRESSURE_ANCHOR.to_vec(),
                index.to_be_bytes().to_vec(),
                None,
            )?;
            tx.commit(WriteOptions::strict())
        };
        match commit() {
            Ok(_) => {}
            Err(MidgeError::WriteStall(_)) => {
                rejected += 1;
                let after = engine.metrics().get_runtime_metrics().unwrap();
                assert_eq!(after.current_sequence, before.current_sequence);
                assert_eq!(after.wal_append_count, before.wal_append_count);
                let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly).unwrap();
                assert_eq!(read.get(&index.to_be_bytes()).unwrap(), None);
                let previous_anchor = index.checked_sub(1).map(u32::to_be_bytes);
                assert_eq!(
                    read.get(L0_PRESSURE_ANCHOR).unwrap().as_deref(),
                    previous_anchor.as_ref().map(<[u8; 4]>::as_slice)
                );
                drop(read);
                assert!(engine
                    .wait_for_write_stall_clear(cf.id(), Duration::from_secs(10))
                    .unwrap());
                commit().unwrap();
            }
            Err(error) => panic!("unexpected write failure: {error}"),
        }
        engine.flush_cf(&cf).unwrap();
    }
    // Publication can win the race with the caller's next admission. Count
    // actual completed pressure work instead of requiring a losing caller.
    let recovered = engine.metrics().get_runtime_metrics().unwrap();
    let counts = cntryl_midge::__internal::diagnostics::write_admission_snapshot(&engine);
    assert_eq!(counts.commit_write_stall_total, rejected);
    assert_eq!(counts.l0_total + counts.ingest_hint_total, rejected);
    assert_eq!(
        counts.queue_total + counts.cloud_generation_total + counts.cloud_wal_total,
        0
    );
    engine.shutdown(Duration::from_secs(30)).unwrap();
    let reopened = Engine::open(
        OpenOptions::local(dir.path())
            .background_compaction_for_testing(false)
            .build()
            .unwrap(),
    )
    .unwrap();
    assert_l0_history_after_reopen(&reopened);
    eprintln!(
        "L0 recovery: wait_before_commit={recover_before_commit} rejected={rejected} published_compactions={} rewritten_bytes={}",
        recovered.compactions_run, recovered.compaction_bytes_rewritten,
    );
    (
        rejected,
        recovered.compactions_run,
        recovered.compaction_bytes_rewritten,
    )
}

fn assert_l0_history_after_reopen(reopened: &cntryl_midge::Engine) {
    let cf = reopened.get_column_family("l0-pressure").unwrap();
    let tx = reopened
        .begin_tx(cf.id(), cntryl_midge::TransactionMode::ReadOnly)
        .unwrap();
    // Assert: every original row and the last atomic anchor survive restart.
    for index in 0_u32..32 {
        assert_eq!(
            tx.get(&index.to_be_bytes()).unwrap().as_deref(),
            Some(b"value".as_slice())
        );
    }
    assert_eq!(
        tx.get(L0_PRESSURE_ANCHOR).unwrap().as_deref(),
        Some(31_u32.to_be_bytes().as_slice())
    );
    let index_rows = tx
        .scan(&cntryl_midge::Query::new().prefix(vec![0_u8].into()))
        .unwrap()
        .try_collect()
        .unwrap();
    assert_eq!(index_rows.len(), 32);
}

#[test]
fn should_settle_when_writes_are_stalled() -> MidgeResult<()> {
    // Arrange: published L0 files leave compaction debt at the hard limit.
    let directory = tempfile::tempdir().unwrap();
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .goal(cntryl_midge::Goal::Economy)
            .background_compaction_for_testing(false)
            .write_backpressure_for_testing(WriteBackpressureConfig {
                pending_compaction_hard_limit: Some(2),
                ..Default::default()
            })
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    for ordinal in 0..4 {
        write(&engine, ordinal)?;
        engine.flush_cf(&family)?;
    }
    let refused = write(&engine, 4);

    // Act
    let settled = engine.settle_commits(family.id(), Duration::from_secs(30))?;

    // Assert: the refused commit is settled, though the stall remains.
    assert!(
        matches!(refused, Err(MidgeError::WriteStall(_))),
        "{refused:?}"
    );
    assert!(settled);
    assert!(!engine.wait_for_write_stall_clear(family.id(), Duration::from_millis(10))?);
    engine.shutdown(Duration::from_secs(10))
}

#[test]
fn should_keep_every_family_writable_when_an_idle_reader_outlives_a_flush() {
    // Arrange
    let directory = tempfile::tempdir().expect("temporary directory");
    // Act
    // Assert: the fixture writes past the limit and checks the old rows.
    verify_idle_reader_keeps_writes_open(
        OpenOptions::local(directory.path()),
        WriteOptions::buffered(),
        4 << 20,
    );
}

#[test]
fn should_keep_every_family_writable_when_an_idle_cloud_reader_outlives_a_flush() {
    // Arrange
    let directory = tempfile::tempdir().expect("temporary directory");
    // Act
    // Assert: as above, with tables held as cloud objects.
    verify_idle_reader_keeps_writes_open(
        OpenOptions::cloud_simulated(directory.path(), "bucket", "idle-reader")
            .local_storage_budget(256 * 1024 * 1024),
        WriteOptions::buffered(),
        512 << 10,
    );
}

fn verify_idle_reader_keeps_writes_open(
    options: cntryl_midge::OpenOptionsBuilder,
    write_options: WriteOptions,
    limit: usize,
) {
    // Arrange: the reader captures a memtable that later writes will flush.
    // Three limits' worth of rows is past the shared hard limit of two.
    let rows = u32::try_from(3 * limit / 2_000).expect("row count");
    let options = options
        .with_memtable_size_limit(limit)
        .memtable_flush_threshold_for_testing(limit)
        .build()
        .expect("valid options");
    let engine = Engine::open(options).expect("open engine");
    let read = engine.create_column_family("read").expect("create family");
    let other = engine.create_column_family("other").expect("create family");
    let put = |family: u32, key: &str, value: Vec<u8>| {
        // A short stall is ordinary backpressure. Only a lasting one fails.
        loop {
            let mut tx = engine
                .begin_tx(family, TransactionMode::ReadWrite)
                .expect("begin write");
            tx.put(key.as_bytes().to_vec(), value.clone(), None)
                .expect("stage row");
            match tx.commit(write_options) {
                Ok(_) => return,
                Err(error) => assert!(
                    matches!(error, MidgeError::WriteStall(_))
                        && engine
                            .wait_for_write_stall_clear(family, Duration::from_secs(10))
                            .expect("wait for room"),
                    "family {family} stopped at {key}: {error}"
                ),
            }
        }
    };
    put(read.id(), "first", b"before".to_vec());
    let reader = engine
        .begin_tx(read.id(), TransactionMode::ReadOnly)
        .expect("begin reader");

    // Act: write several times the shared memtable limit.
    for row in 0..rows {
        put(read.id(), &format!("row{row:06}"), vec![7; 4_000]);
    }
    put(read.id(), "first", b"after".to_vec());
    put(other.id(), "row", b"value".to_vec());

    // Assert: the reader still sees exactly what it started with.
    assert_eq!(
        reader.get(b"first").expect("read snapshot").as_deref(),
        Some(b"before".as_slice())
    );
    assert_eq!(reader.get(b"row000000").expect("read snapshot"), None);
}

type Row = (Vec<u8>, Vec<u8>);

/// Commit ten rows, then replace, delete and range-delete them around a flush
/// and a compaction. `observe` runs on a reader opened before those changes.
fn rows_across_a_flush(
    observe: impl FnOnce(&cntryl_midge::Transaction, &dyn Fn()) -> Vec<Row>,
) -> (Vec<Row>, Vec<Row>) {
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(OpenOptions::local(directory.path()).build().unwrap()).unwrap();
    let family = engine.get_column_family("default").unwrap();
    let begin = |mode| engine.begin_tx(family.id(), mode).unwrap();
    let expected: Vec<Row> = (0..10_u8)
        .map(|row| (vec![b'k', row], vec![row; 64]))
        .collect();
    let mut tx = begin(TransactionMode::ReadWrite);
    for (key, value) in &expected {
        tx.put(key.clone(), value.clone(), None).unwrap();
    }
    tx.commit(WriteOptions::buffered()).unwrap();
    let reader = begin(TransactionMode::ReadOnly);
    let change = || {
        let mut tx = begin(TransactionMode::ReadWrite);
        tx.put(vec![b'k', 1], b"replaced".to_vec(), None).unwrap();
        tx.delete(vec![b'k', 2]).unwrap();
        tx.put(vec![b'k', 200], b"new".to_vec(), None).unwrap();
        tx.commit(WriteOptions::buffered()).unwrap();
        let mut tx = begin(TransactionMode::ReadWrite);
        tx.delete_range(vec![b'k', 5], vec![b'k', 9]).unwrap();
        tx.commit(WriteOptions::buffered()).unwrap();
        engine.flush_cf(&family).unwrap();
        engine.compact_all().unwrap();
    };
    (observe(&reader, &change), expected)
}

fn owned(row: MidgeResult<(bytes::Bytes, bytes::Bytes)>) -> Row {
    let (key, value) = row.unwrap();
    (key.to_vec(), value.to_vec())
}

#[test]
fn should_keep_a_reader_on_its_snapshot_when_its_memtable_is_flushed() {
    // Arrange
    let query = cntryl_midge::Query::new();

    // Act
    let (seen, expected) = rows_across_a_flush(|reader, change| {
        change();
        for row in 0..10_u8 {
            let value = reader.get(&[b'k', row]).unwrap();
            assert_eq!(value.as_deref(), Some([row; 64].as_slice()), "row {row}");
        }
        reader.scan(&query).unwrap().map(owned).collect()
    });

    // Assert
    assert_eq!(seen, expected);
}

#[test]
fn should_finish_an_open_iterator_on_its_snapshot_when_its_memtable_is_flushed() {
    // Arrange
    let query = cntryl_midge::Query::new();

    // Act: the flush lands after the iterator has returned three rows.
    let (seen, expected) = rows_across_a_flush(|reader, change| {
        let mut rows = reader.scan(&query).unwrap();
        let mut seen: Vec<Row> = rows.by_ref().take(3).map(owned).collect();
        change();
        seen.extend(rows.map(owned));
        seen
    });

    // Assert
    assert_eq!(seen, expected);
}

fn retired_memtable_bytes(engine: &Engine) -> usize {
    engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics")
        .retired_memtable_bytes
}

fn all_rows(reader: &cntryl_midge::Transaction) -> Vec<Row> {
    reader
        .scan(&cntryl_midge::Query::new())
        .expect("scan")
        .map(owned)
        .collect()
}

#[test]
fn should_keep_other_readers_exact_when_one_flush_replaces_several_snapshots() -> MidgeResult<()> {
    // Arrange: readers between commits share one memtable, some of them share
    // one set of sources, and one of them also holds an older table.
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    let begin = |mode| engine.begin_tx(family.id(), mode);
    let commit = |apply: &dyn Fn(&mut cntryl_midge::Transaction) -> MidgeResult<()>| {
        let mut tx = begin(TransactionMode::ReadWrite)?;
        apply(&mut tx)?;
        tx.commit(WriteOptions::buffered())
    };
    let mut readers = Vec::new();
    let mut observe = || -> MidgeResult<()> {
        for _ in 0..2 {
            let reader = begin(TransactionMode::ReadOnly)?;
            let rows = all_rows(&reader);
            readers.push((reader, rows));
        }
        Ok(())
    };
    observe()?;
    commit(&|tx| {
        tx.put(b"a".to_vec(), b"old".to_vec(), None)?;
        tx.put(b"b".to_vec(), b"flushed".to_vec(), None)
    })?;
    engine.flush_cf(&family)?;
    observe()?;
    commit(&|tx| {
        tx.put(b"a".to_vec(), b"new".to_vec(), None)?;
        tx.put(b"c".to_vec(), b"one".to_vec(), None)?;
        tx.put(b"d".to_vec(), b"two".to_vec(), None)
    })?;
    observe()?;
    commit(&|tx| tx.delete(b"b".to_vec()))?;
    observe()?;
    commit(&|tx| tx.delete_range(b"c".to_vec(), b"e".to_vec()))?;
    observe()?;
    commit(&|tx| tx.put(b"c".to_vec(), b"again".to_vec(), None))?;

    // Act
    engine.flush_cf(&family)?;

    // Assert
    assert_eq!(retired_memtable_bytes(&engine), 0);
    for (index, (reader, expected)) in readers.iter().enumerate() {
        assert_eq!(&all_rows(reader), expected, "scan of reader {index}");
        for key in [b"a", b"b", b"c", b"d"] {
            let value = expected
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.as_slice());
            assert_eq!(reader.get(key)?.as_deref(), value, "reader {index}");
        }
    }
    Ok(())
}

#[derive(Debug)]
struct ManualClock(std::sync::atomic::AtomicU64);

impl cntryl_midge::Clock for ManualClock {
    fn now_millis(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

#[test]
fn should_keep_an_expired_row_visible_when_compaction_runs_after_the_switch() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let clock = std::sync::Arc::new(ManualClock(10_000.into()));
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .ttl_clock(clock.clone())
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    let put = |key: &[u8], ttl| {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        tx.put(key.to_vec(), b"value".to_vec(), ttl)?;
        tx.commit(WriteOptions::buffered())
    };
    put(b"expiring", Some(5))?;
    let reader = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;

    // Act: switch the reader first, then expire the row and compact it away.
    engine.flush_cf(&family)?;
    let retained = retired_memtable_bytes(&engine);
    clock.0.store(60_000, std::sync::atomic::Ordering::Release);
    put(b"other", None)?;
    engine.flush_cf(&family)?;
    engine.compact_all()?;

    // Assert
    assert_eq!(retained, 0);
    assert_eq!(
        reader.get(b"expiring")?.as_deref(),
        Some(b"value".as_slice())
    );
    assert_eq!(all_rows(&reader).len(), 1);
    let current = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    assert_eq!(current.get(b"expiring")?, None);
    Ok(())
}

fn table_files(root: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut files = std::collections::BTreeSet::new();
    let mut directories = vec![root.to_path_buf()];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).expect("read database directory") {
            let path = entry.expect("directory entry").path();
            if path.is_dir() {
                directories.push(path);
            } else if path.extension().is_some_and(|extension| extension == "sst") {
                files.insert(path);
            }
        }
    }
    files
}

/// Reclamation runs on its own thread and reports nothing, so watch the file.
fn wait_until_removed(path: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while path.exists() {
        assert!(Instant::now() < deadline, "{} remains", path.display());
        std::thread::yield_now();
    }
}

#[test]
fn should_keep_the_new_table_when_compaction_retires_it_under_a_switched_reader() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction_for_testing(false)
            .build()?,
    )?;
    let family = engine.get_column_family("default").unwrap();
    // Both tables hold "mine", so compaction has to rewrite them.
    let put = |keys: &[&[u8]], value: &[u8]| {
        let mut tx = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
        for key in keys {
            tx.put(key.to_vec(), value.to_vec(), None)?;
        }
        tx.commit(WriteOptions::buffered())
    };
    put(&[b"mine"], b"older")?;
    engine.flush_cf(&family)?;
    let older = table_files(directory.path());
    put(&[b"mine"], b"value")?;
    let reader = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    engine.flush_cf(&family)?;
    let retained = retired_memtable_bytes(&engine);
    let switched: Vec<_> = table_files(directory.path())
        .difference(&older)
        .cloned()
        .collect();
    put(&[b"later", b"mine"], b"newer")?;
    engine.flush_cf(&family)?;
    let later: Vec<_> = table_files(directory.path())
        .into_iter()
        .filter(|table| !older.contains(table) && !switched.contains(table))
        .collect();

    // Act: compaction replaces every table. The one that no reader holds
    // disappears, which shows that reclamation has run.
    engine.compact_all()?;
    assert_eq!((older.len(), switched.len(), later.len()), (1, 1, 1));
    wait_until_removed(&later[0]);

    // Assert
    let mine = &switched[0];
    let older = older.iter().next().expect("first table");
    assert_eq!(retained, 0);
    assert!(mine.exists(), "the switched reader's new table was deleted");
    assert!(
        older.exists(),
        "the switched reader's old table was deleted"
    );
    assert_eq!(reader.get(b"mine")?.as_deref(), Some(b"value".as_slice()));
    assert_eq!(reader.get(b"later")?, None);
    assert_eq!(all_rows(&reader).len(), 1);
    drop(reader);
    wait_until_removed(mine);
    wait_until_removed(older);
    Ok(())
}
