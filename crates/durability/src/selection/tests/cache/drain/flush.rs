use super::*;
use crate::selection::remote::CloudFlush;
use cntryl_midge_core::codec::CompressionPolicy;
use cntryl_midge_table::memtable::SkipListMemtable;

#[test]
fn should_exclude_every_buffered_transaction_begin_when_pinning_a_flush() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let edits = ResourceBudget::new(1024 * 1024);
    let store = control(&cloud, &SimulatedClock::new()).with_catalog_budget(&edits);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    let shared = writer.drain_cache(&memory, &deadline)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let source = &frozen.memtables[&0];
    let factory = local::TableFactory::bind(
        fs,
        writer.catalog(),
        DATABASE,
        0,
        4096,
        CompressionPolicy::None,
    )?;
    let proof = |through| factory.flush(source, through, &memory);
    let before = proof(3)?;
    let overlaps = (4..=9).map(proof).collect::<MidgeResult<Vec<_>>>()?;
    append_one(worker.as_ref(), 4);
    append_one(worker.as_ref(), 7);
    // The immediately preceding cut may enter catalog admission. Exhaust
    // that budget so no candidate ever requires a remote table generation.
    let pressure = edits.reserve(edits.limit() - edits.used(), "hold catalog admission")?;

    // Act
    let prior = writer.prepare_flush([10; 16], before, &deadline);
    for overlap in overlaps {
        let split = writer.prepare_flush([11; 16], overlap, &deadline);
        assert!(matches!(split, Err(MidgeError::Busy(_))), "{split:?}");
    }
    let unchanged = store.read(&deadline)?;
    drop(pressure);
    writer.drain_cache(&memory, &deadline)?;
    let mut rows = vec![];
    store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert!(
        matches!(prior, Err(MidgeError::ResourceLimit(_))),
        "{prior:?}"
    );
    assert_eq!(unchanged, shared.selected);
    assert_eq!(rows, [2, 5, 8]);
    Ok(())
}

#[test]
fn should_admit_a_flush_when_later_writes_keep_the_private_wal_busy() -> MidgeResult<()> {
    // Arrange
    const FLUSHES: usize = 200;
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let edits = ResourceBudget::new(1024 * 1024);
    let store = control(&cloud, &SimulatedClock::new()).with_catalog_budget(&edits);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let limit = 30_000;
    writer.reserve_cache(limit, 8, &deadline)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let source = &frozen.memtables[&0];
    let factory = local::TableFactory::bind(
        fs,
        writer.catalog(),
        DATABASE,
        0,
        4096,
        CompressionPolicy::None,
    )?;
    let flushes = (0..FLUSHES)
        .map(|_| factory.flush(source, 3, &memory))
        .collect::<MidgeResult<Vec<_>>>()?;
    // An admitted flush stops at this budget and leaves the catalog alone.
    let _pressure = edits.reserve(edits.limit() - edits.used(), "hold catalog admission")?;

    // Act
    let results = std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut begin = 4;
            while begin + 2 <= limit {
                append_one(worker.as_ref(), begin);
                begin += 3;
            }
        });
        flushes
            .into_iter()
            .map(|flush| writer.prepare_flush(*uuid::Uuid::new_v4().as_bytes(), flush, &deadline))
            .collect::<Vec<_>>()
    });

    // Assert: only a write inside the flushed range may refuse the flush.
    for result in results {
        assert!(
            matches!(result, Err(MidgeError::ResourceLimit(_))),
            "{result:?}"
        );
    }
    Ok(())
}

#[test]
fn should_require_complete_wal_coverage_when_flushing_partitions() -> MidgeResult<()> {
    use cntryl_midge_core::types::KeyState;

    // Arrange. One immutable contains enough bytes to roll several SSTs.
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let handle = owner.flush_handle();
    append_one(worker.as_ref(), 11);
    worker.sync_with_timeout(DEFAULT_STORAGE_IO_TIMEOUT)?;
    let source = |omit| -> MidgeResult<_> {
        let table = Arc::new(SkipListMemtable::new());
        for seq in [2_u64, 5, 8, 12] {
            if Some(seq) != omit {
                let value = if matches!(seq, 2 | 12) {
                    Vec::new()
                } else {
                    vec![0x65; 48 * 1024]
                };
                table.put_with_seq(b"key".to_vec(), value, seq, None)?;
            }
        }
        Ok(table)
    };
    let publish = |omit, through| {
        handle.publish(
            CloudFlush {
                installed: installed.clone(),
                fs: fs.clone(),
                family: 0,
                through,
                memtable: source(omit)?,
                page_bytes: 4096,
                compression: CompressionPolicy::None,
            },
            &memory,
            &deadline,
        )
    };

    // Act
    let missing_shared = publish(Some(2), 13);
    let missing_private = publish(Some(12), 13);
    let split = publish(None, 12);
    let private = publish(None, 13);
    let unchanged = store.read(&deadline)?;
    owner
        .seal(None)?
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?
        .publication
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    let (selected, _) = publish(None, 13)?;

    // Assert
    for omitted in [missing_shared, missing_private] {
        assert!(matches!(omitted, Err(MidgeError::Corruption(message))
            if message.contains("omits a selected WAL row")));
    }
    assert!(matches!(split, Err(MidgeError::Corruption(message))
        if message.contains("splits selected transaction")));
    assert!(matches!(private, Err(MidgeError::Busy(_))));
    assert_eq!(unchanged, *installed.root());
    assert_eq!(selected.catalog().family_frontier(0)?, 13);
    let versions = selected
        .catalog()
        .tables()
        .map(|(_, table)| {
            let pin = selected.pin(table.id(), fs.clone(), &deadline)?;
            Ok(pin
                .reader(memory.clone().into())?
                .raw_state_at(b"key", 8)?
                .0)
        })
        .collect::<MidgeResult<Vec<_>>>()?;
    assert!(versions.len() >= 2);
    assert!(versions
        .iter()
        .any(|state| matches!(state, KeyState::Value(value, 8, None, _)
        if value.as_ref() == vec![0x65; 48 * 1024])));
    let mut replayed = Vec::new();
    store.replay(&deadline, |_, row| {
        replayed.push(row.seq);
        Ok(())
    })?;
    assert!(
        replayed.is_empty(),
        "covered rows still replay: {replayed:?}"
    );
    drop(worker);
    owner.release(&deadline)
}

/// A frozen family holding the one logged row and four 48 KiB values, which
/// together exceed the whole-body upload limit of a 1 MiB pool.
fn flush_four_large_values(compression: CompressionPolicy) -> MidgeResult<(Vec<u64>, u64, usize)> {
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    // A whole-body upload gets a twelfth of the pool.
    let limit = memory.limit() / 12;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), Vec::new(), 2, None)?;
    for seq in 3..=6_u64 {
        source.put_with_seq(
            format!("key{seq}").into_bytes(),
            vec![0x65; 48 * 1024],
            seq,
            None,
        )?;
    }
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 6,
        memtable: source,
        page_bytes: 4096,
        compression,
    };

    local::WRITTEN.set(0);
    let (selected, _) = owner.flush_handle().publish(task, &memory, &deadline)?;
    let written = local::WRITTEN.get();
    let lengths = selected
        .catalog()
        .tables()
        .map(|(_, table)| table.length())
        .collect();
    drop(worker);
    owner.release(&deadline)?;
    Ok((lengths, written, limit))
}

#[test]
fn should_stop_building_a_single_sst_when_its_output_passes_the_upload_limit() -> MidgeResult<()> {
    // Arrange. Raw values cannot fit one upload.
    let compression = CompressionPolicy::None;

    // Act
    let (lengths, written, limit) = flush_four_large_values(compression)?;

    // Assert: beyond the partitions, only an abandoned first build wrote.
    assert!(lengths.len() > 1, "{lengths:?}");
    let abandoned = written - lengths.iter().sum::<u64>();
    assert!(abandoned > 0, "control: the single build started");
    assert!(
        abandoned <= limit as u64,
        "abandoned {abandoned} bytes, limit {limit}"
    );
    Ok(())
}

#[test]
fn should_keep_a_single_sst_when_a_compressible_memtable_fits_the_upload_limit() -> MidgeResult<()>
{
    // Arrange. The raw bytes exceed the limit but their encoding does not.
    let compression = CompressionPolicy::default();

    // Act
    let (lengths, written, limit) = flush_four_large_values(compression)?;

    // Assert
    assert_eq!(lengths, [written]);
    assert!(written <= limit as u64);
    Ok(())
}

#[test]
fn should_leave_wal_segments_above_the_cut_unread_when_verifying_a_cloud_flush() -> MidgeResult<()>
{
    // Arrange. Three sealed segments, one transaction each.
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    for begin in [4, 7] {
        append_one(worker.as_ref(), begin);
        owner
            .seal(None)?
            .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
            .unwrap()?
            .publication
            .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
            .unwrap()?;
    }
    let source = Arc::new(SkipListMemtable::new());
    for seq in [2, 5] {
        source.put_with_seq(b"key".to_vec(), Vec::new(), seq, None)?;
    }
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 6,
        memtable: source,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let before = cloud.trace().len();

    // Act
    let (selected, _) = owner.flush_handle().publish(task, &memory, &deadline)?;
    // Segment numbers lead each key; the trace masks the digest after them.
    let reads = [1_u64, 2, 3].map(|segment| {
        let prefix = format!("db/wal/{segment:020}-");
        cloud.trace()[before..]
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::RangeRead && request.key.starts_with(&prefix)
            })
            .count()
    });

    // Assert. The covered segments retire and the unread one still replays.
    assert!(reads[0] > 0 && reads[1] > 0, "{reads:?}");
    assert_eq!(reads[2], 0, "{reads:?}");
    assert_eq!(selected.catalog().family_frontier(0)?, 6);
    let mut replay = Vec::new();
    store.replay(&deadline, |_, row| {
        replay.push(row.seq);
        Ok(())
    })?;
    assert_eq!(replay, [8]);
    drop(worker);
    owner.release(&deadline)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_finish_a_flush_beyond_the_shared_tip_when_a_later_seal_advances_the_cache(
) -> MidgeResult<()> {
    use cntryl_midge_core::failpoints::{test_failpoint_guard, worker_gate};
    use std::sync::atomic::{AtomicBool, Ordering};
    const CHECK: &str = "midge::selection::before_cloud_flush_wal_check";
    const WATCHDOG: Duration = Duration::from_secs(5);

    // Arrange
    let _guard = test_failpoint_guard();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let flush = owner.flush_handle();
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), Vec::new(), 2, None)?;
    source.put_with_seq(b"unlogged".to_vec(), b"value".to_vec(), 6, None)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 6,
        memtable: source,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let (entered, checking) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    let pause = AtomicBool::new(true);
    fail::cfg_callback(CHECK, move || {
        if pause.swap(false, Ordering::Relaxed) {
            entered.send(()).unwrap();
            resume.recv_timeout(WATCHDOG).unwrap();
        }
    })
    .unwrap();

    // Act
    let gate = worker_gate();
    let (flushed, sealed) = std::thread::scope(|scope| {
        let flush = scope.spawn(|| gate.run(|| flush.publish(task, &memory, &deadline)));
        checking.recv_timeout(WATCHDOG).unwrap();
        let sealed = (|| {
            append_one(worker.as_ref(), 7);
            owner
                .seal(None)?
                .recv_timeout(WATCHDOG)
                .unwrap()?
                .publication
                .recv_timeout(WATCHDOG)
                .unwrap()
        })();
        release.send(()).unwrap();
        (flush.join().unwrap(), sealed)
    });
    fail::remove(CHECK);

    // Assert
    sealed?;
    let (selected, _) = flushed?;
    assert_eq!(selected.catalog().family_frontier(0)?, 6);
    let mut replay = Vec::new();
    store.replay(&deadline, |_, row| {
        replay.push(row.seq);
        Ok(())
    })?;
    assert_eq!(replay, [8]);
    drop(worker);
    owner.release(&deadline)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_walk_the_cloud_wal_once_when_the_private_cut_moves_before_it_is_checked(
) -> MidgeResult<()> {
    use cntryl_midge_core::failpoints::{test_failpoint_guard, worker_gate};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Arrange. The cut lies beyond the shared tip, so private rows are checked.
    let _guard = test_failpoint_guard();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), Vec::new(), 2, None)?;
    source.put_with_seq(b"unlogged".to_vec(), b"value".to_vec(), 6, None)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 6,
        memtable: source,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&attempts);
    let _attempts = fail::FailGuard::with_callback(
        "midge::selection::before_cloud_flush_wal_check",
        move || {
            observed.fetch_add(1, Ordering::Relaxed);
        },
    )
    .unwrap();
    let _moved = fail::FailGuard::new(
        "midge::selection::cloud_flush_private_cut_moved",
        "1*return",
    )
    .unwrap();
    let before = cloud.trace().len();

    // Act
    let flush = owner.flush_handle();
    worker_gate().run(|| flush.publish(task, &memory, &deadline))?;

    // Assert. The first attempt gave up without reading any WAL.
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    let walks = cloud.trace()[before..]
        .iter()
        .filter(|(request, _)| {
            request.operation == Operation::RangeRead
                && request.key.starts_with("db/wal/00000000000000000001-")
        })
        .count();
    assert_eq!(walks, 1);
    drop(worker);
    owner.release(&deadline)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_replay_both_acks_when_cloud_flush_coverage_exceeds_its_deadline() -> MidgeResult<()> {
    use cntryl_midge_core::failpoints::{test_failpoint_guard, worker_gate};
    use std::sync::atomic::{AtomicBool, Ordering};
    const CHECK: &str = "midge::selection::before_cloud_flush_wal_check";
    const FLUSH_BUDGET: Duration = Duration::from_secs(2);
    const WATCHDOG: Duration = Duration::from_secs(5);

    // Arrange
    let _guard = test_failpoint_guard();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let before = installed.root().clone();
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let flush = owner.flush_handle();
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), Vec::new(), 2, None)?;
    source.put_with_seq(b"unlogged".to_vec(), b"value".to_vec(), 6, None)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 6,
        memtable: source,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let (entered, checking) = crossbeam::channel::bounded(1);
    let (release, resume) = crossbeam::channel::bounded(1);
    let pause = AtomicBool::new(true);
    fail::cfg_callback(CHECK, move || {
        if pause.swap(false, Ordering::Relaxed) {
            entered.send(()).unwrap();
            resume.recv_timeout(WATCHDOG).unwrap();
        }
    })
    .unwrap();

    // Act
    let gate = worker_gate();
    let flush_deadline = OperationDeadline::from_budget(FLUSH_BUDGET);
    let (flushed, after_suffix) = std::thread::scope(|scope| {
        let flush = scope.spawn(|| gate.run(|| flush.publish(task, &memory, &flush_deadline)));
        checking.recv_timeout(WATCHDOG).unwrap();
        let after_suffix = (|| {
            append_one(worker.as_ref(), 7);
            owner
                .seal(None)?
                .recv_timeout(WATCHDOG)
                .unwrap()?
                .publication
                .recv_timeout(WATCHDOG)
                .unwrap()?;
            store.read(&deadline)
        })();
        std::thread::sleep(flush_deadline.remaining());
        assert!(flush_deadline.is_expired());
        release.send(()).unwrap();
        (flush.join().unwrap(), after_suffix)
    });
    fail::remove(CHECK);

    // Assert
    let Err(error) = flushed else {
        panic!("cloud flush published after its deadline");
    };
    assert!(matches!(error, MidgeError::Timeout(_)), "{error:?}");
    let after_suffix = after_suffix?;
    assert_ne!(after_suffix.wal, before.wal);
    assert_eq!(after_suffix.manifest, before.manifest);
    let recovery = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    assert_eq!(store.read(&recovery)?, after_suffix);
    let mut replay = Vec::new();
    let recovered = store.replay(&recovery, |txn, row| {
        assert_eq!(txn.family, 0);
        assert_eq!(row.op, WalOpKind::Insert);
        assert_eq!(row.key.as_ref(), b"key");
        assert_eq!(row.value.as_deref(), Some(b"".as_slice()));
        replay.push((txn.begin, row.seq, txn.commit));
        Ok(())
    })?;
    assert_eq!(recovered, after_suffix);
    assert_eq!(replay, [(1, 2, 3), (7, 8, 9)]);
    drop(worker);
    owner.release(&recovery)
}

#[test]
fn should_refuse_a_cloud_flush_before_upload_when_the_sst_namespace_changes() -> MidgeResult<()> {
    use crate::selection::remote::{ControlStore, RemoteStores};
    use cntryl_midge_storage::cloud::{BlockingCloud, CloudStorage};

    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let prefix = |name: &str| Arc::new(CloudStorage::new(Arc::new(cloud.process()), name.into()));
    let shared = prefix("db");
    let tables = prefix("tables");
    let store = ControlStore::with_stores(
        RemoteStores::new(shared.clone(), shared, tables.clone()),
        DATABASE,
        Arc::new(SimulatedClock::new()),
        Duration::from_secs(30),
        Duration::from_secs(2),
    )?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let task = CloudFlush {
        installed: writer.read_selection()?,
        fs,
        family: 0,
        through: frozen.through,
        memtable: frozen.memtables[&0].clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let owner = writer.into_cache_owner(memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let flush = ResourceBudget::new(1024 * 1024);
    Namespace::new(DATABASE, [99; 16], Roles::SST)?.claim_cloud(&prefix("other"), "", &deadline)?;
    BlockingCloud::new(&tables, &deadline).put_with_headers(
        "NAMESPACE",
        cloud.object("other/NAMESPACE").unwrap(),
        vec![],
    )?;
    let before = cloud.image();

    // Act
    let result = owner.flush_handle().publish(task, &flush, &deadline);

    // Assert
    assert!(result.is_err(), "accepted a foreign SST store");
    assert_eq!(cloud.image().objects, before.objects);
    assert_eq!(flush.used(), 0);
    Ok(())
}

#[test]
fn should_withhold_a_cloud_flush_on_pressure_or_missing_immutable_generation() -> MidgeResult<()> {
    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let store = control(&cloud, &SimulatedClock::new());
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let memory = ResourceBudget::new(1024 * 1024);
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory, DEFAULT_STORAGE_IO_TIMEOUT)?;
    let handle = owner.flush_handle();
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), vec![], 2, None)?;
    let task = |fs| CloudFlush {
        installed: installed.clone(),
        fs,
        family: 0,
        through: 3,
        memtable: source.clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    append_one(worker.as_ref(), 1);
    let seal = owner
        .seal(None)?
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    let barrier = seal
        .publication
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    let flush = ResourceBudget::new(1024 * 1024);

    // Act
    let foreign = handle.publish(task(Arc::new(CrashDevice::new().fs())), &flush, &deadline);
    let held = flush.reserve(flush.limit(), "hold flush pool")?;
    let denied = handle.publish(task(fs.clone()), &flush, &deadline);
    drop(held);
    // The next table object gets an ETag but no immutable generation.
    cloud.suspend_versioning();
    let unbound = handle.publish(task(fs.clone()), &flush, &deadline);
    drop(worker);
    owner.release(&deadline)?;
    let stopped = handle.publish(task(fs), &flush, &deadline);
    let mut rows = vec![];
    let recovered = store.replay(&deadline, |_, row| {
        rows.push(row.seq);
        Ok(())
    })?;

    // Assert
    assert!(matches!(foreign, Err(MidgeError::Fenced(_))));
    assert!(matches!(denied, Err(MidgeError::ResourceLimit(_))));
    assert!(matches!(unbound, Err(MidgeError::NotSupported(message))
        if message.contains("enable object versioning")));
    assert!(matches!(stopped, Err(MidgeError::Fenced(_))));
    assert_eq!(
        cloud
            .trace()
            .iter()
            .filter(|(request, _)| {
                request.operation == Operation::Put && request.key.starts_with("db/sst/")
            })
            .count(),
        1
    );
    assert_eq!(recovered, barrier.selected);
    assert_eq!(rows, [2]);
    assert_eq!(flush.used(), 0);
    Ok(())
}

/// The control worker also renews the lease. A flush proves its rows against
/// every retained WAL segment, which can take longer than one grant.
#[test]
fn should_keep_the_lease_when_a_flush_reads_more_wal_than_one_ttl_allows() -> MidgeResult<()> {
    use crate::selection::remote::ControlStore;
    use cntryl_midge_core::common::SystemClock;
    use cntryl_midge_storage::cloud::CloudStorage;
    const TTL: Duration = Duration::from_secs(2);
    const SEGMENTS: u64 = 4;

    // Arrange
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let shared = CloudStorage::new(Arc::new(cloud.process()), "db".into());
    let store = ControlStore::new(
        Arc::new(shared),
        DATABASE,
        Arc::new(SystemClock),
        TTL,
        Duration::ZERO,
    )?;
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(8 * 1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let append = |segment: u64| -> MidgeResult<()> {
        append_one(worker.as_ref(), 1 + 3 * segment);
        let sealed = owner.seal(None)?.recv_timeout(TTL).unwrap()?;
        sealed.publication.recv_timeout(TTL).unwrap().map(drop)
    };
    (0..SEGMENTS).try_for_each(append)?;
    let frozen = store.recover_memtables(None, &deadline, &memory)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: frozen.through,
        memtable: frozen.memtables[&0].clone(),
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    cloud.delay_requests("db/wal/", Duration::from_millis(250));
    let started = std::time::Instant::now();

    // Act
    let flushed = owner.flush_handle().publish(task, &memory, &deadline);
    let elapsed = started.elapsed();
    cloud.delay_requests("db/wal/", Duration::ZERO);

    // Assert
    let (selected, _) = flushed?;
    assert!(elapsed > TTL, "control: the reads outlast the lease");
    assert_eq!(selected.catalog().family_frontier(0)?, frozen.through);
    append(SEGMENTS)?;
    drop(worker);
    owner.release(&deadline)
}

/// Once the control write selects a table, a shortage must not turn the
/// publication into an unresolved one: that ends the writer.
#[cfg(feature = "failpoints")]
#[test]
fn should_keep_the_writer_when_memory_runs_out_right_after_a_flush_is_selected() -> MidgeResult<()>
{
    const SELECTED: &str = "midge::selection::after_control_put";
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let _scenario = fail::FailScenario::setup();
    let cloud = SimulatedObjectStore::versioned(Schedule::Eager);
    let edits = ResourceBudget::new(1024 * 1024);
    let store = control(&cloud, &SimulatedClock::new()).with_catalog_budget(&edits);
    let deadline = OperationDeadline::from_budget(DEFAULT_STORAGE_IO_TIMEOUT);
    let memory = ResourceBudget::new(1024 * 1024);
    let fs: Arc<dyn Fs> = Arc::new(CrashDevice::new().fs());
    let mut writer = store.initialize([7; 16], cloud_root(), &deadline)?;
    let worker = writer
        .start_cache(fs.clone(), [8; 16])?
        .into_writer(memory.clone())?;
    append_one(worker.as_ref(), 1);
    writer.drain_cache(&memory, &deadline)?;
    let installed = writer.read_selection()?;
    let owner = writer.into_cache_owner(memory.clone(), DEFAULT_STORAGE_IO_TIMEOUT)?;
    let source = Arc::new(SkipListMemtable::new());
    source.put_with_seq(b"key".to_vec(), Vec::new(), 2, None)?;
    let task = CloudFlush {
        installed,
        fs,
        family: 0,
        through: 3,
        memtable: source,
        page_bytes: 4096,
        compression: CompressionPolicy::None,
    };
    let held = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (budget, holder) = (edits.clone(), held.clone());
    fail::cfg_callback(SELECTED, move || {
        let free = budget.limit() - budget.used();
        holder
            .lock()
            .extend(budget.reserve(free, "everything that is left"));
    })
    .unwrap();

    // Act
    let flushed = owner.flush_handle().publish(task, &memory, &deadline);
    fail::remove(SELECTED);
    held.lock().clear();
    append_one(worker.as_ref(), 4);
    let sealed = owner
        .seal(None)
        .and_then(|sealed| sealed.recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT).unwrap());

    // Assert
    let (selected, _) = flushed?;
    assert_eq!(selected.catalog().family_frontier(0)?, 3);
    sealed?
        .publication
        .recv_timeout(DEFAULT_STORAGE_IO_TIMEOUT)
        .unwrap()?;
    drop((selected, worker));
    owner.release(&deadline)?;
    assert_eq!(edits.used(), 0);
    Ok(())
}
