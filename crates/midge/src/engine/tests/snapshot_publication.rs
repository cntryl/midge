use super::*;

type Pause = (
    crossbeam::channel::Sender<()>,
    crossbeam::channel::Receiver<()>,
);

thread_local! {
    static PAUSE: std::cell::RefCell<Option<Pause>> = const { std::cell::RefCell::new(None) };
}

thread_local! {
    static PAUSE_REGISTRATION: std::cell::RefCell<Option<Pause>> =
        const { std::cell::RefCell::new(None) };
}

/// The armed caller stops between capturing a snapshot and registering it.
pub(in crate::engine) fn pause_before_registration() {
    stop_at(PAUSE_REGISTRATION.take());
}

/// Only the armed caller stops. Other writers, readers and the event loop
/// continue through their normal paths.
pub(in crate::engine) fn pause_caller() {
    stop_at(PAUSE.take());
}

fn stop_at(pause: Option<Pause>) {
    if let Some((entered, resume)) = pause {
        entered.send(()).expect("signal paused caller");
        resume
            .recv_timeout(Duration::from_secs(10))
            .expect("resume paused caller");
    }
}

fn while_paused<T: Send>(action: impl FnOnce() -> T + Send, during: impl FnOnce()) -> T {
    while_paused_at(&PAUSE, action, during)
}

fn while_paused_at<T: Send>(
    point: &'static std::thread::LocalKey<std::cell::RefCell<Option<Pause>>>,
    action: impl FnOnce() -> T + Send,
    during: impl FnOnce(),
) -> T {
    let (entered, reached) = crossbeam::channel::bounded(1);
    let (resume, released) = crossbeam::channel::bounded(1);
    std::thread::scope(|scope| {
        let caller = scope.spawn(move || {
            point.replace(Some((entered, released)));
            action()
        });
        reached
            .recv_timeout(Duration::from_secs(10))
            .expect("caller reached boundary");
        during();
        resume.send(()).expect("release caller");
        caller.join().expect("join caller")
    })
}

#[test]
fn should_hold_the_latest_applied_floor_when_commit_callers_return_in_reverse_order(
) -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()?,
    )?;
    let cf_id = engine.create_column_family("ordered")?.id();
    let mut earlier = engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
    earlier.put(b"a".to_vec(), b"first".to_vec(), None)?;
    let mut later = engine.begin_tx(cf_id, TransactionMode::ReadWrite)?;
    later.put(b"b".to_vec(), b"second".to_vec(), None)?;
    let mut latest = 0;

    // Act: the runtime has applied A, but B returns first.
    let first = while_paused(
        || earlier.commit_with_sequence(WriteOptions::buffered()),
        || {
            latest = later
                .commit_with_sequence(WriteOptions::buffered())
                .expect("later commit");
        },
    )?;
    assert!(latest > first);
    let pins = &engine.runtime_handle.snapshot_pins;
    assert_eq!(pins.oldest_sequence(), None);
    let reader = while_paused(
        || engine.begin_tx(cf_id, TransactionMode::ReadOnly),
        || {
            assert_eq!(pins.oldest_sequence(), Some(latest));
            assert!(pins.try_reclamation_cut(latest, || 0).is_none());
        },
    )?;

    // Assert
    assert_eq!(reader.get(b"a")?.as_deref(), Some(b"first".as_slice()));
    assert_eq!(reader.get(b"b")?.as_deref(), Some(b"second".as_slice()));
    assert_eq!(pins.oldest_sequence(), Some(latest));
    assert_eq!(
        reader.commit_with_sequence(WriteOptions::buffered())?,
        latest
    );
    assert_eq!(pins.oldest_sequence(), None);
    assert_eq!(
        pins.try_reclamation_cut(latest, || 0)
            .map(|cut| cut.horizon),
        Some(latest)
    );
    Ok(())
}

#[test]
fn should_report_unknown_outcome_when_shutdown_blocks_cloud_confirmation_after_apply(
) -> MidgeResult<()> {
    for spilled in [false, true] {
        // Arrange
        let directory = tempfile::tempdir()?;
        let mut options =
            OpenOptions::cloud_simulated(directory.path(), "confirmation", "database")
                .background_compaction(false);
        if spilled {
            options = options.transaction_memory_pool_size(8 * 1024);
        }
        let options = options.build()?;
        let mut engine = Engine::open(options.clone())?;
        let value = vec![7; 16 * 1024];
        let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
        tx.put(b"k".to_vec(), value.clone(), None)?;
        let has_run =
            std::fs::read_dir(directory.path().join("cache/txn")).is_ok_and(|mut entries| {
                entries.any(|entry| {
                    entry.is_ok_and(|item| item.path().extension().is_some_and(|ext| ext == "run"))
                })
            });
        assert_eq!(has_run, spilled);

        // Act: close submission after the applied value is visible but before
        // the caller can request its cloud barrier.
        let result = while_paused(
            || tx.commit_with_sequence(WriteOptions::cloud_strict()),
            || {
                let reader = engine.begin_tx(0, TransactionMode::ReadOnly).expect("read");
                assert_eq!(reader.get(b"k").unwrap().as_deref(), Some(value.as_slice()));
                drop(reader);
                engine.runtime_handle.lifecycle.begin_shutdown();
            },
        );

        // Assert
        assert!(
            matches!(&result, Err(MidgeError::OutcomeUnknown(message))
            if message.contains("applied")),
            "{result:?}"
        );
        engine.shutdown(Duration::from_secs(10))?;
        let reopened = Engine::open(options)?;
        let reader = reopened.begin_tx(0, TransactionMode::ReadOnly)?;
        assert_eq!(reader.get(b"k")?.as_deref(), Some(value.as_slice()));
    }
    Ok(())
}

#[test]
fn should_preserve_the_recovered_floor_when_a_live_family_misses_the_cache() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let options = OpenOptions::local(directory.path())
        .background_compaction(false)
        .build()?;
    let mut writer = Engine::open(options.clone())?;
    let cf_id = writer.create_column_family("recovered")?.id();
    let mut tx = writer.begin_tx(cf_id, TransactionMode::ReadWrite)?;
    tx.put(b"key".to_vec(), b"recovered".to_vec(), None)?;
    let sequence = tx.commit_with_sequence(WriteOptions::sync())?;
    writer.shutdown(Duration::from_secs(10))?;
    let engine = Engine::open(options)?;
    let handle = &engine.runtime_handle;
    let before = handle.diagnostics.snapshot();
    handle.snapshot_cache.retain_families(|id| id != cf_id);

    // Act
    let reader = while_paused(
        || engine.begin_tx(cf_id, TransactionMode::ReadOnly),
        || assert_eq!(handle.snapshot_pins.oldest_sequence(), Some(sequence)),
    )?;

    // Assert
    assert_eq!(
        handle
            .diagnostics
            .snapshot()
            .read_only_snapshot_cache_misses,
        before.read_only_snapshot_cache_misses + 1
    );
    assert_eq!(
        reader.get(b"key")?.as_deref(),
        Some(b"recovered".as_slice())
    );
    assert_eq!(
        reader.commit_with_sequence(WriteOptions::buffered())?,
        sequence
    );
    assert_eq!(handle.snapshot_pins.oldest_sequence(), None);
    Ok(())
}

struct ReaderStopGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for ReaderStopGuard {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }
}

struct SnapshotReader<'a> {
    engine: &'a Engine,
    old_id: u32,
    active_id: Arc<std::sync::atomic::AtomicU32>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    old_ssts: Arc<std::collections::HashSet<String>>,
    old_captures: Arc<std::sync::atomic::AtomicUsize>,
    new_captures: Arc<std::sync::atomic::AtomicUsize>,
    old_rejections: Arc<std::sync::atomic::AtomicUsize>,
    start: Arc<std::sync::Barrier>,
    rejected_tx: std::sync::mpsc::Sender<()>,
}

fn run_snapshot_reader(reader: &SnapshotReader<'_>) {
    reader.start.wait();
    let mut reported_rejection = false;
    while !reader.stop.load(std::sync::atomic::Ordering::Acquire) {
        let cf_id = reader.active_id.load(std::sync::atomic::Ordering::Acquire);
        match reader.engine.begin_tx(cf_id, TransactionMode::ReadOnly) {
            Ok(snapshot) => {
                let expected_ssts = if cf_id == reader.old_id {
                    Arc::clone(&reader.old_ssts)
                } else {
                    reader
                        .engine
                        .runtime_handle
                        .snapshot_cache
                        .load_family(cf_id)
                        .expect("published live family")
                        .1
                        .pinned_sst_names()
                };
                assert_generation_snapshot(&snapshot, reader.engine, cf_id, &expected_ssts);
                if cf_id == reader.old_id {
                    reader
                        .old_captures
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                } else {
                    reader
                        .new_captures
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                }
            }
            Err(MidgeError::InvalidArgument(_)) => {
                assert_eq!(
                    cf_id, reader.old_id,
                    "only the dropped family ID may reject"
                );
                reader
                    .old_rejections
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if !reported_rejection {
                    reader
                        .rejected_tx
                        .send(())
                        .expect("main thread waits for post-drop capture");
                    reported_rejection = true;
                }
            }
            Err(MidgeError::WriteStall(stall))
                if stall.reason() == cntryl_midge_core::common::WriteStallReason::QueueFull
                    && stall.message() == "runtime request queue is full" =>
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("unexpected snapshot capture error: {error:?}"),
        }
        std::thread::yield_now();
    }
}

fn assert_generation_snapshot(
    snapshot: &crate::engine::api::Transaction,
    engine: &Engine,
    cf_id: u32,
    expected_ssts: &std::collections::HashSet<String>,
) {
    assert_eq!(
        snapshot
            .get(b"generation")
            .expect("read captured generation"),
        Some(bytes::Bytes::copy_from_slice(&cf_id.to_be_bytes())),
        "a snapshot for CF {cf_id} must retain that generation's source"
    );
    assert!(!expected_ssts.is_empty());
    assert!(
        expected_ssts.is_subset(&engine.runtime_handle.snapshot_pins.pinned_sst_names()),
        "captured snapshot sources must remain pinned while its transaction is live"
    );
}

fn wait_for_capture(count: &std::sync::atomic::AtomicUsize, description: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while count.load(std::sync::atomic::Ordering::Acquire) == 0 {
        assert!(std::time::Instant::now() < deadline, "{description}");
        std::thread::yield_now();
    }
}

fn write_and_flush_generation(
    engine: &Engine,
    family: &ColumnFamilyHandle,
) -> MidgeResult<Arc<std::collections::HashSet<String>>> {
    let mut write = engine.begin_tx(family.id(), TransactionMode::ReadWrite)?;
    write.put(
        b"generation".to_vec(),
        family.id().to_be_bytes().to_vec(),
        None,
    )?;
    write.commit(WriteOptions::buffered())?;
    engine.flush_cf(family)?;
    let pinned_ssts = engine
        .runtime_handle
        .snapshot_cache
        .load_family(family.id())
        .expect("published family generation")
        .1
        .pinned_sst_names();
    assert!(
        !pinned_ssts.is_empty(),
        "generation should publish SST files"
    );
    Ok(pinned_ssts)
}

#[test]
fn should_allocate_one_read_snapshot_when_committing_one_of_one_hundred_families() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()?,
    )?;
    let mut families = vec![engine
        .get_column_family("default")
        .expect("default family exists")];
    for index in 1..100 {
        families.push(engine.create_column_family(&format!("family-{index}"))?);
    }
    let snapshots = Arc::clone(&engine.runtime_handle.snapshot_cache);
    let before = families
        .iter()
        .map(|family| {
            (
                family.id(),
                snapshots
                    .load_family(family.id())
                    .expect("published family snapshot")
                    .1,
            )
        })
        .collect::<std::collections::HashMap<_, _>>();
    engine
        .runtime_handle
        .diagnostics
        .reset_read_snapshot_builds();

    // Act: the public transaction path takes its TTL-time wrapper clone, then
    // publishes a write to only one family.
    let mut transaction = engine.begin_tx(families[0].id(), TransactionMode::ReadWrite)?;
    transaction.put(b"one-family".to_vec(), b"visible".to_vec(), None)?;
    transaction.commit(WriteOptions::buffered())?;

    // Assert: the only new wrapper is the shallow clone made by begin_tx;
    // publication constructs no replacement snapshot for any family.
    assert_eq!(
        engine.runtime_handle.diagnostics.read_snapshot_builds(),
        1,
        "begin_tx should allocate one TTL-time wrapper and publication should reuse source Arcs"
    );
    for family in &families {
        let current = snapshots
            .load_family(family.id())
            .expect("published family snapshot")
            .1;
        assert!(
            Arc::ptr_eq(&before[&family.id()], &current),
            "snapshot sources changed for family {}",
            family.id()
        );
    }
    let (sequence, current) = snapshots
        .load_family(families[0].id())
        .expect("published write family snapshot");
    assert_eq!(
        current.get(b"one-family", sequence)?,
        Some(b"visible".to_vec())
    );

    engine.shutdown(Duration::from_secs(5))
}

#[test]
fn should_capture_only_the_live_generation_during_family_recreation() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()?,
    )?;
    let old_family = engine.create_column_family("racing-generation")?;
    let old_id = old_family.id();
    let old_snapshot_ssts = write_and_flush_generation(&engine, &old_family)?;

    let active_id = Arc::new(std::sync::atomic::AtomicU32::new(old_id));
    let stop_reader = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let old_captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let new_captures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let old_rejections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let start_reader = Arc::new(std::sync::Barrier::new(2));
    let (rejected_tx, rejected_rx) = std::sync::mpsc::channel();

    // Act: capture repeatedly while the event loop removes and republishes the
    // same family name under a fresh ID.
    std::thread::scope(|scope| {
        let _stop_reader_on_scope_exit = ReaderStopGuard(Arc::clone(&stop_reader));
        let reader_engine = &engine;
        let reader_active_id = Arc::clone(&active_id);
        let reader_stop = Arc::clone(&stop_reader);
        let reader_old_ssts = Arc::clone(&old_snapshot_ssts);
        let reader_old_captures = Arc::clone(&old_captures);
        let reader_new_captures = Arc::clone(&new_captures);
        let reader_old_rejections = Arc::clone(&old_rejections);
        let reader_start = Arc::clone(&start_reader);
        let reader = scope.spawn(move || {
            run_snapshot_reader(&SnapshotReader {
                engine: reader_engine,
                old_id,
                active_id: reader_active_id,
                stop: reader_stop,
                old_ssts: reader_old_ssts,
                old_captures: reader_old_captures,
                new_captures: reader_new_captures,
                old_rejections: reader_old_rejections,
                start: reader_start,
                rejected_tx,
            });
        });

        start_reader.wait();
        wait_for_capture(&old_captures, "reader captured old family");
        engine
            .drop_column_family(old_id)
            .expect("drop old family while captures are in flight");
        rejected_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("reader observes removal before recreation");

        let new_family = engine
            .create_column_family("racing-generation")
            .expect("recreate family with a fresh ID");
        let new_id = new_family.id();
        assert_ne!(old_id, new_id);
        write_and_flush_generation(&engine, &new_family).expect("publish new generation");
        active_id.store(new_id, std::sync::atomic::Ordering::Release);

        wait_for_capture(&new_captures, "reader captured new family");
        stop_reader.store(true, std::sync::atomic::Ordering::Release);
        reader.join().expect("join concurrent snapshot reader");
    });

    // Assert
    assert!(old_captures.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert!(new_captures.load(std::sync::atomic::Ordering::Acquire) > 0);
    assert!(old_rejections.load(std::sync::atomic::Ordering::Acquire) > 0);
    engine.shutdown(Duration::from_secs(5))
}

#[test]
fn should_keep_retired_family_snapshot_pinned_after_recreation() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()?,
    )?;
    let old_family = engine.create_column_family("recreated")?;
    let mut old_write = engine.begin_tx(old_family.id(), TransactionMode::ReadWrite)?;
    old_write.put(b"generation".to_vec(), b"old".to_vec(), None)?;
    old_write.commit(WriteOptions::buffered())?;
    engine.flush_cf(&old_family)?;

    let old_snapshot = engine.begin_tx(old_family.id(), TransactionMode::ReadOnly)?;
    let old_sequence = old_snapshot.start_sequence();
    let old_pins = engine.runtime_handle.snapshot_pins.pinned_sst_names();
    assert!(!old_pins.is_empty(), "flushed family snapshot pins its SST");
    assert_eq!(
        old_snapshot.get(b"generation")?.as_deref(),
        Some(b"old".as_slice())
    );

    // Act: drop and recreate the same name while the old snapshot remains live.
    engine.drop_column_family(old_family.id())?;
    let new_family = engine.create_column_family("recreated")?;
    assert_ne!(old_family.id(), new_family.id());
    let mut new_write = engine.begin_tx(new_family.id(), TransactionMode::ReadWrite)?;
    new_write.put(b"generation".to_vec(), b"new".to_vec(), None)?;
    new_write.commit(WriteOptions::buffered())?;
    engine.flush_cf(&new_family)?;
    let new_snapshot = engine.begin_tx(new_family.id(), TransactionMode::ReadOnly)?;

    // Assert: the captured old source and its GC pin survive later publications.
    assert!(old_pins.is_subset(&engine.runtime_handle.snapshot_pins.pinned_sst_names()));
    assert!(new_snapshot.start_sequence() > old_sequence);
    assert_eq!(
        old_snapshot.get(b"generation")?.as_deref(),
        Some(b"old".as_slice())
    );
    assert_eq!(
        new_snapshot.get(b"generation")?.as_deref(),
        Some(b"new".as_slice())
    );

    drop(new_snapshot);
    drop(old_snapshot);
    engine.shutdown(Duration::from_secs(5))
}

fn local_engine(directory: &tempfile::TempDir) -> MidgeResult<Engine> {
    Engine::open(
        OpenOptions::local(directory.path())
            .background_compaction(false)
            .build()?,
    )
}

fn put(engine: &Engine, key: &[u8], value: &[u8]) -> MidgeResult<()> {
    let mut tx = engine.begin_tx(0, TransactionMode::ReadWrite)?;
    tx.put(key.to_vec(), value.to_vec(), None)?;
    tx.commit(WriteOptions::buffered())
}

fn tables(directory: &tempfile::TempDir) -> std::collections::BTreeSet<std::path::PathBuf> {
    std::fs::read_dir(directory.path())
        .expect("database directory")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "sst"))
        .collect()
}

#[test]
fn should_release_the_memtable_when_a_reader_registers_after_its_flush_publishes() -> MidgeResult<()>
{
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = local_engine(&directory)?;
    let family = engine.get_column_family("default").expect("default family");
    put(&engine, b"k", b"value")?;
    let pins = &engine.runtime_handle.snapshot_pins;
    let floor = engine.runtime_handle.snapshot_cache.applied_sequence();
    let mut switched = std::collections::BTreeSet::new();

    // Act: after the capture and before the registration, the flush publishes
    // and compaction replaces its table.
    let reader = while_paused_at(
        &PAUSE_REGISTRATION,
        || engine.begin_tx(family.id(), TransactionMode::ReadOnly),
        || {
            engine.flush_cf(&family).expect("flush");
            switched = tables(&directory);
            put(&engine, b"k", b"newer").expect("overwrite");
            engine.flush_cf(&family).expect("second flush");
            let later: Vec<_> = tables(&directory).difference(&switched).cloned().collect();
            assert_eq!(pins.oldest_sequence(), Some(floor), "acquiring reader");
            engine.compact_all().expect("compact");
            // Reclamation reports nothing; the unheld table shows it ran.
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while later.iter().any(|table| table.exists()) {
                assert!(std::time::Instant::now() < deadline, "table was kept");
                std::thread::yield_now();
            }
        },
    )?;

    // Assert
    let metrics = engine.metrics().get_runtime_metrics()?;
    assert_eq!(metrics.retired_memtable_bytes, 0);
    assert_eq!(switched.len(), 1);
    assert!(switched.iter().all(|table| table.exists()));
    assert_eq!(pins.oldest_sequence(), Some(floor));
    assert_eq!(reader.get(b"k")?.as_deref(), Some(b"value".as_slice()));
    Ok(())
}

#[test]
fn should_finish_a_flush_when_an_acquiring_caller_needs_the_event_loop() -> MidgeResult<()> {
    // Arrange: the sweep has a reader to switch.
    let directory = tempfile::tempdir()?;
    let engine = local_engine(&directory)?;
    let family = engine.get_column_family("default").expect("default family");
    put(&engine, b"k", b"value")?;
    let reader = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    let floor = engine.runtime_handle.snapshot_cache.applied_sequence();

    // Act: a caller holds the acquisition guard, as on a stale snapshot cache,
    // and asks the event loop for a snapshot while the flush publishes.
    let captured = std::thread::scope(|scope| -> MidgeResult<bool> {
        let _acquisition = engine.runtime_handle.begin_snapshot_acquisition(floor);
        let flush = scope.spawn(|| engine.flush_cf(&family));
        let response = engine
            .runtime_handle
            .send_and_wait(RuntimeMsg::BeginTransaction {
                request_id: next_request_id()?,
                cf_id: family.id(),
            })?;
        flush.join().expect("flush thread")?;
        Ok(matches!(
            response,
            RuntimeResponse::BeginTransactionResult {
                snapshot: Some(_),
                ..
            }
        ))
    })?;

    // Assert
    assert!(captured);
    let metrics = engine.metrics().get_runtime_metrics()?;
    assert_eq!(metrics.retired_memtable_bytes, 0);
    assert_eq!(reader.get(b"k")?.as_deref(), Some(b"value".as_slice()));
    Ok(())
}

#[test]
fn should_share_one_unopened_view_when_idle_readers_switch_together() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let engine = local_engine(&directory)?;
    let family = engine.get_column_family("default").expect("default family");
    put(&engine, b"older", b"value")?;
    engine.flush_cf(&family)?;
    put(&engine, b"k", b"value")?;
    let first = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;
    let second = engine.begin_tx(family.id(), TransactionMode::ReadOnly)?;

    // Act
    engine.flush_cf(&family)?;
    let switched = first.current_snapshot();
    let idle_bytes = switched.opened_reader_bytes();
    let shared = switched.shares_sst_view_with(&second.current_snapshot());
    let value = first.get(b"older")?;

    // Assert: nothing is open until a read, and then only for that view.
    assert!(shared);
    assert_eq!(idle_bytes, 0);
    assert_eq!(value.as_deref(), Some(b"value".as_slice()));
    assert!(switched.opened_reader_bytes() > 0);
    Ok(())
}
