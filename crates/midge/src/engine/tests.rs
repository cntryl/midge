use super::*;
use cntryl_midge_durability::lease::PrimaryLease;
use cntryl_midge_durability::selection::table::TableId;

mod block_size_goal;
#[cfg(feature = "failpoints")]
mod checked_commit_progress;
mod cloud_read_fencing;
mod cloud_write_capacity;
mod drop_reaper;
mod durability_frontiers;
mod fs_conformance;
mod large_checked_commit;
#[cfg(feature = "failpoints")]
mod memory_lease_refresh;
#[cfg(feature = "internal-testing")]
mod memory_reclaim_cost;
mod metadata_format_compatibility;
mod range_tombstone_gc;
mod shared_memory_reads;
pub(super) mod snapshot_publication;
mod writer_fence_wait;

#[cfg(feature = "internal-testing")]
mod checkpoint_origins;

#[cfg(feature = "internal-testing")]
mod decoder_corpus;

#[cfg(feature = "internal-testing")]
mod flush_retry;

fn selected_table_id(name: &str, family: u32) -> TableId {
    let (database, suffix) = name.split_once('-').expect("database prefix");
    let (_, table) = suffix.split_once('-').expect("family prefix");
    let mut id = TableId {
        database: [0; 16],
        table: [0; 16],
        family,
    };
    hex::decode_to_slice(database, &mut id.database).unwrap();
    hex::decode_to_slice(table.strip_suffix(".sst").unwrap(), &mut id.table).unwrap();
    assert_eq!(
        id.name(),
        name,
        "selected identity belongs to the given family"
    );
    id
}

fn default_view(engine: &Engine) -> Arc<crate::runtime::sst_read_view::SstReadView> {
    let (_, snapshot) = engine
        .runtime_handle
        .snapshot_cache
        .load_family(0)
        .expect("default family");
    snapshot.sst_view.clone()
}

fn install_underfull_overlap_fixture(
    directory: &std::path::Path,
) -> MidgeResult<([String; 2], String)> {
    use cntryl_midge_core::codec::CompressionPolicy;
    use cntryl_midge_core::common::resource_budget::ResourceBudget;
    use cntryl_midge_durability::selection::local::{open_leased, LeaseOptions, TableFactory};
    use cntryl_midge_table::memtable::SkipListMemtable;

    let fs = cntryl_midge_core::io::real::test_root(directory);
    let options = OpenOptions::local(directory).build()?;
    let memory = ResourceBudget::new(16 * 1024 * 1024);
    let mut writer = open_leased(
        fs.clone(),
        &memory,
        LeaseOptions {
            ttl: options.lease_ttl(),
            clock_skew_tolerance: options.lease_clock_skew_tolerance(),
            clock: options.lease_clock(),
            storage_io_timeout: options.storage_io_timeout(),
        },
        None,
    )?;

    // Preserve three exact partitions through real flush and compaction
    // intents. Only the first two have intersecting level-one bounds.
    let outer = SkipListMemtable::new();
    outer.put_with_seq(b"a".to_vec(), b"one".to_vec(), 1, None)?;
    outer.put_with_seq(b"b".to_vec(), b"deleted".to_vec(), 2, None)?;
    outer.put_with_seq(b"z".to_vec(), b"old".to_vec(), 3, None)?;
    outer.delete_range_with_seq(b"b", b"c", 4)?;
    let inner = SkipListMemtable::new();
    inner.put_with_seq(b"m".to_vec(), b"two".to_vec(), 5, None)?;
    let disjoint = SkipListMemtable::new();
    disjoint.put_with_seq(b"zz".to_vec(), b"three".to_vec(), 6, None)?;

    let mut publish = |source: &SkipListMemtable, through, intent: u8| -> MidgeResult<String> {
        let journal = &mut writer.journal;
        let factory = TableFactory::new(journal, 0, 4096, CompressionPolicy::None)?;
        let input = factory.flush(source, through, &memory)?;
        let output = factory.flush(source, through, &memory)?.id();
        let table = output.verify(fs.as_ref(), memory.clone().into())?;
        let input_id = input.id().table;
        journal.prepare_flush([intent; 16], input)?;
        journal.commit_intent([intent; 16], [intent + 1; 16])?;
        journal.prepare_compaction([intent + 2; 16], vec![input_id], 1, vec![table])?;
        journal.commit_intent([intent + 2; 16], [intent + 3; 16])?;
        Ok(output.name())
    };
    let names = [publish(&outer, 4, 10)?, publish(&inner, 5, 20)?];
    Ok((names, publish(&disjoint, 6, 30)?))
}

#[test]
fn should_automatically_repair_underfull_overlap_after_reopen() -> MidgeResult<()> {
    // Arrange
    let _scope = cntryl_midge_core::failpoints::GateScope::enter();
    let directory = tempfile::tempdir()?;
    let (inputs, disjoint) = install_underfull_overlap_fixture(directory.path())?;

    // Act
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let published = loop {
        let view = default_view(&engine);
        if view.files().all(|file| !inputs.contains(&file.name)) {
            break view;
        }
        if std::time::Instant::now() >= deadline {
            let metrics = engine.metrics().get_runtime_metrics()?;
            return Err(MidgeError::Timeout(format!(
                "overlap repair timed out (active {}, completed {}, failed {}, quarantined {})",
                metrics.active_compactions,
                metrics.compactions_run,
                metrics.compaction_failures,
                view.is_level_quarantined(1),
            )));
        }
        std::thread::sleep(Duration::from_millis(50));
    };

    // Assert
    assert!(published.files().any(|file| file.name == disjoint));
    assert!(published
        .files()
        .any(|file| file.level == 1 && file.name != disjoint));
    assert!(!published.is_level_quarantined(1));
    let cf = engine.get_column_family("default").expect("default cf");
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    for (key, expected) in [
        (b"a".as_slice(), b"one".as_slice()),
        (b"m".as_slice(), b"two".as_slice()),
        (b"z".as_slice(), b"old".as_slice()),
        (b"zz".as_slice(), b"three".as_slice()),
    ] {
        assert_eq!(read.get(key)?.as_deref(), Some(expected));
    }
    assert!(read.get(b"b")?.is_none());
    drop(read);
    engine.shutdown(Duration::from_secs(5))?;
    let mut reopened = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let restored = default_view(&reopened);
    assert!(!restored.is_level_quarantined(1));
    assert!(restored.files().any(|file| file.name == disjoint));
    assert!(restored.files().all(|file| !inputs.contains(&file.name)));
    let read = reopened.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(read.get(b"m")?.as_deref(), Some(b"two".as_slice()));
    assert!(read.get(b"b")?.is_none());
    drop(read);
    reopened.shutdown(Duration::from_secs(5))
}

#[test]
fn should_report_wal_recovery_counters_in_engine_diagnostics_after_replay() -> MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir().map_err(MidgeError::Io)?;
    {
        let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
        let cf = engine
            .get_column_family("default")
            .expect("default column family");
        let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        tx.put(b"replayed-key".to_vec(), b"replayed-value".to_vec(), None)?;
        tx.commit(WriteOptions::buffered())?;
        engine.shutdown(Duration::from_secs(5))?;
    }

    // Act
    let mut reopened = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let counters = reopened.runtime_handle.diagnostics.counters();

    // Assert
    assert!(counters.wal_recovery_records_replayed > 0);
    assert!(counters.wal_recovery_bytes_replayed > 0);
    reopened.shutdown(Duration::from_secs(5))
}

#[derive(Default)]
struct BlockingReleaseState {
    started: bool,
    allowed: bool,
    completed: bool,
}

#[derive(Default)]
struct BlockingReleaseLease {
    state: std::sync::Mutex<BlockingReleaseState>,
    changed: std::sync::Condvar,
}

impl BlockingReleaseLease {
    fn wait_until_release_started(&self, timeout: Duration) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| !state.started)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.started
    }

    fn allow_release(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.allowed = true;
        self.changed.notify_all();
    }

    fn wait_until_release_completed(&self, timeout: Duration) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| !state.completed)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.completed
    }

    fn release_completed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .completed
    }
}

impl cntryl_midge_durability::lease::PrimaryLease for BlockingReleaseLease {
    fn try_acquire(
        self: Arc<Self>,
    ) -> Result<
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Ok(cntryl_midge_durability::lease::LeaseGuard::token())
    }

    fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        Ok(())
    }

    fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.started = true;
        self.changed.notify_all();
        state = self
            .changed
            .wait_while(state, |state| !state.allowed)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.completed = true;
        self.changed.notify_all();
        Ok(())
    }

    fn ttl(&self) -> Duration {
        Duration::from_secs(30)
    }

    fn holder_id(&self) -> String {
        "blocking-release-test".to_string()
    }

    fn epoch(&self) -> u64 {
        1
    }
}

#[derive(Default, PartialEq, Eq)]
enum RenewalBlockState {
    #[default]
    Waiting,
    Blocked,
    Allowed,
}

#[derive(Default, PartialEq, Eq)]
enum ReleaseState {
    #[default]
    Waiting,
    Completed,
}

#[derive(Default)]
struct BlockingRenewalState {
    renewal: RenewalBlockState,
    release: ReleaseState,
}

struct BlockingRenewalLease {
    state: std::sync::Mutex<BlockingRenewalState>,
    changed: std::sync::Condvar,
    validity: Arc<cntryl_midge_durability::lease::LeaseValidity>,
    ttl: Duration,
}

impl BlockingRenewalLease {
    fn new(ttl: Duration) -> Self {
        Self {
            state: std::sync::Mutex::new(BlockingRenewalState::default()),
            changed: std::sync::Condvar::new(),
            validity: Arc::new(cntryl_midge_durability::lease::LeaseValidity::new()),
            ttl,
        }
    }

    fn wait_until_renewal_started(&self, timeout: Duration) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| {
                state.renewal == RenewalBlockState::Waiting
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.renewal != RenewalBlockState::Waiting
    }

    fn allow_renewal(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.renewal = RenewalBlockState::Allowed;
        self.changed.notify_all();
    }

    fn release_started(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .release
            != ReleaseState::Waiting
    }

    fn wait_until_release_completed(&self, timeout: Duration) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (state, _) = self
            .changed
            .wait_timeout_while(state, timeout, |state| {
                state.release == ReleaseState::Waiting
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.release == ReleaseState::Completed
    }
}

impl cntryl_midge_durability::lease::PrimaryLease for BlockingRenewalLease {
    fn try_acquire(
        self: Arc<Self>,
    ) -> Result<
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_durability::lease::LeaseError,
    > {
        self.validity
            .activate(1, std::time::Instant::now() + self.ttl)?;
        Ok(cntryl_midge_durability::lease::LeaseGuard::token())
    }

    fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        let candidate_until = std::time::Instant::now() + self.ttl;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.renewal = RenewalBlockState::Blocked;
        self.changed.notify_all();
        state = self
            .changed
            .wait_while(state, |state| state.renewal != RenewalBlockState::Allowed)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(state);
        self.validity.advance(1, candidate_until)
    }

    fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.validity.deactivate(1);
        state.release = ReleaseState::Completed;
        self.changed.notify_all();
        Ok(())
    }

    fn ttl(&self) -> Duration {
        self.ttl
    }

    fn holder_id(&self) -> String {
        "blocking-renewal-test".to_string()
    }

    fn epoch(&self) -> u64 {
        1
    }
}

fn install_blocking_renewal_lease(
    engine: &mut Engine,
    lease: &Arc<BlockingRenewalLease>,
) -> MidgeResult<()> {
    let heartbeat_mutex = engine
        .lease_state
        .heartbeat
        .take()
        .ok_or_else(|| MidgeError::Internal("engine heartbeat missing".to_string()))?;
    let mut heartbeat = heartbeat_mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let healthy = heartbeat.healthy_flag();
    heartbeat.stop();
    // Keep the filesystem writer record current while replacing only the
    // heartbeat used by this test. Releasing it would correctly fence every
    // later WAL effect through the runtime's still-installed leader store.
    drop(engine.lease_state.lease.take());
    if let Some(guard) = engine.lease_state.guard.take() {
        guard.disarm_for_test();
    }

    let lease_guard = Arc::clone(lease).try_acquire()?;
    let engine_lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease> = lease.clone();
    let mut heartbeat =
        cntryl_midge_durability::lease::LeaseHeartbeat::new_with_healthy_and_validity(
            Arc::clone(&engine_lease),
            healthy,
            Some(Arc::clone(&lease.validity)),
        );
    heartbeat.start();
    engine.lease_state.lease = Some(engine_lease);
    engine.lease_state.guard = Some(lease_guard);
    engine.lease_state.heartbeat = Some(Arc::new(std::sync::Mutex::new(heartbeat)));
    Ok(())
}

#[test]
fn should_bound_shutdown_when_primary_lease_release_blocks() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let lease_heartbeat = engine.lease_state.heartbeat.take();
    let lease = engine.lease_state.lease.take();
    let lease_guard = engine.lease_state.guard.take();
    if let Some(heartbeat) = lease_heartbeat {
        let mut heartbeat = heartbeat
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        heartbeat.stop();
    }
    // This fixture replaces the PrimaryLease implementation while the WAL
    // actor keeps using the engine's filesystem LeaderStore. Retain its
    // current epoch for the later shutdown retry; the temp directory owns it.
    drop(lease);
    if let Some(lease_guard) = lease_guard {
        lease_guard.disarm_for_test();
    }

    let blocking_lease = Arc::new(BlockingReleaseLease::default());
    let lease_guard = Arc::clone(&blocking_lease).try_acquire()?;
    let engine_lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease> =
        blocking_lease.clone();
    engine.lease_state.lease = Some(engine_lease);
    engine.lease_state.guard = Some(lease_guard);
    let (shutdown_tx, shutdown_rx) = std::sync::mpsc::sync_channel(1);

    // Act
    let shutdown_thread = std::thread::Builder::new()
        .name("midge-blocking-release-shutdown-test".to_string())
        .spawn(move || {
            let started = std::time::Instant::now();
            let result = engine.shutdown(Duration::from_millis(25));
            let elapsed = started.elapsed();
            let _ = shutdown_tx.send((engine, result, elapsed));
        })
        .map_err(MidgeError::Io)?;
    let release_started = blocking_lease.wait_until_release_started(Duration::from_secs(2));
    let first_response = shutdown_rx.recv_timeout(Duration::from_millis(250));
    let returned_before_release = first_response.is_ok();
    let release_completed_before_unblock = blocking_lease.release_completed();
    blocking_lease.allow_release();
    let (mut engine, first_shutdown, shutdown_elapsed) = match first_response {
        Ok(response) => response,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => shutdown_rx
            .recv_timeout(Duration::from_secs(2))
            .map_err(|error| {
                MidgeError::Internal(format!(
                    "shutdown did not return after releasing the test lease: {error}"
                ))
            })?,
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            return Err(MidgeError::Internal(
                "shutdown test thread disconnected before returning the engine".to_string(),
            ));
        }
    };
    shutdown_thread
        .join()
        .map_err(|_| MidgeError::Internal("shutdown test thread panicked".to_string()))?;
    let release_completed = blocking_lease.wait_until_release_completed(Duration::from_secs(2));
    let retry_shutdown = engine.shutdown(Duration::from_secs(2));

    // Assert
    assert!(release_started, "shutdown never attempted lease release");
    assert!(
        returned_before_release,
        "shutdown exceeded its caller deadline while primary lease release was blocked"
    );
    assert!(
        matches!(first_shutdown, Err(MidgeError::Timeout(_))),
        "blocked fencing cleanup must return Timeout, got {first_shutdown:?}"
    );
    assert!(
        shutdown_elapsed < Duration::from_millis(250),
        "shutdown returned after its bounded deadline: {shutdown_elapsed:?}"
    );
    assert!(
        !release_completed_before_unblock,
        "shutdown released fencing resources before detached cleanup completed"
    );
    assert!(
        release_completed,
        "detached fencing cleanup did not finish after lease release resumed"
    );
    retry_shutdown?;
    Ok(())
}

#[test]
fn should_reject_writes_when_renewal_blocks_past_expiry() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let default_cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("default column family missing".to_string()))?;
    let lease = Arc::new(BlockingRenewalLease::new(Duration::from_secs(2)));
    install_blocking_renewal_lease(&mut engine, &lease)?;

    // Act
    assert!(lease.wait_until_renewal_started(Duration::from_secs(5)));
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while engine.is_primary_lease_healthy() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut transaction = engine.begin_tx(default_cf.id(), TransactionMode::ReadWrite)?;
    transaction.put(b"fenced-key".to_vec(), b"value".to_vec(), None)?;
    let write = transaction.commit(WriteOptions::sync());

    // Assert
    assert!(!engine.is_primary_lease_healthy());
    assert!(matches!(write, Err(MidgeError::Fenced(_))));
    lease.allow_renewal();
    engine.shutdown(Duration::from_secs(2))?;
    Ok(())
}

#[test]
fn should_retain_fencing_resources_when_shutdown_times_out_on_blocked_renewal() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let lease = Arc::new(BlockingRenewalLease::new(Duration::from_secs(2)));
    install_blocking_renewal_lease(&mut engine, &lease)?;
    assert!(lease.wait_until_renewal_started(Duration::from_secs(5)));

    // Act
    let first_shutdown = engine.shutdown(Duration::from_millis(25));
    let released_before_unblock = lease.release_started();
    lease.allow_renewal();
    let cleanup_completed = lease.wait_until_release_completed(Duration::from_secs(2));
    let retry_shutdown = engine.shutdown(Duration::from_secs(2));

    // Assert
    assert!(matches!(first_shutdown, Err(MidgeError::Timeout(_))));
    assert!(!released_before_unblock);
    assert!(cleanup_completed);
    retry_shutdown?;
    Ok(())
}

#[test]
fn should_allow_shutdown_retry_when_live_transaction_is_released() -> MidgeResult<()> {
    // Arrange
    let mut engine = Engine::open(OpenOptions::in_memory().build()?)?;
    let default_cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("default column family missing".to_string()))?;
    let transaction = engine.begin_tx(default_cf.id(), TransactionMode::ReadWrite)?;

    // Act
    let started = std::time::Instant::now();
    let first_shutdown = engine.shutdown(Duration::from_millis(25));

    // Assert
    assert!(matches!(first_shutdown, Err(MidgeError::Busy(_))));
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "shutdown blocked on a transaction owned by the calling thread"
    );
    assert!(matches!(
        engine.begin_tx(default_cf.id(), TransactionMode::ReadOnly),
        Err(MidgeError::Busy(_))
    ));

    drop(transaction);
    engine.shutdown(Duration::from_secs(2))?;
    assert!(matches!(
        engine.list_column_families(),
        Err(MidgeError::Closed(_))
    ));
    Ok(())
}

#[test]
fn should_reap_engine_without_blocking_drop_when_transaction_is_live() -> MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir().map_err(MidgeError::Io)?;
    let engine = Engine::open(OpenOptions::local(temp_dir.path()).build()?)?;
    let default_cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("default column family missing".to_string()))?;
    let transaction = engine.begin_tx(default_cf.id(), TransactionMode::ReadOnly)?;

    // Act
    let started = std::time::Instant::now();
    drop(engine);
    let drop_elapsed = started.elapsed();

    // Assert
    assert!(
        drop_elapsed < Duration::from_millis(250),
        "Engine::drop waited for its live transaction: {drop_elapsed:?}"
    );
    assert!(
        Engine::open(OpenOptions::local(temp_dir.path()).build()?).is_err(),
        "reaper released the primary lease while the runtime transaction was live"
    );

    drop(transaction);
    // Reaper completion is asynchronous and can lag under hosted machine load.
    let reopen_deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut reopened = loop {
        match Engine::open(OpenOptions::local(temp_dir.path()).build()?) {
            Ok(engine) => break engine,
            Err(error) if std::time::Instant::now() < reopen_deadline => {
                tracing::trace!(%error, "waiting for engine reaper to release lease");
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(error),
        }
    };
    reopened.shutdown(Duration::from_secs(2))?;
    Ok(())
}

#[test]
fn should_preserve_fenced_kind_when_empty_sync_commit_loses_writer_authority() -> MidgeResult<()> {
    // Arrange: replace this temporary database's leader record with a newer
    // holder so the explicit WAL sync observes lost authority.
    let temp_dir = tempfile::tempdir()?;
    let engine = Engine::open(OpenOptions::local(temp_dir.path()).build()?)?;
    let default_cf = engine
        .get_column_family("default")
        .ok_or_else(|| MidgeError::Internal("default column family missing".into()))?;
    let transaction = engine.begin_tx(default_cf.id(), TransactionMode::ReadWrite)?;
    let record_path = temp_dir.path().join(".midge_leader");
    let record = std::fs::read_to_string(&record_path)?;
    let epoch = record
        .lines()
        .find_map(|line| line.strip_prefix("epoch: "))
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| MidgeError::Internal("leader epoch missing".into()))?;
    let acquired_at = record
        .lines()
        .find_map(|line| line.strip_prefix("acquired_at: "))
        .ok_or_else(|| MidgeError::Internal("leader acquisition time missing".into()))?;
    std::fs::write(
        &record_path,
        format!(
            "epoch: {}\nholder_id: replacement-writer\nacquired_at: {acquired_at}\n",
            epoch + 1
        ),
    )?;

    // Act
    let result = transaction.commit(WriteOptions::sync());

    // Assert
    assert!(matches!(result, Err(MidgeError::Fenced(_))), "{result:?}");
    Ok(())
}

#[test]
fn should_treat_flush_compact_as_noop_in_memory_mode() {
    // Arrange
    let opts = OpenOptions::in_memory().build().expect("build options");

    // Act
    let engine = Engine::open(opts).expect("open memory engine");
    let cf = engine
        .create_column_family("test")
        .expect("create column family");

    // Assert
    engine.flush_cf(&cf).expect("memory flush should succeed");
    engine
        .compact_all()
        .expect("memory compact_all should succeed");
}

// These reopen qualifications wait for runtime shutdown, WAL drain, and lease
// cleanup. Their assertions concern the recovered data, not caller deadlines.
const PARTITIONED_COMPACTION_SHUTDOWN_TIMEOUT: Duration = Duration::from_mins(2);

fn partitioned_compaction_value(index: usize) -> Vec<u8> {
    (0..512)
        .map(|offset| {
            u8::try_from((index.wrapping_mul(31) + offset * 17) % 251)
                .expect("generated byte fits u8")
        })
        .collect()
}

fn assert_partitioned_compaction_reads(
    engine: &Engine,
    cf: &ColumnFamilyHandle,
) -> MidgeResult<()> {
    let layout = engine.metrics().get_storage_layout()?;
    let output_files: Vec<_> = layout
        .levels
        .iter()
        .flat_map(|level| level.files.iter())
        .filter(|file| file.cf_id == cf.id() && file.level > 0)
        .collect();
    assert!(
        output_files.len() > 1,
        "small target must produce multiple manifest outputs: {output_files:?}"
    );
    let unique_names: std::collections::HashSet<_> =
        output_files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(unique_names.len(), output_files.len());
    for file in output_files {
        let id = selected_table_id(&file.name, cf.id());
        assert_ne!(id.table, [0; 16]);
    }
    let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(
        read.get(b"key-0000")?.as_deref(),
        Some(partitioned_compaction_value(0).as_slice())
    );
    assert_eq!(
        read.get(b"key-0191")?.as_deref(),
        Some(partitioned_compaction_value(191).as_slice())
    );
    assert_eq!(read.get(b"key-0060")?, None);
    let bounded = Query::new()
        .start_key(bytes::Bytes::from_static(b"key-0010"))
        .end_key(bytes::Bytes::from_static(b"key-0030"));
    let forward = read.scan(&bounded)?.try_collect()?;
    let reverse = read.scan(&bounded.clone().reverse())?.try_collect()?;
    let expected: Vec<_> = (10..30)
        .map(|index| format!("key-{index:04}").into_bytes())
        .collect();
    assert_eq!(
        forward
            .iter()
            .map(|pair| pair.0.as_ref())
            .collect::<Vec<_>>(),
        expected.iter().map(Vec::as_slice).collect::<Vec<_>>()
    );
    assert_eq!(
        reverse
            .iter()
            .map(|pair| pair.0.as_ref())
            .collect::<Vec<_>>(),
        expected.iter().rev().map(Vec::as_slice).collect::<Vec<_>>()
    );
    drop(read);

    Ok(())
}

fn assert_partitioned_compaction_reopen(mut reopened: Engine) -> MidgeResult<()> {
    const KEY_COUNT: usize = 192;

    let reopened_cf = reopened.get_column_family("partitioned").ok_or_else(|| {
        MidgeError::Internal("partitioned column family missing after reopen".to_string())
    })?;
    let read = reopened.begin_tx(reopened_cf.id(), TransactionMode::ReadOnly)?;
    assert_eq!(
        read.scan(&Query::new())?.try_collect()?.len(),
        KEY_COUNT - 40
    );
    assert_eq!(
        read.get(b"key-0096")?.as_deref(),
        Some(partitioned_compaction_value(96).as_slice())
    );
    drop(read);
    let reopened_layout = reopened.metrics().get_storage_layout()?;
    let reopened_names: Vec<_> = reopened_layout
        .levels
        .iter()
        .flat_map(|level| level.files.iter())
        .filter(|file| file.cf_id == reopened_cf.id())
        .map(|file| file.name.as_str())
        .collect();
    assert_eq!(
        reopened_names
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        reopened_names.len()
    );
    reopened.shutdown(PARTITIONED_COMPACTION_SHUTDOWN_TIMEOUT)
}

fn assert_partitioned_compaction_engine_round_trip(
    mut open_options: impl FnMut() -> MidgeResult<OpenOptions>,
) -> MidgeResult<()> {
    const KEY_COUNT: usize = 192;
    const TARGET_SST_SIZE: usize = 4 * 1024;

    // Arrange
    let mut options = open_options()?;
    options.set_compaction_target_sst_size_for_test(TARGET_SST_SIZE);
    let mut engine = Engine::open(options)?;
    let cf = engine.create_column_family("partitioned")?;
    for batch in 0..4 {
        let mut transaction = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        for offset in 0..(KEY_COUNT / 4) {
            let index = batch * (KEY_COUNT / 4) + offset;
            transaction.put(
                format!("key-{index:04}").into_bytes(),
                partitioned_compaction_value(index),
                None,
            )?;
        }
        let write_options = if engine.cloud_mode {
            WriteOptions::cloud_strict()
        } else {
            WriteOptions::buffered()
        };
        transaction.commit(write_options)?;
        engine.flush_cf(&cf)?;
    }
    let mut delete = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
    delete.delete_range(b"key-0040".to_vec(), b"key-0080".to_vec())?;
    let delete_options = if engine.cloud_mode {
        WriteOptions::cloud_strict()
    } else {
        WriteOptions::buffered()
    };
    delete.commit(delete_options)?;
    engine.flush_cf(&cf)?;

    // Act
    engine.compact_all()?;

    // Assert
    assert_partitioned_compaction_reads(&engine, &cf)?;
    engine.shutdown(PARTITIONED_COMPACTION_SHUTDOWN_TIMEOUT)?;

    let mut reopen_options = open_options()?;
    reopen_options.set_compaction_target_sst_size_for_test(TARGET_SST_SIZE);
    assert_partitioned_compaction_reopen(Engine::open(reopen_options)?)
}

#[test]
fn should_preserve_partitioned_compaction_across_local_reopen() -> MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir().map_err(MidgeError::Io)?;

    // Act
    let result = assert_partitioned_compaction_engine_round_trip(|| {
        OpenOptions::local(temp_dir.path())
            .background_compaction(false)
            .with_memtable_size_limit(64 * 1024)
            // This qualifies partitioned output and recovery rather than the
            // response deadline. Hosted Windows runners can share disk load
            // with other test processes during the manual compaction.
            .runtime_response_timeout(Duration::from_mins(3))
            .build()
    });

    // Assert
    result
}

#[test]
fn should_preserve_partitioned_compaction_across_simulated_cloud_reopen() -> MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir().map_err(MidgeError::Io)?;

    // Act
    let result = assert_partitioned_compaction_engine_round_trip(|| {
        OpenOptions::cloud_simulated(temp_dir.path(), "partitioned-bucket", "partitioned-prefix")
            .background_compaction(false)
            .with_memtable_size_limit(64 * 1024)
            // This is a multi-output durability qualification, not a response
            // deadline test. Windows hosted runners can execute it alongside
            // the intentionally large compaction resource proof, so retain a
            // bounded but explicit allowance for that filesystem contention.
            .runtime_response_timeout(Duration::from_mins(3))
            .build()
    });

    // Assert
    result
}

mod selected_cloud_recovery;

#[derive(Default)]
struct FailingReleaseLease {
    release_attempts: std::sync::atomic::AtomicUsize,
}

impl cntryl_midge_durability::lease::PrimaryLease for FailingReleaseLease {
    fn try_acquire(
        self: Arc<Self>,
    ) -> Result<
        cntryl_midge_durability::lease::LeaseGuard,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Ok(cntryl_midge_durability::lease::LeaseGuard::token())
    }

    fn renew(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        Ok(())
    }

    fn release(&self) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        self.release_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(cntryl_midge_durability::lease::LeaseError::IoError(
            "lease store is read-only".to_string(),
        ))
    }

    fn ttl(&self) -> Duration {
        Duration::from_millis(300)
    }

    fn holder_id(&self) -> String {
        "failing-release-test".to_string()
    }

    fn epoch(&self) -> u64 {
        1
    }
}

#[test]
fn should_report_error_when_lease_release_keeps_failing() {
    // Arrange: after the heartbeat stops, an unreleased lease simply expires
    // at its TTL, so retrying past that only spins and floods the log.
    let lease = Arc::new(FailingReleaseLease::default());
    let engine_lease: Arc<dyn cntryl_midge_durability::lease::PrimaryLease> = lease.clone();
    let started = std::time::Instant::now();

    // Act
    let result = super::LeaseState::release_fencing_parts(None, Some(engine_lease), None, None);

    // Assert
    assert!(
        result.is_err(),
        "a release that never succeeds must be reported"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "release retries must stop near the lease TTL, took {:?}",
        started.elapsed()
    );
    let attempts = lease
        .release_attempts
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        (2..=64).contains(&attempts),
        "retries must back off, not spin: {attempts} attempts"
    );
}

#[test]
fn should_reject_commit_when_runtime_validity_expires_without_watchdog() -> MidgeResult<()> {
    // Arrange
    for cloud in [false, true] {
        for writes in [
            WriteOptions::best_effort(),
            if cloud {
                WriteOptions::cloud_async()
            } else {
                WriteOptions::sync()
            },
        ] {
            let directory = tempfile::tempdir()?;
            let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
            let options = if cloud {
                OpenOptions::cloud_simulated(directory.path(), "authority-test", "db")
                    .lease_clock_for_testing(Arc::new(clock.clone()))
                    .build()?
            } else {
                OpenOptions::local(directory.path()).build()?
            };
            let engine = Engine::open(options)?;
            let cf = engine.get_column_family("default").expect("default CF");
            let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
            tx.put(b"expired".to_vec(), b"value".to_vec(), None)?;
            // Act
            cloud_read_fencing::expire_writer(&engine, &clock);
            let result = tx.commit(writes);
            // Assert
            assert!(
                matches!(result, Err(MidgeError::Fenced(_))),
                "cloud={cloud}, outcome={result:?}"
            );
            if cloud {
                assert!(matches!(
                    engine.begin_tx(cf.id(), TransactionMode::ReadOnly),
                    Err(MidgeError::Fenced(_))
                ));
            } else {
                assert_eq!(
                    engine
                        .begin_tx(cf.id(), TransactionMode::ReadOnly)?
                        .get(b"expired")?,
                    None
                );
            }
        }
    }
    Ok(())
}

#[test]
fn should_reject_predecessor_writes_when_successor_maintains_and_restarts() -> MidgeResult<()> {
    use cntryl_midge_storage::simulation::{Schedule, SimulatedObjectStore};

    // Arrange
    for cloud in [false, true] {
        let directory = tempfile::tempdir()?;
        let current = directory.path().join("current");
        let next = directory.path().join("next");
        let clock = cntryl_midge_core::simulation::clock::SimulatedClock::new();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let options = |path: &std::path::Path| {
            let builder = if cloud {
                OpenOptions::cloud_simulated(path, "authority-test", "db")
                    .object_store_for_testing(Arc::new(objects.process()))
            } else {
                OpenOptions::local(path)
            };
            builder
                .lease_ttl(Duration::from_mins(10))
                .lease_clock_skew_tolerance(Duration::ZERO)
                .lease_clock_for_testing(Arc::new(clock.clone()))
                .build()
        };
        let epoch = |engine: &Engine| -> MidgeResult<u64> {
            if cloud {
                Ok(selected_cloud_recovery::selected(&objects)?.epoch)
            } else {
                Ok(engine.lease_state.lease.as_ref().unwrap().epoch())
            }
        };
        let mut seeder = Engine::open(options(&current)?)?;
        let cf = seeder.get_column_family("default").unwrap();
        let durability = if cloud {
            WriteOptions::cloud_strict()
        } else {
            WriteOptions::sync()
        };
        let mut seed = seeder.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        seed.put(b"seed".to_vec(), b"original".to_vec(), None)?;
        seed.commit(durability)?;
        seeder.flush_cf(&cf)?;
        seeder.shutdown(Duration::from_secs(5))?;
        let predecessor = Engine::open(options(&current)?)?;
        let mut before_gc = predecessor.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        before_gc.put(b"stale-before".to_vec(), b"invalid".to_vec(), None)?;
        let mut after_gc = predecessor.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
        after_gc.put(b"stale-after".to_vec(), b"invalid".to_vec(), None)?;
        let old_epoch = epoch(&predecessor)?;
        cloud_read_fencing::expire_writer(&predecessor, &clock);

        // Act: a new cloud writer has its own private cache. The local
        // takeover must use the same directory and a higher lease epoch.
        let target = if cloud { &next } else { &current };
        let mut successor = Engine::open(options(target)?)?;
        assert!(epoch(&successor)? > old_epoch);
        let first = before_gc.commit(WriteOptions::best_effort());
        let successor_cf = successor.get_column_family("default").unwrap();
        let mut update = successor.begin_tx(successor_cf.id(), TransactionMode::ReadWrite)?;
        update.put(b"seed".to_vec(), b"successor".to_vec(), None)?;
        update.commit(durability)?;
        successor.flush_cf(&successor_cf)?;
        successor.compact_all()?;
        let second = after_gc.commit(if cloud {
            WriteOptions::cloud_async()
        } else {
            WriteOptions::best_effort()
        });
        successor.shutdown(Duration::from_secs(5))?;
        let mut reopened = Engine::open(options(target)?)?;
        let read = reopened.begin_tx(successor_cf.id(), TransactionMode::ReadOnly)?;
        // Assert
        assert!(matches!(first, Err(MidgeError::Fenced(_))));
        assert!(matches!(second, Err(MidgeError::Fenced(_))));
        assert_eq!(read.get(b"seed")?.as_deref(), Some(b"successor".as_slice()));
        assert_eq!(read.get(b"stale-before")?, None);
        assert_eq!(read.get(b"stale-after")?, None);
        drop(read);
        reopened.shutdown(Duration::from_secs(5))?;
    }
    Ok(())
}

#[test]
fn should_repeat_the_shutdown_error_when_only_the_lease_is_left_to_release() -> MidgeResult<()> {
    // Arrange: the runtime failed, and its lease cleanup could not start then.
    let directory = tempfile::tempdir()?;
    let mut engine = Engine::open(OpenOptions::local(directory.path()).build()?)?;
    let failure = MidgeError::Internal("event loop panicked".into());
    engine.runtime_handle.lifecycle.shutdown.fail(failure);
    drop(engine.runtime.take());
    assert!(engine.lease_state.has_resources());

    // Act
    let first = engine.shutdown(Duration::from_secs(30));
    let second = engine.shutdown(Duration::from_secs(30));

    // Assert
    assert!(!engine.lease_state.has_resources());
    for result in [first, second] {
        assert!(
            matches!(&result, Err(MidgeError::Internal(_))),
            "{result:?}"
        );
    }
    Ok(())
}
