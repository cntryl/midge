use super::*;
use crate::runtime::TestRuntimeMsg;
use cntryl_midge_core::common::MidgeError;
use cntryl_midge_durability::wal::DurabilityPolicy;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

mod compaction_deadline_tests;

#[test]
fn should_slow_commit_inside_l0_soft_band_without_hard_stall(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let state = RuntimeState::new(directory.path().to_path_buf(), false);
    let (runtime, _) = Runtime::new();
    let delay = Duration::from_millis(30);
    let config = RuntimeConfig {
        runtime_response_timeout: Duration::from_secs(2),
        write_backpressure: crate::config::WriteBackpressureConfig {
            l0_soft_limit: Some(1),
            max_admission_delay: delay,
            ..Default::default()
        },
        ..RuntimeConfig::default()
    };
    let (mut runtime, handle) = runtime.start_with_config(state, config)?;
    let submission = |key: &'static [u8]| TransactionSubmission {
        charge: None,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(key),
            value: bytes::Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: cntryl_midge_core::types::ConflictPolicy::LastWriteWins,
    };
    assert!(matches!(
        handle.send_apply_transaction_and_wait(730_001, submission(b"seed"))?,
        RuntimeResponse::TransactionApplied { .. }
    ));

    // Act: the first write leaves one active L0 generation, inside the soft
    // band and below the configured hard ceiling.
    let started = Instant::now();
    let response = handle.send_apply_transaction_and_wait(730_002, submission(b"slow"));
    let elapsed = started.elapsed();

    // Assert: caller-side slowdown is observed, but the real event loop still
    // commits the write instead of returning WriteStall.
    assert!(matches!(
        response?,
        RuntimeResponse::TransactionApplied { .. }
    ));
    assert!(elapsed >= delay);
    assert_eq!(
        handle
            .write_admission
            .slowdown_count
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert!(
        handle
            .write_admission
            .slowdown_ns
            .load(std::sync::atomic::Ordering::Relaxed)
            >= u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX)
    );
    handle.shutdown(Duration::from_secs(2))?;
    assert!(runtime.wait_for_exit(Duration::from_secs(2)));
    Ok(())
}

#[cfg(feature = "failpoints")]
struct HeldSync {
    reached: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
    hook: &'static str,
}

#[cfg(feature = "failpoints")]
impl HeldSync {
    fn new() -> Self {
        Self::at("midge::wal::before_physical_sync")
    }

    fn at(hook: &'static str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (entered, reached) = crossbeam::channel::bounded(1);
        let (release, released) = crossbeam::channel::unbounded();
        let calls = Arc::new(AtomicUsize::new(0));
        fail::cfg_callback(hook, move || {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                entered.send(()).expect("signal held fsync");
                released
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release held fsync");
            }
        })
        .expect("configure held fsync");
        Self {
            reached,
            release,
            hook,
        }
    }
}

#[cfg(feature = "failpoints")]
struct HeldTwoSyncs {
    reached: crossbeam::channel::Receiver<()>,
    release: crossbeam::channel::Sender<()>,
}

#[cfg(feature = "failpoints")]
impl HeldTwoSyncs {
    fn new() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let (entered, reached) = crossbeam::channel::bounded(2);
        let (release, released) = crossbeam::channel::unbounded();
        let calls = Arc::new(AtomicUsize::new(0));
        fail::cfg_callback("midge::wal::before_physical_sync", move || {
            if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                entered.send(()).expect("signal held WAL sync");
                released
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release held WAL sync");
            }
        })
        .expect("configure held WAL sync");
        Self { reached, release }
    }
}

#[cfg(feature = "failpoints")]
impl Drop for HeldTwoSyncs {
    fn drop(&mut self) {
        let _ = self.release.send(());
        let _ = self.release.send(());
        fail::remove("midge::wal::before_physical_sync");
    }
}

#[cfg(feature = "failpoints")]
impl Drop for HeldSync {
    fn drop(&mut self) {
        let _ = self.release.send(());
        fail::remove(self.hook);
    }
}

#[cfg(feature = "failpoints")]
struct SpilledRuntime {
    runtime: Runtime,
    handle: RuntimeHandle,
    db_path: std::path::PathBuf,
    _directory: tempfile::TempDir,
}

#[cfg(feature = "failpoints")]
impl SpilledRuntime {
    fn new() -> cntryl_midge_core::common::MidgeResult<Self> {
        let directory = tempfile::tempdir().expect("runtime directory");
        let db_path = directory.path().join("db");
        std::fs::create_dir_all(&db_path).expect("create db directory");
        let state = RuntimeState::new(db_path.clone(), false);
        let (runtime, _) = Runtime::new();
        let (runtime, handle) = runtime.start_with_config(state, RuntimeConfig::default())?;
        Ok(Self {
            runtime,
            handle,
            db_path,
            _directory: directory,
        })
    }

    fn source(
        &self,
        request_id: u64,
        key: &'static [u8],
        value: &'static [u8],
    ) -> cntryl_midge_core::common::MidgeResult<
        crate::runtime::transaction_spill::TransactionOpSource,
    > {
        use crate::runtime::transaction_spill::{TransactionMemoryPool, TransactionWriteSet};
        use bytes::Bytes;

        let mut writes = TransactionWriteSet::new(
            Arc::new(TransactionMemoryPool::new(0)),
            &cntryl_midge_core::io::real::test_root(&self.db_path),
            false,
            request_id,
        );
        writes.push(TransactionOp::Put {
            cf_id: 0,
            key: Bytes::from_static(key),
            value: Bytes::from_static(value),
            ttl_seconds: None,
            insert_only: false,
        })?;
        Ok(writes.take_source())
    }
}

#[cfg(feature = "failpoints")]
struct CloudAsyncRuntime {
    runtime: Option<Runtime>,
    handle: RuntimeHandle,
    db_path: std::path::PathBuf,
    store: Arc<cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore>,
    _directory: tempfile::TempDir,
}

#[cfg(feature = "failpoints")]
impl CloudAsyncRuntime {
    fn new() -> cntryl_midge_core::common::MidgeResult<Self> {
        use cntryl_midge_durability::lease::LeaderStore as _;

        let directory = tempfile::tempdir().expect("CloudAsync runtime directory");
        let db_path = directory.path().join("db");
        std::fs::create_dir_all(&db_path).expect("create CloudAsync database");
        let state = RuntimeState::new_in_epoch(&db_path, false, 1);
        let cloud = Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
            db_path.join("cloud-store"),
        )?);
        let shared_metadata = Arc::new(
            cntryl_midge_storage::cloud::CloudStorage::from_object_store(
                cloud.clone(),
                Duration::from_secs(5),
            ),
        );
        let inventory: Arc<dyn cntryl_midge_storage::inventory::ObjectInventory> = cloud.clone();
        let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        ));
        hybrid.configure_object_inventories(Arc::clone(&inventory), inventory)?;
        let store = Arc::new(
            cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore::new(
                cntryl_midge_core::io::real::test_root(db_path.join("cloud-store")),
                cntryl_midge_durability::lease::LeaseClock::default(),
            ),
        );
        let leader_store: Arc<dyn cntryl_midge_durability::lease::LeaderStore> = store.clone();
        store.acquire_leadership("test-writer")?;
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(&state.fs, &db_path)?;
        cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
            &state.fs,
            &state.manifest,
        )
        .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
        let deadline =
            cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5));
        crate::runtime::ddl::fence_remote_registry_on_startup(
            &hybrid,
            &crate::runtime::ddl::DdlLeaseAuthority {
                store: Arc::clone(&leader_store),
                holder_id: "test-writer".into(),
                writer_epoch: 1,
            },
            &deadline,
        )?;
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(
            crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
                cloud: &shared_metadata,
                fs: state.fs.as_ref(),
                publication_lock: &crate::runtime::MetadataPublicationLock::default(),
                lock_wait_budget: Duration::from_secs(5),
                deadline: &deadline,
                authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                    store: store.as_ref(),
                    holder_id: "test-writer",
                    writer_epoch: 1,
                },
            },
            |_| Ok(()),
        )?;
        crate::runtime::hybrid_persistence::CloudPersistence::new(Arc::clone(&hybrid))
            .fence_cloud_wal_catalog(1)?;
        let policy = crate::runtime::CloudRuntimePolicy {
            wal_seal: crate::runtime::CloudWalSealPolicy {
                min_segment_bytes: 0,
                max_pending_writes: usize::MAX,
                max_flush_delay: Duration::from_secs(60),
            },
            ..crate::runtime::CloudRuntimePolicy::default()
        };
        let config = RuntimeConfig {
            wal_durability_policy: DurabilityPolicy::CloudAsync,
            hybrid_storage: Some(hybrid),
            cloud_metadata_storage: Some(shared_metadata),
            cloud_runtime_policy: policy,
            provider_ddl_fencing: true,
            leader_store: Some(Arc::clone(&leader_store)),
            leader_holder_id: Some("test-writer".into()),
            writer_epoch: 1,
            retry_policy: RuntimeRetryPolicy::fast_for_testing(),
            ..RuntimeConfig::default()
        };
        let (runtime, _) = Runtime::new();
        let (runtime, handle) = runtime.start_with_config(state, config)?;
        Ok(Self {
            runtime: Some(runtime),
            handle,
            db_path,
            store,
            _directory: directory,
        })
    }

    fn shutdown(mut self) -> cntryl_midge_core::common::MidgeResult<()> {
        let result = self.handle.shutdown(Duration::from_secs(10));
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown();
        }
        result
    }
}

#[cfg(feature = "failpoints")]
fn apply_cloud_async_put(
    fixture: &CloudAsyncRuntime,
    request_id: u64,
    key: &'static [u8],
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let write = submit_cloud_async_put(fixture, request_id, key)?;
    Ok(match write.recv_timeout(Duration::from_secs(5)) {
        Ok(RuntimeResponse::TransactionApplied { last_sequence, .. }) => last_sequence,
        response => panic!("CloudAsync write did not apply: {response:?}"),
    })
}

#[cfg(feature = "failpoints")]
fn submit_cloud_async_put(
    fixture: &CloudAsyncRuntime,
    request_id: u64,
    key: &'static [u8],
) -> cntryl_midge_core::common::MidgeResult<crossbeam::channel::Receiver<RuntimeResponse>> {
    use bytes::Bytes;

    let write = fixture
        .handle
        .router
        .register(request_id, "CloudAsync test write");
    fixture.handle.send(RuntimeMsg::ApplyTransaction {
        charge: None,
        request_id,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: Bytes::from_static(key),
            value: Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: None,
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
        response_tx: None,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    })?;
    Ok(write)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_service_independent_requests_when_cloud_append_receipt_is_held(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: hold the receipt after the real local WAL write has completed.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = CloudAsyncRuntime::new()?;
    let held = HeldSync::at("midge::wal::before_append_receipt");
    let first = submit_cloud_async_put(&fixture, 96_180, b"cloud-seal-prefix")?;
    held.reached.recv_timeout(Duration::from_secs(5)).unwrap();

    // Act: a later write waits for the applied prefix, while controls and reads progress.
    let later = submit_cloud_async_put(&fixture, 96_181, b"later")?;
    let progress = cloud_seal_control_and_read(&fixture, 96_182, 96_183);
    let first_waited = first.try_recv().is_err();
    let later_waited = later.try_recv().is_err();
    let (before_cut, before) = fixture
        .handle
        .snapshot_cache
        .load_family(0)
        .expect("family snapshot");
    drop(held);
    let first = first.recv_timeout(Duration::from_secs(5)).unwrap();
    let later = later.recv_timeout(Duration::from_secs(5)).unwrap();
    let (after_cut, after) = fixture
        .handle
        .snapshot_cache
        .load_family(0)
        .expect("family snapshot");

    // Assert: neither write was acknowledged before the receipt, and both are visible in order.
    assert_cloud_seal_control_and_read_progress(&progress, 96_182, 96_183, "append receipt");
    assert!(first_waited && later_waited);
    let RuntimeResponse::TransactionApplied {
        last_sequence: first_cut,
        ..
    } = first
    else {
        panic!("first write outcome: {first:?}");
    };
    let RuntimeResponse::TransactionApplied {
        last_sequence: later_cut,
        ..
    } = later
    else {
        panic!("later write outcome: {later:?}");
    };
    assert!(first_cut < later_cut);
    assert_eq!(before_cut, 0);
    assert_eq!(before.get(b"cloud-seal-prefix", before_cut)?, None);
    assert_eq!(after_cut, later_cut);
    assert_eq!(
        after.get(b"cloud-seal-prefix", first_cut)?,
        Some(b"value".to_vec())
    );
    assert_eq!(after.get(b"later", first_cut)?, None);
    assert_eq!(after.get(b"later", later_cut)?, Some(b"value".to_vec()));
    fixture.shutdown()
}

#[cfg(feature = "failpoints")]
#[test]
fn should_fence_after_cloud_append_completion_reports_unknown_outcome(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: fail the actual receipt after the WAL contains the transaction.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let fixture = CloudAsyncRuntime::new()?;
    fail::cfg("midge::wal::before_append_receipt", "return").unwrap();

    // Act: a subsequent write cannot cross the ambiguous prefix.
    let failed = submit_cloud_async_put(&fixture, 96_184, b"ambiguous")?;
    let result = failed.recv_timeout(Duration::from_secs(5)).unwrap();
    scenario.teardown();
    let later = submit_cloud_async_put(&fixture, 96_185, b"later")?;
    let later = later.recv_timeout(Duration::from_secs(5)).unwrap();
    let (sequence, snapshot) = fixture
        .handle
        .snapshot_cache
        .load_family(0)
        .expect("family snapshot");

    // Assert: the failure grants no visibility or durability acknowledgement.
    assert!(matches!(
        result,
        RuntimeResponse::Error {
            error: MidgeError::OutcomeUnknown(_),
            ..
        }
    ));
    assert!(matches!(
        later,
        RuntimeResponse::Error {
            error: MidgeError::RecoveryFailed(_) | MidgeError::Fenced(_),
            ..
        }
    ));
    assert_eq!(sequence, 0);
    assert_eq!(snapshot.get(b"ambiguous", sequence)?, None);
    assert_eq!(snapshot.get(b"later", sequence)?, None);
    drop(fixture);
    Ok(())
}

#[cfg(feature = "failpoints")]
fn request_cloud_async_seal(
    fixture: &CloudAsyncRuntime,
    request_id: u64,
    sequence: u64,
) -> cntryl_midge_core::common::MidgeResult<crossbeam::channel::Receiver<RuntimeResponse>> {
    let response = fixture
        .handle
        .router
        .register(request_id, "explicit CloudAsync seal");
    fixture.handle.send(RuntimeMsg::SealWalForCloud {
        request_id,
        sequence,
        wait_for_ack: false,
    })?;
    Ok(response)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_progress_control_while_cloud_seal_fsync_is_held(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: start a real CloudAsync runtime before holding its physical WAL sync.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = CloudAsyncRuntime::new()?;
    let held = HeldTwoSyncs::new();
    let last_sequence = apply_cloud_async_put(&fixture, 96_200, b"cloud-seal-prefix")?;
    let seal = request_cloud_async_seal(&fixture, 96_202, last_sequence)?;
    if held
        .reached
        .recv_timeout(Duration::from_millis(500))
        .is_err()
    {
        let pending = seal.try_recv();
        let _ = held.release.send(());
        let _ = fixture.shutdown();
        panic!("CloudAsync seal did not reach held physical fsync; response={pending:?}");
    }

    // Act: control and local read requests enter while the prefix fsync is held.
    let prefix_progress = cloud_seal_control_and_read(&fixture, 96_201, 96_204);
    held.release
        .send(())
        .expect("release held cloud prefix fsync");
    if held.reached.recv_timeout(Duration::from_secs(1)).is_err() {
        let pending = seal.try_recv();
        let _ = held.release.send(());
        let shutdown = fixture.shutdown();
        panic!(
            "CloudAsync footer sync was not held; seal response={pending:?}; shutdown={shutdown:?}"
        );
    }

    // Act: both request classes must progress during the footer barrier too.
    let footer_progress = cloud_seal_control_and_read(&fixture, 96_203, 96_205);
    held.release
        .send(())
        .expect("release held cloud footer fsync");
    let seal_result = seal.recv_timeout(Duration::from_secs(5));
    let shutdown = fixture.shutdown();

    // Assert: both control responses arrive under their respective holds; the later
    // seal request also proves the ticket returned to Ready after completion.
    assert_cloud_seal_control_and_read_progress(&prefix_progress, 96_201, 96_204, "prefix fsync");
    assert_cloud_seal_control_and_read_progress(&footer_progress, 96_203, 96_205, "footer fsync");
    assert!(matches!(
        seal_result,
        Ok(RuntimeResponse::Ok { request_id: 96_202 })
    ));
    shutdown?;
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_cloud_seal_control_and_read_progress(
    progress: &(
        Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError>,
        Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError>,
    ),
    control_id: u64,
    read_id: u64,
    phase: &str,
) {
    assert!(
        matches!(
            progress.0,
            Ok(RuntimeResponse::Ok { request_id }) if request_id == control_id
        ),
        "control request stalled behind CloudAsync {phase}: {progress:?}"
    );
    assert!(
        matches!(
            progress.1,
            Ok(RuntimeResponse::ReadValue {
                request_id,
                value: None,
                ..
            }) if request_id == read_id
        ),
        "local read stalled behind CloudAsync {phase}: {progress:?}"
    );
}

#[cfg(feature = "failpoints")]
fn cloud_seal_control_and_read(
    fixture: &CloudAsyncRuntime,
    control_id: u64,
    read_id: u64,
) -> (
    Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError>,
    Result<RuntimeResponse, crossbeam::channel::RecvTimeoutError>,
) {
    let control = fixture
        .handle
        .router
        .register(control_id, "control during CloudAsync seal");
    let read = fixture
        .handle
        .router
        .register(read_id, "local read during CloudAsync seal");
    fixture
        .handle
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
            request_id: control_id,
        }))
        .expect("send control request during seal");
    fixture
        .handle
        .send(RuntimeMsg::Test(TestRuntimeMsg::Read {
            request_id: read_id,
            cf_id: 0,
            key: b"cloud-seal-prefix".to_vec(),
            sequence: 0,
            requested_durability: cntryl_midge_core::types::ReadDurability::Strict,
        }))
        .expect("send local read during seal");
    (
        control.recv_timeout(Duration::from_millis(250)),
        read.recv_timeout(Duration::from_millis(250)),
    )
}

#[cfg(feature = "failpoints")]
#[test]
fn should_cancel_cloud_footer_when_lease_is_lost_after_prefix_sync(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: append a CloudAsync record and release its lease after the
    // accepted prefix sync, before the event loop admits the footer. The loop
    // may start that seal by itself right after the write.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = CloudAsyncRuntime::new()?;
    let store = Arc::clone(&fixture.store);
    let (released, release_observed) = crossbeam::channel::bounded(1);
    fail::cfg_callback(
        "midge::cloud::inject_fail_after_wal_flush_before_rotate",
        move || {
            let result = store.release_if_owner("test-writer", 1);
            let _ = released.send(result.is_ok_and(|released| released));
        },
    )
    .expect("release leadership between prefix sync and footer admission");
    let sequence = apply_cloud_async_put(&fixture, 96_300, b"stale-footer-lease")?;
    let wal_path = fixture
        .db_path
        .join(cntryl_midge_durability::wal::WAL_DIR)
        .join(cntryl_midge_durability::wal::segment_file_name(1));
    let before = std::fs::metadata(&wal_path)?.len();

    // Act: request cloud durability. The callback releases the lease only
    // after the accepted prefix sync reaches the reversible cancellation edge.
    let seal = request_cloud_async_seal(&fixture, 96_301, sequence)?;
    let response = seal.recv_timeout(Duration::from_secs(5));
    let was_released = release_observed.recv_timeout(Duration::from_secs(5));
    fail::remove("midge::cloud::inject_fail_after_wal_flush_before_rotate");
    let after = std::fs::metadata(&wal_path)?.len();
    let _ = fixture.shutdown();

    // Assert: lease loss cancels the reversible CloudFlush and no footer bytes
    // or successful seal receipt escape.
    assert_eq!(
        was_released,
        Ok(true),
        "test takeover did not release the lease"
    );
    assert!(matches!(
        response,
        Ok(RuntimeResponse::Error {
            request_id: 96_301,
            ..
        })
    ));
    assert_eq!(after, before, "stale authority appended WAL footer bytes");
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_fence_cloud_seal_when_footer_transition_fails_after_async_sync(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: fail after the accepted footer append and its durability barrier.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = CloudAsyncRuntime::new()?;
    let sequence = apply_cloud_async_put(&fixture, 96_310, b"footer-accepted-failure")?;
    fail::cfg("midge::wal_transition::after_footer", "return")
        .expect("configure post-footer failure");

    // Act
    let seal = request_cloud_async_seal(&fixture, 96_311, sequence)?;
    let response = seal.recv_timeout(Duration::from_secs(5));
    fail::remove("midge::wal_transition::after_footer");
    let shutdown = fixture.shutdown();

    // Assert: the accepted footer is retained as a recovery obligation and no
    // successful seal acknowledgement escapes the failed rotation transition.
    assert!(matches!(
        response,
        Ok(RuntimeResponse::Error {
            request_id: 96_311,
            ..
        })
    ));
    assert!(
        shutdown.is_err(),
        "fenced footer failure reported clean shutdown"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
fn spilled_strict_message(
    request_id: u64,
    source: crate::runtime::transaction_spill::TransactionOpSource,
) -> RuntimeMsg {
    RuntimeMsg::ApplySpilledTransaction {
        request_id,
        source,
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: 0,
        conflict_policy: ConflictPolicy::LastWriteWins,
        response_tx: None,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    }
}

#[cfg(feature = "failpoints")]
fn begin_runtime_snapshot(
    handle: &RuntimeHandle,
    request_id: u64,
) -> cntryl_midge_core::common::MidgeResult<(u64, Arc<crate::runtime::read_snapshot::ReadSnapshot>)>
{
    let response = handle
        .router
        .register(request_id, "test transaction snapshot");
    handle.send(RuntimeMsg::BeginTransaction {
        request_id,
        cf_id: 0,
    })?;
    match response.recv_timeout(Duration::from_secs(1)) {
        Ok(RuntimeResponse::BeginTransactionResult {
            start_sequence,
            snapshot: Some(snapshot),
            ..
        }) => Ok((start_sequence, snapshot)),
        result => panic!("transaction snapshot did not complete: {result:?}"),
    }
}

#[cfg(feature = "failpoints")]
fn await_transaction_applied(
    response: &crossbeam::channel::Receiver<RuntimeResponse>,
    request_id: u64,
) -> u64 {
    match response.recv_timeout(Duration::from_secs(10)) {
        Ok(RuntimeResponse::TransactionApplied {
            request_id: completed_id,
            last_sequence,
            ..
        }) if completed_id == request_id => last_sequence,
        result => panic!("transaction {request_id} did not apply: {result:?}"),
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_progress_control_while_spilled_strict_sync_is_held(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use bytes::Bytes;

    // Arrange: start the runtime before holding its physical sync worker.
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = SpilledRuntime::new()?;
    let held = HeldSync::new();
    let strict = fixture
        .handle
        .router
        .register(96_100, "spilled strict commit");

    // Act: park the actual physical fsync, then submit control, read and write work.
    fixture.handle.send(spilled_strict_message(
        96_100,
        fixture.source(96_100, b"spilled-strict", b"durable-value")?,
    ))?;
    held.reached
        .recv_timeout(Duration::from_secs(10))
        .expect("spilled transaction reached physical fsync");
    let control = fixture
        .handle
        .router
        .register(96_101, "control during spilled fsync");
    fixture.handle.send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
        request_id: 96_101,
    }))?;

    // Assert: the event loop stays available while the spill's fsync is held.
    assert!(matches!(
        control.recv_timeout(Duration::from_millis(250)),
        Ok(RuntimeResponse::Ok { request_id: 96_101 })
    ));
    let (old_cut, old_snapshot) = begin_runtime_snapshot(&fixture.handle, 96_102)?;
    assert_eq!(old_cut, 0);
    assert_eq!(old_snapshot.get(b"spilled-strict", 0)?, None);

    let later = fixture
        .handle
        .router
        .register(96_103, "later BestEffort commit");
    fixture.handle.send(RuntimeMsg::ApplyTransaction {
        charge: None,
        request_id: 96_103,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: Bytes::from_static(b"later-best-effort"),
            value: Bytes::from_static(b"later-value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::BestEffort),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
        response_tx: None,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    })?;
    assert!(strict.try_recv().is_err(), "strict write waits for fsync");
    assert!(
        later.try_recv().is_err(),
        "later write waits for ordered apply"
    );

    // Cleanup: let the worker finish before dropping its runtime owner.
    held.release.send(()).expect("release held fsync");
    let strict_sequence = await_transaction_applied(&strict, 96_100);
    let later_sequence = await_transaction_applied(&later, 96_103);
    assert!(later_sequence > strict_sequence);
    let (current_cut, current_snapshot) = begin_runtime_snapshot(&fixture.handle, 96_104)?;
    assert_eq!(current_cut, later_sequence);
    assert_eq!(
        current_snapshot.get(b"spilled-strict", later_sequence)?,
        Some(b"durable-value".to_vec())
    );
    assert_eq!(
        current_snapshot.get(b"later-best-effort", later_sequence)?,
        Some(b"later-value".to_vec())
    );
    drop(held);
    fixture.runtime.shutdown();
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_recover_spilled_strict_commit_after_post_sync_apply_failure(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = SpilledRuntime::new()?;
    fail::cfg("midge::wal::spilled_apply_op", "return")
        .expect("fail streamed apply after WAL sync");
    let response = fixture
        .handle
        .router
        .register(96_110, "spilled Strict post-sync apply");

    // Act: the pipeline completes the durable sync, then the injected apply
    // failure fences the writer before the transaction response is settled.
    fixture.handle.send(spilled_strict_message(
        96_110,
        fixture.source(96_110, b"spill-recovered", b"durable-before-apply")?,
    ))?;
    let outcome = response.recv_timeout(Duration::from_secs(10));
    fail::remove("midge::wal::spilled_apply_op");
    assert!(matches!(
        outcome,
        Ok(RuntimeResponse::Error {
            request_id: 96_110,
            ..
        })
    ));

    // Assert: cold recovery replays the complete synced spill as one unit.
    fixture.runtime.shutdown();
    let recovered = RuntimeState::try_new(
        fixture.db_path.clone(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )?;
    assert_eq!(recovered.applied_sequence, 3);
    let family = recovered.get_cf(0).expect("recovered column family");
    let snapshot = crate::runtime::read_snapshot::ReadSnapshot::new(
        Arc::clone(&family.memtable),
        family.immutable_memtables.clone(),
        recovered.manifest.files.clone(),
        Arc::clone(&recovered.fs),
        std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
        false,
        u64::MAX,
    );
    assert_eq!(
        snapshot.get(b"spill-recovered", recovered.applied_sequence)?,
        Some(b"durable-before-apply".to_vec())
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_return_unknown_outcome_when_spilled_strict_sync_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let fixture = SpilledRuntime::new()?;
    fail::cfg("midge::wal::inject_no_space_on_sync", "return")
        .expect("inject Strict spill sync failure");
    let response = fixture
        .handle
        .router
        .register(96_120, "spilled Strict failed sync");

    // Act
    fixture.handle.send(spilled_strict_message(
        96_120,
        fixture.source(96_120, b"spill-unknown", b"sync-may-have-failed")?,
    ))?;
    let outcome = response.recv_timeout(Duration::from_secs(10));
    fail::remove("midge::wal::inject_no_space_on_sync");

    // Assert: appended records are never acknowledged as applied or durable.
    assert!(matches!(
        outcome,
        Ok(RuntimeResponse::Error {
            request_id: 96_120,
            error: MidgeError::OutcomeUnknown(_),
        })
    ));
    fixture.runtime.shutdown();
    Ok(())
}

#[cfg(feature = "failpoints")]
const RUNTIME_PANIC_CHILD: &str = "MIDGE_RUNTIME_PANIC_CHILD";

#[test]
fn should_report_compaction_debt_when_pending_bytes_reach_the_hard_limit(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let directory = tempfile::tempdir()?;
    let state = RuntimeState::new(directory.path().to_path_buf(), false);
    let config = RuntimeConfig {
        write_backpressure: crate::config::WriteBackpressureConfig {
            pending_compaction_hard_limit: Some(1024),
            ..Default::default()
        },
        ..RuntimeConfig::default()
    };
    let (runtime, _) = Runtime::new();
    let (mut runtime, handle) = runtime.start_with_config(state, config)?;
    handle.write_admission.update_manifest(1024);

    // Act
    let stalled = handle.check_ingest_write_stall(0);
    handle.write_admission.update_manifest(0);
    let cleared = handle.check_ingest_write_stall(0);

    // Assert
    assert!(matches!(stalled, Err(MidgeError::WriteStall(message))
        if message.contains("pending compaction debt") && !message.contains("memory")));
    assert!(cleared.is_ok());
    assert_eq!(
        handle
            .diagnostics
            .write_admission_snapshot()
            .ingest_hint_total,
        1
    );
    handle.shutdown(Duration::from_secs(2))?;
    assert!(runtime.wait_for_exit(Duration::from_secs(2)));
    Ok(())
}

#[test]
fn should_count_ingest_hint_origin_once_when_pressure_flags_overlap() {
    // Arrange
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    let mask = crate::runtime::write_admission::PRESSURE_MEMORY
        | crate::runtime::write_admission::PRESSURE_CLOUD_PENDING;

    // Act
    let rejected = thread::scope(|scope| {
        let check = scope.spawn(|| handle.check_ingest_write_stall(0));
        let RuntimeMsg::CheckWriteStall { request_id, cf_id } = rx.recv().unwrap() else {
            panic!("expected advisory preflight");
        };
        assert_eq!(cf_id, 0);
        handle.router.complete(RuntimeResponse::WriteStallStatus {
            request_id,
            pressure_mask: mask,
        });
        check.join().unwrap()
    });

    // Assert: overlapping causes describe one rejected preflight.
    assert!(matches!(&rejected, Err(MidgeError::WriteStall(message))
        if message.contains("memtable memory pressure") && message.contains("cloud WAL backlog")));
    let counts = handle.diagnostics.write_admission_snapshot();
    assert_eq!(counts.ingest_hint_total, 1);
    assert_eq!(counts.hint_memory_total, 1);
    assert_eq!(counts.hint_cloud_pending_total, 1);
    assert_eq!(counts.hint_unknown_total, 0);
    assert_eq!(counts.commit_write_stall_total, 0);
    assert_eq!(handle.router.pending_len(), 0);
    assert!(rx.try_recv().is_err(), "no transaction was admitted");
    thread::scope(|scope| {
        let check = scope.spawn(|| handle.check_write_stall(0));
        let RuntimeMsg::CheckWriteStall { request_id, .. } = rx.recv().unwrap() else {
            panic!("expected control check");
        };
        handle.router.complete(RuntimeResponse::WriteStallStatus {
            request_id,
            pressure_mask: mask,
        });
        assert!(check.join().unwrap().unwrap());
    });
    assert_eq!(
        handle.diagnostics.write_admission_snapshot(),
        counts,
        "operator checks are not admission rejections"
    );
}

#[test]
fn should_retain_conservative_preflight_when_pressure_check_times_out() {
    // Arrange
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    let coordinator = crate::engine::IngestCoordinator::new(0);
    let submit = || {
        coordinator.submit_ops(
            &handle,
            TransactionSubmission {
                ops: vec![TransactionOp::Delete {
                    cf_id: 0,
                    key: bytes::Bytes::from_static(b"key"),
                }],
                charge: None,
                assertions: Vec::new(),
                durability_policy: Some(DurabilityPolicy::Batched),
                start_sequence: None,
                conflict_policy: ConflictPolicy::LastWriteWins,
            },
            false,
        )
    };
    thread::scope(|scope| {
        let first = scope.spawn(submit);
        let RuntimeMsg::ApplyTransaction { request_id, .. } = rx.recv().unwrap() else {
            panic!("expected first write");
        };
        handle.router.complete(RuntimeResponse::TransactionApplied {
            request_id,
            last_sequence: 1,
            op_count: 1,
            write_stall_hint: true,
        });
        assert_eq!(first.join().unwrap().unwrap(), 1);
    });

    // Act
    let rejected = submit();

    // Assert
    assert!(
        matches!(&rejected, Err(MidgeError::WriteStall(message)) if message == "write stalled for CF 0"),
        "{rejected:?}"
    );
    assert!(matches!(
        rx.try_recv(),
        Ok(RuntimeMsg::CheckWriteStall { cf_id: 0, .. })
    ));
    assert!(rx.is_empty());
    let counts = handle.diagnostics.write_admission_snapshot();
    assert_eq!(counts.ingest_hint_total, 1);
    assert_eq!(counts.hint_unknown_total, 1);
    assert_eq!(handle.router.pending_len(), 0);
    assert_eq!(counts.commit_write_stall_total, 0);
}

#[test]
fn should_count_preflight_queue_pressure_when_ingest_cannot_submit_its_check() {
    // Arrange: the preflight itself cannot enter a full bounded runtime queue.
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    handle.send(RuntimeMsg::RetryGc).unwrap();
    // Act
    let rejected = handle.check_ingest_write_stall(0);
    let operator = handle.check_write_stall(0);
    // Assert
    assert!(matches!(rejected, Err(MidgeError::WriteStall(_))));
    assert!(matches!(operator, Err(MidgeError::WriteStall(_))));
    let counts = handle.diagnostics.write_admission_snapshot();
    assert_eq!(counts.queue_total, 1);
    assert_eq!(counts.ingest_hint_total, 0);
    assert_eq!(handle.router.pending_len(), 0);
    assert!(matches!(rx.try_recv(), Ok(RuntimeMsg::RetryGc)));
    assert!(rx.try_recv().is_err());
}

#[test]
fn should_count_transaction_queue_rejections_once_without_retaining_requests() {
    // Arrange: no event loop can drain the bounded submission queue.
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    handle.send(RuntimeMsg::RetryGc).expect("fill queue");
    let op = TransactionOp::Put {
        cf_id: 0,
        key: bytes::Bytes::from_static(b"rejected"),
        value: bytes::Bytes::from_static(b"value"),
        ttl_seconds: None,
        insert_only: false,
    };
    let submission = || TransactionSubmission {
        charge: None,
        ops: vec![op.clone()],
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
    };

    // Act
    let rejected = handle.send_apply_transaction_and_wait(7001, submission());
    let control = handle.send(RuntimeMsg::RetryGc);

    // Assert
    assert!(matches!(rejected, Err(MidgeError::WriteStall(_))));
    assert!(matches!(control, Err(MidgeError::WriteStall(_))));
    assert_eq!(handle.diagnostics.write_admission_snapshot().queue_total, 1);
    assert_eq!(handle.router.pending_len(), 0);
    let directory = tempfile::tempdir().expect("spill directory");
    let mut writes = transaction_spill::TransactionWriteSet::new(
        Arc::new(transaction_spill::TransactionMemoryPool::new(512)),
        &cntryl_midge_core::io::real::test_root(directory.path()),
        false,
        7003,
    );
    writes
        .push(TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"rejected-spill"),
            value: bytes::Bytes::from(vec![1; 4096]),
            ttl_seconds: None,
            insert_only: false,
        })
        .expect("spill rejected transaction");
    assert!(writes.has_spills());
    let spilled = handle.send_spilled_transaction_and_wait(
        7003,
        SpilledTransactionSubmission {
            source: writes.take_source(),
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::Strict),
            start_sequence: 0,
            conflict_policy: ConflictPolicy::LastWriteWins,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
    );
    assert!(matches!(spilled, Err(MidgeError::WriteStall(_))));
    assert_eq!(handle.diagnostics.write_admission_snapshot().queue_total, 2);
    assert_eq!(handle.router.pending_len(), 0);
    assert!(matches!(rx.try_recv(), Ok(RuntimeMsg::RetryGc)));
    assert!(
        rx.try_recv().is_err(),
        "rejected writes never enter the queue"
    );
    drop(rx);
    let disconnected = handle.send_apply_transaction_and_wait(7002, submission());
    assert!(matches!(disconnected, Err(MidgeError::Internal(_))));
    assert_eq!(handle.diagnostics.write_admission_snapshot().queue_total, 2);
    assert_eq!(handle.router.pending_len(), 0);
    let (_other_runtime, other) = Runtime::new();
    assert_eq!(
        other.diagnostics.write_admission_snapshot(),
        crate::diagnostics::WriteAdmissionSnapshot::default()
    );
}

#[test]
fn should_keep_ddl_rejection_definite_when_the_runtime_queue_is_full() {
    // Arrange: the runtime cannot receive either DDL request.
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    handle.send(RuntimeMsg::RetryGc).expect("fill queue");

    // Act
    let create = handle.send_ddl_and_wait(RuntimeMsg::ManifestCreateColumnFamily {
        request_id: 7004,
        name: "not-admitted".to_string(),
    });
    let drop = handle.send_ddl_and_wait(RuntimeMsg::ManifestDropColumnFamily {
        request_id: 7005,
        cf_id: 1,
        discard_unflushed: false,
    });

    // Assert: neither request was admitted, so retryable backpressure must not
    // be converted to an unknown outcome.
    assert!(matches!(create, Err(MidgeError::WriteStall(_))));
    assert!(matches!(drop, Err(MidgeError::WriteStall(_))));
    assert!(matches!(rx.try_recv(), Ok(RuntimeMsg::RetryGc)));
    assert!(rx.try_recv().is_err());
}

#[test]
fn should_reject_new_transactions_given_runtime_is_closing_when_beginning() {
    // Arrange
    let lifecycle = Arc::new(RuntimeLifecycle::new());
    let transaction_guard = lifecycle.acquire().expect("acquire transaction guard");

    // Act
    lifecycle.begin_shutdown();

    // Assert
    assert_eq!(lifecycle.state(), RuntimeLifecycleState::Closing);
    assert_eq!(lifecycle.active_transaction_count(), 1);
    assert!(matches!(lifecycle.acquire(), Err(MidgeError::Busy(_))));

    drop(transaction_guard);
    lifecycle.mark_closed();
    assert_eq!(lifecycle.state(), RuntimeLifecycleState::Closed);
    assert!(matches!(lifecycle.acquire(), Err(MidgeError::Closed(_))));
}

#[test]
fn should_allow_shutdown_retry_when_initial_wait_times_out() {
    // Arrange: model a running worker that accepts the shutdown request but
    // deliberately withholds its response past the first deadline.
    let (runtime, handle) = Runtime::new();
    handle.lifecycle.mark_running();

    // Act
    let first = handle.shutdown(Duration::from_millis(5));

    // Assert
    assert!(matches!(first, Err(MidgeError::Timeout(_))));
    assert_eq!(handle.lifecycle.state(), RuntimeLifecycleState::Closing);
    assert!(
        handle.lifecycle.shutdown_response_is_available(),
        "timed-out shutdown must retain its response receiver for retry"
    );

    handle.lifecycle.mark_closed();
    assert!(handle.shutdown(Duration::from_millis(5)).is_ok());
    drop(runtime);
}

#[test]
fn should_return_timeout_error_but_leave_lease_held_given_second_concurrent_shutdown_caller_when_first_still_waiting(
) {
    // Arrange: keep the synthetic runtime marked as running without starting an
    // event loop, so the first caller owns the shutdown response wait until its
    // deadline. A running lifecycle represents the runtime whose Engine-level
    // fencing resources must remain held.
    let (runtime, handle) = Runtime::new();
    handle.lifecycle.mark_running();
    let first_handle = handle.clone();
    let (first_result_tx, first_result_rx) = std::sync::mpsc::channel();
    let first = thread::spawn(move || {
        first_result_tx
            .send(first_handle.shutdown(Duration::from_secs(1)))
            .expect("send first shutdown result");
    });
    let pending_deadline = std::time::Instant::now() + Duration::from_secs(1);
    while handle.router.pending_len() == 0 {
        assert!(
            std::time::Instant::now() < pending_deadline,
            "first shutdown caller did not register its response"
        );
        thread::yield_now();
    }

    // Act: this caller has its own much shorter deadline. It must not inherit
    // the first caller's blocking response-receiver mutex hold.
    let second = handle.shutdown(Duration::from_millis(20));

    // Assert
    assert!(matches!(second, Err(MidgeError::Timeout(_))));
    assert!(
        matches!(
            first_result_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ),
        "second shutdown caller waited for the first caller to finish"
    );
    assert!(handle
        .lifecycle
        .running
        .load(std::sync::atomic::Ordering::Acquire));
    assert!(matches!(
        first_result_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("receive first shutdown result"),
        Err(MidgeError::Timeout(_))
    ));
    first.join().expect("join first shutdown caller");

    handle.lifecycle.mark_closed();
    drop(runtime);
}

#[test]
fn should_replay_identical_terminal_error_to_every_shutdown_caller() {
    // Arrange
    let (runtime, handle) = Runtime::new();
    handle.lifecycle.mark_running();
    let first_handle = handle.clone();
    let first = thread::spawn(move || first_handle.shutdown(Duration::from_secs(1)));
    let pending_deadline = std::time::Instant::now() + Duration::from_secs(1);
    while handle.router.pending_len() == 0 {
        assert!(
            std::time::Instant::now() < pending_deadline,
            "shutdown caller did not register its response"
        );
        thread::yield_now();
    }

    // Act: model the event loop's terminal durability failure, then ask a later
    // caller to observe the already-completed shutdown result.
    handle
        .router
        .fail_all("synthetic terminal shutdown failure");
    let first_result = first.join().expect("join first shutdown caller");
    let replayed_result = handle.shutdown(Duration::from_millis(20));

    // Assert
    for result in [first_result, replayed_result] {
        assert!(matches!(
            result,
            Err(MidgeError::Internal(message))
                if message == "synthetic terminal shutdown failure"
        ));
    }

    handle.lifecycle.mark_closed();
    drop(runtime);
}

#[test]
fn should_transfer_shutdown_response_receiver_after_owner_times_out() {
    // Arrange
    let (runtime, handle) = Runtime::new();
    handle.lifecycle.mark_running();
    let first_handle = handle.clone();
    let first = thread::spawn(move || first_handle.shutdown(Duration::from_millis(20)));
    let state_deadline = std::time::Instant::now() + Duration::from_secs(1);
    let request_id = loop {
        let shutdown = handle
            .lifecycle
            .shutdown
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let super::lifecycle::ShutdownState::Receiving { request_id } = &*shutdown {
            break *request_id;
        }
        drop(shutdown);
        assert!(
            std::time::Instant::now() < state_deadline,
            "first shutdown caller did not begin receiving"
        );
        thread::yield_now();
    };
    let second_handle = handle.clone();
    let second = thread::spawn(move || second_handle.shutdown(Duration::from_secs(1)));

    // Act: after the owner returns its receiver to the coordinator, complete
    // the original request for the still-waiting caller that takes ownership.
    let first_result = first.join().expect("join first shutdown caller");
    handle.router.complete(RuntimeResponse::Ok { request_id });
    let second_result = second.join().expect("join second shutdown caller");
    let replayed_result = handle.shutdown(Duration::ZERO);

    // Assert
    assert!(matches!(first_result, Err(MidgeError::Timeout(_))));
    assert!(second_result.is_ok());
    assert!(replayed_result.is_ok());

    handle.lifecycle.mark_closed();
    drop(runtime);
}

/// Ends a test that hangs. It is far too long to measure speed.
const HANG_LIMIT: Duration = Duration::from_mins(2);

fn create_column_family_during_write_flood(
    handle: &RuntimeHandle,
    timeout: Duration,
) -> RuntimeResponse {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "control request could not enter the runtime during write flood"
        );
        match handle.send_and_wait_timeout(
            RuntimeMsg::ManifestCreateColumnFamily {
                request_id: next_request_id().expect("allocate DDL request id"),
                name: "flood-control".to_string(),
            },
            remaining,
        ) {
            Ok(Some(response)) => return response,
            Ok(None) => panic!("admitted control request starved behind write flood"),
            Err(MidgeError::WriteStall(_)) => thread::yield_now(),
            Err(error) => panic!("unexpected control request error: {error}"),
        }
    }
}

#[test]
fn should_process_shutdown_promptly_given_continuous_write_flood_when_shutdown_requested() {
    cntryl_midge_core::failpoints::with_read_gate(verify_shutdown_during_continuous_write_flood);
}

fn verify_shutdown_during_continuous_write_flood() {
    // Arrange
    let temp_dir = tempfile::TempDir::new().expect("create runtime directory");
    let (runtime, _) = Runtime::new();
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), true);
    let (mut runtime, handle) = runtime
        .start_with_config(state, RuntimeConfig::default())
        .expect("start runtime");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut writers = Vec::new();
    for writer_id in 0..2_u64 {
        let writer_handle = handle.clone();
        let writer_stop = Arc::clone(&stop);
        let writer_accepted = Arc::clone(&accepted);
        writers.push(thread::spawn(move || {
            let mut ordinal = 0_u64;
            while !writer_stop.load(std::sync::atomic::Ordering::Acquire) {
                let request_id = next_request_id().expect("allocate write request id");
                let result = writer_handle.send(RuntimeMsg::ApplyTransaction {
                    charge: None,
                    request_id,
                    ops: vec![TransactionOp::Put {
                        cf_id: 0,
                        key: bytes::Bytes::from(format!("flood-{writer_id}-{ordinal}")),
                        value: bytes::Bytes::from_static(b"v"),
                        ttl_seconds: None,
                        insert_only: false,
                    }],
                    assertions: Vec::new(),
                    durability_policy: Some(DurabilityPolicy::BestEffort),
                    start_sequence: None,
                    conflict_policy: ConflictPolicy::LastWriteWins,
                    response_tx: None,
                    caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
                });
                match result {
                    Ok(()) => {
                        writer_accepted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        ordinal = ordinal.saturating_add(1);
                    }
                    Err(MidgeError::WriteStall(_)) => thread::yield_now(),
                    // Closed when the runtime has already stopped.
                    Err(MidgeError::Busy(_) | MidgeError::Closed(_)) => break,
                    Err(error) => panic!("unexpected write flood error: {error}"),
                }
            }
        }));
    }
    let flood_deadline = std::time::Instant::now() + HANG_LIMIT;
    while accepted.load(std::sync::atomic::Ordering::Acquire) < 100 {
        assert!(
            std::time::Instant::now() < flood_deadline,
            "write flood did not reach the runtime"
        );
        thread::yield_now();
    }

    // Act: the writers only stop after both answers. A request that they could
    // starve would never be answered, so the limit does not measure speed.
    let control = create_column_family_during_write_flood(&handle, HANG_LIMIT);
    let shutdown = handle.shutdown(HANG_LIMIT);
    stop.store(true, std::sync::atomic::Ordering::Release);
    for writer in writers {
        writer.join().expect("join write flood worker");
    }

    // Assert
    assert!(matches!(
        control,
        RuntimeResponse::ColumnFamilyCreated { .. }
    ));
    assert!(
        shutdown.is_ok(),
        "shutdown failed under write flood: {shutdown:?}"
    );
    // The shutdown was answered. Its worker may still be closing.
    assert!(matches!(
        handle.send(RuntimeMsg::RetryGc),
        Err(MidgeError::Busy(_) | MidgeError::Closed(_))
    ));
    assert!(runtime.wait_for_exit(HANG_LIMIT));
    assert!(matches!(
        handle.send(RuntimeMsg::RetryGc),
        Err(MidgeError::Closed(_))
    ));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_answer_pending_router_request_given_event_loop_panic_when_awaiting_response() {
    if std::env::var(RUNTIME_PANIC_CHILD).as_deref() != Ok("router") {
        run_runtime_panic_child(
            "router",
            "runtime::tests::should_answer_pending_router_request_given_event_loop_panic_when_awaiting_response",
        );
        return;
    }

    // Arrange
    let scenario = fail::FailScenario::setup();
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let callback_fired = Arc::clone(&fired);
    fail::cfg_callback(
        "midge::runtime::before_get_runtime_metrics_response",
        move || {
            callback_fired.store(true, std::sync::atomic::Ordering::SeqCst);
            panic!("deterministic router-response panic");
        },
    )
    .expect("configure router-response panic");
    let temp_dir = tempfile::TempDir::new().expect("create runtime directory");
    let (runtime, _) = Runtime::new();
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), true);
    let (mut runtime, handle) = runtime
        .start_with_config(state, RuntimeConfig::default())
        .expect("start runtime");

    // Act
    let response = handle
        .send_and_wait(RuntimeMsg::GetRuntimeMetrics {
            request_id: next_request_id().expect("allocate metrics request id"),
        })
        .expect("panic recovery should answer routed request");

    // Assert
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
    assert!(matches!(
        response,
        RuntimeResponse::Error {
            error: MidgeError::Internal(message),
            ..
        } if message == "runtime event loop panicked before responding"
    ));
    assert!(runtime.wait_for_exit(Duration::from_secs(1)));
    fail::remove("midge::runtime::before_get_runtime_metrics_response");
    scenario.teardown();
}

#[cfg(feature = "failpoints")]
#[test]
fn should_answer_outcome_unknown_for_pending_apply_transaction_given_event_loop_panic_when_awaiting_response(
) {
    if std::env::var(RUNTIME_PANIC_CHILD).as_deref() != Ok("apply") {
        run_runtime_panic_child(
            "apply",
            "runtime::tests::should_answer_outcome_unknown_for_pending_apply_transaction_given_event_loop_panic_when_awaiting_response",
        );
        return;
    }

    // Arrange
    let scenario = fail::FailScenario::setup();
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let callback_fired = Arc::clone(&fired);
    fail::cfg_callback("midge::runtime::strict_group_before_collect", move || {
        callback_fired.store(true, std::sync::atomic::Ordering::SeqCst);
        panic!("deterministic inline-response panic");
    })
    .expect("configure apply-transaction panic");
    let temp_dir = tempfile::TempDir::new().expect("create runtime directory");
    let (runtime, _) = Runtime::new();
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let config = RuntimeConfig {
        wal_durability_policy: DurabilityPolicy::Strict,
        ..RuntimeConfig::default()
    };
    let (mut runtime, handle) = runtime
        .start_with_config(state, config)
        .expect("start runtime");
    let submission = TransactionSubmission {
        charge: None,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"panic-key"),
            value: bytes::Bytes::from_static(b"panic-value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
    };

    // Act
    let response = handle.send_apply_transaction_and_wait(
        next_request_id().expect("allocate transaction request id"),
        submission,
    );

    // Assert: routed transactions receive an explicit panic response instead
    // of waiting for their response deadline. The router cannot prove the
    // write never reached the WAL, so the outcome is unknown even here.
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
    assert!(matches!(
        response,
        Ok(RuntimeResponse::Error {
            error: MidgeError::OutcomeUnknown(message),
            ..
        }) if message.contains("runtime event loop panicked before responding")
    ));
    assert!(runtime.wait_for_exit(Duration::from_secs(1)));
    fail::remove("midge::runtime::strict_group_before_collect");
    scenario.teardown();
}

#[cfg(feature = "failpoints")]
#[test]
fn should_finish_accepted_transaction_given_caller_times_out_before_event_loop_resumes() {
    if std::env::var(RUNTIME_PANIC_CHILD).as_deref() != Ok("accepted-timeout") {
        run_runtime_panic_child(
            "accepted-timeout",
            "runtime::tests::should_finish_accepted_transaction_given_caller_times_out_before_event_loop_resumes",
        );
        return;
    }

    // Arrange: pause the event loop after it accepts and prepares a strict
    // transaction but before it can append the WAL record or answer.
    let scenario = fail::FailScenario::setup();
    let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
    let release_gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let callback_gate = Arc::clone(&release_gate);
    fail::cfg_callback("midge::runtime::strict_group_before_collect", move || {
        entered_tx
            .send(())
            .expect("signal accepted transaction boundary");
        let (released, changed) = &*callback_gate;
        let mut released = released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*released {
            released = changed
                .wait(released)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    })
    .expect("configure accepted transaction boundary");
    let temp_dir = tempfile::TempDir::new().expect("create runtime directory");
    let (runtime, _) = Runtime::new();
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let config = RuntimeConfig {
        wal_durability_policy: DurabilityPolicy::Strict,
        runtime_response_timeout: Duration::from_millis(20),
        ..RuntimeConfig::default()
    };
    let (mut runtime, handle) = runtime
        .start_with_config(state, config)
        .expect("start runtime");
    let caller_handle = handle.clone();
    let request_id = next_request_id().expect("allocate transaction request id");
    let submission = TransactionSubmission {
        charge: None,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"accepted-timeout-key"),
            value: bytes::Bytes::from_static(b"accepted-timeout-value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
    };
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
    let caller = thread::spawn(move || {
        let result = caller_handle.send_apply_transaction_and_wait(request_id, submission);
        result_tx.send(result).expect("send transaction result");
    });
    entered_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("event loop must accept transaction before caller deadline");

    // Act: keep the accepted request paused until its caller has returned.
    let caller_result = result_rx.recv_timeout(Duration::from_secs(1));
    let (released, changed) = &*release_gate;
    *released
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
    changed.notify_all();
    caller.join().expect("join transaction caller");

    // Assert: timeout ends only the wait. The event loop still commits the WAL
    // and memtable mutation, then exposes its unmatched completion as late.
    assert!(matches!(
        caller_result,
        Ok(Err(MidgeError::OutcomeUnknown(message)))
            if message.contains("ApplyTransaction")
                && message.contains(&format!("request_id={request_id}"))
    ));
    assert_strict_runtime_value(&handle, b"accepted-timeout-key", b"accepted-timeout-value");
    assert_eq!(handle.router.abandoned_requests_total(), 1);
    assert_eq!(handle.router.late_responses_total(), 1);

    handle.shutdown(Duration::from_secs(1)).expect("shutdown");
    assert!(runtime.wait_for_exit(Duration::from_secs(1)));
    fail::remove("midge::runtime::strict_group_before_collect");
    scenario.teardown();
}

#[cfg(feature = "failpoints")]
fn assert_strict_runtime_value(handle: &RuntimeHandle, key: &[u8], expected: &[u8]) {
    // Control queries remain available at the old applied cut while strict
    // I/O runs. Wait for the genuine unmatched transaction completion before
    // selecting the snapshot whose committed value this assertion protects.
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    while handle.router.late_responses_total() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "accepted transaction did not finish after its caller stopped waiting"
        );
        thread::yield_now();
    }
    let sequence = match handle
        .send_and_wait_timeout(
            RuntimeMsg::Test(TestRuntimeMsg::GetCurrentSequence {
                request_id: next_request_id().expect("allocate sequence request id"),
            }),
            Duration::from_secs(1),
        )
        .expect("query sequence after accepted transaction")
        .expect("sequence response before deadline")
    {
        RuntimeResponse::CurrentSequence { sequence, .. } => sequence,
        other => panic!("expected current sequence, got {other:?}"),
    };
    let read = handle
        .send_and_wait_timeout(
            RuntimeMsg::Test(TestRuntimeMsg::Read {
                request_id: next_request_id().expect("allocate read request id"),
                cf_id: 0,
                key: key.to_vec(),
                sequence,
                requested_durability: cntryl_midge_core::types::ReadDurability::Strict,
            }),
            Duration::from_secs(1),
        )
        .expect("read accepted transaction")
        .expect("read response before deadline");
    assert!(matches!(
        read,
        RuntimeResponse::ReadValue {
            value: Some(value),
            ..
        } if value == expected
    ));
}

#[cfg(feature = "failpoints")]
fn run_runtime_panic_child(scenario: &str, test_name: &str) {
    let output = std::process::Command::new(
        std::env::current_exe().expect("locate runtime unit-test executable"),
    )
    .arg("--exact")
    .arg(test_name)
    .arg("--nocapture")
    .arg("--test-threads=1")
    .env(RUNTIME_PANIC_CHILD, scenario)
    .output()
    .expect("run isolated runtime panic child");
    assert!(
        output.status.success(),
        "runtime panic child '{scenario}' failed; stdout={}; stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn should_not_block_snapshot_release_when_closing_queue_is_full() {
    // Arrange
    let (runtime, handle) = Runtime::new();
    assert!(handle.snapshot_pins.register(7, 11, Vec::new()));
    for _ in 0..RUNTIME_QUEUE_CAPACITY {
        handle
            .msg_tx
            .try_send(RuntimeMsg::RetryGc)
            .expect("fill bounded runtime queue");
    }
    handle.lifecycle.begin_shutdown();

    // Act
    let started = std::time::Instant::now();
    let removed = handle.unregister_snapshot_pin(7);

    // Assert
    assert!(removed);
    assert!(
        started.elapsed() < Duration::from_millis(100),
        "snapshot release blocked on the full closing queue"
    );
    drop(runtime);
}

#[test]
fn should_coalesce_gc_retries_when_snapshots_release_while_event_loop_is_busy() {
    // Arrange: nothing drains the queue, as when the event loop is busy with a
    // slow request, and every snapshot holds a distinct last SST pin.
    let (_runtime, mut handle) = Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(RUNTIME_QUEUE_CAPACITY);
    handle.msg_tx = tx;
    let releases = RUNTIME_QUEUE_CAPACITY as u64 * 2;
    for id in 0..releases {
        assert!(handle
            .snapshot_pins
            .register(id, 1, vec![format!("{id}.sst")]));
    }

    // Act
    for id in 0..releases {
        assert!(handle.unregister_snapshot_pin(id));
    }

    // Assert: releases cannot starve unrelated requests of queue capacity.
    assert_eq!(rx.len(), 1, "one queued retry covers every release");
    assert!(handle.send(RuntimeMsg::RetryGc).is_ok());
    assert!(matches!(rx.try_recv(), Ok(RuntimeMsg::RetryGc)));

    // Act: once the event loop starts the retry, a later release queues again.
    handle.snapshot_pins.begin_queued_gc_retry();
    assert!(handle
        .snapshot_pins
        .register(releases, 1, vec!["late.sst".into()]));
    assert!(handle.unregister_snapshot_pin(releases));
    assert!(matches!(rx.try_recv(), Ok(RuntimeMsg::RetryGc)));
}

// =========== next_request_id Tests ===========

#[test]
fn should_generate_unique_request_ids() {
    // Arrange
    // (no setup)

    // Act
    let id1 = next_request_id().expect("id");
    let id2 = next_request_id().expect("id");
    let id3 = next_request_id().expect("id");

    // Assert
    assert_ne!(id1, id2);
    assert_ne!(id2, id3);
    assert_ne!(id1, id3);
}

#[test]
fn should_increment_request_ids_monotonically() {
    // Arrange
    // (no setup)

    // Act
    let id1 = next_request_id().expect("id");
    let id2 = next_request_id().expect("id");
    let id3 = next_request_id().expect("id");

    // Assert
    assert!(id1 < id2);
    assert!(id2 < id3);
}

#[test]
fn should_allocate_request_ids_atomically_across_threads() {
    // Arrange
    let handles: Vec<_> = (0..5)
        .map(|_| {
            thread::spawn(|| {
                let mut ids = vec![];
                for _ in 0..20 {
                    ids.push(next_request_id().expect("id"));
                }
                ids
            })
        })
        .collect();

    // Act
    let all_ids: Vec<u64> = handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();

    // Assert - All IDs should be unique
    for i in 0..all_ids.len() {
        for j in (i + 1)..all_ids.len() {
            assert_ne!(all_ids[i], all_ids[j]);
        }
    }

    // Should have 100 IDs from 5 threads
    assert_eq!(all_ids.len(), 100);
}

#[test]
fn should_start_from_nonzero() {
    // Arrange
    // (no setup)

    // Act
    let id = next_request_id().expect("id");

    // Assert - Should never be 0
    assert!(id > 0);
}

#[test]
fn should_remain_exhausted_without_reusing_request_ids_after_wrap_boundary() {
    // Arrange
    let counter = std::sync::atomic::AtomicU64::new(u64::MAX);

    // Act
    let final_id = super::protocol::allocate_request_id(&counter);
    let first_exhausted = super::protocol::allocate_request_id(&counter);
    let still_exhausted = super::protocol::allocate_request_id(&counter);

    // Assert
    assert_eq!(final_id.expect("allocate final request ID"), u64::MAX);
    assert!(first_exhausted.is_err());
    assert!(still_exhausted.is_err());
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 0);
}

// =========== RuntimeMsg Tests ===========

#[test]
fn should_extract_request_id_from_message() {
    // Arrange
    let msg = RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 42 });

    // Act
    let req_id = msg.request_id();

    // Assert
    assert_eq!(req_id, Some(42));
}

#[test]
fn should_return_none_for_shutdown_message() {
    // Arrange
    let msg = RuntimeMsg::Shutdown;

    // Act
    let req_id = msg.request_id();

    // Assert
    assert_eq!(req_id, None);
}

fn write_side_request_response_messages() -> Vec<RuntimeMsg> {
    let file_meta = FileMeta {
        name: "contract.sst".to_string(),
        level: 0,
        size_bytes: 1,
        content_crc32c: None,
        cf_id: 0,
        smallest_key: None,
        largest_key: None,
        smallest_seq: None,
        largest_seq: None,
        key_bounds_complete: false,
        earliest_expiration_millis: None,
    };
    let compaction_plan = CompactionPlan {
        input_files: vec!["input.sst".to_string()],
        source_level: 0,
        target_level: 1,
        cf_id: 0,
    };
    vec![
        RuntimeMsg::FlushMemtable {
            request_id: 1,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        RuntimeMsg::Test(TestRuntimeMsg::FlushComplete {
            request_id: 2,
            cf_id: 0,
            sst_name: "flushed.sst".to_string(),
            sequence: 10,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::CheckCompaction { request_id: 3 }),
        RuntimeMsg::Test(TestRuntimeMsg::RunCompaction {
            request_id: 4,
            plan: compaction_plan,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::WalAppend {
            request_id: 5,
            cf_id: 0,
            key: b"k".to_vec(),
            value: Some(b"v".to_vec()),
            ttl_seconds: None,
            insert_only: false,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::WalAppendDeleteRange {
            request_id: 6,
            cf_id: 0,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            durability_policy: None,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::WalRotate { request_id: 7 }),
        RuntimeMsg::Test(TestRuntimeMsg::CheckGc { request_id: 12 }),
        RuntimeMsg::Test(TestRuntimeMsg::DeleteObsoleteSsts {
            request_id: 13,
            sst_names: vec!["old.sst".to_string()],
        }),
        RuntimeMsg::Test(TestRuntimeMsg::ManifestAddSst {
            request_id: 14,
            file_meta: file_meta.clone(),
        }),
        RuntimeMsg::Test(TestRuntimeMsg::ManifestCompactionComplete {
            request_id: 15,
            removed: vec!["old.sst".to_string()],
            added: vec![file_meta],
        }),
        RuntimeMsg::Test(TestRuntimeMsg::GetRuntimeConfig { request_id: 19 }),
    ]
}

fn read_side_request_response_messages() -> Vec<RuntimeMsg> {
    vec![
        RuntimeMsg::Test(TestRuntimeMsg::Read {
            request_id: 20,
            cf_id: 0,
            key: b"k".to_vec(),
            sequence: 1,
            requested_durability: cntryl_midge_core::types::ReadDurability::Strict,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::RangeScan {
            request_id: 21,
            cf_id: 0,
            start: b"a".to_vec(),
            end: b"z".to_vec(),
            sequence: 1,
            requested_durability: cntryl_midge_core::types::ReadDurability::Strict,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::CaptureReadSnapshot {
            request_id: 22,
            cf_id: 0,
            sequence: 1,
        }),
        RuntimeMsg::Test(TestRuntimeMsg::UnregisterSnapshot { snapshot_id: 23 }),
        RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 24 }),
        RuntimeMsg::Test(TestRuntimeMsg::StartupPing { request_id: 25 }),
    ]
}

fn assert_compact_all_protocol_roundtrip() {
    assert_eq!(
        RuntimeMsg::CompactAll { request_id: 4 }.kind_name(),
        "CompactAll"
    );
    assert!(RuntimeMsg::CompactAll { request_id: 7 }
        .request_id()
        .is_some());
    assert_eq!(
        RuntimeMsg::CompactAll { request_id: 8 }.kind_name(),
        "CompactAll"
    );

    let (runtime, _handle) = Runtime::new();
    let state = RuntimeState::new("/tmp/test_compact_all".into(), true);
    let (_runtime, h) = runtime
        .start_with_config(state, RuntimeConfig::default())
        .expect("start runtime");
    let resp = h
        .send_and_wait(RuntimeMsg::CompactAll {
            request_id: next_request_id().expect("id"),
        })
        .expect("compact_all call");
    match resp {
        RuntimeResponse::Ok { .. } => (),
        _ => panic!("CompactAll did not return Ok"),
    }

    h.send(RuntimeMsg::Shutdown).expect("send shutdown");
    assert!(
        RuntimeMsg::Test(TestRuntimeMsg::GetCurrentSequence { request_id: 7 })
            .request_id()
            .is_some()
    );
}

#[test]
fn should_extract_request_id_from_all_request_response_messages() {
    // Arrange
    let messages = write_side_request_response_messages()
        .into_iter()
        .chain(read_side_request_response_messages())
        .collect::<Vec<_>>();

    // Act
    // Assert
    assert!(messages
        .iter()
        .filter(|msg| !matches!(
            msg,
            RuntimeMsg::Test(TestRuntimeMsg::UnregisterSnapshot { .. })
        ))
        .all(|msg| msg.request_id().is_some()));
    assert_eq!(
        RuntimeMsg::Test(TestRuntimeMsg::UnregisterSnapshot { snapshot_id: 23 }).request_id(),
        None
    );
    assert_compact_all_protocol_roundtrip();
}

// =========== RuntimeResponse Tests ===========

#[test]
fn should_extract_request_id_from_response() {
    // Arrange
    let response = RuntimeResponse::Ok { request_id: 42 };

    // Act
    let req_id = response.request_id();

    // Assert
    assert_eq!(req_id, 42);
}

fn runtime_response_fixtures() -> Vec<RuntimeResponse> {
    let snapshot = Arc::new(crate::runtime::read_snapshot::ReadSnapshot::new(
        Arc::new(cntryl_midge_table::memtable::SkipListMemtable::new()),
        vec![],
        vec![],
        Arc::new(cntryl_midge_core::io::MockFs::new()),
        std::path::PathBuf::new(),
        true,
        0,
    ));
    vec![
        RuntimeResponse::Ok { request_id: 1 },
        RuntimeResponse::Error {
            request_id: 2,
            error: cntryl_midge_core::common::MidgeError::Internal("error".to_string()),
        },
        RuntimeResponse::ReadValue {
            request_id: 3,
            value: Some(b"value".to_vec()),
        },
        RuntimeResponse::RangeScanResults {
            request_id: 4,
            results: vec![(b"k".to_vec(), b"v".to_vec())],
        },
        RuntimeResponse::FlushComplete {
            request_id: 5,
            sst_name: "sst".to_string(),
        },
        RuntimeResponse::CompactionComplete {
            request_id: 6,
            output_ssts: vec!["out.sst".to_string()],
        },
        RuntimeResponse::ColumnFamilyCreated {
            request_id: 7,
            cf_id: 0,
        },
        RuntimeResponse::CurrentSequence {
            request_id: 8,
            sequence: 123,
        },
        RuntimeResponse::TransactionApplied {
            request_id: 9,
            last_sequence: 200,
            op_count: 2,
            write_stall_hint: false,
        },
        RuntimeResponse::WalAppended {
            request_id: 10,
            sequence: 201,
        },
        RuntimeResponse::ReadSnapshot {
            request_id: 11,
            snapshot,
        },
        RuntimeResponse::RuntimeConfigSnapshot {
            request_id: 12,
            memtable_size_limit: 1,
            memtable_flush_threshold: 1,
            enable_compaction: true,
            l0_compaction_trigger: 4,
            wal_durability_policy: DurabilityPolicy::Batched,
            wal_batch_config: cntryl_midge_durability::wal::policy::BatchConfig::default(),
        },
    ]
}

fn assert_response_payloads(responses: Vec<RuntimeResponse>) {
    for response in responses {
        match response {
            RuntimeResponse::ReadValue { value, .. } => {
                assert_eq!(value, Some(b"value".to_vec()));
            }
            RuntimeResponse::RangeScanResults { results, .. } => assert_eq!(results.len(), 1),
            RuntimeResponse::FlushComplete { sst_name, .. } => assert_eq!(sst_name, "sst"),
            RuntimeResponse::CompactionComplete { output_ssts, .. } => {
                assert_eq!(output_ssts, vec!["out.sst"]);
            }
            RuntimeResponse::CurrentSequence { sequence, .. } => assert_eq!(sequence, 123),
            RuntimeResponse::WalAppended { sequence, .. } => assert_eq!(sequence, 201),
            RuntimeResponse::ReadSnapshot { snapshot, .. } => assert_eq!(snapshot.cf_id, 0),
            RuntimeResponse::RuntimeConfigSnapshot {
                memtable_size_limit,
                memtable_flush_threshold,
                enable_compaction,
                l0_compaction_trigger,
                wal_durability_policy,
                wal_batch_config,
                ..
            } => {
                assert_eq!(memtable_size_limit, 1);
                assert_eq!(memtable_flush_threshold, 1);
                assert!(enable_compaction);
                assert_eq!(l0_compaction_trigger, 4);
                assert_eq!(wal_durability_policy, DurabilityPolicy::Batched);
                let default_batch = cntryl_midge_durability::wal::policy::BatchConfig::default();
                assert_eq!(wal_batch_config.max_delay_ms, default_batch.max_delay_ms);
                assert_eq!(wal_batch_config.max_bytes, default_batch.max_bytes);
            }
            _ => {}
        }
    }
}

#[test]
fn should_extract_request_id_from_response_fixtures() {
    // Arrange
    let responses = runtime_response_fixtures();

    // Act
    let request_ids: Vec<u64> = responses.iter().map(RuntimeResponse::request_id).collect();

    // Assert
    assert_eq!(request_ids, (1..=12).collect::<Vec<_>>());
    assert_response_payloads(responses);
}

// =========== ResponseRouter Tests ===========

#[test]
fn should_register_then_complete_response() {
    // Arrange
    let router = ResponseRouter::new();

    // Act - Register and deliver response
    let rx = router.register(42, "TestRequest");
    router.complete(RuntimeResponse::Ok { request_id: 42 });

    // Assert - Should receive response
    let received = rx.recv().unwrap();
    assert_eq!(received.request_id(), 42);
}

#[test]
fn should_handle_multiple_pending_requests() {
    // Arrange
    let router = Arc::new(ResponseRouter::new());
    let rx1 = router.register(1, "TestRequest");
    let rx2 = router.register(2, "TestRequest");
    let rx3 = router.register(3, "TestRequest");

    // Act - Complete in different order
    router.complete(RuntimeResponse::Ok { request_id: 2 });
    router.complete(RuntimeResponse::Ok { request_id: 1 });
    router.complete(RuntimeResponse::Ok { request_id: 3 });

    // Assert - Should receive correct responses
    assert_eq!(rx1.recv().unwrap().request_id(), 1);
    assert_eq!(rx2.recv().unwrap().request_id(), 2);
    assert_eq!(rx3.recv().unwrap().request_id(), 3);
}

#[test]
fn should_handle_orphaned_response() {
    // Arrange - a receiver registered under a different request id
    let router = ResponseRouter::new();
    let rx = router.register(1, "TestRequest");

    // Act - complete a response with no matching registered request id
    router.complete(RuntimeResponse::Ok { request_id: 999 });

    // Assert - the orphaned completion must be dropped, not misdelivered to an
    // unrelated pending receiver
    assert!(matches!(
        rx.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));
}

// =========== RuntimeHandle Tests ===========

#[test]
fn should_create_runtime_handle() {
    // Arrange
    let (runtime, handle) = Runtime::new();

    // Act - clone the handle
    let handle2 = handle.clone();

    // Assert - both handles submit onto the same underlying channel, so both
    // sends must succeed against the still-live runtime
    assert!(handle
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 1 }))
        .is_ok());
    assert!(handle2
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 2 }))
        .is_ok());

    drop(runtime);
}

#[test]
fn should_handle_send_noop_message() {
    // Arrange
    let (runtime, handle) = Runtime::new();
    let msg = RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 1 });

    // Act
    let result = handle.send(msg);

    // Assert
    assert!(result.is_ok());
    drop(runtime);
}

#[test]
fn should_detect_closed_channel_on_send() {
    // Arrange
    let (runtime, handle) = Runtime::new();

    // Act - Drop runtime to close channel
    drop(runtime);

    // Wait a moment for channel to close
    thread::sleep(std::time::Duration::from_millis(10));

    // Assert
    let result = handle.send(RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 1 }));
    assert!(result.is_err());
}

#[test]
fn should_require_request_id_for_send_wait() {
    // Arrange
    let (runtime, handle) = Runtime::new();
    let msg = RuntimeMsg::Shutdown;

    // Act
    let result = handle.send_and_wait(msg);

    // Assert
    assert!(result.is_err());
    drop(runtime);
}

#[test]
fn should_cleanup_response_route_given_runtime_timeout_when_runtime_accepts_without_responding() {
    // Arrange: keep the message receiver and lifecycle alive without starting
    // an event loop, so the request is accepted but no response is produced.
    let timeout = Duration::from_millis(20);
    let (runtime, handle) = Runtime::new_with_response_timeout(timeout);
    handle.lifecycle.mark_running();
    let request_id = next_request_id().expect("allocate request id");
    let started_at = std::time::Instant::now();

    // Act
    let result = handle.send_and_wait(RuntimeMsg::GetRuntimeMetrics { request_id });

    // Assert
    assert!(
        started_at.elapsed() >= timeout,
        "response wait returned before its configured deadline"
    );
    assert!(
        started_at.elapsed() < Duration::from_secs(1),
        "configured deadline did not bound the response wait"
    );
    assert!(matches!(
        result,
        Err(MidgeError::Timeout(message))
            if message.contains("GetRuntimeMetrics")
                && message.contains(&format!("request_id={request_id}"))
                && message.contains("20ms")
    ));
    assert_eq!(
        handle.router.pending_len(),
        0,
        "timed-out response route must be removed"
    );

    handle.lifecycle.mark_closed();
    drop(runtime);
}

#[test]
fn should_bound_routed_transaction_response_when_runtime_accepts_without_responding() {
    // Arrange
    let timeout = Duration::from_millis(20);
    let (runtime, handle) = Runtime::new_with_response_timeout(timeout);
    handle.lifecycle.mark_running();
    let request_id = next_request_id().expect("allocate request id");
    let submission = TransactionSubmission {
        charge: None,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"deadline-key"),
            value: bytes::Bytes::from_static(b"deadline-value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: None,
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
    };

    // Act
    let result = handle.send_apply_transaction_and_wait(request_id, submission);

    // Assert
    assert!(matches!(
        result,
        Err(MidgeError::OutcomeUnknown(message))
            if message.contains("ApplyTransaction")
                && message.contains(&format!("request_id={request_id}"))
                && message.contains("exceeded response timeout")
    ));

    handle.lifecycle.mark_closed();
    drop(runtime);
}

// =========== Runtime Tests ===========

#[test]
fn should_create_runtime() {
    // Arrange

    // Act
    let (runtime, handle) = Runtime::new();

    // Assert - a freshly created runtime starts life fully open for
    // submissions, before any event loop thread has been spawned
    assert_eq!(handle.lifecycle.state(), RuntimeLifecycleState::Open);

    drop(runtime);
}

#[test]
fn should_shutdown_runtime() {
    // Arrange
    let (runtime, handle) = Runtime::new();

    // Act
    runtime.shutdown();

    // Assert - shutdown must drive the lifecycle to Closed even when no
    // event loop thread was ever started
    assert_eq!(handle.lifecycle.state(), RuntimeLifecycleState::Closed);
}

// =========== CompactionPlan Tests ===========

#[test]
fn should_clone_compaction_plan_preserving_all_fields() {
    // Arrange
    let sst_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let plan = CompactionPlan {
        input_files: vec![sst_name.clone()],
        source_level: 0,
        target_level: 1,
        cf_id: 3,
    };

    // Act
    let cloned = plan.clone();

    // Assert - clone must be an independent, field-complete copy
    assert_eq!(cloned.input_files, vec![sst_name]);
    assert_eq!(cloned.source_level, plan.source_level);
    assert_eq!(cloned.target_level, plan.target_level);
    assert_eq!(cloned.cf_id, plan.cf_id);
}

// =========== FileMeta Tests ===========

#[test]
fn should_clone_file_meta_preserving_all_fields() {
    // Arrange
    let meta = FileMeta {
        name: "sst.sst".to_string(),
        level: 2,
        size_bytes: 100,
        content_crc32c: Some(0xdead_beef),
        cf_id: 4,
        smallest_key: Some(b"a".to_vec()),
        largest_key: Some(b"z".to_vec()),
        smallest_seq: Some(1),
        largest_seq: Some(100),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    };

    // Act
    let cloned = meta.clone();

    // Assert - clone must be an independent, field-complete copy
    assert_eq!(cloned.name, meta.name);
    assert_eq!(cloned.level, meta.level);
    assert_eq!(cloned.size_bytes, meta.size_bytes);
    assert_eq!(cloned.content_crc32c, meta.content_crc32c);
    assert_eq!(cloned.cf_id, meta.cf_id);
    assert_eq!(cloned.smallest_key, meta.smallest_key);
    assert_eq!(cloned.largest_key, meta.largest_key);
    assert_eq!(cloned.smallest_seq, meta.smallest_seq);
    assert_eq!(cloned.largest_seq, meta.largest_seq);
    assert_eq!(cloned.key_bounds_complete, meta.key_bounds_complete);
}

#[test]
fn should_report_runtime_timeout_counters_when_callers_time_out() {
    // Arrange
    let temp_dir = tempfile::TempDir::new().expect("create runtime directory");
    let (runtime, _) = Runtime::new();
    let state = RuntimeState::new(temp_dir.path().to_path_buf(), true);
    let (mut runtime, handle) = runtime
        .start_with_config(state, RuntimeConfig::default())
        .expect("start runtime");

    // Act: one caller gives up on its request, and one response arrives with no
    // caller left to receive it.
    let abandoned_id = next_request_id().expect("allocate abandoned request id");
    let _rx = handle.router.register(abandoned_id, "GetRuntimeMetrics");
    handle
        .router
        .abandon(abandoned_id, Duration::from_millis(20));
    handle.router.complete(RuntimeResponse::Ok {
        request_id: abandoned_id,
    });

    let response = handle
        .send_and_wait(RuntimeMsg::GetRuntimeMetrics {
            request_id: next_request_id().expect("allocate metrics request id"),
        })
        .expect("metrics request answered");

    // Assert
    let RuntimeResponse::RuntimeMetricsSnapshot { snapshot, .. } = response else {
        panic!("expected a runtime metrics snapshot, got {response:?}");
    };
    assert_eq!(
        snapshot.abandoned_runtime_requests_total, 1,
        "a caller that timed out must be visible to operators"
    );
    assert_eq!(
        snapshot.late_runtime_responses_total, 1,
        "work completed after its caller gave up must be visible to operators"
    );

    handle.shutdown(Duration::from_secs(1)).expect("shutdown");
    assert!(runtime.wait_for_exit(Duration::from_secs(1)));
}

#[test]
fn should_count_abandoned_request_given_routed_transaction_when_caller_times_out() {
    // Arrange
    let timeout = Duration::from_millis(20);
    let (runtime, handle) = Runtime::new_with_response_timeout(timeout);
    handle.lifecycle.mark_running();
    let request_id = next_request_id().expect("allocate request id");
    let submission = TransactionSubmission {
        charge: None,
        ops: vec![TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(b"abandoned-key"),
            value: bytes::Bytes::from_static(b"abandoned-value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: None,
        start_sequence: None,
        conflict_policy: ConflictPolicy::LastWriteWins,
    };

    // Act
    let result = handle.send_apply_transaction_and_wait(request_id, submission);

    // Assert
    assert!(matches!(result, Err(MidgeError::OutcomeUnknown(_))));
    assert_eq!(
        handle.router.abandoned_requests_total(),
        1,
        "a routed transaction timeout must be counted"
    );

    handle.lifecycle.mark_closed();
    drop(runtime);
}

// =========== Runtime gate classification tests ===========
//
// The publication gate and the storage-verification barrier classify messages
// from tables on `RuntimeMsg`. Those tables must list production traffic only:
// test-only hooks reach them through `RuntimeMsg::Test`, which delegates to a
// separate `TestRuntimeMsg` table, so a test build and a release build gate the
// same production messages the same way.

#[test]
fn should_defer_layout_mutating_messages_when_publication_gate_classifies() {
    // Arrange
    let deferred = vec![
        RuntimeMsg::ManifestPersist {
            request_id: 1,
            origin: cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        },
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id: 2,
            name: "cf".to_string(),
        },
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: 3,
            cf_id: 0,
            discard_unflushed: false,
        },
        RuntimeMsg::CompactionComplete {
            request_id: 4,
            input_ssts: Vec::new(),
            output_ssts: Vec::new(),
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        RuntimeMsg::CompactAll { request_id: 5 },
        RuntimeMsg::RetryGc,
    ];
    let passed = vec![
        RuntimeMsg::WalSync { request_id: 6 },
        RuntimeMsg::FlushMemtable {
            request_id: 7,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        RuntimeMsg::GetRuntimeMetrics { request_id: 8 },
        RuntimeMsg::BeginTransaction {
            request_id: 9,
            cf_id: 0,
        },
    ];

    // Act
    let deferred = deferred
        .into_iter()
        .map(|msg| (msg.kind_name(), msg.defers_under_publication_gate()))
        .collect::<Vec<_>>();
    let passed = passed
        .into_iter()
        .map(|msg| (msg.kind_name(), msg.defers_under_publication_gate()))
        .collect::<Vec<_>>();

    // Assert
    for (kind_name, is_deferred) in deferred {
        assert!(
            is_deferred,
            "{kind_name} must be deferred by an active publication gate"
        );
    }
    for (kind_name, is_deferred) in passed {
        assert!(
            !is_deferred,
            "{kind_name} must pass an active publication gate"
        );
    }
}

#[test]
fn should_classify_test_hooks_through_the_test_table_when_publication_gate_classifies() {
    // Arrange
    let manifest_hook = RuntimeMsg::Test(TestRuntimeMsg::ManifestAddSst {
        request_id: 1,
        file_meta: FileMeta {
            name: "a.sst".to_string(),
            level: 0,
            size_bytes: 1,
            content_crc32c: None,
            cf_id: 0,
            smallest_key: None,
            largest_key: None,
            smallest_seq: None,
            largest_seq: None,
            key_bounds_complete: false,
            earliest_expiration_millis: None,
        },
    });
    let inert_hook = RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 2 });

    // Act
    let manifest_hook_is_deferred = manifest_hook.defers_under_publication_gate();
    let inert_hook_is_deferred = inert_hook.defers_under_publication_gate();

    // Assert
    assert!(manifest_hook_is_deferred);
    assert!(!inert_hook_is_deferred);
}

#[test]
fn should_classify_messages_when_verification_barrier_is_active() {
    // Arrange
    let rejected = vec![
        RuntimeMsg::ApplyTransaction {
            charge: None,
            request_id: 1,
            ops: Vec::new(),
            assertions: Vec::new(),
            durability_policy: None,
            start_sequence: None,
            conflict_policy: ConflictPolicy::LastWriteWins,
            response_tx: None,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        RuntimeMsg::FlushMemtable {
            request_id: 2,
            cf_id: 0,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        RuntimeMsg::WalSync { request_id: 3 },
        RuntimeMsg::SealWalForCloud {
            request_id: 4,
            sequence: 1,
            wait_for_ack: false,
        },
        RuntimeMsg::ManifestPersist {
            request_id: 5,
            origin: cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        },
        RuntimeMsg::CompactAll { request_id: 6 },
    ];
    let deferred = vec![
        RuntimeMsg::CompactionComplete {
            request_id: 7,
            input_ssts: Vec::new(),
            output_ssts: Vec::new(),
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        RuntimeMsg::RetryGc,
    ];
    let allowed = vec![
        RuntimeMsg::GetRuntimeMetrics { request_id: 8 },
        RuntimeMsg::BeginTransaction {
            request_id: 9,
            cf_id: 0,
        },
        RuntimeMsg::CheckWriteStall {
            request_id: 10,
            cf_id: 0,
        },
    ];

    // Act
    let rejected = rejected
        .into_iter()
        .map(|msg| {
            (
                msg.kind_name(),
                msg.request_id(),
                msg.verification_barrier_action(),
            )
        })
        .collect::<Vec<_>>();
    let deferred = deferred
        .into_iter()
        .map(|msg| (msg.kind_name(), msg.verification_barrier_action()))
        .collect::<Vec<_>>();
    let allowed = allowed
        .into_iter()
        .map(|msg| (msg.kind_name(), msg.verification_barrier_action()))
        .collect::<Vec<_>>();

    // Assert
    for (kind_name, request_id, action) in rejected {
        assert!(
            matches!(
                action,
                VerificationBarrierAction::Reject { request_id: rejected_request_id }
                    if Some(rejected_request_id) == request_id
            ),
            "{kind_name} must fail fast under a verification barrier, addressed to its own request id"
        );
    }
    for (kind_name, action) in deferred {
        assert_eq!(
            action,
            VerificationBarrierAction::Defer,
            "{kind_name} must be parked, not dropped, under a verification barrier"
        );
    }
    for (kind_name, action) in allowed {
        assert_eq!(
            action,
            VerificationBarrierAction::Allow,
            "{kind_name} must pass a verification barrier"
        );
    }
}

#[test]
fn should_classify_test_hooks_through_the_test_table_when_verification_barrier_classifies() {
    // Arrange
    let rejected = RuntimeMsg::Test(TestRuntimeMsg::WalRotate { request_id: 1 });
    let deferred = RuntimeMsg::Test(TestRuntimeMsg::DeleteObsoleteSsts {
        request_id: 2,
        sst_names: Vec::new(),
    });
    let allowed = RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id: 3 });

    // Act
    let rejected_action = rejected.verification_barrier_action();
    let deferred_action = deferred.verification_barrier_action();
    let allowed_action = allowed.verification_barrier_action();

    // Assert
    assert!(matches!(
        rejected_action,
        VerificationBarrierAction::Reject { request_id: 1 }
    ));
    assert_eq!(deferred_action, VerificationBarrierAction::Defer);
    assert_eq!(allowed_action, VerificationBarrierAction::Allow);
}

/// Commit one row on a cloud engine, optionally panic the event loop, shut
/// down, lose the local disk, and read the row back from the cloud.
#[cfg(feature = "failpoints")]
fn row_after_shutdown_and_lost_disk(
    panic: bool,
) -> (crate::MidgeResult<()>, Duration, Option<bytes::Bytes>) {
    let directory = tempfile::tempdir().expect("engine directory");
    let options = || {
        crate::OpenOptions::cloud_simulated(directory.path(), "shutdown-panic", "db")
            .background_compaction(false)
            .build()
            .expect("cloud options")
    };
    let mut engine = crate::Engine::open(options()).expect("open engine");
    let mut write = engine
        .begin_tx(0, crate::TransactionMode::ReadWrite)
        .expect("begin");
    write
        .put(b"acknowledged".to_vec(), b"value".to_vec(), None)
        .expect("put");
    write
        .commit(crate::WriteOptions::cloud_async())
        .expect("commit");
    if panic {
        fail::cfg_callback(
            "midge::runtime::before_get_runtime_metrics_response",
            || {
                panic!("deterministic event-loop panic");
            },
        )
        .expect("configure panic");
        assert!(engine.metrics().get_runtime_metrics().is_err());
        fail::remove("midge::runtime::before_get_runtime_metrics_response");
    }
    let started = Instant::now();
    // The documentation asks the caller to repeat a shutdown that timed out.
    let mut shutdown = engine.shutdown(Duration::from_secs(2));
    if matches!(shutdown, Err(MidgeError::Timeout(_))) {
        shutdown = engine.shutdown(Duration::from_secs(2));
    }
    let waited = started.elapsed();
    drop(engine);
    let cloud = cntryl_midge_storage::simulated::simulated_cloud_root(directory.path());
    for entry in std::fs::read_dir(directory.path()).expect("list engine directory") {
        let path = entry.expect("entry").path();
        if cloud.starts_with(&path) {
            continue;
        }
        if path.is_dir() {
            std::fs::remove_dir_all(&path).expect("lose local directory");
        } else {
            std::fs::remove_file(&path).expect("lose local file");
        }
    }
    // The lease may be released by a detached worker after shutdown returns.
    let deadline = Instant::now() + Duration::from_secs(20);
    let engine = loop {
        match crate::Engine::open(options()) {
            Ok(engine) => break engine,
            Err(MidgeError::LeaseHeld(_)) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(error) => panic!("reopen: {error}; shutdown {shutdown:?} after {waited:?}"),
        }
    };
    let row = engine
        .begin_tx(0, crate::TransactionMode::ReadOnly)
        .expect("begin read")
        .get(b"acknowledged")
        .expect("read");
    (shutdown, waited, row)
}

#[cfg(feature = "failpoints")]
#[test]
fn should_not_report_clean_shutdown_when_the_event_loop_panicked() {
    if std::env::var(RUNTIME_PANIC_CHILD).as_deref() != Ok("clean-shutdown") {
        run_runtime_panic_child(
            "clean-shutdown",
            "runtime::tests::should_not_report_clean_shutdown_when_the_event_loop_panicked",
        );
        return;
    }

    // Arrange
    let scenario = fail::FailScenario::setup();
    let control = row_after_shutdown_and_lost_disk(false);
    assert!(control.0.is_ok() && control.2.is_some(), "{control:?}");

    // Act
    let (shutdown, waited, row) = row_after_shutdown_and_lost_disk(true);

    // Assert: success means that the last commits reached the cloud.
    scenario.teardown();
    assert!(
        shutdown.is_err() || row.is_some(),
        "shutdown {shutdown:?} after {waited:?}, row recovered from the cloud {row:?}"
    );
}

#[cfg(feature = "failpoints")]
#[test]
fn should_fail_every_shutdown_when_the_event_loop_panicked() {
    if std::env::var(RUNTIME_PANIC_CHILD).as_deref() != Ok("every-shutdown") {
        run_runtime_panic_child(
            "every-shutdown",
            "runtime::tests::should_fail_every_shutdown_when_the_event_loop_panicked",
        );
        return;
    }

    // Arrange: a transaction outlives the event loop.
    let scenario = fail::FailScenario::setup();
    let directory = tempfile::tempdir().expect("engine directory");
    let options = crate::OpenOptions::local(directory.path())
        .build()
        .expect("local options");
    let mut engine = crate::Engine::open(options).expect("open engine");
    let transaction = engine
        .begin_tx(0, crate::TransactionMode::ReadWrite)
        .expect("begin");
    let point = "midge::runtime::before_get_runtime_metrics_response";
    fail::cfg_callback(point, || panic!("deterministic event-loop panic"))
        .expect("configure panic");
    assert!(engine.metrics().get_runtime_metrics().is_err());

    // Act
    let open_transaction = engine.shutdown(HANG_LIMIT);
    drop(transaction);
    let results = [
        engine.shutdown(HANG_LIMIT),
        engine.shutdown(HANG_LIMIT),
        engine.shutdown(HANG_LIMIT),
    ];
    scenario.teardown();

    // Assert
    assert!(
        matches!(open_transaction, Err(MidgeError::Busy(_))),
        "{open_transaction:?}"
    );
    for result in results {
        assert!(
            matches!(&result, Err(MidgeError::Internal(_))),
            "{result:?}"
        );
    }
}

#[test]
fn should_keep_the_panic_result_when_a_shutdown_caller_is_waiting() {
    // A full queue keeps the caller sending, an empty one lets it receive.
    for queue_is_full in [true, false] {
        // Arrange
        let (runtime, mut handle) = Runtime::new();
        let (requests, queue) = crossbeam::channel::bounded(1);
        handle.msg_tx = requests;
        handle.lifecycle.mark_running();
        if queue_is_full {
            handle.msg_tx.send(RuntimeMsg::RetryGc).expect("fill queue");
        }
        let caller = handle.clone();
        let waiting = thread::spawn(move || caller.shutdown(Duration::from_secs(1)));
        while handle.router.pending_len() == 0 || queue.is_empty() {
            thread::yield_now();
        }

        // Act: no response will come, and the caller waits until its deadline.
        let panicked = || MidgeError::Internal("event loop panicked".into());
        handle.lifecycle.shutdown.fail(panicked());
        let _ = waiting.join().expect("join shutdown caller");
        handle.lifecycle.mark_closed();
        let later = handle.shutdown(Duration::from_secs(1));

        // Assert
        assert!(
            matches!(&later, Err(MidgeError::Internal(message)) if message == "event loop panicked"),
            "{later:?}"
        );
        assert_eq!(handle.router.pending_len(), 0);
        drop(runtime);
    }
}
