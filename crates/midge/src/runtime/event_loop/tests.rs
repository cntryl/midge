use super::compaction::CompactionCoordinator;
use super::*;
use crate::runtime::hybrid_persistence::CloudPersistence;
use crate::runtime::TestRuntimeMsg;
use crate::runtime::{state::RuntimeState, ResponseRouter};
use cntryl_midge_core::types::EntryType;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(super) fn receive_owned_compaction_completion(
    el: &EventLoop,
    worker: &crossbeam::channel::Receiver<RuntimeMsg>,
    deadline: Instant,
) -> RuntimeMsg {
    let completion = worker
        .recv_deadline(deadline)
        .expect("compaction completion notification");
    assert!(matches!(&completion, RuntimeMsg::CompactionComplete { .. }));
    wait_for_owned_compaction_ticket(el, deadline);
    completion
}

pub(super) fn wait_for_owned_compaction_ticket(el: &EventLoop, deadline: Instant) {
    assert_eq!(
        el.state.active_compactions.load(Ordering::Acquire),
        1,
        "the ready ticket must belong to the fixture's only compute job"
    );
    // The wakeup precedes the pool's owned result ticket. Await that owner
    // without advancing fairness or publication before dispatching once.
    while !el.actors.compaction_actor.has_ready_compute() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "owned compaction ticket did not settle"
        );
        std::thread::sleep(remaining.min(Duration::from_millis(1)));
    }
}

/// Wait until the publication worker has the phase that was just submitted.
///
/// A delete worker can have the metadata lock at that moment. The event loop
/// then tries the capture again on a later turn, which a fixture that steps the
/// publication by hand does not run.
pub(super) fn admit_deferred_publication(el: &mut EventLoop) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while CompactionCoordinator::has_pending_capture(el) {
        assert!(Instant::now() < deadline, "the capture was never admitted");
        std::thread::sleep(Duration::from_millis(1));
        CompactionCoordinator::retry_pending_publication(el);
    }
}

#[test]
fn should_dispatch_compact_all_before_background_cloud_progress() {
    // Arrange
    let request = RuntimeMsg::CompactAll { request_id: 91 };

    // Act
    let progress_first = request.is_mutation();

    // Assert
    assert!(!progress_first);
}

#[test]
fn should_preserve_fenced_kind_when_wal_sync_detects_stale_writer(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop
        .pipeline
        .wal_transition
        .fence("writer lease lost", None, true);
    let request_id = 9_001;
    let response = event_loop.routing.router.register(request_id, "WalSync");

    // Act
    super::wal::WalCoordinator::sync(&mut event_loop, request_id);

    // Assert
    let result = response.recv_timeout(Duration::from_secs(1));
    assert!(
        matches!(
            &result,
            Ok(RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::Fenced(_),
                ..
            })
        ),
        "unexpected WAL sync response: {result:?}"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_settle_parked_strict_group_before_shutdown_wal_barrier(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use crate::runtime::{ConflictPolicy, RuntimeResponse, TransactionOp};
    use bytes::Bytes;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.pipeline.inline_flush_worker = false;
    let db_path = event_loop.state.db_path.clone();
    let (entered, reached) = crossbeam::channel::bounded(1);
    let (release, released) = crossbeam::channel::bounded(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let callback_calls = Arc::clone(&calls);
    fail::cfg_callback("midge::wal::before_physical_sync", move || {
        if callback_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            entered.send(()).expect("signal held WAL sync");
            released
                .recv_timeout(Duration::from_secs(10))
                .expect("release held WAL sync");
        }
    })
    .expect("configure held WAL sync");

    let commit = event_loop.routing.router.register(94_050, "strict commit");
    let shutdown = event_loop.routing.router.register(94_051, "shutdown");
    event_loop.process_one(
        RuntimeMsg::ApplyTransaction {
            charge: None,
            request_id: 94_050,
            ops: vec![TransactionOp::Put {
                cf_id: 0,
                key: Bytes::from_static(b"shutdown-prefix"),
                value: Bytes::from_static(b"durable-before-shutdown"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
            start_sequence: None,
            conflict_policy: ConflictPolicy::LastWriteWins,
            response_tx: None,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        &crossbeam::channel::never(),
    );
    assert!(
        event_loop.wal_group_in_flight(),
        "Strict transaction was not accepted into the WAL pipeline: sequence={}, response={:?}",
        event_loop.state.sequence,
        commit.try_recv()
    );
    let gate_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        event_loop.progress_wal_pipeline();
        if reached.try_recv().is_ok() {
            break;
        }
        assert!(
            Instant::now() < gate_deadline,
            "strict group did not reach physical sync"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    // Act: shutdown must drain this owned barrier before requesting its final sync.
    let release_worker = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        release.send(()).expect("release held sync");
    });
    event_loop.handle_shutdown(Some(94_051));
    release_worker.join().expect("join WAL sync releaser");

    // Assert: the accepted Strict write settles before shutdown acknowledges.
    assert!(matches!(
        commit.try_recv(),
        Ok(RuntimeResponse::TransactionApplied {
            request_id: 94_050,
            ..
        })
    ));
    assert!(matches!(
        shutdown.try_recv(),
        Ok(RuntimeResponse::Ok { request_id: 94_051 })
    ));
    drop(event_loop);
    let recovered = RuntimeState::try_new(
        db_path,
        false,
        cntryl_midge_durability::RecoveryPolicy::Strict,
    )?;
    let family = recovered.get_cf(0).expect("recovered default family");
    assert_eq!(
        family.memtable.get(b"shutdown-prefix")?,
        Some(b"durable-before-shutdown".to_vec())
    );
    Ok(())
}

#[test]
fn should_preserve_resource_limit_when_compaction_launch_is_refused(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("cloud storage")
        .enable_ephemeral_sst_cache(7);

    // Act
    let result = event_loop.launch_compaction(crate::compaction::CompactionPlan::new(0, 0, 1));

    // Assert
    assert!(
        matches!(
            &result,
            Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
        ),
        "unexpected compaction launch result: {result:?}"
    );
    Ok(())
}

#[test]
fn should_wait_for_active_compaction_before_declaring_debt_clear(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_event_loop()?;
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, &["active-input.sst".to_string()])?;
    let request_id = 93;
    let response = event_loop.routing.router.register(request_id, "CompactAll");

    // Act
    super::compaction::CompactionCoordinator::compact_all(&mut event_loop, request_id);

    // Assert
    assert!(response.try_recv().is_err());
    assert!(event_loop
        .state
        .pending_compaction_waits
        .contains_key(&request_id));
    Ok(())
}

#[test]
fn should_drain_flush_completion_after_non_mutating_request(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.state.sequence = 1;
    event_loop
        .state
        .get_cf(0)
        .expect("default column family")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)?;
    event_loop.freeze_active_memtable(0)?;
    event_loop.schedule_next_flush_worker();
    let completion_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while event_loop.pipeline.flush_worker_result_rx.is_empty()
        && std::time::Instant::now() < completion_deadline
    {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(!event_loop.pipeline.flush_worker_result_rx.is_empty());
    let request_id = 92;
    let response = event_loop.routing.router.register(request_id, "Noop");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    event_loop.process_one(
        RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id }),
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response.recv_timeout(std::time::Duration::from_secs(1)),
        Ok(RuntimeResponse::Ok { request_id: 92 })
    ));
    assert_eq!(event_loop.state.flush_metrics.build_count, 1);
    Ok(())
}

#[test]
fn should_retry_transient_flush_failure_during_shutdown_checkpoint(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.state.sequence = 1;
    event_loop
        .state
        .get_cf(0)
        .expect("default column family")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)?;
    let flush_id = event_loop
        .freeze_active_memtable(0)?
        .expect("freeze non-empty memtable");
    event_loop
        .state
        .mark_immutable_flush_failed(flush_id)
        .expect("retain failed immutable for retry");
    let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(
        std::time::Duration::from_secs(2),
    );

    // Act
    event_loop.drain_shutdown_flush_pipeline_within(&deadline)?;

    // Assert
    assert!(event_loop
        .state
        .get_cf(0)
        .expect("default column family")
        .immutable_flushes
        .is_empty());
    Ok(())
}

fn unique_test_db_path(prefix: &str) -> std::path::PathBuf {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let counter = TEST_DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "{prefix}_{}_{}_{}",
        std::process::id(),
        unique,
        counter
    ))
}

/// Replace the WAL history recovery opened for `state` with one recording
/// `sealed`, then `open`, for segment files a test wrote by hand under
/// `db_path`. A member the test did not write is created empty.
pub(in crate::runtime::event_loop) fn record_wal_history(
    state: &mut RuntimeState,
    db_path: &std::path::Path,
    sealed: &[u64],
    open: u64,
) {
    // Release the ledger recovery opened before the fixture replaces it.
    state.wal.history = crate::runtime::wal_history::WalHistory::in_memory(0);
    let wal: Arc<dyn cntryl_midge_core::io::Fs> = Arc::new(
        cntryl_midge_core::io::RealFs::new(db_path.join(cntryl_midge_durability::wal::WAL_DIR))
            .expect("open the WAL directory"),
    );
    crate::runtime::wal_history::fixture::replace(&wal, sealed, open)
        .expect("record the WAL history");
    state.wal.history =
        crate::runtime::wal_history::WalHistory::open(wal, open, 0).expect("open the WAL ledger");
}

// Helper to create a minimal runtime state for testing
pub(in crate::runtime::event_loop) fn create_test_state() -> RuntimeState {
    RuntimeState::new("/tmp/test_event_loop".into(), true) // Memory mode
}

// Helper to create a new event loop
pub(in crate::runtime::event_loop) fn create_test_event_loop(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let state = create_test_state();
    let router = Arc::new(ResponseRouter::new());
    EventLoop::new(
        state,
        false,
        router,
        crate::runtime::RuntimeConfig {
            retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
            ..crate::runtime::RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

pub(in crate::runtime::event_loop) fn create_test_cloud_event_loop(
    storage_policy: cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy,
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    create_test_cloud_event_loop_with_reserved_names(storage_policy, None)
}

pub(in crate::runtime::event_loop) fn create_test_cloud_event_loop_with_reserved_names(
    storage_policy: cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy,
    next_sst: Option<u64>,
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    create_test_cloud_event_loop_with_store_factory(storage_policy, next_sst, |cloud| cloud)
}

pub(in crate::runtime::event_loop) fn create_test_cloud_event_loop_with_store_factory(
    storage_policy: cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy,
    next_sst: Option<u64>,
    store_factory: impl FnOnce(
        Arc<cntryl_midge_storage::filesystem::FileSystem>,
    ) -> Arc<dyn cntryl_midge_storage::inventory::ObjectStore>,
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let db_path = unique_test_db_path("midge_event_loop_cloud");
    std::fs::create_dir_all(&db_path).expect("create temp cloud event loop dir");
    if let Some(next) = next_sst {
        let fs = cntryl_midge_core::io::real::test_root(&db_path);
        cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, &db_path)?;
        let mut manifest = cntryl_midge_durability::metadata::Manifest::default();
        manifest.next_sst_seqs.insert(0, next);
        cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(&fs, &manifest)
            .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    }

    // The history starts under the event loop's lease, so its first segment
    // stays open.
    let state = RuntimeState::new_in_epoch(&db_path, false, 1);
    let router = Arc::new(ResponseRouter::new());
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud_store"))
            .expect("create cloud backend"),
    );
    let shared_metadata_store = store_factory(Arc::clone(&cloud));
    let shared_metadata = Arc::new(
        cntryl_midge_storage::cloud::CloudStorage::from_object_store(
            shared_metadata_store,
            // Only ends a request that hangs. A slow machine does not reach it.
            Duration::from_mins(2),
        ),
    );
    let inventory: Arc<dyn cntryl_midge_storage::inventory::ObjectInventory> = cloud.clone();
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        storage_policy,
    ));
    hybrid_storage.configure_object_inventories(Arc::clone(&inventory), inventory)?;
    let store: Arc<dyn cntryl_midge_durability::lease::LeaderStore> = Arc::new(
        cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore::new(
            cntryl_midge_core::io::real::test_root(db_path.join("cloud_store")),
            cntryl_midge_durability::lease::LeaseClock::default(),
        ),
    );
    store.acquire_leadership("test-writer")?;
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&state.fs, &db_path)?;
    cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
        &state.fs,
        &state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    // No test measures its setup, so a slow machine must not fail it.
    let deadline = cntryl_midge_core::common::OperationDeadline::unbounded();
    crate::runtime::ddl::fence_remote_registry_on_startup(
        &hybrid_storage,
        &crate::runtime::ddl::DdlLeaseAuthority {
            store: Arc::clone(&store),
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
    CloudPersistence::new(Arc::clone(&hybrid_storage)).fence_cloud_wal_catalog(1)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(Arc::clone(&hybrid_storage)),
        cloud_metadata_storage: Some(shared_metadata),
        provider_ddl_fencing: true,
        leader_store: Some(store),
        leader_holder_id: Some("test-writer".into()),
        writer_epoch: 1,
        retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
        ..crate::runtime::RuntimeConfig::default()
    };
    EventLoop::new(
        state,
        false,
        router,
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

pub(in crate::runtime::event_loop) fn create_test_local_event_loop(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let db_path = unique_test_db_path("midge_event_loop_local");
    std::fs::create_dir_all(&db_path).expect("create temp local event loop dir");

    let state = RuntimeState::new(db_path, false);
    let router = Arc::new(ResponseRouter::new());
    EventLoop::new(
        state,
        false,
        router,
        crate::runtime::RuntimeConfig {
            retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
            ..crate::runtime::RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

#[test]
fn should_use_injected_retry_policy_for_each_cloud_schedule(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let policy = crate::runtime::RuntimeRetryPolicy {
        cloud_seal: Duration::from_millis(11),
        cloud_wal: Duration::from_millis(13),
        cloud_delete: Duration::from_millis(17),
        manifest_reclamation: Duration::from_millis(19),
    };
    let config = crate::runtime::RuntimeConfig {
        retry_policy: policy,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let event_loop = EventLoop::new(
        create_test_state(),
        false,
        Arc::new(ResponseRouter::new()),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert_eq!(
        event_loop.pipeline.durability.cloud_seal_retry_delay(),
        policy.cloud_seal
    );
    assert_eq!(
        event_loop.actors.cloud_coordinator.cloud_wal_retry_delay(),
        policy.cloud_wal
    );
    assert_eq!(
        event_loop.actors.gc_actor.retry_delays(),
        (
            policy.cloud_delete,
            policy.manifest_reclamation,
            policy.cloud_delete
        )
    );
    Ok(())
}

#[test]
fn should_require_cloud_filename_allocation_when_compacting_in_salvage_mode(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange
    let directory = tempfile::tempdir()?;
    let state = RuntimeState::try_new(
        directory.path(),
        false,
        cntryl_midge_durability::RecoveryPolicy::Salvage,
    )?;
    let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        String::new(),
    ));
    let lease = Arc::new(
        cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
            cntryl_midge_durability::lease::CloudLeaseConfig {
                bucket: "test".to_string(),
                prefix: String::new(),
            },
            directory.path().to_path_buf(),
            Arc::clone(&cloud),
        ),
    );
    let _lease_guard = Arc::clone(&lease)
        .try_acquire()
        .expect("acquire cloud metadata lease");
    let hybrid = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud.clone(),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    let config = crate::runtime::RuntimeConfig {
        hybrid_storage: Some(hybrid),
        cloud_metadata_storage: Some(Arc::clone(&cloud)),
        writer_epoch: lease.epoch(),
        leader_store: lease.get_leader_store(),
        leader_holder_id: Some(lease.holder_id()),
        ..crate::runtime::RuntimeConfig::default()
    };
    let mut event_loop = EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    let publication_lock = event_loop.publication.metadata_publication_lock.clone();
    event_loop.routing.runtime_response_timeout = std::time::Duration::from_millis(10);
    let _publication = publication_lock
        .try_lock()
        .expect("hold metadata publication");

    // Act
    let result = event_loop
        .assign_compaction_output_sequence(crate::compaction::CompactionPlan::new(0, 0, 1));

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Busy(_)
            | cntryl_midge_core::common::MidgeError::Timeout(_))
    ));
    assert!(event_loop.state.manifest.files.is_empty());
    Ok(())
}

#[test]
fn should_fail_every_held_request_when_shutdown_drain_restores_deferred_work() {
    // Arrange: this is the exact state produced when a flush completion pops
    // one deferred DDL request into `pending_msg` while shutdown is draining.
    let mut event_loop = create_test_event_loop().expect("create event loop");
    let request_ids = [8101_u64, 8102, 8103, 8104, 8105, 8106, 8107, 8108];
    let receivers = request_ids
        .into_iter()
        .map(|request_id| {
            (
                request_id,
                event_loop
                    .routing
                    .router
                    .register(request_id, "TestRequest"),
            )
        })
        .collect::<Vec<_>>();
    event_loop.routing.pending_msg = Some(RuntimeMsg::ManifestCreateColumnFamily {
        request_id: 8101,
        name: "restored-during-drain".to_string(),
    });
    event_loop
        .publication
        .publication_gate
        .defer(RuntimeMsg::ManifestDropColumnFamily {
            request_id: 8102,
            cf_id: 1,
            discard_unflushed: false,
        });
    event_loop
        .publication
        .verification_barrier
        .deferred_messages
        .push_back(RuntimeMsg::ManifestPersist {
            request_id: 8103,
            origin: cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        });
    event_loop.publication.flush_barrier_waiters.insert(
        0,
        vec![super::flush::FlushBarrierWaiter {
            request_id: 8104,
            frontier: 1,
        }],
    );
    event_loop.state.pending_compaction_waits.insert(
        8105,
        event_loop
            .routing
            .router
            .request_deadline(8105, event_loop.routing.runtime_response_timeout)
            .unwrap(),
    );
    event_loop.pipeline.write_stall_waiters.register(8106, 0);
    event_loop.pipeline.durability.queue_waiter_for_key(
        0,
        crate::runtime::durability::DurabilityWaiter::CloudDurability { request_id: 8107 },
    );
    event_loop.pipeline.durability.queue_waiter(
        crate::runtime::durability::DurabilityWaiter::CloudDurability { request_id: 8108 },
    );
    event_loop.shutdown.shutting_down = true;

    // Act
    event_loop.restore_verification_deferred_message();
    event_loop.restore_publication_deferred_message();
    event_loop.fail_shutdown_held_work();

    // Assert
    for (request_id, receiver) in receivers {
        let response = receiver
            .recv_timeout(std::time::Duration::from_millis(100))
            .expect("shutdown rejection response");
        assert!(
            matches!(
                response,
                RuntimeResponse::Error {
                    request_id: response_id,
                    error: cntryl_midge_core::common::MidgeError::Busy(_),
                } if response_id == request_id
            ),
            "request {request_id} received the wrong shutdown response"
        );
    }
    assert!(event_loop.routing.pending_msg.is_none());
    assert!(event_loop
        .publication
        .publication_gate
        .deferred_messages_is_empty());
    assert!(event_loop
        .publication
        .verification_barrier
        .deferred_messages
        .is_empty());
    assert!(event_loop.publication.flush_barrier_waiters.is_empty());
    assert!(event_loop.state.pending_compaction_waits.is_empty());
    assert!(event_loop.pipeline.write_stall_waiters.is_empty());
    assert!(!event_loop.pipeline.durability.has_pending_waiters());
}

#[test]
fn should_retain_writer_epochs_in_recovered_cloud_wal_runtime_config() {
    // Arrange
    let config = crate::runtime::RuntimeConfig {
        recovered_cloud_wal_segments: [(1, 60)].into_iter().collect(),
        recovered_cloud_wal_segment_epochs: [(1, 7)].into_iter().collect(),
        recovered_local_wal_segments: [(2, 100)].into_iter().collect(),
        recovered_local_wal_segment_epochs: [(2, 8)].into_iter().collect(),
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let recovered = RecoveredCloudWalConfig::from(&config);

    // Assert
    assert_eq!(
        recovered.remote_segments.get(&1),
        Some(&crate::runtime::RecoveredCloudWalSegment {
            max_sequence: 60,
            writer_epoch: 7,
        })
    );
    assert_eq!(
        recovered.local_segments.get(&2),
        Some(&crate::runtime::RecoveredCloudWalSegment {
            max_sequence: 100,
            writer_epoch: 8,
        })
    );
}

#[test]
fn should_hold_cloud_frontier_at_local_recovery_gap_until_resumed_upload_is_acknowledged(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use cntryl_midge_durability::wal::cloud_catalog::{WalPublicationCatalog, OBJECT_KEY};

    // Arrange
    let db_path = unique_test_db_path("midge_recovered_cloud_wal_gap");
    let wal_dir = db_path.join("wal");
    let initialized = RuntimeState::new(db_path.clone(), false);
    drop(initialized);
    let (remote_bytes, remote_link, remote_entry) = sealed_cloud_recovery_segment_for_test(
        1,
        1,
        cntryl_midge_durability::wal::format::ChainLink::GENESIS,
        &[1],
    );
    let (local_bytes, _, local_entry) =
        sealed_cloud_recovery_segment_for_test(2, 1, remote_link, &[2, 3]);
    let local_segment = wal_dir.join(cntryl_midge_durability::wal::segment_file_name(2));
    std::fs::write(&local_segment, &local_bytes).expect("write recovered local WAL segment");
    let wal: Arc<dyn cntryl_midge_core::io::Fs> =
        Arc::new(cntryl_midge_core::io::RealFs::new(&wal_dir).expect("open the WAL directory"));
    crate::runtime::wal_history::fixture::replace(&wal, &[2], 3).expect("record the WAL history");

    let mut state = RuntimeState::new(db_path.clone(), false);
    state.sequence = 3;
    state.wal.frontiers.set_local_durable_for_test(3);
    state.reset_cloud_durable_sequence_for_recovery(0);
    let cloud_root = db_path.join("cloud_store");
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(&cloud_root)
            .expect("create cloud backend"),
    );
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    let cloud_persistence = CloudPersistence::new(Arc::clone(&hybrid_storage));
    cloud_persistence.fence_cloud_wal_catalog(1)?;
    write_recovered_cloud_segment_for_test(&cloud_root, &remote_entry, &remote_bytes);
    cloud_persistence
        .publish_wal_segments(
            std::slice::from_ref(&remote_entry),
            1,
            &cntryl_midge_core::common::OperationDeadline::unbounded(),
        )
        .map_err(cntryl_midge_core::common::MidgeError::from)?;
    // A successor resumes the upload under its own fence, but the segment
    // identity comes from the previous writer's sealed bytes.
    cloud_persistence.fence_cloud_wal_catalog(2)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(Arc::clone(&hybrid_storage)),
        recovered_cloud_wal_entries: [(1, remote_entry)].into_iter().collect(),
        recovered_cloud_wal_segments: [(1, 1)].into_iter().collect(),
        recovered_cloud_wal_segment_epochs: [(1, 1)].into_iter().collect(),
        recovered_local_wal_segments: [(2, 3)].into_iter().collect(),
        recovered_local_wal_segment_epochs: [(2, 1)].into_iter().collect(),
        writer_epoch: 2,
        ..crate::runtime::RuntimeConfig::default()
    };
    let router = Arc::new(ResponseRouter::new());

    // Act
    let mut event_loop = EventLoop::new(
        state,
        false,
        router,
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 1);
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(2),
        Some(3)
    );
    event_loop.drain_cloud_wal_upload_backlog();
    assert_eq!(hybrid_storage.pending_upload_count(), 1);
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .inflight_segment_for_sequence(2),
        Some(2)
    );

    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 1);
    let deadline = Instant::now() + Duration::from_secs(10);
    while event_loop.state.wal.frontiers.cloud_durable() < 3 {
        assert!(Instant::now() < deadline, "resumed upload did not publish");
        event_loop.tick_hybrid_storage();
        event_loop.drain_hybrid_storage_events();
        std::thread::yield_now();
    }
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 3);
    assert_eq!(
        std::fs::read(cloud_root.join(local_entry.object_key()))?,
        local_bytes
    );
    assert!(!cloud_root
        .join(cntryl_midge_durability::wal::segment_object_key(2, 2))
        .exists());
    let catalog = WalPublicationCatalog::decode(&std::fs::read(cloud_root.join(OBJECT_KEY))?)
        .map_err(|error| cntryl_midge_core::common::MidgeError::Corruption(error.to_string()))?;
    assert_eq!(catalog.fencing_epoch(), 2);
    assert_eq!(catalog.entries().last(), Some(&local_entry));
    Ok(())
}

#[test]
fn should_leave_later_write_queued_when_destructively_dropping_column_family() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create event loop");
    let cf_id = event_loop
        .actors
        .manifest_actor
        .create_column_family(&mut event_loop.state, "ordered-drop")
        .expect("create column family");
    let drop_request_id = 903;
    let write_request_id = 904;
    let drop_response = event_loop
        .routing
        .router
        .register(drop_request_id, "TestRequest");
    let write_response = event_loop
        .routing
        .router
        .register(write_request_id, "TestRequest");
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded();
    msg_tx
        .send(RuntimeMsg::ApplyTransaction {
            charge: None,
            request_id: write_request_id,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id,
                key: bytes::Bytes::from_static(b"later-key"),
                value: bytes::Bytes::from_static(b"later-value"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            response_tx: None,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        })
        .expect("queue later write");

    // Act: the DDL WAL barrier must cover only already-processed writes. It
    // must not pull a message ordered after the destructive drop across that
    // boundary and then discard it.
    super::manifest::ManifestCoordinator::drop_column_family(
        &mut event_loop,
        &msg_rx,
        drop_request_id,
        cf_id,
        true,
    );

    // Assert
    assert!(matches!(
        drop_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("drop response"),
        RuntimeResponse::Ok { .. }
    ));
    assert!(write_response.try_recv().is_err());
    let later_write = msg_rx.try_recv().expect("later write must remain queued");
    event_loop.handle_runtime_msg(later_write, &msg_rx);
    assert!(matches!(
        write_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("later write response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::InvalidArgument(message),
            ..
        } if message.contains("does not exist")
    ));
}

#[test]
fn should_cancel_column_family_waiters_after_drop_commits() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create event loop");
    let cf_id = event_loop
        .actors
        .manifest_actor
        .create_column_family(&mut event_loop.state, "drop-waiters")
        .expect("create column family");
    let flush_request_id = 905;
    let stall_request_id = 906;
    let drop_request_id = 907;
    let flush_response = event_loop
        .routing
        .router
        .register(flush_request_id, "TestRequest");
    let stall_response = event_loop
        .routing
        .router
        .register(stall_request_id, "TestRequest");
    let drop_response = event_loop
        .routing
        .router
        .register(drop_request_id, "TestRequest");
    event_loop.publication.flush_barrier_waiters.insert(
        cf_id,
        vec![super::flush::FlushBarrierWaiter {
            request_id: flush_request_id,
            frontier: 1,
        }],
    );
    event_loop
        .pipeline
        .write_stall_waiters
        .register(stall_request_id, cf_id);
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    super::manifest::ManifestCoordinator::drop_column_family(
        &mut event_loop,
        &msg_rx,
        drop_request_id,
        cf_id,
        false,
    );

    // Assert
    assert!(matches!(
        drop_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("drop response"),
        RuntimeResponse::Ok { .. }
    ));
    for response in [flush_response, stall_response] {
        assert!(matches!(
            response
                .recv_timeout(std::time::Duration::from_secs(1))
                .expect("canceled waiter response"),
            RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::InvalidArgument(message),
                ..
            } if message.contains("was dropped")
        ));
    }
    assert!(!event_loop
        .publication
        .flush_barrier_waiters
        .contains_key(&cf_id));
    assert!(!event_loop
        .pipeline
        .write_stall_waiters
        .contains(stall_request_id));
    assert!(event_loop
        .pipeline
        .write_stall_waiters
        .column_family_queue(cf_id)
        .is_none());
}

#[test]
fn should_apply_runtime_config_block_cache_policy_to_read_resources_when_initializing_event_loop(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let db_path = unique_test_db_path("midge_event_loop_config");
    std::fs::create_dir_all(&db_path).expect("create temp runtime config dir");
    let state = RuntimeState::new(db_path, false);
    let router = Arc::new(ResponseRouter::new());
    let config = crate::runtime::RuntimeConfig {
        block_cache_policy: cntryl_midge_table::sst::cache::CachePolicyType::ClockPro,
        block_cache_size: 512 * 1024,
        l0_compaction_trigger: 7,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let event_loop = EventLoop::new(
        state,
        false,
        router,
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        7
    );
    let read_resources = event_loop
        .authority
        .read_resources
        .as_ref()
        .expect("local runtime should construct read resources");
    assert_eq!(
        read_resources.block_cache().policy_type(),
        cntryl_midge_table::sst::cache::CachePolicyType::ClockPro
    );
    Ok(())
}

fn valid_sst_bytes_for_event_loop_test(key: &[u8], value: &[u8], seq: u64) -> Vec<u8> {
    use cntryl_midge_table::sst::SstFactory;

    let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(
        Arc::new(cntryl_midge_core::io::MockFs::new()),
        4096,
    );
    let mut writer = factory.create().expect("create test SST writer");
    writer
        .add_with_meta(key, Some(value), seq, EntryType::Put, None)
        .expect("add test SST entry");
    writer.finish_bytes().expect("finish test SST bytes")
}

fn test_manifest_l0_file_meta(
    name: &str,
    largest_seq: u64,
) -> cntryl_midge_durability::metadata::FileMeta {
    cntryl_midge_durability::metadata::FileMeta {
        name: name.to_string(),
        level: 0,
        size_bytes: 128,
        cf_id: 0,
        smallest_key: Some(format!("key-{largest_seq:04}").into_bytes()),
        largest_key: Some(format!("key-{largest_seq:04}").into_bytes()),
        smallest_seq: Some(largest_seq),
        largest_seq: Some(largest_seq),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
        ..Default::default()
    }
}

pub(super) fn write_runtime_l0_sst_for_test(
    event_loop: &EventLoop,
    name: &str,
    largest_seq: u64,
) -> cntryl_midge_durability::metadata::intent::FileMeta {
    let key = format!("key-{largest_seq:04}");
    let bytes = valid_sst_bytes_for_event_loop_test(key.as_bytes(), b"value", largest_seq);
    std::fs::create_dir_all(event_loop.state.host_sst_dir()).expect("create test sst dir");
    std::fs::write(event_loop.state.host_sst_dir().join(name), &bytes).expect("write test SST");
    cntryl_midge_durability::metadata::intent::FileMeta {
        name: name.to_string(),
        level: 0,
        size_bytes: bytes.len() as u64,
        content_crc32c: Some(crc32c::crc32c(&bytes)),
        cf_id: 0,
        smallest_key: Some(key.clone().into_bytes()),
        largest_key: Some(key.into_bytes()),
        smallest_seq: Some(largest_seq),
        largest_seq: Some(largest_seq),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    }
}

// =========== EventLoop Creation Tests ===========

#[test]
fn should_create_event_loop_given_supported_storage_modes() {
    // Arrange
    let memory_state = RuntimeState::new("/tmp/test_memory".into(), true);
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let fs_state = RuntimeState::new(temp_dir.path().to_path_buf(), false);

    // Act
    let memory_result = EventLoop::new(
        memory_state,
        false,
        Arc::new(ResponseRouter::new()),
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    );
    let fs_result = EventLoop::new(
        fs_state,
        false,
        Arc::new(ResponseRouter::new()),
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    );

    // Assert - both storage modes must construct successfully
    assert!(memory_result.is_ok());
    assert!(fs_result.is_ok());
}

#[test]
fn should_not_treat_blocked_auto_flush_candidate_as_standalone_actionable_work() {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(1_000_000),
    )
    .expect("create cloud event loop");
    let hybrid = event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage");
    let reservation = hybrid
        .reserve_for_flush_with_token(960_000)
        .expect("test flush reservation");
    hybrid.flush_completed_with_token(reservation, 960_000);

    event_loop.state.limits.memtable_flush_threshold = 1024;
    event_loop.state.limits.memtable_size_limit = 1024 * 1024;
    event_loop.state.sequence = 1;
    {
        let cf = event_loop.state.get_cf(0).expect("default cf");
        cf.memtable
            .put_with_seq(b"key".to_vec(), vec![0xA5; 2048], 1, None)
            .expect("seed memtable");
    }
    event_loop.state.total_memtable_bytes = event_loop
        .state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .size_bytes();

    // Act
    // Assert
    assert_eq!(event_loop.drain_auto_flush_memtables(), 1);
    assert_eq!(
        event_loop
            .state
            .get_cf(0)
            .expect("default cf")
            .immutable_flushes
            .len(),
        1,
        "the frozen memtable must remain queued for a bounded retry"
    );

    assert!(
        !event_loop.has_actionable_work(),
        "a retained flush with a future retry deadline must not spin the event loop"
    );
}

#[test]
fn should_schedule_compaction_after_l0_flush_when_threshold_reached(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(true);
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .extend((1..=3).map(|seq| test_manifest_l0_file_meta(&format!("pre-{seq}.sst"), seq)));

    let flushed = write_runtime_l0_sst_for_test(&event_loop, "threshold-crossing.sst", 4);
    event_loop.publish_flushed_sst(0, "threshold-crossing.sst", 4, Some(flushed), None)?;

    // Act
    // Assert
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "publishing the threshold-crossing L0 SST should schedule compaction"
    );
    assert_eq!(
        event_loop.state.compaction.compacting_ssts.len(),
        4,
        "scheduled L0 compaction should lock all threshold input files"
    );
    assert!(
        event_loop
            .state
            .compaction
            .compacting_ssts
            .iter()
            .any(|name| name == "threshold-crossing.sst"),
        "newly flushed SST should be part of the scheduled L0 compaction"
    );

    Ok(())
}

#[test]
fn should_schedule_compaction_from_existing_l0_files_during_startup_maintenance() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(true);
    for sequence in 1..=4 {
        let name = format!("recovered-{sequence}.sst");
        let _ = write_runtime_l0_sst_for_test(&event_loop, &name, sequence);
        event_loop
            .state
            .manifest
            .test_mut()
            .files
            .push(test_manifest_l0_file_meta(&name, sequence));
    }

    // Act
    event_loop.schedule_background_compaction_on_startup();

    // Assert
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "an eligible recovered L0 layout should compact without another flush"
    );
    assert_eq!(event_loop.state.compaction.compacting_ssts.len(), 4);
}

#[test]
fn should_schedule_recovery_compaction_above_hard_l0_ceiling_when_background_disabled() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(false);
    event_loop.state.limits.l0_compaction_trigger = 2;
    event_loop.state.limits.max_immutable_memtables = 0;
    event_loop
        .actors
        .compaction_actor
        .set_l0_file_count_threshold(2);
    assert_eq!(event_loop.state.l0_hard_ceiling(), 3);
    for sequence in 1..=4 {
        let name = format!("over-ceiling-{sequence}.sst");
        let _ = write_runtime_l0_sst_for_test(&event_loop, &name, sequence);
        event_loop
            .state
            .manifest
            .test_mut()
            .files
            .push(test_manifest_l0_file_meta(&name, sequence));
    }

    // Act
    event_loop.schedule_background_compaction_on_startup();

    // Assert
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "startup must pay down an over-ceiling recovered layout even when ordinary background work is disabled"
    );
    assert_ne!(event_loop.state.compaction.compacting_ssts.len(), 0);
}

#[test]
fn should_schedule_live_compaction_at_hard_l0_ceiling_when_background_disabled() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
        event_loop.pipeline.worker_msg_tx = Some(worker_tx);
        event_loop.state.set_compaction_enabled(false);
        event_loop.state.limits.l0_compaction_trigger = 2;
        event_loop.state.limits.max_immutable_memtables = 0;
        event_loop
            .actors
            .compaction_actor
            .set_l0_file_count_threshold(2);
        for sequence in 1..=3 {
            let name = format!("live-ceiling-{sequence}.sst");
            let _ = write_runtime_l0_sst_for_test(&event_loop, &name, sequence);
            event_loop
                .state
                .manifest
                .test_mut()
                .files
                .push(test_manifest_l0_file_meta(&name, sequence));
        }
        persist_pressure_input_layout(&event_loop);
        assert!(event_loop.state.l0_write_slot_unavailable(0));
        event_loop
            .pipeline
            .background_compaction_schedule
            .mark_due();
        // Act
        event_loop.run_background_compaction_maintenance_if_due();
        for _ in 0..16 {
            publish_one_pressure_compaction(&mut event_loop, &worker_rx);
            if event_loop
                .state
                .active_compactions
                .load(std::sync::atomic::Ordering::SeqCst)
                == 0
            {
                break;
            }
        }
        // Assert
        assert_eq!(
            event_loop
                .state
                .active_compactions
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        assert!(
            !event_loop.state.l0_write_slot_unavailable(0),
            "live publication must restore admission without reopening"
        );
        assert_eq!(
        event_loop
            .state
            .manifest
            .files
            .iter()
            .filter(|file| file.level == 0)
            .count(),
        1,
        "pressure recovery must stop after restoring admission; disabled background work does not force a manual drain"
    );
        assert!(!event_loop
            .schedule_one_background_compaction_if_needed("restored local admission")
            .expect("check ordinary background policy"));
        assert!(
            !event_loop.state.compaction_enabled(),
            "pressure recovery must preserve the configured background policy"
        );
    });
}

#[test]
fn should_continue_pressure_compaction_when_one_publication_leaves_l0_at_hard_ceiling() {
    cntryl_midge_core::failpoints::with_read_gate(|| {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
        event_loop.pipeline.worker_msg_tx = Some(worker_tx);
        event_loop.state.set_compaction_enabled(false);
        event_loop.state.limits.l0_compaction_trigger = 2;
        event_loop.state.limits.max_immutable_memtables = 0;
        event_loop
            .actors
            .compaction_actor
            .set_l0_file_count_threshold(2);
        for sequence in 1..=5 {
            let name = format!("pressure-followup-{sequence}.sst");
            let _ = write_runtime_l0_sst_for_test(&event_loop, &name, sequence);
            event_loop
                .state
                .manifest
                .test_mut()
                .files
                .push(test_manifest_l0_file_meta(&name, sequence));
        }
        persist_pressure_input_layout(&event_loop);
        assert!(event_loop.state.l0_write_slot_unavailable(0));
        assert!(event_loop.state.pending_compaction_waits.is_empty());
        event_loop
            .pipeline
            .background_compaction_schedule
            .mark_due();

        // Act
        event_loop.run_background_compaction_maintenance_if_due();
        for publication in 1..=2 {
            publish_one_pressure_compaction(&mut event_loop, &worker_rx);
            assert_eq!(
                event_loop.state.runtime_metrics_snapshot().compactions_run,
                publication,
                "each worker completion must publish its replacement"
            );
            if publication == 1 {
                assert!(
                    event_loop.state.l0_write_slot_unavailable(0),
                    "the first publication must leave debt requiring another compaction"
                );
                event_loop.run_request_fairness_slot();
                assert_eq!(
                    event_loop.state.active_compactions.load(Ordering::SeqCst),
                    1,
                    "the next fair turn must admit another compaction while L0 remains critical"
                );
            }
        }

        // Assert
        assert!(!event_loop.state.l0_write_slot_unavailable(0));
        assert_eq!(
            event_loop
                .state
                .manifest
                .files
                .iter()
                .filter(|file| file.level == 0)
                .count(),
            1,
            "pressure recovery must stop after restoring admission"
        );
        assert_eq!(
            event_loop.state.active_compactions.load(Ordering::SeqCst),
            0
        );
        assert!(!event_loop
            .schedule_one_background_compaction_if_needed(
                "restored admission after pressure followup"
            )
            .expect("check ordinary background policy"));
        assert!(!event_loop.state.compaction_enabled());
        assert!(event_loop.state.pending_compaction_waits.is_empty());
    });
}

fn persist_pressure_input_layout(event_loop: &EventLoop) {
    event_loop
        .state
        .manifest_store
        .save_snapshot_for(
            cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
            &event_loop.state.manifest,
        )
        .expect("persist the recovered pressure input layout");
    let persisted =
        cntryl_midge_durability::metadata::ManifestPersistence::load_with_fs_and_policy(
            &event_loop.state.fs,
            crate::RecoveryPolicy::Strict,
        )
        .expect("read the durable pressure input layout");
    assert_eq!(persisted.files.len(), event_loop.state.manifest.files.len());
    for (file, expected) in persisted.files.iter().zip(&event_loop.state.manifest.files) {
        assert!(file.same_identity(expected));
        assert!(event_loop
            .state
            .fs
            .exists(&cntryl_midge_table::sst::fs::sst_key(&file.name))
            .expect("check the persisted pressure input"));
    }
}

fn publish_one_pressure_compaction(
    event_loop: &mut EventLoop,
    worker: &crossbeam::channel::Receiver<RuntimeMsg>,
) {
    let wait = std::time::Duration::from_secs(10);
    let deadline = Instant::now() + wait;
    let completion = worker
        .recv_timeout(wait)
        .expect("critical L0 debt must complete without a periodic delay");
    assert!(matches!(
        completion,
        RuntimeMsg::CompactionComplete {
            succeeded: true,
            ..
        }
    ));
    // The wakeup precedes the owned ticket. Settle this one job without a
    // fairness turn that could consume its successor before intermediate checks.
    while !event_loop.actors.compaction_actor.has_ready_compute() {
        assert!(
            Instant::now() < deadline,
            "pressure compute ticket must settle"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    event_loop.handle_runtime_msg(completion, worker);
}

#[test]
fn should_preserve_compaction_gates_when_recovering_live_l0_pressure() {
    // Arrange
    for gate in ["ddl", "publication", "unsettled"] {
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        event_loop.state.set_compaction_enabled(false);
        event_loop.state.limits.l0_compaction_trigger = 2;
        event_loop.state.limits.max_immutable_memtables = 0;
        event_loop
            .actors
            .compaction_actor
            .set_l0_file_count_threshold(2);
        event_loop
            .state
            .manifest
            .test_mut()
            .files
            .extend((1..=3).map(|sequence| {
                test_manifest_l0_file_meta(&format!("gated-{sequence}.sst"), sequence)
            }));
        match gate {
            "ddl" => event_loop.authority.fencing.ddl_authority_ambiguous = true,
            "publication" => {
                event_loop.publication.publication_gate.try_acquire(
                    crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune,
                );
            }
            _ => event_loop.authority.compaction_fence.degrade(),
        }
        // Act
        let result =
            event_loop.schedule_one_background_compaction_if_needed("pressure gate regression");
        // Assert
        let guarded = match (&result, gate) {
            (Err(crate::MidgeError::Fenced(message)), "ddl") => {
                message.contains("DDL authority is ambiguous")
            }
            (Ok(false), "publication") => event_loop.publication.publication_gate.is_active(),
            (Err(crate::MidgeError::Fenced(message)), "unsettled") => {
                message.contains("compaction publication is unsettled")
            }
            _ => false,
        };
        assert!(guarded, "pressure recovery bypassed {gate}: {result:?}");
        assert_eq!(
            event_loop.state.active_compactions.load(Ordering::SeqCst),
            0
        );
        assert_eq!(event_loop.state.manifest.files.len(), 3);
    }
}

#[test]
fn should_not_schedule_auto_compaction_when_compaction_disabled(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(false);
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .extend((1..=3).map(|seq| test_manifest_l0_file_meta(&format!("pre-{seq}.sst"), seq)));

    let flushed = write_runtime_l0_sst_for_test(&event_loop, "disabled-threshold-crossing.sst", 4);
    event_loop.publish_flushed_sst(0, "disabled-threshold-crossing.sst", 4, Some(flushed), None)?;

    // Act
    // Assert
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "post-flush compaction scheduling should respect enable_compaction=false"
    );
    assert!(
        event_loop.state.compaction.compacting_ssts.is_empty(),
        "disabled compaction should not lock SSTs after flush publication"
    );

    Ok(())
}

#[test]
fn should_apply_l0_compaction_trigger_from_runtime_config() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let request_id = 99;
    let response_rx = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    event_loop.handle_runtime_msg(
        RuntimeMsg::SetRuntimeConfig {
            request_id,
            memtable_size_limit: None,
            memtable_flush_threshold: None,
            enable_compaction: None,
            l0_compaction_trigger: Some(2),
            wal_durability_policy: None,
            wal_batch_config: None,
        },
        &msg_rx,
    );

    // Act
    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("runtime config response"),
        RuntimeResponse::Ok { .. }
    ));
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        2,
        "runtime config should update the compaction actor L0 file-count trigger"
    );
    assert_eq!(
        event_loop.state.limits.l0_compaction_trigger, 2,
        "runtime config should update the admission ceiling from the same trigger"
    );
}

#[test]
fn should_reject_runtime_config_atomically_given_invalid_memtable_candidate() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let request_id = 100;
    let response_rx = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");
    let (_tx, msg_rx) = crossbeam::channel::unbounded();
    let original_size = event_loop.state.limits.memtable_size_limit;
    let original_threshold = event_loop.state.limits.memtable_flush_threshold;
    let original_compaction = event_loop.state.compaction_enabled();
    let original_trigger = event_loop.actors.compaction_actor.l0_file_count_threshold();
    let original_wal_policy = event_loop.actors.wal_actor.durability_policy();
    let original_batch_config = event_loop.actors.wal_actor.batch_config();

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::SetRuntimeConfig {
            request_id,
            memtable_size_limit: Some(1024),
            memtable_flush_threshold: Some(0),
            enable_compaction: Some(!original_compaction),
            l0_compaction_trigger: Some(original_trigger.saturating_add(1)),
            wal_durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
            wal_batch_config: Some(cntryl_midge_durability::wal::policy::BatchConfig {
                max_delay_ms: 1,
                max_bytes: 1,
            }),
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("runtime config response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::InvalidArgument(_),
            ..
        }
    ));
    assert_eq!(event_loop.state.limits.memtable_size_limit, original_size);
    assert_eq!(
        event_loop.state.limits.memtable_flush_threshold,
        original_threshold
    );
    assert_eq!(event_loop.state.compaction_enabled(), original_compaction);
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        original_trigger
    );
    assert_eq!(
        event_loop.actors.wal_actor.durability_policy(),
        original_wal_policy
    );
    assert_eq!(
        event_loop.actors.wal_actor.batch_config().max_delay_ms,
        original_batch_config.max_delay_ms
    );
    assert_eq!(
        event_loop.actors.wal_actor.batch_config().max_bytes,
        original_batch_config.max_bytes
    );
}

#[test]
fn should_reject_runtime_config_atomically_given_cross_mode_wal_policy() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let request_id = 101;
    let response_rx = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");
    let (_tx, msg_rx) = crossbeam::channel::unbounded();
    let original_size = event_loop.state.limits.memtable_size_limit;
    let original_threshold = event_loop.state.limits.memtable_flush_threshold;
    let original_compaction = event_loop.state.compaction_enabled();
    let original_state_trigger = event_loop.state.limits.l0_compaction_trigger;
    let original_actor_trigger = event_loop.actors.compaction_actor.l0_file_count_threshold();
    let original_wal_policy = event_loop.actors.wal_actor.durability_policy();
    let original_batch_config = event_loop.actors.wal_actor.batch_config();
    let candidate_size = original_size.saturating_add(1024);
    let candidate_threshold = original_threshold.saturating_add(1).min(candidate_size);

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::SetRuntimeConfig {
            request_id,
            memtable_size_limit: Some(candidate_size),
            memtable_flush_threshold: Some(candidate_threshold),
            enable_compaction: Some(!original_compaction),
            l0_compaction_trigger: Some(original_actor_trigger.saturating_add(1)),
            wal_durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync),
            wal_batch_config: Some(cntryl_midge_durability::wal::policy::BatchConfig {
                max_delay_ms: original_batch_config.max_delay_ms.saturating_add(1),
                max_bytes: original_batch_config.max_bytes.saturating_add(1),
            }),
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("runtime config response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::InvalidArgument(_),
            ..
        }
    ));
    assert_eq!(event_loop.state.limits.memtable_size_limit, original_size);
    assert_eq!(
        event_loop.state.limits.memtable_flush_threshold,
        original_threshold
    );
    assert_eq!(event_loop.state.compaction_enabled(), original_compaction);
    assert_eq!(
        event_loop.state.limits.l0_compaction_trigger,
        original_state_trigger
    );
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        original_actor_trigger
    );
    assert_eq!(
        event_loop.actors.wal_actor.durability_policy(),
        original_wal_policy
    );
    assert_eq!(
        event_loop.actors.wal_actor.batch_config().max_delay_ms,
        original_batch_config.max_delay_ms
    );
    assert_eq!(
        event_loop.actors.wal_actor.batch_config().max_bytes,
        original_batch_config.max_bytes
    );
}

#[test]
fn should_mark_persistence_anomaly_when_compaction_metadata_range_is_missing() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop.state.set_compaction_enabled(true);
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: cntryl_midge_core::cloud_layout::file_name(0, 0, 1),
            level: 0,
            cf_id: 0,
            smallest_key: None,
            largest_key: None,
            ..Default::default()
        });

    // Act
    let error = event_loop
        .schedule_one_background_compaction_if_needed("metadata regression")
        .expect_err("unknown overlap range must stop compaction planning");

    // Assert
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::Corruption(_)
    ));
    assert!(event_loop.state.persistence_anomaly_detected());
}

#[test]
fn should_defer_layout_completion_until_verification_barrier_releases() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create memory event loop");
    let barrier_request_id = 100;
    let barrier_rx = event_loop
        .routing
        .router
        .register(barrier_request_id, "TestRequest");
    event_loop.begin_storage_verification(barrier_request_id);
    assert!(matches!(
        barrier_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("barrier response"),
        RuntimeResponse::StorageVerificationBarrier { token: 100, .. }
    ));

    let mutation_request_id = 101;
    let mutation_rx = event_loop
        .routing
        .router
        .register(mutation_request_id, "TestRequest");
    let completion = RuntimeMsg::CompactionComplete {
        request_id: 102,
        input_ssts: vec!["input.sst".to_string()],
        output_ssts: vec!["output.sst".to_string()],
        cf_id: 0,
        target_level: 1,
        succeeded: true,
    };

    // Act
    let blocked_mutation =
        event_loop.gate_message_for_storage_verification(RuntimeMsg::ManifestPersist {
            request_id: mutation_request_id,
            origin: cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        });
    let deferred_completion = event_loop.gate_message_for_storage_verification(completion);
    let deferred_gc = event_loop.gate_message_for_storage_verification(RuntimeMsg::RetryGc);
    let duplicate_gc = event_loop.gate_message_for_storage_verification(RuntimeMsg::RetryGc);

    let release_request_id = 103;
    let release_rx = event_loop
        .routing
        .router
        .register(release_request_id, "TestRequest");
    event_loop.end_storage_verification(release_request_id, barrier_request_id);

    // Assert
    assert!(blocked_mutation.is_none());
    assert!(matches!(
        mutation_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("blocked mutation response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Busy(_),
            ..
        }
    ));
    assert!(deferred_completion.is_none());
    assert!(deferred_gc.is_none());
    assert!(duplicate_gc.is_none());
    assert!(matches!(
        release_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("barrier release response"),
        RuntimeResponse::Ok { .. }
    ));
    assert!(matches!(
        event_loop.routing.pending_msg,
        Some(RuntimeMsg::CompactionComplete {
            request_id: 102,
            ..
        })
    ));
    assert!(matches!(
        event_loop
            .publication
            .verification_barrier
            .deferred_messages
            .front(),
        Some(RuntimeMsg::RetryGc)
    ));
    assert_eq!(
        event_loop
            .publication
            .verification_barrier
            .deferred_messages
            .len(),
        1,
        "duplicate maintenance retries must be coalesced while verification is active"
    );
}

#[test]
fn should_capture_runtime_health_at_verification_barrier_acquisition() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create memory event loop");
    event_loop.state.mark_persistence_anomaly();
    let request_id = 104;
    let response = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");

    // Act
    event_loop.begin_storage_verification(request_id);

    // Assert
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::StorageVerificationBarrier {
            health: cntryl_midge_core::types::EngineHealth::Degraded,
            ..
        })
    ));
}

/// Both requests that freeze the storage layout.
const BEGIN_LAYOUT_BARRIER: [fn(&mut EventLoop, u64) -> HandleOutcome; 2] = [
    EventLoop::begin_storage_verification,
    EventLoop::begin_backup_capture,
];

#[test]
fn should_not_hold_a_barrier_when_its_caller_stopped_waiting_first() {
    for begin in BEGIN_LAYOUT_BARRIER {
        // Arrange: the caller timed out, and its end request came first.
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let router = Arc::clone(&event_loop.routing.router);
        let _late = router.register(104, "TestRequest");
        assert!(router.abandon(104, Duration::from_millis(1)));
        let end = router.register(105, "TestRequest");
        event_loop.end_storage_verification(105, 104);

        // Act
        begin(&mut event_loop, 104);

        // Assert: the next caller gets the barrier.
        assert!(matches!(
            end.try_recv(),
            Ok(RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::InvalidArgument(_),
                ..
            })
        ));
        assert_eq!(event_loop.publication.verification_barrier.token, None);
        let next = router.register(106, "TestRequest");
        begin(&mut event_loop, 106);
        assert!(matches!(
            next.try_recv(),
            Ok(RuntimeResponse::StorageVerificationBarrier { token: 106, .. })
        ));
        assert_eq!(event_loop.publication.verification_barrier.token, Some(106));
    }
}

#[test]
fn should_not_hold_a_barrier_when_nobody_receives_the_answer() {
    for begin in BEGIN_LAYOUT_BARRIER {
        // Arrange: the caller is still registered, but its receiver is gone.
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        drop(event_loop.routing.router.register(104, "TestRequest"));

        // Act
        begin(&mut event_loop, 104);

        // Assert
        assert_eq!(event_loop.publication.verification_barrier.token, None);
    }
}

#[test]
fn should_reject_storage_verification_while_flush_publication_is_active() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    assert!(event_loop
        .publication
        .publication_gate
        .try_acquire(crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune));
    event_loop
        .pipeline
        .background_compaction_schedule
        .defer_for(Duration::from_secs(60));
    let request_id = 104;
    let response_rx = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");

    // Act
    event_loop.begin_storage_verification(request_id);

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("verification response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Busy(_),
            ..
        }
    ));
    assert!(event_loop.publication.verification_barrier.token.is_none());
}

#[test]
fn should_block_for_messages_when_manifest_retry_is_due_during_verification() {
    // Arrange: maintenance has reached its retry time while online storage
    // verification deliberately freezes publication progress.
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop
        .actors
        .gc_actor
        .queue_manifest_reclamation(["retained-during-verification.sst".to_string()]);
    event_loop
        .actors
        .gc_actor
        .defer_manifest_reclamation_retry();
    std::thread::sleep(Duration::from_millis(15));
    assert!(event_loop.actors.gc_actor.manifest_reclamation_retry_due());
    assert!(event_loop.publication.verification_barrier.activate(105));

    // Act
    let idle_timeout = event_loop.idle_progress_timeout();

    // Assert: the run loop uses blocking receive for `None`. Returning a due
    // zero-duration maintenance timeout here would spin until verification
    // released the barrier.
    assert_eq!(idle_timeout, None);
}

#[test]
fn should_not_spin_auto_flush_drain_in_memory_mode() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create memory event loop");
    event_loop.state.limits.memtable_flush_threshold = 1024;
    event_loop.state.limits.memtable_size_limit = 1024 * 1024;

    {
        let cf = event_loop.state.get_cf(0).expect("default cf");
        cf.memtable
            .put_with_seq(b"memory-key".to_vec(), vec![0xA5; 2048], 1, None)
            .expect("seed memory memtable");
    }
    let expected_size = event_loop
        .state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .size_bytes();
    event_loop.state.total_memtable_bytes = expected_size;

    let flushed = event_loop.drain_auto_flush_memtables();

    // Act
    // Assert
    assert_eq!(flushed, 0, "memory mode should not loop on no-op flushes");
    assert_eq!(event_loop.state.manifest.files.len(), 0);
    assert_eq!(
        event_loop
            .state
            .get_cf(0)
            .expect("default cf")
            .memtable
            .size_bytes(),
        expected_size,
        "memory mode should retain the active memtable contents"
    );
}

#[test]
fn should_drain_all_current_flush_candidates_in_single_auto_flush_pass() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop.state.limits.memtable_flush_threshold = 1024;
    event_loop.state.limits.memtable_size_limit = 1024 * 1024;

    let second_cf_id = event_loop
        .state
        .create_cf("second".to_string())
        .expect("create second cf");
    event_loop.state.sequence = 2;

    {
        let cf = event_loop.state.get_cf(0).expect("default cf");
        cf.memtable
            .put_with_seq(b"default-key".to_vec(), vec![0xA5; 2048], 1, None)
            .expect("seed default cf");
    }
    {
        let cf = event_loop.state.get_cf(second_cf_id).expect("second cf");
        cf.memtable
            .put_with_seq(b"second-key".to_vec(), vec![0x5A; 2048], 2, None)
            .expect("seed second cf");
    }
    event_loop.state.total_memtable_bytes = event_loop
        .state
        .column_families
        .values()
        .map(|cf| cf.memtable.size_bytes())
        .sum();

    let flushed = event_loop.drain_auto_flush_memtables();

    // Act
    // Assert
    assert_eq!(
        flushed, 2,
        "one successful auto-flush trigger should drain every currently eligible CF"
    );
    assert_eq!(
        event_loop.state.manifest.files.len(),
        2,
        "both flushable CFs should publish SSTs without waiting for another event"
    );
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == 0));
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == second_cf_id));
}

#[test]
fn should_publish_all_flushable_cfs_given_local_write_burst_without_further_writes() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop.state.limits.memtable_flush_threshold = 2048;
    event_loop.state.limits.memtable_size_limit = 1024 * 1024;
    let second_cf_id = event_loop
        .state
        .create_cf("burst-second".to_string())
        .expect("create second cf");

    let (msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let payload = bytes::Bytes::from(vec![0xA5; 1536]);
    let burst_write = |request_id: u64, cf_id, key: &'static [u8]| RuntimeMsg::ApplyTransaction {
        charge: None,
        request_id,
        ops: vec![crate::runtime::TransactionOp::Put {
            cf_id,
            key: bytes::Bytes::from_static(key),
            value: payload.clone(),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
        start_sequence: None,
        conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        response_tx: None,
        caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
    };
    let burst = vec![
        burst_write(1, 0, b"default-1"),
        burst_write(2, second_cf_id, b"second-1"),
        burst_write(3, 0, b"default-2"),
        burst_write(4, second_cf_id, b"second-2"),
    ];

    let mut burst_iter = burst.into_iter();
    let first = burst_iter.next().expect("first burst write");
    for msg in burst_iter {
        msg_tx.send(msg).expect("enqueue burst write");
    }

    let outcome = event_loop.process_wake_msg(first, &msg_rx, 16);
    drop(msg_tx);

    // Act
    // Assert
    assert_eq!(outcome, HandleOutcome::Continue);
    assert_eq!(
            event_loop.state.manifest.files.len(),
            2,
            "local write burst should publish SSTs for every CF that became flushable without requiring another write"
        );
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == 0));
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.cf_id == second_cf_id));
}

#[test]
fn should_assign_compaction_output_sequence_when_plan_has_zero() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create event loop");
    event_loop.state.sequence = 41;
    let plan = crate::compaction::CompactionPlan::new(3, 0, 1);

    let assigned = event_loop
        .assign_compaction_output_sequence(plan)
        .expect("assign output sequence");

    // Act
    // Assert
    assert_eq!(assigned.output_seq, 1);
    assert_eq!(
        event_loop.state.sequence, 41,
        "SST name allocation must not consume a transaction sequence"
    );
}

#[test]
fn should_preserve_existing_compaction_output_sequence() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create event loop");
    event_loop.state.sequence = 41;
    let plan = crate::compaction::CompactionPlan::new(3, 0, 1).with_output_seq(99);

    let assigned = event_loop
        .assign_compaction_output_sequence(plan)
        .expect("preserve output sequence");

    // Act
    // Assert
    assert_eq!(assigned.output_seq, 99);
    assert_eq!(
        event_loop.state.sequence, 41,
        "preassigned compaction output sequences must not consume another sequence"
    );
}

#[test]
fn should_advance_compaction_output_sequence_past_recovered_manifest_name() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("create event loop");
    event_loop.state.sequence = 408;
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 409, 0),
            level: 1,
            cf_id: 0,
            ..Default::default()
        });
    event_loop.state.restore_sequence_floor_from_manifest();
    assert_eq!(
        event_loop.state.manifest.flush_frontiers().get(0).unwrap(),
        cntryl_midge_durability::metadata::FamilyFrontier::Live {
            through_sequence: 0
        },
    );
    let plan = crate::compaction::CompactionPlan::new(0, 0, 1);

    // Act
    let assigned = event_loop
        .assign_compaction_output_sequence(plan)
        .expect("assign collision-free output sequence");

    // Assert
    assert_eq!(assigned.output_seq, 410);
    assert_eq!(event_loop.state.sequence, 408);
}

mod compaction_scheduling {
    use super::*;

    fn manifest_file_from_runtime(
        file: cntryl_midge_durability::metadata::intent::FileMeta,
    ) -> cntryl_midge_durability::metadata::FileMeta {
        cntryl_midge_durability::metadata::FileMeta {
            name: file.name,
            level: file.level,
            size_bytes: file.size_bytes,
            content_crc32c: file.content_crc32c,
            cf_id: file.cf_id,
            smallest_key: file.smallest_key,
            largest_key: file.largest_key,
            smallest_seq: file.smallest_seq,
            largest_seq: file.largest_seq,
            ..Default::default()
        }
    }

    #[test]
    fn should_assign_launch_metadata_at_launch_boundary() {
        // Arrange
        let mut event_loop = create_test_event_loop().expect("create event loop");
        event_loop.state.sequence = 41;
        // Act
        // Assert
        assert!(event_loop.state.register_snapshot(100, 37, Vec::new()));
        let plan = crate::compaction::CompactionPlan::new(3, 0, 1).with_snapshot_horizon(Some(99));

        let prepared = event_loop
            .prepare_compaction_plan_for_launch(plan)
            .expect("prepare compaction plan");

        assert_eq!(prepared.output_seq, 1);
        assert_eq!(prepared.snapshot_horizon, Some(37));
        assert_eq!(
            event_loop.state.sequence, 41,
            "compaction launch uses the independently reserved SST name cursor"
        );
    }

    #[test]
    fn should_preserve_preassigned_identity_at_launch_boundary() {
        // Arrange
        let mut event_loop = create_test_event_loop().expect("create event loop");
        event_loop.state.sequence = 41;
        let plan = crate::compaction::CompactionPlan::new(3, 0, 1).with_output_seq(99);

        let prepared = event_loop
            .prepare_compaction_plan_for_launch(plan)
            .expect("prepare compaction plan");

        // Act
        // Assert
        assert_eq!(prepared.output_seq, 99);
        assert_eq!(
            event_loop.state.sequence, 41,
            "compaction launch must not consume a sequence for preassigned plans"
        );
    }

    #[test]
    fn should_assign_output_sequence_when_background_compaction_runs() {
        // Arrange
        let mut event_loop = create_test_local_event_loop().expect("create local event loop");
        let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
        event_loop.pipeline.worker_msg_tx = Some(worker_tx);
        event_loop.state.set_compaction_enabled(true);
        event_loop.state.sequence = 100;
        for seq in 1..=4 {
            let name = cntryl_midge_core::cloud_layout::file_name(0, 0, seq);
            let file = write_runtime_l0_sst_for_test(&event_loop, &name, seq);
            event_loop
                .state
                .manifest
                .test_mut()
                .files
                .push(manifest_file_from_runtime(file));
        }

        event_loop
            .schedule_one_background_compaction_if_needed("sequence test")
            .expect("schedule background compaction");

        let msg = worker_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("background compaction should complete");
        match msg {
            RuntimeMsg::CompactionComplete { output_ssts, .. } => {
                // Act
                // Assert
                assert!(
                    !output_ssts.is_empty(),
                    "background compaction should produce an output SST"
                );
                assert!(
                    output_ssts
                        .iter()
                        .all(|name| !name.ends_with("00000000000000000000.sst")),
                    "background compaction must not use sequence zero: {output_ssts:?}"
                );
            }
            other => panic!("unexpected worker message: {other:?}"),
        }
    }
}

// =========== Trace Flag Tests ===========

#[test]
fn should_respect_trace_enabled_flag() {
    // Arrange
    let state1 = create_test_state();
    let state2 = create_test_state();
    let router1 = Arc::new(ResponseRouter::new());
    let router2 = Arc::new(ResponseRouter::new());

    // Act
    let event_loop1 = EventLoop::new(
        state1,
        false,
        router1,
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
    .expect("Should create");
    let event_loop2 = EventLoop::new(
        state2,
        true,
        router2,
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
    .expect("Should create");

    // Assert
    assert!(!event_loop1.diagnostics.trace_enabled);
    assert!(event_loop2.diagnostics.trace_enabled);
}

// =========== Actor Initialization Tests ===========

#[test]
fn should_initialize_actors_with_expected_starting_state() {
    // Arrange

    // Act
    let event_loop = create_test_event_loop().expect("Should create event loop");

    // Assert - each actor's real, publicly observable starting state (not a
    // re-read of a field the test just set itself). ManifestActor has no such
    // accessor and is only implicitly covered here via successful construction.
    assert!(
        !event_loop.actors.flush_actor.is_inflight(),
        "FlushActor must start with no in-flight flush"
    );
    assert_eq!(
        event_loop.actors.wal_actor.pending_sync_count(),
        0,
        "WalActor must start with no pending syncs"
    );
    assert_eq!(
        event_loop.actors.wal_actor.sync_calls(),
        0,
        "WalActor must start with no recorded sync calls"
    );
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        4,
        "CompactionActor must start with the default L0 file-count threshold"
    );
    assert!(
        event_loop.actors.gc_actor.last_gc_run().is_none(),
        "GcActor must start with no recorded GC run"
    );
    assert!(
        event_loop.actors.cloud_coordinator.hybrid_storage.is_none(),
        "hybrid storage is optional and unset by default"
    );
}

#[test]
fn should_maintain_router_reference() {
    // Arrange
    let state = create_test_state();
    let router = Arc::new(ResponseRouter::new());

    // Act
    let event_loop = EventLoop::new(
        state,
        false,
        Arc::clone(&router),
        crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
    .expect("Should create");

    // Assert - the event loop must retain the exact same router instance the
    // caller passed in, not a copy, so responses actually reach callers
    assert!(Arc::ptr_eq(&event_loop.routing.router, &router));
}

#[test]
fn should_sleep_until_cloud_seal_deadline_without_spinning_given_subthreshold_wal(
) -> cntryl_midge_core::common::MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(verify_subthreshold_cloud_seal_wait)
}

fn verify_subthreshold_cloud_seal_wait() -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let max_flush_delay = Duration::from_millis(250);
    let policy = crate::runtime::CloudRuntimePolicy {
        wal_seal: crate::runtime::CloudWalSealPolicy {
            min_segment_bytes: usize::MAX,
            max_pending_writes: usize::MAX,
            max_flush_delay,
        },
        ..crate::runtime::CloudRuntimePolicy::default()
    };
    event_loop.pipeline.durability =
        crate::runtime::durability::DurabilityCoordinator::new(0, true, policy);
    let (_, deferred) = event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 901,
            cf_id: 0,
            key: bytes::Bytes::from_static(b"deadline-key"),
            value: Some(bytes::Bytes::from_static(b"deadline-value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;

    // Act
    let actionable = event_loop.has_actionable_work();
    let idle_timeout = event_loop.idle_progress_timeout();

    // Assert
    assert!(deferred);
    assert!(!actionable, "sub-threshold CloudAsync WAL must not spin");
    assert!(
        idle_timeout.is_some_and(|timeout| timeout <= max_flush_delay),
        "idle wait must be bounded by the CloudAsync seal deadline"
    );
    Ok(())
}

fn cloud_recovery_wal_bytes(sequence: u64) -> Vec<u8> {
    let record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from(format!("key-{sequence}")),
        Some(bytes::Bytes::from_static(b"value")),
        sequence,
    );
    let payload = cntryl_midge_durability::wal::encoding::encode(&record)
        .expect("encode recovery WAL record");
    let mut framed = Vec::new();
    cntryl_midge_durability::wal::frame::append_frame(&mut framed, &payload)
        .expect("frame recovery WAL record");
    framed
}

fn sealed_cloud_recovery_segment_for_test(
    segment_id: u64,
    writer_epoch: u64,
    prev: cntryl_midge_durability::wal::format::ChainLink,
    sequences: &[u64],
) -> (
    Vec<u8>,
    cntryl_midge_durability::wal::format::ChainLink,
    cntryl_midge_durability::wal::cloud_catalog::CatalogEntry,
) {
    let mut builder = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        segment_id,
        writer_epoch,
        prev,
    );
    for sequence in sequences {
        builder = builder.record(&cntryl_midge_durability::wal::WalRecord::new(
            cntryl_midge_durability::wal::WalOpKind::Put,
            bytes::Bytes::from(format!("key-{sequence}")),
            Some(bytes::Bytes::from_static(b"value")),
            *sequence,
        ));
    }
    let (bytes, link) = builder.seal();
    let entry =
        cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::from_sealed_bytes(&bytes)
            .expect("test WAL segment is sealed and catalogable");
    (bytes, link, entry)
}

fn write_recovered_cloud_segment_for_test(
    cloud_root: &std::path::Path,
    entry: &cntryl_midge_durability::wal::cloud_catalog::CatalogEntry,
    bytes: &[u8],
) {
    let object = cloud_root.join(entry.object_key());
    std::fs::create_dir_all(object.parent().expect("WAL object parent"))
        .expect("create remote WAL directory");
    std::fs::write(object, bytes).expect("write remote WAL object");
}

#[test]
fn should_incrementally_drain_recovered_wal_given_bounded_upload_queue_at_open(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: this fixture has no intentional global failpoint configuration.
    // Act: retain its fault-free read scope through setup, deadline and cleanup.
    // Assert: the helper keeps the exact queue/backlog/durable-frontier checks.
    cntryl_midge_core::failpoints::with_read_gate(verify_bounded_recovered_wal_upload_queue)
}

fn verify_bounded_recovered_wal_upload_queue() -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let db_path = unique_test_db_path("midge_recovered_wal_backlog");
    let mut state = RuntimeState::new(db_path.clone(), false);
    let wal_dir = db_path.join("wal");
    std::fs::create_dir_all(&wal_dir).expect("create recovered WAL directory");
    let first_bytes = cloud_recovery_wal_bytes(1);
    let second_bytes = cloud_recovery_wal_bytes(2);
    let active_bytes = cloud_recovery_wal_bytes(3);
    std::fs::write(
        wal_dir.join(cntryl_midge_durability::wal::segment_file_name(1)),
        &first_bytes,
    )
    .expect("write first recovered WAL");
    std::fs::write(
        wal_dir.join(cntryl_midge_durability::wal::segment_file_name(2)),
        &second_bytes,
    )
    .expect("write second recovered WAL");
    std::fs::write(
        wal_dir.join(cntryl_midge_durability::wal::segment_file_name(3)),
        &active_bytes,
    )
    .expect("write recovered active WAL");
    record_wal_history(&mut state, &db_path, &[1, 2], 3);

    state.sequence = 3;
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud-store"))
            .expect("create cloud storage"),
    );
    // Each sealed segment adds its header and footer to the record.
    let max_segment_bytes = first_bytes
        .len()
        .max(second_bytes.len())
        .max(active_bytes.len()) as u64
        + 256;
    let storage = Arc::new(
        cntryl_midge_storage::HybridStorage::with_test_upload_limits(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            1,
            max_segment_bytes,
        ),
    );
    CloudPersistence::new(Arc::clone(&storage)).fence_cloud_wal_catalog(1)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(Arc::clone(&storage)),
        // The recovered open segment 3 is sealed when the event loop opens
        // and owed to the cloud with segments 1 and 2.
        recovered_local_wal_segments: std::collections::BTreeMap::from([(1, 1), (2, 2)]),
        writer_epoch: 1,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let router = Arc::new(ResponseRouter::new());
    let mut event_loop = EventLoop::new(
        state,
        false,
        router,
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    let backlog_after_open = event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .len();
    let queued_after_open = storage.pending_upload_count();
    // Only ends a test that hangs. A slow machine does not reach it.
    let deadline = Instant::now() + Duration::from_mins(2);
    while Instant::now() < deadline
        && (!event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .is_empty()
            || storage.pending_upload_count() > 0)
    {
        event_loop.tick_hybrid_storage();
        event_loop.drain_cloud_wal_upload_backlog();
        std::thread::sleep(Duration::from_millis(5));
    }

    // Assert
    assert_eq!(
        queued_after_open, 1,
        "startup should fill only one queue slot"
    );
    assert_eq!(
        backlog_after_open, 2,
        "remaining sealed and active WAL obligations must stay recoverable"
    );
    assert!(event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .is_empty());
    assert_eq!(storage.pending_upload_count(), 0);
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 3);
    Ok(())
}

#[test]
fn should_remove_validated_local_copy_when_remote_recovery_segment_is_initially_durable(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let db_path = unique_test_db_path("midge_remote_wal_local_cleanup");
    let mut state = RuntimeState::new(db_path.clone(), false);
    let (remote_bytes, _, remote_entry) = sealed_cloud_recovery_segment_for_test(
        1,
        1,
        cntryl_midge_durability::wal::format::ChainLink::GENESIS,
        &[1],
    );
    let wal_dir = db_path.join("wal");
    std::fs::create_dir_all(&wal_dir).expect("create WAL directory");
    let local_path = wal_dir.join(cntryl_midge_durability::wal::segment_file_name(1));
    std::fs::write(&local_path, &remote_bytes).expect("write validated local copy");
    record_wal_history(&mut state, &db_path, &[1], 2);
    state.sequence = 1;
    let cloud_root = db_path.join("cloud-store");
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(&cloud_root)
            .expect("create cloud storage"),
    );
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    let cloud_persistence = CloudPersistence::new(Arc::clone(&hybrid_storage));
    cloud_persistence.fence_cloud_wal_catalog(1)?;
    write_recovered_cloud_segment_for_test(&cloud_root, &remote_entry, &remote_bytes);
    cloud_persistence
        .publish_wal_segments(
            std::slice::from_ref(&remote_entry),
            1,
            &cntryl_midge_core::common::OperationDeadline::unbounded(),
        )
        .map_err(cntryl_midge_core::common::MidgeError::from)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(hybrid_storage),
        recovered_cloud_wal_entries: [(1, remote_entry)].into_iter().collect(),
        recovered_cloud_wal_segments: std::collections::BTreeMap::from([(1, 1)]),
        recovered_cloud_wal_segment_epochs: [(1, 1)].into_iter().collect(),
        writer_epoch: 1,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let event_loop = EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert!(!local_path.exists());
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 1);
    Ok(())
}

fn create_event_loop_test_column_family(event_loop: &mut EventLoop, name: &str) -> u32 {
    event_loop
        .actors
        .manifest_actor
        .create_column_family(&mut event_loop.state, name)
        .expect("create test column family")
}

fn add_event_loop_test_sst_metadata(
    event_loop: &mut EventLoop,
    name: String,
    level: u32,
    cf_id: u32,
    bytes: &[u8],
    key_bounds: (&[u8], &[u8]),
    sequence: u64,
) {
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name,
            level,
            size_bytes: u64::try_from(bytes.len()).expect("test SST length"),
            content_crc32c: Some(crc32c::crc32c(bytes)),
            cf_id,
            smallest_key: Some(key_bounds.0.to_vec()),
            largest_key: Some(key_bounds.1.to_vec()),
            smallest_seq: Some(sequence),
            largest_seq: Some(sequence),
            ..Default::default()
        });
}

fn prepare_event_loop_test_compaction(
    event_loop: &mut EventLoop,
    input_ssts: &[String],
) -> cntryl_midge_core::common::MidgeResult<()> {
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, input_ssts)
}

fn register_event_loop_test_response(
    event_loop: &EventLoop,
    request_id: u64,
    operation: &'static str,
) -> crossbeam::channel::Receiver<RuntimeResponse> {
    event_loop.routing.router.register(request_id, operation)
}

fn register_event_loop_compaction_waiter(
    event_loop: &mut EventLoop,
    request_id: u64,
) -> crossbeam::channel::Receiver<RuntimeResponse> {
    let response = event_loop.routing.router.register(request_id, "CompactAll");
    let deadline = event_loop
        .routing
        .router
        .request_deadline(request_id, event_loop.routing.runtime_response_timeout)
        .expect("manual compaction caller deadline");
    event_loop
        .state
        .pending_compaction_waits
        .insert(request_id, deadline);
    response
}

fn assert_one_deferred_publication_message(event_loop: &EventLoop) {
    assert_eq!(
        event_loop
            .publication
            .publication_gate
            .deferred_messages_len(),
        1
    );
}

#[test]
fn should_defer_column_family_drop_until_compaction_publication_finishes() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let sst_dir = event_loop.state.host_sst_dir();
    let cf_id = create_event_loop_test_column_family(&mut event_loop, "compacting");
    let input_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
    let output_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 1, 2);
    let input_bytes = valid_sst_bytes_for_event_loop_test(b"key", b"old", 1);
    let output_bytes = valid_sst_bytes_for_event_loop_test(b"key", b"new", 2);
    std::fs::write(sst_dir.join(&input_name), &input_bytes).expect("write compaction input");
    add_event_loop_test_sst_metadata(
        &mut event_loop,
        input_name.clone(),
        0,
        cf_id,
        &input_bytes,
        (b"key", b"key"),
        1,
    );
    prepare_event_loop_test_compaction(&mut event_loop, std::slice::from_ref(&input_name))
        .expect("prepare active compaction fixture");
    let request_id = 8_155;
    let response_rx = register_event_loop_test_response(&event_loop, request_id, "TestRequest");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act: the DDL arrives while the worker still owns its input set.
    let outcome = event_loop.handle_runtime_msg(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id,
            cf_id,
            discard_unflushed: true,
        },
        &msg_rx,
    );

    // Assert: publication must win the authority race before drop snapshots files.
    assert_eq!(outcome, HandleOutcome::Continue);
    assert!(response_rx.try_recv().is_err());
    assert_one_deferred_publication_message(&event_loop);
    assert!(event_loop.state.get_cf(cf_id).is_some());

    // Arrange: simulate the serialized compaction authority switch.
    std::fs::write(sst_dir.join(&output_name), &output_bytes).expect("write compaction output");
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .retain(|file| file.name != input_name);
    add_event_loop_test_sst_metadata(
        &mut event_loop,
        output_name.clone(),
        1,
        cf_id,
        &output_bytes,
        (b"key", b"key"),
        2,
    );
    event_loop.actors.compaction_actor.handle_complete(
        &mut event_loop.state,
        std::slice::from_ref(&input_name),
        std::slice::from_ref(&output_name),
    );

    // Act: once publication is complete, process the deferred drop.
    event_loop.restore_publication_deferred_message();
    let deferred = event_loop
        .routing
        .pending_msg
        .take()
        .expect("restored deferred drop");
    event_loop.handle_runtime_msg(deferred, &msg_rx);

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("drop response"),
        RuntimeResponse::Ok { request_id: 8_155 }
    ));
    assert!(event_loop.state.get_cf(cf_id).is_none());
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .all(|file| file.cf_id != cf_id));
    assert!(!sst_dir.join(output_name).exists());
}

#[test]
fn should_restore_deferred_column_family_drop_before_emergent_compaction_followup() {
    // Arrange, Act, Assert
    verify_deferred_drop_order(false);
}

#[test]
fn should_keep_drop_deferred_when_compaction_notification_precedes_owned_ticket() {
    // Arrange, Act, Assert
    verify_deferred_drop_order(true);
}

#[test]
fn should_finish_compact_all_debt_before_success_when_a_family_drop_waits() {
    // Arrange: two families hold overlapping L0 files; a third one is empty.
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop
        .actors
        .compaction_actor
        .configure_concurrency(1)
        .expect("one compaction worker");
    let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(false);
    let busy =
        ["first", "second"].map(|name| create_event_loop_test_column_family(&mut event_loop, name));
    let victim = create_event_loop_test_column_family(&mut event_loop, "victim");
    for cf_id in busy {
        for sequence in 1..=2 {
            let name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, sequence);
            let bytes = valid_sst_bytes_for_event_loop_test(b"key", b"input", sequence);
            std::fs::write(event_loop.state.host_sst_dir().join(&name), &bytes)
                .expect("write input SST");
            add_event_loop_test_sst_metadata(
                &mut event_loop,
                name,
                0,
                cf_id,
                &bytes,
                (b"key", b"key"),
                sequence,
            );
        }
    }
    let l0_files = |event_loop: &EventLoop| {
        event_loop
            .state
            .manifest
            .files
            .iter()
            .filter(|file| file.level == 0)
            .map(|file| file.name.clone())
            .collect::<Vec<_>>()
    };
    let compact = register_event_loop_test_response(&event_loop, 8_301, "CompactAll");
    let dropped = register_event_loop_test_response(&event_loop, 8_302, "TestRequest");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    event_loop.handle_runtime_msg(RuntimeMsg::CompactAll { request_id: 8_301 }, &msg_rx);
    event_loop.handle_runtime_msg(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: 8_302,
            cf_id: victim,
            discard_unflushed: false,
        },
        &msg_rx,
    );
    assert_one_deferred_publication_message(&event_loop);

    // Act: run the loop's own steps until compact_all is answered.
    let deadline = Instant::now() + Duration::from_secs(10);
    while compact.is_empty() && Instant::now() < deadline {
        if let Ok(message) = worker_rx.try_recv() {
            event_loop.handle_runtime_msg(message, &msg_rx);
        } else {
            event_loop.restore_publication_deferred_message();
            if event_loop.process_pending_message(&msg_rx).is_none() {
                event_loop.run_request_fairness_slot();
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }

    // Assert
    let response = compact.try_recv().expect("compact_all response");
    let remaining = l0_files(&event_loop);
    assert!(
        matches!(response, RuntimeResponse::Ok { .. }),
        "{response:?}"
    );
    assert!(
        remaining.is_empty(),
        "compact_all reported success with L0 files left: {remaining:?}; drop answered: {}",
        !dropped.is_empty()
    );
    let dropped = dropped.try_recv().expect("the drop went first");
    assert!(matches!(dropped, RuntimeResponse::Ok { .. }), "{dropped:?}");
}

#[test]
fn should_let_the_loop_sleep_when_compact_all_waits_for_a_drop_behind_a_flush() {
    use super::compaction::CompactionCoordinator;

    // Arrange: the drop needs a flush that is still being built, and
    // compact_all left its turn to the drop.
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let victim = create_event_loop_test_column_family(&mut event_loop, "victim");
    event_loop.state.sequence = 1;
    let family = event_loop.state.get_cf(victim).expect("family");
    family
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)
        .expect("row");
    let flush_id = event_loop
        .freeze_active_memtable(victim)
        .expect("freeze")
        .expect("frozen memtable");
    let (_, flush) = event_loop
        .state
        .immutable_flush_by_id_mut(flush_id)
        .expect("immutable flush");
    flush.phase = crate::runtime::state::ImmutableFlushPhase::Building;
    let compact = register_event_loop_compaction_waiter(&mut event_loop, 8_311);
    event_loop
        .publication
        .publication_gate
        .defer(RuntimeMsg::ManifestDropColumnFamily {
            request_id: 8_312,
            cf_id: victim,
            discard_unflushed: false,
        });
    event_loop
        .pipeline
        .background_compaction_schedule
        .defer_for(Duration::from_hours(1));

    // Act
    let ready_behind_the_flush =
        CompactionCoordinator::manual_compaction_ready_to_resume(&event_loop);
    let busy_behind_the_flush = event_loop.has_actionable_work();
    event_loop.publication.publication_gate.take_deferred();
    let ready_after_the_drop =
        CompactionCoordinator::manual_compaction_ready_to_resume(&event_loop);

    // Assert: only the flush can wake the loop, and compact_all goes on after
    // the drop.
    assert!(!ready_behind_the_flush);
    assert!(!busy_behind_the_flush, "the loop turns without any work");
    assert!(ready_after_the_drop);
    assert!(compact.is_empty(), "compact_all is still owed its work");
}

/// Retry time that does not pass.
struct StoppedRetryClock(Instant);

impl crate::runtime::retry_schedule::RetryClock for StoppedRetryClock {
    fn now(&self) -> Instant {
        self.0
    }
}

#[test]
fn should_compact_another_family_next_when_a_local_repair_fails() {
    // Arrange: one family needs an overlap repair whose inputs are damaged,
    // and another has a full L0.
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop
        .actors
        .compaction_actor
        .set_l0_file_count_threshold(3);
    event_loop.pipeline.compaction_retries = super::compaction_retry::CompactionRetryState::new(
        Arc::new(StoppedRetryClock(Instant::now())),
        |ceiling| ceiling,
    );
    let damaged = create_event_loop_test_column_family(&mut event_loop, "damaged");
    let healthy = create_event_loop_test_column_family(&mut event_loop, "healthy");
    for (cf_id, level) in [(damaged, 1), (healthy, 0)] {
        for sequence in 1..=3 {
            let name = cntryl_midge_core::cloud_layout::file_name(cf_id, level, sequence);
            let mut bytes = valid_sst_bytes_for_event_loop_test(b"key", b"input", sequence);
            if cf_id == damaged {
                bytes = b"damaged".to_vec();
            }
            std::fs::write(event_loop.state.host_sst_dir().join(&name), &bytes)
                .expect("write input SST");
            add_event_loop_test_sst_metadata(
                &mut event_loop,
                name,
                level,
                cf_id,
                &bytes,
                (b"key", b"key"),
                sequence,
            );
        }
    }
    // Only files with complete bounds can show an overlap to repair.
    for file in &mut event_loop.state.manifest.test_mut().files {
        file.key_bounds_complete = true;
    }
    let turn = |event_loop: &mut EventLoop| {
        event_loop.run_background_compaction_maintenance_if_due();
        if event_loop.actors.compaction_actor.active_count() == 0 {
            return "nothing started";
        }
        let repair = event_loop
            .actors
            .compaction_actor
            .active_same_level_repair();
        // A completion message only wakes the loop, which then polls the job.
        let hang_limit = Instant::now() + Duration::from_mins(2);
        while event_loop.actors.compaction_actor.active_count() > 0 {
            assert!(Instant::now() < hang_limit, "the compaction must end");
            event_loop.reap_compaction_compute_results();
            std::thread::sleep(Duration::from_millis(1));
        }
        if repair {
            "repair"
        } else {
            "merge"
        }
    };
    event_loop
        .pipeline
        .background_compaction_schedule
        .mark_due();

    // Act: two turns, while the retry of the failed repair is not due yet.
    let jobs = [turn(&mut event_loop), turn(&mut event_loop)];

    // Assert
    let level_0 = |cf_id| {
        event_loop
            .state
            .manifest
            .files
            .iter()
            .filter(|file| file.cf_id == cf_id && file.level == 0)
            .count()
    };
    assert_eq!(jobs, ["repair", "merge"]);
    assert_eq!(level_0(healthy), 0);
    assert!(!event_loop.pipeline.compaction_retries.eligible(damaged));
}

fn launch_compaction_with_followup_debt(event_loop: &mut EventLoop, cf_id: u32) {
    let current_input = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
    for (name, key, sequence) in
        std::iter::once((current_input.clone(), b'a', 1_u64)).chain((2_u8..=5).map(|index| {
            (
                cntryl_midge_core::cloud_layout::file_name(cf_id, 0, u64::from(index)),
                b'a'.saturating_add(index),
                u64::from(index),
            )
        }))
    {
        let bytes = valid_sst_bytes_for_event_loop_test(&[key], b"input", sequence);
        std::fs::write(event_loop.state.host_sst_dir().join(&name), &bytes)
            .expect("write input SST");
        add_event_loop_test_sst_metadata(
            event_loop,
            name,
            0,
            cf_id,
            &bytes,
            (&[key], &[key]),
            sequence,
        );
    }
    let mut plan = crate::compaction::CompactionPlan::new(cf_id, 0, 1);
    plan.source_files.push(current_input.clone());
    plan.input_files.push(current_input);
    event_loop
        .launch_compaction(plan)
        .expect("launch compaction");
}

fn verify_deferred_drop_order(early_notification: bool) {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.limits.l0_compaction_trigger = 2;
    event_loop.state.limits.max_immutable_memtables = 0;
    event_loop
        .actors
        .compaction_actor
        .set_l0_file_count_threshold(2);
    let cf_id = create_event_loop_test_column_family(&mut event_loop, "drop-before-followup");
    let (release, hold) = crossbeam::channel::bounded(1);
    if early_notification {
        event_loop.actors.compaction_actor.hold_after_notification = Some(hold);
    }
    launch_compaction_with_followup_debt(&mut event_loop, cf_id);
    let drop_request_id = 8_157;
    let drop_response =
        register_event_loop_test_response(&event_loop, drop_request_id, "TestRequest");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    event_loop.handle_runtime_msg(
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: drop_request_id,
            cf_id,
            discard_unflushed: false,
        },
        &msg_rx,
    );
    assert_one_deferred_publication_message(&event_loop);
    event_loop
        .pipeline
        .background_compaction_schedule
        .defer_for(Duration::from_hours(1));

    // Act
    let deadline = Instant::now() + Duration::from_mins(2);
    let completion = if early_notification {
        worker_rx
            .recv_deadline(deadline)
            .expect("early notification")
    } else {
        receive_owned_compaction_completion(&event_loop, &worker_rx, deadline)
    };
    assert!(matches!(
        completion,
        RuntimeMsg::CompactionComplete {
            succeeded: true,
            ..
        }
    ));
    event_loop.process_one(completion, &msg_rx);
    if early_notification {
        assert!(!event_loop.actors.compaction_actor.has_ready_compute());
        assert_eq!(
            event_loop.state.runtime_metrics_snapshot().compactions_run,
            0
        );
        assert_one_deferred_publication_message(&event_loop);
        assert!(drop_response.is_empty());
        release.send(()).expect("release the owned result");
        wait_for_owned_compaction_ticket(&event_loop, deadline);
    }
    event_loop.run_request_fairness_slot();

    // Assert: four L0 files still qualify, but the waiting drop owns the next
    // serialized publication turn instead of another compaction worker.
    assert_eq!(
        event_loop.state.runtime_metrics_snapshot().compactions_run,
        1
    );
    assert!(event_loop.state.l0_write_slot_unavailable(cf_id));
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        event_loop
            .publication
            .publication_gate
            .deferred_messages_len(),
        0
    );
    let deferred = event_loop
        .routing
        .pending_msg
        .take()
        .expect("drop should be restored before compaction followup");
    event_loop.handle_runtime_msg(deferred, &msg_rx);
    assert!(matches!(
        drop_response
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("drop response"),
        RuntimeResponse::Ok { .. }
    ));
    assert!(event_loop.state.get_cf(cf_id).is_none());
}

#[test]
fn should_reject_late_compaction_output_after_column_family_is_dropped() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let cf_id = event_loop
        .actors
        .manifest_actor
        .create_column_family(&mut event_loop.state, "already-dropped")
        .expect("create column family");
    event_loop
        .actors
        .manifest_actor
        .drop_column_family(&mut event_loop.state, cf_id)
        .expect("drop column family");

    let input_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 0, 1);
    let output_name = cntryl_midge_core::cloud_layout::file_name(cf_id, 1, 2);
    let output_bytes = valid_sst_bytes_for_event_loop_test(b"key", b"value", 2);
    std::fs::write(
        event_loop.state.host_sst_dir().join(&output_name),
        output_bytes,
    )
    .expect("write late compaction output");
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, std::slice::from_ref(&input_name))
        .expect("prepare active compaction fixture");
    let request_id = 8_156;
    let waiter_request_id = 8_161;
    let response_rx = event_loop
        .routing
        .router
        .register(waiter_request_id, "CompactAll");
    event_loop.state.pending_compaction_waits.insert(
        waiter_request_id,
        event_loop
            .routing
            .router
            .request_deadline(
                waiter_request_id,
                event_loop.routing.runtime_response_timeout,
            )
            .expect("manual compaction caller deadline"),
    );
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_name],
            output_ssts: vec![output_name.clone()],
            cf_id,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("late completion response"),
        RuntimeResponse::Error { .. }
    ));
    assert!(!event_loop.state.host_sst_dir().join(&output_name).exists());
    assert!(event_loop
        .state
        .manifest
        .files
        .iter()
        .all(|file| file.name != output_name));
}

#[test]
fn should_reject_out_of_order_compaction_output_set_before_publication(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let input_bytes = valid_sst_bytes_for_event_loop_test(b"input", b"value", 1);
    std::fs::write(
        event_loop.state.host_sst_dir().join(&input_name),
        &input_bytes,
    )?;
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: input_name.clone(),
            level: 0,
            size_bytes: u64::try_from(input_bytes.len()).expect("input length fits u64"),
            content_crc32c: Some(crc32c::crc32c(&input_bytes)),
            cf_id: 0,
            smallest_key: Some(b"input".to_vec()),
            largest_key: Some(b"input".to_vec()),
            smallest_seq: Some(1),
            largest_seq: Some(1),
            ..Default::default()
        });
    let first_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 2, 0);
    let second_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 2, 1);
    let first_bytes = valid_sst_bytes_for_event_loop_test(b"a", b"first", 2);
    let second_bytes = valid_sst_bytes_for_event_loop_test(b"z", b"second", 2);
    std::fs::write(
        event_loop.state.host_sst_dir().join(&first_name),
        first_bytes,
    )?;
    std::fs::write(
        event_loop.state.host_sst_dir().join(&second_name),
        second_bytes,
    )?;
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, std::slice::from_ref(&input_name))?;
    let request_id = 8_159;
    let waiter_request_id = 8_162;
    let response_rx = event_loop
        .routing
        .router
        .register(waiter_request_id, "CompactAll");
    event_loop.state.pending_compaction_waits.insert(
        waiter_request_id,
        event_loop
            .routing
            .router
            .request_deadline(
                waiter_request_id,
                event_loop.routing.runtime_response_timeout,
            )
            .expect("manual compaction caller deadline"),
    );
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_name.clone()],
            output_ssts: vec![second_name.clone(), first_name.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    match response_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("invalid completion response")
    {
        RuntimeResponse::Error { error, .. } => assert!(
            error.to_string().contains("sorted and uniquely named"),
            "unexpected validation error: {error}"
        ),
        other => panic!("expected rejected output set, got {other:?}"),
    }
    assert!(event_loop.state.manifest_has_file(&input_name));
    assert!(!event_loop.state.manifest_has_file(&first_name));
    assert!(!event_loop.state.manifest_has_file(&second_name));
    assert!(event_loop.state.intent_log.is_empty());
    for _ in 0..100 {
        if !event_loop.state.host_sst_dir().join(&first_name).exists()
            && !event_loop.state.host_sst_dir().join(&second_name).exists()
        {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(!event_loop.state.host_sst_dir().join(first_name).exists());
    assert!(!event_loop.state.host_sst_dir().join(second_name).exists());
    Ok(())
}

#[test]
fn should_reject_compaction_when_target_span_changes_before_publication(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    let sst_dir = event_loop.state.host_sst_dir();
    let source_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    let selected_target = cntryl_midge_core::cloud_layout::file_name(0, 1, 2);
    let concurrent_target = cntryl_midge_core::cloud_layout::file_name(0, 1, 3);
    for (name, level, key, smallest, largest, sequence) in [
        (&source_name, 0, b'm', b'a', b'z', 1_u64),
        (&selected_target, 1, b'b', b'a', b'm', 2_u64),
        (&concurrent_target, 1, b'y', b'n', b'z', 3_u64),
    ] {
        let bytes = valid_sst_bytes_for_event_loop_test(&[key], b"value", sequence);
        std::fs::write(sst_dir.join(name), &bytes)?;
        add_event_loop_test_sst_metadata(
            &mut event_loop,
            name.clone(),
            level,
            0,
            &bytes,
            (&[smallest], &[largest]),
            sequence,
        );
    }
    let output_name = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 4, 0);
    let output_bytes = valid_sst_bytes_for_event_loop_test(b"m", b"replacement", 4);
    std::fs::write(sst_dir.join(&output_name), output_bytes)?;
    let captured_inputs = vec![source_name.clone(), selected_target.clone()];
    prepare_event_loop_test_compaction(&mut event_loop, &captured_inputs)?;
    let request_id = 8_160;
    let second_waiter_request_id = 8_164;
    let response_rx =
        register_event_loop_compaction_waiter(&mut event_loop, second_waiter_request_id);
    let compact_all_request_id = 8_163;
    let compact_all_rx =
        register_event_loop_compaction_waiter(&mut event_loop, compact_all_request_id);
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: captured_inputs,
            output_ssts: vec![output_name.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    match response_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("changed-span completion response")
    {
        RuntimeResponse::Error { error, .. } => assert!(
            error.to_string().contains("target-level span changed"),
            "unexpected validation error: {error}"
        ),
        other => panic!("expected rejected output set, got {other:?}"),
    }
    assert!(matches!(
        compact_all_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("compact_all publication failure response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Fenced(message),
            ..
        } if message.contains("target-level span changed")
    ));
    assert!(event_loop.state.manifest_has_file(&source_name));
    assert!(event_loop.state.manifest_has_file(&selected_target));
    assert!(event_loop.state.manifest_has_file(&concurrent_target));
    assert!(!event_loop.state.manifest_has_file(&output_name));
    assert!(event_loop.state.intent_log.is_empty());
    Ok(())
}

#[test]
fn should_return_exact_compaction_failure_to_compact_all_waiter(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    let input_name = cntryl_midge_core::cloud_layout::file_name(0, 0, 1);
    event_loop
        .state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: input_name.clone(),
            level: 0,
            cf_id: 0,
            smallest_key: Some(b"a".to_vec()),
            largest_key: Some(b"z".to_vec()),
            ..Default::default()
        });
    event_loop
        .actors
        .compaction_actor
        .prepare_for_completion_test(&mut event_loop.state, std::slice::from_ref(&input_name))?;
    let compact_all_request_id = 8_161;
    let response_rx = event_loop
        .routing
        .router
        .register(compact_all_request_id, "CompactAll");
    event_loop.state.pending_compaction_waits.insert(
        compact_all_request_id,
        event_loop
            .routing
            .router
            .request_deadline(
                compact_all_request_id,
                event_loop.routing.runtime_response_timeout,
            )
            .unwrap(),
    );
    event_loop
        .actors
        .compaction_actor
        .set_worker_error_for_test(cntryl_midge_core::common::MidgeError::ResourceLimit(
            "compaction pool exhausted".to_string(),
        ));
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    event_loop.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id: 8_162,
            input_ssts: vec![input_name.clone()],
            output_ssts: Vec::new(),
            cf_id: 0,
            target_level: 1,
            succeeded: false,
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("compact_all failure response"),
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::ResourceLimit(message),
            ..
        } if message == "compaction pool exhausted"
    ));
    assert!(event_loop.state.manifest_has_file(&input_name));
    assert_eq!(
        event_loop
            .state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    Ok(())
}

#[test]
fn should_reject_cloud_partition_read_before_exceeding_compaction_pool(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir()?;
    let path = temp_dir.path().join("oversized-partition.sst");
    std::fs::write(&path, vec![0u8; 128])?;
    let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(64);

    let hybrid = cntryl_midge_storage::HybridStorage::with_policy(
        Arc::new(cntryl_midge_storage::filesystem::FileSystem::new(
            temp_dir.path().join("cloud"),
        )?),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    );

    let source = cntryl_midge_core::io::RealFs::new(temp_dir.path())
        .map_err(cntryl_midge_core::io::FsError::into_midge)?;

    // Act
    let result = hybrid.publish_immutable_file(
        cntryl_midge_storage::hybrid::backend::ImmutableFileSource {
            key: "sst/oversized-partition.sst",
            fs: &source,
            path: &cntryl_midge_core::io::FsPath::new("oversized-partition.sst"),
            size: 128,
            checksum: 0,
        },
        &budget,
    );

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert!(path.is_file());
    Ok(())
}

#[test]
fn should_reject_sst_checksum_buffer_before_exceeding_compaction_pool(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let temp_dir = tempfile::tempdir()?;
    let path = temp_dir.path().join("checksum-input.sst");
    std::fs::write(&path, [1u8; 128])?;
    let fs = cntryl_midge_core::io::real::test_root(temp_dir.path());
    let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(64);

    // Act
    let result =
        crate::runtime::actors::compaction::publication::checksummed_file_crc_for_publication_test(
            &fs,
            std::path::Path::new("checksum-input.sst"),
            &budget,
        );

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert!(path.is_file());
    Ok(())
}

#[test]
fn should_count_late_response_given_inline_route_when_caller_already_gave_up() {
    // Arrange: an inline caller registers a response channel and then stops
    // waiting, mirroring a transaction commit that hit its response timeout.
    let event_loop = create_test_event_loop().expect("create event loop");
    let request_id = 4242;
    let (response_tx, response_rx) = crossbeam::channel::bounded(1);
    event_loop.register_inline_response(request_id, response_tx);
    drop(response_rx);

    // Act: the loop finishes the work anyway.
    event_loop.respond(request_id, RuntimeResponse::Ok { request_id });

    // Assert
    assert_eq!(
        event_loop.routing.router.late_responses_total(),
        1,
        "a discarded inline response must still be visible to operators"
    );
}

#[test]
fn should_not_count_late_response_given_inline_route_when_caller_is_still_waiting() {
    // Arrange
    let event_loop = create_test_event_loop().expect("create event loop");
    let request_id = 4243;
    let (response_tx, response_rx) = crossbeam::channel::bounded(1);
    event_loop.register_inline_response(request_id, response_tx);

    // Act
    event_loop.respond(request_id, RuntimeResponse::Ok { request_id });

    // Assert
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Ok { .. })
    ));
    assert_eq!(event_loop.routing.router.late_responses_total(), 0);
}

#[test]
fn should_restore_compaction_completion_deferred_behind_waiting_cf_drop() {
    // Arrange: a drop waits for the compaction pipeline to drain, and the
    // completion that drains it was deferred behind the drop.
    let mut event_loop = create_test_event_loop().expect("create event loop");
    event_loop
        .state
        .active_compactions
        .store(1, std::sync::atomic::Ordering::Release);
    for message in [
        RuntimeMsg::ManifestDropColumnFamily {
            request_id: 3451,
            cf_id: 0,
            discard_unflushed: false,
        },
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id: 3452,
            name: "after-drop".to_string(),
        },
        RuntimeMsg::CompactionComplete {
            request_id: 3453,
            input_ssts: Vec::new(),
            output_ssts: Vec::new(),
            cf_id: 0,
            target_level: 1,
            succeeded: false,
        },
    ] {
        event_loop.publication.publication_gate.defer(message);
    }
    event_loop
        .publication
        .publication_gate
        .release(&crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune);

    // Act
    event_loop.restore_publication_deferred_message();

    // Assert
    assert!(
        matches!(
            event_loop.routing.pending_msg,
            Some(RuntimeMsg::CompactionComplete {
                request_id: 3453,
                ..
            })
        ),
        "the completion that drains the pipeline must not wait behind the drop"
    );
    let remaining = event_loop
        .publication
        .publication_gate
        .deferred_request_ids();
    assert_eq!(
        remaining,
        vec![Some(3451), Some(3452)],
        "column-family DDL keeps its order behind the waiting drop"
    );
}

#[test]
fn should_wait_in_select_when_queued_flush_cannot_start(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a queued immutable whose flush cannot start while the
    // publication gate is held. Treating it as actionable made the run loop
    // spin through progress passes every 50 µs instead of blocking.
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.state.sequence = 1;
    event_loop
        .state
        .get_cf(0)
        .expect("default column family")
        .memtable
        .put_with_seq(b"key".to_vec(), b"value".to_vec(), 1, None)?;
    event_loop.freeze_active_memtable(0)?;
    assert!(event_loop.state.has_due_immutable_flush());
    event_loop
        .publication
        .publication_gate
        .try_acquire(crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune);

    // Act
    let actionable = event_loop.has_actionable_work();
    let idle_timeout = event_loop.idle_progress_timeout();

    // Assert
    assert!(
        !actionable,
        "a flush that cannot start must not spin the loop"
    );
    assert!(idle_timeout.is_some(), "the loop still wakes to re-check");
    Ok(())
}

#[test]
fn should_fsync_batched_wal_while_verification_barrier_is_held(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a buffered write is acknowledged, then verification freezes
    // layout maintenance. Group-commit fsync is not layout maintenance; it must
    // still run once the batch window elapses, or a crash during a long
    // verification loses writes that should already be durable.
    let mut event_loop = create_test_local_event_loop()?;
    event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 1,
            cf_id: 0,
            key: bytes::Bytes::from_static(b"buffered"),
            value: Some(bytes::Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(event_loop.actors.wal_actor.has_pending_data());
    assert!(event_loop.publication.verification_barrier.activate(7));
    let window = event_loop
        .actors
        .wal_actor
        .sync_deadline_timeout()
        .unwrap_or_default();
    std::thread::sleep(window + std::time::Duration::from_millis(20));
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    let actionable = event_loop.has_actionable_work();
    event_loop.progress_pass(&msg_rx);

    // Assert
    assert!(
        actionable,
        "a due batched sync is actionable under the barrier"
    );
    assert!(
        !event_loop.actors.wal_actor.has_pending_data(),
        "the batched WAL must be synced while verification holds the barrier"
    );
    assert!(event_loop.publication.verification_barrier.is_active());
    Ok(())
}

#[test]
fn should_not_prune_reader_cache_when_publishing_after_plain_write() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    event_loop.set_snapshot_cache(Arc::new(
        crate::runtime::snapshot_cache::SnapshotCache::new(),
    ));
    let read_resources = event_loop
        .authority
        .read_resources
        .clone()
        .expect("local runtime should construct read resources");
    let baseline = read_resources.prune_call_count();
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    for i in 0..1000_u64 {
        let msg = RuntimeMsg::ApplyTransaction {
            charge: None,
            request_id: i,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from(format!("key-{i}")),
                value: bytes::Bytes::from_static(b"v"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Batched),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            response_tx: None,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        };
        event_loop.process_wake_msg(msg, &msg_rx, 16);
    }
    let after_writes = read_resources.prune_call_count();
    event_loop
        .state
        .manifest
        .add_file(cntryl_midge_durability::metadata::FileMeta {
            name: "cache-invalidation.sst".to_owned(),
            ..cntryl_midge_durability::metadata::FileMeta::default()
        });
    event_loop.publish_snapshot();
    let after_manifest_change = read_resources.prune_call_count();
    drop(msg_tx);

    // Assert
    assert_eq!(after_writes, baseline, "plain writes must not prune");
    assert_eq!(after_manifest_change, baseline + 1);
}

#[test]
fn should_retain_untouched_family_sources_when_one_family_commits(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    for index in 1..100 {
        event_loop.state.create_cf(format!("family-{index}"))?;
    }
    let cache = Arc::new(crate::runtime::snapshot_cache::SnapshotCache::new());
    event_loop.set_snapshot_cache(Arc::clone(&cache));
    let before = event_loop
        .state
        .column_families
        .keys()
        .map(|&id| (id, cache.load_family(id).expect("published family").1))
        .collect::<std::collections::HashMap<_, _>>();
    event_loop.state.diagnostics.reset_read_snapshot_builds();
    let (_sender, receiver) = crossbeam::channel::unbounded();

    // Act
    event_loop.process_wake_msg(
        RuntimeMsg::ApplyTransaction {
            charge: None,
            request_id: 98_924,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(b"snapshot-cut"),
                value: bytes::Bytes::from_static(b"visible"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::BestEffort),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
            response_tx: None,
            caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        &receiver,
        16,
    );

    // Assert: source-stable families allocate no replacement ReadSnapshot.
    assert_eq!(
        event_loop.state.diagnostics.read_snapshot_builds(),
        0,
        "an in-place memtable update reuses all 100 family ReadSnapshots"
    );
    for (&id, previous) in &before {
        let (sequence, current) = cache.load_family(id).expect("published family");
        assert!(Arc::ptr_eq(previous, &current), "source changed for {id}");
        let expected = (id == 0).then(|| b"visible".to_vec());
        assert_eq!(current.get(b"snapshot-cut", sequence)?, expected);
    }
    let accounted = event_loop.state.total_memtable_bytes;
    event_loop.state.recompute_total_memtable_bytes();
    assert_eq!(accounted, event_loop.state.total_memtable_bytes);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_publish_applied_sequence_given_failed_group_when_snapshot_published(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let mut event_loop = create_test_local_event_loop()?;
    let cache = Arc::new(crate::runtime::snapshot_cache::SnapshotCache::new());
    event_loop.set_snapshot_cache(Arc::clone(&cache));
    let params = |request_id, key| crate::runtime::actors::wal::TransactionAppendParams {
        request_id,
        ops: vec![crate::runtime::TransactionOp::Put {
            cf_id: 0,
            key: bytes::Bytes::from_static(key),
            value: bytes::Bytes::from_static(b"value"),
            ttl_seconds: None,
            insert_only: false,
        }],
        assertions: Vec::new(),
        durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
        start_sequence: None,
        conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
    };
    let (applied, _, _) = event_loop
        .actors
        .wal_actor
        .append_transaction(&mut event_loop.state, params(98_978, b"applied"))?;
    fail::cfg("midge::wal::inject_no_space_on_sync", "return").expect("inject sync failure");

    // Act
    let result = event_loop
        .actors
        .wal_actor
        .append_transaction(&mut event_loop.state, params(98_979, b"unapplied"));
    fail::remove("midge::wal::inject_no_space_on_sync");
    event_loop.publish_snapshot();

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::OutcomeUnknown(_))
    ));
    assert!(event_loop.state.sequence > applied);
    let (visible, snapshot) = cache.load_family(0).expect("published family");
    assert_eq!(visible, applied);
    assert_eq!(snapshot.get(b"applied", visible)?, Some(b"value".to_vec()));
    assert_eq!(snapshot.get(b"unapplied", visible)?, None);
    Ok(())
}

#[test]
fn should_pass_configured_grandparent_overlap_to_compaction_actor_when_creating_it() {
    for configured in [0_u64, 12_345] {
        // Arrange
        let factory: Arc<dyn cntryl_midge_table::sst::SstFactory> =
            Arc::new(cntryl_midge_table::sst::FsSstFactoryIo::new(
                Arc::new(cntryl_midge_core::io::MockFs::new()),
                4096,
            ));
        let config = crate::runtime::RuntimeConfig {
            compaction_levels: crate::config::CompactionLevelConfig {
                max_grandparent_overlap_bytes: configured,
                ..crate::config::CompactionLevelConfig::default()
            },
            ..crate::runtime::RuntimeConfig::default()
        };

        // Act
        let actor =
            EventLoop::create_compaction_actor(factory, &config, Arc::new(AtomicU64::new(0)), None)
                .expect("compaction actor");

        // Assert
        assert_eq!(actor.max_grandparent_overlap_bytes(), configured);
    }
}

/// Append one commit under `policy`, and queue a caller that waits for its sync.
fn append_commit_with_sync_waiter(
    event_loop: &mut EventLoop,
    policy: cntryl_midge_durability::wal::DurabilityPolicy,
) -> crossbeam::channel::Receiver<crate::runtime::RuntimeResponse> {
    let request_id = 98_990;
    let response = event_loop.routing.router.register(request_id, "WalAppend");
    let _ = event_loop.actors.wal_actor.append_transaction(
        &mut event_loop.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(b"key"),
                value: bytes::Bytes::from_static(b"value"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(policy),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    );
    event_loop.pipeline.durability.queue_waiter(
        crate::runtime::durability::DurabilityWaiter::Test(
            crate::runtime::durability::TestDurabilityWaiter::WalAppend {
                request_id,
                sequence: 1,
            },
        ),
    );
    response
}

/// Wait until the batch window is over, then run the sync it makes due.
fn run_due_batched_sync(event_loop: &mut EventLoop) {
    let window = event_loop
        .actors
        .wal_actor
        .sync_deadline_timeout()
        .unwrap_or_default();
    std::thread::sleep(window + Duration::from_millis(20));
    let (_requests, msg_rx) = crossbeam::channel::unbounded::<crate::runtime::RuntimeMsg>();
    event_loop.progress_pass(&msg_rx);
}

/// The caller has its error, the loop has nothing left to do, and shutdown
/// still reports that buffered records did not become durable.
fn assert_fenced_loop_goes_idle(
    event_loop: &mut EventLoop,
    waiter: &crossbeam::channel::Receiver<crate::runtime::RuntimeResponse>,
    context: &str,
) {
    assert!(event_loop.pipeline.wal_transition.is_fenced(), "{context}");
    assert!(
        matches!(
            waiter.try_recv(),
            Ok(crate::runtime::RuntimeResponse::Error { .. })
        ),
        "{context}: the caller that waits for the sync gets the error"
    );
    assert!(
        event_loop.actors.wal_actor.has_pending_data(),
        "{context}: the records stay unsynced"
    );

    // Everything else a pass does ends after a few passes.
    let (_requests, msg_rx) = crossbeam::channel::unbounded::<crate::runtime::RuntimeMsg>();
    let mut passes = 0;
    while passes < 1000 && event_loop.run_actionable_pass(&msg_rx, 64).is_some() {
        passes += 1;
    }
    assert!(passes < 1000, "{context}: the loop never went idle");
    assert_ne!(
        event_loop.idle_progress_timeout(),
        Some(Duration::ZERO),
        "{context}: the loop does not sleep"
    );
    assert!(event_loop.publication.verification_barrier.activate(7));
    assert!(!event_loop.has_actionable_work(), "{context}: verification");
    assert_ne!(event_loop.idle_progress_timeout(), Some(Duration::ZERO));
    let _ = event_loop.publication.verification_barrier.release(7);

    let shutdown = event_loop.routing.router.register(98_991, "Shutdown");
    event_loop.handle_shutdown(Some(98_991));
    assert!(
        matches!(
            shutdown.try_recv(),
            Ok(crate::runtime::RuntimeResponse::Error { .. })
        ),
        "{context}: shutdown reports the loss"
    );
}

#[cfg(feature = "failpoints")]
#[test]
fn should_go_idle_when_a_failed_sync_has_fenced_the_local_wal(
) -> cntryl_midge_core::common::MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    for policy in [
        cntryl_midge_durability::wal::DurabilityPolicy::Batched,
        cntryl_midge_durability::wal::DurabilityPolicy::Strict,
    ] {
        // Arrange: one commit whose WAL sync finds the disk full.
        let mut event_loop = create_test_local_event_loop()?;
        fail::cfg("midge::wal::inject_no_space_on_sync", "return").expect("inject sync failure");
        let waiter = append_commit_with_sync_waiter(&mut event_loop, policy);

        // Act
        run_due_batched_sync(&mut event_loop);
        fail::remove("midge::wal::inject_no_space_on_sync");

        // Assert
        assert_fenced_loop_goes_idle(&mut event_loop, &waiter, &format!("{policy:?}"));
    }
    Ok(())
}

#[test]
fn should_go_idle_when_the_lease_is_lost_before_a_batched_sync(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a buffered commit, then the writer loses its lease.
    let mut event_loop = create_test_local_event_loop()?;
    let validity = Arc::new(cntryl_midge_durability::lease::LeaseValidity::new());
    validity
        .activate(
            event_loop.authority.fencing.writer_epoch,
            Instant::now() + Duration::from_mins(1),
        )
        .expect("activate the lease");
    event_loop
        .actors
        .wal_actor
        .set_lease_validity(Some(Arc::clone(&validity)));
    let waiter = append_commit_with_sync_waiter(
        &mut event_loop,
        cntryl_midge_durability::wal::DurabilityPolicy::Batched,
    );
    assert!(event_loop.actors.wal_actor.has_pending_data());
    validity.expire_for_test();

    // Act
    run_due_batched_sync(&mut event_loop);

    // Assert
    assert_fenced_loop_goes_idle(&mut event_loop, &waiter, "lost lease");
    Ok(())
}
