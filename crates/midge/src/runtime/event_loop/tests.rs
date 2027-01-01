use super::*;
use crate::runtime::TestRuntimeMsg;
use crate::runtime::{state::RuntimeState, ResponseRouter};
use cntryl_midge_core::common::ResourceLimitReason;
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
    let recovered = RuntimeState::try_new(db_path, false)?;
    let family = recovered.get_cf(0).expect("recovered default family");
    assert_eq!(
        family.memtable.get(b"shutdown-prefix")?,
        Some(b"durable-before-shutdown".to_vec())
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
    assert_eq!(
        event_loop
            .state
            .runtime_metrics_snapshot()
            .flush_build_count,
        1
    );
    Ok(())
}

#[test]
fn should_retry_transient_flush_failure_during_cloud_shutdown_checkpoint(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop()?;
    apply_test_logged_put(&mut event_loop, 0, b"key", b"value")?;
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

// Helper to create a minimal runtime state for testing
pub(in crate::runtime::event_loop) fn create_test_state() -> RuntimeState {
    RuntimeState::new("/tmp/test_event_loop".into(), true) // Memory mode
}

// Helper to create a new event loop
pub(in crate::runtime::event_loop) fn create_test_event_loop(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let state = create_test_state();
    let router = Arc::new(ResponseRouter::new());
    let writer_epoch = state.writer_epoch;
    EventLoop::new(
        state,
        false,
        router,
        &crate::runtime::RuntimeConfig {
            writer_epoch,
            retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
            ..crate::runtime::RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

pub(in crate::runtime::event_loop) fn create_test_local_event_loop(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let db_path = unique_test_db_path("midge_event_loop_local");
    std::fs::create_dir_all(&db_path).expect("create temp local event loop dir");

    let state = RuntimeState::new(db_path, false);
    let router = Arc::new(ResponseRouter::new());
    let writer_epoch = state.writer_epoch;
    EventLoop::new(
        state,
        false,
        router,
        &crate::runtime::RuntimeConfig {
            writer_epoch,
            retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
            ..crate::runtime::RuntimeConfig::default()
        },
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

/// A `CloudAsync` loop that owns a FORMAT 12 database in a simulated store.
pub(in crate::runtime::event_loop) fn create_test_cloud_event_loop(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let state = crate::runtime::tests::create_test_cloud_state(&unique_test_db_path(
        "midge_event_loop_cloud",
    ))?;
    let config = crate::runtime::RuntimeConfig {
        writer_epoch: state.writer_epoch,
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        retry_policy: crate::runtime::RuntimeRetryPolicy::fast_for_testing(),
        ..crate::runtime::RuntimeConfig::default()
    };
    EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        &config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
}

#[test]
fn should_use_injected_retry_policy_when_a_cloud_seal_is_retried(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let policy = crate::runtime::RuntimeRetryPolicy {
        cloud_seal: Duration::from_millis(11),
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
        &config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert_eq!(
        event_loop.pipeline.durability.cloud_seal_retry_delay(),
        policy.cloud_seal
    );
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
        .push_back(RuntimeMsg::ManifestCreateColumnFamily {
            request_id: 8103,
            name: "held".into(),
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
fn should_leave_later_write_queued_when_destructively_dropping_column_family() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create event loop");
    let cf_id = create_event_loop_test_column_family(&mut event_loop, "ordered-drop");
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
    let cf_id = create_event_loop_test_column_family(&mut event_loop, "drop-waiters");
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
fn should_apply_runtime_config_l0_trigger_when_initializing_event_loop(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let db_path = unique_test_db_path("midge_event_loop_config");
    std::fs::create_dir_all(&db_path).expect("create temp runtime config dir");
    let state = RuntimeState::new(db_path, false);
    let router = Arc::new(ResponseRouter::new());
    let config = crate::runtime::RuntimeConfig {
        l0_compaction_trigger: 7,
        writer_epoch: state.writer_epoch,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let event_loop = EventLoop::new(
        state,
        false,
        router,
        &config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;

    // Assert
    assert_eq!(
        event_loop.actors.compaction_actor.l0_file_count_threshold(),
        7
    );
    Ok(())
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

// =========== EventLoop Creation Tests ===========

#[test]
fn should_create_event_loop_given_supported_storage_modes() {
    // Arrange
    let memory_state = RuntimeState::new("/tmp/test_memory".into(), true);
    let temp_dir = tempfile::tempdir().expect("temp dir");
    let fs_state = RuntimeState::new(temp_dir.path().to_path_buf(), false);
    let fs_config = crate::runtime::RuntimeConfig {
        writer_epoch: fs_state.writer_epoch,
        ..crate::runtime::RuntimeConfig::default()
    };

    // Act
    let memory_result = EventLoop::new(
        memory_state,
        false,
        Arc::new(ResponseRouter::new()),
        &crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    );
    let fs_result = EventLoop::new(
        fs_state,
        false,
        Arc::new(ResponseRouter::new()),
        &fs_config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    );

    // Assert - both storage modes must construct successfully
    assert!(memory_result.is_ok());
    assert!(fs_result.is_ok());
}

#[test]
fn should_schedule_compaction_after_l0_flush_when_threshold_reached(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    event_loop.state.set_compaction_enabled(true);
    for sequence in 1_u8..=3 {
        publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
    }
    let earlier: Vec<_> = (event_loop.state.manifest.files.iter())
        .map(|file| file.name.clone())
        .collect();
    apply_test_logged_put(&mut event_loop, 0, b"key", b"flushed")?;

    // Act
    let request_id = 8_100;
    let response = event_loop
        .routing
        .router
        .register(request_id, "FlushMemtable");
    super::flush::FlushCoordinator::flush_memtable(&mut event_loop, request_id, 0);
    let reply = response
        .recv_timeout(Duration::from_secs(30))
        .expect("flush reply");
    assert!(matches!(reply, RuntimeResponse::Ok { .. }), "{reply:?}");
    let flushed = event_loop
        .state
        .manifest
        .files
        .iter()
        .find(|file| !earlier.contains(&file.name))
        .expect("the flush publishes a table")
        .name
        .clone();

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
            .contains(&flushed),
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
    for sequence in 1_u8..=4 {
        publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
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
    for sequence in 1_u8..=4 {
        publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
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
        for sequence in 1_u8..=3 {
            publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
        }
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
        for sequence in 1_u8..=5 {
            publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
        }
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
                    crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush {
                        flush_id: 9,
                    },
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
    for sequence in 1_u8..=3 {
        publish_test_table(&mut event_loop, 0, 0, &[(b"key", &[sequence])]);
    }
    let earlier: Vec<_> = (event_loop.state.manifest.files.iter())
        .map(|file| file.name.clone())
        .collect();
    apply_test_logged_put(&mut event_loop, 0, b"key", b"flushed")?;

    // Act
    let request_id = 8_100;
    let response = event_loop
        .routing
        .router
        .register(request_id, "FlushMemtable");
    super::flush::FlushCoordinator::flush_memtable(&mut event_loop, request_id, 0);
    let reply = response
        .recv_timeout(Duration::from_secs(30))
        .expect("flush reply");
    assert!(matches!(reply, RuntimeResponse::Ok { .. }), "{reply:?}");
    let flushed = event_loop
        .state
        .manifest
        .files
        .iter()
        .find(|file| !earlier.contains(&file.name))
        .expect("the flush publishes a table")
        .name
        .clone();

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
    assert!(has_file(&event_loop, &flushed));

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
        event_loop.gate_message_for_storage_verification(RuntimeMsg::ManifestCreateColumnFamily {
            request_id: mutation_request_id,
            name: "held".into(),
        });
    let deferred_completion = event_loop.gate_message_for_storage_verification(completion);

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
    assert!(event_loop
        .publication
        .verification_barrier
        .deferred_messages
        .is_empty());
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
            Ok(RuntimeResponse::LocalStorageBarrier {
                request_id: 106,
                ..
            })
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
    assert!(event_loop.publication.publication_gate.try_acquire(
        crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush { flush_id: 9 }
    ));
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

    let second_cf_id = create_event_loop_test_column_family(&mut event_loop, "second");
    apply_test_logged_put(&mut event_loop, 0, b"default-key", &[0xA5; 2048])
        .expect("seed default cf");
    apply_test_logged_put(&mut event_loop, second_cf_id, b"second-key", &[0x5A; 2048])
        .expect("seed second cf");

    // Act
    let flushed = event_loop.drain_auto_flush_memtables();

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
    let second_cf_id = create_event_loop_test_column_family(&mut event_loop, "burst-second");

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
        &crate::runtime::RuntimeConfig::default(),
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )
    .expect("Should create");
    let event_loop2 = EventLoop::new(
        state2,
        true,
        router2,
        &crate::runtime::RuntimeConfig::default(),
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
        &crate::runtime::RuntimeConfig::default(),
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
    let mut event_loop = create_test_cloud_event_loop()?;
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

fn create_event_loop_test_column_family(event_loop: &mut EventLoop, name: &str) -> u32 {
    let edit = crate::runtime::ddl::create_edit(&event_loop.state, name).expect("create edit");
    execute_test_ddl(event_loop, &edit);
    event_loop
        .state
        .manifest
        .get_column_family_by_name(name)
        .expect("created family")
        .id
}

fn execute_test_ddl(
    event_loop: &mut EventLoop,
    edit: &cntryl_midge_durability::metadata::ManifestEdit,
) {
    let deadline =
        cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(30));
    crate::runtime::ddl::execute_within(&mut event_loop.state, edit, &deadline)
        .expect("execute family change");
}

/// Seed a memtable with a logged write without advancing the event loop.
pub(super) fn apply_test_logged_put(
    event_loop: &mut EventLoop,
    cf_id: u32,
    key: &[u8],
    value: &[u8],
) -> cntryl_midge_core::common::MidgeResult<()> {
    event_loop.actors.wal_actor.append_transaction(
        &mut event_loop.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 0,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id,
                key: bytes::Bytes::copy_from_slice(key),
                value: bytes::Bytes::copy_from_slice(value),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::Strict),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    Ok(())
}

/// Publish one immutable table with these rows through the local catalog.
pub(super) fn publish_test_table(
    event_loop: &mut EventLoop,
    cf_id: u32,
    level: u32,
    rows: &[(&[u8], &[u8])],
) -> String {
    use cntryl_midge_core::codec::CompressionPolicy;
    use cntryl_midge_durability::selection::local::{CatalogEdit, CatalogOutcome, TableFactory};

    let timeout = Duration::from_secs(30);
    let state = &mut event_loop.state;
    let catalog = state.wal.local_catalog().expect("local catalog");
    let cut = catalog.selected(timeout).expect("selected catalog");
    let through = state.sequence + 1;
    let source = Arc::new(cntryl_midge_table::memtable::SkipListMemtable::new());
    for (key, value) in rows {
        source
            .put_with_seq(key.to_vec(), value.to_vec(), through, None)
            .expect("table row");
    }
    let budget = state.local_view_budget().expect("view budget");
    let built = TableFactory::from_selection(&cut, cf_id, 64 * 1024, CompressionPolicy::None)
        .and_then(|factory| {
            factory
                .flush(&source, through, &budget)?
                .retain(source.clone())
        })
        .expect("build table");
    let table = built.table().id();
    let publish = |edit| {
        let id = *uuid::Uuid::new_v4().as_bytes();
        let current = catalog.selected(timeout).expect("current catalog");
        let outcome = catalog
            .publish(current.root(), id, edit, timeout)
            .expect("publish table");
        assert_eq!(outcome, CatalogOutcome::Published);
    };
    publish(CatalogEdit::Flush { built, through });
    for target in 1..=level {
        publish(CatalogEdit::Promote {
            inputs: vec![table.table],
            family: cf_id,
            level: target,
        });
    }
    let installed = Arc::new(catalog.selected(timeout).expect("published catalog"));
    state.sequence = through;
    state.applied_sequence = through;
    state
        .install_local_views(installed, &budget)
        .expect("install published table");
    table.name()
}

fn has_file(event_loop: &EventLoop, name: &str) -> bool {
    event_loop
        .state
        .manifest
        .files
        .iter()
        .any(|file| file.name == name)
}

/// Run the loop until its background compactions have settled.
fn settle_compactions(event_loop: &mut EventLoop) {
    let deadline = Instant::now() + Duration::from_mins(2);
    while event_loop.state.active_compactions.load(Ordering::Acquire) > 0 {
        assert!(Instant::now() < deadline, "the compaction did not settle");
        event_loop.reap_compaction_compute_results();
        std::thread::sleep(Duration::from_millis(1));
    }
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
        for sequence in 1_u8..=2 {
            publish_test_table(&mut event_loop, cf_id, 0, &[(b"key", &[sequence])]);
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
fn should_let_the_loop_sleep_when_compact_all_waits_for_a_drop_behind_a_flush(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use super::compaction::CompactionCoordinator;

    // Arrange: the drop needs a flush that is still being built, and
    // compact_all left its turn to the drop.
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let victim = create_event_loop_test_column_family(&mut event_loop, "victim");
    apply_test_logged_put(&mut event_loop, victim, b"key", b"value")?;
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
    expire_wal_batch_window(&mut event_loop);
    assert!(event_loop.batched_sync_due());
    assert!(!event_loop.actors.wal_actor.has_pending_data());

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
    Ok(())
}

fn expire_wal_batch_window(event_loop: &mut EventLoop) {
    use cntryl_midge_durability::wal::DurabilityPolicy;

    let mut batch = event_loop.actors.wal_actor.batch_config();
    batch.max_delay_ms = 0;
    event_loop
        .actors
        .wal_actor
        .set_durability(DurabilityPolicy::Batched, batch);
}

#[test]
fn should_sync_batched_wal_when_buffered_data_has_an_expired_window(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_local_event_loop()?;
    event_loop
        .pipeline
        .background_compaction_schedule
        .defer_for(Duration::from_hours(1));
    expire_wal_batch_window(&mut event_loop);
    let requests = crossbeam::channel::never();
    assert!(event_loop.run_actionable_pass(&requests, 64).is_none());
    let (sequence, deferred) = event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 1,
            cf_id: 0,
            key: bytes::Bytes::from_static(b"key"),
            value: Some(bytes::Bytes::from_static(b"value")),
            ttl_seconds: None,
            insert_only: false,
        },
    )?;
    assert!(deferred);
    assert!(event_loop.actors.wal_actor.has_pending_data());
    assert!(event_loop.state.wal.frontiers.local_durable() < sequence);

    // Act
    let outcome = event_loop.run_actionable_pass(&requests, 64);

    // Assert
    assert_eq!(outcome, Some(HandleOutcome::Continue));
    assert_eq!(event_loop.state.wal.frontiers.local_durable(), sequence);
    assert!(!event_loop.actors.wal_actor.has_pending_data());
    assert!(event_loop.run_actionable_pass(&requests, 64).is_none());
    Ok(())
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
        for sequence in 1_u8..=3 {
            publish_test_table(&mut event_loop, cf_id, level, &[(b"key", &[sequence])]);
        }
    }
    for file in event_loop
        .state
        .manifest
        .files
        .iter()
        .filter(|file| file.cf_id == damaged)
    {
        std::fs::write(event_loop.state.db_path.join(&file.name), b"damaged")
            .expect("damage the selected table");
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
    let current_inputs = [
        publish_test_table(event_loop, cf_id, 0, &[(b"a", b"old")]),
        publish_test_table(event_loop, cf_id, 0, &[(b"a", b"new")]),
    ];
    for key in [b"c", b"d", b"e", b"f"] {
        publish_test_table(event_loop, cf_id, 0, &[(key, b"input")]);
    }
    launch_l0_merge(event_loop, cf_id, &current_inputs, &[]);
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
    let files = &event_loop.state.manifest.files;
    assert!(files.iter().all(|file| file.cf_id != cf_id));
}

/// Launch one L0 merge whose completion message is only a wakeup.
fn launch_l0_merge(event_loop: &mut EventLoop, cf_id: u32, sources: &[String], targets: &[String]) {
    let mut plan = crate::compaction::CompactionPlan::new(cf_id, 0, 1);
    plan.target_files = targets.to_vec();
    for source in sources {
        plan.add_test_source(source);
    }
    event_loop.launch_compaction(plan).expect("launch merge");
}

fn table_files(event_loop: &EventLoop) -> std::collections::BTreeSet<std::ffi::OsString> {
    std::fs::read_dir(&event_loop.state.db_path)
        .expect("database directory")
        .map(|entry| entry.expect("directory entry").file_name())
        .filter(|name| std::path::Path::new(name).extension() == Some("sst".as_ref()))
        .collect()
}

#[test]
fn should_reject_late_compaction_output_when_its_column_family_is_dropped() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    let cf_id = create_event_loop_test_column_family(&mut event_loop, "already-dropped");
    let inputs = [
        publish_test_table(&mut event_loop, cf_id, 0, &[(b"key", b"old")]),
        publish_test_table(&mut event_loop, cf_id, 0, &[(b"key", b"new")]),
    ];
    let before = table_files(&event_loop);
    launch_l0_merge(&mut event_loop, cf_id, &inputs, &[]);
    let completion = receive_owned_compaction_completion(
        &event_loop,
        &worker_rx,
        Instant::now() + Duration::from_secs(30),
    );
    assert!(matches!(
        completion,
        RuntimeMsg::CompactionComplete {
            succeeded: true,
            ..
        }
    ));
    assert!(table_files(&event_loop)
        .difference(&before)
        .next()
        .is_some());
    let response = register_event_loop_compaction_waiter(&mut event_loop, 8_161);
    let edit = crate::runtime::ddl::drop_edit(&event_loop.state, cf_id, true).expect("drop edit");
    execute_test_ddl(&mut event_loop, &edit);

    // Act
    settle_compactions(&mut event_loop);

    // Assert
    assert!(matches!(
        response
            .recv_timeout(Duration::from_secs(1))
            .expect("late completion response"),
        RuntimeResponse::Error { .. }
    ));
    assert!(event_loop.state.manifest.files.is_empty());
    assert!(table_files(&event_loop).is_subset(&before));
}

#[test]
fn should_reject_compaction_when_target_span_changes_before_publication() {
    // Arrange
    let mut event_loop = create_test_local_event_loop().expect("create local event loop");
    let (worker_tx, _worker_rx) = crossbeam::channel::unbounded();
    event_loop.pipeline.worker_msg_tx = Some(worker_tx);
    let target = publish_test_table(&mut event_loop, 0, 1, &[(b"a", b"old"), (b"m", b"old")]);
    let source = publish_test_table(&mut event_loop, 0, 0, &[(b"a", b"new"), (b"z", b"new")]);
    launch_l0_merge(
        &mut event_loop,
        0,
        std::slice::from_ref(&source),
        std::slice::from_ref(&target),
    );
    let concurrent = publish_test_table(&mut event_loop, 0, 1, &[(b"n", b"x"), (b"y", b"x")]);
    let waiters = [8_163, 8_164]
        .map(|request| register_event_loop_compaction_waiter(&mut event_loop, request));

    // Act
    settle_compactions(&mut event_loop);

    // Assert
    for waiter in waiters {
        let response = waiter
            .recv_timeout(Duration::from_secs(1))
            .expect("changed-span completion response");
        assert!(
            matches!(
                &response,
                RuntimeResponse::Error {
                    error: cntryl_midge_core::common::MidgeError::Fenced(message),
                    ..
                } if message.contains("target-level span changed")
            ),
            "{response:?}"
        );
    }
    let mut live: Vec<_> = (event_loop.state.manifest.files.iter())
        .map(|file| file.name.clone())
        .collect();
    live.sort();
    let mut expected = vec![source, target, concurrent];
    expected.sort();
    assert_eq!(live, expected);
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
        .set_worker_error_for_test(cntryl_midge_core::common::MidgeError::resource_limit(
            ResourceLimitReason::Other,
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
        } if message.message() == "compaction pool exhausted"
    ));
    assert!(has_file(&event_loop, &input_name));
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
    event_loop.publication.publication_gate.release(
        &crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush { flush_id: 9 },
    );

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
    assert!(event_loop
        .state
        .has_due_immutable_flush_matching(|_, _| true));
    event_loop.publication.publication_gate.try_acquire(
        crate::runtime::event_loop::coordination::ManifestPublicationOwner::Flush { flush_id: 9 },
    );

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
        let config = crate::runtime::RuntimeConfig {
            compaction_levels: crate::config::CompactionLevelConfig {
                max_grandparent_overlap_bytes: configured,
                ..crate::config::CompactionLevelConfig::default()
            },
            ..crate::runtime::RuntimeConfig::default()
        };

        // Act
        let actor = EventLoop::create_compaction_actor(
            &config,
            Arc::new(AtomicU64::new(0)),
            None,
            usize::MAX,
        )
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
