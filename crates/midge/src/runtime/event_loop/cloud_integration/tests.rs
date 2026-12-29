use super::super::tests::{
    create_test_cloud_event_loop, create_test_event_loop, receive_owned_compaction_completion,
};
use super::super::wal::{ApplyTransactionRequest, WalCoordinator};
use super::super::EventLoop;
use crate::runtime::durability::{DurabilityWaiter, TestDurabilityWaiter};
use crate::runtime::hybrid_persistence::CloudPersistence;

/// Wrap the raw hybrid backend in the runtime persistence layer under test.
fn cloud_persistence(storage: &Arc<cntryl_midge_storage::HybridStorage>) -> CloudPersistence {
    CloudPersistence::new(Arc::clone(storage))
}
use crate::runtime::TestRuntimeMsg;
use crate::runtime::{
    state::RuntimeState, ConflictPolicy, KeyAssertion, ResponseRouter, RuntimeMsg, RuntimeResponse,
};
use bytes::Bytes;
use cntryl_midge_core::common::MidgeResult;
use cntryl_midge_core::types::EntryType;
use cntryl_midge_durability::wal::DurabilityPolicy;
use std::path::{Path, PathBuf};
#[cfg(feature = "failpoints")]
use std::sync::OnceLock;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::{Duration, Instant};

mod flush_wait_tests;
mod maintenance_tests;
#[cfg(feature = "failpoints")]
mod publication_worker_tests;
mod retirement_tests;
mod seal_retry_tests;

fn test_flush_frontier(manifest: &cntryl_midge_durability::metadata::Manifest, cf_id: u32) -> u64 {
    match manifest
        .flush_frontiers()
        .get(cf_id)
        .expect("known fixture family")
    {
        cntryl_midge_durability::metadata::FamilyFrontier::Live { through_sequence } => {
            through_sequence
        }
        cntryl_midge_durability::metadata::FamilyFrontier::Dropped => u64::MAX,
    }
}

fn manifest_with_frontier_for_test(sequence: u64) -> cntryl_midge_durability::metadata::Manifest {
    let mut manifest =
        serde_json::to_value(cntryl_midge_durability::metadata::Manifest::default()).unwrap();
    manifest["flushed_through"][0]["through_sequence"] = sequence.into();
    let manifest: cntryl_midge_durability::metadata::Manifest =
        serde_json::from_value(manifest).unwrap();
    manifest.validate_persisted().unwrap();
    manifest
}

fn set_test_flush_frontier(el: &mut EventLoop, cf_id: u32, sequence: u64) {
    // A compacted persisted checkpoint may retain its frontier without any SST.
    let sequence = sequence.max(test_flush_frontier(&el.state.manifest, cf_id));
    let mut value = serde_json::to_value(&*el.state.manifest).unwrap();
    let row = value["flushed_through"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["cf_id"] == cf_id)
        .expect("fixture family exists");
    row["through_sequence"] = sequence.into();
    let manifest: cntryl_midge_durability::metadata::Manifest =
        serde_json::from_value(value).unwrap();
    manifest.validate_persisted().unwrap();
    *el.state.manifest.test_mut() = manifest;
}

fn publish_test_flush_frontier(el: &mut EventLoop, cf_id: u32, sequence: u64) {
    set_test_flush_frontier(el, cf_id, sequence);
    cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
        &el.state.fs,
        &el.state.manifest,
    )
    .expect("save durable fixture frontier");
    // The mirror on the loop does not wait for the metadata lock, which a delete
    // worker of the fixture can have.
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(error) = el.mirror_metadata_to_authoritative_cloud() {
        assert!(
            matches!(error, cntryl_midge_core::common::MidgeError::Timeout(_))
                && Instant::now() < deadline,
            "commit shared fixture frontier: {error:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(feature = "failpoints")]
static FAILPOINT_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

#[cfg(feature = "failpoints")]
fn failpoint_test_lock() -> &'static Mutex<()> {
    FAILPOINT_TEST_LOCK.get_or_init(|| Mutex::new(()))
}

fn queue_generation_for_maintenance_test(
    el: &mut EventLoop,
    sequence: u64,
) -> cntryl_midge_core::common::MidgeResult<()> {
    el.state.sequence = sequence;
    let segment = el.state.wal.open_segment();
    let cf = el.state.get_cf_mut(0).unwrap();
    cf.active_memtable_started_in_segment = segment;
    cf.memtable.put_with_seq(
        format!("next-{sequence}").into_bytes(),
        b"value".to_vec(),
        sequence,
        None,
    )?;
    el.freeze_active_memtable(0)?;
    Ok(())
}

#[test]
fn should_give_ready_compaction_a_turn_before_continuing_flushes(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .enable_ephemeral_sst_cache(64 * 1024 * 1024);
    seed_cloud_prune_candidate(&mut el, 81, 81);
    el.state.wal.frontiers.set_cloud_durable_for_test(81);
    el.state.limits.l0_compaction_trigger = 4;
    el.state.set_compaction_enabled(true);
    el.state.manifest.test_mut().next_sst_seqs.insert(0, 5);
    for number in 1..=4 {
        let name = cntryl_midge_core::cloud_layout::file_name(0, 0, number);
        let bytes = add_valid_manifest_sst_for_test(&mut el, &name, 81);
        write_test_file(el.state.host_sst_dir().join(&name), &bytes);
    }
    el.prefetch_flush_sst_names_if_due();
    let (worker_tx, worker_rx) = crossbeam::channel::unbounded();
    el.pipeline.worker_msg_tx = Some(worker_tx);
    // This test drives both worker channels explicitly at each turn boundary.
    el.pipeline.inline_flush_worker = false;
    queue_generation_for_maintenance_test(&mut el, 82)?;
    el.actors.cloud_coordinator.cloud_maintenance.next =
        super::super::cloud_maintenance::MaintenanceTask::Compaction;

    // Act
    let completion_deadline = Instant::now() + Duration::from_mins(2);
    el.schedule_next_flush_worker();
    let active = el.state.active_compactions.load(Ordering::Acquire);
    assert_eq!(active, 1, "ready compaction must receive its turn");
    let completion = receive_owned_compaction_completion(&el, &worker_rx, completion_deadline);
    let (_request_tx, request_rx) = crossbeam::channel::unbounded();
    el.handle_runtime_msg(completion, &request_rx);
    // Its input deletion can have the metadata lock when the last phase needs
    // it. The publication then goes on in a later turn.
    while el.publication.compaction_publication.is_active() {
        assert!(Instant::now() < completion_deadline);
        super::super::compaction::CompactionCoordinator::drain_publish_results(&mut el);
        std::thread::sleep(Duration::from_millis(1));
    }
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert_eq!(active, 1);
    assert!(el.state.manifest.files.iter().any(|file| file.level > 0));
    assert!(
        !el.actors.cloud_coordinator.cloud_wal.acks().contains(81),
        "retirement receives the next turn after compaction"
    );
    // Draining retirement completion releases its gate; the run loop gives
    // maintenance its next scheduling opportunity in a separate step.
    el.schedule_next_flush_worker();
    assert!(
        el.actors.flush_actor.is_inflight(),
        "flush work resumes after the compaction and retirement turns"
    );
    for phase in ["build", "publish", "manifest mirror", "intent clear mirror"] {
        let completion = el
            .pipeline
            .flush_worker_result_rx
            .recv_deadline(completion_deadline)
            .unwrap_or_else(|error| panic!("resumed flush {phase}: {error}"));
        el.handle_flush_worker_result(completion);
    }
    assert_eq!(el.state.flush_metrics.publish_count, 1);
    assert!(!el.actors.flush_actor.is_inflight());
    assert!(el.state.get_cf(0).unwrap().immutable_memtables.is_empty());
    Ok(())
}

#[test]
fn should_expose_local_pressure_through_runtime_metrics(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(1000),
    )?;
    let storage = el.actors.cloud_coordinator.hybrid_storage.as_ref().unwrap();
    storage.enable_ephemeral_sst_cache(1000);
    storage.admit_local_wal_bytes(700)?;
    assert!(storage.admit_local_scratch_bytes(400).is_err());
    let request_id = 80_101;
    let response = el.routing.router.register(request_id, "pressure metrics");

    // Act
    el.handle_get_runtime_metrics(request_id);
    let RuntimeResponse::RuntimeMetricsSnapshot { snapshot, .. } = response.recv().unwrap() else {
        panic!("metrics response")
    };

    // Assert
    let local = snapshot.local_storage.unwrap();
    assert_eq!(local.usage.wal_bytes, 700);
    assert_eq!(
        local.total_committed_bytes,
        snapshot.hybrid_total_committed_bytes
    );
    assert_eq!(
        local.blocked_admission.unwrap().operation,
        cntryl_midge_storage::hybrid::pressure::StorageAdmissionKind::TransactionSpill
    );
    let json = serde_json::to_value(snapshot).unwrap();
    assert_eq!(
        json["local_storage"]["blocked_admission"]["operation"],
        "transaction_spill"
    );
    Ok(())
}

#[test]
fn should_release_a_capacity_waiter_when_a_flush_returns_reserved_space() -> MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(1_000),
    )?;
    let storage = Arc::clone(el.actors.cloud_coordinator.hybrid_storage.as_ref().unwrap());
    storage.enable_ephemeral_sst_cache(1_000);
    storage.admit_local_wal_bytes(75)?;
    storage.admit_local_scratch_bytes(475)?;
    let flush = storage
        .reserve_for_flush_with_token(400)
        .expect("flush space");
    let probe = el.routing.router.register(80_102, "CheckWriteStall");
    let waiter = el.routing.router.register(80_103, "WaitForWriteStallClear");

    // Act
    let refused = storage.admit_write_wal(100, || 0);
    el.handle_check_write_stall(80_102, 0);
    el.handle_wait_for_write_stall_clear(80_103, 0);
    el.wake_write_stall_waiters();

    // Assert
    assert!(matches!(
        refused,
        Err(cntryl_midge_core::common::MidgeError::WriteStall(_))
    ));
    assert!(el.write_stall_hint_for_cfs(&[0]));
    assert!(matches!(
        probe.try_recv(),
        Ok(RuntimeResponse::WriteStallStatus {
            pressure_mask: crate::runtime::write_admission::PRESSURE_CLOUD_CAPACITY,
            ..
        })
    ));
    assert!(waiter.is_empty());
    storage.flush_failed_with_token(flush);
    el.wake_write_stall_waiters();
    assert!(matches!(
        waiter.try_recv(),
        Ok(RuntimeResponse::Ok { request_id: 80_103 })
    ));
    assert!(!el.write_stall_hint_for_cfs(&[0]));
    storage.admit_write_wal(100, || 0)
}

#[test]
fn should_schedule_wal_retirement_before_another_ready_flush(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .enable_ephemeral_sst_cache(64 * 1024 * 1024);
    seed_cloud_prune_candidate(&mut el, 81, 81);
    seed_cloud_prune_candidate(&mut el, 82, 82);
    el.state.wal.frontiers.set_cloud_durable_for_test(82);
    add_valid_manifest_sst_for_test(&mut el, "covered.sst", 82);
    el.state.sequence = 83;
    let cf = el.state.get_cf_mut(0).unwrap();
    cf.active_memtable_started_in_segment = 82;
    cf.memtable
        .put_with_seq(b"next".to_vec(), b"value".to_vec(), 83, None)?;
    el.freeze_active_memtable(0)?;
    el.actors.cloud_coordinator.cloud_maintenance.next =
        super::super::cloud_maintenance::MaintenanceTask::WalRetirement;

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();

    // Assert
    assert!(
        el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some(),
        "queued flushes must yield when retirement owns the next ready turn"
    );
    assert!(!el.actors.flush_actor.is_inflight());
    drain_prune_completion_for_test(&mut el);
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(82));
    assert!(!remote_wal_path_for_test(&el, 82).exists());
    Ok(())
}

#[test]
fn should_not_spawn_retirement_worker_when_oldest_published_segment_is_unflushed(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: two cloud-acknowledged segments, and no flush covers either.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    seed_cloud_prune_candidate(&mut el, 81, 81);
    seed_cloud_prune_candidate(&mut el, 82, 82);
    el.state.wal.frontiers.set_cloud_durable_for_test(82);
    el.actors.cloud_coordinator.cloud_maintenance.next =
        super::super::cloud_maintenance::MaintenanceTask::WalRetirement;

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();

    // Assert: the committed generation cannot cover what the local
    // frontiers do not, so no worker takes the gate only to answer Busy.
    assert!(el.actors.cloud_coordinator.cloud_wal_prune_worker.is_none());
    assert!(!el.publication.publication_gate.is_active());
    assert!(el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    assert!(el.actors.cloud_coordinator.cloud_wal.acks().contains(82));
    Ok(())
}

#[test]
fn should_retire_flushed_oldest_segment_when_a_later_published_segment_is_unflushed(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a flush covers segment 81 only.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    seed_cloud_prune_candidate(&mut el, 81, 81);
    seed_cloud_prune_candidate(&mut el, 82, 82);
    el.state.wal.frontiers.set_cloud_durable_for_test(82);
    add_valid_manifest_sst_for_test(&mut el, "covered.sst", 81);
    el.actors.cloud_coordinator.cloud_maintenance.next =
        super::super::cloud_maintenance::MaintenanceTask::WalRetirement;

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    let spawned = el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some();
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert!(spawned, "a flushed oldest segment must still retire");
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    assert!(el.actors.cloud_coordinator.cloud_wal.acks().contains(82));
    Ok(())
}

#[test]
fn should_release_wal_disk_budget_only_after_local_segment_removal(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::new(4096),
    )?;
    let storage = event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .clone();
    storage.enable_ephemeral_sst_cache(4096);
    append_cloud_async_put(&mut event_loop)?;
    let (segment_id, _) = event_loop
        .seal_current_cloud_segment()?
        .expect("seal the appended segment");
    let path = event_loop
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    // A non-empty directory takes the sealed segment's name, so its unlink
    // fails and its bytes stay on disk.
    std::fs::remove_file(&path)?;
    std::fs::create_dir_all(path.join("blocker"))?;
    storage.admit_local_wal_bytes(100)?;
    let committed = storage.budget_snapshot().total_committed_bytes;

    // Act
    event_loop.retire_cloud_local_wal(
        segment_id,
        crate::runtime::event_loop::coordination::LocalRetirement::default(),
    )?;
    let after_failed_delete = storage.budget_snapshot().total_committed_bytes;

    // Assert
    assert!(path.exists(), "the blocked segment must stay on disk");
    assert_eq!(
        after_failed_delete, committed,
        "bytes still on disk must stay charged to the WAL disk budget"
    );
    Ok(())
}

fn assertion_only_cloud_request(request_id: u64, start_sequence: u64) -> ApplyTransactionRequest {
    ApplyTransactionRequest {
        charge: None,
        validation: None,
        request_id,
        ops: Vec::new(),
        assertions: vec![KeyAssertion {
            cf_id: 0,
            key: Bytes::from_static(b"cloud-assertion-only"),
        }],
        durability_policy: Some(DurabilityPolicy::CloudAsync),
        start_sequence: Some(start_sequence),
        conflict_policy: ConflictPolicy::LastWriteWins,
        caller: cntryl_midge_core::telemetry::CallerSpan::default(),
    }
}

fn apply_assertion_only_cloud_request(
    event_loop: &mut EventLoop,
    request_id: u64,
    start_sequence: u64,
) -> RuntimeResponse {
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let (response_tx, response_rx) = crossbeam::channel::bounded(1);
    let outcome = WalCoordinator::apply_transaction(
        event_loop,
        &msg_rx,
        assertion_only_cloud_request(request_id, start_sequence),
        Some(response_tx),
    );
    assert_eq!(outcome, super::super::HandleOutcome::Continue);
    response_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("assertion-only cloud response")
}

#[test]
fn should_not_queue_confirmation_waiter_when_cloud_assertion_only_sequence_is_already_durable(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    assert_eq!(event_loop.state.sequence, 0);
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 0);

    // Act
    let response = apply_assertion_only_cloud_request(&mut event_loop, 41, 0);

    // Assert
    assert!(matches!(
        response,
        RuntimeResponse::TransactionApplied {
            request_id: 41,
            last_sequence: 0,
            op_count: 0,
            ..
        }
    ));
    assert!(
        !event_loop.pipeline.durability.has_pending_waiters(),
        "an assertion-only request must not leave a waiter without a WAL generation"
    );
    Ok(())
}

#[test]
fn should_not_add_confirmation_waiter_when_cloud_assertion_only_sequence_has_pending_upload(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: model an earlier write whose generation has not reached the
    // cloud frontier. The assertion-only commit adds no WAL record of its own.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.state.sequence = 1;
    event_loop.state.applied_sequence = 1;
    event_loop.state.wal.frontiers.set_cloud_durable_for_test(0);
    event_loop
        .pipeline
        .durability
        .queue_waiter(DurabilityWaiter::ConfirmTransactionApply { request_id: 40 });

    // Act
    let response = apply_assertion_only_cloud_request(&mut event_loop, 42, 1);
    let waiters = event_loop.pipeline.durability.drain_all_waiters();

    // Assert
    assert!(matches!(
        response,
        RuntimeResponse::TransactionApplied {
            request_id: 42,
            last_sequence: 1,
            op_count: 0,
            ..
        }
    ));
    assert_eq!(waiters.len(), 1, "only the earlier write should remain");
    assert!(matches!(
        &waiters[0],
        DurabilityWaiter::ConfirmTransactionApply { request_id: 40 }
    ));
    Ok(())
}

#[test]
fn should_fail_all_generation_waiters_given_exhausted_cloud_upload_attempts(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let direct_request = 43;
    let pending_request = 44;
    let segment_id = event_loop.state.wal.open_segment();
    let direct_response = event_loop
        .routing
        .router
        .register(direct_request, "TestRequest");
    let pending_response = event_loop
        .routing
        .router
        .register(pending_request, "TestRequest");
    event_loop.pipeline.durability.queue_waiter_for_key(
        segment_id,
        DurabilityWaiter::CloudDurability {
            request_id: direct_request,
        },
    );
    event_loop
        .pipeline
        .durability
        .queue_waiter(DurabilityWaiter::CloudDurability {
            request_id: pending_request,
        });

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "terminal upload failure".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    // Assert
    for (request_id, receiver) in [
        (direct_request, direct_response),
        (pending_request, pending_response),
    ] {
        let response = receiver
            .recv_timeout(Duration::from_secs(1))
            .expect("terminal cloud failure response");
        assert!(matches!(
            response,
            RuntimeResponse::Error {
                request_id: response_id,
                error: cntryl_midge_core::common::MidgeError::Timeout(message),
            } if response_id == request_id && message.contains("terminal upload failure")
        ));
    }
    assert!(!event_loop.pipeline.durability.has_pending_waiters());
    Ok(())
}

#[test]
fn should_preserve_timeout_variant_given_exhausted_cloud_upload_timeouts(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a strict durability caller is still attached when the storage
    // queue exhausts three callback-timeout attempts.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 46;
    let segment_id = event_loop.state.wal.open_segment();
    let response = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");
    event_loop
        .pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "cloud WAL upload callback timed out".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Timeout,
    });

    // Assert
    let response = response
        .recv_timeout(Duration::from_secs(1))
        .expect("terminal cloud timeout response");
    assert!(matches!(
        response,
        RuntimeResponse::Error {
            request_id: response_id,
            error: cntryl_midge_core::common::MidgeError::Timeout(message),
        } if response_id == request_id && message.contains("timed out")
    ));
    Ok(())
}

#[test]
fn should_retain_cloud_retry_state_given_storage_owned_upload_failure(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the storage queue still owns this segment because its internal
    // retry budget has not been exhausted.
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut event_loop)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut event_loop)?;
    let request_id = 45;
    let response = event_loop
        .routing
        .router
        .register(request_id, "TestRequest");
    event_loop
        .pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "retryable upload failure".to_string(),
        failures: 1,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    // Assert
    assert!(matches!(
        response.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id),
        vec![request_id]
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(max_sequence)
    );
    assert!(!event_loop.state.persistence_anomaly_detected());
    Ok(())
}

struct FailThirdIntentPutBackend {
    inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    intent_puts: AtomicUsize,
    recovered: AtomicBool,
}

impl FailThirdIntentPutBackend {
    fn new(inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>) -> Self {
        Self {
            inner,
            intent_puts: AtomicUsize::new(0),
            recovered: AtomicBool::new(false),
        }
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for FailThirdIntentPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_with_metadata);

    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for FailThirdIntentPutBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if is_cloud_manifest_key_for_test(key)
            && self.intent_puts.fetch_add(1, Ordering::SeqCst) >= 2
            && !self.recovered.load(Ordering::Acquire)
        {
            let key = key.to_string();
            let _ = callback.send(cntryl_midge_storage::cloud::CloudEvent::Put {
                key,
                result: cntryl_midge_storage::cloud::CloudOutcome::Err(
                    cntryl_midge_storage::cloud::CloudError::ServerError(
                        "injected intent metadata put failure".to_string(),
                    ),
                ),
            });
            return;
        }

        cntryl_midge_storage::cloud::CloudWriteCapability::submit_put(
            self.inner.as_ref(),
            key,
            data,
            headers,
            callback,
        );
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for FailThirdIntentPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for FailThirdIntentPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for FailThirdIntentPutBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for FailThirdIntentPutBackend {}

struct ObserveIntentBeforeRemoteSstBackend {
    inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    metadata_prefix: String,
    remote_sst_path: PathBuf,
    saw_compaction_intent: Arc<AtomicBool>,
    remote_existed_at_intent_publish: Arc<AtomicBool>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct MetadataPointerForTest {
    writer_epoch: u64,
    holder_id: String,
    owner_token: String,
    committed: Option<cntryl_midge_durability::lease::CloudMetadataGeneration>,
}

impl cntryl_midge_storage::cloud::CloudReadCapability for ObserveIntentBeforeRemoteSstBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_with_metadata);

    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get, submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for ObserveIntentBeforeRemoteSstBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        let (tx, rx) = std::sync::mpsc::channel();
        self.inner.submit_put(key, data.clone(), headers, tx);
        let event = rx
            .recv_timeout(Duration::from_secs(1))
            .expect("observe metadata provider put");
        if key.ends_with("metadata/committed-pointer.v1")
            && matches!(
                &event,
                cntryl_midge_storage::cloud::CloudEvent::Put {
                    result: cntryl_midge_storage::cloud::CloudOutcome::Ok(()),
                    ..
                }
            )
        {
            let pointer: MetadataPointerForTest =
                cntryl_midge_durability::metadata::codec::decode(4, &data)
                    .expect("decode committed pointer");
            if let Some(generation) = pointer.committed {
                let cloud = cntryl_midge_storage::cloud::CloudStorage::new(
                    self.inner.clone(),
                    self.metadata_prefix.clone(),
                );
                let bodies =
                    crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
                        &cloud,
                        &generation,
                        &cntryl_midge_core::common::OperationDeadline::from_budget(
                            Duration::from_secs(1),
                        ),
                    )
                    .expect("validate selected intent closure");
                if let Some(intent_bytes) =
                    bodies.get(cntryl_midge_durability::metadata::files::INTENT_LOG)
                {
                    if intent_bytes
                        .windows(b"CompactionPublish".len())
                        .any(|window| window == b"CompactionPublish")
                        && !self.saw_compaction_intent.swap(true, Ordering::SeqCst)
                    {
                        self.remote_existed_at_intent_publish
                            .store(self.remote_sst_path.exists(), Ordering::SeqCst);
                    }
                }
            }
        }
        let _ = callback.send(event);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for ObserveIntentBeforeRemoteSstBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for ObserveIntentBeforeRemoteSstBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for ObserveIntentBeforeRemoteSstBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for ObserveIntentBeforeRemoteSstBackend {}

struct BlockingDeleteStorageBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    block_key: String,
    delete_started: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_delete: Arc<AtomicBool>,
}

struct BlockedDeleteReleaseGuard(Arc<AtomicBool>);

impl Drop for BlockedDeleteReleaseGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct ArmedDelayedHeadStorageBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    hold_next_head: AtomicBool,
    held: Arc<HeldHead>,
}

/// One provider reply, held until the test releases it or `limit` passes.
struct HeldHead {
    limit: Duration,
    released: Mutex<bool>,
    changed: Condvar,
    answered: AtomicBool,
}

impl HeldHead {
    fn wait(&self) {
        let released = self.released.lock().unwrap();
        drop(
            self.changed
                .wait_timeout_while(released, self.limit, |released| !*released)
                .unwrap(),
        );
        self.answered.store(true, Ordering::SeqCst);
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

struct CommitThenBlockCatalogCasCallbackBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    arm_catalog_write: AtomicBool,
    arm_mirror_write: AtomicBool,
    retained_callbacks: Mutex<Vec<cntryl_midge_storage::StorageCallback>>,
}

struct DeadlineRecordingDdlBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    registry_head_deadlines: Mutex<Vec<cntryl_midge_core::common::OperationDeadline>>,
    registry_cas_deadlines: Mutex<Vec<cntryl_midge_core::common::OperationDeadline>>,
}

struct DelayedCommitDdlBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    registry_writes_to_delay: AtomicUsize,
    delayed_results: Arc<Mutex<Vec<bool>>>,
    commit_gate: Arc<(Mutex<bool>, Condvar)>,
}

impl DelayedCommitDdlBackend {
    /// Report a timeout for the first `delayed` registry writes, and submit
    /// them only after `release_commit`.
    fn new(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>, delayed: usize) -> Self {
        Self {
            inner,
            registry_writes_to_delay: AtomicUsize::new(delayed),
            delayed_results: Arc::new(Mutex::new(Vec::new())),
            commit_gate: Arc::new((Mutex::new(false), Condvar::new())),
        }
    }

    /// Whether each delayed write was applied, in the order they finished.
    fn delayed_results(&self, expected: usize) -> Vec<bool> {
        let deadline = Instant::now() + Duration::from_mins(1);
        loop {
            let results = self.delayed_results.lock().unwrap().clone();
            if results.len() == expected {
                return results;
            }
            assert!(Instant::now() < deadline, "delayed writes were lost");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn release_commit(&self) {
        let (released, ready) = &*self.commit_gate;
        *released.lock().unwrap() = true;
        ready.notify_all();
    }
}

impl Drop for DelayedCommitDdlBackend {
    fn drop(&mut self) {
        // Also release the provider worker if an earlier test assertion fails.
        self.release_commit();
    }
}

impl DeadlineRecordingDdlBackend {
    fn new(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>) -> Self {
        Self {
            inner,
            registry_head_deadlines: Mutex::new(Vec::new()),
            registry_cas_deadlines: Mutex::new(Vec::new()),
        }
    }
}

impl CommitThenBlockCatalogCasCallbackBackend {
    fn new(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>) -> Self {
        Self {
            inner,
            arm_catalog_write: AtomicBool::new(false),
            arm_mirror_write: AtomicBool::new(false),
            retained_callbacks: Mutex::new(Vec::new()),
        }
    }

    fn arm(&self) {
        self.arm_catalog_write.store(true, Ordering::SeqCst);
    }

    fn arm_mirror(&self) {
        self.arm_mirror_write.store(true, Ordering::SeqCst);
    }
}

impl ArmedDelayedHeadStorageBackend {
    /// Answer the armed HEAD after `delay`.
    fn new(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>, delay: Duration) -> Self {
        Self {
            inner,
            hold_next_head: AtomicBool::new(false),
            held: Arc::new(HeldHead {
                limit: delay,
                released: Mutex::new(false),
                changed: Condvar::new(),
                answered: AtomicBool::new(false),
            }),
        }
    }

    /// Hold the armed HEAD until `release`. A caller that returns before
    /// `answered` did not wait for the provider. An unbounded caller gets its
    /// answer from the limit and fails that check. The limit must stay well
    /// below the storage layer's own 30-second callback timeout, which would
    /// otherwise end the wait first and hide an unbounded caller.
    fn holding(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>) -> Self {
        Self::new(inner, Duration::from_secs(10))
    }

    fn arm(&self) {
        self.hold_next_head.store(true, Ordering::SeqCst);
    }

    fn release(&self) {
        self.held.release();
    }

    fn answered(&self) -> bool {
        self.held.answered.load(Ordering::SeqCst)
    }
}

impl Drop for ArmedDelayedHeadStorageBackend {
    fn drop(&mut self) {
        self.held.release();
    }
}

impl cntryl_midge_storage::StorageBackend for ArmedDelayedHeadStorageBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if self.hold_next_head.swap(false, Ordering::SeqCst) {
            let inner = Arc::clone(&self.inner);
            let held = Arc::clone(&self.held);
            std::thread::spawn(move || {
                held.wait();
                inner.submit_range_head_request(request, callback);
            });
        } else {
            self.inner.submit_range_head_request(request, callback);
        }
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if self.hold_next_head.swap(false, Ordering::SeqCst) {
            let inner = Arc::clone(&self.inner);
            let held = Arc::clone(&self.held);
            std::thread::spawn(move || {
                held.wait();
                inner.submit_head_request(request, callback);
            });
        } else {
            self.inner.submit_head_request(request, callback);
        }
    }

    cntryl_midge_storage::forward_storage_backend!(
    inner;
    submit_write_request, submit_delete_request, submit_metadata_read_request,





    );
}

impl cntryl_midge_storage::StorageBackend for CommitThenBlockCatalogCasCallbackBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_range_head_request(request, callback);
    }

    fn submit_metadata_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::MetadataReadCallback,
    ) {
        self.inner.submit_metadata_read_request(request, callback);
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_head_request(request, callback);
    }

    fn submit_delete_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_delete_request(request, callback);
    }

    fn submit_write_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        data: Vec<u8>,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        let lose_answer = (request.key == cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY
            && self.arm_catalog_write.swap(false, Ordering::SeqCst))
            || (request.key == cntryl_midge_durability::wal::cloud_catalog::MIRROR_OBJECT_KEY
                && self.arm_mirror_write.swap(false, Ordering::SeqCst));
        if lose_answer {
            let (inner_tx, inner_rx) = std::sync::mpsc::channel();
            self.inner.submit_write_request(request, data, inner_tx);
            let event = inner_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("catalog CAS fixture completion");
            if matches!(
                event,
                cntryl_midge_storage::StorageEvent::WriteComplete {
                    result: cntryl_midge_storage::StorageOutcome::Ok(()),
                    ..
                }
            ) {
                self.retained_callbacks
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(callback);
                return;
            }
            let _ = callback.send(event);
            return;
        }
        self.inner.submit_write_request(request, data, callback);
    }
}

impl cntryl_midge_storage::StorageBackend for DeadlineRecordingDdlBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_range_head_request(request, callback);
    }

    fn submit_metadata_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::MetadataReadCallback,
    ) {
        self.inner.submit_metadata_read_request(request, callback);
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if request.key == crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY {
            self.registry_head_deadlines
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(request.deadline);
        }
        self.inner.submit_head_request(request, callback);
    }

    fn submit_delete_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_delete_request(request, callback);
    }

    fn submit_write_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        data: Vec<u8>,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if request.key == crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY {
            self.registry_cas_deadlines
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(request.deadline);
            let _ = callback.send(cntryl_midge_storage::StorageEvent::WriteComplete {
                key: request.key,
                result: cntryl_midge_storage::StorageOutcome::Err(
                    cntryl_midge_storage::storage_timeout_error(
                        "remote request timed out before mutation",
                    ),
                ),
            });
            return;
        }
        self.inner.submit_write_request(request, data, callback);
    }
}

impl cntryl_midge_storage::StorageBackend for DelayedCommitDdlBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_range_head_request(request, callback);
    }

    fn submit_metadata_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::MetadataReadCallback,
    ) {
        self.inner.submit_metadata_read_request(request, callback);
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_head_request(request, callback);
    }

    fn submit_delete_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_delete_request(request, callback);
    }

    fn submit_write_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        data: Vec<u8>,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if request.key == crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY
            && self
                .registry_writes_to_delay
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            let timeout = request.remaining_timeout();
            let key = request.key.clone();
            let inner = Arc::clone(&self.inner);
            let delayed_results = Arc::clone(&self.delayed_results);
            let commit_gate = Arc::clone(&self.commit_gate);
            std::thread::spawn(move || {
                let (released, ready) = &*commit_gate;
                drop(
                    ready
                        .wait_while(released.lock().unwrap(), |released| !*released)
                        .unwrap(),
                );
                // This fixture models a provider mutation already admitted
                // before the caller's timeout, with no cancellation guarantee.
                let mut request = request;
                request.deadline = cntryl_midge_core::common::OperationDeadline::unbounded();
                let (tx, rx) = std::sync::mpsc::channel();
                inner.submit_write_request(request, data, tx);
                let committed = matches!(
                    rx.recv(),
                    Ok(cntryl_midge_storage::StorageEvent::WriteComplete {
                        result: cntryl_midge_storage::StorageOutcome::Ok(()),
                        ..
                    })
                );
                delayed_results.lock().unwrap().push(committed);
            });
            let _ = callback.send(cntryl_midge_storage::StorageEvent::WriteComplete {
                key,
                result: cntryl_midge_storage::StorageOutcome::Err(
                    cntryl_midge_storage::storage_timeout_error(format!(
                        "remote request timed out after submission (budget {timeout:?})"
                    )),
                ),
            });
            return;
        }
        self.inner.submit_write_request(request, data, callback);
    }
}

impl BlockingDeleteStorageBackend {
    fn new(
        inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
        block_key: String,
        delete_started: std::sync::mpsc::Sender<()>,
        release_delete: Arc<AtomicBool>,
    ) -> Self {
        Self {
            inner,
            block_key,
            delete_started: Mutex::new(Some(delete_started)),
            release_delete,
        }
    }

    fn block_matching_delete(&self, key: &str) {
        if key != self.block_key {
            return;
        }
        if let Ok(mut started) = self.delete_started.lock() {
            if let Some(tx) = started.take() {
                let _ = tx.send(());
            }
        }
        while !self.release_delete.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl cntryl_midge_storage::StorageBackend for BlockingDeleteStorageBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_range_head_request(request, callback);
    }

    fn submit_metadata_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::MetadataReadCallback,
    ) {
        self.inner.submit_metadata_read_request(request, callback);
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_head_request(request, callback);
    }

    cntryl_midge_storage::forward_storage_backend!(
        inner;
        submit_write_request,




    );

    fn submit_delete_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.block_matching_delete(&request.key);
        self.inner.submit_delete_request(request, callback);
    }
}

struct FailOnceDeleteStorageBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    fail_key: String,
    failed: AtomicBool,
    delete_attempts: AtomicUsize,
}

impl FailOnceDeleteStorageBackend {
    fn new(inner: Arc<cntryl_midge_storage::filesystem::FileSystem>, fail_key: String) -> Self {
        Self {
            inner,
            fail_key,
            failed: AtomicBool::new(false),
            delete_attempts: AtomicUsize::new(0),
        }
    }

    fn delete_attempts(&self) -> usize {
        self.delete_attempts.load(Ordering::SeqCst)
    }

    fn should_fail_delete(&self, key: &str) -> bool {
        self.delete_attempts.fetch_add(1, Ordering::SeqCst);
        key == self.fail_key && !self.failed.swap(true, Ordering::SeqCst)
    }
}

impl cntryl_midge_storage::StorageBackend for FailOnceDeleteStorageBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_range_head_request(request, callback);
    }

    fn submit_metadata_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::MetadataReadCallback,
    ) {
        self.inner.submit_metadata_read_request(request, callback);
    }

    fn submit_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        self.inner.submit_head_request(request, callback);
    }

    cntryl_midge_storage::forward_storage_backend!(
        inner;
        submit_write_request,




    );

    fn submit_delete_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if self.should_fail_delete(&request.key) {
            let _ = callback.send(cntryl_midge_storage::StorageEvent::DeleteComplete {
                key: request.key,
                result: cntryl_midge_storage::StorageOutcome::Err(
                    "injected first cloud WAL delete failure".to_string().into(),
                ),
            });
            return;
        }
        self.inner.submit_delete_request(request, callback);
    }
}

fn seal_segment_for_test(el: &mut EventLoop) -> cntryl_midge_core::common::MidgeResult<(u64, u64)> {
    let (seg_id, max_sequence) = seal_segment_without_remote_proof_for_test(el)?;
    if let Some(storage) = el.actors.cloud_coordinator.hybrid_storage.as_ref() {
        let local_path = el
            .state
            .host_wal_dir()
            .join(cntryl_midge_durability::wal::segment_file_name(seg_id));
        cloud_persistence(storage)
            .publish_remote_wal_segment(
                seg_id,
                max_sequence,
                &cntryl_midge_core::io::FsLocation::host_file(&local_path),
                el.state.writer_epoch,
                &cntryl_midge_core::common::OperationDeadline::unbounded(),
            )
            .expect("publish remote WAL for test CloudAck");
    }
    Ok((seg_id, max_sequence))
}

fn seal_segment_without_remote_proof_for_test(
    el: &mut EventLoop,
) -> cntryl_midge_core::common::MidgeResult<(u64, u64)> {
    let (seg_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    copy_local_segment_to_remote_wal_for_test(el, seg_id);
    Ok((seg_id, max_sequence))
}

/// Seal a segment whose upload reports success but whose readback finds no
/// object, so the runtime backlog takes the segment back for a fresh upload.
fn seal_segment_owned_by_runtime_backlog_for_test(
    el: &mut EventLoop,
) -> cntryl_midge_core::common::MidgeResult<(u64, u64)> {
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    el.routing.runtime_response_timeout = Duration::from_secs(5);
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "a failed readback must hand the upload back to the runtime"
    );
    Ok((segment_id, max_sequence))
}

fn progress_cloud_seal_until_inflight(
    el: &mut EventLoop,
    sequence: u64,
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(segment_id) = el
            .pipeline
            .durability
            .inflight_segment_for_sequence(sequence)
        {
            return Ok(segment_id);
        }
        if Instant::now() >= deadline {
            return Err(cntryl_midge_core::common::MidgeError::Timeout(format!(
                "CloudAsync seal did not register sequence {sequence} in-flight"
            )));
        }
        el.progress_cloud_seal();
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn progress_cloud_seal_with_waiters_until_inflight(
    el: &mut EventLoop,
    sequence: u64,
    expected_waiter_ids: &[u64],
    expected_deferred_ids: &[u64],
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut expected_waiter_ids = expected_waiter_ids.to_vec();
    expected_waiter_ids.sort_unstable();
    let mut expected_deferred_ids = expected_deferred_ids.to_vec();
    expected_deferred_ids.sort_unstable();
    let mut progress_step = 0;
    loop {
        let mut pending_waiter_ids = el.pending_cloud_seal_waiter_request_ids();
        let mut deferred_ids = el.deferred_wal_request_ids();
        deferred_ids.sort_unstable();
        assert_eq!(
            deferred_ids, expected_deferred_ids,
            "deferred request IDs changed before progress step {progress_step}"
        );
        if !pending_waiter_ids.is_empty() {
            pending_waiter_ids.sort_unstable();
            assert_eq!(
                pending_waiter_ids, expected_waiter_ids,
                "pending seal waiter IDs changed before progress step {progress_step}"
            );
        }
        if let Some(segment_id) = el
            .pipeline
            .durability
            .inflight_segment_for_sequence(sequence)
        {
            let mut registered_waiter_ids = el
                .pipeline
                .durability
                .cloud_durability_request_ids_at(segment_id);
            registered_waiter_ids.sort_unstable();
            assert_eq!(registered_waiter_ids, expected_waiter_ids);
            assert_eq!(deferred_ids, expected_deferred_ids);
            return Ok(segment_id);
        }
        if Instant::now() >= deadline {
            return Err(cntryl_midge_core::common::MidgeError::Timeout(format!(
                "CloudAsync seal did not register sequence {sequence} in-flight"
            )));
        }
        if pending_waiter_ids.is_empty() {
            return Err(cntryl_midge_core::common::MidgeError::Internal(format!(
                "pending CloudAsync seal disappeared before sequence {sequence} became in-flight"
            )));
        }
        el.progress_cloud_seal();
        progress_step += 1;
        let mut pending_waiter_ids = el.pending_cloud_seal_waiter_request_ids();
        let mut deferred_ids = el.deferred_wal_request_ids();
        deferred_ids.sort_unstable();
        assert_eq!(
            deferred_ids, expected_deferred_ids,
            "deferred request IDs changed after progress step {progress_step}"
        );
        if !pending_waiter_ids.is_empty() {
            pending_waiter_ids.sort_unstable();
            assert_eq!(
                pending_waiter_ids, expected_waiter_ids,
                "pending seal waiter IDs changed after progress step {progress_step}"
            );
        }
        if let Some(segment_id) = el
            .pipeline
            .durability
            .inflight_segment_for_sequence(sequence)
        {
            let mut registered_waiter_ids = el
                .pipeline
                .durability
                .cloud_durability_request_ids_at(segment_id);
            registered_waiter_ids.sort_unstable();
            assert_eq!(
                registered_waiter_ids, expected_waiter_ids,
                "seal waiter IDs were not transferred at progress step {progress_step}"
            );
            assert_eq!(deferred_ids, expected_deferred_ids);
            return Ok(segment_id);
        }
        if pending_waiter_ids.is_empty() {
            return Err(cntryl_midge_core::common::MidgeError::Internal(format!(
                "pending CloudAsync seal disappeared after progress step {progress_step} before sequence {sequence} became in-flight"
            )));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn assert_cloud_seal_waiting_for_durability(el: &EventLoop, sequence: u64) {
    assert!(el.pipeline.pending_cloud_seal.is_some());
    assert!(
        el.state.wal.pending_writes > 0 || el.state.wal.frontiers.local_durable() < sequence,
        "the second request must still take the pending-seal admission path"
    );
    assert!(el
        .pipeline
        .durability
        .inflight_segment_for_sequence(sequence)
        .is_none());
}

#[test]
fn should_notify_all_waiters_given_multiple_seal_requests_for_same_cloud_segment(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let first_id = 18_101;
    let second_id = 18_102;
    let first_rx = el.routing.router.register(first_id, "TestRequest");
    let second_rx = el.routing.router.register(second_id, "TestRequest");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;

    // Act
    for request_id in [first_id, second_id] {
        assert_eq!(
            el.handle_runtime_msg(
                RuntimeMsg::SealWalForCloud {
                    request_id,
                    sequence,
                    wait_for_ack: true,
                },
                &msg_rx,
            ),
            super::super::HandleOutcome::Continue
        );
    }
    assert!(matches!(
        second_rx.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));
    assert_cloud_seal_waiting_for_durability(&el, sequence);
    let pending_ids = el.pending_cloud_seal_waiter_request_ids();
    let deferred_ids = el.deferred_wal_request_ids();
    let mut accounted_ids = pending_ids.clone();
    accounted_ids.extend(deferred_ids.iter().copied());
    accounted_ids.sort_unstable();
    assert_eq!(
        accounted_ids,
        [first_id, second_id],
        "the second accepted request must remain represented while the seal is pending"
    );
    assert_eq!(pending_ids, [first_id]);
    assert_eq!(deferred_ids, [second_id]);
    let segment_id = progress_cloud_seal_with_waiters_until_inflight(
        &mut el,
        sequence,
        &[first_id],
        &[second_id],
    )?;
    assert_eq!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id),
        [first_id]
    );
    el.progress_wal_pipeline();
    assert_eq!(
        el.process_pending_message(&msg_rx),
        Some(super::super::HandleOutcome::Continue)
    );
    assert_eq!(el.deferred_wal_request_ids(), Vec::<u64>::new());
    let mut waiter_ids = el
        .pipeline
        .durability
        .cloud_durability_request_ids_at(segment_id);
    waiter_ids.sort_unstable();
    assert_eq!(waiter_ids, [first_id, second_id]);
    assert!(matches!(
        second_rx.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence: sequence,
    });

    // Assert
    for (request_id, receiver) in [(first_id, first_rx), (second_id, second_rx)] {
        assert!(matches!(
            receiver
                .recv_timeout(Duration::from_secs(5))
                .expect("cloud durability response"),
            RuntimeResponse::Ok { request_id: actual } if actual == request_id
        ));
    }
    let metrics_id = 18_103;
    let metrics_rx = el.routing.router.register(metrics_id, "TestRequest");
    el.handle_runtime_msg(
        RuntimeMsg::GetRuntimeMetrics {
            request_id: metrics_id,
        },
        &msg_rx,
    );
    let RuntimeResponse::RuntimeMetricsSnapshot { snapshot, .. } = metrics_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("runtime metrics response")
    else {
        panic!("unexpected runtime metrics response");
    };
    assert_eq!(snapshot.durability_waiters_fanned_out_total, 2);
    Ok(())
}

fn remote_wal_path_for_test(el: &EventLoop, segment_id: u64) -> PathBuf {
    el.state
        .db_path
        .join("cloud_store")
        .join(cntryl_midge_durability::wal::segment_object_key(
            segment_id,
            el.state.writer_epoch,
        ))
}

fn remote_sst_path_for_test(el: &EventLoop, sst_name: &str) -> PathBuf {
    el.state
        .db_path
        .join("cloud_store")
        .join("sst")
        .join(sst_name)
}

fn write_test_file(path: PathBuf, data: &[u8]) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create test file parent");
    }
    std::fs::write(path, data).expect("write test file");
}

fn copy_local_segment_to_remote_wal_for_test(el: &EventLoop, segment_id: u64) {
    let local_path = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let remote_path = remote_wal_path_for_test(el, segment_id);
    if let Some(parent) = remote_path.parent() {
        std::fs::create_dir_all(parent).expect("create remote WAL parent");
    }
    std::fs::copy(&local_path, &remote_path).unwrap_or_else(|error| {
        panic!(
            "copy local WAL '{}' to remote WAL '{}': {error}",
            local_path.display(),
            remote_path.display()
        )
    });
}

/// Seal `body`, bare frames, as segment `segment_id` the way a writer does
/// and publish the sealed file as its authoritative remote copy: the ledger
/// rotates to `segment_id`, the body follows its header, and the seal leaves
/// `segment_id` sealed at the log start with `segment_id + 1` open.
fn seal_and_publish_for_test(el: &mut EventLoop, segment_id: u64, max_sequence: u64, body: &[u8]) {
    crate::runtime::wal_history::fixture::rotate_to(&mut el.state.wal.history, segment_id)
        .expect("rotate the WAL ledger to the candidate segment");
    let local_path = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let mut sealed = std::fs::read(&local_path).expect("read the open candidate segment");
    sealed.extend_from_slice(body);
    write_test_file(local_path.clone(), &sealed);
    crate::runtime::wal_history::fixture::seal_through(&mut el.state.wal.history, segment_id)
        .expect("seal the WAL ledger through the candidate segment");
    let sealed = std::fs::read(&local_path).expect("read the sealed candidate segment");
    write_test_file(remote_wal_path_for_test(el, segment_id), &sealed);
    if let Some(storage) = el.actors.cloud_coordinator.hybrid_storage.as_ref() {
        let prev = cntryl_midge_durability::wal::format::SegmentHeader::decode(&sealed)
            .expect("the sealed candidate's header")
            .prev;
        anchor_catalog_for_test(el, prev);
        cloud_persistence(storage)
            .publish_remote_wal_segment(
                segment_id,
                max_sequence,
                &cntryl_midge_core::io::FsLocation::host_file(&local_path),
                el.state.writer_epoch,
                &cntryl_midge_core::common::OperationDeadline::unbounded(),
            )
            .expect("publish authoritative remote WAL for test");
    }
}

/// Make the catalog, while it publishes nothing, continue from `prev` as if
/// a writer had published and retired every segment through it (#844):
/// ledger fixtures seal empty segments, which no writer publishes, so a
/// candidate's predecessor never reaches the catalog.
fn anchor_catalog_for_test(el: &EventLoop, prev: cntryl_midge_durability::wal::format::ChainLink) {
    let storage = el.actors.cloud_coordinator.hybrid_storage.as_ref().unwrap();
    let retired_by = if prev == cntryl_midge_durability::wal::format::ChainLink::GENESIS {
        cntryl_midge_durability::lease::SharedGenerationId::NONE
    } else {
        match el
            .authority
            .fencing
            .leader_store
            .as_ref()
            .expect("shared fixture authority")
            .read_committed_metadata(Duration::from_secs(5))
            .expect("read the committed fixture generation")
        {
            cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => {
                generation.id
            }
            head => panic!("retired fixture prefix requires committed metadata, got {head:?}"),
        }
    };
    for key in [
        cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY,
        cntryl_midge_durability::wal::cloud_catalog::MIRROR_OBJECT_KEY,
    ] {
        let Some(proof) = storage
            .remote_object_proof_optional(key)
            .expect("read the test WAL catalog")
        else {
            continue;
        };
        let mut json: serde_json::Value =
            serde_json::from_slice(proof.bytes()).expect("catalog JSON");
        if json["segments"]
            .as_array()
            .is_some_and(|entries| !entries.is_empty())
        {
            continue;
        }
        let next = json["next_segment_id"]
            .as_u64()
            .unwrap_or(1)
            .max(prev.id + 1);
        json["anchor"] = serde_json::to_value(prev).expect("encode the anchor");
        json["retired_by"] =
            serde_json::to_value(retired_by).expect("encode retirement generation");
        json["next_segment_id"] = serde_json::json!(next);
        let catalog: cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog =
            serde_json::from_value(json).expect("an anchored catalog");
        storage
            .compare_exchange_remote_object(
                key,
                Some(proof.metadata()),
                catalog.encode().expect("a valid anchored catalog"),
            )
            .expect("anchor the test WAL catalog");
    }
}

fn seed_cloud_prune_candidate(el: &mut EventLoop, segment_id: u64, max_sequence: u64) {
    let record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        Bytes::from_static(b"prune-candidate"),
        Some(Bytes::from_static(b"value")),
        max_sequence,
    );
    seed_cloud_prune_candidate_with_records(el, segment_id, max_sequence, vec![record]);
}

fn seed_cloud_prune_candidate_with_records(
    el: &mut EventLoop,
    segment_id: u64,
    max_sequence: u64,
    records: Vec<cntryl_midge_durability::wal::WalRecord>,
) {
    el.actors
        .cloud_coordinator
        .cloud_wal
        .acknowledge_for_test(segment_id, max_sequence);
    let mut bytes = Vec::new();
    for record in records {
        let payload = cntryl_midge_durability::wal::encoding::encode(&record)
            .expect("encode test WAL record");
        cntryl_midge_durability::wal::frame::append_frame(&mut bytes, &payload)
            .expect("append test WAL frame");
    }
    seal_and_publish_for_test(el, segment_id, max_sequence, &bytes);
}

fn add_manifest_sst_meta_for_test(
    el: &mut EventLoop,
    sst_name: &str,
    cf_id: u32,
    key: &[u8],
    smallest_seq: u64,
    largest_seq: u64,
) {
    let bytes = valid_sst_bytes_for_test(key, b"value", largest_seq);
    el.state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: sst_name.to_string(),
            level: 0,
            size_bytes: bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id,
            smallest_key: Some(key.to_vec()),
            largest_key: Some(key.to_vec()),
            smallest_seq: Some(smallest_seq),
            largest_seq: Some(largest_seq),
            ..Default::default()
        });
    write_test_file(remote_sst_path_for_test(el, sst_name), &bytes);
}

fn valid_sst_bytes_for_test(key: &[u8], value: &[u8], seq: u64) -> Vec<u8> {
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

fn valid_point_tombstone_sst_bytes_for_test(key: &[u8], seq: u64) -> Vec<u8> {
    use cntryl_midge_table::sst::SstFactory;

    let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(
        Arc::new(cntryl_midge_core::io::MockFs::new()),
        4096,
    );
    let mut writer = factory.create().expect("create test SST writer");
    writer
        .add_with_meta(
            key,
            None,
            seq,
            cntryl_midge_core::types::EntryType::Delete,
            None,
        )
        .expect("add point tombstone test SST entry");
    writer.finish_bytes().expect("finish test SST bytes")
}

/// Add an SST holding every version of `prune-candidate` in `sequences`.
fn add_valid_versions_manifest_sst_for_test(
    el: &mut EventLoop,
    sst_name: &str,
    sequences: std::ops::RangeInclusive<u64>,
) {
    use cntryl_midge_table::sst::SstFactory;

    let factory = cntryl_midge_table::sst::FsSstFactoryIo::new(
        Arc::new(cntryl_midge_core::io::MockFs::new()),
        4096,
    );
    let mut writer = factory.create().expect("create test SST writer");
    for sequence in sequences.clone().rev() {
        writer
            .add_with_meta(
                b"prune-candidate",
                Some(b"value"),
                sequence,
                EntryType::Put,
                None,
            )
            .expect("add test SST version");
    }
    let bytes = writer.finish_bytes().expect("finish test SST bytes");
    el.state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: sst_name.to_string(),
            level: 0,
            size_bytes: bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id: 0,
            smallest_key: Some(b"prune-candidate".to_vec()),
            largest_key: Some(b"prune-candidate".to_vec()),
            smallest_seq: Some(*sequences.start()),
            largest_seq: Some(*sequences.end()),
            key_bounds_complete: true,
            earliest_expiration_millis: None,
            ..Default::default()
        });
    write_test_file(remote_sst_path_for_test(el, sst_name), &bytes);
}

fn add_valid_manifest_sst_for_test(
    el: &mut EventLoop,
    sst_name: &str,
    max_sequence: u64,
) -> Vec<u8> {
    let bytes = valid_sst_bytes_for_test(b"prune-candidate", b"value", max_sequence);
    el.state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: sst_name.to_string(),
            level: 0,
            size_bytes: bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id: 0,
            smallest_key: Some(b"prune-candidate".to_vec()),
            largest_key: Some(b"prune-candidate".to_vec()),
            smallest_seq: Some(max_sequence),
            largest_seq: Some(max_sequence),
            key_bounds_complete: true,
            earliest_expiration_millis: None,
            ..Default::default()
        });
    write_test_file(remote_sst_path_for_test(el, sst_name), &bytes);
    publish_test_flush_frontier(el, 0, max_sequence);
    bytes
}

fn add_valid_point_tombstone_manifest_sst_for_test(
    el: &mut EventLoop,
    sst_name: &str,
    key: &[u8],
    seq: u64,
) -> Vec<u8> {
    let bytes = valid_point_tombstone_sst_bytes_for_test(key, seq);
    el.state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: sst_name.to_string(),
            level: 0,
            size_bytes: bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(&bytes)),
            cf_id: 0,
            smallest_key: Some(key.to_vec()),
            largest_key: Some(key.to_vec()),
            smallest_seq: Some(seq),
            largest_seq: Some(seq),
            ..Default::default()
        });
    write_test_file(remote_sst_path_for_test(el, sst_name), &bytes);
    bytes
}

/// Runs the next cleanup without the wait that follows a failed one.
fn retry_cleanup_now_for_test(el: &mut EventLoop) {
    el.actors
        .cloud_coordinator
        .cloud_wal
        .expedite_catalog_retirement_retry();
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(el);
}

fn drain_prune_completion_for_test(el: &mut EventLoop) {
    let deadline = Instant::now() + Duration::from_mins(2);
    while Instant::now() < deadline {
        el.tick_hybrid_storage();
        el.drain_hybrid_storage_events();
        if el.actors.cloud_coordinator.cloud_wal.prunes().len() == 0
            && el.actors.cloud_coordinator.cloud_wal_prune_worker.is_none()
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!(
        "cloud WAL prune did not settle: worker_active={}, inflight={:?}",
        el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some(),
        el.actors.cloud_coordinator.cloud_wal.prunes()
    );
}

fn register_manual_compaction_waiter_for_test(
    el: &mut EventLoop,
    request_id: u64,
) -> crossbeam::channel::Receiver<RuntimeResponse> {
    let response = el.routing.router.register(request_id, "CompactAll");
    el.state.pending_compaction_waits.insert(
        request_id,
        el.routing
            .router
            .request_deadline(request_id, el.routing.runtime_response_timeout)
            .expect("registered manual compaction caller deadline"),
    );
    response
}

fn put_cloud_metadata_for_test(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    file_name: &str,
    data: Vec<u8>,
) {
    let key = cntryl_midge_core::cloud_layout::CloudObjectLayout::metadata_key(file_name);
    let (tx, rx) = std::sync::mpsc::channel();
    cloud.submit_put(&key, data, vec![], tx);
    match rx.recv_timeout(Duration::from_secs(1)) {
        Ok(cntryl_midge_storage::cloud::CloudEvent::Put {
            result: cntryl_midge_storage::cloud::CloudOutcome::Ok(()),
            ..
        }) => {}
        other => panic!("metadata put for '{key}' failed: {other:?}"),
    }
}

fn attach_provider_metadata_lease(
    el: &mut EventLoop,
    cloud: Arc<cntryl_midge_storage::cloud::CloudStorage>,
    prefix: &str,
) -> Arc<cntryl_midge_durability::lease::CloudStorageLease> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .expect("persist local manifest before cloud metadata publication");
    let lease = Arc::new(
        cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
            cntryl_midge_durability::lease::CloudLeaseConfig {
                bucket: "test".to_string(),
                prefix: prefix.to_string(),
            },
            el.state.db_path.clone(),
            Arc::clone(&cloud),
        ),
    );
    Arc::clone(&lease)
        .try_acquire()
        .expect("acquire provider-backed metadata lease");
    el.authority.fencing.writer_epoch = lease.epoch();
    el.authority.fencing.leader_holder_id = Some(lease.holder_id());
    el.authority.fencing.leader_store = lease.get_leader_store();
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(cloud);
    if let Some(storage) = el.actors.cloud_coordinator.hybrid_storage.clone() {
        // Rebind the physical retirement reader to this fixture's newly
        // attached metadata authority, as production construction does.
        el.set_hybrid_storage(storage);
    }
    lease
}

fn get_cloud_metadata_for_test(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    file_name: &str,
) -> Vec<u8> {
    let key = cntryl_midge_core::cloud_layout::CloudObjectLayout::metadata_key(file_name);
    let (tx, rx) = std::sync::mpsc::channel();
    cloud.submit_get(&key, tx);
    match rx.recv_timeout(Duration::from_secs(1)) {
        Ok(cntryl_midge_storage::cloud::CloudEvent::Get {
            result: cntryl_midge_storage::cloud::CloudOutcome::Ok(data),
            ..
        }) => data,
        other => panic!("metadata get for '{key}' failed: {other:?}"),
    }
}

fn publish_retired_sst_for_gc_test(
    el: &mut EventLoop,
    name: &str,
    bytes: &[u8],
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Deletion fixtures need the original durable identity and retirement
    // horizon, just as a real compaction/reclamation publishes before GC.
    let file = cntryl_midge_durability::metadata::FileMeta {
        name: name.into(),
        size_bytes: bytes.len() as u64,
        content_crc32c: Some(crc32c::crc32c(bytes)),
        ..cntryl_midge_durability::metadata::FileMeta::default()
    };
    let edit = cntryl_midge_durability::metadata::ManifestEdit::Batch(vec![
        cntryl_midge_durability::metadata::ManifestEdit::AddSst(file),
        cntryl_midge_durability::metadata::ManifestEdit::RemoveSst { name: name.into() },
    ]);
    let id = el.state.manifest_store.append_for(
        cntryl_midge_durability::metadata::accounting::Origin::Administration,
        &edit,
    )?;
    el.state.manifest.apply_edit(&edit)?;
    el.state.manifest.note_applied_journal_edit(id);
    el.mirror_metadata_to_authoritative_cloud()
}

fn get_committed_cloud_metadata_for_test(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    lease: &cntryl_midge_durability::lease::CloudStorageLease,
    file_name: &str,
) -> Vec<u8> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    let leader_store = lease.get_leader_store().expect("provider leader store");
    let generation = match leader_store
        .read_committed_metadata(Duration::from_secs(1))
        .expect("read committed metadata pointer")
    {
        cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => generation,
        head => panic!("expected committed metadata generation, got {head:?}"),
    };
    crate::runtime::hybrid_persistence::read_committed_metadata_bodies_within(
        cloud,
        &generation,
        &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(1)),
    )
    .expect("validate committed metadata closure")
    .remove(file_name)
    .unwrap_or_else(|| panic!("committed generation omits '{file_name}'"))
}

fn is_cloud_manifest_key_for_test(key: &str) -> bool {
    key.starts_with("manifest/") || key.contains("/manifest/")
}

fn put_all_cloud_metadata_for_test(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    db_path: &Path,
) {
    for file_name in cntryl_midge_durability::metadata::files::CLOUD_MIRRORED {
        let local_path = db_path.join(file_name);
        if !local_path.exists() {
            continue;
        }
        let data = std::fs::read(&local_path).expect("read local metadata");
        put_cloud_metadata_for_test(cloud, file_name, data);
    }
}

/// Accepts every metadata read and never answers one.
struct UnansweredMetadataBackend {
    inner: cntryl_midge_storage::cloud::MockCloudBackend,
    retained_callbacks: Mutex<Vec<cntryl_midge_storage::cloud::CloudCallback>>,
}

struct BudgetConsumingMetadataProofBackend {
    inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
    first_get_delay: Duration,
    get_calls: AtomicUsize,
    retained_callbacks: Mutex<Vec<cntryl_midge_storage::cloud::CloudCallback>>,
}

struct ProviderTimeoutMetadataBackend {
    inner: cntryl_midge_storage::cloud::MockCloudBackend,
}

impl ProviderTimeoutMetadataBackend {
    fn new() -> Self {
        Self {
            inner: cntryl_midge_storage::cloud::MockCloudBackend::new(),
        }
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for ProviderTimeoutMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_with_metadata);

    fn submit_get(&self, key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        if !is_cloud_manifest_key_for_test(key) {
            self.inner.submit_get(key, callback);
            return;
        }
        let _ = callback.send(cntryl_midge_storage::cloud::CloudEvent::Get {
            key: key.to_string(),
            result: cntryl_midge_storage::cloud::CloudOutcome::Err(
                cntryl_midge_storage::cloud::CloudError::Timeout(
                    "request timed out after 30 ms".to_string(),
                ),
            ),
        });
    }

    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for ProviderTimeoutMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for ProviderTimeoutMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for ProviderTimeoutMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for ProviderTimeoutMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for ProviderTimeoutMetadataBackend {}

impl BudgetConsumingMetadataProofBackend {
    fn new(
        inner: Arc<cntryl_midge_storage::cloud::MockCloudBackend>,
        first_get_delay: Duration,
    ) -> Self {
        Self {
            inner,
            first_get_delay,
            get_calls: AtomicUsize::new(0),
            retained_callbacks: Mutex::new(Vec::new()),
        }
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for BudgetConsumingMetadataProofBackend {
    fn submit_get_with_metadata(
        &self,
        key: &str,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if self.get_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let inner = Arc::clone(&self.inner);
            let key = key.to_string();
            let delay = self.first_get_delay;
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                inner.submit_get_with_metadata(&key, callback);
            });
        } else {
            self.retained_callbacks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(callback);
        }
    }

    fn submit_get(&self, key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        if self.get_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let inner = Arc::clone(&self.inner);
            let key = key.to_string();
            let delay = self.first_get_delay;
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                inner.submit_get(&key, callback);
            });
        } else {
            self.inner.submit_get(key, callback);
        }
    }

    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for BudgetConsumingMetadataProofBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for BudgetConsumingMetadataProofBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for BudgetConsumingMetadataProofBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for BudgetConsumingMetadataProofBackend {
    fn submit_head(&self, _key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        self.retained_callbacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(callback);
    }
}

impl cntryl_midge_storage::cloud::CloudBackend for BudgetConsumingMetadataProofBackend {}

impl UnansweredMetadataBackend {
    fn new() -> Self {
        Self {
            inner: cntryl_midge_storage::cloud::MockCloudBackend::new(),
            retained_callbacks: Mutex::new(Vec::new()),
        }
    }

    /// Dropping the callback would count as an answer.
    fn retain(&self, callback: cntryl_midge_storage::cloud::CloudCallback) {
        self.retained_callbacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(callback);
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for UnansweredMetadataBackend {
    fn submit_get_with_metadata(
        &self,
        _key: &str,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        self.retain(callback);
    }

    fn submit_get(&self, _key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        self.retain(callback);
    }

    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for UnansweredMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_put);
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for UnansweredMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for UnansweredMetadataBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for UnansweredMetadataBackend {
    fn submit_head(&self, _key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        self.retain(callback);
    }
}

impl cntryl_midge_storage::cloud::CloudBackend for UnansweredMetadataBackend {}

struct AdvanceCommittedPointerBeforeCasBackend {
    inner: cntryl_midge_storage::cloud::MockCloudBackend,
    advanced_generation: Mutex<Option<cntryl_midge_durability::lease::CloudMetadataGeneration>>,
    advanced: AtomicBool,
}

impl AdvanceCommittedPointerBeforeCasBackend {
    fn new() -> Self {
        Self {
            inner: cntryl_midge_storage::cloud::MockCloudBackend::new(),
            advanced_generation: Mutex::new(None),
            advanced: AtomicBool::new(false),
        }
    }

    fn advance_before_next_pointer_commit(
        &self,
        generation: cntryl_midge_durability::lease::CloudMetadataGeneration,
    ) {
        *self
            .advanced_generation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(generation);
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for AdvanceCommittedPointerBeforeCasBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_get_with_metadata, submit_get, submit_get_range, submit_get_range_with_identity);
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for AdvanceCommittedPointerBeforeCasBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        let is_pointer_cas = key.ends_with("metadata/committed-pointer.v1")
            && headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("if-match"));
        let competing_generation = if is_pointer_cas {
            self.advanced_generation
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        } else {
            None
        };
        if let Some(generation) = competing_generation {
            let mut candidate: MetadataPointerForTest =
                cntryl_midge_durability::metadata::codec::decode(4, &data)
                    .expect("decode candidate pointer");
            candidate.committed = Some(generation);
            let advanced = cntryl_midge_durability::metadata::codec::encode(4, &candidate)
                .expect("encode advanced pointer");
            let (tx, rx) = std::sync::mpsc::channel();
            self.inner.submit_put(key, advanced, headers.clone(), tx);
            match rx.recv_timeout(Duration::from_secs(1)) {
                Ok(cntryl_midge_storage::cloud::CloudEvent::Put {
                    result: cntryl_midge_storage::cloud::CloudOutcome::Ok(()),
                    ..
                }) => {}
                other => panic!("advance committed pointer before CAS failed: {other:?}"),
            }
            self.advanced.store(true, Ordering::SeqCst);
        }
        self.inner.submit_put(key, data, headers, callback);
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability
    for AdvanceCommittedPointerBeforeCasBackend
{
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_delete);
}

impl cntryl_midge_storage::cloud::CloudListCapability for AdvanceCommittedPointerBeforeCasBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_list);
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for AdvanceCommittedPointerBeforeCasBackend {
    cntryl_midge_storage::cloud::forward_cloud_backend!(inner; submit_head);
}

impl cntryl_midge_storage::cloud::CloudBackend for AdvanceCommittedPointerBeforeCasBackend {}

#[test]
fn should_bound_create_metadata_mirror_by_runtime_response_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: no metadata read is ever answered. The committed DDL must still
    // succeed, but its auxiliary mirror must not receive a fresh storage
    // timeout. That one is far longer than a slow machine needs, so only it can
    // exceed the limit below.
    const STORAGE_TIMEOUT: Duration = Duration::from_mins(10);
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_secs(5);
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(Arc::new(
        cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
            Arc::new(UnansweredMetadataBackend::new()),
            "metadata-deadline".to_string(),
            STORAGE_TIMEOUT,
        ),
    ));
    let request_id = 9_601;
    let response_rx = el
        .routing
        .router
        .register(request_id, "ManifestCreateColumnFamily");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    let started = Instant::now();
    el.handle_runtime_msg(
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id,
            name: "deadline-bounded".to_string(),
        },
        &msg_rx,
    );
    let elapsed = started.elapsed();

    // Assert
    assert!(
        elapsed < STORAGE_TIMEOUT / 2,
        "metadata mirror exceeded the caller's shared deadline: {elapsed:?}"
    );
    let response = response_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("committed create response");
    assert!(
        matches!(
            response,
            RuntimeResponse::ColumnFamilyCreated {
                request_id: 9_601,
                ..
            }
        ),
        "unexpected committed-create response: {response:?}"
    );
    assert!(
        el.state.persistence_anomaly_detected(),
        "an incomplete auxiliary metadata mirror must degrade persistence health"
    );
    Ok(())
}

#[test]
fn should_share_create_deadline_with_remote_ddl_registry_cas(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: record the provider-facing deadline for the registry read and
    // CAS. Both must use the caller's original budget, including time spent
    // on earlier storage operations.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_secs(30);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open deadline-bounded DDL cloud backend"),
    );
    let ddl_cloud = Arc::new(DeadlineRecordingDdlBackend::new(cloud_fs));
    el.actors.cloud_coordinator.hybrid_storage =
        Some(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            ddl_cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )));
    let request_id = 9_603;
    let caller_started = Instant::now()
        .checked_sub(Duration::from_secs(5))
        .expect("test clock supports a queued request");
    let caller_deadline = cntryl_midge_core::common::OperationDeadline::from_start(
        caller_started,
        Duration::from_secs(30),
    );
    let response_rx = el.routing.router.register_with_deadline(
        request_id,
        "ManifestCreateColumnFamily",
        caller_started,
        caller_deadline,
    );
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id,
            name: "ddl-deadline-bounded".to_string(),
        },
        &msg_rx,
    );
    // Assert
    let response = response_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("DDL deadline response");
    assert!(
        matches!(
            response,
            RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::Fenced(_),
                ..
            }
        ),
        // A provider timeout raised after the write was submitted cannot
        // prove the mutation was refused, so DDL fences instead of reporting
        // a plain Timeout.
        "unexpected DDL deadline response: {response:?}"
    );
    let head_deadlines = ddl_cloud
        .registry_head_deadlines
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cas_deadlines = ddl_cloud
        .registry_cas_deadlines
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert_eq!(
        cas_deadlines.len(),
        1,
        "the DDL registry CAS must be attempted once"
    );
    let first_read_deadline = head_deadlines
        .first()
        .expect("the DDL registry must be read before the CAS");
    assert_eq!(
        *first_read_deadline, caller_deadline,
        "the registry read must retain the caller's original deadline"
    );
    assert_eq!(
        cas_deadlines[0], *first_read_deadline,
        "the DDL CAS must use the original deadline rather than a fresh timeout"
    );
    assert!(
        el.state
            .manifest
            .get_column_family_by_name("ddl-deadline-bounded")
            .is_none(),
        "a registry CAS that did not start within budget must not commit locally"
    );
    Ok(())
}

/// An event loop whose first `delayed` registry writes time out and land later.
fn delayed_ddl_event_loop(
    delayed: usize,
) -> cntryl_midge_core::common::MidgeResult<(EventLoop, Arc<DelayedCommitDdlBackend>)> {
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open delayed DDL cloud backend"),
    );
    let delayed_cloud = Arc::new(DelayedCommitDdlBackend::new(cloud_fs, delayed));
    el.actors.cloud_coordinator.hybrid_storage =
        Some(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            delayed_cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )));
    Ok((el, delayed_cloud))
}

fn request_family(el: &mut EventLoop, request_id: u64, name: &str) -> RuntimeResponse {
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let response = el
        .routing
        .router
        .register(request_id, "ManifestCreateColumnFamily");
    el.handle_runtime_msg(
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id,
            name: name.to_string(),
        },
        &msg_rx,
    );
    response.try_recv().expect("the request is answered inline")
}

fn is_fenced(response: &RuntimeResponse) -> bool {
    matches!(
        response,
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
            ..
        }
    )
}

/// The families the registry's operations create, in order.
fn registry_creates(el: &EventLoop) -> Vec<String> {
    let path = el
        .state
        .db_path
        .join("cloud_store")
        .join(crate::runtime::ddl::REMOTE_DDL_REGISTRY_KEY);
    let registry: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).expect("read registry")).expect("registry");
    registry["operations"]
        .as_array()
        .expect("registry operations")
        .iter()
        .map(|operation| {
            operation["edit"]["CreateColumnFamily"]["name"]
                .as_str()
                .expect("create operation")
                .to_string()
        })
        .collect()
}

#[test]
fn should_keep_ddl_fenced_until_delayed_cas_commit_is_observed(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: both the first write and its retry time out, so nothing proves
    // whether the change will commit.
    let (mut el, delayed_cloud) = delayed_ddl_event_loop(2)?;
    let first = request_family(&mut el, 9_604, "delayed-authority");
    let blocked = request_family(&mut el, 9_605, "must-stay-fenced");
    let fenced_while_unknown = el.authority.fencing.ddl_authority_ambiguous
        && el.state.db_path.join("ddl.prepare.json").exists();

    // Act
    delayed_cloud.release_commit();
    let applied = delayed_cloud.delayed_results(2);
    let settled = request_family(&mut el, 9_606, "delayed-authority");

    // Assert
    assert!(is_fenced(&first), "unexpected response: {first:?}");
    assert!(is_fenced(&blocked), "unexpected response: {blocked:?}");
    assert!(fenced_while_unknown);
    assert_eq!(applied.iter().filter(|applied| **applied).count(), 1);
    assert!(matches!(
        settled,
        RuntimeResponse::ColumnFamilyCreated { .. }
    ));
    assert!(!el.authority.fencing.ddl_authority_ambiguous);
    assert!(!el.state.db_path.join("ddl.prepare.json").exists());
    assert!(
        !el.state.take_ddl_authority_ambiguous(),
        "a stale report would fence the engine after a later failure"
    );
    assert_eq!(registry_creates(&el), ["delayed-authority"]);
    Ok(())
}

#[test]
fn should_apply_ddl_once_when_its_delayed_cas_lands_after_the_retry(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the first write is still in flight when the retry commits.
    let (mut el, delayed_cloud) = delayed_ddl_event_loop(1)?;
    let first = request_family(&mut el, 9_607, "retried");
    let retried = request_family(&mut el, 9_608, "retried");
    let later = request_family(&mut el, 9_609, "later");

    // Act
    delayed_cloud.release_commit();
    let applied = delayed_cloud.delayed_results(1);

    // Assert
    assert!(is_fenced(&first), "unexpected response: {first:?}");
    assert!(matches!(
        retried,
        RuntimeResponse::ColumnFamilyCreated { .. }
    ));
    assert!(matches!(later, RuntimeResponse::ColumnFamilyCreated { .. }));
    assert_eq!(applied, [false], "the late write must fail its condition");
    assert_eq!(registry_creates(&el), ["retried", "later"]);
    Ok(())
}

#[test]
fn should_preserve_provider_timeout_from_manifest_metadata_mirror(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: lease acquisition succeeds, then the provider reports a typed
    // timeout while reading back an immutable control-metadata body.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(ProviderTimeoutMetadataBackend::new()),
        "metadata-provider-timeout".to_string(),
    ));
    let _lease =
        attach_provider_metadata_lease(&mut el, metadata_storage, "metadata-provider-timeout");
    let request_id = 9_602;
    let response_rx = el.routing.router.register(request_id, "ManifestPersist");
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::ManifestPersist {
            request_id,
            origin: cntryl_midge_durability::metadata::accounting::Origin::Unclassified,
        },
        &msg_rx,
    );

    // Assert
    match response_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("manifest persistence response")
    {
        RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Timeout(message),
            ..
        } => assert!(
            message.contains("manifest/") && message.contains("request timed out after 30 ms"),
            "unexpected timeout: {message}"
        ),
        other => panic!("expected typed metadata timeout, got {other:?}"),
    }
    Ok(())
}

struct NewerHolderLeaderStore;

impl cntryl_midge_durability::lease::LeaderStore for NewerHolderLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(cntryl_midge_durability::lease::LeaseError::Internal(
            "test leader store does not acquire leadership".to_string(),
        ))
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
            epoch: 2,
            holder_id: "new-writer".to_string(),
            acquired_at: "test".to_string(),
        }))
    }
}

#[test]
fn should_fence_existing_cloud_column_family_create_after_lease_takeover(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the local handle already exists, so create takes its idempotent
    // path without entering the remote DDL registry CAS.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let edit = crate::runtime::ddl::create_edit(&el.state, "already-created")?;
    crate::runtime::ddl::apply_local_edit(&mut el.state, &edit)?;
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(Arc::new(
        cntryl_midge_storage::cloud::CloudStorage::with_mock(),
    ));
    el.actors.cloud_coordinator.provider_ddl_fencing = true;
    el.authority.fencing.writer_epoch = 1;
    el.authority.fencing.leader_store = Some(Arc::new(NewerHolderLeaderStore));
    el.authority.fencing.leader_holder_id = Some("old-writer".to_string());
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let request_id = 9_606;
    let response = el
        .routing
        .router
        .register(request_id, "ManifestCreateColumnFamily");

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::ManifestCreateColumnFamily {
            request_id,
            name: "already-created".to_string(),
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
            ..
        })
    ));
    Ok(())
}

#[test]
fn should_not_overwrite_remote_manifest_when_writer_lease_moved_before_newer_publish(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the new holder has not yet published a higher sequence, so
    // the remote-ahead check alone would let this stale writer through.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    set_test_flush_frontier(&mut el, 0, 10);
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        "metadata-fencing".to_string(),
    ));
    let remote_manifest = manifest_with_frontier_for_test(5);
    put_cloud_metadata_for_test(
        &metadata_storage,
        "manifest.snapshot.json",
        cntryl_midge_durability::metadata::codec::encode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &remote_manifest,
        )
        .expect("serialize remote manifest"),
    );
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(Arc::clone(&metadata_storage));
    el.authority.fencing.writer_epoch = 1;
    el.authority.fencing.leader_store = Some(Arc::new(NewerHolderLeaderStore));
    el.authority.fencing.leader_holder_id = Some("old-writer".to_string());

    // Act
    let error = el
        .mirror_metadata_to_authoritative_cloud()
        .expect_err("a stale writer must not mirror metadata");

    // Assert
    assert!(
        matches!(error, cntryl_midge_core::common::MidgeError::Fenced(_)),
        "expected Fenced, got {error:?}"
    );
    let retained: cntryl_midge_durability::metadata::Manifest =
        cntryl_midge_durability::metadata::codec::decode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &get_cloud_metadata_for_test(&metadata_storage, "manifest.snapshot.json"),
        )
        .expect("parse retained remote manifest");
    assert_eq!(
        test_flush_frontier(&retained, 0),
        5,
        "a stale writer must not overwrite the authoritative remote manifest"
    );
    Ok(())
}

#[test]
fn should_not_overwrite_newer_remote_manifest_metadata_when_mirroring(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    publish_test_flush_frontier(&mut el, 0, 11);
    let store = Arc::clone(
        el.authority
            .fencing
            .leader_store
            .as_ref()
            .expect("shared leader store"),
    );
    let previous = store.read_committed_metadata(Duration::from_secs(5))?;
    *el.state.manifest.test_mut() = manifest_with_frontier_for_test(10);
    cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(
        &el.state.fs,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;

    // Act
    let result = el.mirror_metadata_to_authoritative_cloud();

    // Assert
    assert!(
        matches!(
            result,
            Err(cntryl_midge_core::common::MidgeError::Fenced(_))
        ),
        "{result:?}"
    );
    assert_eq!(
        store.read_committed_metadata(Duration::from_secs(5))?,
        previous
    );
    let loader = crate::runtime::hybrid_persistence::SharedMetadataSnapshot::new(
        el.actors
            .cloud_coordinator
            .cloud_metadata_storage
            .as_ref()
            .unwrap()
            .clone(),
        cntryl_midge_core::common::resource_budget::ResourceBudget::new(1024 * 1024),
        Arc::clone(&store),
        el.authority
            .fencing
            .leader_holder_id
            .as_ref()
            .unwrap()
            .clone(),
        el.state.writer_epoch,
        el.publication.metadata_publication_lock.clone(),
    );
    let authority = loader.committed_retirement_authority_within(
        &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5)),
    )?;
    assert_eq!(
        authority.frontiers().get(0)?,
        cntryl_midge_durability::metadata::FamilyFrontier::Live {
            through_sequence: 11
        }
    );
    Ok(())
}

#[test]
fn should_not_rewrite_unchanged_cloud_metadata_when_mirroring(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        metadata_backend.clone(),
        "metadata-idempotence".to_string(),
    ));
    let lease = Arc::new(
        cntryl_midge_durability::lease::CloudStorageLease::new_provider_backed(
            cntryl_midge_durability::lease::CloudLeaseConfig {
                bucket: "test".to_string(),
                prefix: "metadata-idempotence".to_string(),
            },
            el.state.db_path.clone(),
            Arc::clone(&metadata_storage),
        ),
    );
    let _lease_guard = Arc::clone(&lease)
        .try_acquire()
        .expect("acquire cloud metadata lease");
    el.authority.fencing.writer_epoch = lease.epoch();
    el.authority.fencing.leader_holder_id = Some(lease.holder_id());
    el.authority.fencing.leader_store = lease.get_leader_store();
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(metadata_storage);
    el.mirror_metadata_to_authoritative_cloud()?;
    metadata_backend.clear_history();

    // Act
    el.mirror_metadata_to_authoritative_cloud()?;

    // Assert
    assert!(
        metadata_backend.get_uploads().is_empty(),
        "unchanged metadata must not create new object versions"
    );

    Ok(())
}

#[test]
fn should_not_overwrite_manifest_metadata_advanced_after_preflight(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use cntryl_midge_durability::lease::PrimaryLease as _;

    // Arrange: a committed sequence-30 generation is the preflight base.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    set_test_flush_frontier(&mut el, 0, 30);
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;

    let advanced_manifest = manifest_with_frontier_for_test(31);
    let metadata_backend = Arc::new(AdvanceCommittedPointerBeforeCasBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::clone(&metadata_backend) as Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
        "metadata-race".to_string(),
    ));
    let lease =
        attach_provider_metadata_lease(&mut el, Arc::clone(&metadata_storage), "metadata-race");
    el.mirror_metadata_to_authoritative_cloud()?;

    let leader_store = lease.get_leader_store().expect("provider leader store");
    let baseline = match leader_store
        .read_committed_metadata(Duration::from_secs(1))
        .expect("read baseline pointer")
    {
        cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => generation,
        head => panic!("expected baseline committed generation, got {head:?}"),
    };
    let advanced_generation = stage_competing_generation_for_test(
        &metadata_storage,
        &el.state.manifest,
        &advanced_manifest,
    )?;
    assert_eq!(advanced_generation.id, baseline.id.checked_next().unwrap());

    // A local sequence-30 edit requires another pointer commit. The backend
    // installs the newer complete generation after preflight, just before CAS.
    el.state.manifest.test_mut().next_sst_seqs.insert(0, 100);
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    metadata_backend.advance_before_next_pointer_commit(advanced_generation);

    // Act
    let error = el
        .mirror_metadata_to_authoritative_cloud()
        .expect_err("new committed pointer must reject the stale metadata mirror");

    // Assert
    assert!(
        matches!(error, cntryl_midge_core::common::MidgeError::Fenced(_)),
        "unexpected metadata mirror race error: {error}"
    );
    assert!(metadata_backend.advanced.load(Ordering::SeqCst));
    let retained: cntryl_midge_durability::metadata::Manifest =
        cntryl_midge_durability::metadata::codec::decode(
            cntryl_midge_durability::metadata::codec::MANIFEST,
            &get_committed_cloud_metadata_for_test(
                &metadata_storage,
                &lease,
                "manifest.snapshot.json",
            ),
        )
        .expect("parse retained committed race manifest");
    assert_eq!(
        test_flush_frontier(&retained, 0),
        31,
        "metadata mirror must not overwrite a manifest that advanced after preflight"
    );

    Ok(())
}

fn stage_competing_generation_for_test(
    cloud: &cntryl_midge_storage::cloud::CloudStorage,
    baseline: &cntryl_midge_durability::metadata::Manifest,
    advanced: &cntryl_midge_durability::metadata::Manifest,
) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::lease::CloudMetadataGeneration>
{
    use cntryl_midge_durability::lease::LeaderStore as _;
    let directory = tempfile::tempdir()?;
    let fs = cntryl_midge_core::io::real::test_root(directory.path());
    cntryl_midge_durability::metadata::ensure_or_create_format_marker(&fs, directory.path())?;
    let store = cntryl_midge_durability::lease::fs_leader_store::FsLeaderStore::new(
        fs.clone(),
        cntryl_midge_durability::lease::LeaseClock::default(),
    );
    store.acquire_leadership("competing")?;
    let lock = crate::runtime::MetadataPublicationLock::default();
    for manifest in [baseline, advanced] {
        cntryl_midge_durability::metadata::ManifestPersistence::save_with_fs(&fs, manifest)
            .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
        let deadline =
            cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5));
        crate::runtime::hybrid_persistence::mirror_control_metadata_within(
            crate::runtime::hybrid_persistence::CloudMetadataMirrorContext {
                cloud,
                fs: fs.as_ref(),
                publication_lock: &lock,
                lock_wait_budget: Duration::from_secs(5),
                deadline: &deadline,
                authority: crate::runtime::hybrid_persistence::CloudMetadataMirrorAuthority {
                    store: &store,
                    holder_id: "competing",
                    writer_epoch: 1,
                },
            },
            |_| Ok(()),
        )?;
    }
    match store.read_committed_metadata(Duration::from_secs(1))? {
        cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) => Ok(generation),
        head => panic!("expected competing committed generation, got {head:?}"),
    }
}

#[test]
fn should_start_with_no_hybrid_storage() {
    // Arrange
    // Act
    let event_loop = create_test_event_loop().expect("Should create event loop");

    // Assert
    assert!(event_loop.actors.cloud_coordinator.hybrid_storage.is_none());
}

#[test]
fn should_set_hybrid_storage() {
    // Arrange
    let mut event_loop = create_test_event_loop().expect("Should create event loop");
    assert!(event_loop.actors.cloud_coordinator.hybrid_storage.is_none());

    let db_path = event_loop.state.db_path.clone();
    let cloud = std::sync::Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud_store"))
            .expect("create cloud backend"),
    );
    let hybrid_storage = std::sync::Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));

    // Act - the real setter, not just a construction check
    event_loop.set_hybrid_storage(std::sync::Arc::clone(&hybrid_storage));

    // Assert
    let stored = event_loop
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage should now be set");
    assert!(std::sync::Arc::ptr_eq(stored, &hybrid_storage));
}

#[test]
fn should_retry_callerless_wal_prune_with_bounded_attempt_after_provider_recovers(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: seed a valid prune candidate while the backend is responsive,
    // then hold one healthy provider proof past the maintenance budget.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open delayed prune cloud backend"),
    );
    let delayed_cloud = Arc::new(ArmedDelayedHeadStorageBackend::holding(cloud_fs));
    el.actors.cloud_coordinator.hybrid_storage =
        Some(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
            delayed_cloud.clone(),
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )));

    let segment_id = 61;
    let max_sequence = 61;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "deadline-prune.sst", max_sequence);
    // Apply the attempt budget after publishing the fixture's authority.
    // Setup is not a maintenance attempt and must not consume its deadline.
    el.routing.runtime_response_timeout = Duration::from_millis(100);
    delayed_cloud.arm();

    // Act: submission remains asynchronous, but joining the attempt must also
    // be bounded so shutdown cannot inherit an unbounded provider wait.
    el.prune_cloud_wal_segments_covered_by_manifest();
    el.join_cloud_wal_prune_worker();
    let waited_for_provider = delayed_cloud.answered();
    delayed_cloud.release();
    el.tick_hybrid_storage();

    // Assert: the timed-out attempt retains authority. Once the fixture's one
    // held HEAD is consumed, a later callerless retry completes cleanup.
    assert!(
        !waited_for_provider,
        "callerless WAL prune exceeded its aggregate maintenance budget"
    );
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "timed-out prune must retain the remote WAL"
    );
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .max_sequence(segment_id),
        Some(max_sequence),
        "timed-out prune must remain eligible for retry"
    );
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));

    // Restore the ordinary maintenance budget for the recovery attempt. The
    // initial 100 ms budget is deliberately adversarial and can also expire
    // under parallel test-runner load after the held reply is gone.
    el.routing.runtime_response_timeout = Duration::from_secs(30);
    retry_cleanup_now_for_test(&mut el);
    assert!(
        !remote_wal_path_for_test(&el, segment_id).exists(),
        "callerless cleanup should finish after provider recovery"
    );
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(segment_id));
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));
    Ok(())
}

#[test]
fn should_keep_event_loop_responsive_when_cloud_metadata_proof_times_out(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: all WAL/SST proofs are responsive. The first metadata-bearing
    // GET completes, but the next metadata object read never answers. The
    // storage timeout is far longer than a slow machine needs, so only it can
    // exceed the limit below.
    const STORAGE_TIMEOUT: Duration = Duration::from_mins(10);
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 62;
    let max_sequence = 62;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "metadata-deadline-prune.sst", max_sequence);
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;

    let inner = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
        Arc::new(BudgetConsumingMetadataProofBackend::new(
            Arc::clone(&inner),
            Duration::from_millis(300),
        )),
        "metadata-prune-deadline".to_string(),
        STORAGE_TIMEOUT,
    ));
    put_all_cloud_metadata_for_test(&metadata_storage, &el.state.db_path);
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(metadata_storage);
    // Only the attempt below gets this small budget, not the fixture.
    el.routing.runtime_response_timeout = Duration::from_millis(500);

    // Act
    let started = Instant::now();
    el.prune_cloud_wal_segments_covered_by_manifest();
    let proof_runs_elsewhere = el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some();

    // Assert
    assert!(
        proof_runs_elsewhere,
        "metadata proof monopolized the event loop"
    );
    drain_prune_completion_for_test(&mut el);
    let attempt_elapsed = started.elapsed();
    assert!(
        attempt_elapsed < STORAGE_TIMEOUT / 2,
        "metadata proof outlived the bounded prune attempt: {attempt_elapsed:?}"
    );
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .max_sequence(segment_id),
        Some(max_sequence),
        "metadata timeout must retain WAL authority for retry"
    );
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));
    Ok(())
}

#[test]
fn should_reconcile_wal_prune_when_catalog_retirement_commits_before_timeout(
) -> cntryl_midge_core::common::MidgeResult<()> {
    cntryl_midge_core::failpoints::with_read_gate(verify_catalog_retirement_after_uncertain_prune)
}

fn verify_catalog_retirement_after_uncertain_prune() -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the provider commits the catalog retirement, then withholds its
    // CAS callback until the maintenance deadline expires.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    // Leave enough budget for manifest/SST proof collection under a fully
    // parallel test run. The fixture itself deterministically withholds the
    // committed CAS callback, so the ambiguity does not depend on racing the
    // pre-CAS setup against an artificially tiny deadline.
    el.routing.runtime_response_timeout = Duration::from_secs(1);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open ambiguous prune cloud backend"),
    );
    let ambiguous_cloud = Arc::new(CommitThenBlockCatalogCasCallbackBackend::new(cloud_fs));
    let ambiguous_backend: Arc<dyn cntryl_midge_storage::StorageBackend> = ambiguous_cloud.clone();
    let (storage_event_tx, storage_event_rx) = crossbeam::channel::unbounded();
    el.actors.cloud_coordinator.hybrid_storage = Some(Arc::new(
        cntryl_midge_storage::HybridStorage::new_with_class_stores_and_event_sender(
            Arc::clone(&ambiguous_backend),
            Arc::clone(&ambiguous_backend),
            ambiguous_backend,
            storage_event_tx,
            Duration::from_secs(1),
        ),
    ));
    el.actors.cloud_coordinator.hybrid_storage_events = Some(storage_event_rx);

    let segment_id = 63;
    let max_sequence = 63;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "ambiguous-retirement.sst", max_sequence);
    ambiguous_cloud.arm();

    // Act: the first pass times out after the authority update. A later pass
    // must recognize that committed state and finish local bookkeeping.
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .max_sequence(segment_id),
        Some(max_sequence),
        "ambiguous completion should remain retryable until readback"
    );
    let catalog_proof = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
        .expect("read catalog after ambiguous retirement");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        catalog_proof.bytes(),
    )
    .expect("decode catalog after ambiguous retirement");
    assert!(
        catalog.entry(segment_id).is_none(),
        "the first catalog CAS must have committed before its readback timed out"
    );
    retry_cleanup_now_for_test(&mut el);

    // Assert
    assert!(
        !el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(segment_id),
        "a confirmed-absent catalog entry must settle the prior ambiguous retirement"
    );
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "ambiguous retirement may leak the ignored WAL object but must not delete it without its proof"
    );
    Ok(())
}

#[test]
fn should_retain_reclaimed_sst_when_salvage_metadata_mirror_exceeds_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: salvage mode may keep serving through metadata degradation, but
    // destructive GC still needs proof that the remote manifest was updated.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state
        .set_recovery_policy_for_test(cntryl_midge_durability::RecoveryPolicy::Salvage);
    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    el.actors.cloud_coordinator.cloud_metadata_storage =
        Some(Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            metadata_backend,
            "salvage-gc-deadline".to_string(),
        )));
    let sst_name = "salvage-retained-after-mirror-timeout.sst";
    let sst_bytes = valid_sst_bytes_for_test(b"salvage", b"value", 64);
    cloud_persistence(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    )
    .write_sst_object(sst_name, &sst_bytes)?;
    el.actors
        .gc_actor
        .queue_manifest_reclamation([sst_name.to_string()]);
    let expired = cntryl_midge_core::common::OperationDeadline::from_budget(Duration::ZERO);

    // Act
    el.retry_gc_within(&expired);

    // Assert
    assert!(
        el.actors.gc_actor.has_manifest_reclamation(),
        "metadata timeout must keep destructive reclamation queued even in salvage mode"
    );
    assert!(
        remote_sst_path_for_test(&el, sst_name).exists(),
        "remote SST must remain while remote metadata may still reference it"
    );
    Ok(())
}

#[test]
fn should_retry_manifest_reclamation_after_metadata_publication_timeout(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the first attempt has no budget left, so the SST must remain
    // queued until callerless maintenance can publish the manifest safely.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        metadata_backend,
        "gc-publication-retry".to_string(),
    ));
    let _lease = attach_provider_metadata_lease(&mut el, metadata_storage, "gc-publication-retry");
    let sst_name = "reclaimed-after-metadata-retry.sst";
    let sst_bytes = valid_sst_bytes_for_test(b"retry", b"value", 65);
    cloud_persistence(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    )
    .write_sst_object(sst_name, &sst_bytes)?;
    publish_retired_sst_for_gc_test(&mut el, sst_name, &sst_bytes)?;
    el.actors
        .gc_actor
        .queue_manifest_reclamation([sst_name.to_string()]);
    let expired = cntryl_midge_core::common::OperationDeadline::from_budget(Duration::ZERO);
    el.retry_gc_within(&expired);
    assert!(el.actors.gc_actor.has_manifest_reclamation());
    assert!(remote_sst_path_for_test(&el, sst_name).exists());

    // Act: no new GC request arrives. A normal event-loop progress pass after
    // the retry backoff must resume the retained database obligation.
    std::thread::sleep(Duration::from_millis(25));
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    el.progress_pass(&msg_rx);
    let until = Instant::now() + Duration::from_secs(5);
    while el.actors.gc_actor.has_manifest_reclamation() && Instant::now() < until {
        el.progress_pass(&msg_rx);
        std::thread::sleep(Duration::from_millis(1));
    }
    el.actors.gc_actor.shutdown_workers();

    // Assert
    assert!(
        !el.actors.gc_actor.has_manifest_reclamation(),
        "timed-out manifest reclamation must retry without unrelated activity"
    );
    assert!(
        !remote_sst_path_for_test(&el, sst_name).exists(),
        "the retained SST should be reclaimed after metadata publication succeeds"
    );
    Ok(())
}

#[test]
fn should_retry_manifest_reclamation_under_continuous_request_load(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: an earlier bounded publication attempt retained the obligation,
    // and more than one ordinary request is already waiting when retry becomes
    // due.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        "gc-publication-busy-retry".to_string(),
    ));
    let _lease =
        attach_provider_metadata_lease(&mut el, metadata_storage, "gc-publication-busy-retry");
    el.actors
        .gc_actor
        .queue_manifest_reclamation(["busy-retry-reclamation.sst".to_string()]);
    let expired = cntryl_midge_core::common::OperationDeadline::from_budget(Duration::ZERO);
    el.retry_gc_within(&expired);
    std::thread::sleep(Duration::from_millis(25));
    assert!(el.actors.gc_actor.manifest_reclamation_retry_due());
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded::<RuntimeMsg>();
    msg_tx
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
            request_id: 90_301,
        }))
        .expect("queue first request");
    msg_tx
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
            request_id: 90_302,
        }))
        .expect("queue continuing request load");

    // Act: process one normal request while another remains queued.
    let first = msg_rx.recv().expect("receive first queued request");
    el.process_one(first, &msg_rx);
    let until = Instant::now() + Duration::from_secs(5);
    while el.actors.gc_actor.has_manifest_reclamation() && Instant::now() < until {
        el.progress_pass(&msg_rx);
        std::thread::sleep(Duration::from_millis(1));
    }
    el.actors.gc_actor.shutdown_workers();

    // Assert
    assert!(
        !msg_rx.is_empty(),
        "the fixture must keep request pressure present during the retry slot"
    );
    assert!(
        !el.actors.gc_actor.has_manifest_reclamation(),
        "bounded maintenance must receive a fairness slot under sustained load"
    );
    Ok(())
}

#[test]
fn should_bound_retry_gc_metadata_publication_by_maintenance_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: no metadata read is ever answered. A fire-and-forget RetryGc
    // message must not grant the provider an unbounded event-loop wait. The
    // storage timeout is far longer than a slow machine needs, so only it can
    // exceed the limit below.
    const STORAGE_TIMEOUT: Duration = Duration::from_mins(10);
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(500);
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(Arc::new(
        cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
            Arc::new(UnansweredMetadataBackend::new()),
            "gc-publication-bounded-retry".to_string(),
            STORAGE_TIMEOUT,
        ),
    ));
    el.actors
        .gc_actor
        .queue_manifest_reclamation(["bounded-retry-reclamation.sst".to_string()]);
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;

    // Act
    let started = Instant::now();
    el.handle_runtime_msg(RuntimeMsg::RetryGc, &msg_rx);
    let elapsed = started.elapsed();

    // Assert
    assert!(
        elapsed < STORAGE_TIMEOUT / 2,
        "RetryGc exceeded its bounded maintenance attempt: {elapsed:?}"
    );
    assert!(
        el.actors.gc_actor.has_manifest_reclamation(),
        "a bounded retry timeout must retain the reclamation obligation"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retry_reclamation_discovery_after_journal_append_failure(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the reclaimable drop exists, but the first durable journal
    // append fails before any SST names can enter the actor-owned queue.
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let cf_id = el
        .state
        .manifest
        .test_mut()
        .create_column_family("journal-retry-drop".to_string());
    assert!(el
        .state
        .manifest
        .test_mut()
        .delete_column_family_with_reclamation(cf_id, 0, Vec::new()));
    fail::cfg(
        "midge::manifest::inject_no_space_on_append_edit_batch",
        "return",
    )
    .expect("configure reclaim journal failure");

    // Act: fail once, clear the storage fault, then let callerless maintenance
    // rediscover the still-reclaimable manifest state.
    el.retry_gc();
    fail::remove("midge::manifest::inject_no_space_on_append_edit_batch");
    assert!(
        el.actors.gc_actor.manifest_reclamation_retry_due()
            || el.actors.gc_actor.retry_deadline_timeout().is_some(),
        "journal failure must install an owned retry even before names are queued"
    );
    std::thread::sleep(Duration::from_millis(25));
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    el.progress_pass(&msg_rx);

    // Assert
    assert!(
        el.state
            .manifest
            .column_families
            .iter()
            .any(|cf| cf.id == cf_id && cf.reclaimed),
        "idle retry must rediscover and durably apply the reclamation edit"
    );
    scenario.teardown();
    Ok(())
}

#[test]
fn should_not_prune_remote_wal_when_cloud_metadata_is_missing(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    cntryl_midge_durability::metadata::ManifestPersistence::save(
        &el.state.db_path,
        &el.state.manifest,
    )
    .map_err(cntryl_midge_core::common::MidgeError::Internal)?;
    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    el.actors.cloud_coordinator.cloud_metadata_storage =
        Some(Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
            metadata_backend,
            "metadata-test".to_string(),
        )));

    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "remote WAL must be retained when committed cloud metadata is missing"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(segment_id),
        "retained WAL should remain eligible for a future conservative retry"
    );

    Ok(())
}

#[test]
fn should_not_retire_wal_authority_without_cloud_manifest_base(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: FORMAT is readable in both places, but neither recovery manifest
    // base exists. Non-manifest metadata alone must never authorize cleanup.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 64;
    let max_sequence = 64;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "missing-manifest-base.sst", max_sequence);
    for file_name in ["manifest.snapshot.json", "manifest.json"] {
        let path = el.state.db_path.join(file_name);
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(cntryl_midge_core::common::MidgeError::Io(error)),
        }
    }
    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        metadata_backend,
        "metadata-no-manifest-base".to_string(),
    ));
    let format_bytes = std::fs::read(el.state.db_path.join("FORMAT"))?;
    put_cloud_metadata_for_test(&metadata_storage, "FORMAT", format_bytes);
    el.actors.cloud_coordinator.cloud_metadata_storage = Some(metadata_storage);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert!(remote_wal_path_for_test(&el, segment_id).exists());
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .max_sequence(segment_id),
        Some(max_sequence)
    );
    let catalog_proof = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
        .expect("read WAL catalog after refused cleanup");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        catalog_proof.bytes(),
    )
    .expect("decode WAL catalog after refused cleanup");
    assert!(catalog.entry(segment_id).is_some());
    Ok(())
}

#[test]
fn should_prune_remote_wal_when_flush_intent_clear_is_mirrored(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    let sst_name = "flush-covered.sst";
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);

    let sst_bytes = valid_sst_bytes_for_test(b"prune-candidate", b"value", max_sequence);
    write_test_file(el.state.host_sst_dir().join(sst_name), &sst_bytes);
    write_test_file(remote_sst_path_for_test(&el, sst_name), &sst_bytes);
    let file_meta = cntryl_midge_durability::metadata::intent::FileMeta {
        name: sst_name.to_string(),
        level: 0,
        size_bytes: sst_bytes.len() as u64,
        content_crc32c: Some(crc32c::crc32c(&sst_bytes)),
        cf_id: 0,
        smallest_key: Some(b"prune-candidate".to_vec()),
        largest_key: Some(b"prune-candidate".to_vec()),
        smallest_seq: Some(max_sequence),
        largest_seq: Some(max_sequence),
        key_bounds_complete: true,
        earliest_expiration_millis: None,
    };

    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        metadata_backend.clone(),
        "metadata-test".to_string(),
    ));
    let lease =
        attach_provider_metadata_lease(&mut el, Arc::clone(&metadata_storage), "metadata-test");

    el.state.append_intent(
        cntryl_midge_durability::metadata::intent::IntentLogEntry::FlushPublish {
            phase: cntryl_midge_durability::metadata::intent::PublicationPhase::OutputDurable,
            cf_id: 0,
            sequence: max_sequence,
            file_meta: file_meta.clone(),
        },
    )?;

    // Act
    el.publish_flushed_sst(0, sst_name, max_sequence, Some(file_meta), None)?;
    drain_prune_completion_for_test(&mut el);

    // Assert
    let local_intent =
        std::fs::read(el.state.db_path.join("intent_log.json")).expect("read local intent log");
    let remote_intent =
        get_committed_cloud_metadata_for_test(&metadata_storage, &lease, "intent_log.json");
    assert_eq!(
        remote_intent, local_intent,
        "cloud intent metadata must reflect the committed local intent clear before WAL prune"
    );
    let metadata_uploads = metadata_backend.get_uploads();
    let immutable_uploads: Vec<_> = metadata_uploads
        .iter()
        .filter(|(key, _)| is_cloud_manifest_key_for_test(key))
        .collect();
    assert_eq!(
            immutable_uploads.len(),
            1,
            "flush publication should use the existing metadata mirror, not perform a second full mirror: {metadata_uploads:?}"
        );
    assert!(
        !remote_wal_path_for_test(&el, segment_id).exists(),
        "remote WAL should prune after flush coverage and current cloud metadata are both verified"
    );

    Ok(())
}

#[test]
fn should_publish_control_intent_before_remote_compaction_sst(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_compaction_enabled(false);
    let input_sst = "ordered-control-input.sst";
    add_valid_manifest_sst_for_test(&mut el, input_sst, 10);
    let output_sst = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 11, 0);
    let output_bytes = valid_sst_bytes_for_test(b"ordered", b"value", 11);
    write_test_file(el.state.host_sst_dir().join(&output_sst), &output_bytes);

    let saw_compaction_intent = Arc::new(AtomicBool::new(false));
    let remote_existed_at_intent_publish = Arc::new(AtomicBool::new(false));
    let metadata_backend = Arc::new(ObserveIntentBeforeRemoteSstBackend {
        inner: Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        metadata_prefix: "separate-control".to_string(),
        remote_sst_path: remote_sst_path_for_test(&el, &output_sst),
        saw_compaction_intent: Arc::clone(&saw_compaction_intent),
        remote_existed_at_intent_publish: Arc::clone(&remote_existed_at_intent_publish),
    });
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        metadata_backend.clone(),
        "separate-control".to_string(),
    ));
    let _lease = attach_provider_metadata_lease(&mut el, metadata_storage, "separate-control");
    el.actors
        .compaction_actor
        .prepare_for_completion_test(&mut el.state, &[input_sst.to_string()])?;
    let request_id = 4141;
    let response_rx = register_manual_compaction_waiter_for_test(&mut el, 4142);
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_sst.to_string()],
            output_ssts: vec![output_sst.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("compaction completion response"),
        RuntimeResponse::Ok { .. }
    ));
    assert!(
        saw_compaction_intent.load(Ordering::SeqCst),
        "metadata uploads: {:?}",
        metadata_backend.inner.get_uploads()
    );
    assert!(
        !remote_existed_at_intent_publish.load(Ordering::SeqCst),
        "control-cloud cleanup intent must be authoritative before SST upload"
    );
    Ok(())
}

#[test]
fn should_mirror_cleared_compaction_intent_after_cloud_sst_publish(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_compaction_enabled(false);

    let input_sst = "compaction-input.sst";
    add_valid_manifest_sst_for_test(&mut el, input_sst, 10);

    let output_sst = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 10, 0);
    let output_bytes = valid_sst_bytes_for_test(b"prune-candidate", b"value", 10);
    write_test_file(el.state.host_sst_dir().join(&output_sst), &output_bytes);

    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new()),
        "metadata-test".to_string(),
    ));
    let lease =
        attach_provider_metadata_lease(&mut el, Arc::clone(&metadata_storage), "metadata-test");

    el.actors
        .compaction_actor
        .prepare_for_completion_test(&mut el.state, &[input_sst.to_string()])?;
    let request_id = 4242;
    let response_rx = register_manual_compaction_waiter_for_test(&mut el, 4243);
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_sst.to_string()],
            output_ssts: vec![output_sst.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("compaction completion response"),
        RuntimeResponse::Ok { .. }
    ));
    let local_intent =
        std::fs::read(el.state.db_path.join("intent_log.json")).expect("read local intent log");
    let remote_intent =
        get_committed_cloud_metadata_for_test(&metadata_storage, &lease, "intent_log.json");
    assert_eq!(
        remote_intent, local_intent,
        "cloud intent metadata must reflect the cleared compaction publication intent"
    );
    assert!(
        el.state.intent_log.is_empty(),
        "compaction publication intent should be cleared locally after completion"
    );

    Ok(())
}

#[test]
fn should_unblock_compaction_waiters_when_cleared_compaction_intent_mirror_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_compaction_enabled(false);

    let input_sst = "mirror-fail-input.sst";
    add_valid_manifest_sst_for_test(&mut el, input_sst, 10);

    let output_sst = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 10, 0);
    let output_bytes = valid_sst_bytes_for_test(b"prune-candidate", b"value", 10);
    write_test_file(el.state.host_sst_dir().join(&output_sst), &output_bytes);

    let metadata_backend = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let failing_backend = Arc::new(FailThirdIntentPutBackend::new(metadata_backend));
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        failing_backend,
        "metadata-test".to_string(),
    ));
    let _lease =
        attach_provider_metadata_lease(&mut el, Arc::clone(&metadata_storage), "metadata-test");

    el.actors
        .compaction_actor
        .prepare_for_completion_test(&mut el.state, &[input_sst.to_string()])?;
    let completion_request_id = 4343;
    let completion_rx = register_manual_compaction_waiter_for_test(&mut el, 4345);
    let waiter_request_id = 4344;
    let waiter_rx = register_manual_compaction_waiter_for_test(&mut el, waiter_request_id);
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id: completion_request_id,
            input_ssts: vec![input_sst.to_string()],
            output_ssts: vec![output_sst.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    match completion_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("compaction completion response")
    {
        RuntimeResponse::Error { error, .. } => {
            assert!(
                error
                    .to_string()
                    .contains("failed to mirror cleared compaction publication intent"),
                "unexpected compaction completion error: {error}"
            );
        }
        other => panic!("expected mirror failure response, got {other:?}"),
    }
    match waiter_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("pending compaction waiter response")
    {
        RuntimeResponse::Error { error, .. } => {
            assert!(
                error
                    .to_string()
                    .contains("failed to mirror cleared compaction publication intent"),
                "unexpected pending compaction waiter error: {error}"
            );
        }
        other => panic!("expected mirror failure response, got {other:?}"),
    }
    assert_eq!(
        el.state
            .active_compactions
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "compaction completion should still drain active count after mirror failure"
    );
    assert!(
        el.state.pending_compaction_waits.is_empty(),
        "mirror failure must not leave pending compaction waiters stuck"
    );

    Ok(())
}

#[test]
fn should_delete_obsolete_cloud_sst_objects_after_compaction(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_compaction_enabled(false);

    let input_sst = "cloud-gc-input.sst";
    let input_bytes = valid_sst_bytes_for_test(b"obsolete", b"value", 10);
    el.state
        .manifest
        .test_mut()
        .files
        .push(cntryl_midge_durability::metadata::FileMeta {
            name: input_sst.to_string(),
            level: 0,
            size_bytes: input_bytes.len() as u64,
            content_crc32c: Some(crc32c::crc32c(&input_bytes)),
            cf_id: 0,
            smallest_key: Some(b"obsolete".to_vec()),
            largest_key: Some(b"obsolete".to_vec()),
            smallest_seq: Some(10),
            largest_seq: Some(10),
            ..Default::default()
        });
    write_test_file(el.state.host_sst_dir().join(input_sst), &input_bytes);
    cloud_persistence(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    )
    .write_sst_object(input_sst, &input_bytes)?;
    assert!(
        remote_sst_path_for_test(&el, input_sst).exists(),
        "test setup should create the obsolete provider SST object"
    );

    let output_sst = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 11, 0);
    let output_bytes = valid_sst_bytes_for_test(b"obsolete", b"new-value", 11);
    write_test_file(el.state.host_sst_dir().join(&output_sst), &output_bytes);

    el.actors
        .compaction_actor
        .prepare_for_completion_test(&mut el.state, &[input_sst.to_string()])?;
    let request_id = 4545;
    let response_rx = register_manual_compaction_waiter_for_test(&mut el, 4546);
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_sst.to_string()],
            output_ssts: vec![output_sst.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("compaction completion response"),
        RuntimeResponse::Ok { .. }
    ));
    for _ in 0..100 {
        if !el.state.host_sst_dir().join(input_sst).exists()
            && !remote_sst_path_for_test(&el, input_sst).exists()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !el.state.host_sst_dir().join(input_sst).exists(),
        "obsolete input SST should be removed from the local runtime cache"
    );
    assert!(
        !remote_sst_path_for_test(&el, input_sst).exists(),
        "obsolete input SST should be removed from the cloud provider namespace"
    );
    assert!(
        remote_sst_path_for_test(&el, &output_sst).exists(),
        "compaction output SST should remain in the cloud provider namespace"
    );

    Ok(())
}

#[test]
fn should_not_block_runtime_when_cloud_sst_delete_is_slow(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sst_name = "slow-cloud-gc.sst";
    let sst_bytes = valid_sst_bytes_for_test(b"slow-delete", b"value", 12);
    write_test_file(el.state.host_sst_dir().join(sst_name), &sst_bytes);

    let cloud_backend_inner = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("create slow cloud backend"),
    );
    let (delete_started_tx, delete_started_rx) = std::sync::mpsc::channel();
    let release_delete = Arc::new(AtomicBool::new(false));
    let cloud_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
        Arc::new(BlockingDeleteStorageBackend::new(
            cloud_backend_inner,
            cntryl_midge_core::cloud_layout::object_key(sst_name),
            delete_started_tx,
            Arc::clone(&release_delete),
        ));
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud_backend,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    el.set_hybrid_storage(Arc::clone(&hybrid_storage));
    cloud_persistence(&hybrid_storage).write_sst_object(sst_name, &sst_bytes)?;
    publish_retired_sst_for_gc_test(&mut el, sst_name, &sst_bytes)?;

    let request_id = 4546;
    let response_rx = el.routing.router.register(request_id, "TestRequest");
    let (_tx, msg_rx) = crossbeam::channel::unbounded();
    let release_delete_for_thread = Arc::clone(&release_delete);
    let release_thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        release_delete_for_thread.store(true, Ordering::SeqCst);
    });

    // Act
    let started_at = Instant::now();
    el.handle_runtime_msg(
        RuntimeMsg::Test(TestRuntimeMsg::DeleteObsoleteSsts {
            request_id,
            sst_names: vec![sst_name.to_string()],
        }),
        &msg_rx,
    );
    let elapsed = started_at.elapsed();

    // Assert
    assert!(
        elapsed < Duration::from_millis(500),
        "runtime GC handler blocked on provider delete for {elapsed:?}"
    );
    assert!(matches!(
        response_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("GC response"),
        RuntimeResponse::Ok { .. }
    ));
    delete_started_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("background cloud delete should start");
    release_thread
        .join()
        .expect("release blocked delete thread should finish");
    for _ in 0..100 {
        if !el.state.host_sst_dir().join(sst_name).exists()
            && !remote_sst_path_for_test(&el, sst_name).exists()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        !el.state.host_sst_dir().join(sst_name).exists(),
        "runtime-local orphan should be deleted after provider cleanup completes"
    );
    assert!(
        !remote_sst_path_for_test(&el, sst_name).exists(),
        "provider object should be deleted after blocked cloud delete is released"
    );

    Ok(())
}

#[test]
fn should_retry_failed_cloud_sst_delete_without_runtime_restart(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sst_name = "retry-cloud-gc.sst";
    let sst_bytes = valid_sst_bytes_for_test(b"retry-delete", b"value", 14);
    write_test_file(el.state.host_sst_dir().join(sst_name), &sst_bytes);

    let cloud_backend_inner = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("create retry cloud backend"),
    );
    let failing_cloud = Arc::new(FailOnceDeleteStorageBackend::new(
        cloud_backend_inner,
        cntryl_midge_core::cloud_layout::object_key(sst_name),
    ));
    let cloud_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
        Arc::clone(&failing_cloud) as Arc<dyn cntryl_midge_storage::StorageBackend>;
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud_backend,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    el.set_hybrid_storage(Arc::clone(&hybrid_storage));
    cloud_persistence(&hybrid_storage).write_sst_object(sst_name, &sst_bytes)?;
    publish_retired_sst_for_gc_test(&mut el, sst_name, &sst_bytes)?;

    let (retry_tx, retry_rx) = crossbeam::channel::unbounded();
    el.actors.gc_actor.set_retry_notifier(Some(retry_tx));
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act: the first background deletion fails, then the event loop arms
    // and executes its bounded retry without being restarted.
    let hybrid_storage_for_delete = el.actors.cloud_coordinator.hybrid_storage.clone();
    el.actors.gc_actor.delete_ssts(
        &mut el.state,
        &[sst_name.to_string()],
        hybrid_storage_for_delete,
    );
    assert!(matches!(
        retry_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("failed cloud delete should wake the event loop"),
        RuntimeMsg::RetryGc
    ));
    el.handle_runtime_msg(RuntimeMsg::RetryGc, &msg_rx);

    for _ in 0..100 {
        el.progress_pass(&msg_rx);
        if !el.state.host_sst_dir().join(sst_name).exists()
            && !remote_sst_path_for_test(&el, sst_name).exists()
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }

    // Assert
    assert!(
        failing_cloud.delete_attempts() >= 2,
        "the failed cloud delete should be attempted again"
    );
    assert!(
        !el.state.host_sst_dir().join(sst_name).exists(),
        "the runtime-local orphan should be deleted after retry"
    );
    assert!(
        !remote_sst_path_for_test(&el, sst_name).exists(),
        "the cloud SST should be deleted after retry"
    );

    Ok(())
}

#[test]
fn should_join_cloud_gc_worker_before_runtime_shutdown(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sst_name = "shutdown-cloud-gc.sst";
    let sst_bytes = valid_sst_bytes_for_test(b"shutdown-delete", b"value", 13);
    write_test_file(el.state.host_sst_dir().join(sst_name), &sst_bytes);

    let cloud_backend_inner = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("create cloud backend"),
    );
    let (delete_started_tx, delete_started_rx) = std::sync::mpsc::channel();
    let release_delete = Arc::new(AtomicBool::new(false));
    let cloud_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
        Arc::new(BlockingDeleteStorageBackend::new(
            cloud_backend_inner,
            cntryl_midge_core::cloud_layout::object_key(sst_name),
            delete_started_tx,
            Arc::clone(&release_delete),
        ));
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud_backend,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    el.set_hybrid_storage(Arc::clone(&hybrid_storage));
    cloud_persistence(&hybrid_storage).write_sst_object(sst_name, &sst_bytes)?;
    publish_retired_sst_for_gc_test(&mut el, sst_name, &sst_bytes)?;

    let request_id = 4547;
    let (_response_tx, msg_rx) = crossbeam::channel::unbounded();
    el.handle_runtime_msg(
        RuntimeMsg::Test(TestRuntimeMsg::DeleteObsoleteSsts {
            request_id,
            sst_names: vec![sst_name.to_string()],
        }),
        &msg_rx,
    );
    delete_started_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("background cloud delete should start");

    let release_delete_for_thread = Arc::clone(&release_delete);
    let release_thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(250));
        release_delete_for_thread.store(true, Ordering::SeqCst);
    });

    // Act
    let shutdown_started = Instant::now();
    el.handle_runtime_msg(RuntimeMsg::Shutdown, &msg_rx);
    let shutdown_elapsed = shutdown_started.elapsed();
    release_thread
        .join()
        .expect("release blocked delete thread should finish");

    // Assert: shutdown must wait for the tracked storage mutation.
    assert!(
        shutdown_elapsed >= Duration::from_millis(150),
        "shutdown returned before the cloud GC worker completed: {shutdown_elapsed:?}"
    );
    assert!(!el.state.host_sst_dir().join(sst_name).exists());
    assert!(!remote_sst_path_for_test(&el, sst_name).exists());
    Ok(())
}

#[test]
fn should_not_prune_remote_wal_when_segment_is_not_cloud_durable(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence - 1);

    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "remote WAL must be retained until the cloud durable frontier covers its max sequence"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(segment_id),
        "retained WAL should remain eligible for a future conservative retry"
    );

    Ok(())
}

#[test]
fn should_retain_remote_wal_when_segment_family_maximum_exceeds_shared_frontier(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    publish_test_flush_frontier(&mut el, 0, max_sequence - 1);

    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "remote WAL must be retained when its max sequence exceeds manifest coverage"
    );

    Ok(())
}

#[test]
fn should_retire_remote_wal_when_segment_family_maximum_equals_shared_frontier(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "coverage.sst", max_sequence);

    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
            !remote_wal_path_for_test(&el, segment_id).exists(),
            "remote WAL may be pruned when cloud durability and manifest coverage both include its max sequence"
        );

    Ok(())
}

#[test]
fn should_retry_prune_after_preflight_failure_clears_inflight(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    let sst_name = "guard-retry.sst";
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, sst_name, max_sequence);
    let cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) = el
        .authority
        .fencing
        .leader_store
        .as_ref()
        .unwrap()
        .read_committed_metadata(Duration::from_secs(5))?
    else {
        panic!("committed fixture")
    };
    let body = generation.objects.first().unwrap();
    let body_path = el.state.db_path.join("cloud_store").join(&body.object_key);
    let body_bytes = std::fs::read(&body_path)?;
    std::fs::remove_file(&body_path).expect("remove exact committed immutable manifest body");
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
        el.actors.cloud_coordinator.cloud_wal.prunes().len() == 0,
        "preflight failure must not leave prune inflight state"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(segment_id),
        "failed guarded prune must keep the WAL eligible for retry"
    );
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "failed guarded prune must retain the remote WAL"
    );

    write_test_file(body_path, &body_bytes);
    retry_cleanup_now_for_test(&mut el);

    assert!(
        !remote_wal_path_for_test(&el, segment_id).exists(),
        "restored committed manifest body should allow a later prune"
    );

    Ok(())
}

#[test]
fn should_resume_ordered_wal_prune_when_oldest_segment_becomes_verifiable(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the oldest segment initially belongs to a CF with no manifest
    // coverage. A newer segment must remain behind that authority gap.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let blocked_family = el.state.create_cf("blocked".into())?;
    let blocked_segment = 71;
    let covered_segment = 72;
    seed_cloud_prune_candidate_with_records(
        &mut el,
        blocked_segment,
        blocked_segment,
        vec![cntryl_midge_durability::wal::WalRecord::new_cf(
            blocked_family,
            cntryl_midge_durability::wal::WalOpKind::Put,
            Bytes::from_static(b"uncovered-earlier-segment"),
            Some(Bytes::from_static(b"value")),
            blocked_segment,
        )],
    );
    seed_cloud_prune_candidate(&mut el, covered_segment, covered_segment);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(covered_segment);
    add_valid_manifest_sst_for_test(&mut el, "later-covered.sst", covered_segment);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert!(remote_wal_path_for_test(&el, blocked_segment).exists());
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(blocked_segment));
    assert!(remote_wal_path_for_test(&el, covered_segment).exists());
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(covered_segment));

    add_manifest_sst_meta_for_test(
        &mut el,
        "oldest-now-covered.sst",
        1,
        b"uncovered-earlier-segment",
        blocked_segment,
        blocked_segment,
    );
    publish_test_flush_frontier(&mut el, blocked_family, blocked_segment);
    retry_cleanup_now_for_test(&mut el);

    // Assert: once the oldest authority is covered, the prefix can drain.
    assert!(!remote_wal_path_for_test(&el, blocked_segment).exists());
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(blocked_segment));
    assert!(!remote_wal_path_for_test(&el, covered_segment).exists());
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(covered_segment));
    Ok(())
}

#[test]
fn should_retire_bounded_wal_batch_in_one_maintenance_pass(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: strict cloud writes can produce many small authoritative WAL
    // segments before a memtable checkpoint makes them eligible for cleanup.
    // One maintenance pass must amortize catalog and SST proof work across a
    // meaningfully sized, but still bounded, prefix.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    for segment_id in 1..=33 {
        seed_cloud_prune_candidate(&mut el, segment_id, segment_id);
    }
    el.state.wal.frontiers.set_cloud_durable_for_test(33);
    add_valid_manifest_sst_for_test(&mut el, "batch-covered.sst", 33);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .published()
            .map(|(segment_id, _)| segment_id)
            .collect::<Vec<_>>(),
        vec![33],
        "one maintenance worker should retire one bounded batch of 32"
    );
    let catalog_proof = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
        .expect("read catalog after bounded batch retirement");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        catalog_proof.bytes(),
    )
    .expect("decode catalog after bounded batch retirement");
    assert_eq!(
        catalog
            .entries()
            .iter()
            .map(cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::id)
            .collect::<Vec<_>>(),
        vec![33],
        "the authoritative catalog must retire the same bounded batch as local ACK state"
    );
    Ok(())
}

#[test]
fn should_release_publication_gate_before_post_cas_cloud_wal_delete_completes(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 82;
    let max_sequence = 82;
    let wal_key =
        cntryl_midge_durability::wal::segment_object_key(segment_id, el.state.writer_epoch);
    let cloud_backend_inner = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("create blocked WAL prune cloud backend"),
    );
    let (delete_started_tx, delete_started_rx) = std::sync::mpsc::channel();
    let release_delete = Arc::new(AtomicBool::new(false));
    let _release_guard = BlockedDeleteReleaseGuard(Arc::clone(&release_delete));
    let cloud_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
        Arc::new(BlockingDeleteStorageBackend::new(
            cloud_backend_inner,
            wal_key,
            delete_started_tx,
            Arc::clone(&release_delete),
        ));
    el.set_hybrid_storage(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud_backend,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )));
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "blocked-post-cas-delete.sst", max_sequence);

    // Act: wait until the storage-owned conditional delete is blocked, then
    // join only the preflight worker that owned the publication gate.
    el.prune_cloud_wal_segments_covered_by_manifest();
    delete_started_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("post-CAS conditional WAL delete should start");
    assert!(el.publication.publication_gate.is_active());
    assert!(el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some());
    el.join_cloud_wal_prune_worker();
    el.tick_hybrid_storage();
    let catalog_proof = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
        .expect("read catalog while physical WAL delete is blocked");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        catalog_proof.bytes(),
    )
    .expect("decode catalog while physical WAL delete is blocked");

    // Assert: publication authority and its gate settle before the physical
    // cleanup completion. Local ACK state stays until that completion arrives.
    assert!(
        !el.publication.publication_gate.is_active(),
        "joining WAL prune preflight must release the publication gate"
    );
    assert!(el.actors.cloud_coordinator.cloud_wal_prune_worker.is_none());
    assert!(
        catalog.entry(segment_id).is_none(),
        "catalog authority must be retired before physical cleanup"
    );
    assert!(remote_wal_path_for_test(&el, segment_id).exists());
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .max_sequence(segment_id),
        Some(max_sequence),
        "delete completion must not settle before the blocked provider call returns"
    );
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));

    release_delete.store(true, Ordering::SeqCst);
    drain_prune_completion_for_test(&mut el);
    assert!(!remote_wal_path_for_test(&el, segment_id).exists());
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(segment_id));
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));
    assert!(!el.state.persistence_anomaly_detected());
    Ok(())
}

#[test]
fn should_mark_persistence_anomaly_when_post_cas_cloud_wal_delete_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 83;
    let max_sequence = 83;
    let wal_key =
        cntryl_midge_durability::wal::segment_object_key(segment_id, el.state.writer_epoch);
    let cloud_backend_inner = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("create failed WAL prune cloud backend"),
    );
    let failing_cloud = Arc::new(FailOnceDeleteStorageBackend::new(
        cloud_backend_inner,
        wal_key,
    ));
    let cloud_backend: Arc<dyn cntryl_midge_storage::StorageBackend> =
        Arc::clone(&failing_cloud) as Arc<dyn cntryl_midge_storage::StorageBackend>;
    el.set_hybrid_storage(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud_backend,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )));
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    add_valid_manifest_sst_for_test(&mut el, "failed-post-cas-delete.sst", max_sequence);
    assert!(!el.state.persistence_anomaly_detected());

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);
    let catalog_proof = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
        .expect("read catalog after failed physical WAL delete");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        catalog_proof.bytes(),
    )
    .expect("decode catalog after failed physical WAL delete");

    // Assert
    assert_eq!(failing_cloud.delete_attempts(), 1);
    assert!(
        catalog.entry(segment_id).is_none(),
        "failed physical cleanup must not restore retired catalog authority"
    );
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "a failed conditional delete should leave an ignored physical orphan"
    );
    assert!(
        !el.actors.cloud_coordinator.cloud_wal.acks().contains(segment_id),
        "post-CAS failure must remove local ACK authority rather than retry an absent catalog entry"
    );
    assert!(!el
        .actors
        .cloud_coordinator
        .cloud_wal
        .prunes()
        .contains(segment_id));
    assert!(el.state.persistence_anomaly_detected());
    Ok(())
}

#[test]
fn should_retain_later_batch_members_when_oldest_wal_is_uncovered(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    seed_cloud_prune_candidate_with_records(
        &mut el,
        1,
        1,
        vec![cntryl_midge_durability::wal::WalRecord::new_cf(
            1,
            cntryl_midge_durability::wal::WalOpKind::Put,
            Bytes::from_static(b"uncovered-earlier-segment"),
            Some(Bytes::from_static(b"value")),
            1,
        )],
    );
    for segment_id in 2..=9 {
        seed_cloud_prune_candidate(&mut el, segment_id, segment_id);
    }
    el.state.wal.frontiers.set_cloud_durable_for_test(9);
    add_valid_manifest_sst_for_test(&mut el, "later-batch-covered.sst", 9);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Assert
    for segment_id in 1..=9 {
        assert!(
            el.actors
                .cloud_coordinator
                .cloud_wal
                .acks()
                .contains(segment_id),
            "segment {segment_id} must not retire across the uncovered oldest authority gap"
        );
    }
    Ok(())
}

#[test]
fn should_retain_later_delete_wal_when_older_authoritative_segment_is_uncovered(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let blocked_family = el.state.create_cf("older-unflushed".into())?;
    let key = Bytes::from_static(b"authority-gap-key");
    let put = cntryl_midge_durability::wal::WalRecord::new_cf(
        blocked_family,
        cntryl_midge_durability::wal::WalOpKind::Put,
        key.clone(),
        Some(Bytes::from_static(b"older-value")),
        1,
    );
    let mut uncovered_range_delete = cntryl_midge_durability::wal::WalRecord::new_cf(
        blocked_family,
        cntryl_midge_durability::wal::WalOpKind::DeleteRange,
        Bytes::from_static(b"a-uncovered-range-start"),
        None,
        2,
    );
    uncovered_range_delete.range_end = Some(Bytes::from_static(b"z-uncovered-range-end"));
    seed_cloud_prune_candidate_with_records(&mut el, 1, 2, vec![put, uncovered_range_delete]);
    let delete = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Delete,
        key.clone(),
        None,
        3,
    );
    seed_cloud_prune_candidate_with_records(&mut el, 2, 3, vec![delete]);
    el.state.wal.frontiers.set_cloud_durable_for_test(3);
    add_valid_point_tombstone_manifest_sst_for_test(
        &mut el,
        "authority-gap-tombstone.sst",
        key.as_ref(),
        3,
    );

    // Act
    publish_test_flush_frontier(&mut el, 0, 3);
    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert!(el.actors.cloud_coordinator.cloud_wal.acks().contains(1));
    assert!(
        el.actors.cloud_coordinator.cloud_wal.acks().contains(2),
        "retiring the newer delete while an older value can still replay would permit resurrection"
    );
    let storage = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage");
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        storage
            .remote_object_proof(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY)
            .expect("read WAL catalog")
            .bytes(),
    )
    .expect("decode WAL catalog");
    assert!(catalog.entry(1).is_some());
    assert!(catalog.entry(2).is_some());
    Ok(())
}

#[test]
fn should_dispatch_deferred_control_before_starting_next_wal_prune(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    seed_cloud_prune_candidate(&mut el, 81, 81);
    el.state.wal.frontiers.set_cloud_durable_for_test(81);
    add_valid_manifest_sst_for_test(&mut el, "covered.sst", 81);
    el.publication
        .publication_gate
        .try_acquire(crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune);
    el.publication
        .publication_gate
        .defer(crate::runtime::RuntimeMsg::CompactAll { request_id: 8105 });
    let completed_worker = std::thread::spawn(|| {});
    while !completed_worker.is_finished() {
        std::thread::yield_now();
    }
    el.actors.cloud_coordinator.cloud_wal_prune_worker = Some(completed_worker);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();

    // Assert
    assert!(matches!(
        el.routing.pending_msg,
        Some(crate::runtime::RuntimeMsg::CompactAll { request_id: 8105 })
    ));
    assert!(
        !el.publication.publication_gate.is_active(),
        "a new prune must not reacquire the gate ahead of restored control work"
    );
    assert!(
        el.actors.cloud_coordinator.cloud_wal_prune_worker.is_none(),
        "the next maintenance pass owns starting another prune"
    );
    Ok(())
}

/// A cleanup worker has finished and still owns the gate, and another segment
/// is ready to be cleaned up.
fn event_loop_with_finished_cleanup_and_ready_segment(
) -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let storage = el.actors.cloud_coordinator.hybrid_storage.as_ref();
    storage
        .unwrap()
        .enable_ephemeral_sst_cache(64 * 1024 * 1024);
    seed_cloud_prune_candidate(&mut el, 81, 81);
    el.state.wal.frontiers.set_cloud_durable_for_test(81);
    add_valid_manifest_sst_for_test(&mut el, "covered.sst", 81);
    el.actors.cloud_coordinator.cloud_maintenance.next =
        super::super::cloud_maintenance::MaintenanceTask::WalRetirement;
    assert!(el
        .publication
        .publication_gate
        .try_acquire(crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune));
    let finished = std::thread::spawn(|| {});
    while !finished.is_finished() {
        std::thread::yield_now();
    }
    el.actors.cloud_coordinator.cloud_wal_prune_worker = Some(finished);
    Ok(el)
}

#[test]
fn should_handle_a_parked_compaction_result_when_wal_cleanup_is_ready_again(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use crate::runtime::actors::compaction::publication::{
        CompactionPublicationToken, CompactionPublishCompletion, CompactionPublishPhase,
    };

    // Arrange
    let mut el = event_loop_with_finished_cleanup_and_ready_segment()?;
    el.publication.deferred_compaction_result = Some(CompactionPublishCompletion {
        selected: None,
        token: CompactionPublicationToken {
            request_id: 8_110,
            attempt: 1,
            writer_epoch: el.state.writer_epoch,
            cf_id: 0,
            target_level: 1,
            output_generation: 10,
            input_ssts: vec!["input.sst".into()],
            output_ssts: vec!["output.sst".into()],
            started_at: None,
        },
        phase: CompactionPublishPhase::IntentCleared,
        result: Ok(()),
    });

    // Act: the first pass frees the gate, the second can use it.
    el.background_progress(None);
    el.background_progress(None);

    // Assert
    assert!(
        el.publication.deferred_compaction_result.is_none(),
        "the next cleanup must not take the gate before the parked result"
    );
    drain_prune_completion_for_test(&mut el);
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    Ok(())
}

#[test]
fn should_wait_before_the_next_wal_cleanup_when_one_failed(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the committed manifest cannot be read, so cleanup fails.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    seed_cloud_prune_candidate(&mut el, 81, 81);
    seed_cloud_prune_candidate(&mut el, 82, 82);
    el.state.wal.frontiers.set_cloud_durable_for_test(82);
    add_valid_manifest_sst_for_test(&mut el, "covered.sst", 82);
    let (body_path, body) = remove_committed_manifest_body_for_test(&el)?;
    el.prune_cloud_wal_segments_covered_by_manifest();
    assert!(el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some());
    drain_prune_completion_for_test(&mut el);

    // Act
    el.prune_cloud_wal_segments_covered_by_manifest();
    let started_at_once = el.actors.cloud_coordinator.cloud_wal_prune_worker.is_some();
    drain_prune_completion_for_test(&mut el);
    write_test_file(body_path, &body);
    retry_cleanup_now_for_test(&mut el);

    // Assert
    assert!(
        !started_at_once,
        "a failed cleanup must wait before it retries"
    );
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(81));
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(82));
    Ok(())
}

#[test]
fn should_wake_an_idle_engine_when_a_failed_wal_cleanup_is_due(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: two segments fail together in one cleanup.
    let mut el = event_loop_with_finished_cleanup_and_ready_segment()?;
    seed_cloud_prune_candidate(&mut el, 82, 82);
    el.state.wal.frontiers.set_cloud_durable_for_test(82);
    add_valid_manifest_sst_for_test(&mut el, "newer.sst", 82);
    el.pipeline
        .background_compaction_schedule
        .defer_for(Duration::from_secs(600));
    remove_committed_manifest_body_for_test(&el)?;
    let delay = |el: &EventLoop| {
        let cloud_wal = &el.actors.cloud_coordinator.cloud_wal;
        cloud_wal.catalog_retirement_retry.delay()
    };
    let first = delay(&el);

    // Act
    el.background_progress(None);
    drain_prune_completion_for_test(&mut el);
    let after_one_attempt = delay(&el);
    let wake = el.idle_progress_timeout();
    el.actors
        .cloud_coordinator
        .cloud_wal
        .expedite_catalog_retirement_retry();
    let wake_when_due = el.idle_progress_timeout();
    el.background_progress(None);
    drain_prune_completion_for_test(&mut el);

    // Assert
    assert_eq!(after_one_attempt, first, "a batch counts as one failure");
    assert_eq!(
        delay(&el),
        first * 2,
        "a second failed attempt waits longer"
    );
    assert!(wake.is_some_and(|wake| wake > Duration::ZERO && wake <= first));
    assert!(
        wake_when_due.is_some_and(|wake| wake > Duration::ZERO && wake < first),
        "a due retry must wake the loop without spinning it"
    );
    Ok(())
}

/// Takes the committed manifest out of the store and returns it.
fn remove_committed_manifest_body_for_test(
    el: &EventLoop,
) -> cntryl_midge_core::common::MidgeResult<(std::path::PathBuf, Vec<u8>)> {
    let store = el.authority.fencing.leader_store.as_ref().unwrap();
    let cntryl_midge_durability::lease::CloudMetadataHead::Committed(generation) =
        store.read_committed_metadata(Duration::from_secs(5))?
    else {
        panic!("committed fixture")
    };
    let object = generation.objects.first().unwrap();
    let path = el
        .state
        .db_path
        .join("cloud_store")
        .join(&object.object_key);
    let body = std::fs::read(&path)?;
    std::fs::remove_file(&path)?;
    Ok((path, body))
}

#[test]
fn should_ignore_listing_only_ssts_when_deciding_remote_wal_cleanup(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let max_sequence = 10;
    seed_cloud_prune_candidate(&mut el, segment_id, max_sequence);
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    assert_eq!(test_flush_frontier(&el.state.manifest, 0), 0);
    write_test_file(
        remote_sst_path_for_test(&el, "uploaded-but-uncommitted.sst"),
        b"listing-only object",
    );

    el.prune_cloud_wal_segments_covered_by_manifest();
    drain_prune_completion_for_test(&mut el);

    // Act
    // Assert
    assert!(
        remote_wal_path_for_test(&el, segment_id).exists(),
        "uploaded but uncommitted SST objects must not establish WAL cleanup coverage"
    );

    Ok(())
}

#[test]
fn should_keep_local_wal_when_remote_wal_readback_fails_after_cloud_ack(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let segment_id = 1;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    write_test_file(local_wal.clone(), b"local wal still needed");

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence: 1,
    });

    // Act
    // Assert
    assert!(
        local_wal.exists(),
        "local WAL must be retained when the remote WAL cannot be read back after CloudAck"
    );

    Ok(())
}

#[test]
fn should_validate_uncached_cloud_ack_before_local_wal_removal(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 501u64;
    let (seq, deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id,
            cf_id: 0,
            key: Bytes::from_static(b"unproven-ack"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    // Act
    // Assert
    assert!(deferred, "CloudAsync append should wait for CloudAck");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id,
            sequence: seq,
        }));

    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    assert!(
        local_wal.exists(),
        "sealed local WAL should exist before ack"
    );

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    assert!(
        !local_wal.exists(),
        "valid remote WAL should be proven directly before local removal"
    );

    Ok(())
}

#[test]
fn should_reject_cloud_ack_given_remote_wal_from_different_writer_epoch(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let (sequence, _) = event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 502,
            cf_id: 0,
            key: Bytes::from_static(b"current-writer"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    let (segment_id, max_sequence) = seal_segment_for_test(&mut event_loop)?;
    assert_eq!(sequence, max_sequence);
    let local_wal = event_loop
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let stale_record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        Bytes::from_static(b"stale-writer"),
        Some(Bytes::from_static(b"value")),
        max_sequence,
    );
    let payload = cntryl_midge_durability::wal::encoding::encode(&stale_record)
        .expect("encode stale WAL record");
    let mut stale_bytes = Vec::new();
    cntryl_midge_durability::wal::frame::append_frame(&mut stale_bytes, &payload)
        .expect("frame stale WAL record");
    write_test_file(
        remote_wal_path_for_test(&event_loop, segment_id),
        &stale_bytes,
    );

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 0);
    assert!(local_wal.exists(), "unmatched local WAL must be retained");
    assert!(event_loop.state.persistence_anomaly_detected());
    Ok(())
}

#[test]
fn should_reject_cloud_ack_given_writer_fenced_after_upload_was_enqueued(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let healthy = Arc::new(AtomicBool::new(true));
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    event_loop.authority.fencing.lease_healthy = Some(Arc::clone(&healthy));
    let (sequence, _) = event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 503,
            cf_id: 0,
            key: Bytes::from_static(b"fenced-before-ack"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    let (segment_id, max_sequence) = seal_segment_for_test(&mut event_loop)?;
    assert_eq!(sequence, max_sequence);
    let local_path = event_loop
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    healthy.store(false, Ordering::Release);

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 0);
    assert!(local_path.exists(), "fenced ACK must retain the local WAL");
    assert!(event_loop.state.persistence_anomaly_detected());
    Ok(())
}

#[test]
fn should_not_advance_cloud_durability_across_unacked_segment_gap(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;

    let first_request = 601u64;
    let (first_seq, first_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: first_request,
            cf_id: 0,
            key: Bytes::from_static(b"gap-first"),
            value: Some(Bytes::from_static(b"value-1")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    // Act
    // Assert
    assert!(first_deferred, "CloudAsync first append should defer");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: first_request,
            sequence: first_seq,
        }));
    let (first_segment, first_max_sequence) = seal_segment_for_test(&mut el)?;

    let second_request = 602u64;
    let (second_seq, second_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: second_request,
            cf_id: 0,
            key: Bytes::from_static(b"gap-second"),
            value: Some(Bytes::from_static(b"value-2")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(second_deferred, "CloudAsync second append should defer");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: second_request,
            sequence: second_seq,
        }));
    let (second_segment, second_max_sequence) = seal_segment_for_test(&mut el)?;
    assert!(second_segment > first_segment);
    let second_local_wal =
        el.state
            .host_wal_dir()
            .join(cntryl_midge_durability::wal::segment_file_name(
                second_segment,
            ));

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second_segment,
        max_sequence: second_max_sequence,
    });

    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        0,
        "cloud durable frontier must not jump across an unacked segment"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(second_segment),
        "later acknowledgement must remain buffered until the earlier gap closes"
    );
    assert!(
        second_local_wal.exists(),
        "local WAL for an out-of-order ack must remain until earlier segments are durable"
    );

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first_segment,
        max_sequence: first_max_sequence,
    });

    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        second_max_sequence,
        "frontier should advance through the contiguous acked segment range once the gap closes"
    );
    assert!(
        el.pipeline
            .durability
            .cloud_segment_max_sequence(second_segment)
            .is_none(),
        "contiguous inflight acknowledgement bookkeeping must drain after the gap closes"
    );
    assert!(
        !second_local_wal.exists(),
        "local WAL can be removed after the contiguous cloud durable frontier covers it"
    );

    Ok(())
}

#[test]
fn should_drop_buffered_cloud_acks_when_earlier_segment_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;

    let first_request = 611u64;
    let (first_seq, first_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: first_request,
            cf_id: 0,
            key: Bytes::from_static(b"fail-gap-first"),
            value: Some(Bytes::from_static(b"value-1")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    // Act
    // Assert
    assert!(first_deferred, "CloudAsync first append should defer");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: first_request,
            sequence: first_seq,
        }));
    let (first_segment, _) = seal_segment_for_test(&mut el)?;

    let second_request = 612u64;
    let (second_seq, second_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: second_request,
            cf_id: 0,
            key: Bytes::from_static(b"fail-gap-second"),
            value: Some(Bytes::from_static(b"value-2")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(second_deferred, "CloudAsync second append should defer");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: second_request,
            sequence: second_seq,
        }));
    let (second_segment, second_max_sequence) = seal_segment_for_test(&mut el)?;

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second_segment,
        max_sequence: second_max_sequence,
    });
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(second_segment),
        "later ack should be buffered while an earlier segment is unacked"
    );

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id: first_segment,
        error: "injected upload failure".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        0,
        "failure of the earlier segment must not let a buffered later ack advance durability"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .acks()
            .contains(second_segment),
        "later verified ACK bookkeeping must remain buffered behind an earlier gap"
    );
    assert!(el.state.persistence_anomaly_detected());

    Ok(())
}

#[test]
fn should_keep_local_wal_when_cached_remote_wal_proof_becomes_stale_before_cloud_ack(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 502u64;
    let (seq, deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id,
            cf_id: 0,
            key: Bytes::from_static(b"stale-proof-ack"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    // Act
    // Assert
    assert!(deferred, "CloudAsync append should wait for CloudAck");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id,
            sequence: seq,
        }));

    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    cloud_persistence(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    )
    .publish_remote_wal_segment(
        segment_id,
        max_sequence,
        &cntryl_midge_core::io::FsLocation::host_file(&local_wal),
        el.state.writer_epoch,
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
    )
    .expect("establish authoritative remote WAL publication");
    std::fs::remove_file(remote_wal_path_for_test(&el, segment_id))
        .expect("delete remote WAL after proof");

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    assert!(
        local_wal.exists(),
        "local WAL must be retained when cached remote proof becomes stale before CloudAck"
    );

    Ok(())
}

#[test]
fn should_retry_auto_flush_when_backpressure_releases() -> cntryl_midge_core::common::MidgeResult<()>
{
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_write_stalled(true);
    el.state.limits.memtable_flush_threshold = 1024;
    el.state.limits.memtable_size_limit = 1024 * 1024;
    el.state.sequence = 1;
    {
        let cf = el.state.get_cf(0).expect("default cf");
        cf.memtable
            .put_with_seq(b"retry-key".to_vec(), vec![0xA5; 2048], 1, None)
            .expect("seed memtable");
    }
    el.state.total_memtable_bytes = el
        .state
        .get_cf(0)
        .expect("default cf")
        .memtable
        .size_bytes();

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::BackpressureOff);

    // Act
    // Assert
    assert!(!el.state.write_stalled());
    assert!(
        el.state.manifest.files.iter().any(|file| file.cf_id == 0),
        "backpressure release should retry the pending auto-flush"
    );

    Ok(())
}

#[test]
fn should_not_advance_cloud_frontier_across_failed_segment_gap(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let (first_seq, first_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 701,
            cf_id: 0,
            key: Bytes::from_static(b"frontier-gap-first"),
            value: Some(Bytes::from_static(b"value-1")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(first_deferred);
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: 701,
            sequence: first_seq,
        }));
    let (first_segment, first_max_sequence) = seal_segment_for_test(&mut el)?;

    let (second_seq, second_deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 702,
            cf_id: 0,
            key: Bytes::from_static(b"frontier-gap-second"),
            value: Some(Bytes::from_static(b"value-2")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(second_deferred);
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id: 702,
            sequence: second_seq,
        }));
    let (second_segment, second_max_sequence) = seal_segment_for_test(&mut el)?;

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id: first_segment,
        error: "injected upload failure".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second_segment,
        max_sequence: second_max_sequence,
    });

    // Assert
    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        0,
        "a later cloud ACK must not skip an earlier failed segment"
    );

    // A retry ACK for the failed segment closes the gap and may advance
    // the contiguous frontier through the already-verified later segment.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first_segment,
        max_sequence: first_max_sequence,
    });
    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        second_max_sequence,
        "the frontier should advance only after the failed segment is durable"
    );

    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retry_background_cloud_seal_after_failpoint_before_rotate(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;

    let ops = vec![crate::runtime::TransactionOp::Put {
        cf_id: 0,
        key: bytes::Bytes::from_static(b"buffered-seal-key"),
        value: bytes::Bytes::from_static(b"buffered-seal-value"),
        ttl_seconds: None,
        insert_only: false,
    }];
    let (last_sequence, _op_count, deferred) = el.actors.wal_actor.append_transaction(
        &mut el.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 301,
            ops,
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    // Act
    // Assert
    assert!(
        deferred,
        "buffered transaction should defer cloud durability"
    );

    let failed_segment = el.state.wal.open_segment();
    fail::cfg(
        "midge::cloud::inject_fail_after_wal_flush_before_rotate",
        "return",
    )
    .expect("configure cloud seal failpoint");

    let first_error = el
        .seal_current_cloud_segment()
        .expect_err("first seal should fail before rotate");
    match first_error {
        cntryl_midge_core::common::MidgeError::Internal(message) => {
            assert!(
                message.contains("cloud seal failed after WAL flush before rotate"),
                "unexpected failpoint error: {message}"
            );
        }
        other => panic!("unexpected seal failure: {other:?}"),
    }
    assert_eq!(
        el.state.wal.open_segment(),
        failed_segment,
        "failed seal must not advance the current WAL segment"
    );
    assert!(
        el.state.wal.pending_writes > 0,
        "failed seal must preserve buffered WAL accounting for retry"
    );
    assert!(
        el.actors.wal_actor.bytes_since_sync() > 0,
        "failed seal must preserve buffered byte accounting for retry"
    );
    assert!(!el.has_actionable_work(), "seal retry must back off");
    std::thread::sleep(Duration::from_millis(15));
    assert!(el.has_actionable_work(), "seal retry must become due");

    fail::remove("midge::cloud::inject_fail_after_wal_flush_before_rotate");

    assert_background_cloud_seal_retry(&mut el, failed_segment, last_sequence)?;

    scenario.teardown();
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_background_cloud_seal_retry(
    el: &mut EventLoop,
    failed_segment: u64,
    last_sequence: u64,
) -> cntryl_midge_core::common::MidgeResult<()> {
    let sealed = el
        .seal_current_cloud_segment()?
        .expect("retry should seal and enqueue the same WAL segment");
    assert_eq!(
        sealed.0, failed_segment,
        "retry should seal the same WAL segment after the failpoint clears"
    );
    assert_eq!(
        sealed.1, last_sequence,
        "retry should preserve the original max sequence for the segment"
    );
    assert_eq!(
        el.state.wal.open_segment(),
        failed_segment + 1,
        "successful retry should advance to the next WAL segment"
    );
    assert_eq!(
        el.state.wal.pending_writes, 0,
        "successful retry should clear buffered WAL accounting"
    );
    assert_eq!(
        el.actors.wal_actor.bytes_since_sync(),
        0,
        "successful retry should clear buffered byte accounting"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage")
            .pending_upload_count()
            > 0,
        "successful retry should enqueue the sealed segment for upload"
    );

    Ok(())
}

#[test]
fn should_back_off_forced_cloud_seal_when_older_segment_awaits_admission(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    el.actors.cloud_coordinator.cloud_wal.queue_sealed(41, 1);
    el.actors
        .cloud_coordinator
        .cloud_wal
        .defer_uploads_for_memory();
    el.pipeline.durability.mark_cloud_seal_retry_needed();

    // Act
    let error = el
        .seal_current_cloud_segment()
        .expect_err("an older runtime-owned WAL must block a later seal");

    // Assert
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::WriteStall(message)
            if message.contains("awaiting upload admission")
    ));
    assert!(
        !el.has_actionable_work(),
        "a failed forced seal must not immediately re-enter the event loop"
    );
    std::thread::sleep(Duration::from_millis(15));
    assert!(
        el.has_actionable_work(),
        "the retained seal or upload obligation must become due after backoff"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_upload_obligation_given_failure_after_cloud_wal_rotation(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let (sequence, deferred) = event_loop.actors.wal_actor.append_single_op(
        &mut event_loop.state,
        crate::runtime::actors::wal::AppendParams {
            request_id: 302,
            cf_id: 0,
            key: Bytes::from_static(b"post-rotate-failure"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    let segment_id = event_loop.state.wal.open_segment();
    fail::cfg(
        "midge::cloud::inject_fail_after_wal_rotate_before_enqueue",
        "return",
    )
    .expect("configure post-rotate failpoint");

    // Act
    let error = event_loop
        .seal_current_cloud_segment()
        .expect_err("post-rotate failpoint should interrupt enqueue");

    // Assert
    assert!(deferred);
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::Internal(message)
            if message.contains("after WAL rotate before enqueue")
    ));
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(sequence)
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(sequence),
        "the rotated segment must occupy the frontier gap before enqueue"
    );
    assert_eq!(event_loop.state.wal.pending_writes, 0);

    fail::remove("midge::cloud::inject_fail_after_wal_rotate_before_enqueue");
    event_loop.drain_cloud_wal_upload_backlog();
    assert!(event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .get(segment_id)
        .is_none());
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .map_or(0, |storage| storage.pending_upload_count()),
        1
    );
    drop(scenario);
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_transfer_cloud_seal_to_backlog_when_coordinator_rotation_mismatches(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let max_sequence = append_cloud_async_put(&mut event_loop)?;
    let segment_id = event_loop.state.wal.open_segment();
    let request_ids = [90_301_u64, 90_302];
    let responses = request_ids.map(|request_id| {
        let response = event_loop
            .routing
            .router
            .register(request_id, "CloudDurability");
        event_loop
            .pipeline
            .durability
            .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });
        response
    });
    fail::cfg(
        "midge::cloud::inject_coordinator_drift_after_wal_rotation",
        "return",
    )
    .expect("configure coordinator drift after actor rotation");

    // Act
    let error = event_loop
        .seal_current_cloud_segment()
        .expect_err("coordinator mismatch must remain visible to the caller");

    // Assert
    assert!(matches!(
        error,
        cntryl_midge_core::common::MidgeError::Internal(message)
            if message.contains("durability generation drift")
    ));
    assert_eq!(event_loop.state.wal.open_segment(), segment_id + 1);
    assert_eq!(event_loop.state.wal.pending_writes, 0);
    assert_eq!(event_loop.actors.wal_actor.bytes_since_sync(), 0);
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "the sealed segment must transfer to runtime retry ownership"
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(max_sequence),
        "the sealed segment must retain its inflight frontier gap"
    );
    assert!(event_loop.state.persistence_anomaly_detected());
    assert!(event_loop.actors.wal_actor.is_fenced());
    assert!(event_loop.pipeline.wal_transition.is_fenced());
    assert!(!event_loop.pipeline.durability.has_pending_waiters());
    assert!(!event_loop.pipeline.durability.cloud_seal_retry_needed());
    for (request_id, response) in request_ids.into_iter().zip(responses) {
        assert!(matches!(
            response.recv_timeout(Duration::from_secs(1)),
            Ok(RuntimeResponse::Error {
                request_id: failed_request_id,
                error: cntryl_midge_core::common::MidgeError::Internal(message),
            }) if failed_request_id == request_id
                && message.contains("durability generation drift")
        ));
        assert!(
            response.try_recv().is_err(),
            "each affected waiter must fail exactly once"
        );
    }
    assert_eq!(
        event_loop.pipeline.durability.current_key(),
        segment_id + 1,
        "coordinator must reset to the actor's replacement segment"
    );
    fail::remove("midge::cloud::inject_coordinator_drift_after_wal_rotation");
    scenario.teardown();
    Ok(())
}

#[cfg(feature = "failpoints")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloudSealBoundaryOutcome {
    Reversible,
    FencedBeforeReceipt,
    FencedAfterReceipt,
}

#[cfg(feature = "failpoints")]
fn cloud_seal_outcome(
    boundary: crate::runtime::wal_transition_boundary::WalTransitionBoundary,
) -> CloudSealBoundaryOutcome {
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;

    match boundary {
        WalTransitionBoundary::AfterSealDigest
        | WalTransitionBoundary::BeforeSegmentCreate
        | WalTransitionBoundary::AfterSegmentCreate => CloudSealBoundaryOutcome::Reversible,
        // The footer is the first irreversible step (#843).
        WalTransitionBoundary::AfterFooter | WalTransitionBoundary::AfterLedgerRotate => {
            CloudSealBoundaryOutcome::FencedBeforeReceipt
        }
        WalTransitionBoundary::BeforeCoordinatorCommit
        | WalTransitionBoundary::AfterCoordinatorCommit
        | WalTransitionBoundary::BeforeSegmentRegistration
        | WalTransitionBoundary::AfterSegmentRegistration
        | WalTransitionBoundary::BeforeAccountingTransfer
        | WalTransitionBoundary::AfterAccountingTransfer => {
            CloudSealBoundaryOutcome::FencedAfterReceipt
        }
        other => panic!("cloud seal matrix has no expectation for {other:?}"),
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retain_cloud_seal_ownership_at_every_cross_component_boundary(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;

    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    for boundary in WalTransitionBoundary::CLOUD_SEAL_BOUNDARIES {
        let expected = cloud_seal_outcome(boundary);
        let mut event_loop = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        let max_sequence = append_cloud_async_put(&mut event_loop)?;
        let segment_id = event_loop.state.wal.open_segment();
        let pending_before = event_loop.state.wal.pending_writes;
        let request_id = 90_400 + segment_id;
        let response = event_loop
            .routing
            .router
            .register(request_id, "CloudDurability");
        event_loop
            .pipeline
            .durability
            .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });
        fail::cfg(boundary.failpoint_name(), "return")
            .expect("configure cloud seal transition boundary");

        // Act
        let error = event_loop
            .seal_current_cloud_segment()
            .expect_err("configured boundary must interrupt cloud seal");
        fail::remove(boundary.failpoint_name());

        // Assert
        assert!(
            matches!(error, cntryl_midge_core::common::MidgeError::Internal(_)),
            "{boundary:?}"
        );
        assert!(
            event_loop.actors.wal_actor.is_open() || event_loop.actors.wal_actor.is_fenced(),
            "{boundary:?}: actor must never rest mid-transition"
        );
        let fenced = expected != CloudSealBoundaryOutcome::Reversible;
        assert_eq!(
            event_loop.actors.wal_actor.is_fenced(),
            fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.pipeline.wal_transition.is_fenced(),
            fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.state.persistence_anomaly_detected(),
            fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop
                .pipeline
                .durability
                .cloud_durability_request_ids_at(segment_id),
            if fenced { Vec::new() } else { vec![request_id] },
            "{boundary:?}: a fenced seal fails its waiters, a rolled back seal keeps them"
        );
        match expected {
            CloudSealBoundaryOutcome::Reversible => assert_reversible_cloud_seal(
                &mut event_loop,
                boundary,
                segment_id,
                max_sequence,
                pending_before,
                request_id,
                &response,
            ),
            CloudSealBoundaryOutcome::FencedBeforeReceipt => {
                assert_cloud_seal_fenced_before_receipt(&mut event_loop, boundary, segment_id);
            }
            CloudSealBoundaryOutcome::FencedAfterReceipt => {
                assert_cloud_seal_fenced_after_receipt(&event_loop, segment_id, max_sequence);
            }
        }
        if fenced {
            assert!(matches!(
                response.recv_timeout(Duration::from_secs(1)),
                Ok(RuntimeResponse::Error { request_id: actual, .. }) if actual == request_id
            ));
            assert!(
                response.try_recv().is_err(),
                "waiter must terminate exactly once"
            );
        }
    }

    scenario.teardown();
    Ok(())
}

#[test]
fn should_defer_direct_cloud_seal_while_async_seal_is_in_flight(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut event_loop)?;
    let segment_id = event_loop.state.wal.open_segment();
    let request_id = 98_010;
    let deadline =
        cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(10));
    assert!(event_loop.start_cloud_seal_for_request(&deadline, request_id, sequence, false,)?);
    assert!(event_loop.pipeline.pending_cloud_seal.is_some());

    // Act
    let duplicate_seal = event_loop.seal_current_cloud_segment();

    // Assert: a second path cannot enter the transition owned by the async
    // seal, and the existing seal can finish without fencing the runtime.
    assert!(
        matches!(
            duplicate_seal,
            Err(cntryl_midge_core::common::MidgeError::WriteStall(_))
        ),
        "unexpected direct seal result while async seal owns the WAL: {duplicate_seal:?}"
    );
    assert_eq!(event_loop.state.wal.open_segment(), segment_id);
    assert!(!event_loop.pipeline.wal_transition.is_fenced());
    assert!(!event_loop.state.persistence_anomaly_detected());
    let deadline = Instant::now() + Duration::from_secs(10);
    while event_loop.pipeline.pending_cloud_seal.is_some() {
        event_loop.progress_cloud_seal();
        assert!(Instant::now() < deadline, "async cloud seal did not settle");
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[cfg(feature = "failpoints")]
fn assert_reversible_cloud_seal(
    event_loop: &mut EventLoop,
    boundary: crate::runtime::wal_transition_boundary::WalTransitionBoundary,
    segment_id: u64,
    max_sequence: u64,
    pending_before: usize,
    request_id: u64,
    response: &crossbeam::channel::Receiver<RuntimeResponse>,
) {
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;

    let sealed_path = event_loop
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let next_path =
        event_loop
            .state
            .host_wal_dir()
            .join(cntryl_midge_durability::wal::segment_file_name(
                segment_id + 1,
            ));
    assert_eq!(event_loop.state.wal.open_segment(), segment_id);
    assert_eq!(event_loop.pipeline.durability.current_key(), segment_id);
    assert_eq!(event_loop.state.wal.pending_writes, pending_before);
    assert!(sealed_path.exists(), "{boundary:?}: the open segment stays");
    assert_eq!(
        next_path.exists(),
        boundary == WalTransitionBoundary::AfterSegmentCreate,
        "{boundary:?}: only an unrecorded empty next segment may remain"
    );
    assert_eq!(
        Some(event_loop.state.wal.history.ledger().open_segment()),
        Some(segment_id),
        "{boundary:?}"
    );
    assert!(!event_loop
        .pipeline
        .wal_transition
        .segment_is_tracked(segment_id));
    assert!(event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .is_empty());
    assert!(response.try_recv().is_err(), "{boundary:?}");
    let retried = event_loop
        .seal_current_cloud_segment()
        .expect("reversible failure must be retryable");
    assert_eq!(retried, Some((segment_id, max_sequence)));
    assert_eq!(event_loop.state.wal.open_segment(), segment_id + 1);
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id),
        vec![request_id],
        "the retried seal must keep serving the original waiter"
    );
    assert!(response.try_recv().is_err());
}

#[cfg(feature = "failpoints")]
fn assert_cloud_seal_fenced_before_receipt(
    event_loop: &mut EventLoop,
    boundary: crate::runtime::wal_transition_boundary::WalTransitionBoundary,
    segment_id: u64,
) {
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;

    let sealed_path = event_loop
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    // Once the ledger recorded the rotation its open segment
    // moved; a footer alone leaves it. Only restart recovery,
    // which accepts the footer as the seal, may write again.
    let rotated = boundary == WalTransitionBoundary::AfterLedgerRotate;
    assert_eq!(
        event_loop.state.wal.open_segment(),
        segment_id + u64::from(rotated),
        "{boundary:?}"
    );
    assert_eq!(event_loop.pipeline.durability.current_key(), segment_id);
    assert!(
        sealed_path.exists(),
        "{boundary:?}: sealed file must survive"
    );
    assert_eq!(
        event_loop.actors.wal_actor.fenced_sealed_segment(),
        Some(segment_id),
        "{boundary:?}"
    );
    assert_eq!(
        event_loop.pipeline.wal_transition.fenced_sealed_segment(),
        Some(segment_id),
        "{boundary:?}: the orphaned seal must be recorded for restart"
    );
    assert!(event_loop
        .pipeline
        .wal_transition
        .segment_is_tracked(segment_id));
    assert!(
        event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .is_empty(),
        "{boundary:?}: no receipt means nothing may be enqueued"
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        None
    );
    assert!(matches!(
        event_loop.seal_current_cloud_segment(),
        Err(cntryl_midge_core::common::MidgeError::RecoveryFailed(_))
    ));
}

#[cfg(feature = "failpoints")]
fn assert_cloud_seal_fenced_after_receipt(
    event_loop: &EventLoop,
    segment_id: u64,
    max_sequence: u64,
) {
    assert_eq!(event_loop.state.wal.open_segment(), segment_id + 1);
    assert_eq!(event_loop.pipeline.durability.current_key(), segment_id + 1);
    assert_eq!(event_loop.state.wal.pending_writes, 0);
    assert_eq!(event_loop.state.wal.frontiers.local_durable(), max_sequence);
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence)
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(max_sequence)
    );
    assert!(event_loop
        .pipeline
        .wal_transition
        .segment_is_tracked(segment_id));
}

#[cfg(feature = "failpoints")]
#[test]
fn should_resolve_every_cloud_ack_boundary_without_losing_segment_ownership(
) -> cntryl_midge_core::common::MidgeResult<()> {
    use crate::runtime::wal_transition_boundary::WalTransitionBoundary;

    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let expected = |boundary: WalTransitionBoundary| match boundary {
        WalTransitionBoundary::BeforeAccountingTransfer => (false, true, false),
        WalTransitionBoundary::AfterAccountingTransfer
        | WalTransitionBoundary::BeforeWaiterCompletion => (true, true, false),
        WalTransitionBoundary::AfterCommitBeforeReturn => (true, false, true),
        other => panic!("cloud ack matrix has no expectation for {other:?}"),
    };

    for boundary in WalTransitionBoundary::CLOUD_ACK_BOUNDARIES {
        let (frontier_advanced, fenced, succeeded) = expected(boundary);
        let mut event_loop = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        append_cloud_async_put(&mut event_loop)?;
        let (segment_id, max_sequence) = seal_segment_for_test(&mut event_loop)?;
        let request_id = 90_500 + segment_id;
        let response = event_loop
            .routing
            .router
            .register(request_id, "CloudDurability");
        event_loop
            .pipeline
            .durability
            .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });
        fail::cfg(boundary.failpoint_name(), "return")
            .expect("configure cloud acknowledgement boundary");

        // Act
        event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
        fail::remove(boundary.failpoint_name());

        // Assert
        assert_eq!(
            event_loop.state.wal.frontiers.cloud_durable(),
            if frontier_advanced { max_sequence } else { 0 },
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.actors.wal_actor.is_fenced(),
            fenced,
            "{boundary:?}"
        );
        assert_eq!(
            event_loop.pipeline.wal_transition.is_fenced(),
            fenced,
            "{boundary:?}"
        );
        assert!(event_loop.state.persistence_anomaly_detected());
        assert!(!event_loop.pipeline.durability.has_pending_waiters());
        assert_eq!(
            event_loop
                .pipeline
                .durability
                .cloud_segment_max_sequence(segment_id),
            fenced.then_some(max_sequence),
            "{boundary:?}: uncommitted acknowledgement must retain inflight ownership"
        );
        assert_eq!(
            event_loop
                .pipeline
                .wal_transition
                .segment_is_tracked(segment_id),
            fenced,
            "{boundary:?}: only a fully committed acknowledgement may retire the obligation"
        );
        let terminal = response
            .recv_timeout(Duration::from_secs(1))
            .expect("cloud durability terminal outcome");
        if succeeded {
            assert!(matches!(
                terminal,
                RuntimeResponse::Ok { request_id: actual } if actual == request_id
            ));
        } else {
            assert!(matches!(
                terminal,
                RuntimeResponse::Error { request_id: actual, .. } if actual == request_id
            ));
        }
        assert!(
            response.try_recv().is_err(),
            "waiter must terminate exactly once"
        );
    }

    scenario.teardown();
    Ok(())
}

#[test]
fn should_ignore_stale_cloud_failure_for_segment_the_runtime_no_longer_owns(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut event_loop)?;
    let (segment_id, max_sequence) = seal_segment_for_test(&mut event_loop)?;
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), max_sequence);
    assert!(!event_loop
        .pipeline
        .wal_transition
        .segment_is_tracked(segment_id));
    let later_request = 90_601;
    let later_response = event_loop
        .routing
        .router
        .register(later_request, "CloudDurability");
    event_loop.pipeline.durability.queue_waiter_for_key(
        segment_id + 1,
        DurabilityWaiter::CloudDurability {
            request_id: later_request,
        },
    );

    // Act
    event_loop.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "late storage retry report".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    // Assert
    assert!(!event_loop.actors.wal_actor.is_fenced());
    assert!(!event_loop.pipeline.wal_transition.is_fenced());
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), max_sequence);
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id + 1),
        vec![later_request],
        "a stale event must not fail waiters on later segments"
    );
    assert!(later_response.try_recv().is_err());
    assert!(!event_loop.state.persistence_anomaly_detected());
    assert!(event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .is_empty());
    Ok(())
}

#[test]
fn should_reject_cloud_durability_wait_once_the_runtime_is_fenced(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut event_loop)?;
    let (segment_id, _) = seal_segment_for_test(&mut event_loop)?;
    let fence_error = cntryl_midge_core::common::MidgeError::Internal("injected fence".to_string());
    event_loop.fence_wal_transition(&fence_error, None);
    let request_id = 90_701;
    let response = event_loop
        .routing
        .router
        .register(request_id, "SealWalForCloud");

    // Act
    WalCoordinator::seal_for_cloud(&mut event_loop, request_id, sequence, true);

    // Assert
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Error {
            request_id: actual,
            error: cntryl_midge_core::common::MidgeError::RecoveryFailed(_),
        }) if actual == request_id
    ));
    assert!(
        !event_loop.pipeline.durability.has_pending_waiters(),
        "a fenced runtime must not queue a waiter it can never complete"
    );
    assert_eq!(
        event_loop
            .pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(sequence),
        "fencing must not drop inflight ownership"
    );
    Ok(())
}

#[test]
fn should_seal_cloud_wal_with_segment_max_sequence_not_global_sequence(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;

    let ops = vec![crate::runtime::TransactionOp::Put {
        cf_id: 0,
        key: bytes::Bytes::from_static(b"segment-max-key"),
        value: bytes::Bytes::from_static(b"segment-max-value"),
        ttl_seconds: None,
        insert_only: false,
    }];
    let (last_wal_sequence, _op_count, deferred) = el.actors.wal_actor.append_transaction(
        &mut el.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 303,
            ops,
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    // Act
    // Assert
    assert!(
        deferred,
        "CloudAsync transaction should defer cloud durability"
    );

    let global_sequence_without_wal_records = last_wal_sequence + 551;
    el.state.sequence = global_sequence_without_wal_records;

    let (segment_id, sealed_max_sequence) = el
        .seal_current_cloud_segment()?
        .expect("pending CloudAsync WAL records should seal a segment");

    assert_eq!(
            sealed_max_sequence, last_wal_sequence,
            "sealed WAL max sequence must come from records appended to the segment, not global runtime sequence"
        );
    assert_eq!(
        el.state.wal.frontiers.local_durable(),
        last_wal_sequence,
        "local durable frontier for the sealed segment should not advance past WAL contents"
    );

    let storage = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage");
    for _ in 0..100 {
        if storage
                .process_uploads()
                .iter()
                .any(|event| matches!(event, cntryl_midge_storage::StorageEvent::CloudAck { segment_id: acked, max_sequence } if *acked == segment_id && *max_sequence == last_wal_sequence))
            {
                break;
            }
        std::thread::sleep(Duration::from_millis(10));
    }

    cloud_persistence(storage)
        .publish_remote_wal_segment(
            segment_id,
            last_wal_sequence,
            &cntryl_midge_core::io::FsLocation::host_file(
                &el.state
                    .host_wal_dir()
                    .join(cntryl_midge_durability::wal::segment_file_name(segment_id)),
            ),
            el.state.writer_epoch,
            &cntryl_midge_core::common::OperationDeadline::unbounded(),
        )
        .expect("publish the actual segment frontier");
    cloud_persistence(storage)
        .verify_remote_wal_segment(segment_id, last_wal_sequence)
        .expect("remote WAL readback should prove the actual segment max sequence");
    let overproof = cloud_persistence(storage)
        .verify_remote_wal_segment(segment_id, global_sequence_without_wal_records)
        .expect_err("remote WAL readback must reject a frontier above the segment contents");
    assert!(
        overproof.contains("does not match expected") || overproof.contains("below expected"),
        "unexpected overproof validation error: {overproof}"
    );

    Ok(())
}

#[test]
fn should_not_enqueue_cloud_wal_segment_given_lease_unhealthy_when_sealing(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let ops = vec![crate::runtime::TransactionOp::Put {
        cf_id: 0,
        key: Bytes::from_static(b"fenced-seal-key"),
        value: Bytes::from_static(b"fenced-seal-value"),
        ttl_seconds: None,
        insert_only: false,
    }];
    event_loop.actors.wal_actor.append_transaction(
        &mut event_loop.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 304,
            ops,
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    event_loop.authority.fencing.lease_healthy = Some(Arc::new(AtomicBool::new(false)));
    let segment_id = event_loop.state.wal.open_segment();

    // Act
    let result = event_loop.seal_current_cloud_segment();

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::Fenced(_))
    ));
    assert_eq!(event_loop.state.wal.open_segment(), segment_id);
    assert_eq!(
        event_loop
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage")
            .pending_upload_count(),
        0,
        "a fenced writer must not enqueue a cloud WAL mutation"
    );
    Ok(())
}

/// A retry clock that only the test moves.
struct HandClock(Mutex<Instant>);

impl crate::runtime::retry_schedule::RetryClock for HandClock {
    fn now(&self) -> Instant {
        *self.0.lock().expect("clock lock")
    }
}

fn append_cloud_async_put(el: &mut EventLoop) -> cntryl_midge_core::common::MidgeResult<u64> {
    let ops = vec![crate::runtime::TransactionOp::Put {
        cf_id: 0,
        key: bytes::Bytes::from_static(b"strict-seal-key"),
        value: bytes::Bytes::from_static(b"strict-seal-value"),
        ttl_seconds: None,
        insert_only: false,
    }];
    let (last_sequence, _op_count, deferred) = el.actors.wal_actor.append_transaction(
        &mut el.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id: 302,
            ops,
            assertions: Vec::new(),
            durability_policy: Some(cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    assert!(
        deferred,
        "cloud-backed transaction should defer cloud durability"
    );
    Ok(last_sequence)
}

#[cfg(feature = "failpoints")]
fn expect_failed_seal_response(
    el: &mut EventLoop,
    msg_rx: &crossbeam::channel::Receiver<RuntimeMsg>,
    fail_rx: &crossbeam::channel::Receiver<RuntimeResponse>,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let response = loop {
        el.progress_pass(msg_rx);
        match fail_rx.try_recv() {
            Ok(response) => break response,
            Err(crossbeam::channel::TryRecvError::Disconnected) => {
                panic!("failed strict response channel disconnected")
            }
            Err(crossbeam::channel::TryRecvError::Empty) => {
                assert!(
                    Instant::now() < deadline,
                    "failed strict response timed out"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    };
    match response {
        RuntimeResponse::Error { error, .. } => match error {
            cntryl_midge_core::common::MidgeError::Internal(message) => {
                assert!(
                    message.contains("cloud seal failed after WAL flush before rotate"),
                    "unexpected strict failure: {message}"
                );
            }
            other => panic!("unexpected strict failure: {other:?}"),
        },
        other => panic!("unexpected strict failure response: {other:?}"),
    }
}

#[cfg(feature = "failpoints")]
fn complete_retry_and_ack(
    el: &mut EventLoop,
    msg_rx: &crossbeam::channel::Receiver<RuntimeMsg>,
    last_sequence: u64,
    retry_request_id: u64,
    retry_rx: &crossbeam::channel::Receiver<RuntimeResponse>,
) {
    let seg_id = el
        .pipeline
        .durability
        .inflight_segment_for_sequence(last_sequence)
        .expect("inflight segment for strict retry");
    assert!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at_or_after(seg_id)
            .contains(&retry_request_id),
        "strict retry caller must remain attached to its inflight segment until CloudAck"
    );
    copy_local_segment_to_remote_wal_for_test(el, seg_id);
    cloud_persistence(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    )
    .publish_remote_wal_segment(
        seg_id,
        last_sequence,
        &cntryl_midge_core::io::FsLocation::host_file(
            &el.state
                .host_wal_dir()
                .join(cntryl_midge_durability::wal::segment_file_name(seg_id)),
        ),
        el.state.writer_epoch,
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
    )
    .expect("publish retry remote WAL for test CloudAck");
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: seg_id,
        max_sequence: last_sequence,
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    let response = loop {
        el.progress_pass(msg_rx);
        match retry_rx.try_recv() {
            Ok(response) => break response,
            Err(crossbeam::channel::TryRecvError::Disconnected) => {
                panic!("strict retry response channel disconnected")
            }
            Err(crossbeam::channel::TryRecvError::Empty) => {
                assert!(
                    Instant::now() < deadline,
                    "strict retry response timed out: cloud_durable={}, pending_waiters={}, request_registered={}, cloud_backlog_empty={}",
                    el.state.wal.frontiers.cloud_durable(),
                    el.pipeline.durability.has_pending_waiters(),
                    el.routing.router.registered_at(retry_request_id).is_some(),
                    el.actors.cloud_coordinator.cloud_wal.backlog().is_empty(),
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    };
    match response {
        RuntimeResponse::Ok { request_id } => assert_eq!(request_id, retry_request_id),
        other => panic!("unexpected strict retry response: {other:?}"),
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_retry_seal_wal_for_cloud_after_failpoint_before_rotate(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.pipeline
        .durability
        .set_cloud_seal_retry_clock(Arc::new(HandClock(Mutex::new(Instant::now()))));
    let last_sequence = append_cloud_async_put(&mut el)?;

    let fail_request_id = 401u64;
    let fail_rx = el.routing.router.register(fail_request_id, "TestRequest");
    fail::cfg(
        "midge::cloud::inject_fail_after_wal_flush_before_rotate",
        "return",
    )
    .expect("configure cloud seal failpoint");

    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    let outcome = el.handle_runtime_msg(
        RuntimeMsg::SealWalForCloud {
            request_id: fail_request_id,
            sequence: last_sequence,
            wait_for_ack: true,
        },
        &msg_rx,
    );
    // Act
    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Continue);
    expect_failed_seal_response(&mut el, &msg_rx, &fail_rx);
    assert!(
        el.state.wal.pending_writes > 0,
        "failed strict seal must preserve buffered WAL accounting for retry"
    );
    assert!(
        el.pipeline
            .durability
            .inflight_segment_for_sequence(last_sequence)
            .is_none(),
        "failed strict seal must not invent an inflight segment before rotate succeeds"
    );

    fail::remove("midge::cloud::inject_fail_after_wal_flush_before_rotate");

    let retry_request_id = 402u64;
    let retry_rx = el.routing.router.register(retry_request_id, "TestRequest");
    let outcome = el.handle_runtime_msg(
        RuntimeMsg::SealWalForCloud {
            request_id: retry_request_id,
            sequence: last_sequence,
            wait_for_ack: true,
        },
        &msg_rx,
    );
    assert_eq!(outcome, super::super::HandleOutcome::Continue);
    // The background retry still waits for its delay, so the caller's own
    // request starts the seal instead of queueing behind one.
    assert_eq!(el.deferred_wal_request_ids(), Vec::<u64>::new());
    assert_eq!(
        el.pending_cloud_seal_waiter_request_ids(),
        [retry_request_id]
    );
    progress_cloud_seal_with_waiters_until_inflight(
        &mut el,
        last_sequence,
        &[retry_request_id],
        &[],
    )?;
    complete_retry_and_ack(&mut el, &msg_rx, last_sequence, retry_request_id, &retry_rx);
    assert_eq!(
        el.state.wal.pending_writes, 0,
        "successful strict retry should clear buffered WAL accounting"
    );

    scenario.teardown();
    Ok(())
}

/// Counts `read_current` calls so a test can prove how many lease round trips a
/// single drain pass performs. Under `ProviderLeaderStore` each one is a cloud
/// GET, so the count is the cost being measured.
#[derive(Debug, Default)]
struct CountingLeaderStore {
    reads: std::sync::atomic::AtomicUsize,
    holder_id: String,
    epoch: u64,
}

#[derive(Debug)]
struct RecoveringMissingLeaderStore {
    present: AtomicBool,
    holder_id: String,
    epoch: u64,
}

impl RecoveringMissingLeaderStore {
    fn new(holder_id: &str, epoch: u64) -> Self {
        Self {
            present: AtomicBool::new(false),
            holder_id: holder_id.to_string(),
            epoch,
        }
    }

    fn restore(&self) {
        self.present.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
struct DelayedLeaderStore {
    delay: Duration,
    holder_id: String,
    epoch: u64,
}

#[derive(Debug)]
struct FailAfterFirstLeaderStore {
    reads: AtomicUsize,
    failure_delay: Duration,
    holder_id: String,
    epoch: u64,
}

impl FailAfterFirstLeaderStore {
    fn new(failure_delay: Duration, holder_id: &str, epoch: u64) -> Self {
        Self {
            reads: AtomicUsize::new(0),
            failure_delay,
            holder_id: holder_id.to_string(),
            epoch,
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl DelayedLeaderStore {
    fn new(delay: Duration, holder_id: &str, epoch: u64) -> Self {
        Self {
            delay,
            holder_id: holder_id.to_string(),
            epoch,
        }
    }
}

impl cntryl_midge_durability::lease::LeaderStore for DelayedLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(
            cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(
                "delayed test store does not acquire".to_string(),
            ),
        )
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        std::thread::sleep(self.delay);
        Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
            epoch: self.epoch,
            holder_id: self.holder_id.clone(),
            acquired_at: "2026-08-25T00:00:00Z".to_string(),
        }))
    }

    fn validate_epoch_with_timeout(
        &self,
        expected_holder_id: &str,
        expected_epoch: u64,
        timeout: Duration,
    ) -> Result<(), cntryl_midge_durability::lease::LeaseError> {
        std::thread::sleep(self.delay.min(timeout));
        if timeout < self.delay {
            return Err(cntryl_midge_durability::lease::LeaseError::RenewalFailed(
                format!("delayed leader validation timed out after {timeout:?}"),
            ));
        }
        if self.holder_id == expected_holder_id && self.epoch == expected_epoch {
            Ok(())
        } else {
            Err(cntryl_midge_durability::lease::LeaseError::RenewalFailed(format!(
                "epoch/holder mismatch: expected holder={expected_holder_id} epoch={expected_epoch}, found holder={} epoch={}",
                self.holder_id, self.epoch
            )))
        }
    }
}

impl cntryl_midge_durability::lease::LeaderStore for FailAfterFirstLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(
            cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(
                "failing test store does not acquire".to_string(),
            ),
        )
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
                epoch: self.epoch,
                holder_id: self.holder_id.clone(),
                acquired_at: "2026-08-25T00:00:00Z".to_string(),
            }));
        }
        std::thread::sleep(self.failure_delay);
        Err(cntryl_midge_durability::lease::LeaseError::RenewalFailed(
            "persistent delayed lease validation failure".to_string(),
        ))
    }
}

impl CountingLeaderStore {
    fn new(holder_id: &str, epoch: u64) -> Self {
        Self {
            reads: std::sync::atomic::AtomicUsize::new(0),
            holder_id: holder_id.to_string(),
            epoch,
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl cntryl_midge_durability::lease::LeaderStore for CountingLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(
            cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(
                "counting store does not acquire".to_string(),
            ),
        )
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(cntryl_midge_durability::lease::LeaderRecord {
            epoch: self.epoch,
            holder_id: self.holder_id.clone(),
            acquired_at: "2026-08-25T00:00:00Z".to_string(),
        }))
    }
}

impl cntryl_midge_durability::lease::LeaderStore for RecoveringMissingLeaderStore {
    fn acquire_leadership(
        &self,
        _holder_id: &str,
    ) -> Result<
        cntryl_midge_durability::lease::LeaderRecord,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Err(
            cntryl_midge_durability::lease::LeaseError::AcquisitionFailed(
                "recovering test store does not acquire".to_string(),
            ),
        )
    }

    fn read_current(
        &self,
    ) -> Result<
        Option<cntryl_midge_durability::lease::LeaderRecord>,
        cntryl_midge_durability::lease::LeaseError,
    > {
        Ok(self.present.load(Ordering::Acquire).then(|| {
            cntryl_midge_durability::lease::LeaderRecord {
                epoch: self.epoch,
                holder_id: self.holder_id.clone(),
                acquired_at: "2026-08-27T00:00:00Z".to_string(),
            }
        }))
    }
}

#[test]
fn should_reject_later_write_when_cloud_seal_cannot_find_leader_record(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut event_loop = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut event_loop)?;
    let lease_healthy = Arc::new(AtomicBool::new(true));
    let leader_store = Arc::new(RecoveringMissingLeaderStore::new("writer-1", 1));
    event_loop.authority.fencing.lease_healthy = Some(Arc::clone(&lease_healthy));
    event_loop.authority.fencing.leader_store =
        Some(Arc::clone(&leader_store) as Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    event_loop.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    let first_result = event_loop.seal_current_cloud_segment();
    let sequence_before = event_loop.state.sequence;
    let pending_writes_before = event_loop.state.wal.pending_writes;
    let wal_bytes_before = event_loop.actors.wal_actor.bytes_since_sync();
    leader_store.restore();
    let (_msg_tx, msg_rx) = crossbeam::channel::unbounded();
    let (response_tx, response_rx) = crossbeam::channel::bounded(1);

    // Act
    let outcome = WalCoordinator::apply_transaction(
        &mut event_loop,
        &msg_rx,
        ApplyTransactionRequest {
            charge: None,
            validation: None,
            request_id: 91_001,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: Bytes::from_static(b"write-after-missing-leader"),
                value: Bytes::from_static(b"must-not-enter-runtime"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: ConflictPolicy::LastWriteWins,
            caller: cntryl_midge_core::telemetry::CallerSpan::default(),
        },
        Some(response_tx),
    );
    let response = response_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("later write response");

    // Assert
    assert!(matches!(
        first_result,
        Err(cntryl_midge_core::common::MidgeError::Fenced(message))
            if message.contains("leader record missing")
    ));
    assert_eq!(outcome, super::super::HandleOutcome::Continue);
    assert!(matches!(
        response,
        RuntimeResponse::Error {
            request_id: 91_001,
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
        }
    ));
    assert!(!lease_healthy.load(Ordering::Acquire));
    assert_eq!(event_loop.state.sequence, sequence_before);
    assert_eq!(event_loop.state.wal.pending_writes, pending_writes_before);
    assert_eq!(
        event_loop.actors.wal_actor.bytes_since_sync(),
        wal_bytes_before
    );
    assert_eq!(
        event_loop
            .state
            .get_cf(0)
            .expect("default CF")
            .memtable
            .get(b"write-after-missing-leader")?,
        None
    );
    Ok(())
}

#[test]
fn should_validate_writer_lease_once_given_multi_segment_backlog_when_draining_uploads(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a CloudAsync loop holding several sealed WAL segments that still
    // need uploading, with a leader store that counts its lease round trips.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let leader_store = std::sync::Arc::new(CountingLeaderStore::new("writer-1", 1));
    el.authority.fencing.leader_store = Some(std::sync::Arc::clone(&leader_store)
        as std::sync::Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());

    let mut sealed = Vec::new();
    for _ in 0..4 {
        append_cloud_async_put(&mut el)?;
        sealed.push(seal_segment_without_remote_proof_for_test(&mut el)?);
    }
    for (segment_id, max_sequence) in &sealed {
        el.actors
            .cloud_coordinator
            .cloud_wal
            .queue_sealed(*segment_id, *max_sequence);
    }
    let before = leader_store.reads();

    // Act
    el.drain_cloud_wal_upload_backlog();

    // Assert
    assert!(
        el.actors.cloud_coordinator.cloud_wal.backlog().is_empty(),
        "the pass must actually drain every segment, or the count below is vacuous"
    );
    let lease_reads = leader_store.reads() - before;
    assert_eq!(
        lease_reads, 1,
        "one drain pass must validate the writer lease once, not once per segment"
    );
    Ok(())
}

#[test]
fn should_back_off_runtime_wal_admission_when_storage_queue_is_full(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: one sealed segment occupies the only storage queue slot while a
    // second accepted segment remains in the runtime-owned backlog.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first_segment, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second_segment, second_max_sequence) =
        seal_segment_without_remote_proof_for_test(&mut el)?;
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(
            el.state.db_path.join("bounded-retry-cloud"),
        )
        .expect("create bounded retry cloud storage"),
    );
    let storage = Arc::new(
        cntryl_midge_storage::HybridStorage::with_test_upload_limits(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            1,
            u64::MAX,
        ),
    );
    cloud_persistence(&storage).fence_cloud_wal_catalog(1)?;
    cloud_persistence(&storage).enqueue_wal_segment(
        &cntryl_midge_core::io::FsLocation::host_file(&el.state.host_wal_dir().join(
            cntryl_midge_durability::wal::segment_file_name(first_segment),
        )),
        first_segment,
        first_max_sequence,
    )?;
    el.set_hybrid_storage(Arc::clone(&storage));
    el.actors
        .cloud_coordinator
        .cloud_wal
        .queue_sealed(second_segment, second_max_sequence);
    let leader_store = Arc::new(CountingLeaderStore::new("writer-1", 1));
    el.authority.fencing.leader_store =
        Some(Arc::clone(&leader_store) as Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());

    // Act: the first pass discovers capacity pressure; an immediate second
    // pass must respect runtime backoff instead of repeating lease and WAL I/O.
    el.drain_cloud_wal_upload_backlog();
    let reads_after_full_queue = leader_store.reads();
    el.drain_cloud_wal_upload_backlog();

    // Assert
    assert_eq!(storage.pending_upload_count(), 1);
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(second_segment),
        Some(second_max_sequence)
    );
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .retry_timeout()
        .is_some());
    assert_eq!(
        leader_store.reads(),
        reads_after_full_queue,
        "a full queue must not trigger another provider lease read before backoff expires"
    );
    Ok(())
}

#[test]
fn should_derive_ack_deadline_from_waiting_caller_when_verifying_remote_segment(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a cloud-durability waiter that registered long enough ago that
    // its response budget is already spent.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let request_id = 90_101;
    let _rx = el.routing.router.register(request_id, "SealWalForCloud");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    assert_eq!(
        el.handle_runtime_msg(
            RuntimeMsg::SealWalForCloud {
                request_id,
                sequence,
                wait_for_ack: true,
            },
            &msg_rx,
        ),
        super::super::HandleOutcome::Continue
    );
    let segment_id = progress_cloud_seal_until_inflight(&mut el, sequence)?;

    // Act
    let request_ids = el
        .pipeline
        .durability
        .cloud_durability_request_ids_at(segment_id);

    // Assert: the ack path can see which caller it is serving, which is what
    // lets it bound its storage work by that caller's remaining budget.
    assert_eq!(
        request_ids,
        vec![request_id],
        "the ack path must be able to find the caller whose budget it shares"
    );
    assert!(
        el.routing.router.registered_at(request_id).is_some(),
        "the caller's start instant must still be resolvable"
    );
    Ok(())
}

#[test]
fn should_complete_accepted_wal_publication_given_abandoned_caller_when_every_waiter_gave_up(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a caller waits for a cloud-strict seal, then gives up.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let request_id = 90_201;
    let _rx = el.routing.router.register(request_id, "SealWalForCloud");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    assert_eq!(
        el.handle_runtime_msg(
            RuntimeMsg::SealWalForCloud {
                request_id,
                sequence,
                wait_for_ack: true,
            },
            &msg_rx,
        ),
        super::super::HandleOutcome::Continue
    );
    // The caller may abandon after admission; the event loop still owns the
    // accepted seal and must finish registering its segment before the ack.
    el.routing
        .router
        .abandon(request_id, Duration::from_millis(20));
    let segment_id = progress_cloud_seal_until_inflight(&mut el, sequence)?;
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);

    // Act: caller abandonment stops response delivery before upload ack.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence: sequence,
    });

    // Assert: caller abandonment only stops response delivery. The sealed WAL
    // is already an accepted durability obligation and must still close the
    // inflight gap so later strict waiters cannot stall behind it.
    assert!(
        !el.state.persistence_anomaly_detected(),
        "caller abandonment must not turn valid publication into a persistence failure"
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), sequence);
    assert!(
        el.pipeline
            .durability
            .inflight_segment_for_sequence(sequence)
            .is_none(),
        "callerless completion must retire the accepted inflight segment"
    );
    Ok(())
}

#[test]
fn should_use_latest_surviving_waiter_deadline_given_older_waiter_already_expired() {
    // Arrange: the first waiter has exhausted its response budget while a
    // newer waiter on the same segment still has substantial time remaining.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )
    .expect("create cloud event loop");
    el.routing.runtime_response_timeout = Duration::from_secs(1);
    let segment_id = 91_001;
    let old_request_id = 91_002;
    let new_request_id = 91_003;
    let now = Instant::now();
    let old_registered_at = now
        .checked_sub(Duration::from_secs(2))
        .expect("represent expired waiter start");
    let new_registered_at = now
        .checked_sub(Duration::from_millis(50))
        .expect("represent live waiter start");
    let _old_rx = el.routing.router.register_at_for_test(
        old_request_id,
        "SealWalForCloud",
        old_registered_at,
    );
    el.pipeline.durability.queue_waiter_for_key(
        segment_id,
        DurabilityWaiter::CloudDurability {
            request_id: old_request_id,
        },
    );
    let _new_rx = el.routing.router.register_at_for_test(
        new_request_id,
        "SealWalForCloud",
        new_registered_at,
    );
    el.pipeline.durability.queue_waiter_for_key(
        segment_id,
        DurabilityWaiter::CloudDurability {
            request_id: new_request_id,
        },
    );

    // Act
    let deadline = el.cloud_ack_deadline(segment_id);

    // Assert
    assert!(
        !deadline.is_expired(),
        "the expired older waiter must not cancel a newer caller's remaining budget"
    );
}

#[test]
fn should_preserve_later_segment_waiter_when_earlier_gap_waiter_expired(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: segment two cannot become durable until segment one closes its
    // frontier gap. Its newer caller therefore contributes budget to the
    // acknowledgement work for that earlier segment.
    let waiter_budget = Duration::from_secs(30);
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = waiter_budget;
    append_cloud_async_put(&mut el)?;
    let (first_segment, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second_segment, second_max_sequence) =
        seal_segment_without_remote_proof_for_test(&mut el)?;

    let first_request_id = 91_011;
    let second_request_id = 91_012;
    let now = Instant::now();
    let first_registered_at = now
        .checked_sub(waiter_budget + Duration::from_secs(1))
        .expect("represent expired gap waiter start");
    let second_registered_at = now
        .checked_sub(Duration::from_millis(50))
        .expect("represent live dependent waiter start");
    let first_rx = el.routing.router.register_at_for_test(
        first_request_id,
        "SealWalForCloud",
        first_registered_at,
    );
    el.pipeline.durability.queue_waiter_for_key(
        first_segment,
        DurabilityWaiter::CloudDurability {
            request_id: first_request_id,
        },
    );
    let second_rx = el.routing.router.register_at_for_test(
        second_request_id,
        "SealWalForCloud",
        second_registered_at,
    );
    el.pipeline.durability.queue_waiter_for_key(
        second_segment,
        DurabilityWaiter::CloudDurability {
            request_id: second_request_id,
        },
    );
    // Act: the first caller's budget is exhausted, but publication of its
    // segment is also required to serve the newer second caller.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first_segment,
        max_sequence: first_max_sequence,
    });

    // Assert: closing the first gap succeeds and does not prematurely drain
    // the still-live waiter attached to the dependent segment.
    assert!(matches!(
        first_rx.try_recv(),
        Ok(RuntimeResponse::Ok {
            request_id
        }) if request_id == first_request_id
    ));
    assert!(matches!(
        second_rx.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));
    assert_eq!(el.state.wal.frontiers.cloud_durable(), first_max_sequence);

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second_segment,
        max_sequence: second_max_sequence,
    });
    let second_response = second_rx.recv_timeout(waiter_budget);
    assert!(
        matches!(&second_response, Ok(RuntimeResponse::Ok { request_id }) if *request_id == second_request_id),
        "dependent waiter did not complete: {second_response:?}"
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), second_max_sequence);
    Ok(())
}

#[test]
fn should_preserve_earlier_waiter_when_later_segment_upload_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: two independently addressable inflight generations. A failure
    // in the later one does not prevent the earlier frontier from completing.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first_segment, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second_segment, _) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let first_request_id = 91_021;
    let second_request_id = 91_022;
    let first_rx = el
        .routing
        .router
        .register(first_request_id, "SealWalForCloud");
    let second_rx = el
        .routing
        .router
        .register(second_request_id, "SealWalForCloud");
    el.pipeline.durability.queue_waiter_for_key(
        first_segment,
        DurabilityWaiter::CloudDurability {
            request_id: first_request_id,
        },
    );
    el.pipeline.durability.queue_waiter_for_key(
        second_segment,
        DurabilityWaiter::CloudDurability {
            request_id: second_request_id,
        },
    );

    // Act: storage reports the later upload failure before the first
    // acknowledgement arrives.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id: second_segment,
        error: "injected later-segment failure".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    // Assert: only the failed generation and its dependents fail. Segment one
    // can still close normally when its valid acknowledgement arrives.
    assert!(matches!(
        second_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            request_id,
            ..
        }) if request_id == second_request_id
    ));
    assert!(matches!(
        first_rx.try_recv(),
        Err(crossbeam::channel::TryRecvError::Empty)
    ));

    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first_segment,
        max_sequence: first_max_sequence,
    });
    assert!(matches!(
        first_rx.try_recv(),
        Ok(RuntimeResponse::Ok { request_id }) if request_id == first_request_id
    ));
    Ok(())
}

#[test]
fn should_bound_strict_seal_lease_validation_given_request_deadline_is_exhausted(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a strict request has no response budget left. No provider lease
    // GET may start after that point, including the validations performed by
    // sealing and upload admission.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let leader_store = std::sync::Arc::new(CountingLeaderStore::new("writer-1", 1));
    el.authority.fencing.leader_store = Some(std::sync::Arc::clone(&leader_store)
        as std::sync::Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    el.routing.runtime_response_timeout = Duration::ZERO;
    let request_id = 91_101;
    let response_rx = el.routing.router.register(request_id, "SealWalForCloud");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::SealWalForCloud {
            request_id,
            sequence,
            wait_for_ack: true,
        },
        &msg_rx,
    );

    // Assert
    assert_eq!(
        leader_store.reads(),
        0,
        "an exhausted caller budget must prevent every strict-seal lease read"
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Timeout(_),
            ..
        })
    ));
    assert!(
        el.pipeline
            .durability
            .inflight_segment_for_sequence(sequence)
            .is_none(),
        "deadline expiry before sealing must leave the active WAL retryable"
    );
    Ok(())
}

#[test]
fn should_admit_async_cloud_flush_with_nonzero_remaining_caller_budget(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: queued time leaves less than the configured I/O timeout, but
    // enough caller budget for a bounded asynchronous flush. Capture the
    // existing registration timestamp instead of sleeping through that budget.
    let tmp = tempfile::tempdir().expect("create bounded strict-seal directory");
    let state = RuntimeState::new(tmp.path().to_path_buf(), false);
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(tmp.path().join("cloud-store"))
            .expect("create bounded strict-seal cloud backend"),
    );
    let storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        cloud,
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    cloud_persistence(&storage).fence_cloud_wal_catalog(1)?;
    let leader_store = Arc::new(CountingLeaderStore::new("writer-1", 1));
    let router = Arc::new(ResponseRouter::new());
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        storage_io_timeout: Duration::from_millis(150),
        runtime_response_timeout: Duration::from_millis(200),
        hybrid_storage: Some(storage),
        writer_epoch: 1,
        ..crate::runtime::RuntimeConfig::default()
    };
    let mut el = EventLoop::new(
        state,
        false,
        Arc::clone(&router),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    // Observe only the target seal's validation, after the real setup append.
    let authority: Arc<dyn cntryl_midge_durability::lease::LeaderStore> = leader_store.clone();
    el.actors
        .wal_actor
        .set_leader_store(Arc::clone(&authority), "writer-1".to_string());
    el.authority.fencing.leader_store = Some(authority);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    let active_segment = el.state.wal.open_segment();
    let request_id = 91_102;
    let registered_at = Instant::now()
        .checked_sub(Duration::from_millis(80))
        .expect("fixture supports original queued time");
    let response_rx = router.register_at_for_test(request_id, "SealWalForCloud", registered_at);
    let remaining = el.registered_request_deadline(request_id).remaining();
    assert!(remaining > Duration::ZERO && remaining < Duration::from_millis(150));
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    let last_synced_seq = el.state.wal.frontiers.last_synced();
    let local_durable_seq = el.state.wal.frontiers.local_durable();

    // Act
    assert_eq!(
        el.handle_runtime_msg(
            RuntimeMsg::SealWalForCloud {
                request_id,
                sequence,
                wait_for_ack: true,
            },
            &msg_rx,
        ),
        super::super::HandleOutcome::Continue
    );

    // Assert: any remaining caller budget admits the seal. The accepted
    // worker-owned sync remains pending until progress consumes its
    // completion.
    assert!(leader_store.reads() > 0, "real seal authority validation");
    let response = response_rx.try_recv();
    assert!(
        matches!(&response, Err(crossbeam::channel::TryRecvError::Empty)),
        "the caller remains pending after async seal admission: {response:?}"
    );
    assert!(
        el.pipeline.pending_cloud_seal.is_some(),
        "a nonzero remaining deadline must admit the worker-backed WAL flush"
    );
    assert_eq!(
        el.state.wal.open_segment(),
        active_segment,
        "deadline refusal before flush must leave the active WAL segment intact"
    );
    assert_eq!(
        el.state.wal.frontiers.last_synced(),
        last_synced_seq,
        "deadline refusal must not mark the active WAL as flushed"
    );
    assert_eq!(
        el.state.wal.frontiers.local_durable(),
        local_durable_seq,
        "deadline refusal must not advance local durability"
    );
    assert!(el.state.wal.pending_writes > 0);
    assert!(el.pipeline.durability.cloud_seal_retry_needed());
    Ok(())
}

#[test]
fn should_back_off_failed_cloud_seal_while_normal_requests_make_progress(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the first lease validation permits the WAL flush, then every
    // post-flush validation fails slowly. The active segment remains retryable.
    struct SealRetryClock(Mutex<Instant>);
    impl crate::runtime::retry_schedule::RetryClock for SealRetryClock {
        fn now(&self) -> Instant {
            *self.0.lock().unwrap()
        }
    }
    let retry_clock = Arc::new(SealRetryClock(Mutex::new(Instant::now())));
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.pipeline
        .durability
        .set_cloud_seal_retry_clock(retry_clock.clone());
    append_cloud_async_put(&mut el)?;
    // Finish the unrelated real name prefetch before installing the slow
    // lease fixture, so provider counts below describe WAL seal attempts.
    el.prefetch_flush_sst_names_if_due();
    assert!(el.state.sst_names.reserved_through.contains_key(&0));
    let leader_store = Arc::new(FailAfterFirstLeaderStore::new(
        Duration::from_millis(75),
        "writer-1",
        1,
    ));
    el.authority.fencing.leader_store =
        Some(Arc::clone(&leader_store) as Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    el.seal_current_cloud_segment()
        .expect_err("post-flush lease validation must fail");
    assert!(el.pipeline.durability.cloud_seal_retry_needed());
    let reads_after_failure = leader_store.reads();
    assert_eq!(reads_after_failure, 2);
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded::<RuntimeMsg>();
    let mut response_receivers = Vec::new();
    for request_id in 91_301..91_304 {
        response_receivers.push((request_id, el.routing.router.register(request_id, "Noop")));
        msg_tx
            .send(RuntimeMsg::Test(TestRuntimeMsg::Noop { request_id }))
            .expect("queue unrelated request");
    }

    // Act: process unrelated requests immediately after the failed attempt,
    // then drive two maintenance passes after the retry becomes due.
    for _ in 0..response_receivers.len() {
        let message = msg_rx.recv().expect("receive unrelated request");
        el.process_one(message, &msg_rx);
    }
    let reads_after_requests = leader_store.reads();
    *retry_clock.0.lock().unwrap() += Duration::from_millis(25);
    el.progress_pass(&msg_rx);
    let reads_after_due_retry = leader_store.reads();
    el.progress_pass(&msg_rx);

    // Assert
    assert_eq!(
        reads_after_requests, reads_after_failure,
        "normal requests must finish before the backoff admits another provider check"
    );
    for (request_id, response_rx) in response_receivers {
        assert!(matches!(
            response_rx.try_recv(),
            Ok(RuntimeResponse::Ok {
                request_id: response_id
            }) if response_id == request_id
        ));
    }
    assert_eq!(
        reads_after_due_retry,
        reads_after_failure + 1,
        "exactly one seal retry should run once the backoff expires"
    );
    assert_eq!(
        leader_store.reads(),
        reads_after_due_retry,
        "a failed due retry must re-arm backoff before another maintenance pass"
    );
    Ok(())
}

#[test]
fn should_requeue_publication_with_timeout_given_ack_deadline_expires_before_lease_check(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the upload completed, but its strict caller's shared deadline is
    // exhausted before acknowledgement validation begins.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let leader_store = std::sync::Arc::new(CountingLeaderStore::new("writer-1", 1));
    el.authority.fencing.leader_store = Some(std::sync::Arc::clone(&leader_store)
        as std::sync::Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    el.routing.runtime_response_timeout = Duration::ZERO;
    let request_id = 91_201;
    let response_rx = el.routing.router.register(request_id, "SealWalForCloud");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert_eq!(sequence, max_sequence);
    assert_eq!(
        leader_store.reads(),
        0,
        "acknowledgement lease validation must not start outside the caller deadline"
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Timeout(_),
            ..
        })
    ));
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "deadline expiry must requeue the accepted WAL obligation"
    );
    assert_eq!(
        el.pipeline
            .durability
            .inflight_segment_for_sequence(max_sequence),
        Some(segment_id),
        "failed acknowledgement must retain the inflight frontier gap"
    );
    Ok(())
}

#[test]
fn should_fence_wal_transition_when_lease_is_lost_after_catalog_publication(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the uploaded segment is valid and publishable. The first lease
    // check succeeds, then the check after the catalog CAS proves takeover.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let leader_store = Arc::new(FailAfterFirstLeaderStore::new(
        Duration::ZERO,
        "writer-1",
        1,
    ));
    el.authority.fencing.leader_store =
        Some(Arc::clone(&leader_store) as Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    let lease_healthy = Arc::new(AtomicBool::new(true));
    el.authority.fencing.lease_healthy = Some(Arc::clone(&lease_healthy));
    let request_id = 91_203;
    let response_rx = el.routing.router.register(request_id, "SealWalForCloud");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert: the remote CAS succeeded, but authority loss terminates the
    // paired WAL state machine and every waiter instead of requeuing the ack.
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    assert!(!lease_healthy.load(Ordering::Acquire));
    assert!(el.actors.wal_actor.is_fenced());
    assert!(el.pipeline.wal_transition.is_fenced());
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .get(segment_id)
        .is_none());
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            request_id: response_id,
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
        }) if response_id == request_id
    ));
    Ok(())
}

#[test]
fn should_requeue_known_wal_publication_when_sequence_range_is_inconsistent(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: recovery drift has already advanced the visible cloud frontier
    // to this inflight segment's maximum. The scoped idempotency interval is
    // therefore inconsistent, but ownership of the accepted local WAL remains
    // sufficient to retry publication.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    el.state
        .wal
        .frontiers
        .set_cloud_durable_for_test(max_sequence);
    let leader_store = std::sync::Arc::new(CountingLeaderStore::new("different-writer", 1));
    el.authority.fencing.leader_store = Some(std::sync::Arc::clone(&leader_store)
        as std::sync::Arc<dyn cntryl_midge_durability::lease::LeaderStore>);
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    let request_id = 91_202;
    let response_rx = el.routing.router.register(request_id, "SealWalForCloud");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act: lease validation fails before acknowledgement settlement.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "known accepted WAL must requeue even when its cache interval cannot be derived"
    );
    assert_eq!(
        el.pipeline
            .durability
            .inflight_segment_for_sequence(max_sequence),
        Some(segment_id)
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Fenced(_),
            ..
        })
    ));
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_resume_wal_upload_when_provider_recovers_after_attempts_are_exhausted(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: every upload attempt fails until the waiters' attempts are
    // spent, while the sealed local WAL remains an accepted obligation.
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let (_, max_sequence) = el
        .seal_current_cloud_segment()?
        .expect("seal cloud WAL for exhausted retry test");
    fail::cfg("midge::cloud::inject_fail_wal_upload", "return")
        .expect("configure WAL upload failures");

    // Act: exhaust the waiters' attempts, restore the provider, and continue
    // driving the event loop without reopening the database.
    let exhausted_deadline = Instant::now() + Duration::from_secs(2);
    while !el.state.persistence_anomaly_detected() && Instant::now() < exhausted_deadline {
        el.tick_hybrid_storage();
        std::thread::sleep(Duration::from_millis(5));
    }
    fail::remove("midge::cloud::inject_fail_wal_upload");
    // The recovered upload runs on the storage worker. Release the test's
    // process-global failpoint write lock before asking that worker to evaluate
    // its (now disabled) failpoint hooks.
    scenario.teardown();
    drop(test_guard);
    assert!(
        el.state.persistence_anomaly_detected(),
        "the upload must actually exhaust its waiters' attempts"
    );
    assert_eq!(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage")
            .pending_upload_count(),
        1,
        "the storage queue keeps a failed upload for its next retry"
    );
    assert!(
        el.actors.cloud_coordinator.cloud_wal.backlog().is_empty(),
        "exhausted attempts never hand the upload back to the runtime"
    );

    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    let recovery_deadline = Instant::now() + Duration::from_secs(120);
    while Instant::now() < recovery_deadline
        && el.state.wal.frontiers.cloud_durable() < max_sequence
    {
        el.progress_pass(&msg_rx);
        std::thread::sleep(Duration::from_millis(5));
    }

    // Assert
    assert_eq!(sequence, max_sequence);
    assert_eq!(
        el.state.wal.frontiers.cloud_durable(),
        max_sequence,
        "callerless retry must close the frontier after provider recovery"
    );
    assert!(el.actors.cloud_coordinator.cloud_wal.backlog().is_empty());
    Ok(())
}

fn submit_cloud_write(
    coordinator: &crate::engine::IngestCoordinator,
    handle: &crate::runtime::RuntimeHandle,
    root: &Arc<dyn cntryl_midge_core::io::Fs>,
    key: &'static [u8],
    spilled: bool,
) -> MidgeResult<u64> {
    use crate::runtime::transaction_spill::{TransactionMemoryPool, TransactionWriteSet};
    use crate::runtime::{SpilledTransactionSubmission, TransactionOp, TransactionSubmission};

    let op = TransactionOp::Put {
        cf_id: 0,
        key: Bytes::from_static(key),
        value: Bytes::from_static(b"value"),
        ttl_seconds: None,
        insert_only: false,
    };
    if spilled {
        let mut writes = TransactionWriteSet::new(
            Arc::new(TransactionMemoryPool::new(0)),
            root,
            false,
            crate::runtime::next_request_id()?,
        );
        writes.push(op)?;
        assert!(writes.has_spills());
        return coordinator.submit_spilled_ops(
            handle,
            SpilledTransactionSubmission {
                source: writes.take_source(),
                assertions: Vec::new(),
                durability_policy: Some(DurabilityPolicy::CloudAsync),
                start_sequence: 0,
                conflict_policy: ConflictPolicy::LastWriteWins,
                caller_span: cntryl_midge_core::telemetry::CallerSpan::default(),
            },
            false,
        );
    }
    coordinator.submit_ops(
        handle,
        TransactionSubmission {
            ops: vec![op],
            charge: None,
            assertions: Vec::new(),
            durability_policy: Some(DurabilityPolicy::CloudAsync),
            start_sequence: None,
            conflict_policy: ConflictPolicy::LastWriteWins,
        },
        false,
    )
}

fn commit_with_upload_backlog(
    el: &mut EventLoop,
    rx: &crossbeam::channel::Receiver<RuntimeMsg>,
) -> MidgeResult<()> {
    use crate::runtime::event_loop::durability_sync::AppliedTransaction;
    let RuntimeMsg::ApplyTransaction {
        request_id,
        ops,
        assertions,
        durability_policy,
        start_sequence,
        conflict_policy,
        ..
    } = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("first write")
    else {
        panic!("expected first transaction");
    };
    let (last_sequence, op_count, deferred) = el.actors.wal_actor.append_transaction(
        &mut el.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id,
            ops,
            assertions,
            durability_policy,
            start_sequence,
            conflict_policy,
        },
    )?;
    // The failed readback returns ownership to the runtime between application
    // and acknowledgement. The next write must recheck the resulting hint.
    seal_segment_owned_by_runtime_backlog_for_test(el)?;
    assert!(!el.state.should_hard_stall_writes(0));
    el.ack_applied_transaction(
        request_id,
        &AppliedTransaction {
            last_sequence,
            op_count,
            deferred,
            touched_cfs: &[0],
        },
    );
    Ok(())
}

#[test]
fn should_identify_cloud_wal_backlog_when_a_cached_hint_rejects_the_next_write() -> MidgeResult<()>
{
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let (_runtime, mut handle) = crate::runtime::Runtime::new();
    let (tx, rx) = crossbeam::channel::bounded(1);
    handle.msg_tx = tx;
    el.routing.router = Arc::clone(&handle.router);
    let coordinator = crate::engine::IngestCoordinator::new(0);
    let root = Arc::clone(&el.state.fs);
    let submit = |key, spilled| submit_cloud_write(&coordinator, &handle, &root, key, spilled);
    let first = std::thread::scope(|scope| {
        let commit = scope.spawn(|| submit(b"first", false));
        commit_with_upload_backlog(&mut el, &rx)?;
        commit.join().expect("first commit")
    })?;
    let before = el.state.runtime_metrics_snapshot();

    // Act
    let rejected = [false, true].map(|spilled| {
        std::thread::scope(|scope| {
            let commit = scope.spawn(|| submit(b"retry", spilled));
            let probe = rx.recv_timeout(Duration::from_secs(2)).expect("preflight");
            assert!(matches!(
                probe,
                RuntimeMsg::CheckWriteStall { cf_id: 0, .. }
            ));
            el.handle_runtime_msg(probe, &rx);
            commit.join().expect("second commit")
        })
    });

    // Assert
    for result in rejected {
        assert!(
            matches!(&result, Err(cntryl_midge_core::common::MidgeError::WriteStall(message))
            if message.contains("cloud WAL backlog") && !message.contains("memory")),
            "{result:?}"
        );
    }
    assert!(rx.is_empty(), "a rejected write must not reach the runtime");
    let after = el.state.runtime_metrics_snapshot();
    assert_eq!(after.current_sequence, first);
    assert_eq!(after.wal_append_count, before.wal_append_count);
    let counts = handle.diagnostics.write_admission_snapshot();
    assert_eq!(counts.ingest_hint_total, 2);
    assert_eq!(counts.hint_cloud_pending_total, 2);
    assert_eq!(counts.hint_memory_total, 0);

    drive_cloud_frontier_to_for_test(&mut el, first);
    assert_eq!(el.state.wal.frontiers.cloud_durable(), first);
    let sequence = std::thread::scope(|scope| {
        let commit = scope.spawn(|| submit(b"retry", false));
        let probe = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("retry probe");
        assert!(matches!(
            probe,
            RuntimeMsg::CheckWriteStall { cf_id: 0, .. }
        ));
        el.handle_runtime_msg(probe, &rx);
        let write = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("retry write");
        assert!(matches!(write, RuntimeMsg::ApplyTransaction { .. }));
        el.handle_runtime_msg(write, &rx);
        let deadline = Instant::now() + Duration::from_secs(2);
        while el.wal_group_in_flight() {
            assert!(Instant::now() < deadline, "retry never completed");
            el.progress_wal_pipeline();
            std::thread::yield_now();
        }
        commit.join().expect("retry")
    })?;
    let after_retry = el.state.runtime_metrics_snapshot();
    assert_eq!(after_retry.wal_append_count, before.wal_append_count + 1);
    assert_eq!(after_retry.current_sequence, sequence);
    assert!(sequence > first);
    assert!(rx.is_empty());
    Ok(())
}

#[test]
fn should_retry_runtime_owned_wal_upload_under_continuous_request_load(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a failed readback handed a sealed segment back to the
    // runtime while unrelated requests remain queued.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_owned_by_runtime_backlog_for_test(&mut el)?;
    std::thread::sleep(Duration::from_millis(25));
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence)
    );
    let (msg_tx, msg_rx) = crossbeam::channel::unbounded::<RuntimeMsg>();
    msg_tx
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
            request_id: 90_401,
        }))
        .expect("queue first request");
    msg_tx
        .send(RuntimeMsg::Test(TestRuntimeMsg::Noop {
            request_id: 90_402,
        }))
        .expect("queue continuing request load");

    // Act: process one normal request while another remains queued.
    let first = msg_rx.recv().expect("receive first queued request");
    el.process_one(first, &msg_rx);

    // Assert
    assert!(
        !msg_rx.is_empty(),
        "the fixture must keep request pressure present during the retry slot"
    );
    assert!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id)
            .is_none(),
        "runtime-owned WAL publication must receive a fairness slot under sustained load"
    );
    Ok(())
}

#[test]
fn should_checkpoint_active_cloud_memtable_before_shutdown_succeeds(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: keep one cloud write below the normal memtable flush threshold.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.shutdown.shutdown_cloud_drain_timeout = Duration::from_secs(31);
    let sequence = append_cloud_async_put(&mut el)?;
    assert!(
        el.state
            .get_cf(0)
            .expect("default CF")
            .memtable
            .size_bytes()
            > 0
    );
    assert!(el.state.manifest.files.is_empty());
    let request_id = 90_402;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let outcome = el.handle_shutdown(Some(request_id));

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    let response = response_rx.try_recv();
    assert!(
        matches!(
            response,
            Ok(RuntimeResponse::Ok {
                request_id: response_id
            }) if response_id == request_id
        ),
        "unexpected shutdown response: {response:?}"
    );
    assert!(test_flush_frontier(&el.state.manifest, 0) >= sequence);
    assert_eq!(el.state.manifest.files.len(), 1);
    let cf = el.state.get_cf(0).expect("default CF");
    assert_eq!(cf.memtable.size_bytes(), 0);
    assert!(cf.immutable_flushes.is_empty());
    Ok(())
}

#[test]
fn should_not_create_cloud_sst_when_shutdown_has_no_active_writes(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 90_401;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let outcome = el.handle_shutdown(Some(request_id));

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Ok {
            request_id: response_id
        }) if response_id == request_id
    ));
    assert!(el.state.manifest.files.is_empty());
    Ok(())
}

#[test]
fn should_drain_runtime_owned_wal_retry_before_shutdown_succeeds(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a failed readback has handed an accepted segment back to the
    // runtime backlog while a newer active WAL still needs sealing.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    seal_segment_owned_by_runtime_backlog_for_test(&mut el)?;
    let max_sequence = append_cloud_async_put(&mut el)?;
    let request_id = 90_403;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let outcome = el.handle_shutdown(Some(request_id));

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    assert!(matches!(
        response_rx.recv_timeout(Duration::from_secs(30)),
        Ok(RuntimeResponse::Ok {
            request_id: response_id
        }) if response_id == request_id
    ));
    assert!(el.actors.cloud_coordinator.cloud_wal.backlog().is_empty());
    assert_eq!(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage")
            .pending_upload_count(),
        0
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    Ok(())
}

#[test]
fn should_drain_wal_backlog_recreated_by_publication_during_shutdown(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the upload is acknowledged, but its publication observes an
    // already-expired attempt deadline and returns the segment to the runtime
    // backlog. Shutdown must retry that newly recreated ownership domain.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let max_sequence = append_cloud_async_put(&mut el)?;
    let (segment_id, sealed_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    assert_eq!(max_sequence, sealed_sequence);
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    el.freeze_active_memtable(0)?;
    el.drain_shutdown_flush_pipeline_within(
        &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5)),
    )?;
    el.pipeline.inline_flush_worker = false;
    el.routing.runtime_response_timeout = Duration::ZERO;
    el.shutdown.shutdown_cloud_drain_timeout = Duration::from_secs(5);
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    let request_id = 90_407;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let outcome = el.handle_shutdown(Some(request_id));

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    let response = response_rx.try_recv();
    assert!(
        matches!(
        response,
        Ok(RuntimeResponse::Ok {
            request_id: response_id
        }) if response_id == request_id
        ),
        "{response:?}, durable={}, backlog={}, publication_idle={}, storage_pending={}",
        el.state.wal.frontiers.cloud_durable(),
        el.actors.cloud_coordinator.cloud_wal.backlog().len(),
        el.actors.cloud_coordinator.cloud_publication.is_idle(),
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .map_or(0, |storage| storage.pending_upload_count())
    );
    assert!(el.actors.cloud_coordinator.cloud_wal.backlog().is_empty());
    assert!(el.actors.cloud_coordinator.cloud_publication.is_idle());
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    Ok(())
}

/// A lease read or caller budget this long outlasts a 40 ms shutdown budget on
/// any machine, so a test that waited for one of them would show it.
const OUTLASTS_ANY_SHUTDOWN: Duration = Duration::from_mins(2);

#[test]
fn should_bound_final_cloud_wal_seal_by_shutdown_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: shutdown owns an active CloudAsync WAL that still needs sealing,
    // while the first provider lease read is slower than the entire drain budget.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let active_segment = el.state.wal.open_segment();
    el.authority.fencing.leader_store = Some(Arc::new(DelayedLeaderStore::new(
        OUTLASTS_ANY_SHUTDOWN,
        "writer-1",
        1,
    )));
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    el.routing.runtime_response_timeout = OUTLASTS_ANY_SHUTDOWN;
    el.shutdown.shutdown_cloud_drain_timeout = Duration::from_millis(40);
    let request_id = 90_406;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let started = Instant::now();
    let outcome = el.handle_shutdown(Some(request_id));
    let elapsed = started.elapsed();

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    assert!(
        elapsed < OUTLASTS_ANY_SHUTDOWN,
        "final cloud WAL seal exceeded the aggregate shutdown deadline: {elapsed:?}"
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            request_id: response_id,
            error: cntryl_midge_core::common::MidgeError::Timeout(_),
        }) if response_id == request_id
    ));
    assert_eq!(
        el.state.wal.open_segment(),
        active_segment,
        "timed-out final seal must retain the active WAL for recovery"
    );
    assert!(
        el.state.wal.pending_writes > 0,
        "timed-out final seal must retain pending WAL accounting"
    );
    Ok(())
}

#[test]
fn should_bound_runtime_owned_wal_admission_by_shutdown_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a failed readback hands a sealed WAL back to the runtime
    // just before shutdown, and lease validation is slower than the entire
    // shutdown drain budget.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_owned_by_runtime_backlog_for_test(&mut el)?;
    std::thread::sleep(Duration::from_millis(25));
    el.authority.fencing.leader_store = Some(Arc::new(DelayedLeaderStore::new(
        OUTLASTS_ANY_SHUTDOWN,
        "writer-1",
        1,
    )));
    el.authority.fencing.leader_holder_id = Some("writer-1".to_string());
    el.routing.runtime_response_timeout = OUTLASTS_ANY_SHUTDOWN;
    el.shutdown.shutdown_cloud_drain_timeout = Duration::from_millis(40);
    let request_id = 90_404;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let started = Instant::now();
    let outcome = el.handle_shutdown(Some(request_id));
    let elapsed = started.elapsed();

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    assert!(
        elapsed < OUTLASTS_ANY_SHUTDOWN,
        "shutdown WAL admission exceeded its shared drain deadline: {elapsed:?}"
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            request_id: response_id,
            ..
        }) if response_id == request_id
    ));
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "timed-out shutdown must retain the runtime-owned WAL obligation"
    );
    Ok(())
}

#[test]
fn should_bound_pending_cloud_ack_given_shutdown_deadline(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the upload worker has completed and queued its acknowledgement,
    // but the runtime has not yet settled that ACK. Its readback proof is slower
    // than the entire shutdown drain budget.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(500);
    el.shutdown.shutdown_cloud_drain_timeout = Duration::from_millis(40);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open delayed shutdown acknowledgement cloud backend"),
    );
    let delayed_cloud = Arc::new(ArmedDelayedHeadStorageBackend::holding(cloud_fs));
    let cloud: Arc<dyn cntryl_midge_storage::StorageBackend> = delayed_cloud.clone();
    let (storage_event_tx, storage_event_rx) = crossbeam::channel::unbounded();
    let storage = Arc::new(cntryl_midge_storage::HybridStorage::new_with_event_sender(
        cloud,
        storage_event_tx,
    ));
    el.set_hybrid_storage(Arc::clone(&storage));
    el.actors.cloud_coordinator.hybrid_storage_events = Some(storage_event_rx.clone());

    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_path = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    cloud_persistence(&storage).enqueue_wal_segment(
        &cntryl_midge_core::io::FsLocation::host_file(&local_path),
        segment_id,
        max_sequence,
    )?;
    assert!(storage.process_uploads().is_empty());
    // The upload's write and its readback each have a 30-second limit, so
    // waiting for longer can only mean that the completion was lost.
    let ack_wait_started = Instant::now();
    while storage_event_rx.is_empty() && ack_wait_started.elapsed() < Duration::from_mins(2) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        !storage_event_rx.is_empty(),
        "upload worker must queue the acknowledgement before shutdown begins"
    );
    assert_eq!(
        storage.pending_upload_count(),
        1,
        "the unprocessed ACK must still own one storage queue entry"
    );
    delayed_cloud.arm();
    let request_id = 90_405;
    let response_rx = el.routing.router.register(request_id, "Shutdown");

    // Act
    let outcome = el.handle_shutdown(Some(request_id));

    // Assert
    assert_eq!(outcome, super::super::HandleOutcome::Break);
    assert!(
        !delayed_cloud.answered(),
        "pending CloudAck settlement outlasted the shared shutdown deadline"
    );
    assert!(matches!(
        response_rx.try_recv(),
        Ok(RuntimeResponse::Error {
            request_id: response_id,
            ..
        }) if response_id == request_id
    ));
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "timed-out ACK settlement must retain the accepted WAL for retry"
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    Ok(())
}

#[test]
fn should_poll_inflight_cloud_upload_on_interval_without_busy_spin(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the storage worker owns an upload whose provider proof is slow.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open delayed upload cloud backend"),
    );
    let delayed_cloud = Arc::new(ArmedDelayedHeadStorageBackend::new(
        cloud_fs,
        Duration::from_millis(250),
    ));
    el.set_hybrid_storage(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        delayed_cloud.clone(),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )));
    append_cloud_async_put(&mut el)?;
    el.seal_current_cloud_segment()?
        .expect("seal slow cloud WAL upload");
    delayed_cloud.arm();
    el.tick_hybrid_storage();
    std::thread::sleep(Duration::from_millis(10));
    assert_eq!(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage")
            .pending_upload_count(),
        1
    );

    // Act
    let actionable = el.has_actionable_work();
    let idle_timeout = el.idle_progress_timeout();

    // Assert
    assert!(
        !actionable,
        "an in-flight provider callback must not drive the 50-microsecond actionable loop"
    );
    assert!(
        idle_timeout.is_some_and(|timeout| {
            timeout > Duration::ZERO && timeout <= Duration::from_millis(10)
        }),
        "slow storage work still needs a bounded polling wakeup: {idle_timeout:?}"
    );
    Ok(())
}

#[test]
fn should_bound_callerless_ack_when_provider_exceeds_maintenance_budget(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a CloudAsync segment has no waiting caller, but its synchronous
    // acknowledgement proof must still yield the event loop after one bounded
    // maintenance attempt.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(100);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open delayed acknowledgement cloud backend"),
    );
    let delayed_cloud = Arc::new(ArmedDelayedHeadStorageBackend::holding(cloud_fs));
    el.set_hybrid_storage(Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        delayed_cloud.clone(),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )));
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    assert!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id)
            .is_empty(),
        "background seal must have no caller attached"
    );
    delayed_cloud.arm();

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert!(
        !delayed_cloud.answered(),
        "callerless acknowledgement waited for the provider"
    );
    assert!(el.state.persistence_anomaly_detected());
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence),
        "bounded maintenance expiry must retain the accepted WAL for retry"
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    Ok(())
}

#[test]
fn should_defer_metadata_cleanup_before_body_reads_when_shared_budget_is_exhausted(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    use cntryl_midge_durability::lease::PrimaryLease as _;
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let provider = Arc::new(cntryl_midge_storage::cloud::MockCloudBackend::new());
    let cloud = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new(
        provider.clone(),
        String::new(),
    ));
    let lease = attach_provider_metadata_lease(&mut el, cloud.clone(), "budgeted-retirement");
    el.mirror_metadata_to_authoritative_cloud()?;
    provider.clear_history();
    let budget = cntryl_midge_core::common::resource_budget::ResourceBudget::new(512);
    let reservation = budget.reserve(512, "competing maintenance")?;
    let snapshot = crate::runtime::hybrid_persistence::SharedMetadataSnapshot::new(
        cloud,
        budget.clone(),
        lease.get_leader_store().expect("shared authority"),
        lease.holder_id(),
        lease.epoch(),
        crate::runtime::MetadataPublicationLock::default(),
    );

    // Act
    let result = snapshot.committed_retirement_authority_within(
        &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(1)),
    );

    // Assert
    assert!(matches!(
        result,
        Err(cntryl_midge_core::common::MidgeError::ResourceLimit(_))
    ));
    assert!(provider
        .get_downloads()
        .iter()
        .all(|key| !is_cloud_manifest_key_for_test(key)));
    assert_eq!(provider.get_range_downloads().len(), 0);
    drop(reservation);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn should_preserve_cloud_waiter_when_catalog_admission_is_temporarily_blocked(
) -> cntryl_midge_core::common::MidgeResult<()> {
    assert_cloud_waiter_survives_admission_pressure(0)
}

#[test]
fn should_complete_cloud_waiter_when_only_completion_adapter_headroom_is_missing(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: 32 KiB of headroom used to block the 64 KiB completion-adapter
    // stack. The filesystem store completes inline and needs no adapter
    // (#518), so the small proof read fits.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 90502;
    let (_, _) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id,
            cf_id: 0,
            key: Bytes::from_static(b"admission"),
            value: Some(Bytes::from_static(b"retained")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    el.pipeline
        .durability
        .queue_waiter(crate::runtime::durability::DurabilityWaiter::CloudDurability { request_id });
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let budget = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .maintenance_memory()
        .unwrap();
    let _held = budget.reserve(
        budget
            .limit()
            .saturating_sub(budget.used())
            .saturating_sub(32 * 1024),
        "active compaction fixture",
    )?;

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert!(!local_wal.exists());
    assert_eq!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id)
            .len(),
        0
    );
    Ok(())
}

fn assert_cloud_waiter_survives_admission_pressure(
    free_bytes: usize,
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 90501;
    let (_, _) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id,
            cf_id: 0,
            key: Bytes::from_static(b"admission"),
            value: Some(Bytes::from_static(b"retained")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    el.pipeline
        .durability
        .queue_waiter(crate::runtime::durability::DurabilityWaiter::CloudDurability { request_id });
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    let budget = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .maintenance_memory()
        .unwrap();
    let held = budget.reserve(
        budget
            .limit()
            .saturating_sub(budget.used())
            .saturating_sub(free_bytes),
        "active compaction fixture",
    )?;

    assert_eq!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id),
        vec![request_id]
    );

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert!(local_wal.exists());
    assert_eq!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id),
        vec![request_id]
    );
    assert_eq!(
        el.actors
            .cloud_coordinator
            .cloud_wal
            .backlog()
            .get(segment_id),
        Some(max_sequence)
    );
    drop(held);
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    assert!(!local_wal.exists());
    assert_eq!(
        el.pipeline
            .durability
            .cloud_durability_request_ids_at(segment_id)
            .len(),
        0
    );
    Ok(())
}

#[test]
fn should_complete_cloud_ack_waiter_but_defer_local_wal_retirement_under_verification_barrier(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: verification replays the local WAL, so an acknowledgement may
    // complete its durability waiter but must not delete a local segment
    // until the barrier releases.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let request_id = 777u64;
    let (seq, deferred) = el.actors.wal_actor.append_single_op(
        &mut el.state,
        crate::runtime::actors::wal::AppendParams {
            request_id,
            cf_id: 0,
            key: Bytes::from_static(b"acked-under-barrier"),
            value: Some(Bytes::from_static(b"value")),
            insert_only: false,
            ttl_seconds: None,
        },
    )?;
    assert!(deferred);
    let response = el.routing.router.register(request_id, "WalAppend");
    el.pipeline
        .durability
        .queue_waiter(DurabilityWaiter::Test(TestDurabilityWaiter::WalAppend {
            request_id,
            sequence: seq,
        }));
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let local_wal = el
        .state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(segment_id));
    assert!(el.publication.verification_barrier.activate(41));

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    assert!(
        matches!(
            response.try_recv(),
            Ok(RuntimeResponse::WalAppended {
                request_id: 777,
                ..
            })
        ),
        "the ack must complete its waiter while the barrier is held"
    );
    assert!(
        local_wal.exists(),
        "local WAL must not be retired while verification may be reading it"
    );
    let release = el.routing.router.register(42, "EndStorageVerification");
    el.end_storage_verification(42, 41);
    assert!(matches!(release.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    assert!(
        !local_wal.exists(),
        "the deferred retirement runs once the barrier releases"
    );
    Ok(())
}

#[test]
fn should_defer_backpressure_release_until_verification_barrier_ends(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: releasing backpressure resumes flushes, which change the SST
    // layout verification is checking.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_write_stalled(true);
    assert!(el.publication.verification_barrier.activate(61));

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::BackpressureOff);

    // Assert
    assert!(
        el.state.write_stalled(),
        "a layout-changing storage event must wait for the barrier"
    );
    let release = el.routing.router.register(62, "EndStorageVerification");
    el.end_storage_verification(62, 61);
    assert!(matches!(release.try_recv(), Ok(RuntimeResponse::Ok { .. })));
    assert!(
        !el.state.write_stalled(),
        "the deferred event is replayed once the barrier releases"
    );
    Ok(())
}

/// A backend that accepts requests and never answers them.
///
/// The callbacks are retained rather than dropped, so the caller waits on a
/// live channel exactly as it would against an unresponsive provider.
#[derive(Default)]
struct SilentBackend {
    inner: cntryl_midge_storage::cloud::MockCloudBackend,
    armed: AtomicBool,
    retained: parking_lot::Mutex<Vec<cntryl_midge_storage::cloud::CloudCallback>>,
}

impl SilentBackend {
    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    fn retain(&self, callback: cntryl_midge_storage::cloud::CloudCallback) {
        self.retained.lock().push(callback);
    }
}

impl cntryl_midge_storage::cloud::CloudReadCapability for SilentBackend {
    fn submit_get(&self, key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_get(key, callback);
        }
    }

    fn submit_get_with_metadata(
        &self,
        key: &str,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_get_with_metadata(key, callback);
        }
    }

    fn submit_get_range(
        &self,
        key: &str,
        start: u64,
        end: Option<u64>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_get_range(key, start, end, callback);
        }
    }
}

impl cntryl_midge_storage::cloud::CloudWriteCapability for SilentBackend {
    fn submit_put(
        &self,
        key: &str,
        data: Vec<u8>,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_put(key, data, headers, callback);
        }
    }
}

impl cntryl_midge_storage::cloud::CloudDeleteCapability for SilentBackend {
    fn submit_delete(
        &self,
        key: &str,
        headers: Vec<(String, String)>,
        callback: cntryl_midge_storage::cloud::CloudCallback,
    ) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_delete(key, headers, callback);
        }
    }
}

impl cntryl_midge_storage::cloud::CloudListCapability for SilentBackend {
    fn submit_list(&self, prefix: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_list(prefix, callback);
        }
    }
}

impl cntryl_midge_storage::cloud::CloudHeadCapability for SilentBackend {
    fn submit_head(&self, key: &str, callback: cntryl_midge_storage::cloud::CloudCallback) {
        if self.armed.load(Ordering::SeqCst) {
            self.retain(callback);
        } else {
            self.inner.submit_head(key, callback);
        }
    }
}

impl cntryl_midge_storage::cloud::CloudBackend for SilentBackend {}

/// The event loop thread runs the metadata mirror itself, so every read,
/// write, ack and shutdown waits behind it. It used to wait with an unbounded
/// deadline, so an unresponsive provider blocked the whole runtime for as long
/// as the provider stayed silent.
#[test]
fn should_report_timeout_when_the_cloud_never_answers_the_event_loop_mirror(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(200);
    let backend = Arc::new(SilentBackend::default());
    let metadata_storage = Arc::new(cntryl_midge_storage::cloud::CloudStorage::new_with_timeout(
        Arc::clone(&backend) as Arc<dyn cntryl_midge_storage::cloud::CloudBackend>,
        "silent-metadata".to_string(),
        Duration::from_mins(2),
    ));
    let _lease = attach_provider_metadata_lease(&mut el, metadata_storage, "silent-metadata");
    backend.arm();

    // Act
    let started = std::time::Instant::now();
    let error = el
        .mirror_metadata_to_authoritative_cloud()
        .expect_err("a silent provider must not block the event loop");
    let waited = started.elapsed();

    // Assert
    assert!(
        matches!(error, cntryl_midge_core::common::MidgeError::Timeout(_)),
        "expected Timeout, got {error:?}"
    );
    assert!(
        waited < Duration::from_secs(30),
        "the mirror waited {waited:?}, so it is not bounded by the runtime budget"
    );
    Ok(())
}

/// Counts the range HEADs a compaction output's guarded proof costs.
///
/// A prepared output's proof carries its own backend, so counting here
/// counts proof verifications exactly, without seeing unrelated traffic.
struct CountingSstHeadBackend {
    inner: Arc<cntryl_midge_storage::filesystem::FileSystem>,
    sst_key: String,
    sst_range_heads: AtomicUsize,
}

impl cntryl_midge_storage::StorageBackend for CountingSstHeadBackend {
    fn submit_range_read_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        range: std::ops::Range<u64>,
        callback: cntryl_midge_storage::RangeReadCallback,
    ) {
        self.inner
            .submit_range_read_request(request, range, callback);
    }

    fn submit_range_head_request(
        &self,
        request: cntryl_midge_storage::StorageRequest,
        callback: cntryl_midge_storage::StorageCallback,
    ) {
        if request.key == self.sst_key {
            self.sst_range_heads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.submit_range_head_request(request, callback);
    }

    cntryl_midge_storage::forward_storage_backend!(
        inner;
        submit_write_request, submit_delete_request, submit_head_request, submit_metadata_read_request,






    );
}

#[test]
fn should_head_each_compaction_output_once_when_publishing_prepared_remote_outputs(
) -> MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.state.set_compaction_enabled(false);

    let input_sst = "compaction-input.sst";
    add_valid_manifest_sst_for_test(&mut el, input_sst, 10);

    let output_sst = cntryl_midge_core::cloud_layout::compaction_file_name(0, 1, 10, 0);
    let output_bytes = valid_sst_bytes_for_test(b"counted", b"value", 11);
    write_test_file(el.state.host_sst_dir().join(&output_sst), &output_bytes);

    // A proof for an output the worker already staged, pointing at a backend
    // that counts how many times the event loop re-verifies it.
    let counting = Arc::new(CountingSstHeadBackend {
        inner: Arc::new(
            cntryl_midge_storage::filesystem::FileSystem::new(
                el.state.db_path.join("counted_store"),
            )
            .expect("counted cloud store"),
        ),
        sst_key: cntryl_midge_core::cloud_layout::object_key(&output_sst),
        sst_range_heads: AtomicUsize::new(0),
    });
    // Place the staged object in that store directly, so the HEAD the
    // publication turn performs resolves against a real object.
    let staged_path = el
        .state
        .db_path
        .join("counted_store")
        .join(&counting.sst_key);
    std::fs::create_dir_all(staged_path.parent().expect("staged object parent"))
        .expect("staged object directory");
    write_test_file(staged_path, &output_bytes);
    // Read the staged object's real identity through the inner store, so the
    // proof matches and the turn publishes. Going through `inner` keeps this
    // setup HEAD out of the count.
    let proof = staged_object_proof(&counting);
    el.actors
        .compaction_actor
        .prepare_for_completion_test(&mut el.state, &[input_sst.to_string()])?;
    // Seed after prepare_for_completion_test: preparing a compaction clears
    // the staged-output map.
    el.actors
        .compaction_actor
        .prepare_publication_generation_for_test(0, 1, 10)?;
    el.actors.compaction_actor.insert_prepared_output_for_test(
        &output_sst,
        crate::runtime::actors::compaction::PreparedCompactionOutput {
            local: None,
            metadata: cntryl_midge_durability::metadata::intent::FileMeta {
                name: output_sst.clone(),
                level: 1,
                size_bytes: output_bytes.len() as u64,
                // The worker always records the checksum it staged with.
                content_crc32c: Some(crc32c::crc32c(&output_bytes)),
                cf_id: 0,
                smallest_key: Some(b"counted".to_vec()),
                largest_key: Some(b"counted".to_vec()),
                smallest_seq: Some(11),
                largest_seq: Some(11),
                key_bounds_complete: true,
                earliest_expiration_millis: None,
            },
            proof: Some(proof),
        },
    );
    let request_id = 5252;
    let response_rx = register_manual_compaction_waiter_for_test(&mut el, 5253);
    let (_tx, msg_rx) = crossbeam::channel::unbounded();

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::CompactionComplete {
            request_id,
            input_ssts: vec![input_sst.to_string()],
            output_ssts: vec![output_sst.clone()],
            cf_id: 0,
            target_level: 1,
            succeeded: true,
        },
        &msg_rx,
    );

    // Assert
    assert!(
        matches!(
            response_rx.recv_timeout(Duration::from_secs(5)),
            Ok(RuntimeResponse::Ok { .. })
        ),
        "the publication turn must succeed for its round-trip count to mean anything"
    );
    assert_eq!(
        counting.sst_range_heads.load(Ordering::SeqCst),
        1,
        "one publication turn must verify each staged output's proof once, \
         not once per code path that happens to hold the proof"
    );
    Ok(())
}

fn staged_object_proof(
    counting: &Arc<CountingSstHeadBackend>,
) -> cntryl_midge_storage::hybrid::backend::GuardedObjectProof {
    use cntryl_midge_core::common::OperationDeadline;
    use cntryl_midge_storage::hybrid::backend::GuardedObjectProof;
    use cntryl_midge_storage::{StorageBackend, StorageEvent, StorageOutcome, StorageRequest};

    let (metadata_tx, metadata_rx) = std::sync::mpsc::channel();
    let timeout = Duration::from_secs(5);
    counting.inner.submit_range_head_request(
        StorageRequest::new(
            counting.sst_key.clone(),
            OperationDeadline::from_budget(timeout),
            timeout,
        ),
        metadata_tx,
    );
    let metadata = match metadata_rx.recv_timeout(timeout) {
        Ok(StorageEvent::HeadComplete {
            result: StorageOutcome::Ok(metadata),
            ..
        }) => metadata,
        other => panic!("staged object identity unavailable: {other:?}"),
    };
    GuardedObjectProof::range_identity(
        Arc::clone(counting) as Arc<dyn StorageBackend>,
        counting.sst_key.clone(),
        metadata,
    )
}

#[test]
fn should_not_publish_later_upload_when_preceding_segment_is_unacknowledged(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: upload both immutable bodies without publishing either one.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first, _) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    assert!(second > first);
    let catalog_path = el
        .state
        .db_path
        .join("cloud_store")
        .join(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY);

    // Act: deliver only the later upload receipt through the real handler.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence,
    });
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(catalog_path)?,
    )
    .expect("catalog decode");

    // Assert: publication itself, not just the acknowledgement frontier, waits.
    assert!(
        catalog.entries().is_empty(),
        "catalog published across an unacknowledged predecessor: {:?}",
        catalog
            .entries()
            .iter()
            .map(cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::id)
            .collect::<Vec<_>>()
    );
    Ok(())
}

fn published_wal_segments_for_test(
    el: &EventLoop,
) -> cntryl_midge_core::common::MidgeResult<Vec<u64>> {
    let catalog_path = el
        .state
        .db_path
        .join("cloud_store")
        .join(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY);
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(catalog_path)?,
    )
    .map_err(|error| cntryl_midge_core::common::MidgeError::Corruption(error.to_string()))?;
    Ok(catalog
        .entries()
        .iter()
        .map(cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::id)
        .collect())
}

#[test]
fn should_publish_buffered_upload_in_order_when_preceding_segment_is_acknowledged(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the later upload is acknowledged first, so it waits.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, second_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence: second_max_sequence,
    });
    assert_eq!(published_wal_segments_for_test(&el)?, Vec::<u64>::new());

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first,
        max_sequence: first_max_sequence,
    });

    // Assert
    assert_eq!(published_wal_segments_for_test(&el)?, vec![first, second]);
    assert_eq!(el.state.wal.frontiers.cloud_durable(), second_max_sequence);
    Ok(())
}

#[test]
fn should_fence_writer_when_uploaded_wal_object_holds_other_bytes(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the object under the segment's key holds other bytes.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let request_id = 46_101;
    let response = el.routing.router.register(request_id, "TestRequest");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });
    let remote_path = remote_wal_path_for_test(&el, segment_id);
    let mut other_bytes = std::fs::read(&remote_path)?;
    let last = other_bytes.len() - 1;
    other_bytes[last] ^= 0xff;
    write_test_file(remote_path.clone(), &other_bytes);

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Assert
    let response = response
        .recv_timeout(Duration::from_secs(1))
        .expect("waiter outcome");
    assert!(
        matches!(
            response,
            RuntimeResponse::Error {
                error: cntryl_midge_core::common::MidgeError::Corruption(_),
                ..
            }
        ),
        "{response:?}"
    );
    assert!(el.pipeline.wal_transition.is_fenced());
    assert_eq!(published_wal_segments_for_test(&el)?, Vec::<u64>::new());
    assert_eq!(
        std::fs::read(&remote_path)?,
        other_bytes,
        "the object is never overwritten"
    );
    Ok(())
}

#[test]
fn should_leave_retry_with_storage_queue_when_upload_attempts_are_exhausted(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a caller waits on a sealed segment the storage queue uploads.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    let request_id = 46_201;
    let response = el.routing.router.register(request_id, "TestRequest");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "provider unavailable".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });

    // Assert
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Timeout(_),
            ..
        })
    ));
    assert!(
        el.actors.cloud_coordinator.cloud_wal.backlog().is_empty(),
        "the storage queue keeps retrying, so the runtime must not upload it again"
    );
    assert_eq!(
        el.pipeline
            .durability
            .cloud_segment_max_sequence(segment_id),
        Some(max_sequence),
        "the segment stays owed to the catalog"
    );
    assert!(!el.pipeline.wal_transition.is_fenced());
    Ok(())
}

#[test]
fn should_fence_writer_when_storage_reports_a_corrupt_upload(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (segment_id, _) = el.seal_cloud_wal_without_enqueue_for_test()?;
    let request_id = 46_202;
    let response = el.routing.router.register(request_id, "TestRequest");
    el.pipeline
        .durability
        .queue_waiter_for_key(segment_id, DurabilityWaiter::CloudDurability { request_id });

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id,
        error: "remote object differs from uploaded bytes".to_string(),
        failures: 3,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Corruption,
    });

    // Assert
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Error {
            error: cntryl_midge_core::common::MidgeError::Corruption(_),
            ..
        })
    ));
    assert!(el.pipeline.wal_transition.is_fenced());
    assert!(el.actors.cloud_coordinator.cloud_wal.backlog().is_empty());
    Ok(())
}

#[test]
fn should_withdraw_first_upload_when_publishing_its_run_fails(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the later upload waits for the earlier one, and another
    // catalog mutation holds the catalog for longer than the acknowledgement
    // may wait, so publishing their run times out.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(200);
    append_cloud_async_put(&mut el)?;
    let (first, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, second_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence: second_max_sequence,
    });
    let storage = Arc::clone(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    );
    let catalog_mutation = storage.lock_wal_catalog_mutation_within(
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
        "competing catalog mutation",
    )?;

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first,
        max_sequence: first_max_sequence,
    });
    drop(catalog_mutation);

    // Assert
    assert_eq!(published_wal_segments_for_test(&el)?, Vec::<u64>::new());
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    let tracker = &el.actors.cloud_coordinator.cloud_wal;
    assert!(
        !tracker.acks().contains(first),
        "no later publication may pass the withdrawn upload"
    );
    assert_eq!(tracker.backlog().get(first), Some(first_max_sequence));
    assert!(tracker.acks().contains(second));
    Ok(())
}

/// Publish `entry` straight into the catalog, as a writer before #841 could
/// have, bypassing the runtime's contiguous selection.
/// A sealed segment `segment_id`, by the event loop's writer epoch and
/// linked to `prev`, holding one put at `sequence` of `value`, as the
/// catalog entry publishing it.
fn sealed_entry_for_test(
    el: &EventLoop,
    segment_id: u64,
    prev: cntryl_midge_durability::wal::format::ChainLink,
    sequence: u64,
    value: &'static [u8],
) -> cntryl_midge_durability::wal::cloud_catalog::CatalogEntry {
    let (bytes, _) = cntryl_midge_durability::wal::format::segment::SegmentBuilder::new(
        segment_id,
        el.state.writer_epoch,
        prev,
    )
    .record(&cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        bytes::Bytes::from_static(b"key"),
        Some(bytes::Bytes::from_static(value)),
        sequence,
    ))
    .seal();
    cntryl_midge_durability::wal::cloud_catalog::CatalogEntry::from_sealed_bytes(&bytes)
        .expect("a sealed segment")
}

/// The catalog's head as the event loop's cloud store holds it.
fn catalog_head_for_test(
    el: &EventLoop,
) -> cntryl_midge_core::common::MidgeResult<cntryl_midge_durability::wal::format::ChainLink> {
    let catalog_path = el
        .state
        .db_path
        .join("cloud_store")
        .join(cntryl_midge_durability::wal::cloud_catalog::OBJECT_KEY);
    let catalog = cntryl_midge_durability::wal::cloud_catalog::WalPublicationCatalog::decode(
        &std::fs::read(catalog_path)?,
    )
    .map_err(|error| cntryl_midge_core::common::MidgeError::Corruption(error.to_string()))?;
    Ok(catalog.head())
}

fn publish_catalog_entry_for_test(
    el: &EventLoop,
    entry: cntryl_midge_durability::wal::cloud_catalog::CatalogEntry,
) -> cntryl_midge_core::common::MidgeResult<()> {
    let storage = Arc::clone(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    );
    Ok(cloud_persistence(&storage).publish_wal_segments(
        &[entry],
        el.state.writer_epoch,
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
    )?)
}

#[test]
fn should_fence_writer_when_catalog_publishes_past_an_owed_segment(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: segments 1 and 2 are durable, and the catalog already
    // publishes a later segment past the local segment 3, as code before
    // #841 could leave it. Publishing 3 behind that head can never succeed.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    for _ in 0..2 {
        append_cloud_async_put(&mut el)?;
        let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
    }
    append_cloud_async_put(&mut el)?;
    let (third, third_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let head = catalog_head_for_test(&el)?;
    publish_catalog_entry_for_test(
        &el,
        sealed_entry_for_test(
            &el,
            third + 1,
            head,
            third_max_sequence + 1,
            b"a later segment",
        ),
    )?;

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: third,
        max_sequence: third_max_sequence,
    });

    // Assert: a refusal no retry can fix fences instead of requeueing.
    assert!(el.pipeline.wal_transition.is_fenced());
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .get(third)
        .is_none());
    Ok(())
}

#[test]
fn should_fence_with_conflicting_segment_when_a_later_run_member_conflicts(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the catalog already publishes segment 1 exactly as uploaded,
    // and another object for segment 2.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, second_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let storage = Arc::clone(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    );
    let first_upload = cloud_persistence(&storage).verify_uploaded_wal_segment(
        first,
        first_max_sequence,
        &cntryl_midge_core::io::FsLocation::new(
            Arc::clone(&el.state.fs),
            cntryl_midge_durability::wal::segment_key(first),
        ),
        &cntryl_midge_core::common::OperationDeadline::unbounded(),
    )?;
    let first_link = first_upload.link();
    publish_catalog_entry_for_test(&el, first_upload)?;
    publish_catalog_entry_for_test(
        &el,
        sealed_entry_for_test(
            &el,
            second,
            first_link,
            second_max_sequence,
            b"another object",
        ),
    )?;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence: second_max_sequence,
    });

    // Act
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first,
        max_sequence: first_max_sequence,
    });

    // Assert
    assert_eq!(
        el.pipeline.wal_transition.fenced_sealed_segment(),
        Some(second)
    );
    assert!(
        el.actors.cloud_coordinator.cloud_wal.acks().contains(first),
        "the segment the catalog publishes identically is not withdrawn"
    );
    Ok(())
}

#[test]
fn should_refuse_writes_when_unpublished_uploads_fill_the_upload_queue(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: an upload queue of two entries, and a first segment whose
    // upload never lands, so every later upload is verified but waits for
    // it and leaves the queue unpublished.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let cloud = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open cloud store"),
    );
    el.set_hybrid_storage(Arc::new(
        cntryl_midge_storage::HybridStorage::with_test_upload_limits(
            cloud,
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
            2,
            u64::MAX,
        ),
    ));
    append_cloud_async_put(&mut el)?;
    el.seal_cloud_wal_without_enqueue_for_test()?;

    // Act: keep writing cloud_async segments whose uploads land.
    let mut admitted = 0;
    let mut admission = el.check_cloud_wal_admission();
    while admission.is_ok() && admitted < 10 {
        append_cloud_async_put(&mut el)?;
        let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
        admitted += 1;
        admission = el.check_cloud_wal_admission();
    }

    // Assert: the WAL the writer owes the cloud stays within the queue's
    // limit even though the queue itself is empty.
    assert!(
        matches!(
            admission,
            Err(cntryl_midge_core::common::MidgeError::WriteStall(_))
        ),
        "writes kept flowing behind an unpublished segment: {admission:?}"
    );
    assert_eq!(admitted, 2);
    let status = el.routing.router.register(90_412, "CheckWriteStall");
    el.handle_check_write_stall(90_412, 0);
    assert!(matches!(
        status
            .recv_timeout(Duration::from_secs(2))
            .expect("pressure probe"),
        RuntimeResponse::WriteStallStatus {
            pressure_mask: crate::runtime::write_admission::PRESSURE_UPLOAD_STALLED,
            ..
        }
    ));
    Ok(())
}

/// Drive the runtime's upload backlog and storage events until the cloud
/// durability frontier reaches `max_sequence`.
fn drive_cloud_frontier_to_for_test(el: &mut EventLoop, max_sequence: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while el.state.wal.frontiers.cloud_durable() < max_sequence && Instant::now() < deadline {
        el.drain_cloud_wal_upload_backlog();
        el.tick_hybrid_storage();
        el.drain_hybrid_storage_events();
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn should_advance_frontier_through_run_when_its_lost_catalog_answer_had_committed(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: two uploads wait as one run, and the catalog commits their
    // publication but its answer never arrives.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(500);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open cloud store"),
    );
    let lost_answer = Arc::new(CommitThenBlockCatalogCasCallbackBackend::new(cloud_fs));
    let backend: Arc<dyn cntryl_midge_storage::StorageBackend> = lost_answer.clone();
    let (storage_event_tx, storage_event_rx) = crossbeam::channel::unbounded();
    el.set_hybrid_storage(Arc::new(
        cntryl_midge_storage::HybridStorage::new_with_class_stores_and_event_sender(
            Arc::clone(&backend),
            Arc::clone(&backend),
            backend,
            storage_event_tx,
            Duration::from_millis(500),
        ),
    ));
    el.actors.cloud_coordinator.hybrid_storage_events = Some(storage_event_rx);
    append_cloud_async_put(&mut el)?;
    let (first, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, second_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence: second_max_sequence,
    });
    lost_answer.arm();
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first,
        max_sequence: first_max_sequence,
    });
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    assert_eq!(
        el.actors.cloud_coordinator.cloud_wal.backlog().get(first),
        Some(first_max_sequence),
        "the lost answer withdraws the run's first upload"
    );
    assert_eq!(
        published_wal_segments_for_test(&el)?,
        vec![first, second],
        "the catalog committed the run before its answer was lost"
    );

    // Act: the withdrawn segment uploads again; its republication finds
    // the run already published.
    drive_cloud_frontier_to_for_test(&mut el, second_max_sequence);

    // Assert
    assert_eq!(published_wal_segments_for_test(&el)?, vec![first, second]);
    assert_eq!(el.state.wal.frontiers.cloud_durable(), second_max_sequence);
    assert!(!el.pipeline.wal_transition.is_fenced());
    Ok(())
}

#[test]
fn should_reconcile_publication_when_mirror_commit_answer_is_lost(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the primary publication succeeds; the mirror CAS commits but
    // its provider response is withheld until the operation deadline.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.routing.runtime_response_timeout = Duration::from_millis(500);
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open cloud store"),
    );
    let lost_answer = Arc::new(CommitThenBlockCatalogCasCallbackBackend::new(cloud_fs));
    let backend: Arc<dyn cntryl_midge_storage::StorageBackend> = lost_answer.clone();
    let (storage_event_tx, storage_event_rx) = crossbeam::channel::unbounded();
    el.set_hybrid_storage(Arc::new(
        cntryl_midge_storage::HybridStorage::new_with_class_stores_and_event_sender(
            Arc::clone(&backend),
            Arc::clone(&backend),
            backend,
            storage_event_tx,
            Duration::from_millis(500),
        ),
    ));
    el.actors.cloud_coordinator.hybrid_storage_events = Some(storage_event_rx);
    append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    lost_answer.arm_mirror();

    // Act: publication times out after the mirror write has committed.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    assert_eq!(
        published_wal_segments_for_test(&el)?,
        vec![segment_id],
        "primary authority committed before the mirror answer was lost"
    );

    // Assert: retry reconciles the committed copies and advances the frontier.
    drive_cloud_frontier_to_for_test(&mut el, max_sequence);
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    assert!(!el.pipeline.wal_transition.is_fenced());
    Ok(())
}

#[test]
fn should_publish_whole_run_after_memory_deferral_when_shared_memory_returns(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: two uploads wait as one run while shared maintenance memory
    // is too short for the catalog publication.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let (first, first_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    append_cloud_async_put(&mut el)?;
    let (second, second_max_sequence) = seal_segment_without_remote_proof_for_test(&mut el)?;
    let request_id = 46_301;
    let response = el.routing.router.register(request_id, "TestRequest");
    el.pipeline
        .durability
        .queue_waiter_for_key(second, DurabilityWaiter::CloudDurability { request_id });
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: second,
        max_sequence: second_max_sequence,
    });
    let budget = el
        .actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .expect("hybrid storage")
        .maintenance_memory()
        .expect("maintenance memory")
        .with_contention_errors();
    let reserve_deadline = Instant::now() + Duration::from_secs(10);
    let held = loop {
        match budget.reserve(budget.limit() - 64, "competing maintenance") {
            Ok(held) => break held,
            Err(error) => {
                assert!(
                    Instant::now() < reserve_deadline,
                    "shared maintenance budget never drained: {error}"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    };
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id: first,
        max_sequence: first_max_sequence,
    });
    assert_eq!(el.state.wal.frontiers.cloud_durable(), 0);
    assert!(
        matches!(
            response.try_recv(),
            Err(crossbeam::channel::TryRecvError::Empty)
        ),
        "memory pressure is backpressure, not a failed write"
    );
    assert!(!el.actors.cloud_coordinator.cloud_wal.acks().contains(first));
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .acks()
        .contains(second));
    assert_eq!(
        el.actors.cloud_coordinator.cloud_wal.backlog().get(first),
        Some(first_max_sequence)
    );

    // Act: memory returns and the deferred segment uploads again.
    drop(held);
    drive_cloud_frontier_to_for_test(&mut el, second_max_sequence);

    // Assert: the whole run publishes and its waiter completes.
    assert_eq!(published_wal_segments_for_test(&el)?, vec![first, second]);
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Ok { request_id: actual }) if actual == request_id
    ));
    Ok(())
}

#[test]
fn should_fence_writer_when_requeued_upload_is_outside_the_ledger(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the runtime owes the cloud a segment whose local file exists
    // but which the WAL ledger does not hold sealed.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let stray = el.state.wal.history.ledger().next_segment_id() + 10;
    el.pipeline
        .durability
        .record_cloud_segment_inflight(stray, 1);
    write_test_file(
        el.state
            .host_wal_dir()
            .join(cntryl_midge_durability::wal::segment_file_name(stray)),
        b"stray",
    );

    // Act
    el.requeue_cloud_upload(stray);

    // Assert
    assert!(el.actors.cloud_coordinator.cloud_wal.backlog().is_empty());
    assert!(el.pipeline.wal_transition.is_fenced());
    Ok(())
}

#[test]
fn should_not_owe_a_zero_record_segment_after_restart() -> cntryl_midge_core::common::MidgeResult<()>
{
    // Arrange: a CloudAsync cache whose open segment 1 holds no record and
    // was opened by epoch 0; the restarted writer holds epoch 1.
    let directory = tempfile::tempdir()?;
    let db_path = directory.path().to_path_buf();
    let state = RuntimeState::new(db_path.clone(), false);
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        Arc::new(
            cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud_store"))
                .expect("create cloud backend"),
        ),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    CloudPersistence::new(Arc::clone(&hybrid_storage)).fence_cloud_wal_catalog(1)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(hybrid_storage),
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

    // Assert: the empty segment is replaced, not sealed, so nothing is owed.
    let ledger = event_loop.state.wal.history.ledger();
    assert_eq!(ledger.open_segment(), 2);
    assert_eq!(ledger.sealed().count(), 0);
    assert!(event_loop
        .actors
        .cloud_coordinator
        .cloud_wal
        .backlog()
        .is_empty());
    assert!(!db_path
        .join("wal")
        .join(cntryl_midge_durability::wal::segment_file_name(1))
        .exists());
    Ok(())
}

#[test]
fn should_extend_cloud_frontier_over_reserved_sequences_without_records(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: an earlier process reserved sequences through 1000 and the
    // cloud holds every record it wrote, through sequence 3; nothing is owed.
    let directory = tempfile::tempdir()?;
    let db_path = directory.path().to_path_buf();
    let mut state = RuntimeState::new(db_path.clone(), false);
    state.wal.history.reserve(1000)?;
    state.raise_sequence_to(3);
    state.wal.frontiers.reset_cloud_for_recovery(3);
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        Arc::new(
            cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud_store"))
                .expect("create cloud backend"),
        ),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    CloudPersistence::new(Arc::clone(&hybrid_storage)).fence_cloud_wal_catalog(1)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(hybrid_storage),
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

    // Assert: sequences 4..=1000 hold no record, so the cloud holds every
    // record below the new open segment.
    assert_eq!(event_loop.state.sequence, 1000);
    assert_eq!(
        event_loop
            .state
            .wal
            .history
            .ledger()
            .open_member()
            .open
            .first_seq,
        1001
    );
    assert_eq!(event_loop.state.wal.frontiers.cloud_durable(), 1000);
    Ok(())
}

#[test]
fn should_wait_for_recovered_tail_when_cloud_durability_targets_a_reserved_sequence(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a restart recovers a tail holding sequence 1 after an earlier
    // process reserved through 1000. Opening seals the tail and starts its
    // upload, which has not been acknowledged yet.
    let directory = tempfile::tempdir()?;
    let db_path = directory.path().to_path_buf();
    let mut state = RuntimeState::new(db_path.clone(), false);
    let record = cntryl_midge_durability::wal::WalRecord::new(
        cntryl_midge_durability::wal::WalOpKind::Put,
        Bytes::from_static(b"recovered"),
        Some(Bytes::from_static(b"value")),
        1,
    );
    let mut body = Vec::new();
    cntryl_midge_durability::wal::frame::append_frame(
        &mut body,
        &cntryl_midge_durability::wal::encoding::encode(&record)?,
    )?;
    let segment = state
        .host_wal_dir()
        .join(cntryl_midge_durability::wal::segment_file_name(1));
    let mut bytes = std::fs::read(&segment)?;
    bytes.extend(body);
    std::fs::write(&segment, bytes)?;
    state.raise_sequence_to(1);
    state.wal.frontiers.advance_local_to(1);
    state.wal.history.reserve(1000)?;
    state.wal.frontiers.reset_cloud_for_recovery(0);
    let hybrid_storage = Arc::new(cntryl_midge_storage::HybridStorage::with_policy(
        Arc::new(
            cntryl_midge_storage::filesystem::FileSystem::new(db_path.join("cloud_store"))
                .expect("create cloud backend"),
        ),
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    ));
    CloudPersistence::new(Arc::clone(&hybrid_storage)).fence_cloud_wal_catalog(1)?;
    let config = crate::runtime::RuntimeConfig {
        wal_durability_policy: cntryl_midge_durability::wal::DurabilityPolicy::CloudAsync,
        hybrid_storage: Some(hybrid_storage),
        writer_epoch: 1,
        ..crate::runtime::RuntimeConfig::default()
    };
    let mut event_loop = EventLoop::new(
        state,
        false,
        Arc::new(ResponseRouter::new()),
        config,
        crate::runtime::event_loop::FlushWorkerMode::Inline,
    )?;
    assert_eq!(event_loop.state.sequence, 1000);
    let request_id = 90_901;
    let response = event_loop
        .routing
        .router
        .register(request_id, "CloudDurability");

    // Act: an assertion-only cloud_strict commit returns the sequence it
    // read at, the reservation's end, and asks the cloud to hold it.
    WalCoordinator::seal_for_cloud(&mut event_loop, request_id, 1000, true);

    // Assert: it waits for the tail rather than failing, and the tail's
    // acknowledgement completes it.
    if let Ok(early) = response.try_recv() {
        panic!("the request must wait for the recovered tail, not answer {early:?}");
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while event_loop.state.wal.frontiers.cloud_durable() < 1000 && Instant::now() < deadline {
        event_loop.tick_hybrid_storage();
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(matches!(
        response.recv_timeout(Duration::from_secs(1)),
        Ok(RuntimeResponse::Ok { request_id: id }) if id == request_id
    ));
    Ok(())
}

#[cfg(feature = "failpoints")]
struct ReleasePublicationWork(crossbeam::channel::Sender<()>);

#[cfg(feature = "failpoints")]
impl Drop for ReleasePublicationWork {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

#[cfg(feature = "failpoints")]
#[test]
fn should_reconcile_cloud_publication_only_under_current_authority(
) -> cntryl_midge_core::common::MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    for lose_authority in [false, true] {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        let sequence = append_cloud_async_put(&mut el)?;
        let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
        copy_local_segment_to_remote_wal_for_test(&el, segment_id);
        el.pipeline.inline_flush_worker = false;
        let healthy = Arc::new(AtomicBool::new(true));
        el.authority.fencing.lease_healthy = Some(Arc::clone(&healthy));
        let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
        let (release_tx, release_rx) = crossbeam::channel::bounded(1);
        let release = ReleasePublicationWork(release_tx);
        let held = AtomicBool::new(false);
        let boundary = if lose_authority {
            "midge::cloud::after_wal_publication_work"
        } else {
            "midge::cloud::before_wal_publication_work"
        };
        fail::cfg_callback(boundary, move || {
            if !held.swap(true, Ordering::AcqRel) {
                entered_tx.send(()).expect("announce held worker");
                release_rx.recv().expect("release held worker");
            }
        })
        .expect("hold first publication operation");
        let response = el
            .routing
            .router
            .register(98_907, "best-effort while cloud work is held");
        let (_sender, receiver) = crossbeam::channel::unbounded();

        // Act: remote work is held while the same loop applies another unit.
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("worker reached boundary");
        assert_eq!(el.actors.cloud_coordinator.held_uploads().entries, 1);
        WalCoordinator::apply_transaction(
            &mut el,
            &receiver,
            ApplyTransactionRequest {
                charge: None,
                request_id: 98_907,
                validation: None,
                ops: vec![crate::runtime::TransactionOp::Put {
                    cf_id: 0,
                    key: Bytes::from_static(b"while-remote-held"),
                    value: Bytes::from_static(b"visible"),
                    ttl_seconds: None,
                    insert_only: false,
                }],
                assertions: Vec::new(),
                durability_policy: Some(DurabilityPolicy::BestEffort),
                start_sequence: None,
                conflict_policy: ConflictPolicy::LastWriteWins,
                caller: cntryl_midge_core::telemetry::CallerSpan::default(),
            },
            None,
        );

        // Assert: progress is observable before the remote operation is released.
        assert!(matches!(
            response.try_recv(),
            Ok(RuntimeResponse::TransactionApplied { .. })
        ));
        let snapshot = el.create_read_snapshot(0).expect("default family snapshot");
        assert_eq!(
            snapshot.get(b"while-remote-held", el.state.applied_sequence)?,
            Some(b"visible".to_vec())
        );
        if lose_authority {
            healthy.store(false, Ordering::Release);
        }
        release.0.try_send(()).expect("release publication");
        el.drain_cloud_publication_within(
            &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5)),
        )?;
        fail::remove(boundary);
        if lose_authority {
            assert!(el.actors.wal_actor.is_fenced());
            assert!(el.state.wal.frontiers.cloud_durable() < sequence);
        } else {
            assert!(el.state.wal.frontiers.cloud_durable() >= sequence);
            let frontier = el.state.wal.frontiers.cloud_durable();
            el.handle_storage_event(
                cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
                    operation_id: 1,
                    writer_epoch: el.state.writer_epoch,
                },
            );
            assert_eq!(el.state.wal.frontiers.cloud_durable(), frontier);
        }
    }
    scenario.teardown();
    Ok(())
}

#[test]
fn should_keep_catalog_prefix_when_four_upload_acks_reorder_after_transient_failure(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let mut segments = Vec::new();
    for _ in 0..4 {
        append_cloud_async_put(&mut el)?;
        let segment = el.seal_cloud_wal_without_enqueue_for_test()?;
        copy_local_segment_to_remote_wal_for_test(&el, segment.0);
        segments.push(segment);
    }
    el.pipeline.inline_flush_worker = false;
    let deadline =
        cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_secs(5));

    // Act: later verified uploads cannot bridge a transient failure's gap;
    // the final ACK models the failed segment's successful retry completion.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudFail {
        segment_id: segments[0].0,
        error: "injected transient upload failure".to_owned(),
        failures: 1,
        failure_kind: cntryl_midge_storage::CloudUploadFailureKind::Other,
    });
    for &(segment_id, max_sequence) in segments[1..].iter().rev() {
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
    }
    el.drain_cloud_publication_within(&deadline)?;

    // Assert
    assert!(el.state.wal.frontiers.cloud_durable() < segments[0].1);
    let storage = Arc::clone(
        el.actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .expect("hybrid storage"),
    );
    for &(segment_id, _) in &segments[1..] {
        assert!(
            crate::runtime::hybrid_persistence::authoritative_wal_entry(&storage, segment_id)
                .is_err(),
            "later segment {segment_id} must not appear in the authoritative catalog"
        );
    }

    let (segment_id, max_sequence) = segments[0];
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    el.drain_cloud_publication_within(&deadline)?;
    assert!(el.state.wal.frontiers.cloud_durable() >= segments[3].1);
    for &(segment_id, _) in &segments {
        assert!(
            crate::runtime::hybrid_persistence::authoritative_wal_entry(&storage, segment_id)
                .is_ok(),
            "contiguous segment {segment_id} must be present in the authoritative catalog"
        );
    }
    Ok(())
}

#[test]
fn should_keep_commit_links_until_publication_when_a_verified_upload_is_requeued(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let open_segment = el.state.wal.open_segment();
    el.actors.cloud_coordinator.cloud_wal.record_commit(
        open_segment,
        cntryl_midge_core::telemetry::CallerSpan::default(),
    );

    // Act: the readback finds no object, so the upload starts over.
    let (segment_id, max_sequence) = seal_segment_owned_by_runtime_backlog_for_test(&mut el)?;
    let kept = el
        .actors
        .cloud_coordinator
        .cloud_wal
        .commit_links(segment_id)
        .is_some();
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && el.state.wal.frontiers.cloud_durable() < max_sequence {
        el.progress_pass(&msg_rx);
        std::thread::sleep(Duration::from_millis(5));
    }

    // Assert
    assert_eq!(segment_id, open_segment);
    assert!(kept, "a requeued upload needs the same commits");
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    assert!(el
        .actors
        .cloud_coordinator
        .cloud_wal
        .commit_links(segment_id)
        .is_none());
    Ok(())
}

#[cfg(feature = "failpoints")]
#[test]
fn should_keep_commit_links_until_publication_when_the_seal_fences_the_writer(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let _guard = failpoint_test_lock()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let _test_guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_cloud_async_put(&mut el)?;
    let segment_id = el.state.wal.open_segment();
    el.actors.cloud_coordinator.cloud_wal.record_commit(
        segment_id,
        cntryl_midge_core::telemetry::CallerSpan::default(),
    );
    fail::cfg(
        "midge::cloud::inject_coordinator_drift_after_wal_rotation",
        "return",
    )
    .expect("fence after the segment is sealed");

    // Act: the backlog still uploads and publishes the sealed segment.
    let sealed = el.seal_current_cloud_segment();
    fail::remove("midge::cloud::inject_coordinator_drift_after_wal_rotation");
    let links = |el: &EventLoop| {
        el.actors
            .cloud_coordinator
            .cloud_wal
            .commit_links(segment_id)
            .is_some()
    };
    let kept = links(&el);
    let storage = Arc::clone(el.actors.cloud_coordinator.hybrid_storage.as_ref().unwrap());
    let published = || {
        crate::runtime::hybrid_persistence::authoritative_wal_entry(&storage, segment_id).is_ok()
    };
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline && (!published() || links(&el)) {
        el.progress_pass(&msg_rx);
        std::thread::sleep(Duration::from_millis(5));
    }
    scenario.teardown();

    // Assert
    assert!(sealed.is_err());
    assert!(el.pipeline.wal_transition.is_fenced());
    assert!(published(), "a sealed segment is published after the fence");
    assert!(kept, "the upload that publishes it needs its commit links");
    assert!(!links(&el), "publication releases the links");
    Ok(())
}
