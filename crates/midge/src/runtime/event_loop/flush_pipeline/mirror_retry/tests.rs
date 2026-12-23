use super::*;
use crate::runtime::RuntimeResponse;
use cntryl_midge_core::common::resource_budget::{ResourceBudget, ResourceReservation};
use std::sync::Arc;

/// Only ends a test that hangs. A slow machine does not reach it.
const HANG_LIMIT: Duration = Duration::from_mins(2);

struct ContendedFlush {
    el: EventLoop,
    memory: ResourceBudget,
    held: Option<ResourceReservation>,
    response: crossbeam::channel::Receiver<RuntimeResponse>,
    id: u64,
}

impl ContendedFlush {
    fn new() -> MidgeResult<Self> {
        let mut el = crate::runtime::event_loop::tests::create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        let remote_reads = Arc::new(cntryl_midge_storage::remote_sst::RemoteSstFs::new(
            Arc::clone(&el.state.fs),
            el.actors
                .cloud_coordinator
                .hybrid_storage
                .as_ref()
                .unwrap()
                .remote_sst_backend(),
            Duration::from_secs(5),
        ));
        el.authority.read_resources = Some(Arc::new(
            crate::runtime::read_resources::ReadResources::new(
                remote_reads,
                std::path::PathBuf::from(cntryl_midge_table::sst::fs::SST_DIR),
                1024 * 1024,
                cntryl_midge_table::sst::cache::CachePolicyType::Lru,
            ),
        ));
        el.prefetch_flush_sst_names_if_due();
        el.pipeline.inline_flush_worker = false;
        el.routing.runtime_response_timeout = HANG_LIMIT;
        let memory = el
            .actors
            .cloud_coordinator
            .hybrid_storage
            .as_ref()
            .unwrap()
            .maintenance_memory()
            .unwrap();
        let held = memory.reserve(memory.limit(), "held sibling maintenance work")?;
        el.state.get_cf(0).unwrap().memtable.put_with_seq(
            b"key".to_vec(),
            b"value".to_vec(),
            1,
            None,
        )?;
        el.state.sequence = 1;
        el.state.applied_sequence = 1;
        let id = el.freeze_active_memtable(0)?.unwrap();
        let response = el
            .routing
            .router
            .register(91001, "flush awaiting metadata capture");
        el.publication.flush_barrier_waiters.insert(
            0,
            vec![crate::runtime::event_loop::flush::FlushBarrierWaiter {
                request_id: 91001,
                frontier: 1,
            }],
        );
        el.schedule_next_flush_worker();
        let deadline = Instant::now() + HANG_LIMIT;
        while el.pipeline.pending_flush_mirrors.is_empty() {
            el.drain_flush_worker_results();
            assert!(
                Instant::now() < deadline,
                "actual uploaded flush must reach capture admission"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(Self {
            el,
            memory,
            held: Some(held),
            response,
            id,
        })
    }

    fn retry_due(&mut self) {
        std::thread::sleep(CAPTURE_RETRY_DELAY + Duration::from_millis(1));
        self.el.retry_flush_mirrors_if_due();
    }

    fn assert_local_bytes_retained(&mut self) -> MidgeResult<()> {
        let (_, flush) = self.el.state.immutable_flush_by_id(self.id).unwrap();
        assert!(flush.built.is_some());
        assert!(self
            .el
            .state
            .manifest_has_file(flush.sst_name.as_ref().unwrap()));
        let snapshot = self.el.create_read_snapshot(0).unwrap();
        assert_eq!(
            snapshot.get(b"key", 1)?.as_deref(),
            Some(b"value".as_slice())
        );
        Ok(())
    }
}

#[test]
fn should_preserve_uploaded_flush_when_shared_capture_memory_is_temporarily_owned(
) -> MidgeResult<()> {
    // Arrange: real build, upload and local edit have completed; only the
    // configured common maintenance pool prevents control-cut admission.
    let mut fixture = ContendedFlush::new()?;
    let accepted = fixture.el.pipeline.pending_flush_mirrors[0].task.deadline;
    let published = fixture.el.state.flush_metrics.publish_count;
    fixture.assert_local_bytes_retained()?;
    // Act: repeated admission contention preserves this exact logical owner.
    fixture.retry_due();
    assert_eq!(fixture.el.pipeline.pending_flush_mirrors.len(), 1);
    assert_eq!(
        fixture.el.pipeline.pending_flush_mirrors[0].task.deadline,
        accepted
    );
    assert!(fixture.response.try_recv().is_err());
    assert!(fixture.el.actors.flush_actor.owns_pipeline(0, fixture.id));
    assert!(!fixture.el.actors.flush_actor.is_inflight());
    assert_eq!(
        fixture
            .el
            .state
            .immutable_flush_by_id(fixture.id)
            .unwrap()
            .1
            .failures,
        0
    );
    assert!(!fixture.el.publication.publication_gate.is_active());
    assert_eq!(
        fixture
            .el
            .state
            .runtime_metrics_snapshot()
            .flush_publication_deferred_by_gate,
        0
    );
    drop(fixture.held.take());
    fixture.retry_due();
    let deadline = Instant::now() + HANG_LIMIT;
    while fixture.el.state.immutable_flush_by_id(fixture.id).is_some() {
        fixture.el.drain_flush_worker_results();
        assert!(
            Instant::now() < deadline,
            "admitted mirror settles the original flush"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Assert: no SST re-upload or second publish phase was needed; the waiter
    // completes only after the real mirror, and every owner is released.
    assert!(matches!(
        fixture.response.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::Ok { request_id: 91001 })
    ));
    assert_eq!(fixture.el.state.flush_metrics.publish_count, published);
    assert!(fixture.el.pipeline.pending_flush_mirrors.is_empty());
    assert!(!fixture.el.actors.flush_actor.owns_pipeline(0, fixture.id));
    assert!(fixture.memory.peak() <= fixture.memory.limit());
    Ok(())
}

#[test]
fn should_finish_a_pending_mirror_when_shutdown_starts_before_its_retry() -> MidgeResult<()> {
    // Arrange
    let mut fixture = ContendedFlush::new()?;
    let published = fixture.el.state.flush_metrics.publish_count;
    drop(fixture.held.take());
    fixture.el.pipeline.pending_flush_mirrors[0].retry_at = Instant::now() + CAPTURE_RETRY_DELAY;
    fixture.el.shutdown.shutting_down = true;

    // Act
    fixture
        .el
        .drain_shutdown_flush_pipeline_within(&OperationDeadline::from_budget(HANG_LIMIT))?;

    // Assert
    assert!(matches!(
        fixture.response.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::Ok { request_id: 91001 })
    ));
    assert_eq!(fixture.el.state.flush_metrics.publish_count, published);
    assert!(fixture.el.pipeline.pending_flush_mirrors.is_empty());
    assert!(fixture.el.state.immutable_flush_by_id(fixture.id).is_none());
    Ok(())
}

#[test]
fn should_expire_original_flush_mirror_deadline_without_resetting_queued_allowance(
) -> MidgeResult<()> {
    // Arrange
    let mut fixture = ContendedFlush::new()?;
    fixture.el.pipeline.pending_flush_mirrors[0].task.deadline =
        OperationDeadline::from_budget(Duration::ZERO);
    // Act: the default, which has not expired, cannot extend this operation.
    fixture.retry_due();
    // Assert: timeout is terminal for the original caller, while the accepted
    // SST, local edit and immutable data survive for conservative recovery.
    assert!(matches!(
        fixture.response.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::Error {
            error: crate::MidgeError::Timeout(_),
            ..
        })
    ));
    assert!(fixture.el.pipeline.pending_flush_mirrors.is_empty());
    assert!(!fixture.el.actors.flush_actor.owns_pipeline(0, fixture.id));
    assert_eq!(
        fixture
            .el
            .state
            .immutable_flush_by_id(fixture.id)
            .unwrap()
            .1
            .failures,
        1
    );
    fixture.assert_local_bytes_retained()?;
    Ok(())
}

#[test]
fn should_count_verified_flush_gate_parking_once_without_counting_capture_memory_waits(
) -> MidgeResult<()> {
    use crate::runtime::actors::flush::{FlushMirrorCompletion, FlushWorkerResult};
    // Arrange: capture contention has not consumed a local publication turn.
    let mut fixture = ContendedFlush::new()?;
    assert_eq!(
        fixture
            .el
            .state
            .runtime_metrics_snapshot()
            .flush_publication_deferred_by_gate,
        0
    );
    drop(fixture.held.take());
    fixture.retry_due();
    let owner = crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune;
    assert!(fixture
        .el
        .publication
        .publication_gate
        .try_acquire(owner.clone()));
    let completion = fixture
        .el
        .pipeline
        .flush_worker_result_rx
        .recv_timeout(HANG_LIMIT)
        .unwrap();
    let FlushWorkerResult::Mirror(mirror) = &completion else {
        panic!("physical mirror result");
    };
    let duplicate = FlushWorkerResult::Mirror(FlushMirrorCompletion {
        phase: mirror.phase,
        deadline: mirror.deadline,
        delta: mirror.delta.clone(),
        reservation: mirror.reservation,
        result: Ok(*mirror
            .result
            .as_ref()
            .expect("actual metadata mirror succeeded")),
    });
    // Act: the genuine result and its identical redelivery see the held turn.
    fixture.el.handle_flush_worker_result(completion);
    fixture.el.handle_flush_worker_result(duplicate);
    fixture.el.drain_flush_worker_results();
    // Assert: physical completion identity/phase admits one parked result and
    // one counter increment, regardless of repeated held-result polling.
    assert_eq!(fixture.el.pipeline.deferred_flush_results.len(), 1);
    assert_eq!(
        fixture
            .el
            .state
            .runtime_metrics_snapshot()
            .flush_publication_deferred_by_gate,
        1
    );
    assert!(fixture.response.try_recv().is_err());
    fixture.el.publication.publication_gate.release(&owner);
    let deadline = Instant::now() + HANG_LIMIT;
    while fixture.el.state.immutable_flush_by_id(fixture.id).is_some() {
        fixture.el.drain_flush_worker_results();
        assert!(
            Instant::now() < deadline,
            "terminal intent-clear mirror settles"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        fixture
            .el
            .state
            .runtime_metrics_snapshot()
            .flush_publication_deferred_by_gate,
        1
    );
    assert!(matches!(
        fixture.response.recv_timeout(HANG_LIMIT),
        Ok(RuntimeResponse::Ok { request_id: 91001 })
    ));
    assert!(fixture.el.state.immutable_flush_by_id(fixture.id).is_none());
    let snapshot = fixture.el.create_read_snapshot(0).unwrap();
    assert_eq!(
        snapshot.get(b"key", 1)?.as_deref(),
        Some(b"value".as_slice())
    );
    Ok(())
}
