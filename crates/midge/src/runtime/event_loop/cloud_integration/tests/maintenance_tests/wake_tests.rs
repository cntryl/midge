use super::*;

fn idle_cloud_loop() -> cntryl_midge_core::common::MidgeResult<EventLoop> {
    let el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    el.actors
        .cloud_coordinator
        .hybrid_storage
        .as_ref()
        .unwrap()
        .enable_ephemeral_sst_cache(64 * 1024 * 1024);
    Ok(el)
}

/// Only ends a test that hangs. A slow machine does not reach it.
const HANG_LIMIT: Duration = Duration::from_mins(2);
/// The next tick, after 30 seconds, would hide a missing wake-up.
const BEFORE_MAINTENANCE_TICK: Duration = Duration::from_secs(20);

#[test]
fn should_complete_manual_waiter_when_prune_event_precedes_worker_exit(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: hold the worker after it queues its terminal event. Consuming
    // that event cannot yet reap the handle or release the publication gate.
    let (requests, request_rx) = crossbeam::channel::unbounded();
    let (initialized, initialization) = crossbeam::channel::bounded(1);
    // Construct and destroy the thread-bound event loop on its owning thread.
    let runtime = std::thread::spawn(move || {
        let mut el = idle_cloud_loop()?;
        let response = el.routing.router.register(91_008, "CompactAll");
        el.state.pending_compaction_waits.insert(
            91_008,
            el.routing
                .router
                .request_deadline(91_008, el.routing.runtime_response_timeout)
                .unwrap(),
        );
        el.actors.cloud_coordinator.cloud_wal.admit_prunes([42]);
        el.publication.publication_gate.try_acquire(
            crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune,
        );
        let storage = el.actors.cloud_coordinator.hybrid_storage.clone().unwrap();
        let (event_sent, event_ready) = std::sync::mpsc::channel();
        let (release_worker, release) = std::sync::mpsc::channel();
        el.actors.cloud_coordinator.cloud_wal_prune_worker = Some(std::thread::spawn(move || {
            storage.queue_cloud_wal_prune_attempt_failed(42, "yielded proof work".into());
            event_sent.send(()).expect("report terminal event queued");
            release.recv().expect("release completed worker");
        }));
        event_ready.recv_timeout(HANG_LIMIT).unwrap();
        el.tick_hybrid_storage();
        el.drain_hybrid_storage_events();
        assert_eq!(el.actors.cloud_coordinator.cloud_wal.prunes().len(), 0);
        assert!(!el
            .actors
            .cloud_coordinator
            .cloud_wal_prune_worker
            .as_ref()
            .unwrap()
            .is_finished());
        assert!(el.publication.publication_gate.is_active());
        initialized
            .send((response, el.idle_progress_timeout(), release_worker))
            .expect("report initialized runtime");
        let (_worker_tx, worker_rx) = crossbeam::channel::unbounded();
        el.run(&request_rx, &worker_rx);
        Ok::<_, cntryl_midge_core::common::MidgeError>((
            el.actors.cloud_coordinator.cloud_wal_prune_worker.is_none(),
            !el.publication.publication_gate.is_active(),
            el.state.pending_compaction_waits.is_empty(),
        ))
    });
    let (response, active_worker_poll, release_worker) = initialization
        .recv_timeout(HANG_LIMIT)
        .expect("runtime initialized");

    // Act: no later event or user request wakes the completed worker.
    release_worker.send(()).unwrap();
    let completion = response.recv_timeout(BEFORE_MAINTENANCE_TICK);
    // Always release the test loop, including the RED timeout path.
    drop(requests);
    let (worker_reaped, gate_released, waits_empty) = runtime
        .join()
        .expect("runtime exits after request channel closes")?;

    // Assert
    assert!(matches!(completion, Ok(RuntimeResponse::Ok { request_id: 91_008 })),
        "manual completion needs no additional request or 30-second maintenance tick: {completion:?}");
    assert!(active_worker_poll.is_some_and(|timeout| timeout <= Duration::from_millis(5)));
    assert!(worker_reaped);
    assert!(gate_released);
    assert!(waits_empty);
    Ok(())
}

#[test]
fn should_observe_finished_prune_worker_when_no_other_work_can_wake_runtime(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let mut el = idle_cloud_loop()?;
    el.publication
        .publication_gate
        .try_acquire(crate::runtime::event_loop::coordination::ManifestPublicationOwner::WalPrune);
    el.actors.cloud_coordinator.cloud_wal_prune_worker = Some(std::thread::spawn(|| {}));
    let deadline = Instant::now() + HANG_LIMIT;
    while !el
        .actors
        .cloud_coordinator
        .cloud_wal_prune_worker
        .as_ref()
        .unwrap()
        .is_finished()
    {
        assert!(Instant::now() < deadline, "worker must finish");
        std::thread::yield_now();
    }

    // Act
    let actionable = el.has_actionable_work();

    // Assert
    assert!(
        actionable,
        "a completed handle must wake publication-gate cleanup"
    );
    Ok(())
}
