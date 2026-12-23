use super::*;

/// Only ends a test that hangs. A slow machine does not reach it.
const HANG_LIMIT: Duration = Duration::from_mins(2);

#[test]
fn should_reconcile_catalog_effect_once_when_publication_drain_caller_times_out(
) -> cntryl_midge_core::common::MidgeResult<()> {
    let _guard = cntryl_midge_core::failpoints::test_failpoint_guard();
    let scenario = fail::FailScenario::setup();

    // Arrange: let the real worker commit the catalog, then hold it before it
    // reports completion to the event loop.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    assert_eq!(sequence, max_sequence);
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    el.pipeline.inline_flush_worker = false;

    let work_count = Arc::new(AtomicUsize::new(0));
    let worker_work_count = Arc::clone(&work_count);
    let (entered_tx, entered_rx) = crossbeam::channel::bounded(1);
    let (release_tx, release_rx) = crossbeam::channel::bounded(1);
    let release = ReleasePublicationWork(release_tx);
    fail::cfg_callback("midge::cloud::after_wal_publication_work", move || {
        // The first completion is verification. Hold the second completion,
        // after the authoritative catalog CAS has committed.
        if worker_work_count.fetch_add(1, Ordering::AcqRel) == 1 {
            entered_tx.send(()).expect("announce committed catalog");
            release_rx.recv().expect("release committed catalog worker");
        }
    })
    .expect("hold catalog completion after its remote effect");

    // Act: start the actual verification/CAS worker pair and reap the verify
    // result until the catalog effect is committed but not yet delivered.
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    let deadline = Instant::now() + HANG_LIMIT;
    loop {
        el.reap_cloud_publication();
        if entered_rx.try_recv().is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "publication worker did not reach the committed catalog boundary"
        );
        std::thread::sleep(Duration::from_millis(1));
    }

    let timed_out = el.drain_cloud_publication_within(
        &cntryl_midge_core::common::OperationDeadline::from_budget(Duration::from_millis(20)),
    );
    assert!(
        matches!(
            timed_out,
            Err(cntryl_midge_core::common::MidgeError::Timeout(_))
        ),
        "the drain caller must time out while the committed result remains held: {timed_out:?}"
    );

    // Assert the remote authority moved, while the local applied cut has not.
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    assert!(el.state.wal.frontiers.cloud_durable() < max_sequence);

    // Release the exact worker, let the event loop reconcile it, and replay a
    // duplicate completion after ownership is gone.
    release
        .0
        .try_send(())
        .expect("release publication completion");
    el.drain_cloud_publication_within(&cntryl_midge_core::common::OperationDeadline::from_budget(
        HANG_LIMIT,
    ))?;
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    let committed_frontier = el.state.wal.frontiers.cloud_durable();
    el.handle_storage_event(
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id: 2,
            writer_epoch: el.state.writer_epoch,
        },
    );

    assert_eq!(el.state.wal.frontiers.cloud_durable(), committed_frontier);
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    fail::remove("midge::cloud::after_wal_publication_work");
    scenario.teardown();
    Ok(())
}

#[test]
fn should_ignore_stale_epoch_completion_for_active_publication_operation(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: route actual worker completion messages through a test receiver
    // so a stale-epoch message can precede the valid completion.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let storage_event_rx = install_publication_events(&mut el);

    let sequence = append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    assert_eq!(sequence, max_sequence);
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    el.pipeline.inline_flush_worker = false;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });

    // Act: first accept the actual verification completion, then intercept
    // the actual publication completion after its catalog CAS has finished.
    let verify = storage_event_rx
        .recv_timeout(HANG_LIMIT)
        .expect("verification worker completion");
    let (verify_id, verify_epoch) = match verify {
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id,
            writer_epoch,
        } => (operation_id, writer_epoch),
        other => panic!("unexpected verification event: {other:?}"),
    };
    assert_eq!(verify_id, 1);
    assert_eq!(verify_epoch, el.state.writer_epoch);
    el.handle_storage_event(
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id: verify_id,
            writer_epoch: verify_epoch,
        },
    );

    let publish = storage_event_rx
        .recv_timeout(HANG_LIMIT)
        .expect("catalog publication worker completion");
    let (publish_id, publish_epoch) = match publish {
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id,
            writer_epoch,
        } => (operation_id, writer_epoch),
        other => panic!("unexpected publication event: {other:?}"),
    };
    assert_eq!(publish_id, 2);
    assert_eq!(publish_epoch, el.state.writer_epoch);
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    assert!(el.state.wal.frontiers.cloud_durable() < max_sequence);

    // The exact operation id is still active, but the old epoch must not own
    // or consume its ready result.
    el.handle_storage_event(
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id: publish_id,
            writer_epoch: publish_epoch.wrapping_sub(1),
        },
    );

    // Assert: the valid completion remains consumable and applies once.
    assert!(el.state.wal.frontiers.cloud_durable() < max_sequence);
    el.handle_storage_event(
        cntryl_midge_storage::StorageEvent::CloudWalPublicationComplete {
            operation_id: publish_id,
            writer_epoch: publish_epoch,
        },
    );
    assert_eq!(el.state.wal.frontiers.cloud_durable(), max_sequence);
    assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
    Ok(())
}

fn install_publication_events(
    el: &mut EventLoop,
) -> crossbeam::channel::Receiver<cntryl_midge_storage::StorageEvent> {
    let cloud_fs = Arc::new(
        cntryl_midge_storage::filesystem::FileSystem::new(el.state.db_path.join("cloud_store"))
            .expect("open cloud test backend"),
    );
    let cloud: Arc<dyn cntryl_midge_storage::StorageBackend> = cloud_fs;
    let (storage_event_tx, storage_event_rx) = crossbeam::channel::unbounded();
    let storage = Arc::new(cntryl_midge_storage::HybridStorage::new_with_event_sender(
        cloud,
        storage_event_tx,
    ));
    el.set_hybrid_storage(storage);
    el.actors.cloud_coordinator.hybrid_storage_events = Some(storage_event_rx.clone());
    storage_event_rx
}

#[test]
fn should_reconcile_published_wal_when_the_next_segment_is_still_sealing(
) -> cntryl_midge_core::MidgeResult<()> {
    // Arrange
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let events = install_publication_events(&mut el);
    let first = append_cloud_async_put(&mut el)?;
    let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
    copy_local_segment_to_remote_wal_for_test(&el, segment_id);
    let second = append_cloud_async_put(&mut el)?;
    el.pipeline.inline_flush_worker = false;
    el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
        segment_id,
        max_sequence,
    });
    let timeout = HANG_LIMIT;
    el.handle_storage_event(
        events
            .recv_timeout(timeout)
            .expect("verification completion"),
    );
    let publication = events
        .recv_timeout(timeout)
        .expect("catalog CAS completion");
    let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(timeout);
    assert!(el.start_cloud_seal_within(&deadline)?);

    // Act
    el.handle_storage_event(publication);

    // Assert
    assert!(
        !el.pipeline.wal_transition.is_fenced(),
        "publishing an earlier segment must preserve the current seal"
    );
    assert!(el.state.wal.frontiers.cloud_durable() < first);
    while el.pipeline.pending_cloud_seal.is_some() {
        assert!(!deadline.is_expired());
        el.progress_cloud_seal();
        std::thread::yield_now();
    }
    el.reap_cloud_publication();
    assert_eq!(el.state.wal.frontiers.cloud_durable(), first);
    while el.state.wal.frontiers.cloud_durable() < second {
        assert!(!deadline.is_expired());
        el.tick_hybrid_storage();
        el.drain_hybrid_storage_events();
        std::thread::yield_now();
    }
    assert!(!el.actors.wal_actor.is_fenced());
    Ok(())
}

#[test]
fn should_publish_an_accepted_upload_when_a_column_family_change_is_unsettled(
) -> cntryl_midge_core::common::MidgeResult<()> {
    for inline_worker in [true, false] {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        let accepted = append_cloud_async_put(&mut el)?;
        let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
        copy_local_segment_to_remote_wal_for_test(&el, segment_id);
        el.pipeline.inline_flush_worker = inline_worker;
        el.authority.fencing.ddl_authority_ambiguous = true;

        // Act
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
        el.drain_cloud_publication_within(
            &cntryl_midge_core::common::OperationDeadline::from_budget(HANG_LIMIT),
        )?;

        // Assert
        assert!(!el.pipeline.wal_transition.is_fenced(), "{inline_worker}");
        assert!(!el.actors.wal_actor.is_fenced(), "{inline_worker}");
        assert_eq!(published_wal_segments_for_test(&el)?, vec![segment_id]);
        assert_eq!(el.state.wal.frontiers.cloud_durable(), accepted);
        assert!(
            el.check_lease_health().is_err(),
            "new writes stay refused while the change is unsettled"
        );
    }
    Ok(())
}

#[test]
fn should_seal_accepted_writes_when_a_column_family_change_is_unsettled(
) -> cntryl_midge_core::common::MidgeResult<()> {
    for detached in [true, false] {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        let accepted = append_cloud_async_put(&mut el)?;
        let segment = el.state.wal.open_segment();
        let deadline = cntryl_midge_core::common::OperationDeadline::from_budget(HANG_LIMIT);
        el.authority.fencing.ddl_authority_ambiguous = true;

        // Act
        if detached {
            assert!(el.start_cloud_seal_within(&deadline)?);
            while el.pipeline.pending_cloud_seal.is_some() {
                assert!(!deadline.is_expired());
                el.progress_cloud_seal();
                std::thread::yield_now();
            }
        } else {
            el.seal_current_cloud_segment()?;
        }
        while el.state.wal.frontiers.cloud_durable() < accepted {
            assert!(!deadline.is_expired(), "the sealed write never uploaded");
            el.drain_cloud_wal_upload_backlog();
            el.tick_hybrid_storage();
            el.drain_hybrid_storage_events();
            std::thread::yield_now();
        }

        // Assert
        assert_eq!(el.state.wal.open_segment(), segment + 1);
        assert!(!el.pipeline.wal_transition.is_fenced());
        assert!(!el.state.persistence_anomaly_detected());
    }
    Ok(())
}

#[test]
fn should_stop_an_accepted_upload_when_the_lease_is_lost_during_an_unsettled_change(
) -> cntryl_midge_core::common::MidgeResult<()> {
    for inline_worker in [true, false] {
        // Arrange
        let mut el = create_test_cloud_event_loop(
            cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
        )?;
        append_cloud_async_put(&mut el)?;
        let (segment_id, max_sequence) = el.seal_cloud_wal_without_enqueue_for_test()?;
        copy_local_segment_to_remote_wal_for_test(&el, segment_id);
        el.pipeline.inline_flush_worker = inline_worker;
        el.authority.fencing.ddl_authority_ambiguous = true;
        el.authority.fencing.lease_healthy =
            Some(Arc::new(std::sync::atomic::AtomicBool::new(false)));

        // Act
        el.handle_storage_event(cntryl_midge_storage::StorageEvent::CloudAck {
            segment_id,
            max_sequence,
        });
        let _ = el.drain_cloud_publication_within(
            &cntryl_midge_core::common::OperationDeadline::from_budget(HANG_LIMIT),
        );

        // Assert
        assert_eq!(published_wal_segments_for_test(&el)?, Vec::<u64>::new());
        assert!(el.state.wal.frontiers.cloud_durable() < max_sequence);
    }
    Ok(())
}
