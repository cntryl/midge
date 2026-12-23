//! A caller that waits for a commit without a WAL record waits for its flush.

use super::*;

fn append_put(
    el: &mut EventLoop,
    request_id: u64,
    policy: DurabilityPolicy,
) -> cntryl_midge_core::common::MidgeResult<u64> {
    let (sequence, _, _) = el.actors.wal_actor.append_transaction(
        &mut el.state,
        crate::runtime::actors::wal::TransactionAppendParams {
            request_id,
            ops: vec![crate::runtime::TransactionOp::Put {
                cf_id: 0,
                key: bytes::Bytes::from_static(b"unlogged"),
                value: bytes::Bytes::from_static(b"value"),
                ttl_seconds: None,
                insert_only: false,
            }],
            assertions: Vec::new(),
            durability_policy: Some(policy),
            start_sequence: None,
            conflict_policy: crate::runtime::ConflictPolicy::LastWriteWins,
        },
    )?;
    Ok(sequence)
}

/// A loop that holds one unflushed `best_effort()` commit, and its sequence.
fn loop_with_unlogged_commit() -> cntryl_midge_core::common::MidgeResult<(EventLoop, u64)> {
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    let sequence = append_put(&mut el, 700, DurabilityPolicy::BestEffort)?;
    Ok((el, sequence))
}

fn send_wait(
    el: &mut EventLoop,
    request_id: u64,
    sequence: u64,
) -> crossbeam::channel::Receiver<RuntimeResponse> {
    let response = el.routing.router.register(request_id, "WaitCloudDurable");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    el.handle_runtime_msg(
        RuntimeMsg::WaitCloudDurable {
            request_id,
            sequence,
            asserted_family: None,
        },
        &msg_rx,
    );
    response
}

#[test]
fn should_hold_a_wait_for_an_unlogged_commit_when_a_later_segment_is_acknowledged(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, sequence) = loop_with_unlogged_commit()?;
    let response = send_wait(&mut el, 701, sequence);

    // Act: the frontier passes the commit.
    el.state.sequence += 10;
    let beyond = el.state.sequence;
    el.state.wal.frontiers.set_cloud_durable_for_test(beyond);
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    el.progress_pass(&msg_rx);

    // Assert
    assert!(response.try_recv().is_err(), "only the flush ends the wait");
    assert!(!el.has_flushed_cloud_wait(), "the wait keeps no loop busy");
    assert!(
        el.idle_progress_timeout()
            .is_some_and(|wait| wait <= Duration::from_millis(100)),
        "the loop looks for a lost lease while a caller waits"
    );
    Ok(())
}

#[test]
fn should_answer_a_wait_for_an_unlogged_commit_when_its_memtable_retires(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, sequence) = loop_with_unlogged_commit()?;
    let response = send_wait(&mut el, 701, sequence);
    el.freeze_active_memtable(0)?.expect("freeze the memtable");
    let frozen = Arc::clone(
        &el.state
            .get_cf(0)
            .expect("default family")
            .immutable_flushes[0]
            .memtable,
    );
    let while_frozen = el.has_flushed_cloud_wait();

    // Act: publication retires the memtable.
    el.state.complete_immutable_flush(0, &frozen);
    let actionable = el.has_actionable_work();
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
    el.progress_pass(&msg_rx);

    // Assert
    assert!(!while_frozen, "a frozen memtable is not in the cloud");
    assert!(actionable, "the wait can go on");
    assert!(matches!(
        response.try_recv(),
        Ok(RuntimeResponse::Ok { request_id: 701 })
    ));
    assert!(el.pipeline.durability.flush_waits().is_empty());
    Ok(())
}

#[test]
fn should_fail_a_wait_for_an_unlogged_commit_when_no_flush_can_come(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a WAL fence, a lost lease and a shutdown each end every flush.
    type End = fn(&mut EventLoop);
    let ends: [(&str, End, bool); 3] = [
        (
            "fence",
            |el| {
                el.fence_wal_transition(
                    &cntryl_midge_core::common::MidgeError::Corruption("test".into()),
                    None,
                );
            },
            false,
        ),
        (
            "lost lease",
            |el| {
                el.authority.fencing.lease_healthy = Some(Arc::new(AtomicBool::new(false)));
                assert!(el.has_actionable_work(), "the wait can only fail now");
                let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;
                el.progress_pass(&msg_rx);
            },
            false,
        ),
        ("shutdown", EventLoop::fail_shutdown_held_work, true),
    ];
    for (name, end, retryable) in ends {
        let (mut el, sequence) = loop_with_unlogged_commit()?;
        let response = send_wait(&mut el, 701, sequence);
        assert!(response.try_recv().is_err(), "{name}: the caller waits");

        // Act
        end(&mut el);

        // Assert
        let answer = response.try_recv();
        let Ok(RuntimeResponse::Error { error, .. }) = &answer else {
            panic!("{name}: the caller gets the error, not {answer:?}");
        };
        let busy = matches!(error, cntryl_midge_core::common::MidgeError::Busy(_));
        assert_eq!(busy, retryable, "{name}: {error:?}");
        assert!(el.pipeline.durability.flush_waits().is_empty(), "{name}");
    }
    Ok(())
}

#[test]
fn should_refuse_a_wait_for_an_unlogged_commit_when_the_wal_is_already_fenced(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange
    let (mut el, sequence) = loop_with_unlogged_commit()?;
    let logged = append_cloud_async_put(&mut el)?;
    el.fence_wal_transition(
        &cntryl_midge_core::common::MidgeError::Corruption("test".into()),
        None,
    );

    // Act
    let unlogged_wait = send_wait(&mut el, 701, sequence);
    let logged_wait = send_wait(&mut el, 702, logged);

    // Assert: a fenced writer may have given up its open segment, which must
    // not make the logged commit look published.
    for (name, response) in [("unlogged", unlogged_wait), ("logged", logged_wait)] {
        let answer = response.try_recv();
        assert!(
            matches!(answer, Ok(RuntimeResponse::Error { .. })),
            "{name}: {answer:?}"
        );
    }
    Ok(())
}

#[test]
fn should_forget_abandoned_waits_when_another_caller_waits(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: callers that gave up.
    let (mut el, sequence) = loop_with_unlogged_commit()?;
    for request_id in 710..730 {
        let _ = send_wait(&mut el, request_id, sequence);
        el.routing.router.cancel(request_id);
    }

    // Act
    let _response = send_wait(&mut el, 730, sequence);

    // Assert
    let queued = el.pipeline.durability.flush_waits();
    assert_eq!(queued.len(), 1, "{queued:?}");
    Ok(())
}

#[test]
fn should_seal_logged_commits_when_the_newest_commit_skipped_the_wal(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: the writer handoff asks for a seal through the newest commit,
    // which has no WAL record, while an older logged commit is unsealed.
    let (mut el, _) = loop_with_unlogged_commit()?;
    let logged = append_cloud_async_put(&mut el)?;
    let newest = append_put(&mut el, 702, DurabilityPolicy::BestEffort)?;
    let response = el.routing.router.register(703, "SealWalForCloud");
    let msg_rx = crossbeam::channel::unbounded::<RuntimeMsg>().1;

    // Act
    el.handle_runtime_msg(
        RuntimeMsg::SealWalForCloud {
            request_id: 703,
            sequence: newest,
            wait_for_ack: false,
        },
        &msg_rx,
    );
    while el.wal_group_in_flight() {
        el.progress_cloud_seal();
        std::thread::sleep(Duration::from_millis(1));
    }

    // Assert
    let answer = response.try_recv();
    assert!(
        matches!(answer, Ok(RuntimeResponse::Ok { request_id: 703 })),
        "{answer:?}"
    );
    assert!(el
        .pipeline
        .durability
        .inflight_segment_for_sequence(logged)
        .is_some());
    Ok(())
}

#[test]
fn should_follow_the_seal_when_another_wait_started_it_after_the_flush(
) -> cntryl_midge_core::common::MidgeResult<()> {
    // Arrange: a logged commit is still unsealed before the unlogged one.
    let mut el = create_test_cloud_event_loop(
        cntryl_midge_storage::hybrid::policy::StorageBudgetPolicy::default(),
    )?;
    append_put(&mut el, 699, DurabilityPolicy::CloudAsync)?;
    let sequence = append_put(&mut el, 700, DurabilityPolicy::BestEffort)?;
    let first = send_wait(&mut el, 701, sequence);
    let second = send_wait(&mut el, 702, sequence);
    let memtable = Arc::clone(&el.state.get_cf(0).expect("default family").memtable);
    el.state
        .track_new_immutable_flush(0, Arc::clone(&memtable), sequence)
        .expect("track the frozen memtable");
    el.state.complete_immutable_flush(0, &memtable);

    // Act
    el.resume_flushed_cloud_waits();

    // Assert
    assert_eq!(el.pending_cloud_seal_waiter_request_ids(), [701]);
    assert_eq!(el.deferred_wal_request_ids(), [702]);
    for response in [first, second] {
        let answer = response.try_recv();
        assert!(answer.is_err(), "the logged commit is unsealed: {answer:?}");
    }
    Ok(())
}
